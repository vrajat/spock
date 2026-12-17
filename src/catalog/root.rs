//! `metadata/root.json`: the pointer to an index's current metadata file, and its CAS.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::storage::{Kind, Store, local_cas};
use crate::{Error, Result};

/// Contents of `root.json`. `version` is 0 at creation and grows by one per commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pointer {
    pub version: u64,
    pub metadata_location: String,
}

/// What a CAS compares against: the `version` on fs roots, the ETag on S3.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Tag {
    Version(u64),
    ETag(String),
}

/// A pointer as read, with the tag to CAS against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Head {
    pub pointer: Pointer,
    pub tag: Tag,
}

/// The `root.json` of one index.
#[derive(Clone, Debug)]
pub struct RootFile {
    store: Store,
    key: String,
}

impl RootFile {
    /// The root file of the index at key prefix `index_prefix` (`<ns>/<index>/`).
    pub fn new(store: Store, index_prefix: &str) -> RootFile {
        RootFile {
            store,
            key: format!("{index_prefix}metadata/root.json"),
        }
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    /// Reads the head (one GET), or `None` if the index does not exist.
    pub async fn read(&self) -> Result<Option<Head>> {
        let (bytes, etag) = match self.store.read_with_etag(&self.key).await {
            Ok(r) => r,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let pointer: Pointer = serde_json::from_slice(&bytes)?;
        let tag =
            if self.is_local() {
                Tag::Version(pointer.version)
            } else {
                Tag::ETag(etag.ok_or_else(|| {
                    Error::Invalid(format!("{}: the GET returned no ETag", self.key))
                })?)
            };
        Ok(Some(Head { pointer, tag }))
    }

    /// Creates the root at version 0 (`If-None-Match: *`); `AlreadyExists` if the index exists.
    pub async fn create(&self, metadata_location: String) -> Result<Head> {
        let pointer = Pointer {
            version: 0,
            metadata_location,
        };
        if self.is_local() {
            return self.swap_local(None, pointer).await;
        }
        let bytes = Bytes::from(serde_json::to_vec(&pointer)?);
        let etag = self.store.write_if_not_exists(&self.key, bytes).await?;
        self.head_after_put(pointer, etag).await
    }

    /// Moves the root from `base` to `metadata_location` (`If-Match`); `Conflict` on a lost race.
    pub async fn cas(&self, base: &Head, metadata_location: String) -> Result<Head> {
        let pointer = Pointer {
            version: base.pointer.version + 1,
            metadata_location,
        };
        match (&base.tag, self.is_local()) {
            (Tag::Version(version), true) => self.swap_local(Some(*version), pointer).await,
            (Tag::ETag(etag), false) => {
                let bytes = Bytes::from(serde_json::to_vec(&pointer)?);
                let new = self.store.write_if_match(&self.key, bytes, etag).await?;
                self.head_after_put(pointer, new).await
            }
            _ => Err(Error::Invalid(format!(
                "{:?} does not fit the root at {}",
                base.tag,
                self.store.url()
            ))),
        }
    }

    fn is_local(&self) -> bool {
        self.store.local_root().is_some()
    }

    /// The head after a PUT that won: the ETag of the PUT response, or if the store gave
    /// none, of a GET of the root, used only if that GET returns this very pointer (its
    /// metadata location is unique). Otherwise an error, which callers settle by snapshot id.
    async fn head_after_put(&self, pointer: Pointer, etag: Option<String>) -> Result<Head> {
        if let Some(etag) = etag {
            return Ok(Head {
                pointer,
                tag: Tag::ETag(etag),
            });
        }
        match self.read().await? {
            Some(head) if head.pointer == pointer => Ok(head),
            _ => Err(Error::Invalid(format!(
                "{}: no ETag after the PUT",
                self.key
            ))),
        }
    }

    /// Writes `pointer` through the local CAS, counting its root read and write.
    async fn swap_local(&self, base: Option<u64>, pointer: Pointer) -> Result<Head> {
        let root = self.store.local_root().expect("a local store");
        let dir = root.join(&self.key);
        let dir = dir.parent().expect("root key has a parent").to_path_buf();
        let bytes = Bytes::from(serde_json::to_vec(&pointer)?);
        let io = tokio::task::spawn_blocking(move || local_cas::swap(&dir, base, &bytes))
            .await
            .map_err(|e| Error::Io(std::io::Error::other(e)))??;
        let counters = self.store.counters();
        counters.record(Kind::Get, io.read_bytes);
        counters.record(Kind::Put, io.written_bytes);
        let tag = Tag::Version(pointer.version);
        Ok(Head { pointer, tag })
    }
}
