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

/// What a CAS compares against: the `version` on fs roots, the ETag on S3 (P2.1).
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
        self.require_local()?;
        let bytes = match self.store.read(&self.key).await {
            Ok(b) => b,
            Err(Error::NotFound(_)) => return Ok(None),
            Err(e) => return Err(e),
        };
        let pointer: Pointer = serde_json::from_slice(&bytes)?;
        let tag = Tag::Version(pointer.version);
        Ok(Some(Head { pointer, tag }))
    }

    /// Creates the root at version 0 (`If-None-Match: *`); `AlreadyExists` if the index exists.
    pub async fn create(&self, metadata_location: String) -> Result<Head> {
        let pointer = Pointer {
            version: 0,
            metadata_location,
        };
        self.swap(None, pointer).await
    }

    /// Moves the root from `base` to `metadata_location` (`If-Match`); `Conflict` on a lost race.
    pub async fn cas(&self, base: &Head, metadata_location: String) -> Result<Head> {
        let Tag::Version(version) = base.tag else {
            return Err(Error::Invalid("an ETag on a file:// root".into()));
        };
        let pointer = Pointer {
            version: base.pointer.version + 1,
            metadata_location,
        };
        self.swap(Some(version), pointer).await
    }

    /// Writes `pointer` through the local CAS, counting its root read and write.
    async fn swap(&self, base: Option<u64>, pointer: Pointer) -> Result<Head> {
        let dir = self.require_local()?.join(&self.key);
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

    fn require_local(&self) -> Result<&std::path::Path> {
        self.store
            .local_root()
            .ok_or_else(|| Error::Unsupported("root CAS on object stores (P2.1)".into()))
    }
}
