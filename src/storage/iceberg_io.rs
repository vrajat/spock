//! iceberg `FileIO` over a spock `Store`, so iceberg's metadata reads and writes are counted.

use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use iceberg::io::{
    FileIO, FileIOBuilder, FileMetadata, FileRead, FileWrite, InputFile, OutputFile, Storage,
    StorageConfig, StorageFactory,
};
use moka::future::Cache;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::store::{Store, StoreWriter};
use crate::Error;
use crate::index::SegmentCache;

/// A `FileIO` whose every request goes through `store` and its counters.
pub fn file_io(store: &Store) -> FileIO {
    build_file_io(store, None, None)
}

/// Cache immutable Iceberg metadata reads across tables opened by one reader.
pub(crate) fn reader_file_io(
    store: &Store,
    max_bytes: usize,
    disk: Option<SegmentCache>,
) -> FileIO {
    if max_bytes == 0 {
        return build_file_io(store, None, disk);
    }
    let cache = Cache::builder()
        .max_capacity(max_bytes as u64)
        .weigher(|_: &String, bytes: &Bytes| u32::try_from(bytes.len()).unwrap_or(u32::MAX))
        .build();
    build_file_io(store, Some(cache), disk)
}

fn build_file_io(
    store: &Store,
    metadata_cache: Option<Cache<String, Bytes>>,
    disk: Option<SegmentCache>,
) -> FileIO {
    FileIOBuilder::new(Arc::new(SpockStorageFactory {
        store: store.clone(),
        metadata_cache,
        disk,
    }))
    .build()
}

/// Builds [`SpockStorage`] over one `Store`. It ignores the `StorageConfig`: the store is the config.
#[derive(Clone, Debug)]
pub struct SpockStorageFactory {
    store: Store,
    metadata_cache: Option<Cache<String, Bytes>>,
    disk: Option<SegmentCache>,
}

#[typetag::serde]
impl StorageFactory for SpockStorageFactory {
    fn build(&self, _config: &StorageConfig) -> iceberg::Result<Arc<dyn Storage>> {
        Ok(Arc::new(SpockStorage {
            store: self.store.clone(),
            metadata_cache: self.metadata_cache.clone(),
            disk: self.disk.clone(),
        }))
    }
}

/// iceberg `Storage` over a spock `Store`. Paths are full URLs under the store's root.
#[derive(Clone, Debug)]
pub struct SpockStorage {
    store: Store,
    metadata_cache: Option<Cache<String, Bytes>>,
    disk: Option<SegmentCache>,
}

impl SpockStorage {
    fn key<'a>(&self, path: &'a str) -> iceberg::Result<&'a str> {
        Ok(self.store.key_of(path)?)
    }
}

#[async_trait]
#[typetag::serde]
impl Storage for SpockStorage {
    async fn exists(&self, path: &str) -> iceberg::Result<bool> {
        Ok(self.store.stat(self.key(path)?).await?.is_some())
    }

    async fn metadata(&self, path: &str) -> iceberg::Result<FileMetadata> {
        let key = self.key(path)?;
        match self.store.stat(key).await? {
            Some(m) => Ok(FileMetadata { size: m.size }),
            None => Err(missing(path)),
        }
    }

    async fn read(&self, path: &str) -> iceberg::Result<Bytes> {
        let key = self.key(path)?;
        let read = async { self.store.read(key).await.map_err(|e| file_error(e, path)) };
        // Spock writes metadata JSON, manifest lists, and manifests under new names.
        // The mutable root pointer is read separately through RootFile.
        let immutable = key.rsplit_once('/').is_some_and(|(dir, name)| {
            dir.ends_with("/metadata")
                && (name.ends_with(".metadata.json") || name.ends_with(".avro"))
        });
        if !immutable {
            return read.await;
        }
        let read = async {
            if let Some(cache) = &self.disk
                && let Some(bytes) = cache.metadata(path).await
            {
                return Ok(bytes);
            }
            let bytes = read.await?;
            if let Some(cache) = &self.disk {
                cache.cache_metadata(path, &bytes).await;
            }
            Ok::<_, iceberg::Error>(bytes)
        };
        if let Some(cache) = &self.metadata_cache {
            return cache
                .try_get_with(key.to_string(), read)
                .await
                .map_err(|err| {
                    iceberg::Error::new(err.kind(), format!("reading {path}")).with_source(err)
                });
        }
        read.await
    }

    async fn reader(&self, path: &str) -> iceberg::Result<Box<dyn FileRead>> {
        Ok(Box::new(SpockFileRead {
            store: self.store.clone(),
            key: self.key(path)?.to_string(),
            path: path.to_string(),
        }))
    }

    async fn write(&self, path: &str, bs: Bytes) -> iceberg::Result<()> {
        Ok(self.store.write(self.key(path)?, bs).await?)
    }

    async fn writer(&self, path: &str) -> iceberg::Result<Box<dyn FileWrite>> {
        Ok(Box::new(SpockFileWrite(
            self.store.writer(self.key(path)?).await?,
        )))
    }

    async fn delete(&self, path: &str) -> iceberg::Result<()> {
        Ok(self.store.delete(self.key(path)?).await?)
    }

    async fn delete_prefix(&self, path: &str) -> iceberg::Result<()> {
        let key = self.key(path)?.trim_end_matches('/');
        Ok(self.store.delete_prefix(&format!("{key}/")).await?)
    }

    async fn delete_stream(&self, mut paths: BoxStream<'static, String>) -> iceberg::Result<()> {
        while let Some(path) = paths.next().await {
            self.delete(&path).await?;
        }
        Ok(())
    }

    fn new_input(&self, path: &str) -> iceberg::Result<InputFile> {
        Ok(InputFile::new(Arc::new(self.clone()), path.to_string()))
    }

    fn new_output(&self, path: &str) -> iceberg::Result<OutputFile> {
        Ok(OutputFile::new(Arc::new(self.clone()), path.to_string()))
    }
}

/// Range reads of one object; each `read` is one counted range GET.
struct SpockFileRead {
    store: Store,
    key: String,
    path: String,
}

#[async_trait]
impl FileRead for SpockFileRead {
    async fn read(&self, range: Range<u64>) -> iceberg::Result<Bytes> {
        self.store
            .read_range(&self.key, range)
            .await
            .map_err(|e| file_error(e, &self.path))
    }
}

/// A file that a table references but the store does not have. It is `Unexpected`, not
/// `TableNotFound`: the table exists, its files are damaged or collected.
fn missing(path: &str) -> iceberg::Error {
    iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        format!("referenced file is missing: {path}"),
    )
}

fn file_error(e: Error, path: &str) -> iceberg::Error {
    match e {
        Error::NotFound(_) => missing(path),
        other => other.into(),
    }
}

struct SpockFileWrite(StoreWriter);

#[async_trait]
impl FileWrite for SpockFileWrite {
    async fn write(&mut self, bs: Bytes) -> iceberg::Result<()> {
        Ok(self.0.write(bs).await?)
    }

    async fn close(&mut self) -> iceberg::Result<FileMetadata> {
        Ok(FileMetadata {
            size: self.0.close().await?,
        })
    }
}

// typetag requires serde, but a live store (operator and counters) cannot cross a process
// boundary, and spock never serializes a `FileIO`. Both directions fail with an error.
macro_rules! not_serializable {
    ($t:ty) => {
        impl Serialize for $t {
            fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
                Err(serde::ser::Error::custom(concat!(
                    stringify!($t),
                    " cannot be serialized"
                )))
            }
        }

        impl<'de> Deserialize<'de> for $t {
            fn deserialize<D: Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
                Err(serde::de::Error::custom(concat!(
                    stringify!($t),
                    " cannot be deserialized"
                )))
            }
        }
    };
}

not_serializable!(SpockStorageFactory);
not_serializable!(SpockStorage);
