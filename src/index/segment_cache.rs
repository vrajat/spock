//! Bounded SSD cache for segments fetched in one object-store request. Cache entries are
//! chunks, so reading a posting never pulls the entire Puffin object back into RAM.

use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, PsyncIoEngineConfig,
};
use tokio::sync::{Semaphore, SemaphorePermit};

const CHUNK: usize = 64 << 10;

/// Shared SSD cache. Open each dedicated cache directory once and clone the handle
/// to use it across readers. Iceberg manifests determine which objects readers can see.
#[derive(Clone, Debug)]
pub struct SegmentCache {
    chunks: HybridCache<String, Bytes>,
    disk_bytes: usize,
    max_object_bytes: u64,
    fills: Arc<Semaphore>,
}

impl SegmentCache {
    /// Opens a Foyer cache in a directory dedicated to this cache.
    pub async fn open(
        path: &Path,
        disk_bytes: usize,
        memory_bytes: usize,
        max_object_bytes: u64,
    ) -> io::Result<Self> {
        if disk_bytes < 16 << 20 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "segment cache needs at least 16 MiB of disk space",
            ));
        }
        let device = FsDeviceBuilder::new(path)
            .with_capacity(disk_bytes)
            .build()
            .map_err(io::Error::other)?;
        let chunks = HybridCacheBuilder::new()
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .memory(memory_bytes)
            .with_weighter(|key: &String, value: &Bytes| key.len() + value.len())
            .storage()
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(
                BlockEngineConfig::new(device)
                    .with_block_size(1 << 20)
                    .with_buffer_pool_size(16 << 20),
            )
            .build()
            .await
            .map_err(io::Error::other)?;
        Ok(Self {
            chunks,
            disk_bytes,
            max_object_bytes,
            fills: Arc::new(Semaphore::new(4)),
        })
    }

    /// Immutable metadata shares the disk budget with segment chunks. Use a length
    /// record so even a large manifest can be recovered in bounded cache entries.
    pub(crate) async fn metadata(&self, path: &str) -> Option<Bytes> {
        let key = format!("metadata-length:{path}");
        let entry = self.chunks.get(&key).await.ok()??;
        let size = u64::from_le_bytes(entry.value().as_ref().try_into().ok()?);
        self.read(path, size, 0..size).await.map(Bytes::from)
    }

    pub(crate) async fn cache_metadata(&self, path: &str, bytes: &Bytes) {
        let size = bytes.len() as u64;
        if size > self.disk_bytes() {
            return;
        }
        self.insert(path, bytes).await;
        self.chunks.insert(
            format!("metadata-length:{path}"),
            Bytes::copy_from_slice(&size.to_le_bytes()),
        );
    }

    pub(crate) fn disk_bytes(&self) -> u64 {
        self.disk_bytes as u64
    }

    /// Finishes pending writes before shutting down the cache.
    pub async fn close(&self) -> io::Result<()> {
        self.chunks.close().await.map_err(io::Error::other)
    }

    pub(crate) fn accepts(&self, size: u64) -> bool {
        size > 0 && size <= self.max_object_bytes && size <= self.disk_bytes()
    }

    pub(crate) async fn fill_slot(&self) -> SemaphorePermit<'_> {
        self.fills
            .acquire()
            .await
            .expect("cache semaphore stays open")
    }

    pub(crate) async fn insert(&self, url: &str, bytes: &Bytes) {
        let size = bytes.len() as u64;
        for (i, chunk) in bytes.chunks(CHUNK).enumerate() {
            self.chunks
                .insert(format!("{size}:{i}:{url}"), Bytes::copy_from_slice(chunk));
        }
        // Let writes settle before returning to the caller, including chunks already evicted
        // from the RAM tier. Foyer can decline writes and a later miss falls back to ranges.
        self.chunks.storage().wait().await;
    }

    pub(crate) async fn read(&self, url: &str, size: u64, range: Range<u64>) -> Option<Vec<u8>> {
        if range.is_empty() {
            return Some(Vec::new());
        }
        let chunk_len = CHUNK as u64;
        let mut out = Vec::new();
        for i in range.start / chunk_len..=(range.end - 1) / chunk_len {
            let key = format!("{size}:{i}:{url}");
            let entry = self.chunks.get(&key).await.ok()??;
            let start = i * chunk_len;
            let from = range.start.saturating_sub(start) as usize;
            let to = (range.end - start).min(chunk_len) as usize;
            out.extend_from_slice(entry.value().get(from..to)?);
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_cached_ranges_after_reopening_with_less_memory_than_the_object() {
        let dir = tempfile::tempdir().unwrap();
        let data = Bytes::from(vec![1; 1 << 20]);
        let size = data.len() as u64;
        let cache = SegmentCache::open(dir.path(), 32 << 20, 256 << 10, size)
            .await
            .unwrap();
        cache.insert("file:///one", &data).await;
        cache.close().await.unwrap();
        drop(cache);

        let reopened = SegmentCache::open(dir.path(), 32 << 20, 256 << 10, size)
            .await
            .unwrap();
        let range = CHUNK as u64 - 3..CHUNK as u64 + 5;
        assert_eq!(
            reopened.read("file:///one", size, range.clone()).await,
            Some(vec![1; 8])
        );
        assert_eq!(reopened.read("file:///one", size + 1, range).await, None);
        reopened.close().await.unwrap();
    }
}
