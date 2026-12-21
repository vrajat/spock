//! Bounded SSD cache under the block cache. It holds segment blocks (the unit of
//! [`crate::index::cache::BlockCache`]) and small immutable objects: Iceberg metadata,
//! and deletion vectors, stored as 64 KiB chunks with a length record.

use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, PsyncIoEngineConfig, Source,
};

const CHUNK: usize = 64 << 10;
/// Foyer opens a directory by scanning every disk block, about 80 ms per GiB at 1 MiB blocks,
/// so the block size grows with the disk to keep about 256 blocks (see the `open_time` test).
fn block_size(disk_bytes: usize) -> usize {
    (disk_bytes / 256)
        .next_power_of_two()
        .clamp(1 << 20, 16 << 20)
}
const RECOVER_CONCURRENCY: usize = 8;

/// Shared SSD cache. Open each dedicated cache directory once and clone the handle
/// to use it across readers. Iceberg manifests determine which objects readers can see.
#[derive(Clone, Debug)]
pub struct SegmentCache {
    chunks: HybridCache<String, Bytes>,
    disk_bytes: usize,
    /// Orders inserts; see [`SegmentCache::insert_entry`].
    writes: Arc<Mutex<()>>,
}

impl SegmentCache {
    /// Opens a Foyer cache in a directory dedicated to this cache. `_max_object_bytes` is
    /// ignored: it capped whole-segment prefetch, which no longer exists. The parameter stays
    /// so existing callers compile.
    pub async fn open(
        path: &Path,
        disk_bytes: usize,
        memory_bytes: usize,
        _max_object_bytes: u64,
    ) -> io::Result<Self> {
        Self::open_tuned(
            path,
            disk_bytes,
            memory_bytes,
            block_size(disk_bytes),
            RECOVER_CONCURRENCY,
        )
        .await
    }

    async fn open_tuned(
        path: &Path,
        disk_bytes: usize,
        memory_bytes: usize,
        block_size: usize,
        recover_concurrency: usize,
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
                    .with_block_size(block_size)
                    .with_recover_concurrency(recover_concurrency)
                    .with_buffer_pool_size((16 << 20).max(2 * block_size)),
            )
            .build()
            .await
            .map_err(io::Error::other)?;
        Ok(Self {
            chunks,
            disk_bytes,
            writes: Arc::default(),
        })
    }

    /// Immutable metadata shares the disk budget with segment blocks. Use a length
    /// record so even a large manifest can be recovered in bounded cache entries.
    pub(crate) async fn metadata(&self, path: &str) -> Option<Bytes> {
        let key = format!("metadata-length:{path}");
        let entry = self.chunks.get(&key).await.ok()??;
        let size = u64::from_le_bytes(entry.value().as_ref().try_into().ok()?);
        self.read(path, size, 0..size).await.map(Bytes::from)
    }

    pub(crate) fn cache_metadata(&self, path: &str, bytes: &Bytes) {
        let size = bytes.len() as u64;
        if size > self.disk_bytes() {
            return;
        }
        self.insert(path, bytes);
        self.insert_entry(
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

    /// Foyer numbers entries as they are inserted and, when it reopens a directory, stops
    /// reading a disk block at the first entry whose number is lower than the one before.
    /// Concurrent inserts can reach its write queue out of order and lose the rest of the
    /// block on restart, so inserts are serialized here.
    fn insert_entry(&self, key: String, value: Bytes) {
        let _order = self.writes.lock().unwrap_or_else(PoisonError::into_inner);
        self.chunks.insert(key, value);
    }

    fn block_key(url: &str, size: u64, block: u64) -> String {
        format!("b:{size}:{block}:{url}")
    }

    /// One block of the object `url` of `size` bytes, if the cache has it, and whether Foyer
    /// served it from its memory tier or from disk.
    pub(crate) async fn block(&self, url: &str, size: u64, block: u64) -> Option<(Bytes, Source)> {
        let entry = self
            .chunks
            .get(&Self::block_key(url, size, block))
            .await
            .ok()??;
        Some((entry.value().clone(), entry.source()))
    }

    /// Queues a block for the disk. The write finishes in the background; a block that Foyer
    /// declines is fetched again on its next miss.
    pub(crate) fn put_block(&self, url: &str, size: u64, block: u64, bytes: Bytes) {
        self.insert_entry(Self::block_key(url, size, block), bytes);
    }

    /// Queues the chunks of a small object. Does not wait for the disk: [`SegmentCache::close`]
    /// flushes.
    pub(crate) fn insert(&self, url: &str, bytes: &Bytes) {
        let size = bytes.len() as u64;
        for (i, chunk) in bytes.chunks(CHUNK).enumerate() {
            self.insert_entry(format!("{size}:{i}:{url}"), Bytes::copy_from_slice(chunk));
        }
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
        cache.insert("file:///one", &data);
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

    #[tokio::test(flavor = "multi_thread")]
    async fn blocks_are_keyed_by_object_size_and_index() {
        let dir = tempfile::tempdir().unwrap();
        let cache = SegmentCache::open(dir.path(), 32 << 20, 1 << 20, 1 << 20)
            .await
            .unwrap();
        cache.put_block("file:///one", 100, 0, Bytes::from_static(b"abc"));
        let (bytes, _) = cache.block("file:///one", 100, 0).await.unwrap();
        assert_eq!(bytes, Bytes::from_static(b"abc"));
        assert_eq!(cache.block("file:///one", 101, 0).await, None);
        assert_eq!(cache.block("file:///one", 100, 1).await, None);
        cache.close().await.unwrap();
    }

    /// Foyer drops the tail of a disk block on restart if its entries were queued out of
    /// order, which concurrent inserts do; `insert_entry` orders them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_block_writes_survive_a_restart() {
        for _ in 0..10 {
            let dir = tempfile::tempdir().unwrap();
            let open = || SegmentCache::open(dir.path(), 32 << 20, 512 << 10, 1 << 10);
            let cache = open().await.unwrap();
            let tasks: Vec<_> = (0..3u64)
                .map(|seg| {
                    let cache = cache.clone();
                    tokio::spawn(async move {
                        for i in 0..40u64 {
                            let block = Bytes::from(vec![i as u8; 16 << 10]);
                            cache.put_block(&format!("file:///seg{seg}"), 1 << 30, i, block);
                            tokio::task::yield_now().await;
                        }
                    })
                })
                .collect();
            for t in tasks {
                t.await.unwrap();
            }
            cache.close().await.unwrap();
            drop(cache);
            let cache = open().await.unwrap();
            for seg in 0..3u64 {
                for i in 0..40u64 {
                    let url = format!("file:///seg{seg}");
                    assert!(cache.block(&url, 1 << 30, i).await.is_some(), "{url} {i}");
                }
            }
            cache.close().await.unwrap();
        }
    }

    /// Measures `SegmentCache::open` against disk size, Foyer block size and recovery
    /// concurrency, empty and populated. Run with
    /// `cargo test --release --lib open_time -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn open_time_by_disk_size() {
        for (mib, block, conc) in [
            (64usize, 1usize << 20, 8usize),
            (1024, 1 << 20, 8),
            (4096, 1 << 20, 8),
            (4096, 1 << 20, 64),
            (4096, 4 << 20, 8),
            (4096, 16 << 20, 8),
            (4096, 16 << 20, 64),
            (4096, block_size(4096 << 20), RECOVER_CONCURRENCY),
            (1024, block_size(1024 << 20), RECOVER_CONCURRENCY),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let open = || SegmentCache::open_tuned(dir.path(), mib << 20, 8 << 20, block, conc);
            let t = std::time::Instant::now();
            let cache = open().await.unwrap();
            let empty = t.elapsed();
            for i in 0..64u64 {
                cache.put_block("file:///o", 1 << 30, i, Bytes::from(vec![1u8; 16 << 10]));
            }
            cache.close().await.unwrap();
            drop(cache);
            let t = std::time::Instant::now();
            let cache = open().await.unwrap();
            let populated = t.elapsed();
            let hit = cache.block("file:///o", 1 << 30, 63).await.is_some();
            cache.close().await.unwrap();
            println!(
                "disk {mib} MiB block {} MiB recover {conc}: empty {empty:?}, populated {populated:?}, hit {hit}",
                block >> 20
            );
        }
    }
}
