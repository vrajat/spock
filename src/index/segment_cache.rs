//! The cache: two Foyer hybrid caches with independent budgets. In each, the memory tier is
//! the RAM cache and the optional disk tier is the SSD cache; without a directory they run
//! memory-only through the same API. `segments` holds segment blocks (the unit of
//! [`crate::index::cache::BlockCache`], which fetches the blocks it misses) and deletion
//! vectors; `metadata` holds Iceberg metadata files, manifest lists and manifests. Small
//! objects are stored as 64 KiB chunks with a length record.
//!
//! Sizing follows SlateDB's guide to Foyer: the disk is divided into about 256 blocks (1 to
//! 16 MiB), four flushers write them, the buffer pool is at least 64 MiB and twice a block, and
//! the submit queue holds four buffer pools. Inserts are written on insertion, so a crash loses
//! little. A marker file in the directory records the block size and layout; a directory that
//! another layout wrote is wiped on open.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder,
    HybridCachePolicy, LruConfig, PsyncIoEngineConfig, Source,
};
use mixtrics::metrics::{
    BoxedCounter, BoxedCounterVec, BoxedGaugeVec, BoxedHistogramVec, CounterOps, CounterVecOps,
    RegistryOps,
};
use mixtrics::registry::noop::NoopMetricsRegistry;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;

const CHUNK: usize = 64 << 10;
const RECOVER_CONCURRENCY: usize = 8;
const FLUSHERS: usize = 4;
/// The least disk a cache directory can have.
const MIN_DISK_BYTES: usize = 16 << 20;
/// Bump when the keys or value layout change: an older directory is wiped.
const LAYOUT: u32 = 1;
const MARKER: &str = "spock-cache.json";
/// Prefix of the device files Foyer writes into the directory.
const FOYER_FILE_PREFIX: &str = "foyer-storage-direct-fs-";

/// Foyer opens a directory by scanning every disk block, about 80 ms per GiB at 1 MiB blocks,
/// so the block size grows with the disk to keep about 256 blocks (see the `open_time` test).
fn block_size(disk_bytes: usize) -> usize {
    (disk_bytes / 256)
        .next_power_of_two()
        .clamp(1 << 20, 16 << 20)
}

/// How a process caches. The memory and disk sizes are the `segments` cache; the metadata
/// cache has its own. Clones share one opened cache, so every reader of a process that was
/// given clones of one config uses the same Foyer caches; a directory must never be opened
/// twice. With a directory the caches live in its `segments/` and `metadata/` subdirectories.
#[derive(Clone, Debug)]
pub struct CacheConfig {
    pub memory_bytes: usize,
    pub disk_dir: Option<PathBuf>,
    pub disk_bytes: usize,
    /// Memory and disk of the metadata cache (the disk only with `disk_dir`).
    pub metadata_memory_bytes: usize,
    pub metadata_disk_bytes: usize,
    opened: Arc<OnceCell<SegmentCache>>,
}

impl Default for CacheConfig {
    fn default() -> Self {
        CacheConfig::memory(256 << 20)
    }
}

impl CacheConfig {
    /// A memory-only cache of `memory_bytes` for segments, plus the default metadata cache.
    pub fn memory(memory_bytes: usize) -> Self {
        CacheConfig {
            memory_bytes,
            disk_dir: None,
            disk_bytes: 0,
            metadata_memory_bytes: 32 << 20,
            metadata_disk_bytes: 256 << 20,
            opened: Arc::default(),
        }
    }

    /// A segments cache of `memory_bytes` over a disk tier of `disk_bytes` in `dir`, which
    /// belongs to this cache alone, plus the default metadata cache in the same directory.
    pub fn with_disk(memory_bytes: usize, dir: impl Into<PathBuf>, disk_bytes: usize) -> Self {
        CacheConfig {
            disk_dir: Some(dir.into()),
            disk_bytes,
            ..CacheConfig::memory(memory_bytes)
        }
    }

    /// Sets the memory and disk budgets of the metadata cache.
    pub fn with_metadata(mut self, memory_bytes: usize, disk_bytes: usize) -> Self {
        self.metadata_memory_bytes = memory_bytes;
        self.metadata_disk_bytes = disk_bytes;
        self
    }

    /// The caches this config describes: opened by the first call, shared by later ones and by
    /// clones of the config.
    pub async fn open(&self) -> io::Result<SegmentCache> {
        self.opened
            .get_or_try_init(|| SegmentCache::build(self, Tuning::for_disk(self.disk_bytes)))
            .await
            .cloned()
    }

    /// Finishes the pending disk writes of the opened caches, if any. Call it before the
    /// process exits or the directory is opened again; the config's caches are unusable after.
    pub async fn close(&self) -> io::Result<()> {
        match self.opened.get() {
            Some(cache) => cache.close().await,
            None => Ok(()),
        }
    }
}

/// Foyer's disk engine knobs; [`Tuning::for_disk`] is what production uses.
#[derive(Clone, Copy, Debug)]
struct Tuning {
    block_size: usize,
    buffer_pool: usize,
    submit_queue: usize,
}

impl Tuning {
    fn for_disk(disk_bytes: usize) -> Self {
        let block_size = block_size(disk_bytes);
        let buffer_pool = (64 << 20).max(2 * block_size);
        Tuning {
            block_size,
            buffer_pool,
            submit_queue: 4 * buffer_pool,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Marker {
    layout: u32,
    block_size: usize,
    disk_bytes: usize,
}

/// Wipes Foyer's files from `dir` unless its marker says another cache with the same layout,
/// block size and capacity wrote them, then writes the marker. Returns the files wiped.
fn prepare_dir(dir: &Path, want: &Marker) -> io::Result<usize> {
    std::fs::create_dir_all(dir)?;
    let marker = dir.join(MARKER);
    let have: Option<Marker> = std::fs::read(&marker)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok());
    if have.as_ref() == Some(want) {
        return Ok(0);
    }
    let mut wiped = 0;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|n| n.starts_with(FOYER_FILE_PREFIX))
        {
            std::fs::remove_file(entry.path())?;
            wiped += 1;
        }
    }
    if wiped > 0 {
        eprintln!(
            "cache: {} was written with another block size, capacity or layout ({have:?}, now \
             {want:?}); wiped {wiped} file(s) and starting empty",
            dir.display()
        );
    }
    let tmp = dir.join(format!("{MARKER}.tmp"));
    std::fs::write(&tmp, serde_json::to_vec(want).map_err(io::Error::other)?)?;
    std::fs::rename(tmp, marker)?;
    Ok(wiped)
}

/// A mixtrics registry that keeps Foyer's counters in memory so the cache can report them.
/// Gauges and histograms are dropped.
#[derive(Debug, Default)]
struct CounterRegistry {
    counters: Arc<Mutex<HashMap<String, Arc<AtomicU64>>>>,
}

#[derive(Debug)]
struct Counter(Arc<AtomicU64>);

impl CounterOps for Counter {
    fn increase(&self, val: u64) {
        self.0.fetch_add(val, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct CounterVec {
    name: Cow<'static, str>,
    counters: Arc<Mutex<HashMap<String, Arc<AtomicU64>>>>,
}

impl CounterVecOps for CounterVec {
    fn counter(&self, labels: &[Cow<'static, str>]) -> BoxedCounter {
        let key = counter_key(&self.name, labels.iter().map(AsRef::as_ref));
        let mut map = self.counters.lock().unwrap_or_else(PoisonError::into_inner);
        Box::new(Counter(map.entry(key).or_default().clone()))
    }
}

fn counter_key<'a>(name: &str, labels: impl Iterator<Item = &'a str>) -> String {
    labels.fold(name.to_string(), |k, l| format!("{k}:{l}"))
}

impl RegistryOps for CounterRegistry {
    fn register_counter_vec(
        &self,
        name: Cow<'static, str>,
        _: Cow<'static, str>,
        _: &'static [&'static str],
    ) -> BoxedCounterVec {
        Box::new(CounterVec {
            name,
            counters: self.counters.clone(),
        })
    }

    fn register_gauge_vec(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        labels: &'static [&'static str],
    ) -> BoxedGaugeVec {
        NoopMetricsRegistry.register_gauge_vec(name, desc, labels)
    }

    fn register_histogram_vec(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        labels: &'static [&'static str],
    ) -> BoxedHistogramVec {
        NoopMetricsRegistry.register_histogram_vec(name, desc, labels)
    }

    fn register_histogram_vec_with_buckets(
        &self,
        name: Cow<'static, str>,
        desc: Cow<'static, str>,
        labels: &'static [&'static str],
        buckets: Vec<f64>,
    ) -> BoxedHistogramVec {
        NoopMetricsRegistry.register_histogram_vec_with_buckets(name, desc, labels, buckets)
    }
}

/// Writes Foyer declined: its submit queue or a flusher's buffer was full, so the entry
/// stays in memory only and is fetched again once evicted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DroppedWrites {
    /// `storage_queue_channel_overflow`: the submit queue was over its threshold.
    pub channel: u64,
    /// `storage_queue_buffer_overflow`: no free buffer in a flusher's pool.
    pub buffer: u64,
}

/// Counters of one cache class. Hits and misses of `segments` are the reader's block lookups;
/// those of `metadata` are whole objects. Dropped writes are Foyer's, for the whole class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct ClassStats {
    pub memory_hits: u64,
    pub disk_hits: u64,
    /// Lookups that found nothing, so the store was read.
    pub misses: u64,
    /// Writes to the disk tier that Foyer declined because its submit queue was full
    /// (`storage_queue_channel_overflow`).
    pub dropped_writes_channel: u64,
    /// Writes Foyer declined because no flusher buffer was free
    /// (`storage_queue_buffer_overflow`).
    pub dropped_writes_buffer: u64,
}

/// One Foyer hybrid cache: a class of objects with its own budgets.
#[derive(Debug)]
struct Class {
    cache: HybridCache<String, Bytes>,
    /// Bytes the class can hold: the disk if there is one, else memory.
    capacity: u64,
    has_disk: bool,
    counters: Arc<Mutex<HashMap<String, Arc<AtomicU64>>>>,
    /// Orders inserts; see [`Class::insert_entry`].
    writes: Mutex<()>,
    memory_hits: AtomicU64,
    disk_hits: AtomicU64,
    misses: AtomicU64,
}

impl Class {
    /// A class of `memory_bytes`, with a disk tier of `disk_bytes` in `dir` if given.
    async fn build(
        name: &'static str,
        memory_bytes: usize,
        disk: Option<(PathBuf, usize)>,
        tuning: Tuning,
    ) -> io::Result<Class> {
        let registry = CounterRegistry::default();
        let counters = registry.counters.clone();
        // Foyer splits the memory budget over its shards: a small cache gets one.
        let shards = (memory_bytes >> 22).clamp(1, 8);
        let shards = 1 << shards.ilog2();
        let builder = HybridCacheBuilder::new()
            .with_name(name)
            .with_policy(HybridCachePolicy::WriteOnInsertion)
            .with_metrics_registry(Box::new(registry))
            .memory(memory_bytes)
            .with_shards(shards)
            // Plain LRU, as the old RAM tier was: no high-priority pool.
            .with_eviction_config(LruConfig {
                high_priority_pool_ratio: 0.0,
            })
            .with_weighter(|key: &String, value: &Bytes| key.len() + value.len())
            .storage();
        let (cache, capacity, has_disk) = match disk {
            None => (
                builder.build().await.map_err(io::Error::other)?,
                memory_bytes as u64,
                false,
            ),
            Some((dir, disk_bytes)) => {
                if disk_bytes < MIN_DISK_BYTES {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "a cache needs at least 16 MiB of disk space",
                    ));
                }
                let want = Marker {
                    layout: LAYOUT,
                    block_size: tuning.block_size,
                    disk_bytes,
                };
                let prepared = dir.clone();
                tokio::task::spawn_blocking(move || prepare_dir(&prepared, &want))
                    .await
                    .map_err(io::Error::other)??;
                let device = FsDeviceBuilder::new(&dir)
                    .with_capacity(disk_bytes)
                    .build()
                    .map_err(io::Error::other)?;
                let engine = BlockEngineConfig::new(device)
                    .with_block_size(tuning.block_size)
                    .with_recover_concurrency(RECOVER_CONCURRENCY)
                    .with_flushers(FLUSHERS)
                    .with_buffer_pool_size(tuning.buffer_pool)
                    .with_submit_queue_size_threshold(tuning.submit_queue);
                let cache = builder
                    .with_io_engine_config(PsyncIoEngineConfig::new())
                    .with_engine_config(engine)
                    .build()
                    .await
                    .map_err(io::Error::other)?;
                (cache, disk_bytes as u64, true)
            }
        };
        Ok(Class {
            cache,
            capacity,
            has_disk,
            counters,
            writes: Mutex::new(()),
            memory_hits: AtomicU64::new(0),
            disk_hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        })
    }

    fn dropped_writes(&self) -> DroppedWrites {
        let get = |op: &str| {
            let key = counter_key(
                "foyer_storage_inner_op_total",
                [self.cache.name(), op].into_iter(),
            );
            let map = self.counters.lock().unwrap_or_else(PoisonError::into_inner);
            map.get(&key).map_or(0, |c| c.load(Ordering::Relaxed))
        };
        DroppedWrites {
            channel: get("channel_overflow"),
            buffer: get("buffer_overflow"),
        }
    }

    fn stats(&self) -> ClassStats {
        let dropped = self.dropped_writes();
        ClassStats {
            memory_hits: self.memory_hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            dropped_writes_channel: dropped.channel,
            dropped_writes_buffer: dropped.buffer,
        }
    }

    /// Foyer numbers entries as they are inserted and, when it reopens a directory, stops
    /// reading a disk block at the first entry whose number is lower than the one before.
    /// Concurrent inserts can reach its write queue out of order and lose the rest of the
    /// block on restart, so inserts are serialized here.
    fn insert_entry(&self, key: String, value: Bytes) {
        let _order = self.writes.lock().unwrap_or_else(PoisonError::into_inner);
        self.cache.insert(key, value);
    }

    /// Caches the chunks of a small object. Does not wait for the disk.
    fn insert(&self, url: &str, bytes: &Bytes) {
        let size = bytes.len() as u64;
        for (i, chunk) in bytes.chunks(CHUNK).enumerate() {
            self.insert_entry(format!("{size}:{i}:{url}"), Bytes::copy_from_slice(chunk));
        }
    }

    async fn read(&self, url: &str, size: u64, range: Range<u64>) -> Option<Vec<u8>> {
        if range.is_empty() {
            return Some(Vec::new());
        }
        let chunk_len = CHUNK as u64;
        let mut out = Vec::new();
        for i in range.start / chunk_len..=(range.end - 1) / chunk_len {
            let key = format!("{size}:{i}:{url}");
            let entry = self.cache.get(&key).await.ok()??;
            let start = i * chunk_len;
            let from = range.start.saturating_sub(start) as usize;
            let to = (range.end - start).min(chunk_len) as usize;
            out.extend_from_slice(entry.value().get(from..to)?);
        }
        Some(out)
    }
}

/// The shared cache handle; cloning is cheap.
///
/// Two independent Foyer caches, so one class of data never evicts the other:
/// `segments` holds segment blocks and deletion vectors, which live until a merge deletes
/// the segment, and `metadata` holds Iceberg metadata files, manifest lists and manifests,
/// which a later snapshot supersedes.
///
/// Keys are immutable object identities: the object path plus the block number, or the
/// offset and length of a DV. A new snapshot does not rewrite segments, so nothing is removed
/// because a snapshot appeared: refreshing a reader, pruning its open segments and dropping a
/// `View` never remove entries. Only Foyer's own eviction does, and the same segment is still
/// served to the next snapshot. `root.json` is mutable and is never cached.
#[derive(Clone, Debug)]
pub struct SegmentCache {
    segments: Arc<Class>,
    metadata: Arc<Class>,
}

impl SegmentCache {
    async fn build(config: &CacheConfig, tuning: Tuning) -> io::Result<Self> {
        let (seg_dir, meta_dir) = match &config.disk_dir {
            Some(dir) => {
                let root = dir.clone();
                tokio::task::spawn_blocking(move || clean_legacy_root(&root))
                    .await
                    .map_err(io::Error::other)??;
                (
                    Some((dir.join("segments"), config.disk_bytes)),
                    Some((dir.join("metadata"), config.metadata_disk_bytes)),
                )
            }
            None => (None, None),
        };
        let segments = Class::build("segments", config.memory_bytes, seg_dir, tuning).await?;
        let metadata = Class::build(
            "metadata",
            config.metadata_memory_bytes,
            meta_dir,
            Tuning::for_disk(config.metadata_disk_bytes),
        )
        .await?;
        Ok(Self {
            segments: Arc::new(segments),
            metadata: Arc::new(metadata),
        })
    }

    /// Whether segment blocks missing from memory can be on a disk tier.
    pub(crate) fn has_disk(&self) -> bool {
        self.segments.has_disk
    }

    /// Bytes held by the segments cache's memory tier.
    pub fn memory_bytes(&self) -> usize {
        self.segments.cache.memory().usage()
    }

    /// Bytes held by the metadata cache's memory tier.
    pub fn metadata_memory_bytes(&self) -> usize {
        self.metadata.cache.memory().usage()
    }

    /// Writes that the segments cache's disk tier declined so far.
    pub fn dropped_writes(&self) -> DroppedWrites {
        self.segments.dropped_writes()
    }

    /// Counters of the metadata cache, for every user of this cache.
    pub fn metadata_stats(&self) -> ClassStats {
        self.metadata.stats()
    }

    /// Immutable metadata is cached whole under its path. Use a length record so even a large
    /// manifest can be recovered in bounded cache entries.
    pub(crate) async fn metadata(&self, path: &str) -> Option<Bytes> {
        let class = &self.metadata;
        let key = format!("metadata-length:{path}");
        let found = async {
            let entry = class.cache.get(&key).await.ok()??;
            let size = u64::from_le_bytes(entry.value().as_ref().try_into().ok()?);
            let bytes = class.read(path, size, 0..size).await?;
            Some((Bytes::from(bytes), entry.source()))
        }
        .await;
        match found {
            Some((bytes, source)) => {
                let hits = match source {
                    Source::Memory => &class.memory_hits,
                    _ => &class.disk_hits,
                };
                hits.fetch_add(1, Ordering::Relaxed);
                Some(bytes)
            }
            None => {
                class.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    pub(crate) fn cache_metadata(&self, path: &str, bytes: &Bytes) {
        let size = bytes.len() as u64;
        if size > self.metadata.capacity {
            return;
        }
        self.metadata.insert(path, bytes);
        self.metadata.insert_entry(
            format!("metadata-length:{path}"),
            Bytes::copy_from_slice(&size.to_le_bytes()),
        );
    }

    /// Bytes the segments cache holds at most: the disk budget, or the memory budget without a
    /// disk. A deletion vector larger than this is not cached.
    pub(crate) fn capacity(&self) -> u64 {
        self.segments.capacity
    }

    /// Finishes pending writes before shutting down the caches.
    pub async fn close(&self) -> io::Result<()> {
        let segments = self.segments.cache.close().await.map_err(io::Error::other);
        let metadata = self.metadata.cache.close().await.map_err(io::Error::other);
        segments.and(metadata)
    }

    fn block_key(url: &str, size: u64, block: u64) -> String {
        format!("b:{size}:{block}:{url}")
    }

    /// One block of the object `url` of `size` bytes, if the memory tier has it. Never waits.
    pub(crate) fn block_in_memory(&self, url: &str, size: u64, block: u64) -> Option<Bytes> {
        let key = Self::block_key(url, size, block);
        Some(self.segments.cache.memory().get(&key)?.value().clone())
    }

    /// One block, if the cache has it, and whether Foyer served it from its memory tier or
    /// from disk. A block read from disk is promoted to memory.
    pub(crate) async fn block(&self, url: &str, size: u64, block: u64) -> Option<(Bytes, Source)> {
        let entry = self
            .segments
            .cache
            .get(&Self::block_key(url, size, block))
            .await
            .ok()??;
        Some((entry.value().clone(), entry.source()))
    }

    /// Caches a block. The disk write finishes in the background; a block that Foyer declines
    /// is fetched again on its next miss.
    pub(crate) fn put_block(&self, url: &str, size: u64, block: u64, bytes: Bytes) {
        self.segments
            .insert_entry(Self::block_key(url, size, block), bytes);
    }

    /// Caches a small object of the segments class (a deletion vector) as chunks.
    pub(crate) fn insert(&self, url: &str, bytes: &Bytes) {
        self.segments.insert(url, bytes);
    }

    pub(crate) async fn read(&self, url: &str, size: u64, range: Range<u64>) -> Option<Vec<u8>> {
        self.segments.read(url, size, range).await
    }
}

/// Removes what an older layout left at the top of the cache directory, where the caches
/// now use the `segments/` and `metadata/` subdirectories.
fn clean_legacy_root(dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or_default();
        if entry.file_type()?.is_file() && (name.starts_with(FOYER_FILE_PREFIX) || name == MARKER) {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn open(dir: &Path, disk_mib: usize, memory: usize) -> SegmentCache {
        CacheConfig::with_disk(memory, dir, disk_mib << 20)
            .open()
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reads_cached_ranges_after_reopening_with_less_memory_than_the_object() {
        let dir = tempfile::tempdir().unwrap();
        let data = Bytes::from(vec![1; 1 << 20]);
        let size = data.len() as u64;
        let cache = open(dir.path(), 32, 256 << 10).await;
        cache.insert("file:///one", &data);
        cache.close().await.unwrap();
        drop(cache);

        let reopened = open(dir.path(), 32, 256 << 10).await;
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
        let cache = open(dir.path(), 32, 1 << 20).await;
        cache.put_block("file:///one", 100, 0, Bytes::from_static(b"abc"));
        let (bytes, _) = cache.block("file:///one", 100, 0).await.unwrap();
        assert_eq!(bytes, Bytes::from_static(b"abc"));
        assert_eq!(cache.block("file:///one", 101, 0).await, None);
        assert_eq!(cache.block("file:///one", 100, 1).await, None);
        cache.close().await.unwrap();
    }

    /// Without a directory the same API runs on the memory tier alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn memory_only_cache_serves_blocks_and_metadata() {
        let cache = CacheConfig::memory(8 << 20).open().await.unwrap();
        assert!(!cache.has_disk());
        cache.put_block("file:///one", 100, 0, Bytes::from_static(b"abc"));
        assert_eq!(
            cache.block_in_memory("file:///one", 100, 0),
            Some(Bytes::from_static(b"abc"))
        );
        let (bytes, source) = cache.block("file:///one", 100, 0).await.unwrap();
        assert_eq!(
            (bytes, source),
            (Bytes::from_static(b"abc"), Source::Memory)
        );
        let meta = Bytes::from(vec![7; 3 * CHUNK + 5]);
        cache.cache_metadata("file:///m", &meta);
        assert_eq!(cache.metadata("file:///m").await, Some(meta));
        assert_eq!(cache.dropped_writes(), DroppedWrites::default());
        cache.close().await.unwrap();
    }

    /// Clones of one config open one cache.
    #[tokio::test]
    async fn clones_of_a_config_share_one_cache() {
        let config = CacheConfig::memory(8 << 20);
        let a = config.clone().open().await.unwrap();
        a.put_block("file:///one", 100, 0, Bytes::from_static(b"abc"));
        let b = config.open().await.unwrap();
        assert!(b.block_in_memory("file:///one", 100, 0).is_some());
    }

    /// Foyer drops the tail of a disk block on restart if its entries were queued out of
    /// order, which concurrent inserts do; `insert_entry` orders them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_block_writes_survive_a_restart() {
        for _ in 0..10 {
            let dir = tempfile::tempdir().unwrap();
            let cache = open(dir.path(), 32, 512 << 10).await;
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
            let cache = open(dir.path(), 32, 512 << 10).await;
            for seg in 0..3u64 {
                for i in 0..40u64 {
                    let url = format!("file:///seg{seg}");
                    assert!(cache.block(&url, 1 << 30, i).await.is_some(), "{url} {i}");
                }
            }
            cache.close().await.unwrap();
        }
    }

    /// A directory written with another block size (here, another capacity) is wiped and
    /// opens empty; the same settings keep its contents.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_changed_block_size_wipes_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let cache = open(dir.path(), 32, 1 << 20).await;
        cache.put_block("file:///one", 100, 0, Bytes::from_static(b"abc"));
        cache.close().await.unwrap();
        drop(cache);

        let same = open(dir.path(), 32, 1 << 20).await;
        assert!(same.block("file:///one", 100, 0).await.is_some());
        same.close().await.unwrap();
        drop(same);

        // 1 GiB uses 4 MiB blocks instead of 1 MiB.
        let tuning = Tuning::for_disk(1 << 30);
        assert_ne!(tuning.block_size, Tuning::for_disk(32 << 20).block_size);
        let config = CacheConfig::with_disk(1 << 20, dir.path(), 1 << 30);
        let bigger = config.open().await.unwrap();
        assert!(bigger.block("file:///one", 100, 0).await.is_none());
        bigger.close().await.unwrap();
        drop(bigger);
        let marker: Marker = serde_json::from_slice(
            &std::fs::read(dir.path().join("segments").join(MARKER)).unwrap(),
        )
        .unwrap();
        assert_eq!(marker.block_size, tuning.block_size);
        // The metadata cache has its own marker, from its own disk budget (256 MiB: 1 MiB).
        let meta: Marker = serde_json::from_slice(
            &std::fs::read(dir.path().join("metadata").join(MARKER)).unwrap(),
        )
        .unwrap();
        assert_eq!(meta.block_size, Tuning::for_disk(256 << 20).block_size);

        // The wipe is not repeated: what the new block size wrote survives a restart.
        let again = CacheConfig::with_disk(1 << 20, dir.path(), 1 << 30)
            .open()
            .await
            .unwrap();
        again.put_block("file:///two", 100, 0, Bytes::from_static(b"xyz"));
        again.close().await.unwrap();
        drop(again);
        let last = CacheConfig::with_disk(1 << 20, dir.path(), 1 << 30)
            .open()
            .await
            .unwrap();
        assert!(last.block("file:///two", 100, 0).await.is_some());
        last.close().await.unwrap();
    }

    /// Metadata churn beyond the metadata budget never evicts a segment block, and the metadata
    /// cache stays within its own budget.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_flood_of_metadata_leaves_segment_blocks_cached() {
        let config = CacheConfig::memory(8 << 20).with_metadata(1 << 20, 0);
        let cache = config.open().await.unwrap();
        for i in 0..64u64 {
            cache.put_block(
                "file:///seg",
                1 << 30,
                i,
                Bytes::from(vec![i as u8; 16 << 10]),
            );
        }
        // 200 x 64 KiB is 12 MiB of metadata through a 1 MiB cache.
        for i in 0..200 {
            let bytes = Bytes::from(vec![i as u8; 64 << 10]);
            cache.cache_metadata(&format!("file:///meta/{i}.avro"), &bytes);
        }
        assert!(cache.metadata_memory_bytes() <= 1 << 20);
        for i in 0..64u64 {
            assert!(
                cache.block_in_memory("file:///seg", 1 << 30, i).is_some(),
                "block {i} was evicted by metadata"
            );
        }
        // Old metadata went; the newest is there; both lookups were counted as such.
        assert!(cache.metadata("file:///meta/0.avro").await.is_none());
        assert!(cache.metadata("file:///meta/199.avro").await.is_some());
        let stats = cache.metadata_stats();
        assert_eq!((stats.memory_hits, stats.misses), (1, 1));
        cache.close().await.unwrap();
    }

    /// A directory without a marker (an older build wrote it) is wiped too.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_directory_without_a_marker_is_wiped() {
        let dir = tempfile::tempdir().unwrap();
        let cache = open(dir.path(), 32, 1 << 20).await;
        cache.put_block("file:///one", 100, 0, Bytes::from_static(b"abc"));
        cache.close().await.unwrap();
        drop(cache);
        std::fs::remove_file(dir.path().join("segments").join(MARKER)).unwrap();
        let reopened = open(dir.path(), 32, 1 << 20).await;
        assert!(reopened.block("file:///one", 100, 0).await.is_none());
        reopened.close().await.unwrap();
    }

    /// Flooding a tiny buffer pool and submit queue makes Foyer decline writes, and the
    /// cache reports them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn declined_writes_are_counted() {
        let dir = tempfile::tempdir().unwrap();
        let config = CacheConfig::with_disk(1 << 20, dir.path(), 64 << 20);
        let tuning = Tuning {
            block_size: 1 << 20,
            buffer_pool: 1 << 20,
            submit_queue: 1 << 10,
        };
        let cache = SegmentCache::build(&config, tuning).await.unwrap();
        assert_eq!(cache.dropped_writes(), DroppedWrites::default());
        for i in 0..4000u64 {
            cache.put_block("file:///o", 1 << 30, i, Bytes::from(vec![1u8; 16 << 10]));
        }
        let dropped = cache.dropped_writes();
        assert!(dropped.channel + dropped.buffer > 0, "{dropped:?}");
        cache.close().await.unwrap();
    }

    /// Measures cache open against disk size, Foyer block size and recovery concurrency,
    /// empty and populated. Run with
    /// `cargo test --release --lib open_time -- --ignored --nocapture`.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore]
    async fn open_time_by_disk_size() {
        for mib in [64usize, 1024, 4096] {
            let dir = tempfile::tempdir().unwrap();
            let config = || CacheConfig::with_disk(8 << 20, dir.path(), mib << 20);
            let t = std::time::Instant::now();
            let cache = config().open().await.unwrap();
            let empty = t.elapsed();
            for i in 0..64u64 {
                cache.put_block("file:///o", 1 << 30, i, Bytes::from(vec![1u8; 16 << 10]));
            }
            cache.close().await.unwrap();
            drop(cache);
            let t = std::time::Instant::now();
            let cache = config().open().await.unwrap();
            let populated = t.elapsed();
            let hit = cache.block("file:///o", 1 << 30, 63).await.is_some();
            cache.close().await.unwrap();
            println!(
                "disk {mib} MiB block {} MiB: empty {empty:?}, populated {populated:?}, hit {hit}",
                block_size(mib << 20) >> 20
            );
        }
    }
}
