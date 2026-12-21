//! The cache: two Foyer hybrid caches with independent budgets. In each, the memory tier is
//! the RAM cache and the optional disk tier is the SSD cache; without a directory they run
//! memory-only through the same API. `segments` holds segment blocks (the unit of
//! [`crate::index::cache::BlockCache`], which fetches the blocks it misses) and deletion
//! vectors; `metadata` holds Iceberg metadata files, manifest lists and manifests. Small
//! objects are stored as 64 KiB chunks with a length record.
//!
//! Sizing follows SlateDB's guide to Foyer: the disk is divided into about 256 blocks (1 to
//! 16 MiB), four flushers write them, the buffer pool is at least twice a block (and at least
//! 64 MiB for segments, 16 MiB for metadata), and the submit queue holds four buffer pools; see
//! [`Tuning::for_disk`]. Inserts are written on insertion, so a crash loses
//! little. A marker file in the directory records the block size and layout; a directory that
//! another layout wrote is wiped on open. A `LOCK` file holds an exclusive `flock` for the
//! cache's lifetime, so a second cache on the same directory fails to open instead of
//! corrupting it.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::File;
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
const LAYOUT: u32 = 2;
const MARKER: &str = "spock-cache.json";
const LOCK: &str = "LOCK";
/// Buffer pool floor of the segments class; see [`Tuning::for_disk`].
const SEGMENT_POOL_FLOOR: usize = 64 << 20;
/// Buffer pool floor of the metadata class, which writes little and rarely.
const METADATA_POOL_FLOOR: usize = 16 << 20;
/// Bytes charged to the memory budget per entry on top of its value, for the key and the
/// entry's own bookkeeping.
const ENTRY_OVERHEAD: usize = 64;

/// What identifies an entry of a Foyer cache: an immutable object (by URL) and a block of it,
/// a chunk of a small object, or the length record of a metadata object. The URL is an
/// `Arc<str>` made once per segment, so a lookup clones a pointer and allocates nothing.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(crate) enum CacheKey {
    Block {
        url: Arc<str>,
        size: u64,
        block: u64,
    },
    /// A 64 KiB chunk of a deletion vector (segments class) or a metadata file (metadata
    /// class). `size` is the whole object's.
    Chunk {
        url: Arc<str>,
        size: u64,
        chunk: u64,
    },
    /// The length of a metadata object, the entry a lookup of it starts from.
    Length { url: Arc<str> },
}
/// Prefix of the device files Foyer writes into the directory.
const FOYER_FILE_PREFIX: &str = "foyer-storage-direct-fs-";

/// Foyer opens a directory by scanning every disk block, about 80 ms per GiB at 1 MiB blocks,
/// so the block size grows with the disk to keep about 256 blocks (see the `open_time` test).
fn block_size(disk_bytes: usize) -> usize {
    (disk_bytes / 256)
        .next_power_of_two()
        .clamp(1 << 20, 16 << 20)
}

fn write_u64(w: &mut impl io::Write, v: u64) -> foyer::Result<()> {
    w.write_all(&v.to_le_bytes())
        .map_err(foyer::Error::io_error)
}

fn read_u64(r: &mut impl io::Read) -> foyer::Result<u64> {
    let mut b = [0u8; 8];
    r.read_exact(&mut b).map_err(foyer::Error::io_error)?;
    Ok(u64::from_le_bytes(b))
}

/// The disk form of a key: a tag byte, the URL (length, bytes), then the numbers.
impl foyer::Code for CacheKey {
    fn encode(&self, w: &mut impl io::Write) -> foyer::Result<()> {
        let (tag, url, nums): (u8, &Arc<str>, &[u64]) = match self {
            CacheKey::Block { url, size, block } => (0, url, &[*size, *block]),
            CacheKey::Chunk { url, size, chunk } => (1, url, &[*size, *chunk]),
            CacheKey::Length { url } => (2, url, &[]),
        };
        w.write_all(&[tag]).map_err(foyer::Error::io_error)?;
        write_u64(w, url.len() as u64)?;
        w.write_all(url.as_bytes())
            .map_err(foyer::Error::io_error)?;
        nums.iter().try_for_each(|n| write_u64(w, *n))
    }

    fn decode(r: &mut impl io::Read) -> foyer::Result<Self> {
        let parse = |what: &str| foyer::Error::new(foyer::ErrorKind::Parse, what.to_string());
        let mut tag = [0u8; 1];
        r.read_exact(&mut tag).map_err(foyer::Error::io_error)?;
        let len = usize::try_from(read_u64(r)?).map_err(|_| parse("key length"))?;
        if len > 1 << 20 {
            return Err(parse("key length"));
        }
        let mut url = vec![0u8; len];
        r.read_exact(&mut url).map_err(foyer::Error::io_error)?;
        let url: Arc<str> = String::from_utf8(url).map_err(|_| parse("key url"))?.into();
        match tag[0] {
            0 => Ok(CacheKey::Block {
                url,
                size: read_u64(r)?,
                block: read_u64(r)?,
            }),
            1 => Ok(CacheKey::Chunk {
                url,
                size: read_u64(r)?,
                chunk: read_u64(r)?,
            }),
            2 => Ok(CacheKey::Length { url }),
            _ => Err(parse("key tag")),
        }
    }

    fn estimated_size(&self) -> usize {
        let url = match self {
            CacheKey::Block { url, .. }
            | CacheKey::Chunk { url, .. }
            | CacheKey::Length { url } => url.len(),
        };
        1 + 8 + url + 16
    }
}

/// How a process caches. The memory and disk sizes are the `segments` cache; the metadata
/// cache has its own. Clones share one opened cache, so every reader of a process that was
/// given clones of one config uses the same Foyer caches. The sizes are set by the
/// constructors and builder methods only, and a builder method returns a config with its own
/// (unopened) cache, so changing a clone never changes what the original opens. A directory
/// is locked while its cache is open: opening it twice fails. With a directory the caches
/// live in its `segments/` and `metadata/` subdirectories.
#[derive(Clone, Debug)]
pub struct CacheConfig {
    memory_bytes: usize,
    disk_dir: Option<PathBuf>,
    disk_bytes: usize,
    /// Memory and disk of the metadata cache (the disk only with `disk_dir`; 0 is memory-only).
    metadata_memory_bytes: usize,
    metadata_disk_bytes: usize,
    opened: Arc<tokio::sync::Mutex<Option<SegmentCache>>>,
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

    /// Sets the memory and disk budgets of the metadata cache. A disk budget of 0 keeps the
    /// metadata cache in memory even with a directory. The result opens its own caches.
    pub fn with_metadata(mut self, memory_bytes: usize, disk_bytes: usize) -> Self {
        self.metadata_memory_bytes = memory_bytes;
        self.metadata_disk_bytes = disk_bytes;
        self.opened = Arc::default();
        self
    }

    /// Memory of the segments cache in bytes.
    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes
    }

    /// The cache directory, if any.
    pub fn disk_dir(&self) -> Option<&Path> {
        self.disk_dir.as_deref()
    }

    /// Disk capacity of the segments cache in bytes (0 without a directory).
    pub fn disk_bytes(&self) -> usize {
        self.disk_bytes
    }

    /// The caches this config describes: opened by the first call, shared by later ones and by
    /// clones of the config. After [`CacheConfig::close`] the next call opens them again,
    /// from the directory's contents.
    pub async fn open(&self) -> io::Result<SegmentCache> {
        let mut opened = self.opened.lock().await;
        if let Some(cache) = &*opened {
            return Ok(cache.clone());
        }
        let cache =
            SegmentCache::build(self, Tuning::for_disk(self.disk_bytes, SEGMENT_POOL_FLOOR))
                .await?;
        *opened = Some(cache.clone());
        Ok(cache)
    }

    /// Finishes the pending disk writes of the opened caches, if any, and releases the
    /// directory. Call it before the process exits or the directory is opened again. Handles
    /// of the closed caches must not be used afterwards; a later [`CacheConfig::open`] opens
    /// new ones.
    pub async fn close(&self) -> io::Result<()> {
        let opened = self.opened.lock().await.take();
        match opened {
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
    /// The engine knobs of a class with `disk_bytes` of disk. With
    /// `block = clamp(next_power_of_two(disk / 256), 1 MiB, 16 MiB)`:
    ///
    /// - `buffer_pool = max(pool_floor, 2 * block)`; the floor is 64 MiB for segments and
    ///   16 MiB for metadata. Foyer fills it with write buffers outside the memory budget, so
    ///   it is the fixed per-process memory of a disk-backed class.
    /// - `submit_queue = 4 * buffer_pool`: the bytes of pending inserts above which Foyer
    ///   declines writes.
    ///
    /// For segments that is always a 64 MiB pool and a 256 MiB queue (2 * block is at most
    /// 32 MiB). For metadata it is a 16 MiB pool and a 64 MiB queue up to 2 GiB of disk, and
    /// a 32 MiB pool and 128 MiB queue above that.
    fn for_disk(disk_bytes: usize, pool_floor: usize) -> Self {
        let block_size = block_size(disk_bytes);
        let buffer_pool = pool_floor.max(2 * block_size);
        Tuning {
            block_size,
            buffer_pool,
            submit_queue: 4 * buffer_pool,
        }
    }
}

/// Takes the exclusive lock of a cache directory, creating the directory and its `LOCK` file.
/// Fails at once if another cache (this process or another) holds it. The lock lasts as long
/// as the returned file is open.
fn lock_dir(dir: &Path) -> io::Result<File> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join(LOCK);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            format!(
                "cache directory {} is in use by another cache (it holds {}); give each \
                 process its own --cache-dir",
                dir.display(),
                path.display()
            ),
        )),
        Err(std::fs::TryLockError::Error(e)) => Err(e),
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

/// Counters of one cache class. Hits and misses of `segments` are the reader's block lookups,
/// each block counted once per read; those of `metadata` are whole objects. Dropped writes
/// are Foyer's, for the whole class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct ClassStats {
    pub memory_hits: u64,
    pub disk_hits: u64,
    /// Blocks (segments) or objects (metadata) a reader asked for that the cache did not
    /// have and that came from the store. A block another read was already fetching counts as
    /// a miss for each read that waited for it, though only one GET is made.
    pub misses: u64,
    /// Blocks a coalesced GET fetched that nobody asked for (segments only; 0 for metadata).
    /// They are cached, but are not misses.
    pub gap_blocks: u64,
    /// Writes to the disk tier that Foyer declined because its submit queue was full
    /// (`storage_queue_channel_overflow`).
    pub dropped_writes_channel: u64,
    /// Writes Foyer declined because no flusher buffer was free
    /// (`storage_queue_buffer_overflow`).
    pub dropped_writes_buffer: u64,
}

/// Milliseconds spent in each phase of opening one cache class (see
/// [`SegmentCache::open_timings`]). Phases that a class does not have are 0.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub struct ClassOpenTimings {
    /// Handing `prepare_dir` to the blocking pool until it starts: the cost of the first
    /// blocking thread, or of waiting for one.
    pub prepare_spawn_ms: f64,
    /// `prepare_dir` itself: create the directory, read the marker, wipe or keep, write it.
    pub prepare_dir_ms: f64,
    /// `FsDeviceBuilder::build`.
    pub device_ms: f64,
    /// Foyer's `HybridCacheBuilder::build`: the block engine (one file per block created and
    /// sized, flushers started, write buffers allocated) and the recovery scan of every block.
    pub foyer_build_ms: f64,
    /// The whole `Class::build`.
    pub total_ms: f64,
}

/// Milliseconds spent opening a [`SegmentCache`], by phase. The phases partition `total_ms`;
/// the remainder is untimed builder setup.
#[derive(Clone, Copy, Debug, Default, PartialEq, serde::Serialize)]
pub struct OpenTimings {
    /// Handing the lock and legacy cleanup to the blocking pool until it starts.
    pub lock_spawn_ms: f64,
    /// `lock_dir` (create the directory, take the lock).
    pub lock_ms: f64,
    /// `clean_legacy_root`.
    pub clean_legacy_ms: f64,
    pub segments: ClassOpenTimings,
    pub metadata: ClassOpenTimings,
    /// The whole `SegmentCache::build`.
    pub total_ms: f64,
}

fn elapsed_ms(t: std::time::Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1e3
}

/// Whether the disk tier opens with direct I/O: `SPOCK_CACHE_DIRECT=1` or `true`, and only on
/// Linux, where Foyer offers it (`O_DIRECT | O_NOATIME`); elsewhere false. Any other set
/// value is ignored with one warning. Foyer's buffers are page-aligned and blocks are at
/// least 1 MiB, so nothing else here changes with it.
fn direct_io() -> bool {
    static WARN: std::sync::Once = std::sync::Once::new();
    let Ok(v) = std::env::var("SPOCK_CACHE_DIRECT") else {
        return false;
    };
    let on = match v.as_str() {
        "1" | "true" => true,
        "" | "0" | "false" => false,
        other => {
            WARN.call_once(|| {
                eprintln!("cache: ignoring SPOCK_CACHE_DIRECT={other:?} (use 1 or true)");
            });
            false
        }
    };
    on && cfg!(target_os = "linux")
}

/// One Foyer hybrid cache: a class of objects with its own budgets.
#[derive(Debug)]
struct Class {
    cache: HybridCache<CacheKey, Bytes>,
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
    ) -> io::Result<(Class, ClassOpenTimings)> {
        let t_total = std::time::Instant::now();
        let mut timings = ClassOpenTimings::default();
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
            .with_weighter(|_: &CacheKey, value: &Bytes| ENTRY_OVERHEAD + value.len())
            .storage();
        let (cache, capacity, has_disk) = match disk {
            None => {
                let t = std::time::Instant::now();
                let cache = builder.build().await.map_err(io::Error::other)?;
                timings.foyer_build_ms = elapsed_ms(t);
                (cache, memory_bytes as u64, false)
            }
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
                let t_spawn = std::time::Instant::now();
                let (spawn_ms, prepare_ms) = tokio::task::spawn_blocking(move || {
                    let spawn_ms = elapsed_ms(t_spawn);
                    let t = std::time::Instant::now();
                    prepare_dir(&prepared, &want).map(|_| (spawn_ms, elapsed_ms(t)))
                })
                .await
                .map_err(io::Error::other)??;
                timings.prepare_spawn_ms = spawn_ms;
                timings.prepare_dir_ms = prepare_ms;
                let t = std::time::Instant::now();
                let device = FsDeviceBuilder::new(&dir).with_capacity(disk_bytes);
                #[cfg(target_os = "linux")]
                let device = device.with_direct(direct_io());
                let device = device.build().map_err(io::Error::other)?;
                timings.device_ms = elapsed_ms(t);
                let engine = BlockEngineConfig::new(device)
                    .with_block_size(tuning.block_size)
                    .with_recover_concurrency(RECOVER_CONCURRENCY)
                    .with_flushers(FLUSHERS)
                    .with_buffer_pool_size(tuning.buffer_pool)
                    .with_submit_queue_size_threshold(tuning.submit_queue);
                let t = std::time::Instant::now();
                let cache = builder
                    .with_io_engine_config(PsyncIoEngineConfig::new())
                    .with_engine_config(engine)
                    .build()
                    .await
                    .map_err(io::Error::other)?;
                timings.foyer_build_ms = elapsed_ms(t);
                (cache, disk_bytes as u64, true)
            }
        };
        timings.total_ms = elapsed_ms(t_total);
        Ok((
            Class {
                cache,
                capacity,
                has_disk,
                counters,
                writes: Mutex::new(()),
                memory_hits: AtomicU64::new(0),
                disk_hits: AtomicU64::new(0),
                misses: AtomicU64::new(0),
            },
            timings,
        ))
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
            gap_blocks: 0,
            dropped_writes_channel: dropped.channel,
            dropped_writes_buffer: dropped.buffer,
        }
    }

    /// Foyer numbers entries as they are inserted and, when it reopens a directory, stops
    /// reading a disk block at the first entry whose number is lower than the one before.
    /// Concurrent inserts can reach its write queue out of order and lose the rest of the
    /// block on restart, so inserts are serialized here.
    /// Without a disk there is no write queue to order, so no lock is taken.
    fn insert_entry(&self, key: CacheKey, value: Bytes) {
        let _order = self
            .has_disk
            .then(|| self.writes.lock().unwrap_or_else(PoisonError::into_inner));
        self.cache.insert(key, value);
    }

    /// Caches the chunks of a small object. Does not wait for the disk.
    fn insert(&self, url: &Arc<str>, bytes: &Bytes) {
        let size = bytes.len() as u64;
        for (i, chunk) in bytes.chunks(CHUNK).enumerate() {
            let key = CacheKey::Chunk {
                url: url.clone(),
                size,
                chunk: i as u64,
            };
            self.insert_entry(key, Bytes::copy_from_slice(chunk));
        }
    }

    async fn read(&self, url: &Arc<str>, size: u64, range: Range<u64>) -> Option<Vec<u8>> {
        if range.is_empty() {
            return Some(Vec::new());
        }
        let chunk_len = CHUNK as u64;
        let mut out = Vec::new();
        for i in range.start / chunk_len..=(range.end - 1) / chunk_len {
            let key = CacheKey::Chunk {
                url: url.clone(),
                size,
                chunk: i,
            };
            let entry = self.cache.get(&key).await.ok()??;
            let start = i * chunk_len;
            let from = range.start.saturating_sub(start) as usize;
            let to = (range.end - start).min(chunk_len) as usize;
            out.extend_from_slice(entry.value().get(from..to)?);
        }
        Some(out)
    }
}

/// Metadata objects being fetched, by URL.
type InflightMap = Arc<Mutex<HashMap<Arc<str>, Arc<OnceCell<Bytes>>>>>;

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
    /// Metadata objects being fetched, so concurrent reads of one share the GET.
    inflight: InflightMap,
    /// The directory lock, held until [`SegmentCache::close`] or the last clone is dropped.
    lock: Arc<Mutex<Option<File>>>,
    timings: OpenTimings,
}

/// Removes a metadata fetch from the in-flight map when its last waiter leaves, or when it
/// has landed.
struct InflightGuard {
    map: InflightMap,
    url: Arc<str>,
    cell: Arc<OnceCell<Bytes>>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        let mut map = self.map.lock().unwrap_or_else(PoisonError::into_inner);
        // The map holds one reference and this guard another.
        let done = self.cell.initialized() || Arc::strong_count(&self.cell) <= 2;
        if done
            && map
                .get(&self.url)
                .is_some_and(|c| Arc::ptr_eq(c, &self.cell))
        {
            map.remove(&self.url);
        }
    }
}

impl SegmentCache {
    async fn build(config: &CacheConfig, tuning: Tuning) -> io::Result<Self> {
        let t_total = std::time::Instant::now();
        let mut timings = OpenTimings::default();
        let mut lock = None;
        let (seg_dir, meta_dir) = match &config.disk_dir {
            Some(dir) => {
                // Lock before anything is wiped: a directory in use is left alone.
                let root = dir.clone();
                let t_spawn = std::time::Instant::now();
                let (file, legacy, spawn_ms, lock_ms, clean_ms) =
                    tokio::task::spawn_blocking(move || {
                        let spawn_ms = elapsed_ms(t_spawn);
                        let t = std::time::Instant::now();
                        let file = lock_dir(&root)?;
                        let lock_ms = elapsed_ms(t);
                        let t = std::time::Instant::now();
                        clean_legacy_root(&root)
                            .map(|n| (file, n, spawn_ms, lock_ms, elapsed_ms(t)))
                    })
                    .await
                    .map_err(io::Error::other)??;
                timings.lock_spawn_ms = spawn_ms;
                timings.lock_ms = lock_ms;
                timings.clean_legacy_ms = clean_ms;
                if legacy > 0 {
                    eprintln!(
                        "cache: removed {legacy} legacy .blk file(s) of the old file tier from {}",
                        dir.display()
                    );
                }
                lock = Some(file);
                (
                    Some((dir.join("segments"), config.disk_bytes)),
                    (config.metadata_disk_bytes > 0)
                        .then(|| (dir.join("metadata"), config.metadata_disk_bytes)),
                )
            }
            None => (None, None),
        };
        let (segments, seg_timings) =
            Class::build("segments", config.memory_bytes, seg_dir, tuning).await?;
        let (metadata, meta_timings) = Class::build(
            "metadata",
            config.metadata_memory_bytes,
            meta_dir,
            Tuning::for_disk(config.metadata_disk_bytes, METADATA_POOL_FLOOR),
        )
        .await?;
        timings.segments = seg_timings;
        timings.metadata = meta_timings;
        timings.total_ms = elapsed_ms(t_total);
        Ok(Self {
            segments: Arc::new(segments),
            metadata: Arc::new(metadata),
            inflight: Arc::default(),
            lock: Arc::new(Mutex::new(lock)),
            timings,
        })
    }

    /// Whether the segments disk tier was opened with direct I/O (false without a disk tier
    /// and on non-Linux).
    pub fn direct_io(&self) -> bool {
        self.segments.has_disk && direct_io()
    }

    /// Where the time of opening this cache went, by phase.
    pub fn open_timings(&self) -> OpenTimings {
        self.timings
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
    /// manifest can be recovered in bounded cache entries. Does not count.
    async fn metadata_lookup(&self, path: &Arc<str>) -> Option<(Bytes, Source)> {
        let class = &self.metadata;
        let key = CacheKey::Length { url: path.clone() };
        let entry = class.cache.get(&key).await.ok()??;
        let size = u64::from_le_bytes(entry.value().as_ref().try_into().ok()?);
        let bytes = class.read(path, size, 0..size).await?;
        Some((Bytes::from(bytes), entry.source()))
    }

    /// [`SegmentCache::metadata_lookup`], counted as a hit or a miss.
    async fn metadata_counted(&self, path: &Arc<str>) -> Option<Bytes> {
        let class = &self.metadata;
        match self.metadata_lookup(path).await {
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

    #[cfg(test)]
    pub(crate) async fn metadata(&self, path: &str) -> Option<Bytes> {
        self.metadata_counted(&Arc::from(path)).await
    }

    /// The metadata object `path` from the cache, else from `fetch`, which is cached. Reads of
    /// one object that overlap share one fetch; if it fails, the next waiter tries again.
    pub(crate) async fn metadata_or_fetch<E, F, Fut>(
        &self,
        path: &str,
        fetch: F,
    ) -> Result<Bytes, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<Bytes, E>>,
    {
        let url: Arc<str> = Arc::from(path);
        if let Some(bytes) = self.metadata_counted(&url).await {
            return Ok(bytes);
        }
        let cell = self
            .inflight
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(url.clone())
            .or_default()
            .clone();
        let guard = InflightGuard {
            map: self.inflight.clone(),
            url: url.clone(),
            cell,
        };
        let bytes = guard
            .cell
            .get_or_try_init(|| async {
                // An earlier fetch may have landed between the miss and now.
                if let Some((bytes, _)) = self.metadata_lookup(&url).await {
                    return Ok(bytes);
                }
                let bytes = fetch().await?;
                self.cache_metadata(&url, &bytes);
                Ok(bytes)
            })
            .await?;
        Ok(bytes.clone())
    }

    pub(crate) fn cache_metadata(&self, path: &Arc<str>, bytes: &Bytes) {
        let size = bytes.len() as u64;
        if size > self.metadata.capacity {
            return;
        }
        self.metadata.insert(path, bytes);
        self.metadata.insert_entry(
            CacheKey::Length { url: path.clone() },
            Bytes::copy_from_slice(&size.to_le_bytes()),
        );
    }

    /// Bytes the segments cache holds at most: the disk budget, or the memory budget without a
    /// disk. A deletion vector larger than this is not cached.
    pub(crate) fn capacity(&self) -> u64 {
        self.segments.capacity
    }

    /// Finishes pending writes before shutting down the caches, then releases the directory
    /// lock.
    pub async fn close(&self) -> io::Result<()> {
        let segments = self.segments.cache.close().await.map_err(io::Error::other);
        let metadata = self.metadata.cache.close().await.map_err(io::Error::other);
        let lock = self
            .lock
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(file) = lock {
            let _ = file.unlock();
        }
        segments.and(metadata)
    }

    fn block_key(url: &Arc<str>, size: u64, block: u64) -> CacheKey {
        CacheKey::Block {
            url: url.clone(),
            size,
            block,
        }
    }

    /// One block of the object `url` of `size` bytes, if the memory tier has it. Never waits;
    /// clones a pointer and allocates nothing.
    pub(crate) fn block_in_memory(&self, url: &Arc<str>, size: u64, block: u64) -> Option<Bytes> {
        let key = Self::block_key(url, size, block);
        Some(self.segments.cache.memory().get(&key)?.value().clone())
    }

    /// One block, if the cache has it, and whether Foyer served it from its memory tier or
    /// from disk. A block read from disk is promoted to memory.
    pub(crate) async fn block(
        &self,
        url: &Arc<str>,
        size: u64,
        block: u64,
    ) -> Option<(Bytes, Source)> {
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
    pub(crate) fn put_block(&self, url: &Arc<str>, size: u64, block: u64, bytes: Bytes) {
        self.segments
            .insert_entry(Self::block_key(url, size, block), bytes);
    }

    /// Caches a small object of the segments class (a deletion vector) as chunks.
    pub(crate) fn insert(&self, url: &str, bytes: &Bytes) {
        self.segments.insert(&Arc::from(url), bytes);
    }

    pub(crate) async fn read(&self, url: &str, size: u64, range: Range<u64>) -> Option<Vec<u8>> {
        self.segments.read(&Arc::from(url), size, range).await
    }
}

/// Removes what an older layout left at the top of the cache directory, where the caches
/// now use the `segments/` and `metadata/` subdirectories, and the `<hex>-<size>-<n>.blk`
/// files of the removed file tier. Returns the number of `.blk` files removed.
fn clean_legacy_root(dir: &Path) -> io::Result<usize> {
    let mut blk = 0;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().unwrap_or_default();
        if !entry.file_type()?.is_file() {
            continue;
        }
        if name.starts_with(FOYER_FILE_PREFIX) || name == MARKER {
            std::fs::remove_file(entry.path())?;
        } else if is_legacy_block_file(name) {
            std::fs::remove_file(entry.path())?;
            blk += 1;
        }
    }
    Ok(blk)
}

/// `<hex>-<size>-<n>.blk` (or the older `<hex>-<n>.blk`), the file tier's block files.
fn is_legacy_block_file(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".blk") else {
        return false;
    };
    let mut parts = stem.split('-');
    let hex = parts.next().unwrap_or_default();
    let rest: Vec<_> = parts.collect();
    !hex.is_empty()
        && hex.bytes().all(|b| b.is_ascii_hexdigit())
        && (1..=2).contains(&rest.len())
        && rest
            .iter()
            .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn u(s: &str) -> Arc<str> {
        Arc::from(s)
    }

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
        cache.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        let (bytes, _) = cache.block(&u("file:///one"), 100, 0).await.unwrap();
        assert_eq!(bytes, Bytes::from_static(b"abc"));
        assert_eq!(cache.block(&u("file:///one"), 101, 0).await, None);
        assert_eq!(cache.block(&u("file:///one"), 100, 1).await, None);
        cache.close().await.unwrap();
    }

    /// Without a directory the same API runs on the memory tier alone.
    #[tokio::test(flavor = "multi_thread")]
    async fn memory_only_cache_serves_blocks_and_metadata() {
        let cache = CacheConfig::memory(8 << 20).open().await.unwrap();
        assert!(!cache.has_disk());
        cache.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        assert_eq!(
            cache.block_in_memory(&u("file:///one"), 100, 0),
            Some(Bytes::from_static(b"abc"))
        );
        let (bytes, source) = cache.block(&u("file:///one"), 100, 0).await.unwrap();
        assert_eq!(
            (bytes, source),
            (Bytes::from_static(b"abc"), Source::Memory)
        );
        let meta = Bytes::from(vec![7; 3 * CHUNK + 5]);
        cache.cache_metadata(&u("file:///m"), &meta);
        assert_eq!(cache.metadata("file:///m").await, Some(meta));
        assert_eq!(cache.dropped_writes(), DroppedWrites::default());
        cache.close().await.unwrap();
    }

    /// Clones of one config open one cache.
    #[tokio::test]
    async fn clones_of_a_config_share_one_cache() {
        let config = CacheConfig::memory(8 << 20);
        let a = config.clone().open().await.unwrap();
        a.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        let b = config.open().await.unwrap();
        assert!(b.block_in_memory(&u("file:///one"), 100, 0).is_some());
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
                            cache.put_block(&u(&format!("file:///seg{seg}")), 1 << 30, i, block);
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
                    let url = u(&format!("file:///seg{seg}"));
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
        cache.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        cache.close().await.unwrap();
        drop(cache);

        let same = open(dir.path(), 32, 1 << 20).await;
        assert!(same.block(&u("file:///one"), 100, 0).await.is_some());
        same.close().await.unwrap();
        drop(same);

        // 1 GiB uses 4 MiB blocks instead of 1 MiB.
        let tuning = Tuning::for_disk(1 << 30, SEGMENT_POOL_FLOOR);
        assert_ne!(
            tuning.block_size,
            Tuning::for_disk(32 << 20, SEGMENT_POOL_FLOOR).block_size
        );
        let config = CacheConfig::with_disk(1 << 20, dir.path(), 1 << 30);
        let bigger = config.open().await.unwrap();
        assert!(bigger.block(&u("file:///one"), 100, 0).await.is_none());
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
        assert_eq!(
            meta.block_size,
            Tuning::for_disk(256 << 20, METADATA_POOL_FLOOR).block_size
        );

        // The wipe is not repeated: what the new block size wrote survives a restart.
        let again = CacheConfig::with_disk(1 << 20, dir.path(), 1 << 30)
            .open()
            .await
            .unwrap();
        again.put_block(&u("file:///two"), 100, 0, Bytes::from_static(b"xyz"));
        again.close().await.unwrap();
        drop(again);
        let last = CacheConfig::with_disk(1 << 20, dir.path(), 1 << 30)
            .open()
            .await
            .unwrap();
        assert!(last.block(&u("file:///two"), 100, 0).await.is_some());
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
                &u("file:///seg"),
                1 << 30,
                i,
                Bytes::from(vec![i as u8; 16 << 10]),
            );
        }
        // 200 x 64 KiB is 12 MiB of metadata through a 1 MiB cache.
        for i in 0..200 {
            let bytes = Bytes::from(vec![i as u8; 64 << 10]);
            cache.cache_metadata(&u(&format!("file:///meta/{i}.avro")), &bytes);
        }
        assert!(cache.metadata_memory_bytes() <= 1 << 20);
        for i in 0..64u64 {
            assert!(
                cache
                    .block_in_memory(&u("file:///seg"), 1 << 30, i)
                    .is_some(),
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
        cache.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        cache.close().await.unwrap();
        drop(cache);
        std::fs::remove_file(dir.path().join("segments").join(MARKER)).unwrap();
        let reopened = open(dir.path(), 32, 1 << 20).await;
        assert!(reopened.block(&u("file:///one"), 100, 0).await.is_none());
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
            cache.put_block(
                &u("file:///o"),
                1 << 30,
                i,
                Bytes::from(vec![1u8; 16 << 10]),
            );
        }
        let dropped = cache.dropped_writes();
        assert!(dropped.channel + dropped.buffer > 0, "{dropped:?}");
        cache.close().await.unwrap();
    }

    /// One process (or one cache) at a time: a second open of a held directory fails before it
    /// touches the directory, and succeeds once the first is closed or dropped.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_second_cache_on_a_held_directory_fails() {
        let dir = tempfile::tempdir().unwrap();
        let first = CacheConfig::with_disk(1 << 20, dir.path(), 32 << 20);
        let cache = first.open().await.unwrap();
        cache.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        let second = CacheConfig::with_disk(1 << 20, dir.path(), 64 << 20);
        let err = second.open().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ResourceBusy, "{err}");
        assert!(err.to_string().contains("in use"), "{err}");
        // Nothing was wiped: the first cache's marker still says 32 MiB.
        let marker: Marker = serde_json::from_slice(
            &std::fs::read(dir.path().join("segments").join(MARKER)).unwrap(),
        )
        .unwrap();
        assert_eq!(marker.disk_bytes, 32 << 20);

        first.close().await.unwrap();
        let reopened = second.open().await.unwrap();
        reopened.close().await.unwrap();

        // Dropping without closing releases it too.
        let dropped = CacheConfig::with_disk(1 << 20, dir.path(), 64 << 20);
        drop(dropped.open().await.unwrap());
        drop(dropped);
        CacheConfig::with_disk(1 << 20, dir.path(), 64 << 20)
            .open()
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
    }

    /// `open` after `close` opens the directory again, with what was written.
    #[tokio::test(flavor = "multi_thread")]
    async fn open_after_close_reopens_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config = CacheConfig::with_disk(1 << 20, dir.path(), 32 << 20);
        let cache = config.open().await.unwrap();
        cache.put_block(&u("file:///one"), 100, 0, Bytes::from_static(b"abc"));
        config.close().await.unwrap();
        let again = config.open().await.unwrap();
        assert!(again.block(&u("file:///one"), 100, 0).await.is_some());
        config.close().await.unwrap();
    }

    /// A metadata disk budget of 0 keeps metadata in memory, with a segments disk.
    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_can_be_memory_only_with_a_cache_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config =
            CacheConfig::with_disk(1 << 20, dir.path(), 32 << 20).with_metadata(4 << 20, 0);
        let cache = config.open().await.unwrap();
        assert!(cache.has_disk());
        let meta = Bytes::from(vec![3; 100]);
        cache.cache_metadata(&u("file:///m"), &meta);
        assert_eq!(cache.metadata("file:///m").await, Some(meta));
        assert!(!dir.path().join("metadata").exists());
        config.close().await.unwrap();
    }

    /// The file tier's `<hex>-<size>-<n>.blk` files are deleted on open; other files stay.
    #[tokio::test(flavor = "multi_thread")]
    async fn legacy_block_files_are_deleted() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "00ab12cd-16384-3.blk",
            "00ab12cd-7.blk",
            "notes.txt",
            "x-y-z.blk",
        ] {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        assert_eq!(clean_legacy_root(dir.path()).unwrap(), 2);
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(left.len(), 2, "{left:?}");
        assert!(left.contains(&"notes.txt".to_string()) && left.contains(&"x-y-z.blk".to_string()));
    }

    /// Eight concurrent reads of one metadata object make one fetch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_metadata_reads_share_one_fetch() {
        let cache = CacheConfig::memory(1 << 20).open().await.unwrap();
        let gets = Arc::new(AtomicU64::new(0));
        let reads = (0..8).map(|_| {
            let (cache, gets) = (cache.clone(), gets.clone());
            tokio::spawn(async move {
                cache
                    .metadata_or_fetch::<io::Error, _, _>("file:///m.avro", || async {
                        gets.fetch_add(1, Ordering::Relaxed);
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        Ok(Bytes::from_static(b"manifest"))
                    })
                    .await
                    .unwrap()
            })
        });
        for r in futures::future::join_all(reads).await {
            assert_eq!(r.unwrap(), Bytes::from_static(b"manifest"));
        }
        assert_eq!(gets.load(Ordering::Relaxed), 1);
        assert!(cache.inflight.lock().unwrap().is_empty());
        // Cached now: no more fetches.
        cache
            .metadata_or_fetch::<io::Error, _, _>("file:///m.avro", || async { panic!("cached") })
            .await
            .unwrap();
    }

    /// A failed fetch is not cached and does not poison the next read.
    #[tokio::test]
    async fn a_failed_metadata_fetch_is_retried_by_the_next_read() {
        let cache = CacheConfig::memory(1 << 20).open().await.unwrap();
        let err = cache
            .metadata_or_fetch("file:///m.avro", || async { Err(io::Error::other("boom")) })
            .await;
        assert!(err.is_err());
        let ok = cache
            .metadata_or_fetch::<io::Error, _, _>("file:///m.avro", || async {
                Ok(Bytes::from_static(b"ok"))
            })
            .await
            .unwrap();
        assert_eq!(ok, Bytes::from_static(b"ok"));
    }

    /// Keys survive Foyer's disk encoding.
    #[test]
    fn keys_round_trip_through_their_disk_form() {
        use foyer::Code;
        let keys = [
            CacheKey::Block {
                url: u("file:///a/b"),
                size: 1 << 40,
                block: 7,
            },
            CacheKey::Chunk {
                url: u("s3://bucket/x.avro"),
                size: 5,
                chunk: 0,
            },
            CacheKey::Length { url: u("") },
        ];
        for key in keys {
            let mut buf = Vec::new();
            key.encode(&mut buf).unwrap();
            assert_eq!(CacheKey::decode(&mut buf.as_slice()).unwrap(), key);
        }
        assert!(CacheKey::decode(&mut [9u8, 0, 0].as_slice()).is_err());
    }

    /// With a small memory tier, metadata churn leaves the segment blocks cached: they are
    /// served from the segments class's disk tier, and the metadata class stays in its budget.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_flood_of_metadata_leaves_segment_blocks_cached_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        // 256 KiB of memory holds 15 of the 64 blocks.
        let config = CacheConfig::with_disk(256 << 10, dir.path(), 32 << 20)
            .with_metadata(1 << 20, 16 << 20);
        let cache = config.open().await.unwrap();
        let seg = u("file:///seg");
        for i in 0..64u64 {
            cache.put_block(&seg, 1 << 30, i, Bytes::from(vec![i as u8; 16 << 10]));
        }
        for i in 0..200 {
            let bytes = Bytes::from(vec![i as u8; 64 << 10]);
            cache.cache_metadata(&u(&format!("file:///meta/{i}.avro")), &bytes);
        }
        assert!(cache.metadata_memory_bytes() <= 1 << 20);
        let mut from_disk = 0;
        for i in 0..64u64 {
            let mut found = None;
            for _ in 0..100 {
                found = cache.block(&seg, 1 << 30, i).await;
                if found.is_some() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            let (bytes, source) = found.unwrap_or_else(|| panic!("block {i} was lost"));
            assert_eq!(bytes, Bytes::from(vec![i as u8; 16 << 10]));
            from_disk += usize::from(source != Source::Memory);
        }
        assert!(from_disk > 0, "memory held all 64 blocks");
        assert!(cache.metadata("file:///meta/199.avro").await.is_some());
        config.close().await.unwrap();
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
                cache.put_block(
                    &u("file:///o"),
                    1 << 30,
                    i,
                    Bytes::from(vec![1u8; 16 << 10]),
                );
            }
            cache.close().await.unwrap();
            drop(cache);
            let t = std::time::Instant::now();
            let cache = config().open().await.unwrap();
            let populated = t.elapsed();
            let hit = cache.block(&u("file:///o"), 1 << 30, 63).await.is_some();
            cache.close().await.unwrap();
            println!(
                "disk {mib} MiB block {} MiB: empty {empty:?}, populated {populated:?}, hit {hit}",
                block_size(mib << 20) >> 20
            );
        }
    }
}
