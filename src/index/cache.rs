//! Block cache for segment objects: a memory LRU with a byte budget, and underneath it at
//! most one disk tier: a plain directory of block files, or a bounded [`SegmentCache`] (Foyer).
//! Objects are immutable, so entries never go stale.
//!
//! Reads split into blocks of [`BLOCK`] bytes keyed by (object URL, block). Missing blocks of one
//! object that are wanted together are fetched with one range GET per run: the reads of a
//! round register their blocks and yield once, and the first to wake takes everything pending
//! for the object and plans its GETs with [`plan_runs`]: as few as possible, joining runs
//! across gaps while the gap bytes fetched in vain stay within a budget. A block that is
//! already being fetched is waited for, not fetched again.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use lru::LruCache;
use tantivy::directory::OwnedBytes;
use tokio::runtime::Handle;
use tokio::sync::watch;

use crate::index::SegmentCache;
use crate::storage::store::{capture_scope, in_scope};
use crate::storage::{Counters, Store};
use crate::{Error, Result};

/// Block size in bytes. 16 KiB: see "Block size" in the TRD for the measurements behind it.
pub const BLOCK: u64 = 16 << 10;

/// Floor of the per-round gap budget of one object: a round may fetch this many gap bytes (cached,
/// but not asked for) to save GETs, or as many as the bytes it asked for if that is more. At
/// object-store speeds a GET costs about as much as 1 MiB of transfer, so 256 KiB of waste is a
/// good price for a GET; the second term keeps the waste within 2x of what was needed.
pub const COALESCE_EXTRA: u64 = 256 << 10;

type BlockKey = (Arc<str>, u64);

/// What a fetch publishes for one block: bytes, or the error text.
type Fetched = Option<std::result::Result<OwnedBytes, FetchError>>;

/// A failed fetch as its waiters see it. A missing object stays `NotFound` so callers can
/// tell a file the snapshot references but the store lacks from other I/O errors.
#[derive(Clone, Debug)]
enum FetchError {
    NotFound(String),
    Other(String),
}

impl From<&Error> for FetchError {
    fn from(e: &Error) -> Self {
        match e {
            Error::NotFound(key) => FetchError::NotFound(key.clone()),
            other => FetchError::Other(other.to_string()),
        }
    }
}

impl From<FetchError> for Error {
    fn from(e: FetchError) -> Self {
        match e {
            FetchError::NotFound(key) => Error::NotFound(key),
            FetchError::Other(text) => Error::Io(io::Error::other(text)),
        }
    }
}

/// Blocks registered for the next flush of one object, for one counter scope.
struct Pending {
    /// Tells a timer flush which registration it was armed for.
    generation: u64,
    store: Store,
    key: String,
    size: u64,
    scope: Option<Arc<Counters>>,
    blocks: BTreeMap<u64, watch::Sender<Fetched>>,
}

type Slot = (Arc<str>, usize);

/// What a registration returns: waits, the slot, and the generation if it needs a timer.
type Registered = (Vec<(usize, watch::Receiver<Fetched>)>, Slot, Option<u64>);

#[derive(Default)]
struct Fetches {
    /// Blocks that are registered or being fetched; waiters clone the receiver.
    inflight: HashMap<BlockKey, watch::Receiver<Fetched>>,
    /// Registered blocks, by object and scope, until a flush takes them.
    pending: HashMap<Slot, Pending>,
}

/// Removes a fetch's blocks from `inflight` when it ends, however it ends.
struct Landed {
    cache: Arc<BlockCache>,
    keys: Vec<BlockKey>,
}

impl Drop for Landed {
    fn drop(&mut self) {
        let mut f = self.cache.fetches.lock().unwrap();
        for k in &self.keys {
            f.inflight.remove(k);
        }
    }
}

/// What a flush of one slot needs to fetch its blocks.
struct FlushJob {
    cache: Arc<BlockCache>,
    url: Arc<str>,
    store: Store,
    key: String,
    size: u64,
    scope: Option<Arc<Counters>>,
}

impl FlushJob {
    /// Plans runs over `blocks` (sorted by id) and spawns one fetch per run.
    fn fetch_runs(&self, blocks: Vec<(u64, watch::Sender<Fetched>)>) {
        if blocks.is_empty() {
            return;
        }
        let ids: Vec<u64> = blocks.iter().map(|(id, _)| *id).collect();
        let mut txs = blocks.into_iter();
        for r in plan_runs(&ids) {
            let wanted: Vec<_> = txs.by_ref().take(r.len()).collect();
            self.fetch_run(ids[r.start]..ids[r.end - 1] + 1, wanted);
        }
    }

    fn fetch_run(&self, run: Range<u64>, wanted: Vec<(u64, watch::Sender<Fetched>)>) {
        let cache = self.cache.clone();
        let (store, key, url, size) = (
            self.store.clone(),
            self.key.clone(),
            self.url.clone(),
            self.size,
        );
        let guard = Landed {
            cache: self.cache.clone(),
            keys: wanted.iter().map(|(id, _)| (url.clone(), *id)).collect(),
        };
        let fetch = async move {
            let _guard = guard;
            let from = run.start * BLOCK;
            let to = (run.end * BLOCK).min(size);
            let bytes = match store.read_range(&key, from..to).await {
                Ok(b) => b,
                Err(e) => {
                    for (_, tx) in &wanted {
                        tx.send_replace(Some(Err(FetchError::from(&e))));
                    }
                    return;
                }
            };
            // One copy of each block out of the run's buffer, into the RAM cache. The SSD tier
            // gets its own copy: it must not keep the whole run buffer alive.
            let blocks: Vec<(u64, OwnedBytes)> = run
                .clone()
                .map(|id| {
                    let start = ((id - run.start) * BLOCK) as usize;
                    let end = (start + BLOCK as usize).min(bytes.len());
                    (id, OwnedBytes::new(bytes[start..end].to_vec()))
                })
                .collect();
            drop(bytes);
            // Gap blocks are cached too: they were paid for. Memory first, then the SSD tier
            // (queued, not awaited) or the disk files on a blocking thread, then the waiters
            // are told.
            for (id, b) in &blocks {
                cache.insert((url.clone(), *id), b.clone());
                if let Some(ssd) = &cache.ssd {
                    ssd.put_block(&url, size, *id, Bytes::copy_from_slice(b.as_slice()));
                }
            }
            let blocks = if cache.disk.is_some() {
                let (c, u) = (cache.clone(), url.clone());
                crate::storage::spawn_blocking(move || {
                    for (id, b) in &blocks {
                        c.write_disk(&u, *id, b);
                    }
                    blocks
                })
                .await
                .unwrap_or_default()
            } else {
                blocks
            };
            cache
                .fetched
                .fetch_add(run.end - run.start, Ordering::Relaxed);
            for (id, tx) in &wanted {
                if let Some((_, b)) = blocks.get((id - run.start) as usize) {
                    tx.send_replace(Some(Ok(b.clone())));
                }
            }
        };
        tokio::spawn(in_scope(self.scope.clone(), fetch));
    }
}

/// Flushes a slot when dropped, so a read that is cancelled after it registered does not
/// leave blocks that nobody fetches.
struct FlushOnDrop {
    cache: Arc<BlockCache>,
    slot: Slot,
}

impl Drop for FlushOnDrop {
    fn drop(&mut self) {
        self.cache.flush(&self.slot);
    }
}

/// Counts of block lookups since the cache was made.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct CacheStats {
    pub memory_hits: u64,
    pub disk_hits: u64,
    /// Blocks found in the SSD [`SegmentCache`] and promoted to memory: the sum of
    /// `ssd_memory_hits` and `ssd_disk_hits`.
    pub ssd_hits: u64,
    /// SSD-tier hits that Foyer served from its own memory tier.
    pub ssd_memory_hits: u64,
    /// SSD-tier hits that Foyer read from disk.
    pub ssd_disk_hits: u64,
    /// Blocks fetched from the store.
    pub fetched: u64,
}

struct Memory {
    lru: LruCache<BlockKey, OwnedBytes>,
    bytes: usize,
}

/// A block cache shared by every view of a reader.
pub struct BlockCache {
    memory: Mutex<Memory>,
    budget: usize,
    disk: Option<PathBuf>,
    ssd: Option<SegmentCache>,
    fetches: Mutex<Fetches>,
    memory_hits: AtomicU64,
    disk_hits: AtomicU64,
    ssd_hits: AtomicU64,
    ssd_memory_hits: AtomicU64,
    fetched: AtomicU64,
    generation: AtomicU64,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("budget", &self.budget)
            .field("disk", &self.disk)
            .field("ssd", &self.ssd.is_some())
            .field("stats", &self.stats())
            .finish()
    }
}

impl BlockCache {
    /// A cache of at most `budget` bytes in memory, plus `disk` if given (created if missing).
    pub fn new(budget: usize, disk: Option<PathBuf>) -> Result<Arc<BlockCache>> {
        Self::with_ssd(budget, disk, None)
    }

    /// [`BlockCache::new`] with a bounded SSD tier. A block read goes memory, then the SSD
    /// tier, then the store; a block fetched from the store is written to the SSD tier, and
    /// a block found there is promoted to memory. `disk` and `ssd` are two disk tiers: give
    /// one of them.
    pub fn with_ssd(
        budget: usize,
        disk: Option<PathBuf>,
        ssd: Option<SegmentCache>,
    ) -> Result<Arc<BlockCache>> {
        if disk.is_some() && ssd.is_some() {
            return Err(Error::Invalid(
                "the block cache takes a disk directory or an SSD segment cache, not both".into(),
            ));
        }
        if let Some(dir) = &disk {
            std::fs::create_dir_all(dir)?;
        }
        Ok(Arc::new(BlockCache {
            memory: Mutex::new(Memory {
                lru: LruCache::unbounded(),
                bytes: 0,
            }),
            budget,
            disk,
            ssd,
            fetches: Mutex::default(),
            memory_hits: AtomicU64::new(0),
            disk_hits: AtomicU64::new(0),
            ssd_hits: AtomicU64::new(0),
            ssd_memory_hits: AtomicU64::new(0),
            fetched: AtomicU64::new(0),
            generation: AtomicU64::new(0),
        }))
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            memory_hits: self.memory_hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            ssd_hits: self.ssd_hits.load(Ordering::Relaxed),
            ssd_memory_hits: self.ssd_memory_hits.load(Ordering::Relaxed),
            ssd_disk_hits: self
                .ssd_hits
                .load(Ordering::Relaxed)
                .saturating_sub(self.ssd_memory_hits.load(Ordering::Relaxed)),
            fetched: self.fetched.load(Ordering::Relaxed),
        }
    }

    /// Bytes held in memory.
    pub fn memory_bytes(&self) -> usize {
        self.memory.lock().unwrap().bytes
    }

    /// The bytes of `range` of the object `url` (of `size` bytes) if every block is cached.
    pub fn get(&self, url: &Arc<str>, size: u64, range: Range<u64>) -> Option<OwnedBytes> {
        if range.is_empty() {
            return Some(OwnedBytes::empty());
        }
        if range.end > size {
            return None;
        }
        let blocks: Option<Vec<_>> = blocks_of(&range)
            .map(|b| self.block(url, size, b))
            .collect();
        blocks.map(|b| assemble(&b, &range))
    }

    /// The bytes of `range` of the object `key` (of `size` bytes): cached blocks, plus the
    /// missing ones fetched together with the other reads of the same round.
    pub async fn read(
        self: &Arc<Self>,
        store: &Store,
        url: &Arc<str>,
        key: &str,
        size: u64,
        range: Range<u64>,
    ) -> Result<OwnedBytes> {
        if range.is_empty() {
            return Ok(OwnedBytes::empty());
        }
        if range.end > size {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("{key}: read {range:?} past its size {size}"),
            )));
        }
        let first = range.start / BLOCK;
        let mut blocks: Vec<Option<OwnedBytes>> = blocks_of(&range)
            .map(|b| self.block_in_memory(url, b))
            .collect();
        if blocks.iter().any(Option::is_none) {
            let (waits, slot, armed) = self.register(store, url, key, size, first, &blocks);
            if let Some(generation) = armed {
                self.arm_timer(slot.clone(), generation);
            }
            let flush = FlushOnDrop {
                cache: self.clone(),
                slot,
            };
            tokio::task::yield_now().await;
            drop(flush);
            for (i, mut rx) in waits {
                let got = rx
                    .wait_for(Option::is_some)
                    .await
                    .map_err(|_| io::Error::other(format!("{key}: block fetch was lost")))?
                    .clone();
                match got.expect("waited for a value") {
                    Ok(b) => blocks[i] = Some(b),
                    Err(e) => return Err(e.into()),
                }
            }
        }
        let blocks: Vec<_> = blocks.into_iter().flatten().collect();
        Ok(assemble(&blocks, &range))
    }

    /// Registers the missing blocks: waits on those in flight, queues the rest. Returns what to
    /// wait for (index into the read's blocks, receiver), the pending slot used, and the
    /// generation of the pending entry if this call created it (it needs a timer).
    fn register(
        &self,
        store: &Store,
        url: &Arc<str>,
        key: &str,
        size: u64,
        first: u64,
        blocks: &[Option<OwnedBytes>],
    ) -> Registered {
        let scope = capture_scope();
        let mut armed = None;
        let slot = (
            url.clone(),
            scope.as_ref().map_or(0, |s| Arc::as_ptr(s) as usize),
        );
        let mut waits = vec![];
        let mut f = self.fetches.lock().unwrap();
        for (i, _) in blocks.iter().enumerate().filter(|(_, b)| b.is_none()) {
            let id = first + i as u64;
            let bk = (url.clone(), id);
            if let Some(rx) = f.inflight.get(&bk) {
                waits.push((i, rx.clone()));
                continue;
            }
            // A fetch may have landed since the lookup: it caches before it leaves `inflight`.
            if let Some(b) = self.memory.lock().unwrap().lru.get(&bk) {
                self.memory_hits.fetch_add(1, Ordering::Relaxed);
                waits.push((i, watch::channel(Some(Ok(b.clone()))).1));
                continue;
            }
            let (tx, rx) = watch::channel(None);
            f.inflight.insert(bk, rx.clone());
            f.pending
                .entry(slot.clone())
                .or_insert_with(|| {
                    let generation = self.generation.fetch_add(1, Ordering::Relaxed);
                    armed = Some(generation);
                    Pending {
                        generation,
                        store: store.clone(),
                        key: key.to_string(),
                        size,
                        scope: scope.clone(),
                        blocks: BTreeMap::new(),
                    }
                })
                .blocks
                .insert(id, tx);
            waits.push((i, rx));
        }
        (waits, slot, armed)
    }

    /// A backstop for a read that registered blocks and is then neither polled nor dropped
    /// (a parked future): after [`FLUSH_AFTER`] the blocks are fetched anyway, so the reads that
    /// wait on them (in-flight dedupe) are not stalled. The normal flush, one task yield after
    /// the registration, finds the slot empty or of a newer generation and the timer does
    /// nothing.
    fn arm_timer(self: &Arc<Self>, slot: Slot, generation: u64) {
        let Ok(rt) = Handle::try_current() else {
            return;
        };
        let weak = Arc::downgrade(self);
        rt.spawn(async move {
            tokio::time::sleep(FLUSH_AFTER).await;
            if let Some(cache) = weak.upgrade() {
                cache.flush_generation(&slot, generation);
            }
        });
    }

    fn flush_generation(self: &Arc<Self>, slot: &Slot, generation: u64) {
        let due = self
            .fetches
            .lock()
            .unwrap()
            .pending
            .get(slot)
            .is_some_and(|p| p.generation == generation);
        if due {
            self.flush(slot);
        }
    }

    /// Takes the blocks pending in `slot` and starts one fetch per merged run.
    fn flush(self: &Arc<Self>, slot: &Slot) {
        let Some(pending) = self.fetches.lock().unwrap().pending.remove(slot) else {
            return;
        };
        let Ok(rt) = Handle::try_current() else {
            let mut f = self.fetches.lock().unwrap();
            for id in pending.blocks.keys() {
                f.inflight.remove(&(slot.0.clone(), *id));
            }
            return;
        };
        let url = slot.0.clone();
        let Pending {
            generation: _,
            store,
            key,
            size,
            scope,
            blocks,
        } = pending;
        let job = FlushJob {
            cache: self.clone(),
            url,
            store,
            key,
            size,
            scope: scope.clone(),
        };
        let blocks: Vec<(u64, watch::Sender<Fetched>)> = blocks.into_iter().collect();
        if self.disk.is_some() || self.ssd.is_some() {
            // The disk lookup happens here, after the whole round has registered, so it cannot
            // split the round. It never runs on an async worker.
            rt.spawn(in_scope(scope, async move {
                let (cache, url) = (job.cache.clone(), job.url.clone());
                let size = job.size;
                let mut found: Vec<Option<OwnedBytes>> = vec![None; blocks.len()];
                if cache.disk.is_some() {
                    let ids: Vec<u64> = blocks.iter().map(|(id, _)| *id).collect();
                    let (c, u) = (cache.clone(), url.clone());
                    found = crate::storage::spawn_blocking(move || {
                        ids.iter()
                            .map(|&id| c.block_on_disk(&u, size, id))
                            .collect::<Vec<_>>()
                    })
                    .await
                    .unwrap_or_else(|_| vec![None; blocks.len()]);
                }
                if let Some(ssd) = &cache.ssd {
                    let lookups = blocks
                        .iter()
                        .map(|(id, _)| cache.block_on_ssd(ssd, &url, size, *id));
                    found = futures::future::join_all(lookups).await;
                }
                let mut missing = vec![];
                for ((id, tx), b) in blocks.into_iter().zip(found) {
                    match b {
                        Some(b) => {
                            tx.send_replace(Some(Ok(b)));
                            let _landed = Landed {
                                cache: job.cache.clone(),
                                keys: vec![(job.url.clone(), id)],
                            };
                        }
                        None => missing.push((id, tx)),
                    }
                }
                job.fetch_runs(missing);
            }));
        } else {
            job.fetch_runs(blocks);
        }
    }

    /// A block from the SSD tier, promoted to memory, so the next read of it is a memory hit.
    async fn block_on_ssd(
        &self,
        ssd: &SegmentCache,
        url: &Arc<str>,
        size: u64,
        block: u64,
    ) -> Option<OwnedBytes> {
        let expected = BLOCK.min(size - block * BLOCK) as usize;
        let (bytes, source) = ssd.block(url, size, block).await?;
        if bytes.len() != expected {
            return None;
        }
        self.ssd_hits.fetch_add(1, Ordering::Relaxed);
        if source == foyer::Source::Memory {
            self.ssd_memory_hits.fetch_add(1, Ordering::Relaxed);
        }
        let b = OwnedBytes::new(bytes.to_vec());
        self.insert((url.clone(), block), b.clone());
        Some(b)
    }

    /// A block from memory, else from disk (then promoted to memory). Blocks on the disk read:
    /// async code uses [`BlockCache::read`].
    fn block(&self, url: &Arc<str>, size: u64, block: u64) -> Option<OwnedBytes> {
        self.block_in_memory(url, block)
            .or_else(|| self.block_on_disk(url, size, block))
    }

    fn block_in_memory(&self, url: &Arc<str>, block: u64) -> Option<OwnedBytes> {
        let key = (url.clone(), block);
        let b = self.memory.lock().unwrap().lru.get(&key).cloned()?;
        self.memory_hits.fetch_add(1, Ordering::Relaxed);
        Some(b)
    }

    /// A block from the disk tier, promoted to memory. Blocking I/O.
    fn block_on_disk(&self, url: &Arc<str>, size: u64, block: u64) -> Option<OwnedBytes> {
        let key = (url.clone(), block);
        let expected = BLOCK.min(size - block * BLOCK) as usize;
        let bytes = std::fs::read(self.disk_path(url, block)?).ok()?;
        if bytes.len() != expected {
            return None;
        }
        self.disk_hits.fetch_add(1, Ordering::Relaxed);
        let b = OwnedBytes::new(bytes);
        self.insert(key, b.clone());
        Some(b)
    }

    /// Writes a block to the disk directory, if there is one. Blocking I/O. A failed write is
    /// ignored: the cache is an optimization.
    fn write_disk(&self, url: &Arc<str>, block: u64, bytes: &OwnedBytes) {
        if let Some(path) = self.disk_path(url, block) {
            let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
            if std::fs::write(&tmp, bytes.as_slice()).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
            let _ = std::fs::remove_file(&tmp);
        }
    }

    /// Removes the files in `dir` that are cache files of an older layout or leftovers of a
    /// crashed write: `<hash>-<N>.blk` (before the block size was in the name),
    /// `<hash>-<size>-<N>.blk` with another block size, and `*.tmp-*` files older than an hour. Files of the
    /// current layout and files that are not cache files at all stay. Returns the number
    /// removed. Blocking I/O; call it before the cache is used, from a blocking thread.
    pub fn housekeeping(dir: &std::path::Path) -> io::Result<usize> {
        let mut removed = 0;
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            // A temporary file may belong to a write that is running in another process.
            let old_enough = || {
                !name.contains(".tmp-")
                    || entry
                        .metadata()
                        .and_then(|m| m.modified())
                        .ok()
                        .and_then(|t| t.elapsed().ok())
                        .is_some_and(|age| age > TMP_GRACE)
            };
            if entry.file_type()?.is_file()
                && is_stale_cache_file(name)
                && old_enough()
                && std::fs::remove_file(entry.path()).is_ok()
            {
                removed += 1;
            }
        }
        Ok(removed)
    }

    fn insert(&self, key: BlockKey, bytes: OwnedBytes) {
        let mut m = self.memory.lock().unwrap();
        m.bytes += bytes.len();
        if let Some(old) = m.lru.put(key, bytes) {
            m.bytes -= old.len();
        }
        while m.bytes > self.budget {
            match m.lru.pop_lru() {
                Some((_, b)) => m.bytes -= b.len(),
                None => break,
            }
        }
    }

    fn disk_path(&self, url: &str, block: u64) -> Option<PathBuf> {
        let dir = self.disk.as_ref()?;
        Some(dir.join(format!("{:016x}-{BLOCK}-{block}.blk", fnv1a(url))))
    }
}

/// How long a registered block waits for its read to flush it before the timer does.
pub const FLUSH_AFTER: std::time::Duration = std::time::Duration::from_millis(50);

/// Age after which a temporary cache file is a leftover.
const TMP_GRACE: std::time::Duration = std::time::Duration::from_secs(3600);

/// A file name that an older layout wrote, or a temporary file of a write that did not finish.
fn is_stale_cache_file(name: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let is_hash = |s: &str| s.len() == 16 && s.bytes().all(|b| b.is_ascii_hexdigit());
    if let Some((stem, tmp)) = name.split_once(".tmp-") {
        let mut parts = stem.split('-');
        let (hash, a, b) = (parts.next(), parts.next(), parts.next());
        return !tmp.is_empty() && hash.is_some_and(is_hash) && a.is_some_and(digits) && {
            b.is_none_or(digits) && parts.next().is_none()
        };
    }
    let Some(stem) = name.strip_suffix(".blk") else {
        return false;
    };
    let parts: Vec<&str> = stem.split('-').collect();
    match parts.as_slice() {
        [hash, n] => is_hash(hash) && digits(n),
        [hash, size, n] => is_hash(hash) && digits(size) && digits(n) && *size != BLOCK.to_string(),
        _ => false,
    }
}

/// FNV-1a: a fixed hash, so disk entries keep their names across runs.
fn fnv1a(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Groups the sorted block ids into runs, one GET each, as slices of `ids`. Runs are joined
/// across the smallest gaps first while the gap bytes of all joins stay within
/// `max(COALESCE_EXTRA, bytes wanted)`, which is the same as splitting at the largest gaps.
/// Adjacent blocks always share a run.
pub fn plan_runs(ids: &[u64]) -> Vec<Range<usize>> {
    if ids.is_empty() {
        return vec![];
    }
    // Gap i lies between ids[i] and ids[i + 1], in blocks.
    let mut gaps: Vec<(u64, usize)> = ids
        .windows(2)
        .enumerate()
        .map(|(i, w)| (w[1] - w[0] - 1, i))
        .collect();
    gaps.sort_unstable();
    let mut budget = COALESCE_EXTRA.max(ids.len() as u64 * BLOCK);
    let mut split = vec![false; ids.len() - 1];
    for (blocks, i) in gaps {
        let bytes = blocks * BLOCK;
        if bytes <= budget {
            budget -= bytes;
        } else {
            split[i] = true;
        }
    }
    let mut runs = vec![];
    let mut start = 0;
    for (i, s) in split.iter().enumerate() {
        if *s {
            runs.push(start..i + 1);
            start = i + 1;
        }
    }
    runs.push(start..ids.len());
    runs
}

fn blocks_of(range: &Range<u64>) -> impl Iterator<Item = u64> + use<> {
    range.start / BLOCK..=(range.end - 1) / BLOCK
}

/// The bytes of `range` from the consecutive blocks that cover it.
fn assemble(blocks: &[OwnedBytes], range: &Range<u64>) -> OwnedBytes {
    let skip = (range.start % BLOCK) as usize;
    let len = (range.end - range.start) as usize;
    if let [one] = blocks {
        return one.slice(skip..skip + len);
    }
    let mut out = Vec::with_capacity(len);
    for b in blocks {
        let take = (len - out.len()).min(b.len() - if out.is_empty() { skip } else { 0 });
        let from = if out.is_empty() { skip } else { 0 };
        out.extend_from_slice(&b.as_slice()[from..from + take]);
    }
    OwnedBytes::new(out)
}
