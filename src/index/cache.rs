//! The block fetcher in front of the Foyer cache ([`SegmentCache`]). A block read looks in
//! Foyer (its memory tier, then its disk tier), then fetches what is missing from the store
//! with coalesced range GETs and inserts the blocks into Foyer. Objects are immutable, so
//! entries never go stale.
//!
//! Reads split into blocks of [`BLOCK`] bytes keyed by (object URL, block). Missing blocks of one
//! object that are wanted together are fetched with one range GET per run: the reads of a
//! round register their blocks and yield once, and the first to wake takes everything pending
//! for the object and plans its GETs with [`plan_runs`]: as few as possible, joining runs
//! across gaps while the gap bytes fetched in vain stay within a budget. A block that is
//! already being fetched is waited for, not fetched again.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::ops::Deref;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use foyer::Source;
use stable_deref_trait::StableDeref;
use tantivy::directory::OwnedBytes;
use tokio::runtime::Handle;
use tokio::sync::watch;

use crate::index::{ClassStats, SegmentCache};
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

/// Where a block came from, which decides how every read that waited for it counts it.
#[derive(Clone, Copy, Debug)]
enum Origin {
    Memory,
    Disk,
    Store,
}

/// What a fetch publishes for one block: bytes and where they came from, or the error.
type Fetched = Option<std::result::Result<(Bytes, Origin), FetchError>>;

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
            // One copy of each block out of the run's buffer: Foyer must not keep the whole
            // run buffer alive. Gap blocks are cached too: they were paid for. Foyer takes
            // them first (a disk write is queued, not awaited), then the waiters are told.
            let blocks: Vec<Bytes> = run
                .clone()
                .map(|id| {
                    let start = ((id - run.start) * BLOCK) as usize;
                    let end = (start + BLOCK as usize).min(bytes.len());
                    Bytes::copy_from_slice(&bytes[start..end])
                })
                .collect();
            drop(bytes);
            for (id, b) in run.clone().zip(&blocks) {
                cache.cache.put_block(&url, size, id, b.clone());
            }
            // The run's blocks that nobody asked for were fetched to save GETs.
            cache.gap_blocks.fetch_add(
                (run.end - run.start).saturating_sub(wanted.len() as u64),
                Ordering::Relaxed,
            );
            for (id, tx) in &wanted {
                if let Some(b) = blocks.get((id - run.start) as usize) {
                    tx.send_replace(Some(Ok((b.clone(), Origin::Store))));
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

/// Counters by cache class: `segments` (the reader's own block lookups, plus Foyer's dropped
/// writes for the shared cache) and `metadata` (whole Iceberg objects, for the shared cache).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct CacheStats {
    pub segments: ClassStats,
    pub metadata: ClassStats,
}

/// A block fetcher shared by every view of a reader.
pub struct BlockCache {
    cache: SegmentCache,
    fetches: Mutex<Fetches>,
    memory_hits: AtomicU64,
    disk_hits: AtomicU64,
    misses: AtomicU64,
    gap_blocks: AtomicU64,
    generation: AtomicU64,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("disk", &self.cache.has_disk())
            .field("stats", &self.stats())
            .finish()
    }
}

impl BlockCache {
    /// A fetcher in front of `cache`: a block read goes to Foyer's memory tier, then its disk
    /// tier, then the store; a block fetched from the store is inserted into Foyer.
    pub fn new(cache: SegmentCache) -> Arc<BlockCache> {
        Arc::new(BlockCache {
            cache,
            fetches: Mutex::default(),
            memory_hits: AtomicU64::new(0),
            disk_hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            gap_blocks: AtomicU64::new(0),
            generation: AtomicU64::new(0),
        })
    }

    pub fn stats(&self) -> CacheStats {
        let dropped = self.cache.dropped_writes();
        CacheStats {
            segments: ClassStats {
                memory_hits: self.memory_hits.load(Ordering::Relaxed),
                disk_hits: self.disk_hits.load(Ordering::Relaxed),
                misses: self.misses.load(Ordering::Relaxed),
                gap_blocks: self.gap_blocks.load(Ordering::Relaxed),
                dropped_writes_channel: dropped.channel,
                dropped_writes_buffer: dropped.buffer,
            },
            metadata: self.cache.metadata_stats(),
        }
    }

    /// Bytes held by the segments cache's memory tier.
    pub fn memory_bytes(&self) -> usize {
        self.cache.memory_bytes()
    }

    /// The bytes of `range` of the object `url` (of `size` bytes) if Foyer's memory tier has
    /// every block. Never waits for the disk tier or the store.
    pub fn get(&self, url: &Arc<str>, size: u64, range: Range<u64>) -> Option<OwnedBytes> {
        if range.is_empty() {
            return Some(OwnedBytes::empty());
        }
        if range.end > size {
            return None;
        }
        let blocks: Option<Vec<_>> = blocks_of(&range)
            .map(|b| self.peek_block(url, size, b))
            .collect();
        let blocks = blocks?;
        // Counted only when the read is served; a read that falls through counts its blocks
        // in `read`.
        self.memory_hits
            .fetch_add(blocks.len() as u64, Ordering::Relaxed);
        Some(assemble(&blocks, &range))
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
        let mut blocks: Vec<Option<Bytes>> = blocks_of(&range)
            .map(|b| self.peek_block(url, size, b))
            .collect();
        let found = blocks.iter().flatten().count() as u64;
        self.memory_hits.fetch_add(found, Ordering::Relaxed);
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
                    Ok((b, origin)) => {
                        // Counted here, once per block of this read, by where it came from.
                        let counter = match origin {
                            Origin::Memory => &self.memory_hits,
                            Origin::Disk => &self.disk_hits,
                            Origin::Store => &self.misses,
                        };
                        counter.fetch_add(1, Ordering::Relaxed);
                        blocks[i] = Some(b);
                    }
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
        blocks: &[Option<Bytes>],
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
                // Someone else is fetching it: no second GET; counted when it lands.
                waits.push((i, rx.clone()));
                continue;
            }
            // A fetch may have landed since the lookup: it caches before it leaves `inflight`.
            if let Some(b) = self.peek_block(url, size, id) {
                waits.push((i, watch::channel(Some(Ok((b, Origin::Memory)))).1));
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
        if self.cache.has_disk() {
            // The disk lookup happens here, after the whole round has registered, so it cannot
            // split the round, and it never blocks an async worker.
            rt.spawn(in_scope(scope, async move {
                let (cache, url) = (job.cache.clone(), job.url.clone());
                let size = job.size;
                let lookups = blocks
                    .iter()
                    .map(|(id, _)| cache.block_in_foyer(&url, size, *id));
                let found = futures::future::join_all(lookups).await;
                let mut missing = vec![];
                for ((id, tx), b) in blocks.into_iter().zip(found) {
                    match b {
                        Some((b, origin)) => {
                            tx.send_replace(Some(Ok((b, origin))));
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

    /// A block from Foyer's memory or disk tier (a disk hit is promoted to memory by Foyer),
    /// with where it was found. Not counted.
    async fn block_in_foyer(
        &self,
        url: &Arc<str>,
        size: u64,
        block: u64,
    ) -> Option<(Bytes, Origin)> {
        let expected = BLOCK.min(size - block * BLOCK) as usize;
        let (bytes, source) = self.cache.block(url, size, block).await?;
        if bytes.len() != expected {
            return None;
        }
        let origin = match source {
            Source::Memory => Origin::Memory,
            _ => Origin::Disk,
        };
        Some((bytes, origin))
    }

    /// A block from Foyer's memory tier, not counted.
    fn peek_block(&self, url: &Arc<str>, size: u64, block: u64) -> Option<Bytes> {
        let expected = BLOCK.min(size - block * BLOCK) as usize;
        let bytes = self.cache.block_in_memory(url, size, block)?;
        (bytes.len() == expected).then_some(bytes)
    }
}

/// How long a registered block waits for its read to flush it before the timer does.
pub const FLUSH_AFTER: std::time::Duration = std::time::Duration::from_millis(50);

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

/// A cached block (or a slice of one) as the owner of the bytes an `OwnedBytes` serves, so a
/// read inside one block shares the cache's memory instead of copying it.
struct Shared(Bytes);

impl Deref for Shared {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.0
    }
}

// SAFETY: `Bytes` derefs to a slice of a reference-counted heap (or static) buffer that is
// neither moved nor freed while a handle to it lives, so the slice address is stable across
// moves of the handle.
unsafe impl StableDeref for Shared {}

/// The bytes of `range` from the consecutive blocks that cover it. One block is sliced, not
/// copied; several are assembled into a new buffer.
fn assemble(blocks: &[Bytes], range: &Range<u64>) -> OwnedBytes {
    let skip = (range.start % BLOCK) as usize;
    let len = (range.end - range.start) as usize;
    if let [one] = blocks {
        return OwnedBytes::new(Shared(one.slice(skip..skip + len)));
    }
    let mut out = Vec::with_capacity(len);
    for b in blocks {
        let take = (len - out.len()).min(b.len() - if out.is_empty() { skip } else { 0 });
        let from = if out.is_empty() { skip } else { 0 };
        out.extend_from_slice(&b[from..from + take]);
    }
    OwnedBytes::new(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::CacheConfig;

    /// A read inside one cached block is a slice of the cached `Bytes`, not a copy.
    #[tokio::test]
    async fn a_single_block_hit_shares_the_cached_memory() {
        let cache = CacheConfig::memory(8 << 20).open().await.unwrap();
        let url: Arc<str> = Arc::from("file:///seg");
        let size = 4 * BLOCK;
        let block = Bytes::from((0..BLOCK as usize).map(|i| i as u8).collect::<Vec<_>>());
        cache.put_block(&url, size, 1, block);
        let cached = cache.block_in_memory(&url, size, 1).unwrap();
        let blocks = BlockCache::new(cache);
        let range = BLOCK + 100..BLOCK + 612;
        let got = blocks.get(&url, size, range).unwrap();
        assert_eq!(got.as_slice(), &cached[100..612]);
        assert_eq!(got.as_slice().as_ptr(), cached[100..].as_ptr());
        let stats = blocks.stats().segments;
        assert_eq!(
            (stats.memory_hits, stats.misses, stats.gap_blocks),
            (1, 0, 0)
        );
    }
}
