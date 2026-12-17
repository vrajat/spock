//! Block cache for segment and DV objects: a memory LRU with a byte budget, and optionally a
//! disk directory. Objects are immutable, so entries never go stale.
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

use lru::LruCache;
use tantivy::directory::OwnedBytes;
use tokio::runtime::Handle;
use tokio::sync::watch;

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
type Fetched = Option<std::result::Result<OwnedBytes, String>>;

/// Blocks registered for the next flush of one object, for one counter scope.
struct Pending {
    store: Store,
    key: String,
    size: u64,
    scope: Option<Arc<Counters>>,
    blocks: BTreeMap<u64, watch::Sender<Fetched>>,
}

type Slot = (Arc<str>, usize);

/// A run of blocks to fetch with one GET, and the blocks of it that someone waits for.
type Run = (Range<u64>, Vec<(u64, watch::Sender<Fetched>)>);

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
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheStats {
    pub memory_hits: u64,
    pub disk_hits: u64,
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
    fetches: Mutex<Fetches>,
    memory_hits: AtomicU64,
    disk_hits: AtomicU64,
    fetched: AtomicU64,
}

impl std::fmt::Debug for BlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCache")
            .field("budget", &self.budget)
            .field("disk", &self.disk)
            .field("stats", &self.stats())
            .finish()
    }
}

impl BlockCache {
    /// A cache of at most `budget` bytes in memory, plus `disk` if given (created if missing).
    pub fn new(budget: usize, disk: Option<PathBuf>) -> Result<Arc<BlockCache>> {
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
            fetches: Mutex::default(),
            memory_hits: AtomicU64::new(0),
            disk_hits: AtomicU64::new(0),
            fetched: AtomicU64::new(0),
        }))
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            memory_hits: self.memory_hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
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
            .map(|b| self.block(url, size, b))
            .collect();
        if blocks.iter().any(Option::is_none) {
            let (waits, slot) = self.register(store, url, key, size, first, &blocks);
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
                    Err(e) => return Err(Error::Io(io::Error::other(e))),
                }
            }
        }
        let blocks: Vec<_> = blocks.into_iter().flatten().collect();
        Ok(assemble(&blocks, &range))
    }

    /// Registers the missing blocks: waits on those in flight, queues the rest. Returns what to
    /// wait for (index into the read's blocks, receiver) and the pending slot used.
    fn register(
        &self,
        store: &Store,
        url: &Arc<str>,
        key: &str,
        size: u64,
        first: u64,
        blocks: &[Option<OwnedBytes>],
    ) -> (Vec<(usize, watch::Receiver<Fetched>)>, Slot) {
        let scope = capture_scope();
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
                .or_insert_with(|| Pending {
                    store: store.clone(),
                    key: key.to_string(),
                    size,
                    scope: scope.clone(),
                    blocks: BTreeMap::new(),
                })
                .blocks
                .insert(id, tx);
            waits.push((i, rx));
        }
        (waits, slot)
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
        let url = &slot.0;
        let Pending {
            store,
            key,
            size,
            scope,
            blocks,
        } = pending;
        let ids: Vec<u64> = blocks.keys().copied().collect();
        let mut runs: Vec<Run> = vec![];
        let mut txs = blocks.into_iter();
        for r in plan_runs(&ids) {
            let wanted: Vec<_> = txs.by_ref().take(r.len()).collect();
            runs.push((ids[r.start]..ids[r.end - 1] + 1, wanted));
        }
        for (run, wanted) in runs {
            let cache = self.clone();
            let (store, key, url) = (store.clone(), key.clone(), url.clone());
            let guard = Landed {
                cache: self.clone(),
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
                            tx.send_replace(Some(Err(e.to_string())));
                        }
                        return;
                    }
                };
                let slice = |id: u64| {
                    let start = ((id - run.start) * BLOCK) as usize;
                    let end = (start + BLOCK as usize).min(bytes.len());
                    OwnedBytes::new(bytes[start..end].to_vec())
                };
                // Gap blocks are cached too: they were paid for.
                for id in run.clone() {
                    cache.put(&url, id, &slice(id));
                }
                cache
                    .fetched
                    .fetch_add(run.end - run.start, Ordering::Relaxed);
                for (id, tx) in &wanted {
                    tx.send_replace(Some(Ok(slice(*id))));
                }
            };
            rt.spawn(in_scope(scope.clone(), fetch));
        }
    }

    /// A block from memory, else from disk (then promoted to memory).
    fn block(&self, url: &Arc<str>, size: u64, block: u64) -> Option<OwnedBytes> {
        let key = (url.clone(), block);
        if let Some(b) = self.memory.lock().unwrap().lru.get(&key) {
            self.memory_hits.fetch_add(1, Ordering::Relaxed);
            return Some(b.clone());
        }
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

    /// Stores a fetched block in memory and, if there is a disk directory, on disk.
    /// A failed disk write is ignored: the cache is an optimization.
    fn put(&self, url: &Arc<str>, block: u64, bytes: &OwnedBytes) {
        if let Some(path) = self.disk_path(url, block) {
            let tmp = path.with_extension(format!("tmp-{}", uuid::Uuid::new_v4()));
            if std::fs::write(&tmp, bytes.as_slice()).is_ok() {
                let _ = std::fs::rename(&tmp, &path);
            }
            let _ = std::fs::remove_file(&tmp);
        }
        self.insert((url.clone(), block), bytes.clone());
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
        out.extend_from_slice(b.as_slice());
    }
    OwnedBytes::new(out[skip..skip + len].to_vec())
}
