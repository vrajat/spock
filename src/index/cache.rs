//! Block cache for segment and DV objects: a memory LRU with a byte budget, and optionally a
//! disk directory. Objects are immutable, so entries never go stale.
//!
//! Reads split into 64 KiB blocks keyed by (object URL, block). Missing blocks that touch are
//! fetched with one range GET.

use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use lru::LruCache;
use tantivy::directory::OwnedBytes;

use crate::storage::Store;
use crate::{Error, Result};

/// Block size in bytes.
pub const BLOCK: u64 = 64 << 10;

type BlockKey = (Arc<str>, u64);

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

    /// The bytes of `range` of the object `key` (of `size` bytes): cached blocks, plus one
    /// range GET for each run of missing blocks.
    pub async fn read(
        &self,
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
        let mut blocks: Vec<Option<OwnedBytes>> = blocks_of(&range)
            .map(|b| self.block(url, size, b))
            .collect();
        let first = range.start / BLOCK;
        for run in missing_runs(&blocks) {
            let from = (first + run.start as u64) * BLOCK;
            let to = ((first + run.end as u64) * BLOCK).min(size);
            let bytes = store.read_range(key, from..to).await?;
            for (i, slot) in blocks[run.clone()].iter_mut().enumerate() {
                let start = i * BLOCK as usize;
                let end = (start + BLOCK as usize).min(bytes.len());
                let block = OwnedBytes::new(bytes[start..end].to_vec());
                self.put(url, first + (run.start + i) as u64, &block);
                *slot = Some(block);
            }
            self.fetched.fetch_add(run.len() as u64, Ordering::Relaxed);
        }
        let blocks: Vec<_> = blocks.into_iter().flatten().collect();
        Ok(assemble(&blocks, &range))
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
        Some(dir.join(format!("{:016x}-{block}.blk", fnv1a(url))))
    }
}

/// FNV-1a: a fixed hash, so disk entries keep their names across runs.
fn fnv1a(s: &str) -> u64 {
    s.bytes().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn blocks_of(range: &Range<u64>) -> impl Iterator<Item = u64> + use<> {
    range.start / BLOCK..=(range.end - 1) / BLOCK
}

/// Index ranges of the consecutive `None` entries.
fn missing_runs(blocks: &[Option<OwnedBytes>]) -> Vec<Range<usize>> {
    let mut runs: Vec<Range<usize>> = vec![];
    for (i, b) in blocks.iter().enumerate() {
        if b.is_none() {
            match runs.last_mut() {
                Some(r) if r.end == i => r.end += 1,
                _ => runs.push(i..i + 1),
            }
        }
    }
    runs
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
