//! `SnapshotDirectory`: a read-only Tantivy `Directory` over the segments of one snapshot.
//!
//! Segment files are ranges of Puffin blobs, served from the segment's hotcache, then the block
//! cache, then the store. `meta.json` and the `.del` files are built in memory from the DVs.

use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use roaring::RoaringTreemap;
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, ManagedDirectory, OwnedBytes, RamDirectory,
    TerminatingWrite, WatchCallback, WatchHandle, WritePtr,
};
use tokio::runtime::Handle;

use crate::format::segment::{SegmentHead, SegmentMeta};
use crate::index::SegmentCache;
use crate::index::cache::BlockCache;
use crate::storage::Store;
use crate::{Error, Result};

/// Opstamp that names every `.del` file; a snapshot has one DV per segment, so one is enough.
pub(crate) const DELETE_OPSTAMP: u64 = 1;

/// One segment file, open: where it lives and what its suffix held.
#[derive(Debug)]
pub struct OpenSegment {
    /// The object URL, which keys the block cache.
    pub url: Arc<str>,
    /// The object key in the store.
    pub key: String,
    pub size: u64,
    pub head: SegmentHead,
}

/// A segment of a snapshot with its DV, if any.
#[derive(Clone, Debug)]
pub struct SegmentInput {
    pub segment: Arc<OpenSegment>,
    pub deleted: Option<Arc<RoaringTreemap>>,
}

/// A file that Tantivy can open: a range of a segment's object, or bytes held in memory.
#[derive(Debug)]
enum Entry {
    Blob {
        segment: Arc<OpenSegment>,
        name: String,
        range: Range<u64>,
    },
    Memory(OwnedBytes),
}

#[derive(Debug)]
struct Inner {
    store: Store,
    cache: Arc<BlockCache>,
    whole_segments: Option<SegmentCache>,
    rt: Handle,
    files: HashMap<PathBuf, Entry>,
}

/// A read-only directory over the segments of one snapshot. Cloning is cheap.
#[derive(Clone, Debug)]
pub struct SnapshotDirectory {
    inner: Arc<Inner>,
}

impl SnapshotDirectory {
    /// The directory over `segments`, in the given order. `rt` runs the blocking fallback for
    /// a synchronous read that no warm-up covered.
    pub fn new(
        store: &Store,
        cache: &Arc<BlockCache>,
        rt: Handle,
        segments: &[SegmentInput],
    ) -> Result<SnapshotDirectory> {
        Self::with_whole_segments(store, cache, rt, segments, None)
    }

    pub(crate) fn with_whole_segments(
        store: &Store,
        cache: &Arc<BlockCache>,
        rt: Handle,
        segments: &[SegmentInput],
        whole_segments: Option<SegmentCache>,
    ) -> Result<SnapshotDirectory> {
        let mut files = HashMap::new();
        let mut listed = vec![];
        for input in segments {
            let seg = &input.segment;
            for (name, range) in &seg.head.files {
                let entry = Entry::Blob {
                    segment: seg.clone(),
                    name: name.clone(),
                    range: range.clone(),
                };
                files.insert(PathBuf::from(name), entry);
            }
            let deleted = match &input.deleted {
                Some(dv) => {
                    let id = &seg.head.meta.segment_id;
                    let bytes = alive_file(seg.head.meta.max_doc, dv)
                        .map_err(|e| Error::Invalid(format!("{}: {e}", seg.key)))?;
                    let name = format!("{id}.{DELETE_OPSTAMP}.del");
                    files.insert(PathBuf::from(name), Entry::Memory(OwnedBytes::new(bytes)));
                    dv.len() as u32
                }
                None => 0,
            };
            listed.push((&seg.head.meta, deleted));
        }
        if !listed.is_empty() {
            let meta = SegmentMeta::index_meta_json_with_deletes(&listed, DELETE_OPSTAMP)?;
            files.insert(
                PathBuf::from("meta.json"),
                Entry::Memory(OwnedBytes::new(meta)),
            );
        }
        Ok(SnapshotDirectory {
            inner: Arc::new(Inner {
                store: store.clone(),
                cache: cache.clone(),
                whole_segments,
                rt,
                files,
            }),
        })
    }
}

/// The bytes of a Tantivy `.del` file (the alive set plus Tantivy's footer) for a segment of
/// `max_doc` docs whose deleted doc ids are `dv`.
pub(crate) fn alive_file(max_doc: u32, dv: &RoaringTreemap) -> Result<Vec<u8>> {
    if dv.max().is_some_and(|m| m >= u64::from(max_doc)) {
        return Err(Error::Invalid(format!(
            "a DV position is past the segment's {max_doc} docs"
        )));
    }
    let mut alive = tantivy_common::BitSet::with_max_value_and_full(max_doc);
    for id in dv {
        alive.remove(id as u32);
    }
    // A throwaway managed directory writes the footer that Tantivy expects on every file.
    let ram = ManagedDirectory::wrap(Box::new(RamDirectory::create()))?;
    let path = Path::new("alive.del");
    let mut w = ram.open_write(path).map_err(io::Error::other)?;
    tantivy::fastfield::write_alive_bitset(&alive, &mut w)?;
    w.terminate()?;
    Ok(ram.atomic_read(path).map_err(io::Error::other)?)
}

impl Directory for SnapshotDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        match self.inner.files.get(path) {
            Some(Entry::Blob {
                segment,
                name,
                range,
            }) => Ok(Arc::new(BlobHandle {
                dir: self.inner.clone(),
                segment: segment.clone(),
                name: name.clone(),
                range: range.clone(),
            })),
            Some(Entry::Memory(bytes)) => Ok(Arc::new(bytes.clone())),
            None => Err(OpenReadError::FileDoesNotExist(path.to_path_buf())),
        }
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError {
            io_error: Arc::new(io::Error::other("read-only directory")),
            filepath: path.to_path_buf(),
        })
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.inner.files.contains_key(path))
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::wrap_io_error(
            io::Error::other("read-only directory"),
            path.to_path_buf(),
        ))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        match self.inner.files.get(path) {
            Some(Entry::Memory(bytes)) => Ok(bytes.as_slice().to_vec()),
            _ => Err(OpenReadError::FileDoesNotExist(path.to_path_buf())),
        }
    }

    fn atomic_write(&self, _: &Path, _: &[u8]) -> io::Result<()> {
        Err(io::Error::other("read-only directory"))
    }

    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }

    fn acquire_lock(&self, _: &Lock) -> Result<DirectoryLock, LockError> {
        Ok(DirectoryLock::from(Box::new(())))
    }

    fn watch(&self, _: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

/// One segment file as a Tantivy `FileHandle`. Reads try the hotcache, then the block cache;
/// async reads fetch what is missing, sync reads fall back to a blocking fetch.
#[derive(Debug)]
struct BlobHandle {
    dir: Arc<Inner>,
    segment: Arc<OpenSegment>,
    name: String,
    range: Range<u64>,
}

impl BlobHandle {
    /// The range in the segment object, or an error if it leaves the file.
    fn absolute(&self, r: &Range<usize>) -> io::Result<Range<u64>> {
        let len = self.range.end - self.range.start;
        if r.start > r.end || r.end as u64 > len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("{}: read {r:?} past its length {len}", self.name),
            ));
        }
        Ok(self.range.start + r.start as u64..self.range.start + r.end as u64)
    }

    fn hot(&self, r: &Range<usize>) -> Option<OwnedBytes> {
        let hot = self
            .segment
            .head
            .hotcache
            .get(&self.name, r.start as u64..r.end as u64)?;
        Some(OwnedBytes::new(hot.to_vec()))
    }

    async fn fetch(&self, abs: Range<u64>) -> io::Result<OwnedBytes> {
        let s = &self.segment;
        if let Some(cache) = &self.dir.whole_segments
            && cache.accepts(s.size)
            && let Some(bytes) = cache.read(&s.url, s.size, abs.clone()).await
        {
            return Ok(OwnedBytes::new(bytes));
        }
        self.dir
            .cache
            .read(&self.dir.store, &s.url, &s.key, s.size, abs)
            .await
            .map_err(io::Error::other)
    }
}

impl HasLen for BlobHandle {
    fn len(&self) -> usize {
        (self.range.end - self.range.start) as usize
    }
}

#[async_trait]
impl FileHandle for BlobHandle {
    fn read_bytes(&self, r: Range<usize>) -> io::Result<OwnedBytes> {
        if let Some(b) = self.hot(&r) {
            return Ok(b);
        }
        let abs = self.absolute(&r)?;
        let s = &self.segment;
        if let Some(b) = self.dir.cache.get(&s.url, s.size, abs.clone()) {
            return Ok(b);
        }
        // Only reached when no warm-up covered the read; the caller is a blocking thread.
        self.dir.rt.block_on(self.fetch(abs))
    }

    async fn read_bytes_async(&self, r: Range<usize>) -> io::Result<OwnedBytes> {
        if let Some(b) = self.hot(&r) {
            return Ok(b);
        }
        let abs = self.absolute(&r)?;
        self.fetch(abs).await
    }
}
