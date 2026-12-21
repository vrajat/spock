//! `SnapshotDirectory`: a read-only Tantivy `Directory` over the segments of one snapshot.
//!
//! Segment files are ranges of Puffin blobs, served from the segment's hotcache, then the block
//! cache, then the store. `meta.json` is built in memory and `.del` files are the stored native
//! Tantivy bytes.

use std::collections::HashMap;
use std::io;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use tantivy::HasLen;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, OwnedBytes, WatchCallback, WatchHandle, WritePtr,
};
use tokio::runtime::Handle;

use crate::format::deletes::DeleteData;
use crate::format::segment::{SegmentHead, SegmentMeta};
use crate::index::cache::BlockCache;
use crate::storage::Store;
use crate::{Error, Result};

/// Opstamp that names every `.del` file; a snapshot has one delete file per segment.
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

/// A segment of a snapshot with its native Tantivy delete file, if any.
#[derive(Clone, Debug)]
pub struct SegmentInput {
    pub segment: Arc<OpenSegment>,
    pub delete: Option<Arc<DeleteData>>,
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
            let deleted = match &input.delete {
                Some(delete) => {
                    if delete.max_doc != seg.head.meta.max_doc {
                        return Err(Error::Invalid(format!(
                            "{}: delete file has {} docs, segment has {}",
                            seg.key, delete.max_doc, seg.head.meta.max_doc
                        )));
                    }
                    let id = &seg.head.meta.segment_id;
                    let name = format!("{id}.{DELETE_OPSTAMP}.del");
                    files.insert(PathBuf::from(name), Entry::Memory(delete.bytes.clone()));
                    delete.deleted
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
                rt,
                files,
            }),
        })
    }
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

    /// The block cache serves the range: memory, then the SSD tier, then the store.
    async fn fetch(&self, abs: Range<u64>) -> io::Result<OwnedBytes> {
        let s = &self.segment;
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
