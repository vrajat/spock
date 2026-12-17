//! Segment build and `*.seg.puffin` files: one Tantivy segment as one Puffin data file.
//!
//! Blobs: each segment file, then the segment meta, then the hotcache, then the footer.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, OwnedBytes, WatchCallback,
    WatchHandle, WritePtr,
};
use tantivy::indexer::NoMergePolicy;
use tantivy::{HasLen, Index, ReloadPolicy, Searcher};

use crate::format::schema::{self, Doc, SpockSchema};
use crate::storage::Store;
use crate::{Error, Result};

/// Blob type of one Tantivy segment file; property `file` is its name.
pub const FILE_BLOB: &str = "spock-tantivy-file-v1";
/// Blob type of the segment meta (JSON).
pub const META_BLOB: &str = "spock-segment-meta-v1";
/// Blob type of the hotcache.
pub const HOTCACHE_BLOB: &str = "spock-hotcache-v1";
/// Default size of the first suffix read of a segment file (1 MiB).
pub const DEFAULT_FIRST_READ: u64 = 1 << 20;
/// Key looked up in every indexed field so the hotcache holds the term dictionary index.
pub const PROBE_TERM: &[u8] = b"a";

const MAGIC: &[u8; 4] = b"PFA1";
/// Footer struct after the payload: payload size (u32 LE), flags (4 bytes), magic.
const FOOTER_STRUCT: usize = 12;
const COPY_CHUNK: usize = 1 << 20;
/// Tantivy's smallest indexing budget per thread (15,000,000 B), rounded up to 15 MiB.
const MIN_ARENA: usize = 15 << 20;
/// Heap reserved for fixed build overhead outside the arena and the queue cap.
const OVERHEAD: usize = 16 << 20;
/// Most segments merged at once; merge memory grows with the fan-in.
pub const MERGE_FANIN: usize = 10;

/// Segment build settings. `heap_mib` is the Tantivy indexing heap (one thread).
#[derive(Clone, Debug)]
pub struct BuildConfig {
    pub heap_mib: usize,
}

impl Default for BuildConfig {
    fn default() -> Self {
        BuildConfig { heap_mib: 256 }
    }
}

/// The `spock-segment-meta-v1` blob: what a reader needs to list the segment in `meta.json`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub segment_id: String,
    pub max_doc: u32,
    pub schema: Value,
    pub index_settings: Value,
}

impl SegmentMeta {
    /// Tantivy `meta.json` bytes for these segments, with no deletes.
    pub fn index_meta_json(segments: &[&SegmentMeta]) -> Result<Vec<u8>> {
        let first = segments
            .first()
            .ok_or_else(|| Error::Invalid("meta.json needs a segment".into()))?;
        let segs: Vec<Value> = segments
            .iter()
            .map(|s| {
                serde_json::json!({"segment_id": s.segment_id, "max_doc": s.max_doc, "deletes": null})
            })
            .collect();
        let meta = serde_json::json!({
            "index_settings": first.index_settings,
            "segments": segs,
            "schema": first.schema,
            "opstamp": 0,
        });
        Ok(serde_json::to_vec(&meta)?)
    }
}

/// One hotcache range of a segment file.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct HotEntry {
    pub file: String,
    pub offset: u64,
    pub length: u64,
}

/// Byte ranges of segment files that open, reader, searcher and probe lookups read.
/// Blob layout: header length (u32 LE), JSON header `[HotEntry]` sorted, then the bytes in order.
#[derive(Clone, Debug, Default)]
pub struct Hotcache {
    entries: Vec<HotEntry>,
    starts: Vec<usize>,
    bytes: Bytes,
}

impl Hotcache {
    pub fn entries(&self) -> &[HotEntry] {
        &self.entries
    }

    /// Bytes held, without the header.
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// The bytes of `range` in `file` if one entry covers all of it.
    pub fn get(&self, file: &str, range: Range<u64>) -> Option<Bytes> {
        self.entries
            .iter()
            .zip(&self.starts)
            .find_map(|(e, &start)| {
                let end = e.offset + e.length;
                (e.file == file && e.offset <= range.start && range.end <= end).then(|| {
                    let from = start + (range.start - e.offset) as usize;
                    self.bytes
                        .slice(from..from + (range.end - range.start) as usize)
                })
            })
    }

    fn from_parts(entries: Vec<HotEntry>, bytes: Bytes) -> Hotcache {
        let mut starts = Vec::with_capacity(entries.len());
        let mut at = 0;
        for e in &entries {
            starts.push(at);
            at += e.length as usize;
        }
        Hotcache {
            entries,
            starts,
            bytes,
        }
    }

    fn encode(&self) -> Result<Vec<u8>> {
        let header = serde_json::to_vec(&self.entries)?;
        let mut out = Vec::with_capacity(4 + header.len() + self.bytes.len());
        out.extend_from_slice(&(header.len() as u32).to_le_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&self.bytes);
        Ok(out)
    }

    fn decode(blob: Bytes) -> Result<Hotcache> {
        let bad = || Error::Invalid("hotcache blob is malformed".into());
        let n = u32::from_le_bytes(blob.get(..4).ok_or_else(bad)?.try_into().unwrap()) as usize;
        let header = blob.get(4..4 + n).ok_or_else(bad)?;
        let entries: Vec<HotEntry> = serde_json::from_slice(header)?;
        let hc = Hotcache::from_parts(entries, blob.slice(4 + n..));
        let total: u64 = hc.entries.iter().map(|e| e.length).sum();
        if total != hc.bytes.len() as u64 {
            return Err(bad());
        }
        Ok(hc)
    }
}

/// A merged segment in its temp dir, with its meta and recorded hotcache.
#[derive(Debug)]
pub struct BuiltSegment {
    dir: tempfile::TempDir,
    /// Segment file names and sizes, sorted by name.
    pub files: Vec<(String, u64)>,
    pub meta: SegmentMeta,
    pub hotcache: Hotcache,
    /// Segments flushed during indexing, before the merge rounds.
    pub flushed_segments: usize,
}

impl BuiltSegment {
    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

/// Builds one merged segment from `docs` in a temp dir, then records its hotcache.
/// Indexing uses one thread within `heap_mib`; flushed segments merge in rounds of `MERGE_FANIN`.
pub fn build_segment<I>(docs: I, config: &BuildConfig) -> Result<BuiltSegment>
where
    I: IntoIterator<Item = Result<Doc>>,
{
    let budget = (config.heap_mib << 20)
        .checked_sub(OVERHEAD)
        .filter(|b| b / 2 >= MIN_ARENA)
        .ok_or_else(|| Error::Invalid("heap_mib must be at least 46".into()))?;
    let half = budget / 2;
    let dir = tempfile::TempDir::new()?;
    let s = SpockSchema::new();
    let index = Index::create_in_dir(dir.path(), s.schema.clone())?;
    schema::register_analyzer(&index);
    // Tantivy's budget counts its arena but not its queue of up to 10,000 pending documents,
    // so half the budget goes to the arena and a commit caps queued document bytes at the rest.
    let mut writer = index.writer_with_num_threads::<tantivy::TantivyDocument>(1, half)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    let mut queued = 0;
    for doc in docs {
        let doc = doc?;
        queued += doc_bytes(&doc);
        writer.add_document(s.document(&doc))?;
        if queued >= half {
            writer.commit()?;
            queued = 0;
        }
    }
    writer.commit()?;
    let mut ids = index.searchable_segment_ids()?;
    let flushed_segments = ids.len();
    if ids.is_empty() {
        return Err(Error::Invalid(
            "a segment needs at least one document".into(),
        ));
    }
    while ids.len() > 1 {
        for chunk in ids.chunks(MERGE_FANIN) {
            if chunk.len() > 1 {
                writer.merge(chunk).wait()?;
            }
        }
        ids = index.searchable_segment_ids()?;
    }
    writer.wait_merging_threads()?;

    let metas = index.searchable_segment_metas()?;
    let [seg] = metas.as_slice() else {
        return Err(Error::Invalid(format!(
            "expected one segment, got {}",
            metas.len()
        )));
    };
    let segment_id = seg.id().uuid_string();
    let index_meta: Value = serde_json::from_slice(&std::fs::read(dir.path().join("meta.json"))?)?;
    let meta = SegmentMeta {
        segment_id: segment_id.clone(),
        max_doc: seg.max_doc(),
        schema: index_meta["schema"].clone(),
        index_settings: index_meta["index_settings"].clone(),
    };
    let mut files = vec![];
    for entry in std::fs::read_dir(dir.path())? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with(&segment_id) {
            files.push((name, entry.metadata()?.len()));
        }
    }
    files.sort();
    let hotcache = record_hotcache(dir.path(), &files)?;
    Ok(BuiltSegment {
        dir,
        files,
        meta,
        hotcache,
        flushed_segments,
    })
}

/// Approximate heap bytes of a queued document: its text twice (fields and `_source`).
fn doc_bytes(doc: &Doc) -> usize {
    let text = doc.id.len() + doc.title.len() + doc.body.len();
    let url = doc.url.as_ref().map_or(0, String::len);
    let attrs: usize = doc.fields.keys().map(|k| k.len() + 32).sum();
    2 * (text + url + attrs) + 256
}

/// Opens the segment through a recording directory: open, reader, searcher, probe lookups.
/// The recorded ranges, plus every `.fieldnorm` file whole, become the hotcache.
fn record_hotcache(dir: &Path, files: &[(String, u64)]) -> Result<Hotcache> {
    let recording = RecordingDirectory {
        inner: Arc::new(MmapDirectory::open(dir).map_err(|e| Error::Io(std::io::Error::other(e)))?),
        log: Arc::default(),
    };
    let log = recording.log.clone();
    let index = Index::open(recording)?;
    schema::register_analyzer(&index);
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    probe_terms(&reader.searcher())?;

    let mut ranges: BTreeMap<String, Vec<Range<u64>>> = BTreeMap::new();
    for (path, r) in log.lock().unwrap().iter() {
        let name = path.to_string_lossy().to_string();
        if files.iter().any(|(f, _)| *f == name) {
            ranges
                .entry(name)
                .or_default()
                .push(r.start as u64..r.end as u64);
        }
    }
    for (name, len) in files.iter().filter(|(f, _)| f.ends_with(".fieldnorm")) {
        ranges.entry(name.clone()).or_default().push(0..*len);
    }
    let mut entries = vec![];
    let mut bytes = Vec::new();
    for (file, mut rs) in ranges {
        let mut f = File::open(dir.join(&file))?;
        for r in merge_ranges(&mut rs) {
            let mut buf = vec![0; (r.end - r.start) as usize];
            std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(r.start))?;
            f.read_exact(&mut buf)?;
            bytes.extend_from_slice(&buf);
            entries.push(HotEntry {
                file: file.clone(),
                offset: r.start,
                length: r.end - r.start,
            });
        }
    }
    Ok(Hotcache::from_parts(entries, Bytes::from(bytes)))
}

/// Looks up `PROBE_TERM` in every indexed field of every segment (async, as queries do).
pub fn probe_terms(searcher: &Searcher) -> Result<()> {
    let schema = searcher.schema();
    for seg in searcher.segment_readers() {
        for (field, entry) in schema.fields() {
            if entry.is_indexed() {
                let inverted = seg.inverted_index(field)?;
                futures::executor::block_on(inverted.terms().get_async(PROBE_TERM))?;
            }
        }
    }
    Ok(())
}

fn merge_ranges(rs: &mut [Range<u64>]) -> Vec<Range<u64>> {
    rs.sort_by_key(|r| (r.start, r.end));
    let mut out: Vec<Range<u64>> = vec![];
    for r in rs.iter().filter(|r| r.start < r.end) {
        match out.last_mut() {
            Some(last) if r.start <= last.end => last.end = last.end.max(r.end),
            _ => out.push(r.clone()),
        }
    }
    out
}

/// Byte ranges read, by file.
type ReadLog = Arc<Mutex<Vec<(PathBuf, Range<usize>)>>>;

/// A Tantivy directory over another that logs every byte range read from it.
#[derive(Clone, Debug)]
struct RecordingDirectory {
    inner: Arc<dyn Directory>,
    log: ReadLog,
}

#[derive(Debug)]
struct RecordingHandle {
    path: PathBuf,
    inner: Arc<dyn FileHandle>,
    log: ReadLog,
}

impl HasLen for RecordingHandle {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

#[async_trait]
impl FileHandle for RecordingHandle {
    fn read_bytes(&self, range: Range<usize>) -> std::io::Result<OwnedBytes> {
        self.log
            .lock()
            .unwrap()
            .push((self.path.clone(), range.clone()));
        self.inner.read_bytes(range)
    }

    async fn read_bytes_async(&self, range: Range<usize>) -> std::io::Result<OwnedBytes> {
        self.read_bytes(range)
    }
}

impl Directory for RecordingDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        Ok(Arc::new(RecordingHandle {
            path: path.to_path_buf(),
            inner: self.inner.get_file_handle(path)?,
            log: self.log.clone(),
        }))
    }

    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.inner.delete(path)
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.inner.exists(path)
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.inner.open_write(path)
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        self.inner.atomic_read(path)
    }

    fn atomic_write(&self, path: &Path, data: &[u8]) -> std::io::Result<()> {
        self.inner.atomic_write(path, data)
    }

    fn sync_directory(&self) -> std::io::Result<()> {
        self.inner.sync_directory()
    }

    fn acquire_lock(&self, lock: &Lock) -> Result<DirectoryLock, LockError> {
        self.inner.acquire_lock(lock)
    }

    fn watch(&self, callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(callback)
    }
}

/// One blob entry of a Puffin footer (Iceberg Puffin spec, uncompressed).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct BlobMeta {
    #[serde(rename = "type")]
    pub blob_type: String,
    pub fields: Vec<i32>,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub offset: u64,
    pub length: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
struct Footer {
    blobs: Vec<BlobMeta>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    properties: BTreeMap<String, String>,
}

/// A written segment file: its size and footer blobs.
#[derive(Clone, Debug)]
pub struct SegmentFile {
    pub size: u64,
    pub max_doc: u32,
    pub blobs: Vec<BlobMeta>,
}

/// Writes `seg` to `key` as a Puffin file in one streaming PUT. Segment files are copied in
/// 1 MiB chunks, so memory does not grow with the segment size.
pub async fn write_segment(store: &Store, key: &str, seg: &BuiltSegment) -> Result<SegmentFile> {
    let mut w = store.writer(key).await?;
    let mut at = MAGIC.len() as u64;
    w.write(Bytes::from_static(MAGIC)).await?;
    let mut blobs = vec![];
    let mut blob = |blob_type: &str, offset: u64, length: u64, file: Option<&str>| {
        blobs.push(BlobMeta {
            blob_type: blob_type.into(),
            fields: vec![],
            snapshot_id: -1,
            sequence_number: -1,
            offset,
            length,
            properties: file
                .map(|f| [("file".to_string(), f.to_string())].into())
                .unwrap_or_default(),
        });
    };
    for (name, len) in &seg.files {
        let mut f = File::open(seg.path().join(name))?;
        let mut copied = 0;
        loop {
            let mut buf = vec![0; COPY_CHUNK];
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            buf.truncate(n);
            copied += n as u64;
            w.write(Bytes::from(buf)).await?;
        }
        if copied != *len {
            return Err(Error::Invalid(format!(
                "{name} changed while it was copied"
            )));
        }
        blob(FILE_BLOB, at, copied, Some(name));
        at += copied;
    }
    let meta = serde_json::to_vec(&seg.meta)?;
    blob(META_BLOB, at, meta.len() as u64, None);
    at += meta.len() as u64;
    w.write(Bytes::from(meta)).await?;
    let hot = seg.hotcache.encode()?;
    blob(HOTCACHE_BLOB, at, hot.len() as u64, None);
    w.write(Bytes::from(hot)).await?;

    let payload = serde_json::to_vec(&Footer {
        blobs: blobs.clone(),
        properties: [("created-by".to_string(), "spock".to_string())].into(),
    })?;
    let mut footer = Vec::with_capacity(payload.len() + 16);
    footer.extend_from_slice(MAGIC);
    footer.extend_from_slice(&payload);
    footer.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    footer.extend_from_slice(&[0; 4]);
    footer.extend_from_slice(MAGIC);
    w.write(Bytes::from(footer)).await?;
    let size = w.close().await?;
    Ok(SegmentFile {
        size,
        max_doc: seg.meta.max_doc,
        blobs,
    })
}

/// What a reader learns from a segment file's suffix: file ranges, meta and hotcache.
#[derive(Clone, Debug)]
pub struct SegmentHead {
    /// Segment file name → byte range in the Puffin file.
    pub files: BTreeMap<String, Range<u64>>,
    pub meta: SegmentMeta,
    pub hotcache: Hotcache,
}

impl SegmentHead {
    /// Reads the footer, meta and hotcache with one suffix GET of `first_read` bytes; more
    /// range GETs only if they do not fit. `size` comes from the manifest.
    pub async fn read(store: &Store, key: &str, size: u64, first_read: u64) -> Result<SegmentHead> {
        let bad = |why: &str| Error::Invalid(format!("{key}: {why}"));
        let mut tail_start = size.saturating_sub(first_read);
        let mut tail = store.read_suffix(key, size, first_read).await?;
        let n = tail.len();
        if n < FOOTER_STRUCT || &tail[n - 4..] != MAGIC {
            return Err(bad("not a Puffin file"));
        }
        if tail[n - 8..n - 4] != [0; 4] {
            return Err(bad("compressed Puffin footers are not supported"));
        }
        let payload_len = u32::from_le_bytes(tail[n - 12..n - 8].try_into().unwrap()) as u64;
        let footer_start = size
            .checked_sub(payload_len + FOOTER_STRUCT as u64 + 4)
            .ok_or_else(|| bad("footer is longer than the file"))?;
        let footer = read_from(store, key, &mut tail, &mut tail_start, footer_start).await?;
        let footer_bytes = footer.slice(4..4 + payload_len as usize);
        let footer: Footer = serde_json::from_slice(&footer_bytes)?;

        let find = |t: &str| {
            footer
                .blobs
                .iter()
                .find(|b| b.blob_type == t)
                .ok_or_else(|| bad(t))
        };
        let (meta, hot) = (find(META_BLOB)?, find(HOTCACHE_BLOB)?);
        let need = meta.offset.min(hot.offset);
        read_from(store, key, &mut tail, &mut tail_start, need).await?;
        let blob = |b: &BlobMeta| {
            let from = (b.offset - tail_start) as usize;
            tail.slice(from..from + b.length as usize)
        };
        let meta: SegmentMeta = serde_json::from_slice(&blob(meta))?;
        let hotcache = Hotcache::decode(blob(hot))?;
        let files = footer
            .blobs
            .iter()
            .filter(|b| b.blob_type == FILE_BLOB)
            .map(|b| {
                let name = b
                    .properties
                    .get("file")
                    .ok_or_else(|| bad("file blob without name"))?;
                Ok((name.clone(), b.offset..b.offset + b.length))
            })
            .collect::<Result<_>>()?;
        Ok(SegmentHead {
            files,
            meta,
            hotcache,
        })
    }
}

/// Makes `tail` start at or before `from` (one more range GET if needed); returns `tail[from..]`.
async fn read_from(
    store: &Store,
    key: &str,
    tail: &mut Bytes,
    tail_start: &mut u64,
    from: u64,
) -> Result<Bytes> {
    if from < *tail_start {
        let head = store.read_range(key, from..*tail_start).await?;
        let mut joined = Vec::with_capacity(head.len() + tail.len());
        joined.extend_from_slice(&head);
        joined.extend_from_slice(tail);
        *tail = Bytes::from(joined);
        *tail_start = from;
    }
    Ok(tail.slice((from - *tail_start) as usize..))
}
