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
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, Literal, PrimitiveType,
    Schema, Struct, Type,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tantivy::directory::error::{DeleteError, LockError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, MmapDirectory, OwnedBytes, WatchCallback,
    WatchHandle, WritePtr,
};
use tantivy::indexer::NoMergePolicy;
use tantivy::{HasLen, Index, ReloadPolicy, Searcher};

use crate::format::analysis::AnalyzerConfig;
use crate::format::puffin::{BlobMeta, PuffinWriter, Tail};
use crate::format::schema::{Doc, SpockSchema, TimestampConfig};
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

/// Tantivy's smallest indexing budget per thread (15,000,000 B), rounded up to 15 MiB.
const MIN_ARENA: usize = 15 << 20;
/// Heap reserved for fixed build overhead outside the arena and the queue cap.
const OVERHEAD: usize = 16 << 20;
/// Most segments merged at once; merge memory grows with the fan-in.
pub const MERGE_FANIN: usize = 10;

/// Whether Iceberg timestamp metrics can be attached without risking a field-id/type mismatch.
pub(crate) fn timestamp_metrics_enabled(schema: &Schema, timestamp: &TimestampConfig) -> bool {
    timestamp.field().is_some_and(|name| {
        schema.field_by_id(5).is_some_and(|field| {
            field.name == name
                && field.field_type.as_ref() == &Type::Primitive(PrimitiveType::Timestamptz)
        })
    })
}

/// Segment build settings. `heap_mib` is the Tantivy indexing heap (one thread);
/// `analyzers` is the index's durable analysis, which sets each text field's analyzer;
/// `timestamp` is the index's durable timestamp-field contract.
#[derive(Clone, Debug)]
pub struct BuildConfig {
    pub heap_mib: usize,
    pub analyzers: AnalyzerConfig,
    pub timestamp: TimestampConfig,
}

impl Default for BuildConfig {
    fn default() -> Self {
        BuildConfig {
            heap_mib: 256,
            analyzers: AnalyzerConfig::legacy(),
            timestamp: TimestampConfig::none(),
        }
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
        let listed: Vec<_> = segments.iter().map(|s| (*s, 0)).collect();
        Self::index_meta_json_with_deletes(&listed, 0)
    }

    /// Tantivy `meta.json` bytes for these segments. Each is paired with its number of deleted
    /// docs; where it is not 0 the entry names `delete_opstamp`, which names its `.del` file.
    pub fn index_meta_json_with_deletes(
        segments: &[(&SegmentMeta, u32)],
        delete_opstamp: u64,
    ) -> Result<Vec<u8>> {
        let (first, _) = segments
            .first()
            .ok_or_else(|| Error::Invalid("meta.json needs a segment".into()))?;
        let segs: Vec<Value> = segments
            .iter()
            .map(|(s, deleted)| {
                let deletes = (*deleted > 0).then(
                    || serde_json::json!({"opstamp": delete_opstamp, "num_deleted_docs": deleted}),
                );
                serde_json::json!({"segment_id": s.segment_id, "max_doc": s.max_doc, "deletes": deletes})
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
    /// Inclusive timestamp bounds in UTC epoch microseconds, when at least one doc has a value.
    pub timestamp_bounds: Option<(i64, i64)>,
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
    let half = arena_bytes(config.heap_mib)?;
    let dir = tempfile::TempDir::new()?;
    let s = SpockSchema::with_analyzers_and_timestamp(&config.analyzers, &config.timestamp);
    let index = Index::create_in_dir(dir.path(), s.schema.clone())?;
    config.analyzers.register(&index)?;
    // Tantivy's budget counts its arena but not its queue of up to 10,000 pending documents,
    // so half the budget goes to the arena and a commit caps queued document bytes at the rest.
    let mut writer = index.writer_with_num_threads::<tantivy::TantivyDocument>(1, half)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));
    let mut queued = 0;
    let mut timestamp_bounds: Option<(i64, i64)> = None;
    for doc in docs {
        let doc = doc?;
        let document = s.document(&doc)?;
        if let Some(ms) = doc.timestamp {
            let micros = ms.checked_mul(1_000).ok_or_else(|| {
                Error::Invalid(format!(
                    "timestamp {ms} is outside the Iceberg microsecond range"
                ))
            })?;
            timestamp_bounds = Some(match timestamp_bounds {
                Some((min, max)) => (min.min(micros), max.max(micros)),
                None => (micros, micros),
            });
        }
        queued += doc_bytes(&doc);
        writer.add_document(document)?;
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
    let mut built = finish_segment(dir, &index, flushed_segments, &config.analyzers)?;
    built.timestamp_bounds = timestamp_bounds;
    Ok(built)
}

/// Half of the heap after the fixed overhead: the Tantivy arena size, and the queue cap.
pub(crate) fn arena_bytes(heap_mib: usize) -> Result<usize> {
    let budget = (heap_mib << 20)
        .checked_sub(OVERHEAD)
        .filter(|b| b / 2 >= MIN_ARENA)
        .ok_or_else(|| Error::Invalid("heap_mib must be at least 46".into()))?;
    Ok(budget / 2)
}

/// Wraps the one segment that `index` (in `dir`) holds: its meta, file list and hotcache.
pub(crate) fn finish_segment(
    dir: tempfile::TempDir,
    index: &Index,
    flushed_segments: usize,
    analyzers: &AnalyzerConfig,
) -> Result<BuiltSegment> {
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
    let hotcache = record_hotcache(dir.path(), &files, analyzers)?;
    Ok(BuiltSegment {
        dir,
        files,
        meta,
        hotcache,
        timestamp_bounds: None,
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
fn record_hotcache(
    dir: &Path,
    files: &[(String, u64)],
    analyzers: &AnalyzerConfig,
) -> Result<Hotcache> {
    let recording = RecordingDirectory {
        inner: Arc::new(MmapDirectory::open(dir).map_err(|e| Error::Io(std::io::Error::other(e)))?),
        log: Arc::default(),
    };
    let log = recording.log.clone();
    let index = Index::open(recording)?;
    analyzers.register(&index)?;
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
    let mut w = PuffinWriter::new(store, key).await?;
    for (name, len) in &seg.files {
        let props = [("file".to_string(), name.clone())].into();
        w.add_file(FILE_BLOB, props, &seg.path().join(name), *len)
            .await?;
    }
    let meta = Bytes::from(serde_json::to_vec(&seg.meta)?);
    w.add(META_BLOB, vec![], BTreeMap::new(), meta).await?;
    let hot = Bytes::from(seg.hotcache.encode()?);
    w.add(HOTCACHE_BLOB, vec![], BTreeMap::new(), hot).await?;
    let (size, blobs) = w.finish().await?;
    Ok(SegmentFile {
        size,
        max_doc: seg.meta.max_doc,
        blobs,
    })
}

impl SegmentFile {
    /// The iceberg data file entry for this segment at `url`. `split_offsets` holds the
    /// suffix start (the meta blob offset), so a reader can ask for exactly the suffix.
    pub fn data_file(&self, url: &str) -> Result<DataFile> {
        self.data_file_with_partition_value_and_bounds(url, 0, false, None, None)
    }

    /// Data file with the transformed timestamp partition value, when partitioned.
    pub fn data_file_with_partition(&self, url: &str, partition: Option<i32>) -> Result<DataFile> {
        self.data_file_with_partition_value(url, 0, true, partition)
    }

    /// Data file with an explicit partitioned flag so a null timestamp differs from no spec.
    pub fn data_file_with_partition_value(
        &self,
        url: &str,
        partition_spec_id: i32,
        partitioned: bool,
        partition: Option<i32>,
    ) -> Result<DataFile> {
        self.data_file_with_partition_value_and_bounds(
            url,
            partition_spec_id,
            partitioned,
            partition,
            None,
        )
    }

    /// Data file entry with optional Iceberg timestamp metrics. Bounds must only be supplied
    /// when the current table schema maps the configured timestamp field to id 5/Timestamptz.
    pub fn data_file_with_partition_value_and_bounds(
        &self,
        url: &str,
        partition_spec_id: i32,
        partitioned: bool,
        partition: Option<i32>,
        timestamp_bounds: Option<(i64, i64)>,
    ) -> Result<DataFile> {
        let partition = if partitioned {
            std::iter::once(partition.map(Literal::int)).collect()
        } else {
            Struct::empty()
        };
        self.data_file_with_partition_struct_and_bounds(
            url,
            partition_spec_id,
            partition,
            timestamp_bounds,
        )
    }

    /// Data file entry preserving an existing Iceberg partition struct and spec id.
    pub(crate) fn data_file_with_partition_struct_and_bounds(
        &self,
        url: &str,
        partition_spec_id: i32,
        partition: Struct,
        timestamp_bounds: Option<(i64, i64)>,
    ) -> Result<DataFile> {
        let meta = self
            .blobs
            .iter()
            .find(|b| b.blob_type == META_BLOB)
            .ok_or_else(|| Error::Invalid(format!("{url}: no {META_BLOB} blob")))?;
        let mut builder = DataFileBuilder::default();
        builder
            .content(DataContentType::Data)
            .file_path(url.to_string())
            .file_format(DataFileFormat::Puffin)
            .record_count(self.max_doc as u64)
            .file_size_in_bytes(self.size)
            .partition_spec_id(partition_spec_id)
            .partition(partition)
            .split_offsets(Some(vec![meta.offset as i64]));
        if let Some((min, max)) = timestamp_bounds {
            builder
                .lower_bounds([(5, Datum::timestamptz_micros(min))].into())
                .upper_bounds([(5, Datum::timestamptz_micros(max))].into());
        }
        builder
            .build()
            .map_err(|e| Error::Invalid(format!("segment entry: {e}")))
    }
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
        Self::read_via(key, size, first_read, |r| store.read_range(key, r)).await
    }

    /// [`SegmentHead::read`] with the range reads done by `read`, so a caller can serve them
    /// from a cache before the store.
    pub async fn read_via<F, Fut>(
        key: &str,
        size: u64,
        first_read: u64,
        read: F,
    ) -> Result<SegmentHead>
    where
        F: Fn(Range<u64>) -> Fut,
        Fut: std::future::Future<Output = Result<Bytes>>,
    {
        let bad = |why: &str| Error::Invalid(format!("{key}: {why}"));
        let mut tail = Tail::read_via(key, size, first_read, &read).await?;
        let meta = tail.find(META_BLOB).ok_or_else(|| bad(META_BLOB))?.clone();
        let hot = tail
            .find(HOTCACHE_BLOB)
            .ok_or_else(|| bad(HOTCACHE_BLOB))?
            .clone();
        tail.extend_via(meta.offset.min(hot.offset), &read).await?;
        Self::decode(key, &tail, &meta, &hot)
    }

    fn decode(key: &str, tail: &Tail, meta: &BlobMeta, hot: &BlobMeta) -> Result<Self> {
        let bad = |why: &str| Error::Invalid(format!("{key}: {why}"));
        let meta: SegmentMeta = serde_json::from_slice(&tail.blob(meta)?)?;
        let hotcache = Hotcache::decode(tail.blob(hot)?)?;
        let files = tail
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
