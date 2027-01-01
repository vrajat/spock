//! P1.3: segment build, `*.seg.puffin` files, hotcache and build memory.
//!
//! Heap is measured with a counting global allocator in this test binary: it tracks live bytes
//! and their peak for every allocation in the process. A mutex runs the tests one at a time so
//! the peak belongs to one build.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeSet;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use spock::catalog::iceberg_io;
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{self, Attr, Doc, SpockSchema, TimestampConfig};
use spock::format::segment::{
    self, BuildConfig, BuiltSegment, DEFAULT_FIRST_READ, FILE_BLOB, HOTCACHE_BLOB, MERGE_FANIN,
    META_BLOB, SegmentHead, SegmentMeta,
};
use spock::storage::{Kind, Store};
use tantivy::collector::Count;
use tantivy::directory::error::{DeleteError, OpenReadError, OpenWriteError};
use tantivy::directory::{
    Directory, DirectoryLock, FileHandle, Lock, OwnedBytes, WatchCallback, WatchHandle, WritePtr,
};
use tantivy::query::QueryParser;
use tantivy::schema::{DateTimePrecision, FieldType, Value as _};
use tantivy::{HasLen, Index, ReloadPolicy};
use tempfile::TempDir;
use tokio::runtime::{Handle, Runtime};

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            PEAK.fetch_max(live, Ordering::Relaxed);
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

const MIB: usize = 1 << 20;

/// Deterministic synthetic docs: ~120-word bodies over a 4,000-word vocabulary.
fn docs(n: usize) -> impl Iterator<Item = spock::Result<Doc>> {
    docs_with(n, 120)
}

/// Synthetic docs with `body_words` words of about 8 bytes each per body.
fn docs_with(n: usize, body_words: usize) -> impl Iterator<Item = spock::Result<Doc>> {
    let word = |i: u64| format!("w{}x{}", i % 4_000, (i >> 20) % 13);
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    (0..n).map(move |i| {
        let title: Vec<_> = (0..5).map(|_| word(next())).collect();
        let body: Vec<_> = (0..body_words).map(|_| word(next())).collect();
        let mut fields = std::collections::BTreeMap::new();
        fields.insert("group".to_string(), Attr::Str(format!("g{}", i % 10)));
        fields.insert("n".to_string(), Attr::Num((i as u64).into()));
        Ok(Doc {
            id: format!("doc-{i}"),
            title: title.join(" "),
            body: body.join(" "),
            url: Some(format!("https://example.org/{i}")),
            fields,
            timestamp: None,
        })
    })
}

fn store(dir: &TempDir) -> Store {
    Store::open(&format!("file://{}", dir.path().display())).unwrap()
}

const KEY: &str = "ns/idx/data/seg-1.seg.puffin";

/// Builds and writes a segment of `n` docs; returns it, its Puffin size and the store.
fn build_and_write(
    rt: &Runtime,
    dir: &TempDir,
    n: usize,
    heap_mib: usize,
) -> (BuiltSegment, u64, Store) {
    let seg = segment::build_segment(
        docs(n),
        &BuildConfig {
            heap_mib,
            ..BuildConfig::default()
        },
    )
    .unwrap();
    let store = store(dir);
    let file = rt
        .block_on(segment::write_segment(&store, KEY, &seg))
        .unwrap();
    assert_eq!(
        file.size,
        std::fs::metadata(dir.path().join(KEY)).unwrap().len()
    );
    (seg, file.size, store)
}

/// Done when: the Puffin footer lists every segment file.
#[test]
fn footer_lists_every_segment_file() {
    let _g = serial();
    let rt = Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let (seg, size, store) = build_and_write(&rt, &dir, 3_000, 46);
    assert_eq!(seg.meta.max_doc, 3_000);

    let exts: BTreeSet<_> = seg
        .files
        .iter()
        .map(|(f, _)| f.rsplit('.').next().unwrap())
        .collect();
    for ext in ["term", "idx", "pos", "store", "fast", "fieldnorm"] {
        assert!(exts.contains(ext), "{ext} missing from {exts:?}");
    }

    // The crate's Puffin reader sees the same blobs, in order: files, meta, hotcache.
    let file_io = iceberg_io::file_io(&store);
    let input = file_io.new_input(store.url_of(KEY)).unwrap();
    let (listed, types, first_blob) = rt.block_on(async {
        let reader = iceberg::puffin::PuffinReader::new(input).await.unwrap();
        let fm = reader.file_metadata().await.unwrap().clone();
        let listed: Vec<(String, u64)> = fm
            .blobs()
            .iter()
            .filter(|b| b.blob_type() == FILE_BLOB)
            .map(|b| (b.properties()["file"].clone(), b.length()))
            .collect();
        let types: Vec<_> = fm
            .blobs()
            .iter()
            .map(|b| b.blob_type().to_string())
            .collect();
        let first = reader.blob(&fm.blobs()[0]).await.unwrap().data().to_vec();
        (listed, types, first)
    });
    assert_eq!(listed, seg.files);
    assert_eq!(&types[seg.files.len()..], [META_BLOB, HOTCACHE_BLOB]);
    let first_file = std::fs::read(seg.path().join(&seg.files[0].0)).unwrap();
    assert_eq!(first_blob, first_file);

    // spock's suffix reader agrees.
    let head = rt
        .block_on(SegmentHead::read(&store, KEY, size, DEFAULT_FIRST_READ))
        .unwrap();
    let names: Vec<_> = head.files.keys().cloned().collect();
    let built: Vec<_> = seg.files.iter().map(|(f, _)| f.clone()).collect();
    assert_eq!(names, built);
    assert_eq!(head.meta, seg.meta);
}

/// Deferred from P1.3: `SegmentHead::read` rejects a footer without the magic and blob ranges
/// outside the file.
#[test]
fn segment_head_rejects_a_damaged_footer() {
    let _g = serial();
    let rt = Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let (_seg, _size, store) = build_and_write(&rt, &dir, 300, 46);
    let path = dir.path().join(KEY);
    let good = std::fs::read(&path).unwrap();
    let n = good.len();
    let payload_len = u32::from_le_bytes(good[n - 12..n - 8].try_into().unwrap()) as usize;
    let footer_start = n - payload_len - 16;
    let read = |bytes: &[u8]| {
        std::fs::write(&path, bytes).unwrap();
        rt.block_on(SegmentHead::read(
            &store,
            KEY,
            bytes.len() as u64,
            DEFAULT_FIRST_READ,
        ))
    };
    let rejected = |bytes: &[u8], why: &str| match read(bytes) {
        Err(spock::Error::Invalid(m)) => assert!(m.contains(why), "{m} should mention {why}"),
        other => panic!("expected Invalid({why}), got {other:?}"),
    };
    // The footer is: magic, JSON payload, payload length, flags, magic.
    let with_footer = |edit: &dyn Fn(&mut serde_json::Value)| {
        let payload = &good[footer_start + 4..footer_start + 4 + payload_len];
        let mut json: serde_json::Value = serde_json::from_slice(payload).unwrap();
        edit(&mut json);
        let payload = serde_json::to_vec(&json).unwrap();
        let mut out = good[..footer_start].to_vec();
        out.extend_from_slice(b"PFA1");
        out.extend_from_slice(&payload);
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(b"PFA1");
        out
    };

    assert!(read(&good).is_ok());
    // The rewritten footer is valid until a blob is moved.
    assert!(read(&with_footer(&|_| {})).is_ok());

    let mut bad_start = good.clone();
    bad_start[footer_start] = b'X';
    rejected(&bad_start, "magic");
    let mut bad_end = good.clone();
    bad_end[n - 1] = b'X';
    rejected(&bad_end, "Puffin");

    let size = n as u64;
    rejected(
        &with_footer(&|j| j["blobs"][0]["length"] = (size + 1).into()),
        "outside the file",
    );
    rejected(
        &with_footer(&|j| j["blobs"][1]["offset"] = (footer_start as u64).into()),
        "outside the file",
    );
    rejected(
        &with_footer(&|j| {
            j["blobs"][0]["offset"] = (u64::MAX - 1).into();
            j["blobs"][0]["length"] = 10.into();
        }),
        "outside the file",
    );
    rejected(
        &with_footer(&|j| j["blobs"][0]["offset"] = 0.into()),
        "outside the file",
    );
}

/// Deferred from P1.3: only `title` and `body` carry fieldnorms.
#[test]
fn only_text_fields_have_fieldnorms() {
    let _g = serial();
    let seg = segment::build_segment(
        docs(200),
        &BuildConfig {
            heap_mib: 46,
            ..BuildConfig::default()
        },
    )
    .unwrap();
    let index = Index::open_in_dir(seg.path()).unwrap();
    let s = SpockSchema::new();
    let reader = index.reader().unwrap().searcher();
    let seg_reader = &reader.segment_readers()[0];
    for field in [s.title, s.body] {
        assert!(seg_reader.get_fieldnorms_reader(field).is_ok());
    }
    for field in [s.id, s.attrs] {
        assert!(seg_reader.get_fieldnorms_reader(field).is_err());
    }
    let norm_bytes: u64 = seg
        .files
        .iter()
        .filter(|(f, _)| f.ends_with(".fieldnorm"))
        .map(|(_, len)| *len)
        .sum();
    // Two fields at one byte per doc, plus a composite header; four fields would take over 800.
    assert!(norm_bytes < 3 * 200, "{norm_bytes}");
}

/// Done when: the hotcache covers open + searcher + probe lookups; a reopen makes no other reads.
#[test]
fn reopen_from_the_hotcache_makes_no_other_reads() {
    let _g = serial();
    let rt = Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let (seg, size, store) = build_and_write(&rt, &dir, 3_000, 46);

    let before = store.counters().snapshot();
    let head = rt
        .block_on(SegmentHead::read(&store, KEY, size, DEFAULT_FIRST_READ))
        .unwrap();
    let first = store.counters().snapshot().since(&before);
    assert_eq!(first.total_requests(), 1, "one suffix read: {first:?}");
    assert_eq!(first.requests(Kind::RangeGet), 1);

    let directory = PuffinSegmentDir::new(&store, rt.handle().clone(), &head);
    let before = store.counters().snapshot();
    let index = Index::open(directory).unwrap();
    schema::register_analyzer(&index);
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .unwrap();
    let searcher = reader.searcher();
    segment::probe_terms(&searcher).unwrap();
    let s = SpockSchema::new();
    for seg_reader in searcher.segment_readers() {
        for field in [s.title, s.body] {
            let norms = seg_reader.get_fieldnorms_reader(field).unwrap();
            for doc in 0..seg_reader.max_doc() {
                norms.fieldnorm_id(doc);
            }
        }
    }
    let reopen = store.counters().snapshot().since(&before);
    assert_eq!(
        reopen.total_requests(),
        0,
        "reopen read outside the hotcache: {reopen:?}"
    );
    assert_eq!(searcher.num_docs(), seg.meta.max_doc as u64);

    // The reopened index answers queries (these reads go to the store).
    let q = QueryParser::for_index(&index, vec![s.title, s.body])
        .parse_query("w17x2")
        .unwrap();
    assert!(searcher.search(&q, &Count).unwrap() > 0);
}

/// Done when: peak heap stays near `heap_mib` for a 50k-doc build.
#[test]
fn build_heap_stays_near_heap_mib() {
    let _g = serial();
    let rt = Runtime::new().unwrap();
    let dir = TempDir::new().unwrap();
    let heap_mib = 64;
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let (seg, size, store) = build_and_write(&rt, &dir, 50_000, heap_mib);
    let peak = PEAK.load(Ordering::Relaxed) - base;

    let head = rt
        .block_on(SegmentHead::read(&store, KEY, size, DEFAULT_FIRST_READ))
        .unwrap();
    let files_end = head.files.values().map(|r| r.end).max().unwrap();
    eprintln!(
        "50k docs: segment file {size} B, segment files {} B, hotcache {} B ({} entries), \
         suffix (meta + hotcache + footer) {} B, peak heap {:.1} MiB for heap_mib {heap_mib}",
        seg.files.iter().map(|(_, l)| l).sum::<u64>(),
        head.hotcache.len(),
        head.hotcache.entries().len(),
        size - files_end,
        peak as f64 / MIB as f64,
    );
    assert_eq!(seg.meta.max_doc, 50_000);
    assert!(
        size - files_end <= DEFAULT_FIRST_READ,
        "the first read covers the suffix"
    );
    assert!(
        peak <= heap_mib * MIB + heap_mib * MIB / 10,
        "peak {peak} B is over 1.1 × heap_mib"
    );
}

/// Done when: 1,500 docs of ~40 KB at `heap_mib` 48 stay within 1.1 × heap and merge in rounds.
/// About 70 s in debug builds, 9 s in release; run with `cargo test --release -- --ignored`.
#[test]
#[ignore]
fn build_heap_bounded_for_long_docs() {
    let _g = serial();
    let heap_mib = 48;
    let base = LIVE.load(Ordering::Relaxed);
    PEAK.store(base, Ordering::Relaxed);
    let started = std::time::Instant::now();
    let seg = segment::build_segment(
        docs_with(1_500, 5_000),
        &BuildConfig {
            heap_mib,
            ..BuildConfig::default()
        },
    )
    .unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - base;
    eprintln!(
        "1,500 long docs: {} flushed segments, peak heap {:.1} MiB for heap_mib {heap_mib}, {:.1} s",
        seg.flushed_segments,
        peak as f64 / MIB as f64,
        started.elapsed().as_secs_f64(),
    );
    assert_eq!(seg.meta.max_doc, 1_500);
    assert!(
        seg.flushed_segments > MERGE_FANIN,
        "{}",
        seg.flushed_segments
    );
    assert!(
        peak <= heap_mib * MIB + heap_mib * MIB / 10,
        "peak {peak} B is over 1.1 × heap_mib"
    );
}

#[test]
fn heap_below_the_minimum_is_an_error() {
    let _g = serial();
    let err = segment::build_segment(
        docs(10),
        &BuildConfig {
            heap_mib: 45,
            ..BuildConfig::default()
        },
    )
    .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err:?}");
}

#[test]
fn empty_build_is_an_error() {
    let _g = serial();
    let err = segment::build_segment(
        docs(0),
        &BuildConfig {
            heap_mib: 46,
            ..BuildConfig::default()
        },
    )
    .unwrap_err();
    assert!(matches!(err, spock::Error::Invalid(_)), "{err:?}");
}

#[test]
fn index_meta_json_opens_as_tantivy_meta() {
    let _g = serial();
    let seg = segment::build_segment(
        docs(10),
        &BuildConfig {
            heap_mib: 46,
            ..BuildConfig::default()
        },
    )
    .unwrap();
    let json = SegmentMeta::index_meta_json(&[&seg.meta]).unwrap();
    std::fs::write(seg.path().join("meta.json"), json).unwrap();
    let index = Index::open_in_dir(seg.path()).unwrap();
    assert_eq!(index.reader().unwrap().searcher().num_docs(), 10);
}

/// A read-only directory over one `*.seg.puffin` in a `Store`: hotcache first, then range GETs.
/// It is the smallest directory that proves the hotcache claim; P1.5 builds the real one.
#[derive(Clone, Debug)]
struct PuffinSegmentDir {
    store: Store,
    rt: Handle,
    files: Arc<std::collections::BTreeMap<PathBuf, Range<u64>>>,
    head: Arc<SegmentHead>,
    meta_json: Arc<Vec<u8>>,
}

impl PuffinSegmentDir {
    fn new(store: &Store, rt: Handle, head: &SegmentHead) -> Self {
        PuffinSegmentDir {
            store: store.clone(),
            rt,
            files: Arc::new(
                head.files
                    .iter()
                    .map(|(f, r)| (PathBuf::from(f), r.clone()))
                    .collect(),
            ),
            head: Arc::new(head.clone()),
            meta_json: Arc::new(SegmentMeta::index_meta_json(&[&head.meta]).unwrap()),
        }
    }
}

#[derive(Debug)]
struct BlobHandle {
    dir: PuffinSegmentDir,
    file: String,
    range: Range<u64>,
}

impl HasLen for BlobHandle {
    fn len(&self) -> usize {
        (self.range.end - self.range.start) as usize
    }
}

#[async_trait]
impl FileHandle for BlobHandle {
    fn read_bytes(&self, r: Range<usize>) -> std::io::Result<OwnedBytes> {
        let (start, end) = (r.start as u64, r.end as u64);
        if let Some(b) = self.dir.head.hotcache.get(&self.file, start..end) {
            return Ok(OwnedBytes::new(b.to_vec()));
        }
        let abs = self.range.start + start..self.range.start + end;
        let bytes = self
            .dir
            .rt
            .block_on(self.dir.store.read_range(KEY, abs))
            .map_err(std::io::Error::other)?;
        Ok(OwnedBytes::new(bytes.to_vec()))
    }

    async fn read_bytes_async(&self, r: Range<usize>) -> std::io::Result<OwnedBytes> {
        self.read_bytes(r)
    }
}

impl Directory for PuffinSegmentDir {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        let range = self
            .files
            .get(path)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_path_buf()))?;
        Ok(Arc::new(BlobHandle {
            dir: self.clone(),
            file: path.to_string_lossy().to_string(),
            range: range.clone(),
        }))
    }

    fn delete(&self, _: &Path) -> Result<(), DeleteError> {
        Ok(())
    }

    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(path == Path::new("meta.json") || self.files.contains_key(path))
    }

    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::wrap_io_error(
            std::io::Error::other("read-only"),
            path.to_path_buf(),
        ))
    }

    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        if path == Path::new("meta.json") {
            return Ok(self.meta_json.to_vec());
        }
        Err(OpenReadError::FileDoesNotExist(path.to_path_buf()))
    }

    fn atomic_write(&self, _: &Path, _: &[u8]) -> std::io::Result<()> {
        Err(std::io::Error::other("read-only"))
    }

    fn sync_directory(&self) -> std::io::Result<()> {
        Ok(())
    }

    fn acquire_lock(
        &self,
        _: &Lock,
    ) -> Result<DirectoryLock, tantivy::directory::error::LockError> {
        Ok(DirectoryLock::from(Box::new(())))
    }

    fn watch(&self, _: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

/// A segment built with configured analyzers records their tokenizer names in its meta schema
/// and reopens with the same per-field analyzers registered.
#[test]
fn configured_segment_records_and_reopens_analyzers() {
    let _g = serial();
    let cfg = spock::format::analysis::AnalyzerConfig::new("default-v1", "en_stem");
    cfg.validate().unwrap();
    let built = segment::build_segment(
        docs(20),
        &BuildConfig {
            heap_mib: 46,
            analyzers: cfg.clone(),
            ..BuildConfig::default()
        },
    )
    .unwrap();
    let fields = SpockSchema::with_analyzers(&cfg);
    schema::check_schema_json(&built.meta.schema, &fields, &cfg).unwrap();
    let meta = built.meta.schema.to_string();
    assert!(meta.contains("spock_default"), "{meta}");
    assert!(meta.contains("spock:en_stem"), "{meta}");

    let index = Index::open_in_dir(built.path()).unwrap();
    cfg.register(&index).unwrap();
    schema::check_schema(&index.schema(), &fields, &cfg).unwrap();
    let s = &fields;
    let tokens = |mut analyzer: tantivy::tokenizer::TextAnalyzer, text: &str| {
        let mut out = vec![];
        analyzer
            .token_stream(text)
            .process(&mut |tok| out.push(tok.text.clone()));
        out
    };
    assert_eq!(
        tokens(index.tokenizer_for_field(s.title).unwrap(), "Running-shoes"),
        ["running", "shoes"]
    );
    assert_eq!(
        tokens(index.tokenizer_for_field(s.body).unwrap(), "Running-shoes"),
        ["run", "shoe"]
    );
}

/// A timestamped segment records the date fast field, keeps epoch milliseconds in the
/// columnar fast field, and rejects a schema with the wrong timestamp field.
#[test]
fn timestamp_segment_builds_a_millisecond_date_fast_field() {
    let _g = serial();
    let timestamp = TimestampConfig::from_property(Some("@timestamp")).unwrap();
    let legacy = AnalyzerConfig::legacy();
    let docs = [(1_797_768_000_123i64, "a"), (1_797_768_000_456i64, "b")].map(|(ts, id)| {
        Ok(Doc {
            id: id.to_string(),
            title: "title".to_string(),
            body: "body".to_string(),
            url: None,
            fields: Default::default(),
            timestamp: Some(ts),
        })
    });
    let built = segment::build_segment(
        docs,
        &BuildConfig {
            heap_mib: 46,
            analyzers: legacy.clone(),
            timestamp: timestamp.clone(),
        },
    )
    .unwrap();
    let fields = SpockSchema::with_analyzers_and_timestamp(&legacy, &timestamp);
    schema::check_schema_json(&built.meta.schema, &fields, &legacy).unwrap();
    let index = Index::open_in_dir(built.path()).unwrap();
    let schema = index.schema();
    let field = schema.get_field("@timestamp").unwrap();
    match schema.get_field_entry(field).field_type() {
        FieldType::Date(opts) => {
            assert!(opts.is_fast());
            assert!(!opts.is_indexed());
            assert!(!opts.is_stored());
            assert_eq!(opts.get_precision(), DateTimePrecision::Milliseconds);
        }
        other => panic!("@timestamp is {other:?}"),
    }
    let reader = index.reader().unwrap();
    let searcher = reader.searcher();
    let seg = searcher.segment_reader(0);
    let dates = seg.fast_fields().date("@timestamp").unwrap();
    let stored = seg.get_store_reader(1).unwrap();
    for doc_id in 0..seg.max_doc() {
        let doc: tantivy::TantivyDocument = stored.get(doc_id).unwrap();
        let id = doc.get_first(fields.id).unwrap().as_str().unwrap();
        let want = if id == "a" {
            1_797_768_000_123
        } else {
            1_797_768_000_456
        };
        assert_eq!(
            dates.first(doc_id).unwrap().into_timestamp_millis(),
            want,
            "{id}"
        );
    }

    let wrong = SpockSchema::with_analyzers_and_timestamp(
        &legacy,
        &TimestampConfig::from_property(Some("other")).unwrap(),
    );
    let err = schema::check_schema(&schema, &wrong, &legacy).unwrap_err();
    assert!(
        matches!(&err, spock::Error::Invalid(m) if m.contains("timestamp")),
        "{err}"
    );
}
