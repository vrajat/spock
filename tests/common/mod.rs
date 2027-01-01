//! Shared fixtures for the reader tests: real segments on a temp `file://` root, snapshots
//! built with `SnapshotBuilder`, and a one-index in-memory Tantivy reference.
#![allow(dead_code)]

pub mod alloc;

pub mod cli;

use std::collections::{BTreeMap, HashMap, HashSet};

use iceberg::spec::{DataFile, NestedField, PrimitiveType, Schema, Type};
use iceberg::{Catalog, NamespaceIdent, TableCreation};
use roaring::RoaringTreemap;
use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::format::analysis::{AnalyzerConfig, AnalyzerDef, FilterDef, Language, TokenizerDef};
use spock::format::schema::{
    ANALYZER_PROPERTY, ANALYZER_VERSION, Attr, Doc, SpockSchema, TIMESTAMP_PROPERTY,
    TimestampConfig,
};
use spock::format::segment::{self, BuildConfig};
use spock::query::search::SearchResult;
use spock::table::snapshot::{Batch, SnapshotBuilder};
use tantivy::collector::{Count, TopDocs};
use tantivy::directory::RamDirectory;
use tantivy::query::QueryParser;
use tantivy::schema::Value as _;
use tantivy::{Index, TantivyDocument, Term};
use tempfile::TempDir;

fn table_schema() -> Schema {
    let field = |id, name| NestedField::optional(id, name, Type::Primitive(PrimitiveType::String));
    Schema::builder()
        .with_fields(vec![
            field(1, "id").into(),
            field(2, "title").into(),
            field(3, "body").into(),
            field(4, "url").into(),
        ])
        .build()
        .unwrap()
}

/// Creates index `ns/idx` under `dir` with the given table properties.
pub async fn new_index_with(
    dir: &TempDir,
    properties: HashMap<String, String>,
) -> (SpockCatalog, IndexRef) {
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let catalog = SpockCatalog::new(root.clone());
    let creation = TableCreation::builder()
        .name("idx".to_string())
        .schema(table_schema())
        .properties(properties)
        .build();
    catalog
        .create_table(&NamespaceIdent::new("ns".into()), creation)
        .await
        .unwrap();
    (catalog, root.namespace("ns").unwrap().index("idx").unwrap())
}

/// Creates an index that carries the legacy `spock.analyzer=default-v1` property.
pub async fn new_index(dir: &TempDir) -> (SpockCatalog, IndexRef) {
    let props = HashMap::from([(ANALYZER_PROPERTY.to_string(), ANALYZER_VERSION.to_string())]);
    new_index_with(dir, props).await
}

/// Creates an index with the property for `analyzers`.
pub async fn new_index_analyzers(
    dir: &TempDir,
    analyzers: &AnalyzerConfig,
) -> (SpockCatalog, IndexRef) {
    let props = HashMap::from([(
        ANALYZER_PROPERTY.to_string(),
        analyzers.property_value().unwrap(),
    )]);
    new_index_with(dir, props).await
}

/// The timestamp field the Grafana corpus uses.
pub const TS_FIELD: &str = "@timestamp";
/// 2026-12-20T12:00:00.000Z, the start of the Grafana capture's range.
pub const TS_BASE_MS: i64 = 1_797_768_000_000;

/// Creates an index with the legacy analyzer and [`TS_FIELD`] as its timestamp field.
pub async fn new_index_ts(dir: &TempDir) -> (SpockCatalog, IndexRef) {
    new_index_ts_field(dir, TS_FIELD).await
}

/// Creates an index with the legacy analyzer and `field` as its timestamp field.
pub async fn new_index_ts_field(dir: &TempDir, field: &str) -> (SpockCatalog, IndexRef) {
    let props = HashMap::from([
        (ANALYZER_PROPERTY.to_string(), ANALYZER_VERSION.to_string()),
        (TIMESTAMP_PROPERTY.to_string(), field.to_string()),
    ]);
    new_index_with(dir, props).await
}

fn mix(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// A deterministic doc: words `w0..w299` with a skewed frequency, 3-8 title words, 8-70 body
/// words, and attributes of every type.
pub fn doc(prefix: &str, i: usize) -> Doc {
    let seed = prefix.bytes().fold(7u64, |h, b| mix(h ^ u64::from(b))) ^ i as u64;
    let mut state = mix(seed);
    let mut next = move || {
        state = mix(state);
        state
    };
    let mut words = |n: usize| -> String {
        (0..n)
            .map(|_| format!("w{}", (next() % 20) * (next() % 15) % 300))
            .collect::<Vec<_>>()
            .join(" ")
    };
    let title_len = 3 + (mix(seed ^ 1) % 6) as usize;
    let body_len = 8 + (mix(seed ^ 2) % 63) as usize;
    let mut fields = BTreeMap::new();
    fields.insert("group".to_string(), Attr::Str(format!("g{}", i % 5)));
    fields.insert(
        "n".to_string(),
        Attr::Num(serde_json::Number::from(i as i64)),
    );
    fields.insert("flag".to_string(), Attr::Bool(i.is_multiple_of(2)));
    fields.insert(
        "price".to_string(),
        Attr::Num(serde_json::Number::from_f64(i as f64 + 0.5).unwrap()),
    );
    if i.is_multiple_of(7) {
        fields.insert(
            "big".to_string(),
            Attr::Num(serde_json::Number::from(u64::MAX - i as u64)),
        );
    }
    Doc {
        id: format!("{prefix}-{i}"),
        title: words(title_len),
        body: words(body_len),
        url: Some(format!("https://example.org/{prefix}/{i}")),
        fields,
        timestamp: None,
    }
}

/// [`doc`] with a realistic UTC epoch-millisecond timestamp, increasing with `i`.
pub fn ts_docs(prefix: &str, n: usize) -> Vec<Doc> {
    (0..n)
        .map(|i| {
            let mut d = doc(prefix, i);
            d.timestamp = Some(TS_BASE_MS + (i as i64) * 1_000 + ((i * 37) % 1_000) as i64);
            d
        })
        .collect()
}

pub fn docs(prefix: &str, n: usize) -> Vec<Doc> {
    (0..n).map(|i| doc(prefix, i)).collect()
}

/// The configuration used by analyzer parity tests: the legacy analyzer on `title` and an
/// English-stemmed, stop-word-filtered custom analyzer on `body`.
pub fn stem_config() -> AnalyzerConfig {
    AnalyzerConfig::new("default-v1", "english").with_analyzer(
        "english",
        AnalyzerDef {
            tokenizer: TokenizerDef::Simple,
            filters: vec![
                FilterDef::RemoveLong { limit: 41 },
                FilterDef::Lowercase,
                FilterDef::StopWords {
                    language: Language::English,
                },
                FilterDef::Stem {
                    language: Language::English,
                },
            ],
        },
    )
}

/// Queries over [`prose_docs`] that exercise stop words, stemmers, accents, hyphens and
/// field differences.
pub const PROSE_QUERIES: &[&str] = &[
    "run",
    "running",
    "runs",
    "runner",
    "shoes",
    "Running-shoes",
    "quick fox",
    "body:run title:running",
    "title:running",
    "body:run",
    "storage search",
    "indexing indexed",
    "cafe",
    "naive",
    "runner AND shoes",
];

/// Deterministic prose docs with stop words, case, hyphens, accents and a long token, for
/// analyzer and stemmer coverage. Every doc also has exact-match attributes.
pub fn prose_docs(prefix: &str, n: usize) -> Vec<Doc> {
    const WORDS: &[&str] = &[
        "the",
        "quick",
        "brown",
        "fox",
        "jumps",
        "over",
        "a",
        "lazy",
        "dog",
        "running",
        "runs",
        "runner",
        "Running-shoes",
        "shoes",
        "of",
        "and",
        "is",
        "are",
        "café",
        "naïve",
        "storage",
        "search",
        "indexing",
        "indexed",
        "queries",
        "query",
    ];
    const LONG: &str = "0123456789012345678901234567890123456789X";
    (0..n)
        .map(|i| {
            let seed = prefix.bytes().fold(11u64, |h, b| mix(h ^ u64::from(b))) ^ i as u64;
            let mut state = mix(seed);
            let mut next = move || {
                state = mix(state);
                state
            };
            let pick =
                |next: &mut dyn FnMut() -> u64| WORDS[(next() % WORDS.len() as u64) as usize];
            let title = (0..3)
                .map(|_| pick(&mut next))
                .collect::<Vec<_>>()
                .join(" ");
            let mut body = (0..24)
                .map(|_| pick(&mut next))
                .collect::<Vec<_>>()
                .join(" ");
            if i % 5 == 0 {
                body.push(' ');
                body.push_str(LONG);
            }
            let mut fields = BTreeMap::new();
            fields.insert("group".to_string(), Attr::Str(format!("g{}", i % 4)));
            fields.insert("tag".to_string(), Attr::Str(format!("Tag-{i}")));
            Doc {
                id: format!("{prefix}-{i}"),
                title,
                body,
                url: Some(format!("https://example.org/{prefix}/{i}")),
                fields,
                timestamp: None,
            }
        })
        .collect()
}

/// A written segment: its data file entry, its docs and each doc's Tantivy doc id.
pub struct Seg {
    pub file: DataFile,
    pub docs: Vec<Doc>,
    pub doc_ids: HashMap<String, u32>,
}

/// Builds and writes a real segment of `docs` with the legacy analyzer.
pub async fn write_segment(index: &IndexRef, docs: Vec<Doc>) -> Seg {
    write_segment_with(index, docs, &AnalyzerConfig::legacy()).await
}

/// Builds and writes a real segment of `docs` with `analyzers`.
pub async fn write_segment_with(
    index: &IndexRef,
    docs: Vec<Doc>,
    analyzers: &AnalyzerConfig,
) -> Seg {
    write_segment_with_timestamp(index, docs, analyzers, &TimestampConfig::none()).await
}

/// Builds and writes a real segment of `docs` with `analyzers` and `timestamp`.
pub async fn write_segment_with_timestamp(
    index: &IndexRef,
    docs: Vec<Doc>,
    analyzers: &AnalyzerConfig,
    timestamp: &TimestampConfig,
) -> Seg {
    let built = segment::build_segment(
        docs.iter().cloned().map(Ok),
        &BuildConfig {
            heap_mib: 46,
            analyzers: analyzers.clone(),
            timestamp: timestamp.clone(),
        },
    )
    .unwrap();
    let key = format!("{}data/{}.seg.puffin", index.prefix(), uuid::Uuid::new_v4());
    let file = segment::write_segment(index.store(), &key, &built)
        .await
        .unwrap();
    let file_entry = file.data_file(&index.store().url_of(&key)).unwrap();

    // Tantivy doc ids are not insertion order, so read each doc's id back from the built index.
    let local = Index::open_in_dir(built.path()).unwrap();
    let s = SpockSchema::with_analyzers_and_timestamp(analyzers, timestamp);
    let searcher = local.reader().unwrap().searcher();
    let mut doc_ids = HashMap::new();
    for reader in searcher.segment_readers() {
        let store = reader.get_store_reader(1).unwrap();
        for d in 0..reader.max_doc() {
            let doc: TantivyDocument = store.get(d).unwrap();
            let id = doc.get_first(s.id).unwrap().as_str().unwrap().to_string();
            doc_ids.insert(id, d);
        }
    }
    assert_eq!(doc_ids.len(), docs.len());
    Seg {
        file: file_entry,
        docs,
        doc_ids,
    }
}

pub fn batch(id: u64) -> Batch {
    Batch {
        id,
        upserts: 1,
        deletes: 0,
    }
}

/// Three segments appended one by one, then one Overwrite that deletes docs in each.
pub struct Fixture {
    pub dir: TempDir,
    pub catalog: SpockCatalog,
    pub index: IndexRef,
    pub segs: Vec<Seg>,
    pub deleted: HashSet<String>,
    /// Snapshot ids in commit order.
    pub snapshots: Vec<i64>,
    /// The analyzer configuration persisted in the index property.
    pub analyzers: AnalyzerConfig,
}

impl Fixture {
    /// `sizes` docs per segment; with `delete_every = Some(k)`, every k-th doc of each
    /// segment is deleted in a last Overwrite.
    pub async fn build(sizes: &[usize], delete_every: Option<usize>) -> Fixture {
        Self::build_with_analyzers(sizes, delete_every, &AnalyzerConfig::legacy()).await
    }

    /// [`Fixture::build`] with `analyzers` persisted on the index and used for every segment.
    pub async fn build_with_analyzers(
        sizes: &[usize],
        delete_every: Option<usize>,
        analyzers: &AnalyzerConfig,
    ) -> Fixture {
        Self::build_with(sizes, delete_every, analyzers, docs).await
    }

    /// [`Fixture::build`] with `analyzers` and doc generator `make`.
    pub async fn build_with<F>(
        sizes: &[usize],
        delete_every: Option<usize>,
        analyzers: &AnalyzerConfig,
        make: F,
    ) -> Fixture
    where
        F: Fn(&str, usize) -> Vec<Doc>,
    {
        let dir = TempDir::new().unwrap();
        let (catalog, index) = new_index_analyzers(&dir, analyzers).await;
        let mut segs = vec![];
        let mut snapshots = vec![];
        for (n, size) in sizes.iter().enumerate() {
            let seg = write_segment_with(&index, make(&format!("s{n}"), *size), analyzers).await;
            let table = SnapshotBuilder::new(&catalog, &index)
                .await
                .unwrap()
                .append(vec![seg.file.clone()], &batch(n as u64 + 1))
                .await
                .unwrap();
            snapshots.push(table.metadata().current_snapshot().unwrap().snapshot_id());
            segs.push(seg);
        }
        let mut deleted = HashSet::new();
        if let Some(k) = delete_every {
            let mut deletes = BTreeMap::new();
            for seg in &segs {
                let mut bits = RoaringTreemap::new();
                for d in seg.docs.iter().step_by(k) {
                    bits.insert(u64::from(seg.doc_ids[&d.id]));
                    deleted.insert(d.id.clone());
                }
                deletes.insert(seg.file.file_path().to_string(), bits);
            }
            let table = SnapshotBuilder::new(&catalog, &index)
                .await
                .unwrap()
                .overwrite(vec![], deletes, &batch(sizes.len() as u64 + 1))
                .await
                .unwrap();
            snapshots.push(table.metadata().current_snapshot().unwrap().snapshot_id());
        }
        Fixture {
            dir,
            catalog,
            index,
            segs,
            deleted,
            snapshots,
            analyzers: analyzers.clone(),
        }
    }

    pub fn all_docs(&self) -> Vec<&Doc> {
        self.segs.iter().flat_map(|s| &s.docs).collect()
    }

    pub fn live_docs(&self) -> Vec<&Doc> {
        let mut docs = self.all_docs();
        docs.retain(|d| !self.deleted.contains(&d.id));
        docs
    }
}

/// One in-memory Tantivy index: the reference that spock must match.
pub struct Reference {
    index: Index,
    fields: SpockSchema,
}

impl Reference {
    /// Indexes `docs` in one writer, then deletes the ids in `deleted` (no merge, so the
    /// statistics count deleted docs as Tantivy's do for unmerged segments).
    pub fn new(docs: &[&Doc], deleted: &HashSet<String>) -> Reference {
        Self::with_analyzers(docs, deleted, &AnalyzerConfig::legacy())
    }

    /// The reference index with `analyzers` registered and selected on `title` and `body`.
    pub fn with_analyzers(
        docs: &[&Doc],
        deleted: &HashSet<String>,
        analyzers: &AnalyzerConfig,
    ) -> Reference {
        Self::with_analyzers_and_timestamp(docs, deleted, analyzers, &TimestampConfig::none())
    }

    /// The reference index with the legacy analyzer and `timestamp`'s date fast field.
    pub fn with_timestamp(
        docs: &[&Doc],
        deleted: &HashSet<String>,
        timestamp: &TimestampConfig,
    ) -> Reference {
        Self::with_analyzers_and_timestamp(docs, deleted, &AnalyzerConfig::legacy(), timestamp)
    }

    /// The reference index with `analyzers` and `timestamp`'s date fast field.
    pub fn with_analyzers_and_timestamp(
        docs: &[&Doc],
        deleted: &HashSet<String>,
        analyzers: &AnalyzerConfig,
        timestamp: &TimestampConfig,
    ) -> Reference {
        let fields = SpockSchema::with_analyzers_and_timestamp(analyzers, timestamp);
        let index = Index::create(
            RamDirectory::create(),
            fields.schema.clone(),
            Default::default(),
        )
        .unwrap();
        analyzers.register(&index).unwrap();
        let mut w = index.writer_with_num_threads(1, 50_000_000).unwrap();
        for d in docs {
            w.add_document(fields.document(d).unwrap()).unwrap();
        }
        for id in deleted {
            w.delete_term(Term::from_field_text(fields.id, id));
        }
        w.commit().unwrap();
        Reference { index, fields }
    }

    /// Top `k` (id, score) and the match count for a query string.
    pub fn search(&self, q: &str, k: usize) -> (Vec<(String, f32)>, usize) {
        let searcher = self.index.reader().unwrap().searcher();
        let parser = QueryParser::for_index(&self.index, vec![self.fields.title, self.fields.body]);
        let query = parser.parse_query(q).unwrap();
        let (total, top) = searcher
            .search(&query, &(Count, TopDocs::with_limit(k).order_by_score()))
            .unwrap();
        let hits = top
            .into_iter()
            .map(|(score, addr)| {
                let doc: TantivyDocument = searcher.doc(addr).unwrap();
                let id = doc.get_first(self.fields.id).unwrap().as_str().unwrap();
                (id.to_string(), score)
            })
            .collect();
        (hits, total)
    }
}

/// (id, score) pairs of a result.
pub fn scored(r: &SearchResult) -> Vec<(String, f32)> {
    r.hits.iter().map(|h| (h.id.clone(), h.score)).collect()
}

/// Queries that exercise terms, OR, AND, NOT, phrases, fields and misses.
pub const QUERIES: &[&str] = &[
    "w1",
    "w3 w7",
    "w2 w5 w11",
    "w0 OR w9 OR w13",
    "w1 AND w2",
    "w5 -w1",
    "\"w1 w2\"",
    "\"w3 w4 w5\"",
    "title:w4",
    "body:w6 title:w2",
    "w19 w18 w17 w16 w15",
    "w100 w101 w102",
    "nothingmatchesthis",
    "w7 w7 w7",
    "w14 AND (w3 OR w8)",
];

/// Asserts `got` (the top k) is the reference ranking up to ties: the scores agree rank by
/// rank, and every hit has that score in `full`, the reference's whole result.
pub fn assert_same_ranking(got: &[(String, f32)], full: &[(String, f32)], k: usize, what: &str) {
    let close = |a: f32, b: f32| (a - b).abs() <= 1e-5 * b.abs().max(1.0);
    assert_eq!(got.len(), full.len().min(k), "{what}: hit count");
    let scores: HashMap<_, _> = full.iter().map(|(id, s)| (id.as_str(), *s)).collect();
    for (rank, (id, score)) in got.iter().enumerate() {
        assert!(
            close(*score, full[rank].1),
            "{what}: score at rank {rank}: {score} vs {}",
            full[rank].1
        );
        let want = scores
            .get(id.as_str())
            .unwrap_or_else(|| panic!("{what}: {id} is no match"));
        assert!(
            close(*score, *want),
            "{what}: {id} scores {score}, the reference says {want}"
        );
    }
}

impl Reference {
    /// The schema the reference index was built with.
    pub fn schema(&self) -> &SpockSchema {
        &self.fields
    }

    /// Top `k` (id, score) and match count for an arbitrary Tantivy query.
    pub fn search_query(
        &self,
        query: &dyn tantivy::query::Query,
        k: usize,
    ) -> (Vec<(String, f32)>, usize) {
        let searcher = self.index.reader().unwrap().searcher();
        let (total, top) = searcher
            .search(query, &(Count, TopDocs::with_limit(k).order_by_score()))
            .unwrap();
        let hits = top
            .into_iter()
            .map(|(score, addr)| {
                let doc: TantivyDocument = searcher.doc(addr).unwrap();
                let id = doc.get_first(self.fields.id).unwrap().as_str().unwrap();
                (id.to_string(), score)
            })
            .collect();
        (hits, total)
    }
}

// ---------------------------------------------------------------------------------------
// Timestamp-contract fixtures (appended by task B; task A's helpers above are unchanged)

/// A written segment with the legacy analyzer and [`TS_FIELD`] as its timestamp field.
pub async fn write_ts_segment(index: &IndexRef, docs: Vec<Doc>) -> Seg {
    write_segment_with_timestamp(
        index,
        docs,
        &AnalyzerConfig::legacy(),
        &TimestampConfig::new(TS_FIELD),
    )
    .await
}

/// A fixture whose index has the [`TS_FIELD`] timestamp contract and whose segments'
/// documents carry timestamps.
pub struct TsFixture {
    pub dir: TempDir,
    pub catalog: SpockCatalog,
    pub index: IndexRef,
    pub segs: Vec<Seg>,
    pub deleted: HashSet<String>,
    pub snapshots: Vec<i64>,
    pub analyzers: AnalyzerConfig,
    pub timestamp: TimestampConfig,
}

impl TsFixture {
    /// `sizes` docs per segment from `make`, with every `delete_every`-th doc deleted.
    pub async fn build_with<F>(sizes: &[usize], delete_every: Option<usize>, make: F) -> TsFixture
    where
        F: Fn(&str, usize) -> Vec<Doc>,
    {
        let segments: Vec<Vec<Doc>> = sizes
            .iter()
            .enumerate()
            .map(|(n, size)| make(&format!("s{n}"), *size))
            .collect();
        let delete_ids: Vec<String> = match delete_every {
            None => vec![],
            Some(k) => segments
                .iter()
                .flat_map(|docs| docs.iter().step_by(k).map(|d| d.id.clone()))
                .collect(),
        };
        Self::build_segments(segments, &delete_ids).await
    }

    /// [`TsFixture::build_with`] using [`ts_docs`].
    pub async fn build_sizes(sizes: &[usize], delete_every: Option<usize>) -> TsFixture {
        Self::build_with(sizes, delete_every, ts_docs).await
    }

    /// One segment per inner vec, then one Overwrite deleting `delete_ids`.
    pub async fn build_segments(segments: Vec<Vec<Doc>>, delete_ids: &[String]) -> TsFixture {
        let dir = TempDir::new().unwrap();
        let (catalog, index) = new_index_ts(&dir).await;
        let analyzers = AnalyzerConfig::legacy();
        let timestamp = TimestampConfig::new(TS_FIELD);
        let mut segs = vec![];
        let mut snapshots = vec![];
        for (n, docs) in segments.into_iter().enumerate() {
            let seg = write_segment_with_timestamp(&index, docs, &analyzers, &timestamp).await;
            let table = SnapshotBuilder::new(&catalog, &index)
                .await
                .unwrap()
                .append(vec![seg.file.clone()], &batch(n as u64 + 1))
                .await
                .unwrap();
            snapshots.push(table.metadata().current_snapshot().unwrap().snapshot_id());
            segs.push(seg);
        }
        let mut deleted = HashSet::new();
        if !delete_ids.is_empty() {
            let wanted: HashSet<&str> = delete_ids.iter().map(String::as_str).collect();
            let mut deletes = BTreeMap::new();
            for seg in &segs {
                let mut bits = RoaringTreemap::new();
                for d in &seg.docs {
                    if wanted.contains(d.id.as_str()) {
                        bits.insert(u64::from(seg.doc_ids[&d.id]));
                        deleted.insert(d.id.clone());
                    }
                }
                if !bits.is_empty() {
                    deletes.insert(seg.file.file_path().to_string(), bits);
                }
            }
            if !deletes.is_empty() {
                let table = SnapshotBuilder::new(&catalog, &index)
                    .await
                    .unwrap()
                    .overwrite(vec![], deletes, &batch(segs.len() as u64 + 1))
                    .await
                    .unwrap();
                snapshots.push(table.metadata().current_snapshot().unwrap().snapshot_id());
            }
        }
        TsFixture {
            dir,
            catalog,
            index,
            segs,
            deleted,
            snapshots,
            analyzers,
            timestamp,
        }
    }

    pub fn all_docs(&self) -> Vec<&Doc> {
        self.segs.iter().flat_map(|s| &s.docs).collect()
    }

    pub fn live_docs(&self) -> Vec<&Doc> {
        let mut docs = self.all_docs();
        docs.retain(|d| !self.deleted.contains(&d.id));
        docs
    }
}
