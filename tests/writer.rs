//! P1.6: the writer: atomic publish, racing writers, change batches, re-runs, batch input rules.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::write::GzEncoder;
use serde_json::{Value, json};
use spock::Error;
use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{ANALYZER_PROPERTY, ANALYZER_VERSION, Attr, FORMAT_PROPERTY};
use spock::ingest::batch::{BatchOptions, BatchReader};
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::table::snapshot::LAST_BATCH_ID;
use spock::writer::{Failpoint, LoadReport, Pause, Step, Writer, WriterConfig};
use tempfile::TempDir;

/// A fresh index `ns/idx` in a temp root, created like `spock create` does.
async fn new_index() -> (TempDir, IndexRef) {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    Writer::create_index(&index).await.unwrap();
    (dir, index)
}

fn config() -> WriterConfig {
    WriterConfig {
        heap_mib: 46,
        ..WriterConfig::default()
    }
}

fn upsert(id: &str, version: &str) -> String {
    json!({
        "op": "upsert", "id": id,
        "title": format!("title {id} {version}"),
        "body": format!("body {version}marker of {id}"),
        "fields": {"version": version},
    })
    .to_string()
}

fn delete(id: &str) -> String {
    json!({"op": "delete", "id": id}).to_string()
}

/// Writes `lines` as a batch file in `dir`.
fn batch_file(dir: &Path, name: &str, lines: &[String]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

/// `n` upserts `<prefix>-0..n` of one version.
fn upserts(prefix: &str, n: usize, version: &str) -> Vec<String> {
    (0..n)
        .map(|i| upsert(&format!("{prefix}-{i}"), version))
        .collect()
}

/// Every live doc of the head: id → `_source`.
async fn state(index: &IndexRef) -> BTreeMap<String, Value> {
    let reader = Reader::open(index, ReaderConfig::default()).await.unwrap();
    let req = SearchRequest {
        k: 1_000,
        ..SearchRequest::default()
    };
    let result = reader.search(&req).await.unwrap();
    assert!(result.total < 1_000);
    assert_eq!(result.hits.len() as u64, result.total);
    let docs: BTreeMap<_, _> = result.hits.into_iter().map(|h| (h.id, h.source)).collect();
    assert_eq!(docs.len() as u64, result.total, "an id appears twice");
    docs
}

async fn metadata_location(index: &IndexRef) -> String {
    index
        .root_file()
        .read()
        .await
        .unwrap()
        .unwrap()
        .pointer
        .metadata_location
}

fn version_of(doc: &Value) -> &str {
    doc["fields"]["version"].as_str().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn create_sets_format_and_analyzer_and_a_load_is_readable() {
    let (dir, index) = new_index().await;
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(&index).await.unwrap();
    let props = table.metadata().properties();
    assert_eq!(props[FORMAT_PROPERTY], "1");
    assert_eq!(props[ANALYZER_PROPERTY], ANALYZER_VERSION);
    let again = Writer::create_index(&index).await.unwrap_err();
    assert!(matches!(again, Error::AlreadyExists(_)), "{again}");

    let file = batch_file(dir.path(), "b1.jsonl", &upserts("a", 30, "v1"));
    let report = Writer::new(&index, config()).load(&file, 1).await.unwrap();
    assert_eq!(report.upserts, 30);
    assert_eq!(report.replaced, 0);
    assert_eq!(report.attempts, 1);
    assert_eq!(state(&index).await.len(), 30);
    let (_, table) = catalog.head(&index).await.unwrap();
    assert_eq!(table.metadata().properties()[LAST_BATCH_ID], "1");
}

/// Done when (AC2): a failure injected at each step before the commit leaves readers on the old
/// snapshot, and re-running the batch gives the same docs as a run that never failed.
#[tokio::test(flavor = "multi_thread")]
async fn failure_before_commit_leaves_the_old_snapshot_and_a_rerun_matches() {
    let base = upserts("a", 40, "v1");
    let mut change = upserts("a", 10, "v2");
    change.extend((10..15).map(|i| delete(&format!("a-{i}"))));
    change.extend(upserts("n", 8, "v2"));

    // Control: the same two batches, no failure.
    let (cdir, control) = new_index().await;
    let w = Writer::new(&control, config());
    w.load(&batch_file(cdir.path(), "b1", &base), 1)
        .await
        .unwrap();
    w.load(&batch_file(cdir.path(), "b2", &change), 2)
        .await
        .unwrap();
    let want = state(&control).await;
    assert_eq!(want.len(), 40 - 5 + 8);

    let steps = [
        Step::Plan,
        Step::Head,
        Step::Resolve,
        Step::Build,
        Step::Upload,
        Step::BeforeCommit,
    ];
    for step in steps {
        let (dir, index) = new_index().await;
        Writer::new(&index, config())
            .load(&batch_file(dir.path(), "b1", &base), 1)
            .await
            .unwrap();
        let before_loc = metadata_location(&index).await;
        let before = state(&index).await;
        let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
        let old_view = reader.view();

        let failing = WriterConfig {
            failpoint: Some(Failpoint::fail(step)),
            ..config()
        };
        let file = batch_file(dir.path(), "b2", &change);
        let err = Writer::new(&index, failing)
            .load(&file, 2)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("injected"), "{step:?}: {err}");

        assert_eq!(
            metadata_location(&index).await,
            before_loc,
            "{step:?}: root moved"
        );
        assert_eq!(
            state(&index).await,
            before,
            "{step:?}: readers see a change"
        );
        assert!(
            !reader.refresh().await.unwrap(),
            "{step:?}: reader saw a new snapshot"
        );
        assert_eq!(old_view.num_docs(), 40);

        // Re-running the failed batch gives the same docs as the control.
        let report = Writer::new(&index, config()).load(&file, 2).await.unwrap();
        assert_eq!(report.replaced, 15, "{step:?}");
        assert_eq!(state(&index).await, want, "{step:?}: re-run differs");
    }
}

/// A commit whose response is lost: the writer re-reads the root, finds its own metadata and
/// reports success, with exactly one commit.
#[tokio::test(flavor = "multi_thread")]
async fn unclear_commit_error_is_settled_by_rereading_the_root() {
    let (dir, index) = new_index().await;
    let failing = WriterConfig {
        failpoint: Some(Failpoint::fail(Step::AfterCommit)),
        ..config()
    };
    let file = batch_file(dir.path(), "b1", &upserts("a", 12, "v1"));
    let report = Writer::new(&index, failing).load(&file, 1).await.unwrap();
    assert_eq!(report.attempts, 1);
    let head = index.root_file().read().await.unwrap().unwrap();
    assert_eq!(head.pointer.version, 1, "committed once");
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let table = catalog.table_at(&index, &head).await.unwrap();
    assert_eq!(
        Some(report.snapshot_id),
        table.metadata().current_snapshot_id()
    );
    assert_eq!(state(&index).await.len(), 12);
}

/// Done when (AC4): after a change batch, an updated id returns only its new version and a
/// deleted id returns nothing; a batch also keeps only each id's last op.
#[tokio::test(flavor = "multi_thread")]
async fn change_batch_updates_and_deletes() {
    let (dir, index) = new_index().await;
    let w = Writer::new(&index, config());
    w.load(&batch_file(dir.path(), "b1", &upserts("a", 50, "old")), 1)
        .await
        .unwrap();
    let mut change = upserts("a", 10, "new");
    change.push(upsert("a-0", "newest")); // last wins within the batch
    change.extend((10..20).map(|i| delete(&format!("a-{i}"))));
    change.push(delete("a-5")); // upserted above, then deleted
    change.push(delete("never-existed"));
    change.extend(upserts("n", 5, "new"));
    let report = w
        .load(&batch_file(dir.path(), "b2", &change), 2)
        .await
        .unwrap();
    assert_eq!(report.replaced, 20);
    assert_eq!(report.upserts, 14);
    assert_eq!(report.deletes, 12);

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(
        reader.get("a-0").await.unwrap().unwrap().source["fields"]["version"],
        "newest"
    );
    for i in 1..10 {
        let hit = reader.get(&format!("a-{i}")).await.unwrap();
        let version = hit.map(|h| h.source["fields"]["version"].as_str().unwrap().to_string());
        assert_eq!(
            version.as_deref(),
            if i == 5 { None } else { Some("new") },
            "a-{i}"
        );
    }
    for i in 10..20 {
        assert!(
            reader.get(&format!("a-{i}")).await.unwrap().is_none(),
            "a-{i}"
        );
    }
    assert!(reader.get("never-existed").await.unwrap().is_none());
    for i in 20..50 {
        let hit = reader.get(&format!("a-{i}")).await.unwrap().unwrap();
        assert_eq!(version_of(&hit.source), "old");
    }
    // The old text of an updated doc no longer matches.
    let old = reader
        .search(&SearchRequest::new("oldmarker", 100))
        .await
        .unwrap();
    let old_ids: BTreeSet<_> = old.hits.iter().map(|h| h.id.clone()).collect();
    assert_eq!(old_ids, (20..50).map(|i| format!("a-{i}")).collect());
    let docs = state(&index).await;
    assert_eq!(docs.len(), 50 - 10 - 1 + 5);
}

#[tokio::test(flavor = "multi_thread")]
async fn batch_id_must_grow_unless_forced() {
    let (dir, index) = new_index().await;
    let w = Writer::new(&index, config());
    let file = batch_file(dir.path(), "b", &upserts("a", 5, "v1"));
    w.load(&file, 5).await.unwrap();
    for id in [5, 4] {
        let err = w.load(&file, id).await.unwrap_err();
        assert!(matches!(err, Error::Invalid(_)), "{err}");
    }
    assert_eq!(state(&index).await.len(), 5);
    let forced = Writer::new(
        &index,
        WriterConfig {
            force: true,
            ..config()
        },
    );
    forced.load(&file, 5).await.unwrap();
    assert_eq!(state(&index).await.len(), 5);
}

/// A batch with only deletes commits and advances the batch id, even for an empty index.
#[tokio::test(flavor = "multi_thread")]
async fn delete_only_batch_commits() {
    let (dir, index) = new_index().await;
    let w = Writer::new(&index, config());
    let empty = w
        .load(&batch_file(dir.path(), "b1", &[delete("x")]), 1)
        .await
        .unwrap();
    assert_eq!((empty.upserts, empty.segment), (0, None));
    w.load(&batch_file(dir.path(), "b2", &upserts("a", 6, "v1")), 2)
        .await
        .unwrap();
    let only = w
        .load(
            &batch_file(dir.path(), "b3", &[delete("a-1"), delete("a-2")]),
            3,
        )
        .await
        .unwrap();
    assert_eq!((only.replaced, only.segment), (2, None));
    assert_eq!(state(&index).await.len(), 4);
}

/// Two batches with overlapping ids, loaded by two writers; returns both results.
async fn race(
    index: &IndexRef,
    dir: &Path,
    a: (u64, WriterConfig),
    b: (u64, WriterConfig),
) -> (spock::Result<LoadReport>, spock::Result<LoadReport>) {
    let batch = |name: &str, id: u64| {
        let version = format!("b{id}");
        let mut lines = upserts("shared", 20, &version);
        lines.extend(upserts(&format!("only{id}"), 10, &version));
        batch_file(dir, name, &lines)
    };
    let (fa, fb) = (batch("a", a.0), batch("b", b.0));
    let (wa, wb) = (Writer::new(index, a.1), Writer::new(index, b.1));
    tokio::join!(wa.load(&fa, a.0), wb.load(&fb, b.0))
}

/// Checks the state of a race: batches that were applied agree with batch-id order, and no id
/// is lost or twice.
async fn check_race(index: &IndexRef, results: [(u64, &spock::Result<LoadReport>); 2]) {
    let docs = state(index).await;
    let applied: Vec<u64> = results
        .iter()
        .filter(|(_, r)| r.is_ok())
        .map(|(id, _)| *id)
        .collect();
    for (id, r) in results {
        if let Err(e) = r {
            assert!(
                matches!(e, Error::LostRace { batch_id, .. } if *batch_id == id),
                "batch {id}: {e}"
            );
        }
    }
    let newest = *applied.iter().max().expect("the newest batch always lands");
    assert_eq!(newest, results.iter().map(|(id, _)| *id).max().unwrap());
    assert_eq!(docs.len(), 20 + 10 * applied.len(), "applied {applied:?}");
    for i in 0..20 {
        assert_eq!(
            version_of(&docs[&format!("shared-{i}")]),
            format!("b{newest}")
        );
    }
    for id in applied {
        for i in 0..10 {
            assert!(
                docs.contains_key(&format!("only{id}-{i}")),
                "batch {id} lost only{id}-{i}"
            );
        }
    }
}

/// Done when (AC3): racing writers end in batch-id order or "lost race", nothing lost or doubled.
#[tokio::test(flavor = "multi_thread")]
async fn racing_writers_end_in_batch_order_or_lost_race() {
    for _ in 0..8 {
        let (dir, index) = new_index().await;
        let (a, b) = race(&index, dir.path(), (1, config()), (2, config())).await;
        check_race(&index, [(1, &a), (2, &b)]).await;
    }
    for _ in 0..8 {
        // The higher batch id starts in the first writer.
        let (dir, index) = new_index().await;
        let (a, b) = race(&index, dir.path(), (2, config()), (1, config())).await;
        check_race(&index, [(2, &a), (1, &b)]).await;
    }
}

/// A writer paused before its commit; another batch commits; the paused one resumes.
async fn paused_race(
    first_id: u64,
    second_id: u64,
) -> (TempDir, IndexRef, spock::Result<LoadReport>) {
    let (dir, index) = new_index().await;
    let pause = Pause::new();
    let paused = WriterConfig {
        failpoint: Some(Failpoint::pause(Step::BeforeCommit, pause.clone())),
        ..config()
    };
    let version = |id| format!("b{id}");
    let first = batch_file(
        dir.path(),
        "first",
        &upserts("shared", 20, &version(first_id)),
    );
    let second = batch_file(
        dir.path(),
        "second",
        &upserts("shared", 20, &version(second_id)),
    );
    let slow = Writer::new(&index, paused);
    let handle = tokio::spawn(async move { slow.load(&first, first_id).await });
    pause.reached().await;
    Writer::new(&index, config())
        .load(&second, second_id)
        .await
        .unwrap();
    pause.resume();
    let result = handle.await.unwrap();
    (dir, index, result)
}

/// The paused writer has the newer batch id: it conflicts, re-resolves against the other
/// batch's segment and rebases, reusing its uploaded segment.
#[tokio::test(flavor = "multi_thread")]
async fn conflict_rebases_when_the_batch_id_is_still_newest() {
    let (dir, index, result) = paused_race(2, 1).await;
    let report = result.unwrap();
    assert_eq!(report.attempts, 2);
    assert_eq!(
        report.replaced, 20,
        "the other batch's 20 docs are replaced"
    );
    let docs = state(&index).await;
    assert_eq!(docs.len(), 20);
    assert!(docs.values().all(|d| version_of(d) == "b2"));
    let segments = std::fs::read_dir(dir.path().join("ns/idx/data"))
        .unwrap()
        .count();
    assert_eq!(
        segments, 3,
        "two segments and one delete Puffin: the rebase uploaded nothing"
    );
}

/// The paused writer's batch id is no longer the newest: it exits with "lost race".
#[tokio::test(flavor = "multi_thread")]
async fn conflict_with_a_newer_batch_is_a_lost_race() {
    let (_dir, index, result) = paused_race(1, 2).await;
    let err = result.unwrap_err();
    assert!(
        matches!(
            err,
            Error::LostRace {
                batch_id: 1,
                last: 2
            }
        ),
        "{err}"
    );
    let docs = state(&index).await;
    assert_eq!(docs.len(), 20);
    assert!(docs.values().all(|d| version_of(d) == "b2"));
}

fn gzip(text: &str) -> Vec<u8> {
    let mut enc = GzEncoder::new(vec![], Compression::default());
    enc.write_all(text.as_bytes()).unwrap();
    enc.finish().unwrap()
}

/// A stdin batch, plain or gzip, is copied to a temp file that pass 2 rereads.
#[tokio::test(flavor = "multi_thread")]
async fn stdin_batch_is_copied_to_a_temp_file() {
    let (_dir, index) = new_index().await;
    let tmp = TempDir::new().unwrap();
    let w = Writer::new(
        &index,
        WriterConfig {
            temp_dir: Some(tmp.path().to_path_buf()),
            ..config()
        },
    );
    let text = upserts("p", 7, "v1").join("\n");
    w.load_reader(std::io::Cursor::new(text.into_bytes()), 1)
        .await
        .unwrap();
    let text = upserts("z", 9, "v1").join("\n");
    w.load_reader(std::io::Cursor::new(gzip(&text)), 2)
        .await
        .unwrap();
    assert_eq!(state(&index).await.len(), 16);
    assert_eq!(
        std::fs::read_dir(tmp.path()).unwrap().count(),
        0,
        "temp copies are removed"
    );
}

/// A `_bulk` `_index` that differs from the target index is an error with its line number.
#[tokio::test(flavor = "multi_thread")]
async fn bulk_index_must_match_the_target() {
    let (dir, index) = new_index().await;
    let w = Writer::new(&index, config());
    let bulk = |idx: &str| {
        [
            json!({"index": {"_index": idx, "_id": "a"}}).to_string(),
            json!({"title": "t", "body": "b"}).to_string(),
            json!({"delete": {"_index": idx, "_id": "b"}}).to_string(),
        ]
    };
    let bad = batch_file(dir.path(), "bad", &bulk("other"));
    let err = w.load(&bad, 1).await.unwrap_err();
    assert!(matches!(err, Error::Batch { line: 1, .. }), "{err}");
    assert!(err.to_string().contains("\"other\""), "{err}");
    let good = batch_file(dir.path(), "good", &bulk("idx"));
    w.load(&good, 1).await.unwrap();
    assert_eq!(state(&index).await.len(), 1);
    // Without a target the reader does not check (a `_bulk` file read on its own).
    let reader = BatchReader::open_with(&bad, BatchOptions::default()).unwrap();
    assert_eq!(reader.count(), 2);
}

/// A line over `max_line_bytes` fails the batch with its number, and nothing is committed.
#[tokio::test(flavor = "multi_thread")]
async fn max_line_length_is_enforced() {
    let (dir, index) = new_index().await;
    let mut lines = upserts("a", 3, "v1");
    lines.push(upsert("big", &"x".repeat(5_000)));
    let file = batch_file(dir.path(), "b", &lines);
    let small = Writer::new(
        &index,
        WriterConfig {
            max_line_bytes: 1_000,
            ..config()
        },
    );
    let err = small.load(&file, 1).await.unwrap_err();
    assert!(matches!(err, Error::Batch { line: 4, .. }), "{err}");
    assert!(
        index
            .root_file()
            .read()
            .await
            .unwrap()
            .unwrap()
            .pointer
            .version
            == 0
    );
    Writer::new(&index, config()).load(&file, 1).await.unwrap();
    assert_eq!(state(&index).await.len(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn heap_below_the_minimum_is_refused_before_any_work() {
    let (dir, index) = new_index().await;
    let file = batch_file(dir.path(), "b", &upserts("a", 3, "v1"));
    let w = Writer::new(
        &index,
        WriterConfig {
            heap_mib: 45,
            ..config()
        },
    );
    let err = w.load(&file, 1).await.unwrap_err();
    assert!(matches!(err, Error::Invalid(_)), "{err}");
}

/// A fresh temp root and index address, without creating the index.
fn fresh() -> (TempDir, IndexRef) {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    (dir, index)
}

/// A configured index persists its analyzer property, validates settings before writing,
/// rejects an incompatible change on create, and analyzes title and body with their own
/// analyzers while leaving `_id` and attributes exact.
#[tokio::test(flavor = "multi_thread")]
async fn create_with_analyzers_persists_and_validates() {
    let (dir, index) = fresh();
    let analyzers = AnalyzerConfig::new("default-v1", "en_stem");
    Writer::create_index_with(&index, &analyzers).await.unwrap();
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(&index).await.unwrap();
    assert_eq!(
        table.metadata().properties()[ANALYZER_PROPERTY],
        analyzers.property_value().unwrap()
    );

    // The same config on create is still AlreadyExists; a different one is Invalid.
    let again = Writer::create_index_with(&index, &analyzers)
        .await
        .unwrap_err();
    assert!(matches!(again, Error::AlreadyExists(_)), "{again}");
    let changed = Writer::create_index_with(&index, &AnalyzerConfig::legacy())
        .await
        .unwrap_err();
    assert!(matches!(changed, Error::Invalid(_)), "{changed}");

    // Unknown names and invalid settings fail at create before writing the root.
    let (bad_dir, bad_index) = fresh();
    for bad in [
        AnalyzerConfig::new("default-v1", "unknown"),
        AnalyzerConfig::new("default-v1", "bad_regex").with_analyzer(
            "bad_regex",
            spock::format::analysis::AnalyzerDef {
                tokenizer: spock::format::analysis::TokenizerDef::Regex {
                    pattern: "(".into(),
                },
                filters: vec![],
            },
        ),
    ] {
        let err = Writer::create_index_with(&bad_index, &bad)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Invalid(_)), "{err}");
        assert!(bad_index.root_file().read().await.unwrap().is_none());
    }
    drop(bad_dir);

    let line = json!({
        "op": "upsert", "id": "Doc-ID",
        "title": "Running-shoes",
        "body": "Running-shoes are fast and runners run.",
        "fields": {"case": "Running-Shoes"},
    })
    .to_string();
    let file = batch_file(dir.path(), "b", &[line]);
    let report = Writer::new(&index, config()).load(&file, 1).await.unwrap();
    assert_eq!(report.analyzer, analyzers);
    let info = spock::maintainer::info(&index).await.unwrap();
    assert_eq!(info.analyzer, analyzers);

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    // `en_stem` stems body terms, so `run` matches the English-stemmed body.
    let req = SearchRequest::new("run", 10);
    let hits = reader.search(&req).await.unwrap();
    assert_eq!(
        hits.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        ["Doc-ID"]
    );
    // `_id` is exact (raw): case matters, both get and term lookup.
    assert!(reader.get("Doc-ID").await.unwrap().is_some());
    assert!(reader.get("doc-id").await.unwrap().is_none());
    // Attributes stay exact (raw): case matters for filter values.
    let filter = |v: &str| SearchRequest {
        q: None,
        filters: vec![spock::query::search::Filter {
            key: "case".into(),
            value: Attr::Str(v.into()),
        }],
        k: 10,
    };
    assert_eq!(
        reader.search(&filter("Running-Shoes")).await.unwrap().total,
        1
    );
    assert_eq!(
        reader.search(&filter("running-shoes")).await.unwrap().total,
        0
    );
}

/// The 40-byte boundary is preserved for default-v1: a 40-byte token is indexed, a 41-byte token
/// is dropped, and `run` does not match `Running-shoes` under the legacy analyzer.
#[tokio::test(flavor = "multi_thread")]
async fn legacy_default_v1_keeps_40_byte_tokens_and_is_unchanged() {
    let (dir, index) = fresh();
    Writer::create_index(&index).await.unwrap();
    let long40 = "a".repeat(40);
    let long41 = "b".repeat(41);
    let line = json!({
        "op": "upsert", "id": "d1",
        "title": "Running-shoes",
        "body": format!("foo {long40} {long41} bar"),
    })
    .to_string();
    let file = batch_file(dir.path(), "b", &[line]);
    Writer::new(&index, config()).load(&file, 1).await.unwrap();
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(
        reader
            .search(&SearchRequest::new("run", 10))
            .await
            .unwrap()
            .total,
        0
    );
    assert_eq!(
        reader
            .search(&SearchRequest::new(&long40, 10))
            .await
            .unwrap()
            .total,
        1
    );
    assert_eq!(
        reader
            .search(&SearchRequest::new(&long41, 10))
            .await
            .unwrap()
            .total,
        0
    );
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(&index).await.unwrap();
    assert_eq!(
        table.metadata().properties()[ANALYZER_PROPERTY],
        ANALYZER_VERSION
    );
}
