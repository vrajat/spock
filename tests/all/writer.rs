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
use spock::format::schema::{
    ANALYZER_PROPERTY, ANALYZER_VERSION, Attr, Doc, FORMAT_PROPERTY, PartitionGranularity,
    SpockSchema, TIMESTAMP_PROPERTY, TimestampConfig,
};
use spock::format::segment::{self, BuildConfig};
use spock::ingest::batch::{BatchOptions, BatchReader};
use spock::maintainer::{MergeConfig, MergePolicyConfig, Merger};
use spock::query::opensearch::Request;
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::storage::Kind;
use spock::table::snapshot::LAST_BATCH_ID;
use spock::writer::{Failpoint, LoadReport, Pause, Step, Writer, WriterConfig};
use tantivy::schema::Value as _;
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

fn append_only_config() -> WriterConfig {
    WriterConfig {
        append_only: true,
        ..config()
    }
}

fn append_only_upsert(id: &str, version: &str, timestamp: i64) -> String {
    let mut value = json!({
        "op": "upsert", "id": id,
        "title": format!("title {id} {version}"),
        "body": format!("body {version}marker of {id}"),
        "fields": {"version": version},
    });
    value["@timestamp"] = json!(timestamp);
    value.to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn append_only_appends_without_range_reads_and_auto_compacts() {
    let (dir, index) = fresh();
    create_partitioned_index(&index, "@timestamp", PartitionGranularity::Day)
        .await
        .unwrap();
    let writer = Writer::new(&index, append_only_config());
    let day_a = 1_797_768_600_000i64;
    let first = [
        append_only_upsert("first-a", "v1", day_a),
        append_only_upsert("first-only", "v1", day_a),
    ];
    writer
        .load(&batch_file(dir.path(), "append-1", &first), 1)
        .await
        .unwrap();

    let before = index.store().counters().snapshot();
    let second = [
        append_only_upsert("shared", "v2-old", day_a),
        append_only_upsert("shared", "v2", day_a),
        append_only_upsert("second-only", "v2", day_a + 86_400_000),
    ];
    let report = writer
        .load(&batch_file(dir.path(), "append-2", &second), 2)
        .await
        .unwrap();
    let delta = index.store().counters().snapshot().since(&before);
    assert_eq!(delta.requests(Kind::RangeGet), 0, "{delta:?}");
    assert_eq!(report.attempts, 1);
    assert_eq!(current_delete_files(&index).await.len(), 0);

    let docs = state(&index).await;
    assert_eq!(
        docs.keys().cloned().collect::<BTreeSet<_>>(),
        [
            "first-only".to_string(),
            "first-a".to_string(),
            "second-only".to_string(),
            "shared".to_string()
        ]
        .into_iter()
        .collect()
    );
    assert_eq!(version_of(&docs["shared"]), "v2");

    let pause = Pause::new();
    let before_race = index.store().counters().snapshot();
    let paused_config = WriterConfig {
        failpoint: Some(Failpoint::pause(Step::BeforeCommit, pause.clone())),
        ..append_only_config()
    };
    let newer = batch_file(
        dir.path(),
        "append-newer",
        &[append_only_upsert(
            "race-newer",
            "v4",
            day_a + 2 * 86_400_000,
        )],
    );
    let slow = Writer::new(&index, paused_config);
    let handle = tokio::spawn(async move { slow.load(&newer, 4).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), pause.reached())
        .await
        .expect("append writer should reach the pre-commit pause");
    let lower = batch_file(
        dir.path(),
        "append-lower",
        &[append_only_upsert(
            "race-lower",
            "v3",
            day_a + 3 * 86_400_000,
        )],
    );
    Writer::new(&index, append_only_config())
        .load(&lower, 3)
        .await
        .unwrap();
    pause.resume();
    let rebased = handle.await.unwrap().unwrap();
    assert_eq!(rebased.attempts, 2);
    let race_delta = index.store().counters().snapshot().since(&before_race);
    assert_eq!(race_delta.requests(Kind::RangeGet), 0, "{race_delta:?}");
    let docs = state(&index).await;
    assert_eq!(docs.len(), 6);
    assert!(docs.contains_key("race-newer"));
    assert!(docs.contains_key("race-lower"));

    let merge = MergeConfig {
        policy: MergePolicyConfig {
            min_num_segments: 2,
            ..MergePolicyConfig::default()
        },
        ..MergeConfig::default()
    };
    let merged = Merger::new(&index, merge).merge().await.unwrap();
    assert_eq!(merged.merged.len(), 2);
    assert_eq!(current_data_files(&index).await.len(), 4);
    assert_eq!(state(&index).await, docs);
}

#[tokio::test(flavor = "multi_thread")]
async fn append_only_rejects_any_delete_before_commit() {
    let (dir, index) = new_index().await;
    let writer = Writer::new(&index, append_only_config());
    let base = batch_file(dir.path(), "append-base", &upserts("a", 2, "v1"));
    writer.load(&base, 1).await.unwrap();
    let before = metadata_location(&index).await;
    for (name, lines) in [
        (
            "delete-then-upsert",
            vec![delete("a-0"), upsert("a-0", "v2")],
        ),
        (
            "upsert-then-delete",
            vec![upsert("a-0", "v2"), delete("a-0")],
        ),
        ("delete-only", vec![delete("missing")]),
        ("empty", vec![]),
    ] {
        let before_case = index.store().counters().snapshot();
        let result = writer.load(&batch_file(dir.path(), name, &lines), 2).await;
        let err = result.unwrap_err();
        let expected_line = if name == "upsert-then-delete" { 2 } else { 1 };
        assert!(
            matches!(&err, Error::Batch { line, .. } if *line == expected_line),
            "{name}: {err}"
        );
        let delta = index.store().counters().snapshot().since(&before_case);
        assert_eq!(delta.requests(Kind::Put), 0, "{name}: {delta:?}");
        assert_eq!(metadata_location(&index).await, before, "{name} moved root");
    }
    assert_eq!(state(&index).await.len(), 2);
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

async fn create_ts_index(index: &IndexRef, field: &str) -> Result<(), Error> {
    Writer::create_index_with_timestamp(
        index,
        &AnalyzerConfig::legacy(),
        &Default::default(),
        &TimestampConfig::new(field),
    )
    .await
}

async fn create_partitioned_index(
    index: &IndexRef,
    field: &str,
    granularity: PartitionGranularity,
) -> Result<(), Error> {
    Writer::create_index_with_partitioning(
        index,
        &AnalyzerConfig::legacy(),
        &Default::default(),
        &TimestampConfig::new(field),
        granularity,
    )
    .await
}

fn timestamped_upsert(id: &str, timestamp: Option<i64>) -> String {
    let mut value = json!({"op": "upsert", "id": id, "title": id, "body": id});
    if let Some(timestamp) = timestamp {
        value["@timestamp"] = json!(timestamp);
    }
    value.to_string()
}

async fn current_data_files(index: &IndexRef) -> Vec<iceberg::spec::DataFile> {
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(index).await.unwrap();
    let snapshot = table.metadata().current_snapshot().unwrap();
    let list = table.manifest_list_reader(snapshot).load().await.unwrap();
    let mut files = vec![];
    for manifest in list.entries() {
        if manifest.content != iceberg::spec::ManifestContentType::Data {
            continue;
        }
        let loaded = table.manifest_reader().read(manifest).await.unwrap();
        files.extend(
            loaded
                .entries()
                .iter()
                .filter(|entry| entry.is_alive())
                .map(|entry| entry.data_file().clone()),
        );
    }
    files
}

async fn current_delete_files(index: &IndexRef) -> Vec<iceberg::spec::DataFile> {
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(index).await.unwrap();
    let snapshot = table.metadata().current_snapshot().unwrap();
    let list = table.manifest_list_reader(snapshot).load().await.unwrap();
    let mut files = vec![];
    for manifest in list.entries() {
        if manifest.content != iceberg::spec::ManifestContentType::Deletes {
            continue;
        }
        let loaded = table.manifest_reader().read(manifest).await.unwrap();
        files.extend(
            loaded
                .entries()
                .iter()
                .filter(|entry| entry.is_alive())
                .map(|entry| entry.data_file().clone()),
        );
    }
    files
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_day_and_hour_metadata_route_null_and_timed_documents() {
    use iceberg::spec::Transform;

    // Two timestamps an hour apart share a day, but not an hour partition.
    let cases = [
        (PartitionGranularity::Day, Transform::Day, 2usize),
        (PartitionGranularity::Hour, Transform::Hour, 3usize),
    ];
    for (granularity, expected_transform, expected_files) in cases {
        let (dir, index) = fresh();
        create_partitioned_index(&index, "@timestamp", granularity)
            .await
            .unwrap();
        let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
        let (_, table) = catalog.head(&index).await.unwrap();
        let spec = table.metadata().default_partition_spec();
        assert_eq!(spec.fields().len(), 1);
        assert_eq!(spec.fields()[0].source_id, 5);
        assert_eq!(spec.fields()[0].transform, expected_transform);

        let file = batch_file(
            dir.path(),
            "partitioned.jsonl",
            &[
                timestamped_upsert("late", Some(1_797_768_600_000)),
                timestamped_upsert("early", Some(1_797_772_200_000)),
                timestamped_upsert("untimed", None),
            ],
        );
        let report = Writer::new(&index, config()).load(&file, 1).await.unwrap();
        assert_eq!(report.upserts, 3);
        let files = current_data_files(&index).await;
        assert_eq!(files.len(), expected_files, "{granularity:?}");
        assert!(files.iter().any(|f| f.partition().fields()[0].is_none()));
        let values: std::collections::BTreeSet<_> = files
            .iter()
            .filter_map(|f| f.partition().fields()[0].as_ref())
            .map(|literal| match literal {
                iceberg::spec::Literal::Primitive(iceberg::spec::PrimitiveLiteral::Int(value)) => {
                    *value
                }
                other => panic!("unexpected partition literal: {other:?}"),
            })
            .collect();
        let expected_values = match granularity {
            PartitionGranularity::Day => [20_807].into_iter().collect(),
            PartitionGranularity::Hour => [499_380, 499_381].into_iter().collect(),
            PartitionGranularity::None => unreachable!(),
        };
        assert_eq!(values, expected_values, "{granularity:?} partition values");
        for data_file in &files {
            if data_file.partition().fields()[0].is_none() {
                assert!(
                    !data_file.lower_bounds().contains_key(&5),
                    "untimed {granularity:?} file must omit the timestamp lower bound"
                );
                assert!(
                    !data_file.upper_bounds().contains_key(&5),
                    "untimed {granularity:?} file must omit the timestamp upper bound"
                );
                continue;
            }

            let (expected_lower, expected_upper) = match granularity {
                PartitionGranularity::Day => (1_797_768_600_000_000i64, 1_797_772_200_000_000i64),
                PartitionGranularity::Hour => {
                    match data_file.partition().fields()[0].as_ref().unwrap() {
                        iceberg::spec::Literal::Primitive(
                            iceberg::spec::PrimitiveLiteral::Int(499_380),
                        ) => (1_797_768_600_000_000i64, 1_797_768_600_000_000i64),
                        iceberg::spec::Literal::Primitive(
                            iceberg::spec::PrimitiveLiteral::Int(499_381),
                        ) => (1_797_772_200_000_000i64, 1_797_772_200_000_000i64),
                        other => panic!("unexpected hour partition literal: {other:?}"),
                    }
                }
                PartitionGranularity::None => unreachable!(),
            };
            assert_eq!(
                data_file.lower_bounds().get(&5),
                Some(&iceberg::spec::Datum::timestamptz_micros(expected_lower)),
                "{granularity:?} timestamp lower bound for source field 5"
            );
            assert_eq!(
                data_file.upper_bounds().get(&5),
                Some(&iceberg::spec::Datum::timestamptz_micros(expected_upper)),
                "{granularity:?} timestamp upper bound for source field 5"
            );
        }
        assert_eq!(state(&index).await.len(), 3);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_create_requires_timestamp_and_rejects_changed_configuration() {
    let (dir, index) = fresh();
    let err = Writer::create_index_with_partitioning(
        &index,
        &AnalyzerConfig::legacy(),
        &Default::default(),
        &TimestampConfig::none(),
        PartitionGranularity::Day,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Invalid(_)), "{err}");
    assert!(index.root_file().read().await.unwrap().is_none());

    create_partitioned_index(&index, "@timestamp", PartitionGranularity::Day)
        .await
        .unwrap();
    let changed = create_partitioned_index(&index, "@timestamp", PartitionGranularity::Hour)
        .await
        .unwrap_err();
    assert!(matches!(changed, Error::Invalid(_)), "{changed}");
    drop(dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_overwrite_and_delete_keep_cross_partition_manifests_readable() {
    let (dir, index) = fresh();
    create_partitioned_index(&index, "@timestamp", PartitionGranularity::Day)
        .await
        .unwrap();
    let first = batch_file(
        dir.path(),
        "first.jsonl",
        &[
            timestamped_upsert("a", Some(1_797_768_600_000)),
            timestamped_upsert("b", Some(1_797_867_700_000)),
            timestamped_upsert("c", Some(1_797_768_600_000)),
        ],
    );
    Writer::new(&index, config()).load(&first, 1).await.unwrap();
    let second = batch_file(
        dir.path(),
        "second.jsonl",
        &[
            timestamped_upsert("a", Some(1_797_867_700_000)),
            delete("b"),
        ],
    );
    let report = Writer::new(&index, config())
        .load(&second, 2)
        .await
        .unwrap();
    assert_eq!(report.replaced, 2);
    assert_eq!(report.deletes, 1);

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let docs = state(&index).await;
    assert_eq!(
        docs.keys().map(String::as_str).collect::<Vec<_>>(),
        ["a", "c"]
    );
    assert_eq!(docs["a"]["@timestamp"], 1_797_867_700_000i64);
    assert_eq!(reader.view().num_docs(), 2);
    let files = current_data_files(&index).await;
    assert_eq!(files.len(), 3, "the surviving data files span both days");
    assert!(files.iter().all(|f| f.record_count() > 0));
    let delete_files = current_delete_files(&index).await;
    assert_eq!(
        delete_files.len(),
        2,
        "both affected partitions retain position deletes"
    );
    for delete_file in delete_files {
        let referenced = delete_file.referenced_data_file().unwrap();
        let data_file = files
            .iter()
            .find(|data_file| data_file.file_path() == referenced.as_str())
            .expect("position delete references a live data file");
        assert_eq!(delete_file.partition(), data_file.partition());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn create_with_timestamp_persists_and_is_immutable() {
    let (_dir, index) = fresh();
    create_ts_index(&index, "@timestamp").await.unwrap();
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(&index).await.unwrap();
    assert_eq!(
        table.metadata().properties()[TIMESTAMP_PROPERTY],
        "@timestamp"
    );
    let info = spock::maintainer::info(&index).await.unwrap();
    assert_eq!(info.timestamp_field.as_deref(), Some("@timestamp"));

    // The same config on create is still AlreadyExists; a different field is Invalid naming
    // the property, including removing the contract.
    let again = create_ts_index(&index, "@timestamp").await.unwrap_err();
    assert!(matches!(again, Error::AlreadyExists(_)), "{again}");
    for changed in [TimestampConfig::new("ts"), TimestampConfig::none()] {
        let err = Writer::create_index_with_timestamp(
            &index,
            &AnalyzerConfig::legacy(),
            &Default::default(),
            &changed,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, Error::Invalid(m) if m.contains(TIMESTAMP_PROPERTY)),
            "{changed:?}: {err}"
        );
    }

    // Invalid names fail at create before writing the root.
    let (bad_dir, bad_index) = fresh();
    for bad in ["", "a.b", "url", "title", "op", &"x".repeat(65)] {
        let err = create_ts_index(&bad_index, bad).await.unwrap_err();
        assert!(
            matches!(&err, Error::Invalid(m) if m.contains(TIMESTAMP_PROPERTY)),
            "{bad:?}: {err}"
        );
        assert!(bad_index.root_file().read().await.unwrap().is_none());
    }
    let err = create_ts_index(&bad_index, "op").await.unwrap_err();
    match &err {
        Error::Invalid(m) => {
            assert!(m.contains("reserved"), "{m}");
            assert!(
                m.contains("op") && m.contains("_id") && m.contains("url"),
                "{m}"
            );
        }
        other => panic!("{other:?}"),
    }
    drop(bad_dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn timestamp_load_roundtrips_jsonl_and_bulk() {
    let (dir, index) = fresh();
    create_ts_index(&index, "@timestamp").await.unwrap();
    let lines = vec![
        json!({
            "op": "upsert", "id": "a",
            "title": "checkout", "body": "started",
            "@timestamp": 1_797_768_000_123i64,
            "fields": {"group": "g0"},
        })
        .to_string(),
        json!({"op": "upsert", "id": "b", "title": "no ts", "body": "missing"}).to_string(),
    ];
    let file = batch_file(dir.path(), "jsonl", &lines);
    Writer::new(&index, config()).load(&file, 1).await.unwrap();
    let docs = state(&index).await;
    assert_eq!(docs["a"]["@timestamp"], 1_797_768_000_123i64);
    assert_eq!(docs["a"]["fields"]["group"], "g0");
    assert!(docs["a"]["fields"].get("@timestamp").is_none());
    assert!(docs["b"].get("@timestamp").is_none());

    let bulk = concat!(
        "{\"index\":{\"_index\":\"idx\",\"_id\":\"c\"}}\n",
        "{\"title\":\"checkout\",\"body\":\"bulk\",\"@timestamp\":1797768000456,\"tag\":\"t\"}\n",
        "{\"index\":{\"_index\":\"idx\",\"_id\":\"d\"}}\n",
        "{\"title\":\"no ts\",\"body\":\"bulk missing\"}\n"
    );
    let file = batch_file(dir.path(), "bulk", &[bulk.trim_end().to_string()]);
    Writer::new(&index, config()).load(&file, 2).await.unwrap();
    let docs = state(&index).await;
    assert_eq!(docs["c"]["@timestamp"], 1_797_768_000_456i64);
    assert_eq!(docs["c"]["fields"]["tag"], "t");
    assert!(docs["c"]["fields"].get("@timestamp").is_none());
    assert!(docs["d"].get("@timestamp").is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn invalid_timestamp_values_fail_the_load_with_the_line_number() {
    let (dir, index) = fresh();
    create_ts_index(&index, "@timestamp").await.unwrap();
    for (raw, problem) in [
        ("\"x\"", "string"),
        ("1.5", "non-integer"),
        ("-5", "non-negative"),
        ("9223372036855", "out of range"),
        ("9223372036854775807", "out of range"),
    ] {
        let lines = vec![
            json!({"op": "upsert", "id": "ok", "title": "t", "body": "b"}).to_string(),
            format!(
                "{{\"op\":\"upsert\",\"id\":\"bad\",\"title\":\"t\",\"body\":\"b\",\"@timestamp\":{raw}}}"
            ),
        ];
        let file = batch_file(dir.path(), "bad", &lines);
        let err = Writer::new(&index, config())
            .load(&file, 1)
            .await
            .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 2, "{raw}");
                assert!(reason.contains("@timestamp"), "{raw}: {reason}");
                assert!(reason.contains(problem), "{raw}: {reason}");
            }
            other => panic!("{raw}: {other:?}"),
        }
        assert!(state(&index).await.is_empty());
    }

    for (raw, problem) in [
        ("-5", "non-negative"),
        ("9223372036855", "out of range"),
        ("9223372036854775807", "out of range"),
    ] {
        let bulk = format!(
            concat!(
                "{{\"index\":{{\"_index\":\"idx\",\"_id\":\"ok\"}}}}\n",
                "{{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1}}\n",
                "{{\"index\":{{\"_index\":\"idx\",\"_id\":\"bad\"}}}}\n",
                "{{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":{raw}}}\n"
            ),
            raw = raw
        );
        let file = batch_file(dir.path(), "badbulk", &[bulk.trim_end().to_string()]);
        let err = Writer::new(&index, config())
            .load(&file, 1)
            .await
            .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 4, "{raw}");
                assert!(
                    reason.contains("@timestamp") && reason.contains(problem),
                    "{raw}: {reason}"
                );
            }
            other => panic!("{raw}: {other:?}"),
        }
    }
    assert!(state(&index).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn index_without_timestamp_property_keeps_five_fields_and_bulk_attributes() {
    let (dir, index) = fresh();
    Writer::create_index(&index).await.unwrap();
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    let (_, table) = catalog.head(&index).await.unwrap();
    assert!(
        !table
            .metadata()
            .properties()
            .contains_key(TIMESTAMP_PROPERTY)
    );
    assert_eq!(
        spock::maintainer::info(&index)
            .await
            .unwrap()
            .timestamp_field,
        None
    );

    let bad = json!({
        "op": "upsert", "id": "a", "title": "t", "body": "b",
        "@timestamp": 1_797_768_000_123i64,
    })
    .to_string();
    let file = batch_file(dir.path(), "bad", &[bad]);
    let err = Writer::new(&index, config())
        .load(&file, 1)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Batch { line: 1, .. }), "{err}");
    assert!(err.to_string().contains("unknown key"), "{err}");

    // A `_bulk` source keeps treating an unconfigured `@timestamp` as a `fields` attribute.
    let bulk = concat!(
        "{\"index\":{\"_index\":\"idx\",\"_id\":\"a\"}}\n",
        "{\"title\":\"t\",\"body\":\"b\",\"@timestamp\":1797768000123}\n"
    );
    let file = batch_file(dir.path(), "bulk", &[bulk.trim_end().to_string()]);
    Writer::new(&index, config()).load(&file, 1).await.unwrap();
    let docs = state(&index).await;
    assert_eq!(docs["a"]["fields"]["@timestamp"], 1_797_768_000_123i64);
    assert!(docs["a"].get("@timestamp").is_none());
}

/// Direct document construction and `build_segment` reject epoch milliseconds whose
/// nanosecond product overflows `i64`, with the same error shape as ingest.
#[test]
fn out_of_range_timestamp_is_rejected_by_document_and_build_segment() {
    let config = TimestampConfig::new("@timestamp");
    let schema = SpockSchema::with_analyzers_and_timestamp(&AnalyzerConfig::legacy(), &config);
    for ms in [9_223_372_036_855i64, i64::MAX] {
        let doc = Doc {
            id: "bad".into(),
            title: "t".into(),
            body: "b".into(),
            url: None,
            fields: BTreeMap::new(),
            timestamp: Some(ms),
        };
        let err = schema.document(&doc).unwrap_err();
        match &err {
            Error::Invalid(m) => {
                assert!(m.contains("@timestamp"), "{ms}: {m}");
                assert!(m.contains("out of range"), "{ms}: {m}");
                assert!(m.contains("9223372036854"), "{ms}: {m}");
            }
            other => panic!("{ms}: {other:?}"),
        }
        let built = segment::build_segment(
            std::iter::once(Ok(doc)),
            &BuildConfig {
                heap_mib: 46,
                analyzers: AnalyzerConfig::legacy(),
                timestamp: config.clone(),
            },
        );
        let err = built.expect_err("out-of-range timestamp must fail the build");
        match &err {
            Error::Invalid(m) => {
                assert!(m.contains("@timestamp"), "{ms}: {m}");
                assert!(m.contains("out of range"), "{ms}: {m}");
            }
            other => panic!("{ms}: {other:?}"),
        }
    }
    let ok = Doc {
        id: "max".into(),
        title: "t".into(),
        body: "b".into(),
        url: None,
        fields: BTreeMap::new(),
        timestamp: Some(9_223_372_036_854),
    };
    assert!(schema.document(&ok).is_ok());
}

/// Nested timestamp attributes are rejected on a contracted index; valid loads keep the
/// invariant that a hit with `sort: [null]` has no populated `_source` timestamp.
#[tokio::test(flavor = "multi_thread")]
async fn nested_timestamp_attributes_are_rejected_on_contracted_indexes() {
    let (dir, index) = fresh();
    create_ts_index(&index, "@timestamp").await.unwrap();

    let lines = vec![
        json!({"op": "upsert", "id": "timed", "title": "t", "body": "b", "@timestamp": 1_797_768_000_000i64}).to_string(),
        json!({"op": "upsert", "id": "untimed", "title": "t", "body": "b"}).to_string(),
    ];
    let file = batch_file(dir.path(), "ok", &lines);
    Writer::new(&index, config()).load(&file, 1).await.unwrap();

    let bad_jsonl = [
        json!({"op": "upsert", "id": "bad1", "title": "t", "body": "b", "fields": {"@timestamp": "2026-12-20T12:00:00Z"}}).to_string(),
        json!({"op": "upsert", "id": "bad2", "title": "t", "body": "b", "@timestamp": 1_797_768_000_000i64, "fields": {"@timestamp": 1_797_768_000_000i64}}).to_string(),
    ];
    for bad in bad_jsonl {
        let file = batch_file(dir.path(), "bad-jsonl", &[lines[0].clone(), bad]);
        let err = Writer::new(&index, config())
            .load(&file, 2)
            .await
            .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 2);
                assert!(
                    reason.contains("@timestamp") && reason.contains("nested"),
                    "{reason}"
                );
            }
            other => panic!("{other:?}"),
        }
    }
    let bad_sources = [
        json!({"title": "t", "body": "b", "fields": {"@timestamp": "2026-12-20T12:00:00Z"}}).to_string(),
        json!({"title": "t", "body": "b", "@timestamp": 1_797_768_000_000i64, "fields": {"@timestamp": 1_797_768_000_000i64}}).to_string(),
    ];
    for bad in bad_sources {
        let bulk = format!("{{\"index\":{{\"_index\":\"idx\",\"_id\":\"bad\"}}}}\n{bad}\n");
        let file = batch_file(dir.path(), "bad-bulk", &[bulk.trim_end().to_string()]);
        let err = Writer::new(&index, config())
            .load(&file, 2)
            .await
            .unwrap_err();
        match err {
            Error::Batch { line, reason } => {
                assert_eq!(line, 2);
                assert!(
                    reason.contains("@timestamp") && reason.contains("nested"),
                    "{reason}"
                );
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(state(&index).await.len(), 2);

    // End to end: the timed hit has its sort value, the untimed one has sort [null] and no
    // `_source` timestamp. No rejected nested attribute left a populated timestamp behind.
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let req = Request::parse(&json!({
        "query": {"match_all": {}},
        "sort": [{"@timestamp": {"order": "desc"}}],
        "size": 10
    }))
    .unwrap();
    let resp = reader.search_dsl(&req).await.unwrap();
    assert_eq!(resp.hits.total.value, 2);
    assert_eq!(resp.hits.hits[0].id, "timed");
    assert_eq!(resp.hits.hits[0].sort, Some(vec![Some(1_797_768_000_000)]));
    assert_eq!(
        resp.hits.hits[0].source.as_ref().unwrap()["@timestamp"],
        1_797_768_000_000i64
    );
    let untimed = &resp.hits.hits[1];
    assert_eq!(untimed.id, "untimed");
    assert_eq!(untimed.sort, Some(vec![None]));
    assert!(untimed.source.as_ref().unwrap().get("@timestamp").is_none());
    for hit in &resp.hits.hits {
        if hit.sort == Some(vec![None]) {
            assert!(
                hit.source
                    .as_ref()
                    .is_none_or(|s| s.get("@timestamp").is_none()),
                "{hit:?}"
            );
        }
    }
}

/// Without the contract the same nested key remains an ordinary attribute.
#[tokio::test(flavor = "multi_thread")]
async fn legacy_index_keeps_nested_timestamp_as_an_attribute() {
    let (dir, index) = fresh();
    Writer::create_index(&index).await.unwrap();
    let line = json!({
        "op": "upsert", "id": "a", "title": "t", "body": "b",
        "fields": {"@timestamp": "2026-12-20T12:00:00Z"}
    })
    .to_string();
    let file = batch_file(dir.path(), "legacy", &[line]);
    Writer::new(&index, config()).load(&file, 1).await.unwrap();
    let docs = state(&index).await;
    assert_eq!(docs["a"]["fields"]["@timestamp"], "2026-12-20T12:00:00Z");
    assert!(docs["a"].get("@timestamp").is_none());

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let req = Request::parse(&json!({"query": {"match_all": {}}})).unwrap();
    let resp = reader.search_dsl(&req).await.unwrap();
    assert_eq!(resp.hits.total.value, 1);
    let hit = &resp.hits.hits[0];
    assert_eq!(
        hit.source.as_ref().unwrap()["@timestamp"],
        "2026-12-20T12:00:00Z"
    );
    assert_eq!(hit.sort, None);
}

/// The nested timestamp reservation is enforced at the document conversion boundary too, so
/// direct `SpockSchema::document` and `build_segment` callers cannot impersonate the timestamp.
#[test]
fn document_conversion_rejects_reserved_nested_timestamp_key() {
    let config = TimestampConfig::new("@timestamp");
    let schema = SpockSchema::with_analyzers_and_timestamp(&AnalyzerConfig::legacy(), &config);
    let doc = |timestamp: Option<i64>| Doc {
        id: "doc".into(),
        title: "t".into(),
        body: "b".into(),
        url: None,
        fields: BTreeMap::from([(
            "@timestamp".to_string(),
            Attr::Str("2026-12-20T12:00:00Z".to_string()),
        )]),
        timestamp,
    };
    let build = |doc: Doc| {
        segment::build_segment(
            std::iter::once(Ok(doc)),
            &BuildConfig {
                heap_mib: 46,
                analyzers: AnalyzerConfig::legacy(),
                timestamp: config.clone(),
            },
        )
    };

    // Nested-only and nested-plus-top-level both fail direct document conversion and build.
    for timestamp in [None, Some(1_797_768_000_000i64)] {
        let bad = doc(timestamp);
        for err in [
            schema.document(&bad).unwrap_err(),
            build(bad).expect_err("nested timestamp key must fail the build"),
        ] {
            match &err {
                Error::Invalid(m) => {
                    assert!(m.contains("@timestamp"), "{timestamp:?}: {m}");
                    assert!(m.contains("nested"), "{timestamp:?}: {m}");
                    assert!(m.contains("top-level"), "{timestamp:?}: {m}");
                }
                other => panic!("{timestamp:?}: {other:?}"),
            }
        }
    }

    // Legacy schema (no contract) keeps the key as an ordinary attribute.
    let legacy = SpockSchema::new();
    let stored = legacy.document(&doc(None)).unwrap();
    let source = stored.get_first(legacy.source).unwrap().as_str().unwrap();
    let value: serde_json::Value = serde_json::from_str(source).unwrap();
    assert_eq!(value["fields"]["@timestamp"], "2026-12-20T12:00:00Z");
    assert!(value.get("@timestamp").is_none());

    // A contracted document with the timestamp only at the top level still builds.
    let ok = Doc {
        id: "ok".into(),
        title: "t".into(),
        body: "b".into(),
        url: None,
        fields: BTreeMap::new(),
        timestamp: Some(1_797_768_000_000i64),
    };
    assert!(schema.document(&ok).is_ok());
    assert!(build(ok).is_ok());
}
