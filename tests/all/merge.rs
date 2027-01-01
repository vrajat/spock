//! P1.8: merge: G16 merged-case parity, no lost writes against a racing writer, deleted docs gone,
//! and a writer whose resolved segment is merged away.

use super::common;

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};

use common::{
    Fixture, PROSE_QUERIES, QUERIES, Reference, TS_FIELD, assert_same_ranking, batch, new_index_ts,
    new_index_with, prose_docs, scored, stem_config, ts_docs, write_segment, write_segment_with,
    write_segment_with_timestamp,
};
use serde_json::{Value, json};
use spock::Error;
use spock::catalog::{IndexRef, Root, SpockCatalog};
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{PartitionGranularity, TIMESTAMP_PROPERTY, TimestampConfig};
use spock::maintainer::merge::{MergeFailpoint, MergeStep};
use spock::maintainer::{MergeConfig, MergePolicyConfig, Merger};
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::table::snapshot::SnapshotBuilder;
use spock::writer::{Failpoint, Pause, Step, Writer, WriterConfig};
use tempfile::TempDir;

fn merge_config() -> MergeConfig {
    MergeConfig {
        heap_mib: 46,
        ..MergeConfig::default()
    }
}

fn writer_config() -> WriterConfig {
    WriterConfig {
        heap_mib: 46,
        ..WriterConfig::default()
    }
}

async fn new_index() -> (TempDir, IndexRef) {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    Writer::create_index(&index).await.unwrap();
    (dir, index)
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

fn upserts(prefix: &str, n: usize, version: &str) -> Vec<String> {
    (0..n)
        .map(|i| upsert(&format!("{prefix}-{i}"), version))
        .collect()
}

fn batch_file(dir: &Path, name: &str, lines: &[String]) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, lines.join("\n") + "\n").unwrap();
    path
}

/// Loads `lines` as batch `id`.
async fn load(index: &IndexRef, dir: &Path, id: u64, lines: &[String]) {
    let file = batch_file(dir, &format!("b{id}"), lines);
    Writer::new(index, writer_config())
        .load(&file, id)
        .await
        .unwrap();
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
    let docs: BTreeMap<_, _> = result.hits.into_iter().map(|h| (h.id, h.source)).collect();
    assert_eq!(docs.len() as u64, result.total, "an id appears twice");
    docs
}

async fn live(index: &IndexRef) -> BTreeMap<String, Option<spock::table::snapshot::DeleteRef>> {
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    spock::table::snapshot::SnapshotBuilder::new(&catalog, index)
        .await
        .unwrap()
        .live()
        .await
        .unwrap()
}

async fn partitioned_data_files(index: &IndexRef) -> Vec<iceberg::spec::DataFile> {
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

async fn load_partitioned(
    index: &IndexRef,
    dir: &Path,
    name: &str,
    batch_id: u64,
    lines: &[String],
) {
    let file = batch_file(dir, name, lines);
    Writer::new(index, writer_config())
        .load(&file, batch_id)
        .await
        .unwrap();
}

async fn create_partitioned_day_index(index: &IndexRef) {
    Writer::create_index_with_partitioning(
        index,
        &AnalyzerConfig::legacy(),
        &Default::default(),
        &TimestampConfig::new(TS_FIELD),
        PartitionGranularity::Day,
    )
    .await
    .unwrap();
}

fn timed_upsert(id: &str, timestamp: i64) -> String {
    json!({"op":"upsert", "id":id, "title":id, "body":id, TS_FIELD:timestamp}).to_string()
}

/// Done when (G16 merged case): after a merge that leaves no delete file, top 10 and scores equal
/// one in-memory index over the live docs exactly. Segments without deletes merge exactly.
#[tokio::test(flavor = "multi_thread")]
async fn merged_segment_equals_an_index_of_the_live_docs() {
    let f = Fixture::build(&[400, 300, 250], None).await;
    let report = Merger::new(&f.index, merge_config()).merge().await.unwrap();
    assert_eq!(report.merged.len(), 3);
    assert_eq!((report.dropped_docs, report.live_docs), (0, 950));

    let reference = Reference::new(&f.all_docs(), &HashSet::new());
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    assert_eq!(reader.view().segment_count(), 1);
    for q in QUERIES {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}: total");
    }
}

/// Segments with delete files merge into one segment with no deletes and without deleted docs. The merged
/// token totals are exact (Tantivy would estimate them), so top 10 and every score equal one
/// in-memory index over the live docs, and the matching docs are exactly the live ones.
#[tokio::test(flavor = "multi_thread")]
async fn merge_drops_deleted_docs_and_leaves_no_delete_file() {
    let f = Fixture::build(&[400, 300, 250], Some(7)).await;
    assert!(f.deleted.len() > 100);
    let pinned = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap()
        .view();

    let report = Merger::new(&f.index, merge_config()).merge().await.unwrap();
    assert_eq!(report.merged.len(), 3);
    assert_eq!(report.dropped_docs as usize, f.deleted.len());
    assert_eq!(report.live_docs as usize, f.live_docs().len());
    assert_eq!(report.attempts, 1);

    let after = live(&f.index).await;
    assert_eq!(after.len(), 1, "one merged segment");
    assert!(
        after.values().all(Option::is_none),
        "no delete file remains"
    );

    let reference = Reference::new(&f.live_docs(), &HashSet::new());
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let view = reader.view();
    assert_eq!(view.segment_count(), 1);
    assert_eq!(view.num_docs() as usize, f.live_docs().len());
    for q in QUERIES {
        let all = reader.search(&SearchRequest::new(q, 1_000)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_eq!(all.total as usize, total, "{q}: total");
        let ids: HashSet<_> = all.hits.iter().map(|h| h.id.clone()).collect();
        assert!(
            ids.is_disjoint(&f.deleted),
            "{q}: a deleted doc was returned"
        );
        let want_ids: HashSet<_> = want.iter().map(|(id, _)| id.clone()).collect();
        assert_eq!(ids, want_ids, "{q}: matching docs");
        let want_all = want.clone();
        let want: std::collections::HashMap<_, _> = want.into_iter().collect();
        for (id, g) in scored(&all) {
            let w = want[&id];
            assert!(
                (g - w).abs() <= 1e-5 * w.abs().max(1.0),
                "{q}: {id}: {g} vs {w}"
            );
        }
        let top = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        assert_same_ranking(&scored(&top), &want_all, 10, q);
    }
    // A view pinned before the merge still shows the old segments.
    assert_eq!(pinned.segment_count(), 3);
    assert_eq!(pinned.num_docs() as usize, f.live_docs().len());
}

/// A merge picks nothing for an empty index, one clean segment, or one with few deleted docs;
/// it merges one segment with many deleted docs.
#[tokio::test(flavor = "multi_thread")]
async fn merge_picks_only_when_there_is_something_to_do() {
    let (dir, index) = new_index().await;
    let m = Merger::new(&index, merge_config());
    assert!(m.merge().await.unwrap().merged.is_empty());

    load(&index, dir.path(), 1, &upserts("a", 100, "v1")).await;
    assert!(
        m.merge().await.unwrap().merged.is_empty(),
        "one clean segment"
    );

    let few: Vec<_> = (0..5).map(|i| delete(&format!("a-{i}"))).collect();
    load(&index, dir.path(), 2, &few).await;
    assert!(m.merge().await.unwrap().merged.is_empty(), "5% deleted");

    let more: Vec<_> = (5..20).map(|i| delete(&format!("a-{i}"))).collect();
    load(&index, dir.path(), 3, &more).await;
    let report = m.merge().await.unwrap();
    assert_eq!(report.merged.len(), 1);
    assert_eq!((report.dropped_docs, report.live_docs), (20, 80));
    let docs = state(&index).await;
    assert_eq!(docs.len(), 80);
    assert!(live(&index).await.values().all(Option::is_none));
    assert!(m.merge().await.unwrap().merged.is_empty(), "merged already");
}

/// Fully deleted live segments are reclaimed by a Replace that adds no segment: one segment,
/// or several, and a second merge has nothing left to do.
#[tokio::test(flavor = "multi_thread")]
async fn fully_deleted_segments_are_reclaimed_without_a_new_segment() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 10, "v1")).await;
    let all: Vec<_> = (0..10).map(|i| delete(&format!("a-{i}"))).collect();
    load(&index, dir.path(), 2, &all).await;
    let report = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert_eq!(report.merged.len(), 1);
    assert_eq!(report.segment, None);
    assert!(report.snapshot_id.is_some());
    assert_eq!((report.live_docs, report.dropped_docs), (0, 10));
    assert!(live(&index).await.is_empty());
    assert!(state(&index).await.is_empty());
    let again = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert!(again.merged.is_empty());

    load(&index, dir.path(), 3, &upserts("b", 6, "v1")).await;
    load(&index, dir.path(), 4, &upserts("c", 4, "v1")).await;
    let all: Vec<_> = (0..6)
        .map(|i| delete(&format!("b-{i}")))
        .chain((0..4).map(|i| delete(&format!("c-{i}"))))
        .collect();
    load(&index, dir.path(), 5, &all).await;
    let report = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert_eq!((report.merged.len(), report.segment), (2, None));
    assert_eq!(report.dropped_docs, 10);
    assert!(live(&index).await.is_empty());

    // The index still takes loads.
    load(&index, dir.path(), 6, &upserts("d", 3, "v1")).await;
    assert_eq!(state(&index).await.len(), 3);
}

/// More segments than one merge round takes (`MERGE_FANIN` is 10) are merged in rounds.
#[tokio::test(flavor = "multi_thread")]
async fn many_segments_merge_in_rounds() {
    let (dir, index) = new_index().await;
    for i in 0..12u64 {
        load(
            &index,
            dir.path(),
            i + 1,
            &upserts(&format!("s{i}"), 8, "v1"),
        )
        .await;
    }
    load(&index, dir.path(), 13, &[delete("s0-0"), delete("s11-3")]).await;
    let report = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert_eq!((report.merged.len(), report.live_docs), (12, 94));
    assert_eq!(live(&index).await.len(), 1);
    assert_eq!(state(&index).await.len(), 94);
}

/// A merge paused before its commit while `during` commits, then resumed.
async fn merge_paused_during(
    index: &IndexRef,
    during: impl std::future::Future<Output = ()>,
) -> spock::maintainer::MergeReport {
    let pause = Pause::new();
    let merger = Merger::new(
        index,
        MergeConfig {
            failpoint: Some(MergeFailpoint::pause(
                MergeStep::MergeBeforeCommit,
                pause.clone(),
            )),
            ..merge_config()
        },
    );
    let handle = tokio::spawn(async move { merger.merge().await });
    pause.reached().await;
    during.await;
    pause.resume();
    handle.await.unwrap().unwrap()
}

/// Done when (AC7): a writer that appends while a merge runs loses nothing; the merge rebuilds
/// its Replace on the new head and the new segment stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_appending_during_a_merge_loses_nothing() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 30, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 30, "v1")).await;
    load(&index, dir.path(), 3, &upserts("c", 30, "v1")).await;
    let report = merge_paused_during(&index, async {
        load(&index, dir.path(), 4, &upserts("late", 25, "v1")).await;
    })
    .await;
    assert_eq!(report.merged.len(), 3);
    assert_eq!(report.attempts, 1, "a rebase, not a restart");
    assert_eq!(
        live(&index).await.len(),
        2,
        "the merged and the late segment"
    );
    let docs = state(&index).await;
    assert_eq!(docs.len(), 115);
    for prefix in ["a", "b", "c"] {
        assert!((0..30).all(|i| docs.contains_key(&format!("{prefix}-{i}"))));
    }
    assert!((0..25).all(|i| docs.contains_key(&format!("late-{i}"))));
}

/// Auto policy merges small files within a day partition and preserves unrelated files while a
/// writer appends during the merge. The merged DataFile retains its partition and timestamp bounds.
#[tokio::test(flavor = "multi_thread")]
async fn partitioned_log_merge_keeps_partition_and_bounds_across_append() {
    use iceberg::spec::{Datum, Literal, PrimitiveLiteral};

    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    create_partitioned_day_index(&index).await;
    let day = 1_797_768_600_000i64;
    let cold_day = day + 86_400_000;
    let one = |id: &str, ts| timed_upsert(id, ts);
    load_partitioned(&index, dir.path(), "small-a", 1, &[one("s-a", day)]).await;
    load_partitioned(
        &index,
        dir.path(),
        "small-b",
        2,
        &[one("s-b0", day), one("s-b1", day + 1_000)],
    )
    .await;
    let big: Vec<_> = (0..8)
        .map(|i| one(&format!("big-{i}"), day + 2_000 + i))
        .collect();
    load_partitioned(&index, dir.path(), "big", 3, &big).await;
    load_partitioned(&index, dir.path(), "cold", 4, &[one("cold", cold_day)]).await;

    let before = partitioned_data_files(&index).await;
    let path = |file: &iceberg::spec::DataFile| file.file_path().to_string();
    let small_paths: BTreeSet<_> = before
        .iter()
        .filter(|f| {
            f.record_count() <= 2
                && f.partition().fields()[0]
                    == Some(Literal::Primitive(PrimitiveLiteral::Int(20_807)))
        })
        .map(path)
        .collect();
    assert_eq!(small_paths.len(), 2, "two small files in the warm day");
    let big_path = before
        .iter()
        .find(|f| f.record_count() == 8)
        .map(path)
        .unwrap();
    let cold_path = before
        .iter()
        .find(|f| {
            f.partition().fields()[0] == Some(Literal::Primitive(PrimitiveLiteral::Int(20_808)))
        })
        .map(path)
        .unwrap();

    let pause = Pause::new();
    let merger = Merger::new(
        &index,
        MergeConfig {
            policy: MergePolicyConfig {
                min_num_segments: 2,
                min_layer_size: 2,
                ..Default::default()
            },
            failpoint: Some(MergeFailpoint::pause(
                MergeStep::MergeBeforeCommit,
                pause.clone(),
            )),
            ..merge_config()
        },
    );
    let handle = tokio::spawn(async move { merger.merge().await });
    tokio::time::timeout(std::time::Duration::from_secs(10), pause.reached())
        .await
        .expect("partitioned merge did not reach its pre-commit pause");
    load_partitioned(
        &index,
        dir.path(),
        "appended",
        5,
        &[one("late", day + 4_000)],
    )
    .await;
    let appended = partitioned_data_files(&index)
        .await
        .into_iter()
        .find(|f| {
            f.record_count() == 1
                && f.lower_bounds().get(&5)
                    == Some(&Datum::timestamptz_micros((day + 4_000) * 1_000))
        })
        .unwrap();
    pause.resume();
    let report = handle.await.unwrap().unwrap();

    assert_eq!(report.merged.len(), 2);
    assert_eq!(report.attempts, 1);
    assert_eq!(
        report.merged.iter().cloned().collect::<BTreeSet<_>>(),
        small_paths
    );
    assert_eq!(report.live_docs, 3);
    let after = partitioned_data_files(&index).await;
    let after_paths: BTreeSet<_> = after.iter().map(path).collect();
    assert!(
        small_paths.is_disjoint(&after_paths),
        "small same-day files were replaced"
    );
    assert!(
        after_paths.contains(&big_path),
        "larger same-day file remains"
    );
    assert!(after_paths.contains(&cold_path), "other-day file remains");
    assert!(
        after_paths.contains(&path(&appended)),
        "concurrent append remains"
    );
    let merged_path = report.segment.as_deref().expect("merge output segment");
    let merged = after.iter().find(|f| f.file_path() == merged_path).unwrap();
    assert_eq!(merged.record_count(), 3);
    assert_eq!(
        merged.partition().fields()[0],
        Some(Literal::Primitive(PrimitiveLiteral::Int(20_807)))
    );
    assert_eq!(
        merged.lower_bounds().get(&5),
        Some(&Datum::timestamptz_micros(day * 1_000))
    );
    assert_eq!(
        merged.upper_bounds().get(&5),
        Some(&Datum::timestamptz_micros((day + 1_000) * 1_000))
    );
    assert_eq!(state(&index).await.len(), 13);
}

/// A writer that updates and deletes docs of a merged segment while the merge runs makes the
/// merge `Stale`: it starts over, and the writer's changes and every other doc survive.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_changing_merged_docs_during_a_merge_restarts_it() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 30, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 30, "v1")).await;
    let mut change = upserts("a", 5, "v2");
    change.push(delete("b-0"));
    let report = merge_paused_during(&index, async {
        load(&index, dir.path(), 3, &change).await;
    })
    .await;
    assert_eq!(report.attempts, 2, "the first attempt was stale");
    assert_eq!(live(&index).await.len(), 1);
    let docs = state(&index).await;
    assert_eq!(docs.len(), 30 + 30 - 1);
    assert!(!docs.contains_key("b-0"));
    for i in 0..30 {
        let want = if i < 5 { "v2" } else { "v1" };
        assert_eq!(docs[&format!("a-{i}")]["fields"]["version"], want);
    }
    // The stale attempt's segment is not left behind: the old two segments, the update
    // segment, its delete Puffin, and the merged segment.
    let files: BTreeSet<_> = std::fs::read_dir(dir.path().join("ns/idx/data"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(files.len(), 2 + 1 + 1 + 1, "{files:?}");
}

/// Deferred from P1.6: a writer whose resolved segment is merged away before its commit gets
/// `Stale`, rebases on the merged segment and loses no doc.
#[tokio::test(flavor = "multi_thread")]
async fn a_writer_whose_segment_is_merged_away_rebases() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 30, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 30, "v1")).await;

    let pause = Pause::new();
    let slow = Writer::new(
        &index,
        WriterConfig {
            failpoint: Some(Failpoint::pause(Step::BeforeCommit, pause.clone())),
            ..writer_config()
        },
    );
    let mut lines = upserts("a", 10, "v2");
    lines.push(delete("b-3"));
    let file = batch_file(dir.path(), "slow", &lines);
    let handle = tokio::spawn(async move { slow.load(&file, 3).await });
    pause.reached().await;
    let report = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert_eq!(report.merged.len(), 2);
    pause.resume();
    let load_report = handle.await.unwrap().unwrap();
    assert_eq!(load_report.attempts, 2, "Stale, then a rebase");
    assert_eq!(
        load_report.replaced, 11,
        "re-resolved in the merged segment"
    );

    let docs = state(&index).await;
    assert_eq!(docs.len(), 59);
    assert!(!docs.contains_key("b-3"));
    for i in 0..30 {
        let want = if i < 10 { "v2" } else { "v1" };
        assert_eq!(docs[&format!("a-{i}")]["fields"]["version"], want);
    }
}

/// Deferred from P1.8: a merge whose Replace commit landed but whose response was lost settles by
/// reading the root, reports success and does not merge again.
#[tokio::test(flavor = "multi_thread")]
async fn a_lost_commit_response_is_settled_as_committed() {
    let (dir, index) = new_index().await;
    load(&index, dir.path(), 1, &upserts("a", 20, "v1")).await;
    load(&index, dir.path(), 2, &upserts("b", 20, "v1")).await;
    let report = Merger::new(
        &index,
        MergeConfig {
            failpoint: Some(MergeFailpoint::fail(MergeStep::MergeAfterCommit)),
            ..merge_config()
        },
    )
    .merge()
    .await
    .unwrap();
    assert_eq!((report.merged.len(), report.live_docs), (2, 40));
    assert_eq!(report.attempts, 1);
    assert_eq!(live(&index).await.len(), 1);
    assert_eq!(state(&index).await.len(), 40);

    let again = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert!(again.merged.is_empty(), "the merge was not applied twice");
    assert_eq!(live(&index).await.len(), 1);
}

/// A configured index with an English-stemmed, stop-word-filtered body and a legacy title
/// merges segments with deletes to the same top 10 and BM25 scores as local Tantivy over the
/// live docs: the token accounting re-analyzes deleted docs with each field's persisted analyzer.
#[tokio::test(flavor = "multi_thread")]
async fn configured_analyzers_merge_with_deletes_matches_tantivy() {
    let cfg = stem_config();
    let f = Fixture::build_with(&[400, 300, 250], Some(7), &cfg, prose_docs).await;
    assert!(f.deleted.len() > 100);

    let report = Merger::new(&f.index, merge_config()).merge().await.unwrap();
    assert_eq!(report.merged.len(), 3);
    assert_eq!(report.dropped_docs as usize, f.deleted.len());
    assert_eq!(report.live_docs as usize, f.live_docs().len());
    assert!(live(&f.index).await.values().all(Option::is_none));

    let reference = Reference::with_analyzers(&f.live_docs(), &HashSet::new(), &cfg);
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    assert_eq!(reader.view().segment_count(), 1);
    for q in PROSE_QUERIES {
        let all = reader.search(&SearchRequest::new(q, 1_000)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_eq!(all.total as usize, total, "{q}: total");
        let ids: HashSet<_> = all.hits.iter().map(|h| h.id.clone()).collect();
        assert!(
            ids.is_disjoint(&f.deleted),
            "{q}: a deleted doc was returned"
        );
        let want_ids: HashSet<_> = want.iter().map(|(id, _)| id.clone()).collect();
        assert_eq!(ids, want_ids, "{q}: matching docs");
        let scores: std::collections::HashMap<_, _> = want.into_iter().collect();
        for (id, g) in scored(&all) {
            let w = scores[&id];
            assert!(
                (g - w).abs() <= 1e-5 * w.abs().max(1.0),
                "{q}: {id}: {g} vs {w}"
            );
        }
        let top = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want_top, _) = reference.search(q, 1_000);
        assert_same_ranking(&scored(&top), &want_top, 10, q);
    }
    // The English-stemmed body is live after the merge: run matches Running-shoes.
    let run = reader
        .search(&SearchRequest::new("body:run", 1_000))
        .await
        .unwrap();
    assert!(run.total > 0, "stemmed body did not match run");
}

/// A merge refuses segments whose schema tokenizers do not match the persisted analyzer
/// configuration, so a snapshot cannot silently combine incompatible postings.
#[tokio::test(flavor = "multi_thread")]
async fn merge_rejects_segments_with_incompatible_analyzers() {
    let (_dir, index) = new_index().await;
    let legacy = write_segment(&index, prose_docs("a", 10)).await;
    let stem = AnalyzerConfig::new("default-v1", "en_stem");
    let other = write_segment_with(&index, prose_docs("b", 10), &stem).await;
    let catalog = SpockCatalog::new(Root::from_store(index.store().clone()));
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![legacy.file.clone(), other.file.clone()], &batch(1))
        .await
        .unwrap();
    let err = Merger::new(&index, merge_config())
        .merge()
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains("tokenizer") || m.contains("schema")),
        "{err}"
    );
}

/// Timestamped segments survive a merge and a reopen: the merged segment keeps the date fast
/// field and every `_source` keeps its top-level epoch-millisecond timestamp.
#[tokio::test(flavor = "multi_thread")]
async fn timestamped_segments_merge_and_reopen_with_the_date_field() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index_ts(&dir).await;
    let timestamp = TimestampConfig::from_property(Some(TS_FIELD)).unwrap();
    let legacy = AnalyzerConfig::legacy();
    let docs1 = ts_docs("a", 40);
    let docs2 = ts_docs("b", 25);
    let seg1 = write_segment_with_timestamp(&index, docs1.clone(), &legacy, &timestamp).await;
    let seg2 = write_segment_with_timestamp(&index, docs2.clone(), &legacy, &timestamp).await;
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg1.file.clone(), seg2.file.clone()], &batch(1))
        .await
        .unwrap();

    let report = Merger::new(&index, merge_config()).merge().await.unwrap();
    assert_eq!(report.merged.len(), 2);
    assert_eq!(report.live_docs, 65);

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let view = reader.view();
    assert_eq!(view.segment_count(), 1);
    assert_eq!(view.num_docs(), 65);
    for (id, ms) in [
        ("a-0", docs1[0].timestamp.unwrap()),
        ("b-9", docs2[9].timestamp.unwrap()),
    ] {
        let hit = reader.get(id).await.unwrap().unwrap();
        assert_eq!(hit.source[TS_FIELD], ms, "{id}");
        assert!(
            hit.source
                .get("fields")
                .and_then(|f| f.get(TS_FIELD))
                .is_none(),
            "{id}: duplicated in fields"
        );
    }
    let refs: Vec<_> = docs1.iter().chain(&docs2).collect();
    let reference = Reference::with_timestamp(&refs, &HashSet::new(), &timestamp);
    assert_eq!(reference.schema().timestamp_name(), Some(TS_FIELD));
    for q in ["w1", "w3 w7", "title:w2"] {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_eq!(got.total as usize, total, "{q}: total");
        assert_same_ranking(&scored(&got), &want, 10, q);
    }
}

/// A merge validates `spock.timestamp-field` like `spock.analyzer`.
#[tokio::test(flavor = "multi_thread")]
async fn merge_rejects_an_invalid_timestamp_property() {
    let dir = TempDir::new().unwrap();
    let (_catalog, index) = new_index_with(
        &dir,
        [
            ("spock.analyzer".to_string(), "default-v1".to_string()),
            (TIMESTAMP_PROPERTY.to_string(), "a.b".to_string()),
        ]
        .into(),
    )
    .await;
    let err = Merger::new(&index, merge_config())
        .merge()
        .await
        .unwrap_err();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains(TIMESTAMP_PROPERTY)),
        "{err}"
    );
}
