//! P1.5: the snapshot directory, search with filters, get by id, pinned views.

use super::common;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use common::{
    Fixture, PROSE_QUERIES, QUERIES, Reference, TS_FIELD, assert_same_ranking, batch, doc,
    new_index, new_index_analyzers, new_index_ts, new_index_with, prose_docs, scored, stem_config,
    ts_docs, write_segment, write_segment_with, write_segment_with_timestamp,
};
use iceberg::ErrorKind;
use spock::Error;
use spock::catalog::Root;
use spock::format::analysis::AnalyzerConfig;
use spock::format::schema::{Attr, Doc, PartitionGranularity, TIMESTAMP_PROPERTY, TimestampConfig};
use spock::query::search::{Filter, SearchRequest};
use spock::reader::{Reader, ReaderConfig};
use spock::table::snapshot::SnapshotBuilder;
use spock::writer::{Writer, WriterConfig};
use tempfile::TempDir;

async fn open(f: &Fixture) -> Reader {
    Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap()
}

/// The selective open returns the same timestamp-filtered result after cold segments are gone.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_pruning_skips_same_day_and_other_day_segments() {
    let dir = TempDir::new().unwrap();
    let root = Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("idx").unwrap();
    Writer::create_index_with_partitioning(
        &index,
        &AnalyzerConfig::legacy(),
        &Default::default(),
        &TimestampConfig::new("@timestamp"),
        PartitionGranularity::Day,
    )
    .await
    .unwrap();

    let mut segment_paths = Vec::new();
    for (batch_id, timestamp) in [1_000i64, 3_000, 86_401_000].into_iter().enumerate() {
        let path = dir.path().join(format!("batch-{batch_id}.jsonl"));
        std::fs::write(
            &path,
            format!("{{\"op\":\"upsert\",\"id\":\"doc-{batch_id}\",\"title\":\"day test\",\"body\":\"day test\",\"@timestamp\":{timestamp}}}\n"),
        )
        .unwrap();
        let report = Writer::new(&index, WriterConfig::default())
            .load(&path, batch_id as u64 + 1)
            .await
            .unwrap();
        segment_paths.extend(report.segments);
    }

    let req = spock::query::opensearch::Request::parse(&serde_json::json!({
        "query": {"range": {"@timestamp": {"gte": 1000, "lte": 1000}}},
        "sort": [{"@timestamp": {"order": "asc"}}],
        "size": 10
    }))
    .unwrap();
    let baseline_reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let baseline = baseline_reader.search_dsl(&req).await.unwrap();
    drop(baseline_reader);
    assert_eq!(baseline.hits.total.value, 1);
    assert_eq!(baseline.hits.hits[0].id, "doc-0");

    assert_eq!(segment_paths.len(), 3);
    for url in segment_paths.into_iter().skip(1) {
        let path = url.strip_prefix("file://").expect("local segment URL");
        std::fs::remove_file(path).unwrap();
    }

    let pruned = Reader::search_dsl_at(&index, ReaderConfig::default(), None, &req)
        .await
        .unwrap();
    let mut baseline = serde_json::to_value(baseline).unwrap();
    let mut pruned = serde_json::to_value(pruned).unwrap();
    if let Some(object) = baseline.as_object_mut() {
        object.remove("took");
    }
    if let Some(object) = pruned.as_object_mut() {
        object.remove("took");
    }
    assert_eq!(pruned, baseline);
}

/// Done when: 3 segments give the same top 10 and scores as one in-memory Tantivy index over
/// the same docs (G16 initial case, no deletes).
#[tokio::test(flavor = "multi_thread")]
async fn three_segments_match_one_in_memory_index() {
    let f = Fixture::build(&[400, 300, 250], None).await;
    let reference = Reference::new(&f.all_docs(), &HashSet::new());
    let reader = open(&f).await;
    let view = reader.view();
    assert_eq!(view.segment_count(), 3);
    assert_eq!(view.num_docs(), 950);
    for q in QUERIES {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}: total");
    }
}

/// Done when: 3 segments with delete files give the same top 10 and scores as one in-memory index over
/// the same docs with the same docs deleted, and deleted docs never appear.
///
/// The reference holds the deleted docs and deletes them: Tantivy's BM25 counts deleted docs
/// until a merge, for both. The matching docs also equal those of an index of the live docs.
#[tokio::test(flavor = "multi_thread")]
async fn segments_with_deletes_match_the_reference_and_hide_deleted_docs() {
    let f = Fixture::build(&[400, 300, 250], Some(7)).await;
    assert!(f.deleted.len() > 100);
    let reference = Reference::new(&f.all_docs(), &f.deleted);
    let live_only = Reference::new(&f.live_docs(), &HashSet::new());
    let reader = open(&f).await;
    assert_eq!(reader.view().num_docs() as usize, f.live_docs().len());

    for q in QUERIES {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}: total");

        // Everything that matches, at the largest k: no deleted doc, and the live matches.
        let all = reader.search(&SearchRequest::new(q, 1_000)).await.unwrap();
        let ids: HashSet<_> = all.hits.iter().map(|h| h.id.clone()).collect();
        assert!(
            ids.is_disjoint(&f.deleted),
            "{q}: a deleted doc was returned"
        );
        let (live_hits, live_total) = live_only.search(q, 1_000);
        assert_eq!(
            all.total as usize, live_total,
            "{q}: matches of the live docs"
        );
        let live_ids: HashSet<_> = live_hits.into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, live_ids, "{q}: matching docs");
    }
    let all = reader.search(&SearchRequest::default()).await.unwrap();
    assert_eq!(all.total as usize, f.live_docs().len());
}

/// Done when: a view pinned to an old snapshot is unchanged by later commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_pinned_view_is_unchanged_by_later_commits() {
    let f = Fixture::build(&[200, 150], None).await;
    let reader = open(&f).await;
    let pinned = reader.view();
    let at_first = reader.view_at(f.snapshots[0]).await.unwrap();
    let req = SearchRequest::new("w1 w2", 10);
    let before = scored(&pinned.search(&req).await.unwrap());
    assert!(!before.is_empty());

    // A new segment with docs that match, and an Overwrite that deletes the top hit.
    let extra = write_segment(&f.index, (0..100).map(|i| doc("late", i)).collect()).await;
    let top = &before[0].0;
    let seg = f.segs.iter().find(|s| s.doc_ids.contains_key(top)).unwrap();
    let dv = BTreeMap::from([(
        seg.file.file_path().to_string(),
        [u64::from(seg.doc_ids[top])].into_iter().collect(),
    )]);
    let b = SnapshotBuilder::new(&f.catalog, &f.index).await.unwrap();
    b.overwrite(vec![extra.file.clone()], dv, &batch(10))
        .await
        .unwrap();

    let after = scored(&pinned.search(&req).await.unwrap());
    assert_eq!(after, before, "the pinned view changed");
    assert_eq!(pinned.get(top).await.unwrap().unwrap().id, *top);
    assert_eq!(at_first.num_docs(), 200);
    assert_eq!(pinned.num_docs(), 350);

    // The reader's own view moves only on refresh; then it sees the commit.
    assert!(reader.refresh().await.unwrap());
    assert!(!reader.refresh().await.unwrap());
    let now = reader.view();
    assert_eq!(now.num_docs(), 350 + 100 - 1);
    assert!(now.get(top).await.unwrap().is_none());
    let late = reader
        .search(&SearchRequest::new("w1 w2", 1_000))
        .await
        .unwrap();
    assert!(late.hits.iter().any(|h| h.id.starts_with("late-")));
    assert_ne!(scored(&late), before);
    // The old snapshot is still there to open.
    let again = reader.view_at(f.snapshots[1]).await.unwrap();
    assert_eq!(scored(&again.search(&req).await.unwrap()), before);
    assert!(reader.view_at(42).await.is_err());
}

fn filter(key: &str, value: Attr) -> Filter {
    Filter {
        key: key.to_string(),
        value,
    }
}

fn num<T: Into<serde_json::Number>>(n: T) -> Attr {
    Attr::Num(n.into())
}

/// Attribute filters build terms of the stored value's type and AND with the query.
#[tokio::test(flavor = "multi_thread")]
async fn filters_match_the_stored_type() {
    let f = Fixture::build(&[120], None).await;
    let reader = open(&f).await;
    let docs: Vec<&Doc> = f.all_docs();
    let count = |p: &dyn Fn(&Doc) -> bool| docs.iter().filter(|d| p(d)).count() as u64;
    let run = |filters: Vec<Filter>, q: Option<&str>| {
        let req = SearchRequest {
            q: q.map(str::to_string),
            filters,
            k: 1_000,
        };
        let reader = &reader;
        async move { reader.search(&req).await.unwrap() }
    };

    // string, i64, bool, f64 and u64 (above i64::MAX) each match the docs that hold them.
    let r = run(vec![filter("group", Attr::Str("g3".into()))], None).await;
    assert_eq!(
        r.total,
        count(&|d| d.fields["group"] == Attr::Str("g3".into()))
    );
    let r = run(vec![filter("n", num(17i64))], None).await;
    assert_eq!(
        r.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        ["s0-17"]
    );
    let r = run(vec![filter("flag", Attr::Bool(true))], None).await;
    assert_eq!(r.total, 60);
    let r = run(vec![filter("price", num_f(18.5))], None).await;
    assert_eq!(
        r.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        ["s0-18"]
    );
    let big = u64::MAX - 14;
    let r = run(vec![filter("big", num(big))], None).await;
    assert_eq!(
        r.hits.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        ["s0-14"]
    );
    let r = run(
        vec![filter("url", Attr::Str("https://example.org/s0/5".into()))],
        None,
    )
    .await;
    assert_eq!(r.hits.len(), 1);

    // A value of another type does not match: the string "17" is not the integer 17.
    assert_eq!(
        run(vec![filter("n", Attr::Str("17".into()))], None)
            .await
            .total,
        0
    );
    assert_eq!(run(vec![filter("n", num_f(17.0))], None).await.total, 0);
    assert_eq!(run(vec![filter("group", num(3i64))], None).await.total, 0);
    assert_eq!(
        run(vec![filter("absent", Attr::Bool(true))], None)
            .await
            .total,
        0
    );

    // Filters AND with each other and with the query, and score nothing themselves.
    let both = run(
        vec![
            filter("group", Attr::Str("g1".into())),
            filter("flag", Attr::Bool(false)),
        ],
        Some("w1"),
    )
    .await;
    let plain = run(vec![], Some("w1")).await;
    let want: Vec<_> = plain
        .hits
        .iter()
        .filter(|h| {
            let d = docs.iter().find(|d| d.id == h.id).unwrap();
            d.fields["group"] == Attr::Str("g1".into()) && d.fields["flag"] == Attr::Bool(false)
        })
        .map(|h| (h.id.clone(), h.score))
        .collect();
    assert!(!want.is_empty());
    assert_same_ranking(
        &scored(&both),
        &want,
        1_000,
        "filtered query keeps the query scores",
    );

    for bad in ["", "a.b"] {
        let req = SearchRequest {
            filters: vec![filter(bad, Attr::Bool(true))],
            ..SearchRequest::default()
        };
        assert!(matches!(reader.search(&req).await, Err(Error::Invalid(_))));
    }
    assert!(matches!(
        reader.search(&SearchRequest::new("w1", 0)).await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        reader.search(&SearchRequest::new("title:(", 5)).await,
        Err(Error::Invalid(_))
    ));
}

fn num_f(x: f64) -> Attr {
    Attr::Num(serde_json::Number::from_f64(x).unwrap())
}

/// Get returns the live doc with its source, and nothing for a missing or deleted id.
#[tokio::test(flavor = "multi_thread")]
async fn get_by_id() {
    let f = Fixture::build(&[100, 100], Some(10)).await;
    let reader = open(&f).await;
    let want = f.segs[1].docs[3].clone();
    let hit = reader.get(&want.id).await.unwrap().unwrap();
    assert_eq!(hit.id, want.id);
    assert_eq!(hit.source["title"], want.title);
    assert_eq!(hit.source["fields"]["group"], "g3");
    assert!(reader.get("nope-1").await.unwrap().is_none());
    let gone = f.deleted.iter().next().unwrap();
    assert!(reader.get(gone).await.unwrap().is_none());
    assert!(reader.get(&f.segs[0].docs[1].id).await.unwrap().is_some());
}

/// An index with no snapshot opens and returns nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_index_has_no_hits() {
    let dir = TempDir::new().unwrap();
    let (_catalog, index) = new_index(&dir).await;
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(reader.view().snapshot_id(), None);
    assert!(
        reader
            .search(&SearchRequest::new("w1", 10))
            .await
            .unwrap()
            .hits
            .is_empty()
    );
    assert!(reader.get("x").await.unwrap().is_none());
}

/// A reader needs the table to record the analyzer it was built for.
#[tokio::test(flavor = "multi_thread")]
async fn the_analyzer_property_is_checked() {
    for props in [
        Default::default(),
        [("spock.analyzer".to_string(), "default-v2".to_string())].into(),
    ] {
        let dir = TempDir::new().unwrap();
        let (_catalog, index) = new_index_with(&dir, props).await;
        let err = Reader::open(&index, ReaderConfig::default())
            .await
            .err()
            .unwrap();
        assert!(matches!(err, Error::Invalid(m) if m.contains("spock.analyzer")));
    }
}

/// A reader refuses a `spock.format` other than 1; a missing property means 1.
#[tokio::test(flavor = "multi_thread")]
async fn the_format_property_is_checked() {
    let analyzer = ("spock.analyzer".to_string(), "default-v1".to_string());
    for (format, ok) in [(None, true), (Some("1"), true), (Some("2"), false)] {
        let mut props: std::collections::HashMap<_, _> = [analyzer.clone()].into();
        if let Some(f) = format {
            props.insert("spock.format".to_string(), f.to_string());
        }
        let dir = TempDir::new().unwrap();
        let (_catalog, index) = new_index_with(&dir, props).await;
        let result = Reader::open(&index, ReaderConfig::default()).await;
        match (ok, result) {
            (true, Ok(_)) => {}
            (false, Err(Error::Unsupported(m))) => assert!(m.contains("spock.format")),
            (_, other) => panic!("format {format:?}: {:?}", other.err()),
        }
    }
}

fn is_unexpected(e: &Error) -> bool {
    matches!(e, Error::Iceberg(e) if e.kind() == ErrorKind::Unexpected)
}

/// A file that the root, a manifest list or a manifest references but is missing is
/// `Unexpected`; an index that does not exist is `NotFound`.
#[tokio::test(flavor = "multi_thread")]
async fn missing_referenced_files_are_unexpected() {
    let f = Fixture::build(&[50, 50], Some(5)).await;
    let root = f.dir.path().join("ns/idx");
    let list = |dir: &str, ext: &str| -> Vec<std::path::PathBuf> {
        std::fs::read_dir(root.join(dir))
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.to_string_lossy().ends_with(ext))
            .collect()
    };
    let hide = |p: &std::path::Path| {
        let moved = p.with_extension("hidden");
        std::fs::rename(p, &moved).unwrap();
        (p.to_path_buf(), moved)
    };
    let restore = |(p, moved): (std::path::PathBuf, std::path::PathBuf)| {
        std::fs::rename(moved, p).unwrap();
    };
    let try_open = || Reader::open(&f.index, ReaderConfig::default());

    // The files the head references: every segment and manifest, the delete file, the metadata
    // file the root names and the current snapshot's manifest list. Older metadata files and
    // lists are not read.
    let root_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("metadata/root.json")).unwrap()).unwrap();
    let metadata_path = root_json["metadata_location"].as_str().unwrap();
    let metadata: serde_json::Value = serde_json::from_slice(
        &std::fs::read(metadata_path.strip_prefix("file://").unwrap()).unwrap(),
    )
    .unwrap();
    let current = metadata["current-snapshot-id"].as_i64().unwrap();
    let snapshot = metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(current))
        .unwrap();
    let list_path = snapshot["manifest-list"].as_str().unwrap();
    let mut referenced = list("data", ".seg.puffin");
    referenced.extend(list("data", ".del.puffin"));
    referenced.extend(list("metadata", ".avro").into_iter().filter(|p| {
        let name = p.file_name().unwrap().to_string_lossy();
        name.contains("-m")
            || p.to_string_lossy()
                .ends_with(list_path.rsplit('/').next().unwrap())
    }));
    referenced.push(metadata_path.strip_prefix("file://").unwrap().into());
    assert!(referenced.len() >= 7, "{referenced:?}");
    for path in referenced {
        let hidden = hide(&path);
        let err = try_open().await.err();
        restore(hidden);
        let err = err.unwrap_or_else(|| panic!("opened without {}", path.display()));
        assert!(is_unexpected(&err), "{}: {err:?}", path.display());
    }
    try_open().await.unwrap();

    let dir = TempDir::new().unwrap();
    let root = spock::catalog::Root::open(&format!("file://{}", dir.path().display())).unwrap();
    let index = root.namespace("ns").unwrap().index("nope").unwrap();
    let err = Reader::open(&index, ReaderConfig::default())
        .await
        .err()
        .unwrap();
    assert!(matches!(err, Error::NotFound(_)), "{err:?}");
}

/// The snapshot directory lists `meta.json` with the native delete count, serves the stored
/// `.del` bytes unchanged with the segment blobs, and refuses every write.
#[tokio::test(flavor = "multi_thread")]
async fn the_directory_is_read_only() {
    use roaring::RoaringTreemap;
    use spock::cache::BlockCache;
    use spock::format::deletes;
    use spock::format::segment::{DEFAULT_FIRST_READ, SegmentHead};
    use spock::index::directory::{OpenSegment, SegmentInput, SnapshotDirectory};
    use std::path::Path;
    use tantivy::directory::Directory;

    let f = Fixture::build(&[30], None).await;
    let store = f.index.store();
    let file = &f.segs[0].file;
    let key = store.key_of(file.file_path()).unwrap().to_string();
    let size = file.file_size_in_bytes();
    let head = SegmentHead::read(store, &key, size, DEFAULT_FIRST_READ)
        .await
        .unwrap();
    let segment_id = head.meta.segment_id.clone();
    let deleted: RoaringTreemap = [2u64, 5].into_iter().collect();
    let delete_bytes = deletes::encode(head.meta.max_doc, &deleted).unwrap();
    let delete = deletes::decode(&delete_bytes, Some(head.meta.max_doc)).unwrap();
    let input = SegmentInput {
        segment: Arc::new(OpenSegment {
            url: Arc::from(file.file_path()),
            key,
            size,
            head,
        }),
        delete: Some(Arc::new(delete)),
    };
    let cache = BlockCache::new(
        spock::cache::CacheConfig::memory(1 << 20)
            .open()
            .await
            .unwrap(),
    );
    let dir =
        SnapshotDirectory::new(store, &cache, tokio::runtime::Handle::current(), &[input]).unwrap();

    let meta: serde_json::Value =
        serde_json::from_slice(&dir.atomic_read(Path::new("meta.json")).unwrap()).unwrap();
    assert_eq!(meta["segments"][0]["segment_id"], segment_id);
    assert_eq!(meta["segments"][0]["deletes"]["num_deleted_docs"], 2);
    let del = format!(
        "{segment_id}.{}.del",
        meta["segments"][0]["deletes"]["opstamp"]
    );
    assert!(dir.exists(Path::new(&del)).unwrap());
    assert_eq!(dir.atomic_read(Path::new(&del)).unwrap(), delete_bytes);
    assert!(
        dir.exists(Path::new(&format!("{segment_id}.term")))
            .unwrap()
    );
    assert!(!dir.exists(Path::new("other.term")).unwrap());

    assert!(dir.open_write(Path::new("new.term")).is_err());
    assert!(dir.atomic_write(Path::new("meta.json"), b"{}").is_err());
    assert!(dir.delete(Path::new(&del)).is_err());
    assert!(dir.get_file_handle(Path::new("other.term")).is_err());

    // A native delete file whose max_doc differs from the segment is refused.
    let bad: RoaringTreemap = [30u64].into_iter().collect();
    let bad = deletes::decode(&deletes::encode(31, &bad).unwrap(), None).unwrap();
    let again = SegmentInput {
        segment: Arc::new(OpenSegment {
            url: Arc::from(file.file_path()),
            key: store.key_of(file.file_path()).unwrap().to_string(),
            size,
            head: SegmentHead::read(
                store,
                store.key_of(file.file_path()).unwrap(),
                size,
                DEFAULT_FIRST_READ,
            )
            .await
            .unwrap(),
        }),
        delete: Some(Arc::new(bad)),
    };
    let err = SnapshotDirectory::new(store, &cache, tokio::runtime::Handle::current(), &[again]);
    assert!(matches!(err, Err(Error::Invalid(_))));
}

/// A historical open pins cached objects while refresh replaces the current view and prunes.
#[cfg(debug_assertions)]
#[tokio::test(flavor = "multi_thread")]
async fn view_at_survives_concurrent_refresh() {
    use std::time::Duration;

    use spock::failpoint::{Failpoint, Pause};
    use spock::reader::ViewOpenStep;

    let f = Fixture::build(&[4], Some(2)).await;
    let pause = Pause::new();
    let reader = Reader::open(
        &f.index,
        ReaderConfig {
            view_open_failpoint: Some(Failpoint::pause(ViewOpenStep::AfterPinning, pause.clone())),
            ..ReaderConfig::default()
        },
    )
    .await
    .unwrap();

    // The historical view must reuse the cached segment and delete, and fetch the new segment.
    let extra = write_segment(&f.index, vec![doc("extra", 0)]).await;
    let builder = SnapshotBuilder::new(&f.catalog, &f.index).await.unwrap();
    let old = builder
        .append(vec![extra.file], &batch(3))
        .await
        .unwrap()
        .metadata()
        .current_snapshot()
        .unwrap()
        .snapshot_id();
    let expected: HashSet<_> = f
        .live_docs()
        .into_iter()
        .chain(&extra.docs)
        .map(|doc| doc.id.clone())
        .collect();
    let merged = write_segment(
        &f.index,
        f.live_docs()
            .into_iter()
            .chain(&extra.docs)
            .cloned()
            .collect(),
    )
    .await;
    let builder = SnapshotBuilder::new(&f.catalog, &f.index).await.unwrap();
    let live = builder.live().await.unwrap();
    let new = builder
        .replace(&live, merged.file)
        .await
        .unwrap()
        .metadata()
        .current_snapshot()
        .unwrap()
        .snapshot_id();

    let historical = reader.view_at(old);
    tokio::pin!(historical);
    let timeout = Duration::from_secs(30);
    tokio::select! {
        reached = tokio::time::timeout(timeout, pause.reached()) => {
            reached.expect("historical open did not reach the pause");
        }
        _ = &mut historical => panic!("historical open finished before the pause"),
    }

    // The new head references neither historical segment nor the old delete file.
    assert!(
        tokio::time::timeout(timeout, reader.refresh())
            .await
            .unwrap()
            .unwrap()
    );
    assert_eq!(reader.view().snapshot_id(), Some(new));
    assert_eq!(reader.view().segment_count(), 1);
    pause.resume();

    let historical = tokio::time::timeout(timeout, historical)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(historical.snapshot_id(), Some(old));
    assert_eq!(historical.segment_count(), 2);
    assert_eq!(historical.num_docs() as usize, expected.len());
    let result = historical.search(&SearchRequest::default()).await.unwrap();
    let ids: HashSet<_> = result.hits.into_iter().map(|hit| hit.id).collect();
    assert_eq!(ids, expected);
}

/// A correctness smoke on a small fixture, not a check that block-max WAND prunes.
///
/// Done when: collecting the top hits without the exact count returns the same ranking as with
/// it, and the timings are recorded; `total` is then the number of hits, not the match count.
#[tokio::test(flavor = "multi_thread")]
async fn top_hits_without_the_count_match_the_counted_search() {
    let f = Fixture::build(&[400, 300, 250], None).await;
    let reader = open(&f).await;
    let view = reader.view();
    for q in QUERIES {
        let req = SearchRequest::new(q, 10);
        let (with, t, _, _) = view
            .search_timed_with_counts(&req, true, &|| ())
            .await
            .unwrap();
        let (without, _, _, _) = view
            .search_timed_with_counts(&req, false, &|| ())
            .await
            .unwrap();
        assert_same_ranking(&scored(&without), &scored(&with), 10, q);
        assert_eq!(
            without.total as usize,
            without.hits.len(),
            "{q}: lower bound"
        );
        assert!(t.warm_ms >= 0.0 && t.collect_ms >= 0.0 && t.fetch_ms >= 0.0);
    }
}

/// A configured index matches local Tantivy across segments with deletes, reopens, refreshes
/// with a new configured segment, and rejects a segment built with a different analyzer.
#[tokio::test(flavor = "multi_thread")]
async fn configured_analyzers_match_tantivy_across_open_refresh_and_append() {
    let cfg = stem_config();
    let f = Fixture::build_with(&[120, 80], Some(7), &cfg, prose_docs).await;
    let reference = Reference::with_analyzers(&f.all_docs(), &f.deleted, &cfg);
    let live = Reference::with_analyzers(&f.live_docs(), &HashSet::new(), &cfg);

    let reader = open(&f).await;
    assert_eq!(reader.view().segment_count(), 2);
    for q in PROSE_QUERIES {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}: total");

        let all = reader.search(&SearchRequest::new(q, 1_000)).await.unwrap();
        let ids: HashSet<_> = all.hits.iter().map(|h| h.id.clone()).collect();
        assert!(ids.is_disjoint(&f.deleted), "{q}: returned a deleted doc");
        let (live_hits, live_total) = live.search(q, 1_000);
        assert_eq!(all.total as usize, live_total, "{q}: live matches");
        let live_ids: HashSet<_> = live_hits.into_iter().map(|(id, _)| id).collect();
        assert_eq!(ids, live_ids, "{q}: live ids");
    }

    // Reopen the same snapshot in a fresh reader: the persisted config reconstructs the
    // per-field analyzers and gives the same ranking.
    let reopened = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    for q in PROSE_QUERIES {
        let a = scored(&reader.search(&SearchRequest::new(q, 50)).await.unwrap());
        let b = scored(&reopened.search(&SearchRequest::new(q, 50)).await.unwrap());
        assert_eq!(a, b, "{q}: reopen changed results");
    }

    // Append a configured segment, then refresh the existing reader.
    let pinned = reader.view();
    let extra_docs = prose_docs("late", 40);
    let extra = write_segment_with(&f.index, extra_docs.clone(), &cfg).await;
    let b = SnapshotBuilder::new(&f.catalog, &f.index).await.unwrap();
    let table = b
        .append(vec![extra.file.clone()], &batch(10))
        .await
        .unwrap();
    let _ = table;
    assert_eq!(pinned.num_docs() as usize, f.live_docs().len());
    assert!(reader.refresh().await.unwrap());
    assert!(!reader.refresh().await.unwrap());
    let now = reader.view();
    assert_eq!(now.segment_count(), 3);
    assert_eq!(
        now.num_docs() as usize,
        f.live_docs().len() + extra_docs.len()
    );

    // A view pinned to the pre-append snapshot reconstructs the configured analyzers too.
    let before = reader.view_at(pinned.snapshot_id().unwrap()).await.unwrap();
    assert_eq!(before.segment_count(), 2);
    let before_searcher = before.searcher().unwrap();
    for q in PROSE_QUERIES {
        let got = before_searcher
            .search(&SearchRequest::new(q, 10))
            .await
            .unwrap();
        let (want, total) = reference.search(q, 1_000);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}: view_at total");
    }

    let all_docs: Vec<&Doc> = f.all_docs().into_iter().chain(&extra_docs).collect();
    let after = Reference::with_analyzers(&all_docs, &f.deleted, &cfg);
    for q in PROSE_QUERIES {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = after.search(q, 1_000);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}: total after refresh");
    }
}

/// `en_stem` on `body` and the legacy analyzer on `title` match local Tantivy, and the fields
/// answer differently: `run` matches the stemmed body, not `Running-shoes` in the legacy title.
#[tokio::test(flavor = "multi_thread")]
async fn per_field_analyzers_stem_only_the_selected_field() {
    let cfg = AnalyzerConfig::new("default-v1", "en_stem");
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index_analyzers(&dir, &cfg).await;
    let docs = vec![
        Doc {
            id: "stem".into(),
            title: "Running-shoes".into(),
            body: "Running-shoes are made for running".into(),
            url: None,
            fields: Default::default(),
            timestamp: None,
        },
        Doc {
            id: "other".into(),
            title: "Unrelated".into(),
            body: "nothing here".into(),
            url: None,
            fields: Default::default(),
            timestamp: None,
        },
    ];
    let seg = write_segment_with(&index, docs.clone(), &cfg).await;
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg.file.clone()], &batch(1))
        .await
        .unwrap();

    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let refs: Vec<&Doc> = docs.iter().collect();
    let reference = Reference::with_analyzers(&refs, &HashSet::new(), &cfg);
    for q in [
        "body:run",
        "title:run",
        "run",
        "body:running",
        "title:running",
    ] {
        let got = reader.search(&SearchRequest::new(q, 10)).await.unwrap();
        let (want, total) = reference.search(q, 10);
        assert_same_ranking(&scored(&got), &want, 10, q);
        assert_eq!(got.total as usize, total, "{q}");
    }
    let body = reader
        .search(&SearchRequest::new("body:run", 10))
        .await
        .unwrap();
    assert_eq!(body.hits.len(), 1, "stemmed body matches run");
    assert_eq!(body.hits[0].id, "stem");
    let title = reader
        .search(&SearchRequest::new("title:run", 10))
        .await
        .unwrap();
    assert_eq!(title.total, 0, "legacy title keeps running");
}

/// A reader rejects an unknown analyzer configuration version and a segment whose schema
/// tokenizers do not match the persisted configuration.
#[tokio::test(flavor = "multi_thread")]
async fn incompatible_analyzer_property_and_segments_are_rejected() {
    for value in [
        "default-v2",
        "analyzers-v2:{}",
        "analyzers-v1:{broken",
        "analyzers-v1:{\"title\":\"missing\",\"body\":\"default-v1\"}",
    ] {
        let dir = TempDir::new().unwrap();
        let (_catalog, index) = new_index_with(
            &dir,
            [("spock.analyzer".to_string(), value.to_string())].into(),
        )
        .await;
        let err = Reader::open(&index, ReaderConfig::default())
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&err, Error::Invalid(m) if m.contains("spock.analyzer")),
            "{value}: {err}"
        );
    }

    // A segment built with `en_stem` cannot silently combine with a default-v1 index property.
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index(&dir).await;
    let bad = AnalyzerConfig::new("default-v1", "en_stem");
    let seg = write_segment_with(
        &index,
        vec![Doc {
            id: "x".into(),
            title: "Running-shoes".into(),
            body: "running".into(),
            url: None,
            fields: Default::default(),
            timestamp: None,
        }],
        &bad,
    )
    .await;
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg.file.clone()], &batch(1))
        .await
        .unwrap();
    let err = Reader::open(&index, ReaderConfig::default())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains("tokenizer")),
        "{err}"
    );
}

/// A reader validates `spock.timestamp-field` like `spock.analyzer`.
#[tokio::test(flavor = "multi_thread")]
async fn the_timestamp_property_is_checked() {
    let long = "x".repeat(65);
    for value in ["", "a.b", "url", long.as_str()] {
        let dir = TempDir::new().unwrap();
        let (_catalog, index) = new_index_with(
            &dir,
            [
                ("spock.analyzer".to_string(), "default-v1".to_string()),
                (TIMESTAMP_PROPERTY.to_string(), value.to_string()),
            ]
            .into(),
        )
        .await;
        let err = Reader::open(&index, ReaderConfig::default())
            .await
            .err()
            .unwrap();
        assert!(
            matches!(&err, Error::Invalid(m) if m.contains(TIMESTAMP_PROPERTY)),
            "{value:?}: {err}"
        );
    }
}

/// The timestamp contract is read at open and refresh, `_source` keeps the integer at the top
/// level, and a pinned view reconstructs the same schema.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_property_opens_refreshes_and_pins_views() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index_ts(&dir).await;
    let timestamp = TimestampConfig::from_property(Some(TS_FIELD)).unwrap();
    let legacy = AnalyzerConfig::legacy();
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    assert_eq!(reader.view().snapshot_id(), None);

    let docs1 = ts_docs("a", 30);
    let seg1 = write_segment_with_timestamp(&index, docs1.clone(), &legacy, &timestamp).await;
    let table = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg1.file.clone()], &batch(1))
        .await
        .unwrap();
    let snap1 = table.metadata().current_snapshot().unwrap().snapshot_id();
    assert!(reader.refresh().await.unwrap());

    let hit = reader.get("a-0").await.unwrap().unwrap();
    assert_eq!(hit.source[TS_FIELD], docs1[0].timestamp.unwrap());
    assert!(
        hit.source
            .get("fields")
            .and_then(|f| f.get(TS_FIELD))
            .is_none(),
        "the timestamp must not be duplicated under fields"
    );

    let docs2 = ts_docs("b", 20);
    let seg2 = write_segment_with_timestamp(&index, docs2.clone(), &legacy, &timestamp).await;
    let table = SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg2.file.clone()], &batch(2))
        .await
        .unwrap();
    let snap2 = table.metadata().current_snapshot().unwrap().snapshot_id();
    assert!(reader.refresh().await.unwrap());
    assert_eq!(reader.view().num_docs(), 50);
    let hit = reader.get("b-0").await.unwrap().unwrap();
    assert_eq!(hit.source[TS_FIELD], docs2[0].timestamp.unwrap());

    let old = reader.view_at(snap1).await.unwrap();
    assert_eq!(old.num_docs(), 30);
    let hit = old.get("a-0").await.unwrap().unwrap();
    assert_eq!(hit.source[TS_FIELD], docs1[0].timestamp.unwrap());
    let current = reader.view_at(snap2).await.unwrap();
    assert_eq!(current.num_docs(), 50);

    let refs: Vec<&Doc> = docs1.iter().chain(&docs2).collect();
    let reference = Reference::with_timestamp(&refs, &HashSet::new(), &timestamp);
    assert_eq!(reference.schema().timestamp_name(), Some(TS_FIELD));
    let (want, total) = reference.search("w1", 1_000);
    let got = reader
        .search(&SearchRequest::new("w1", 1_000))
        .await
        .unwrap();
    assert_eq!(got.total as usize, total);
    assert_same_ranking(&scored(&got), &want, 10, "w1 with timestamps");
}

/// A timestamped index rejects a segment whose schema has no configured date fast field.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_schema_mismatch_is_rejected() {
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index_ts(&dir).await;
    let seg = write_segment(&index, ts_docs("x", 5)).await;
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg.file.clone()], &batch(1))
        .await
        .unwrap();
    let err = Reader::open(&index, ReaderConfig::default())
        .await
        .err()
        .unwrap();
    assert!(
        matches!(&err, Error::Invalid(m) if m.contains("timestamp")),
        "{err}"
    );
}

/// Empty indexes validate the timestamp request surface against the metadata contract before
/// any snapshot exists, identically to a loaded index.
#[tokio::test(flavor = "multi_thread")]
async fn empty_index_respects_the_timestamp_contract() {
    use serde_json::json;
    use spock::query::opensearch::Request;

    // No contract: all three request keys and a timestamp range are rejected by name.
    let dir = TempDir::new().unwrap();
    let (_catalog, index) = new_index(&dir).await;
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let view = reader.view();
    assert_eq!(view.snapshot_id(), None);
    assert!(!view.timestamp().is_set());
    let plain = Request::parse(&json!({"query": {"match_all": {}}})).unwrap();
    let empty = view.search_dsl(&plain).await.unwrap();
    assert_eq!(empty.hits.total.value, 0);
    assert!(empty.hits.hits.is_empty());

    for (body, status, kind) in [
        (
            json!({"sort": [{"@timestamp": {"order": "desc"}}]}),
            400,
            "parsing_exception",
        ),
        (
            json!({"docvalue_fields": ["@timestamp"]}),
            400,
            "parsing_exception",
        ),
        (
            json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}]}),
            400,
            "parsing_exception",
        ),
        (
            json!({"query": {"range": {"@timestamp": {"gte": 1}}}}),
            501,
            "unsupported_operation_exception",
        ),
    ] {
        let req = Request::parse(&body).unwrap();
        let e = view.search_dsl(&req).await.unwrap_err();
        assert_eq!(e.status, status, "{body}: {e}");
        assert_eq!(e.kind, kind, "{body}: {e}");
        assert!(e.reason.contains("timestamp contract"), "{body}: {e}");
        assert!(e.reason.contains("spock.timestamp-field"), "{body}: {e}");
        assert!(e.reason.contains(TS_FIELD), "{body}: {e}");
    }
    // Parsing rejects `aggs` and bad timestamp shapes before any view work.
    assert!(Request::parse(&json!({"aggs": {}})).is_err());
    assert!(
        Request::parse(&json!({"query": {"range": {"@timestamp": {"gte": 1, "format": "date"}}}}))
            .is_err()
    );

    // With the contract: wrong field names are rejected, valid requests return empty hits.
    let dir = TempDir::new().unwrap();
    let (catalog, index) = new_index_ts(&dir).await;
    let reader = Reader::open(&index, ReaderConfig::default()).await.unwrap();
    let view = reader.view();
    assert_eq!(view.snapshot_id(), None);
    assert_eq!(view.timestamp().field(), Some(TS_FIELD));

    let bad = [
        json!({"sort": [{"title": {"order": "desc"}}]}),
        json!({"docvalue_fields": ["title"]}),
        json!({"fields": [{"field": "title", "format": "strict_date_optional_time_nanos"}]}),
        json!({"query": {"range": {"nope": {"gte": 1}}}}),
    ];
    let bad_reqs: Vec<Request> = bad
        .iter()
        .map(|body| Request::parse(body).unwrap_or_else(|e| panic!("{body}: {e}")))
        .collect();
    let mut before_errors = vec![];
    for req in &bad_reqs {
        let e = view.search_dsl(req).await.unwrap_err();
        assert_eq!(e.status, 400, "{e}");
        assert_eq!(e.kind, "parsing_exception", "{e}");
        assert!(e.reason.contains(TS_FIELD), "{e}");
        before_errors.push((e.status, e.kind, e.reason));
    }
    let good = [
        json!({"sort": [{"@timestamp": {"order": "desc"}}], "size": 10}),
        json!({"docvalue_fields": ["@timestamp"]}),
        json!({"fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}]}),
        json!({"query": {"range": {"@timestamp": {"format": "epoch_millis", "gte": 1}}}, "sort": [{"@timestamp": {"order": "asc"}}]}),
    ];
    for body in &good {
        let req = Request::parse(body).unwrap();
        let resp = view.search_dsl(&req).await.unwrap();
        assert_eq!(resp.hits.total.value, 0, "{body}");
        assert!(resp.hits.hits.is_empty(), "{body}");
    }

    // After the first load the same bad requests give the identical errors; valid requests
    // return hits rather than rejecting.
    let legacy = AnalyzerConfig::legacy();
    let timestamp = TimestampConfig::from_property(Some(TS_FIELD)).unwrap();
    let seg = write_segment_with_timestamp(&index, ts_docs("e", 2), &legacy, &timestamp).await;
    SnapshotBuilder::new(&catalog, &index)
        .await
        .unwrap()
        .append(vec![seg.file.clone()], &batch(1))
        .await
        .unwrap();
    assert!(reader.refresh().await.unwrap());
    let loaded = reader.view();
    assert_eq!(loaded.num_docs(), 2);
    for (req, (status, kind, reason)) in bad_reqs.iter().zip(before_errors) {
        let e = loaded.search_dsl(req).await.unwrap_err();
        assert_eq!((e.status, e.kind, e.reason), (status, kind, reason));
    }
    let sorted = Request::parse(&good[0]).unwrap();
    assert_eq!(
        loaded.search_dsl(&sorted).await.unwrap().hits.total.value,
        2
    );
}
