//! P1.7: cold-read rounds, the block cache and following the root.

use super::common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{Fixture, TS_BASE_MS, TsFixture, batch, doc, scored, write_segment};
use serde_json::json;
use spock::cache::CacheConfig;
use spock::format::schema::Doc;
use spock::query::opensearch::Request;
use spock::query::search::SearchRequest;
use spock::reader::{Reader, ReaderConfig};
use spock::storage::{Counts, Kind, Store};
use spock::table::snapshot::SnapshotBuilder;
use tempfile::TempDir;

fn counts(store: &Store) -> Counts {
    store.counters().snapshot()
}

fn describe(c: &Counts) -> String {
    let bytes: u64 = Kind::ALL.iter().map(|k| c.bytes(*k)).sum();
    format!(
        "{} rounds, {} requests ({} GET, {} range GET), {bytes} bytes",
        c.rounds(),
        c.total_requests(),
        c.requests(Kind::Get),
        c.requests(Kind::RangeGet),
    )
}

/// Docs whose words are all different, so the term dictionary spans many blocks and a lookup
/// is not covered by the hotcache: doc `i` has words `u{20 i}`..`u{20 i + 19}`.
fn wide_docs(prefix: &str, n: usize) -> Vec<Doc> {
    (0..n)
        .map(|i| {
            let words: Vec<_> = (0..20).map(|j| format!("u{}", 20 * i + j)).collect();
            Doc {
                id: format!("{prefix}-{i}"),
                title: words[..3].join(" "),
                body: words.join(" "),
                url: None,
                fields: Default::default(),
                timestamp: None,
            }
        })
        .collect()
}

/// A fixture whose segments are wide-vocabulary docs, with a native delete file on each.
async fn wide_fixture() -> Fixture {
    let mut f = Fixture::build(&[], None).await;
    let mut deletes = std::collections::BTreeMap::new();
    for n in 0..3 {
        let seg = write_segment(&f.index, wide_docs(&format!("x{n}"), 4_000)).await;
        SnapshotBuilder::new(&f.catalog, &f.index)
            .await
            .unwrap()
            .append(vec![seg.file.clone()], &batch(n + 1))
            .await
            .unwrap();
        let bits = [
            seg.doc_ids[&format!("x{n}-5")],
            seg.doc_ids[&format!("x{n}-7")],
        ]
        .into_iter()
        .map(u64::from)
        .collect();
        deletes.insert(seg.file.file_path().to_string(), bits);
        f.segs.push(seg);
    }
    SnapshotBuilder::new(&f.catalog, &f.index)
        .await
        .unwrap()
        .overwrite(vec![], deletes, &batch(4))
        .await
        .unwrap();
    f
}

/// Done when: a fresh view's open plus first query take at most 5 + 3 rounds, and the sync
/// search step makes no reads.
#[tokio::test(flavor = "multi_thread")]
async fn cold_open_and_first_query_take_at_most_eight_rounds() {
    let f = wide_fixture().await;
    let store = f.index.store();
    let before = counts(store);
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let opened = counts(store);
    let open = opened.since(&before);
    println!("open: {}", describe(&open));
    assert_eq!(open.rounds(), 5);
    let open_bytes: u64 = Kind::ALL.iter().map(|k| open.bytes(*k)).sum();
    assert!(open_bytes < 100_000, "open read {open_bytes} bytes");
    assert_eq!(open.requests(Kind::RangeGet), 6, "{}", describe(&open));
    assert_eq!(reader.view().segment_count(), 3);

    // Words from the last blocks of each term dictionary: round 1 has to read term blocks.
    let view = reader.view();
    let s = view.searcher().unwrap();
    let req = SearchRequest::new("u59990 u59995 u100 title:u30000", 10);
    let warmed = s.warm(s.query(&req).unwrap(), 10).await.unwrap();
    let warm = counts(store).since(&opened);
    println!("query, rounds 1 and 2: {}", describe(&warm));
    assert_eq!(warm.rounds(), 2);

    let before_sync = counts(store);
    let collected = warmed.collect().await.unwrap();
    let sync = counts(store).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "the sync step read: {}",
        describe(&sync)
    );
    assert_eq!(sync.rounds(), 0);

    let before_docs = counts(store);
    let result = warmed.hits(collected).await.unwrap();
    let docs = counts(store).since(&before_docs);
    println!("query, round 3: {}", describe(&docs));
    assert!(!result.hits.is_empty());
    assert_eq!(docs.rounds(), 1);

    let total = counts(store).since(&before);
    println!("open + first query: {}", describe(&total));
    assert!(total.rounds() <= 5 + 3, "{}", describe(&total));
    assert_eq!(total.rounds(), 8);
}

/// Done when: a repeated query makes no reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_query_makes_no_reads() {
    let f = wide_fixture().await;
    let store = f.index.store();
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let req = SearchRequest::new("u59990 u100 w1", 10);
    let first = reader.search(&req).await.unwrap();
    let hit = first.hits[0].id.clone();
    reader.get(&hit).await.unwrap().unwrap();

    let before = counts(store);
    let again = reader.search(&req).await.unwrap();
    let got = reader.get(&hit).await.unwrap().unwrap();
    let delta = counts(store).since(&before);
    assert_eq!(scored(&again), scored(&first));
    assert_eq!(got.id, hit);
    assert_eq!(delta.total_requests(), 0, "{}", describe(&delta));
    assert_eq!(delta.rounds(), 0);

    // A query with new terms reads again: the cache is not hiding the counters.
    let before = counts(store);
    reader
        .search(&SearchRequest::new("u40000 u50001", 10))
        .await
        .unwrap();
    assert!(counts(store).since(&before).total_requests() > 0);
}

/// A get costs the three search rounds at most.
#[tokio::test(flavor = "multi_thread")]
async fn a_cold_get_takes_at_most_three_rounds() {
    let f = wide_fixture().await;
    let store = f.index.store();
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let before = counts(store);
    let hit = reader.get("x2-3999").await.unwrap().unwrap();
    let delta = counts(store).since(&before);
    println!("get: {}", describe(&delta));
    assert_eq!(hit.id, "x2-3999");
    assert!(delta.rounds() <= 3);
    assert!(reader.get("x1-7").await.unwrap().is_none(), "deleted");
}

/// Done when: a following reader switches to a new snapshot within `reload_secs` while a
/// request in flight finishes on the old one; the switch reads only the new segment's suffix.
#[tokio::test(flavor = "multi_thread")]
async fn following_switches_views_and_in_flight_requests_finish_on_the_old_one() {
    let f = Fixture::build(&[150, 150, 150], None).await;
    let store = f.index.store();
    let config = ReaderConfig {
        reload_secs: 1,
        ..ReaderConfig::default()
    };
    let reader = Arc::new(Reader::open(&f.index, config).await.unwrap());
    reader.follow();
    let old = reader.view();
    let old_snapshot = old.snapshot_id();

    // A request in flight: its terms are warmed on the old view.
    let req = SearchRequest::new("w1 w2", 1_000);
    let s = old.searcher().unwrap();
    let in_flight = s.warm(s.query(&req).unwrap(), 1_000).await.unwrap();
    let want = old.search(&req).await.unwrap();

    // A new segment of matching docs.
    let late = write_segment(&f.index, (0..80).map(|i| doc("late", i)).collect()).await;
    // Baseline before publishing the snapshot: the follower can refresh as soon as the append
    // commits, so a baseline taken after the append returns could miss the switch. The append
    // reads metadata with whole GETs and makes no range GET, so its range count is unchanged.
    let before_publish = counts(store);
    SnapshotBuilder::new(&f.catalog, &f.index)
        .await
        .unwrap()
        .append(vec![late.file.clone()], &batch(9))
        .await
        .unwrap();
    let committed = Instant::now();

    let switched = loop {
        let v = reader.view();
        if v.snapshot_id() != old_snapshot {
            break v;
        }
        assert!(
            committed.elapsed() < Duration::from_secs(5),
            "never switched"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let took = committed.elapsed();
    let switch = counts(store).since(&before_publish);
    println!("switch took {took:?}: {}", describe(&switch));
    assert!(
        took <= Duration::from_millis(1_000 + 1_000),
        "took {took:?}"
    );
    assert_eq!(switched.segment_count(), 4);
    assert_eq!(switched.num_docs(), 530);

    // The request that started on the old view finishes there.
    let collected = in_flight.collect().await.unwrap();
    let done = in_flight.hits(collected).await.unwrap();
    assert_eq!(scored(&done), scored(&want));
    assert!(done.hits.iter().all(|h| !h.id.starts_with("late-")));
    assert_eq!(old.num_docs(), 450);

    // A new request sees the new docs.
    let now = reader.search(&req).await.unwrap();
    assert!(now.hits.iter().any(|h| h.id.starts_with("late-")));

    // The switch reused the three open segments: a cold open reads three more suffixes.
    let fresh_before = counts(store);
    let fresh = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    assert_eq!(fresh.view().snapshot_id(), switched.snapshot_id());
    let cold = counts(store).since(&fresh_before);
    let saved = cold.requests(Kind::RangeGet) - switch.requests(Kind::RangeGet);
    assert_eq!(
        saved,
        3,
        "cold open: {}; switch: {}",
        describe(&cold),
        describe(&switch)
    );

    // Dropping the reader stops the follower.
    drop((reader, switched, old));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stopped = counts(store);
    tokio::time::sleep(Duration::from_millis(2_300)).await;
    assert_eq!(counts(store), stopped, "the follower kept reading");
}

/// A failed refresh keeps the old view and records the error.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_refresh_keeps_the_old_view() {
    let f = Fixture::build(&[50], None).await;
    let config = ReaderConfig {
        reload_secs: 1,
        ..ReaderConfig::default()
    };
    let reader = Arc::new(Reader::open(&f.index, config).await.unwrap());
    reader.follow();
    let snapshot = reader.view().snapshot_id();
    let late = write_segment(&f.index, vec![doc("late", 1)]).await;
    std::fs::remove_file(
        f.dir.path().join(
            late.file
                .file_path()
                .strip_prefix(&format!("file://{}/", f.dir.path().display()))
                .unwrap(),
        ),
    )
    .unwrap();
    SnapshotBuilder::new(&f.catalog, &f.index)
        .await
        .unwrap()
        .append(vec![late.file.clone()], &batch(2))
        .await
        .unwrap();
    let start = Instant::now();
    while reader.last_error().is_none() {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "no error recorded"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(reader.view().snapshot_id(), snapshot);
    let hits = reader.search(&SearchRequest::new("w1", 5)).await.unwrap();
    assert!(!hits.hits.is_empty());
}

/// The disk tier serves a second reader that has an empty memory tier.
#[tokio::test(flavor = "multi_thread")]
async fn the_disk_tier_serves_a_new_reader() {
    let f = Fixture::build(&[200, 200], None).await;
    let store = f.index.store();
    let cache_dir = TempDir::new().unwrap();
    let config = || ReaderConfig {
        cache: CacheConfig::with_disk(8 << 20, cache_dir.path(), 32 << 20),
        ..ReaderConfig::default()
    };
    let req = SearchRequest::new("w1 w2 w5", 10);

    let first_config = config();
    let first = Reader::open(&f.index, first_config.clone()).await.unwrap();
    let want = first.search(&req).await.unwrap();
    assert!(first.cache_stats().segments.misses > 0);
    assert_eq!(first.cache_stats().segments.disk_hits, 0);
    drop(first);
    first_config.cache.close().await.unwrap();

    let second_config = config();
    let second = Reader::open(&f.index, second_config.clone()).await.unwrap();
    let before = counts(store);
    let got = second.search(&req).await.unwrap();
    let delta = counts(store).since(&before);
    assert_eq!(scored(&got), scored(&want));
    assert_eq!(delta.total_requests(), 0, "{}", describe(&delta));
    assert_eq!(second.cache_stats().segments.misses, 0);
    assert!(second.cache_stats().segments.disk_hits > 0);
    drop(second);
    second_config.cache.close().await.unwrap();
}

/// Without a directory the same cache runs memory-only: a repeated query reads nothing and no
/// block comes from disk.
#[tokio::test(flavor = "multi_thread")]
async fn a_memory_only_cache_serves_a_repeated_query() {
    let f = Fixture::build(&[200, 200], None).await;
    let config = ReaderConfig {
        cache: CacheConfig::memory(8 << 20),
        ..ReaderConfig::default()
    };
    let reader = Reader::open(&f.index, config.clone()).await.unwrap();
    let req = SearchRequest::new("w1 w2 w5", 10);
    let (want, first) = reader.search_with_counts(&req).await.unwrap();
    assert!(first.total_requests() > 0);
    let (got, again) = reader.search_with_counts(&req).await.unwrap();
    // The new doc changes the corpus statistics, so scores move slightly; the hits do not.
    let ids = |r: &spock::query::search::SearchResult| {
        r.hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>()
    };
    assert_eq!(ids(&got), ids(&want));
    assert_eq!(again.total_requests(), 0, "{}", describe(&again));
    let stats = reader.cache_stats();
    assert!(stats.segments.memory_hits > 0 && stats.segments.misses > 0);
    assert_eq!(stats.segments.disk_hits, 0);
    assert_eq!(
        (
            stats.segments.dropped_writes_channel,
            stats.segments.dropped_writes_buffer
        ),
        (0, 0)
    );
    config.cache.close().await.unwrap();
}

fn bytes_of(c: &Counts) -> u64 {
    Kind::ALL.iter().map(|k| c.bytes(*k)).sum()
}

/// With the SSD tier a first query reads the same objects as without it (blocks fill on
/// miss), and a restarted reader opens an unchanged snapshot with the root GET alone and runs
/// the same query with no requests.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_opens_with_one_get_and_queries_with_none() {
    let f = wide_fixture().await;
    let query = SearchRequest::new("u59990 u59995 u100 title:u30000", 10);
    let (baseline, _) = Reader::open_with_counts(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let (expected, baseline_query) = baseline.search_with_counts(&query).await.unwrap();
    let disk = TempDir::new().unwrap();
    let cache = CacheConfig::with_disk(512 << 10, disk.path(), 32 << 20);
    let config = ReaderConfig {
        cache: cache.clone(),
        ..ReaderConfig::default()
    };
    let (reader, _) = Reader::open_with_counts(&f.index, config).await.unwrap();
    let (actual, cached_query) = reader.search_with_counts(&query).await.unwrap();
    assert_eq!(scored(&actual), scored(&expected));
    assert_eq!(actual.total, expected.total);
    assert!(baseline_query.total_requests() > 0);
    assert!(cached_query.total_requests() <= baseline_query.total_requests() + 1);

    drop(reader);
    cache.close().await.unwrap();
    drop(cache);
    let reopened_cache = CacheConfig::with_disk(512 << 10, disk.path(), 32 << 20);
    let config = ReaderConfig {
        cache: reopened_cache.clone(),
        ..ReaderConfig::default()
    };
    let (reader, reopened) = Reader::open_with_counts(&f.index, config).await.unwrap();
    let (actual, query) = reader.search_with_counts(&query).await.unwrap();
    assert_eq!(scored(&actual), scored(&expected));
    // Metadata, deletion vectors, segment heads and blocks survived the restart.
    assert_eq!(reopened.total_requests(), 1, "{}", describe(&reopened));
    assert_eq!(reopened.requests(Kind::Get), 1);
    assert_eq!(query.total_requests(), 0, "{}", describe(&query));
    drop(reader);
    reopened_cache.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn caches_follow_the_root_and_apply_each_snapshots_deletes() {
    let f = Fixture::build(&[200, 200], None).await;
    let store = f.index.store();
    let disk = TempDir::new().unwrap();
    let config = ReaderConfig {
        cache: CacheConfig::with_disk(8 << 20, disk.path(), 32 << 20),
        ..ReaderConfig::default()
    };
    let reader = Reader::open(&f.index, config.clone()).await.unwrap();
    let baseline = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let pinned = reader.view();
    let id = f.segs[0].doc_ids.keys().next().unwrap();
    assert!(pinned.get(id).await.unwrap().is_some());

    let before = counts(store);
    assert!(!reader.refresh().await.unwrap());
    let unchanged = counts(store).since(&before);
    assert_eq!(unchanged.total_requests(), 1);
    assert_eq!(unchanged.requests(Kind::Get), 1);

    let before = counts(store);
    let reopened = reader.view_at(pinned.snapshot_id().unwrap()).await.unwrap();
    let reopen = counts(store).since(&before);
    assert_eq!(reopened.num_docs(), pinned.num_docs());
    assert_eq!(reopen.total_requests(), 1);
    assert_eq!(reopen.rounds(), 1);

    let late = write_segment(&f.index, vec![doc("late", 0)]).await;
    let deletes = [(
        f.segs[0].file.file_path().to_string(),
        [u64::from(f.segs[0].doc_ids[id])].into_iter().collect(),
    )]
    .into_iter()
    .collect();
    SnapshotBuilder::new(&f.catalog, &f.index)
        .await
        .unwrap()
        .overwrite(vec![late.file], deletes, &batch(20))
        .await
        .unwrap();
    let before = counts(store);
    assert!(baseline.refresh().await.unwrap());
    let baseline_refresh = counts(store).since(&before);
    let before = counts(store);
    assert!(reader.refresh().await.unwrap());
    let cached_refresh = counts(store).since(&before);
    println!(
        "refresh: range reads {}, cached {}",
        describe(&baseline_refresh),
        describe(&cached_refresh)
    );
    // Both readers cache immutable metadata, so the new snapshot's objects are new to both:
    // the disk tier saves nothing on a first read.
    assert!(cached_refresh.total_requests() <= baseline_refresh.total_requests());
    assert_eq!(reader.view().snapshot_id(), baseline.view().snapshot_id());
    assert_ne!(reader.view().snapshot_id(), pinned.snapshot_id());
    assert!(reader.get(id).await.unwrap().is_none());
    assert!(reader.get("late-0").await.unwrap().is_some());
    assert!(pinned.get(id).await.unwrap().is_some());
    assert!(pinned.get("late-0").await.unwrap().is_none());
    drop((reader, reopened));
    config.cache.close().await.unwrap();
}

/// A new snapshot does not rewrite segments, so a refresh keeps every cached block and DV: the
/// refreshed reader fetches only the new snapshot's metadata and the new segment's head, and a
/// query that reads only old segments makes no request at all.
#[tokio::test(flavor = "multi_thread")]
async fn a_refresh_after_an_append_fetches_only_the_new_snapshots_objects() {
    let f = wide_fixture().await;
    let store = f.index.store();
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let query = SearchRequest::new(WIDE_QUERY, 10);
    let (want, _) = reader.search_with_counts(&query).await.unwrap();
    let before_stats = reader.cache_stats();

    let late = write_segment(&f.index, vec![doc("late", 0)]).await;
    SnapshotBuilder::new(&f.catalog, &f.index)
        .await
        .unwrap()
        .append(vec![late.file.clone()], &batch(10))
        .await
        .unwrap();
    let before = counts(store);
    assert!(reader.refresh().await.unwrap());
    let refresh = counts(store).since(&before);
    println!("refresh: {}", describe(&refresh));
    // One range GET: the new segment's head. The DVs and old heads come from the cache.
    assert_eq!(
        refresh.requests(Kind::RangeGet),
        1,
        "{}",
        describe(&refresh)
    );
    // The root, the new metadata file, its manifest list and the new manifest.
    assert!(refresh.requests(Kind::Get) <= 4, "{}", describe(&refresh));

    let (got, again) = reader.search_with_counts(&query).await.unwrap();
    // The new doc changes the corpus statistics, so scores move slightly; the hits do not.
    let ids = |r: &spock::query::search::SearchResult| {
        r.hits.iter().map(|h| h.id.clone()).collect::<Vec<_>>()
    };
    assert_eq!(ids(&got), ids(&want));
    assert_eq!(again.total_requests(), 0, "{}", describe(&again));
    let stats = reader.cache_stats();
    assert_eq!(stats.segments.misses - before_stats.segments.misses, 1);
    // Old metadata was read once and served from the metadata cache afterwards.
    assert!(stats.metadata.memory_hits > before_stats.metadata.memory_hits);
}

/// Done when: a round makes at most one GET per segment touched on a fresh view's first
/// query, and G2 holds (at most 20 GETs, 2 MiB, 3 rounds).
#[tokio::test(flavor = "multi_thread")]
async fn a_cold_query_makes_one_get_per_segment_file_per_round() {
    let f = wide_fixture().await;
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let segments = reader.view().segment_count() as u64;
    let req = SearchRequest::new("u59990 u59995 u100 title:u30000", 10);
    let (result, c) = reader.search_with_counts(&req).await.unwrap();
    println!("cold query: {}", describe(&c));
    assert!(!result.hits.is_empty());
    assert_eq!(c.rounds(), 3);
    // Each round reads a segment's runs with one GET when the gaps between them fit the
    // per-round budget (`COALESCE_EXTRA` or the bytes asked for). Without coalescing a round
    // makes a GET per term and segment.
    assert!(
        c.requests(Kind::RangeGet) <= segments * 3,
        "{} GETs for {segments} segments in {} rounds",
        c.requests(Kind::RangeGet),
        c.rounds()
    );
    assert!(c.total_requests() <= 20, "{}", describe(&c));
    assert!(bytes_of(&c) <= 2 << 20, "{}", describe(&c));
}

/// Done when: concurrent identical cold queries do not fetch a block twice.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_identical_cold_queries_do_not_double_fetch() {
    let f = wide_fixture().await;
    let store = f.index.store();
    let req = SearchRequest::new("u59990 u59995 u100 title:u30000", 10);

    let single = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let (want, one) = single.search_with_counts(&req).await.unwrap();

    let reader = Arc::new(
        Reader::open(&f.index, ReaderConfig::default())
            .await
            .unwrap(),
    );
    let before = counts(store);
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let (reader, req) = (reader.clone(), req.clone());
            tokio::spawn(async move { reader.search_with_counts(&req).await.unwrap() })
        })
        .collect();
    let mut sum = Counts::default();
    for t in tasks {
        let (got, c) = t.await.unwrap();
        assert_eq!(scored(&got), scored(&want));
        sum = add(&sum, &c);
    }
    let delta = counts(store).since(&before);
    println!(
        "one: {}; four at once: {}",
        describe(&one),
        describe(&delta)
    );
    // The four ran at once, so rounds may group runs and gap blocks differently, but wanted blocks
    // are fetched once: without dedupe the four would read about 4x one query's bytes.
    assert!(
        bytes_of(&delta) < 3 * bytes_of(&one),
        "{} vs {}",
        bytes_of(&delta),
        bytes_of(&one)
    );
    assert!(delta.requests(Kind::RangeGet) <= 2 * one.requests(Kind::RangeGet));
    assert_eq!(sum, delta);
}

fn add(a: &Counts, b: &Counts) -> Counts {
    Counts::sum([*a, *b])
}

/// Each open, query and get reports its own counts, also when they run at once; the counts of
/// the requests add up to the store-wide change.
#[tokio::test(flavor = "multi_thread")]
async fn per_request_counts_are_each_requests_own() {
    let f = wide_fixture().await;
    let store = f.index.store();
    let before_open = counts(store);
    let (reader, open) = Reader::open_with_counts(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    assert_eq!(open, counts(store).since(&before_open));
    assert_eq!(open.rounds(), 5);
    let reader = Arc::new(reader);

    // Warm one query, then run it again beside a cold one.
    let warm = SearchRequest::new("u59990 u100", 10);
    let cold = SearchRequest::new("u40000 u50001 u20007", 10);
    let (_, first) = reader.search_with_counts(&warm).await.unwrap();
    assert!(first.total_requests() > 0);

    let before_get = counts(store);
    let (hit, got) = reader.get_with_counts("x0-2000").await.unwrap();
    assert_eq!(hit.unwrap().id, "x0-2000");
    assert_eq!(got, counts(store).since(&before_get));
    assert!(
        got.total_requests() > 0 && got.rounds() <= 3,
        "{}",
        describe(&got)
    );

    let before = counts(store);
    let (a, b, g) = {
        let (r1, r2, r3) = (reader.clone(), reader.clone(), reader.clone());
        let a = tokio::spawn(async move { r1.search_with_counts(&warm).await.unwrap() });
        let b = tokio::spawn(async move { r2.search_with_counts(&cold).await.unwrap() });
        let g = tokio::spawn(async move { r3.get_with_counts("x2-3999").await.unwrap() });
        (a.await.unwrap(), b.await.unwrap(), g.await.unwrap())
    };
    let delta = counts(store).since(&before);
    let (warm_counts, cold_counts, get_counts) = (a.1, b.1, g.1);
    println!(
        "warm: {}; cold: {}; get: {}; store: {}",
        describe(&warm_counts),
        describe(&cold_counts),
        describe(&get_counts),
        describe(&delta)
    );
    assert_eq!(
        warm_counts,
        Counts::default(),
        "a cached query reads nothing"
    );
    assert!(cold_counts.total_requests() > 0 && cold_counts.rounds() > 0);
    assert_eq!(g.0.unwrap().id, "x2-3999");
    assert_eq!(Counts::sum([warm_counts, cold_counts, get_counts]), delta);
}

const WIDE_QUERY: &str = "u59990 u59995 u100 title:u30000";

/// Blocks reach the SSD tier as queries read them: a second reader process makes no query
/// requests, and its open reads only the root.
#[tokio::test(flavor = "multi_thread")]
async fn blocks_of_a_large_segment_serve_a_second_reader_process() {
    let f = wide_fixture().await;
    let disk = TempDir::new().unwrap();
    let query = SearchRequest::new(WIDE_QUERY, 10);
    let new_cache = || CacheConfig::with_disk(512 << 10, disk.path(), 32 << 20);
    let config = |cache: CacheConfig| ReaderConfig {
        cache,
        ..ReaderConfig::default()
    };

    let cache = new_cache();
    let (first, _) = Reader::open_with_counts(&f.index, config(cache.clone()))
        .await
        .unwrap();
    let (expected, cold) = first.search_with_counts(&query).await.unwrap();
    assert!(cold.total_requests() > 0);
    drop(first);
    cache.close().await.unwrap();
    drop(cache);

    let cache = new_cache();
    let (second, open) = Reader::open_with_counts(&f.index, config(cache.clone()))
        .await
        .unwrap();
    assert_eq!(open.total_requests(), 1, "{}", describe(&open));
    let (got, warm) = second.search_with_counts(&query).await.unwrap();
    assert_eq!(scored(&got), scored(&expected));
    assert_eq!(warm.total_requests(), 0, "{}", describe(&warm));
    assert_eq!(second.cache_stats().segments.misses, 0);
    let stats = second.cache_stats();
    assert!(stats.segments.disk_hits > 0);
    drop(second);
    cache.close().await.unwrap();
}

/// A block found on the disk tier moves to the memory tier: reading it again is a memory hit.
#[tokio::test(flavor = "multi_thread")]
async fn a_disk_hit_is_promoted_to_memory() {
    let f = wide_fixture().await;
    let disk = TempDir::new().unwrap();
    let query = SearchRequest::new(WIDE_QUERY, 10);
    let new_cache = || CacheConfig::with_disk(512 << 10, disk.path(), 32 << 20);
    let config = |cache: CacheConfig| ReaderConfig {
        cache,
        ..ReaderConfig::default()
    };

    let cache = new_cache();
    let first = Reader::open(&f.index, config(cache.clone())).await.unwrap();
    first.search(&query).await.unwrap();
    drop(first);
    cache.close().await.unwrap();
    drop(cache);

    let cache = new_cache();
    let reader = Reader::open(&f.index, config(cache.clone())).await.unwrap();
    reader.search(&query).await.unwrap();
    let after_first = reader.cache_stats();
    assert!(after_first.segments.disk_hits > 0);
    reader.search(&query).await.unwrap();
    let after_second = reader.cache_stats();
    assert_eq!(
        after_second.segments.disk_hits,
        after_first.segments.disk_hits
    );
    assert!(after_second.segments.memory_hits > after_first.segments.memory_hits);
    assert_eq!(after_second.segments.misses, 0);
    drop(reader);
    cache.close().await.unwrap();
}

/// Micro-measurement: a ~2.4 MB segment suffix read through the block cache, from an empty and
/// from a populated Foyer, as one read (blocks looked up together) and as one block at a time
/// (what a sequential loop would cost). Run with
/// `cargo test --release --test all suffix_read_time -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn suffix_read_time() {
    use spock::cache::{BLOCK, BlockCache};
    let size: u64 = 3 << 20;
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("obj"), vec![7u8; size as usize]).unwrap();
    let store = Store::open(&format!("file://{}", dir.path().display())).unwrap();
    let url: Arc<str> = Arc::from(store.url_of("obj"));
    let range = size - 2_390_000..size;
    for sequential in [false, true] {
        let disk = TempDir::new().unwrap();
        for pass in ["empty foyer", "populated foyer"] {
            let cache = CacheConfig::with_disk(64 << 20, disk.path(), 1 << 30);
            let blocks = BlockCache::new(cache.open().await.unwrap());
            let t = std::time::Instant::now();
            if sequential {
                let mut at = range.start;
                while at < range.end {
                    let to = (at / BLOCK * BLOCK + BLOCK).min(range.end);
                    blocks
                        .read(&store, &url, "obj", size, at..to)
                        .await
                        .unwrap();
                    at = to;
                }
            } else {
                blocks
                    .read(&store, &url, "obj", size, range.clone())
                    .await
                    .unwrap();
            }
            println!(
                "{pass}, {}: {:?}",
                if sequential {
                    "block by block"
                } else {
                    "one read"
                },
                t.elapsed()
            );
            cache.close().await.unwrap();
            drop(blocks);
        }
    }
}

/// The timestamp fast column is loaded in the warm phase: a range query over it (and a
/// sorted/docvalue request that shares the column) makes zero store requests in the sync
/// collect step, counts its warm rounds, and a repeat makes no request at all.
#[tokio::test(flavor = "multi_thread")]
async fn timestamp_fast_column_warms_before_sync_and_repeats_read_nothing() {
    let make = |prefix: &str, n: usize| -> Vec<Doc> {
        let base: usize = if prefix == "s0" { 0 } else { 100_000 };
        (0..n)
            .map(|i| {
                let words: Vec<String> =
                    (0..20).map(|j| format!("u{}", base + i * 20 + j)).collect();
                Doc {
                    id: format!("{prefix}-{i}"),
                    title: words[..3].join(" "),
                    body: words.join(" "),
                    url: None,
                    fields: Default::default(),
                    timestamp: Some(TS_BASE_MS + (i as i64) * 1_000 + (i as i64 * 37) % 1_000),
                }
            })
            .collect()
    };
    let f = TsFixture::build_with(&[1_200, 900], Some(29), make).await;

    // Direct warm/collect over a timestamp range: range-only warm is one fast-file round.
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let view = reader.view();
    let s = view.searcher().unwrap();
    let req = Request::parse(&json!({
        "query": {"range": {"@timestamp": {
            "format": "epoch_millis",
            "gte": TS_BASE_MS,
            "lte": TS_BASE_MS + 2_000_000
        }}},
        "size": 10
    }))
    .unwrap();
    let before = counts(f.index.store());
    let warmed = s.warm(req.query.translate(s).unwrap(), 10).await.unwrap();
    let warm = counts(f.index.store()).since(&before);
    assert_eq!(warm.rounds(), 1, "{}", describe(&warm));
    assert!(warm.total_requests() > 0, "{}", describe(&warm));
    let before_sync = counts(f.index.store());
    let collected = warmed.collect().await.unwrap();
    let sync = counts(f.index.store()).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "the sync step read: {}",
        describe(&sync)
    );
    assert_eq!(sync.rounds(), 0);
    let result = warmed.hits_page(collected, 0, 10).await.unwrap();
    assert_eq!(result.hits.len(), 10);

    // The full Grafana-shaped path on a fresh reader: term lookups, postings+fast file, docs.
    let full = Request::parse(&json!({
        "query": {"bool": {"filter": [
            {"range": {"@timestamp": {
                "format": "epoch_millis",
                "gte": TS_BASE_MS,
                "lte": TS_BASE_MS + 2_000_000
            }}},
            {"query_string": {
                "analyze_wildcard": true,
                "query": "title:u117960 AND body:u117979"
            }}
        ]}},
        "sort": [{"@timestamp": {"order": "desc", "unmapped_type": "boolean"}}],
        "docvalue_fields": ["@timestamp"],
        "fields": [{"field": "@timestamp", "format": "strict_date_optional_time_nanos"}],
        "size": 10
    }))
    .unwrap();
    let cold = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let (resp, c) = cold.search_dsl_with_counts(&full).await.unwrap();
    assert_eq!(resp.hits.total.value, 1);
    assert_eq!(ids_cold(&resp), ["s1-898"]);
    assert!(resp.hits.hits[0].fields.is_some());
    assert!(resp.hits.hits[0].sort.is_some());
    assert_eq!(resp.hits.max_score, None);
    assert!(c.total_requests() > 0, "{}", describe(&c));
    // The cold path takes at most the three search rounds: warm term lookup, the
    // postings/fast-column round, and the stored-doc round (some may be coalesced).
    assert!((2..=3).contains(&c.rounds()), "{}", describe(&c));
    let (again, repeat) = cold.search_dsl_with_counts(&full).await.unwrap();
    assert_eq!(again.hits, resp.hits);
    assert_eq!(repeat.total_requests(), 0, "{}", describe(&repeat));
    assert_eq!(repeat.rounds(), 0);
}

/// A date histogram counts through the warmed timestamp fast column: a cold aggregation
/// request reads in its existing warm/postings rounds (no extra aggregation round), its sync
/// collection step makes zero store requests once warmed, and a warm repeat reads nothing.
#[tokio::test(flavor = "multi_thread")]
async fn date_histogram_counts_from_the_warmed_fast_column_and_sync_reads_nothing() {
    let make = |prefix: &str, n: usize| -> Vec<Doc> {
        let base: usize = if prefix == "s0" { 0 } else { 100_000 };
        (0..n)
            .map(|i| {
                let words: Vec<String> =
                    (0..20).map(|j| format!("u{}", base + i * 20 + j)).collect();
                Doc {
                    id: format!("{prefix}-{i}"),
                    title: words[..3].join(" "),
                    body: words.join(" "),
                    url: None,
                    fields: Default::default(),
                    timestamp: Some(TS_BASE_MS + (i as i64) * 1_000 + (i as i64 * 37) % 1_000),
                }
            })
            .collect()
    };
    let f = TsFixture::build_with(&[1_200, 900], Some(29), make).await;
    let req = Request::parse(&json!({
        "aggs": {"2": {"date_histogram": {
            "field": "@timestamp",
            "interval": "60s",
            "min_doc_count": 0,
            "extended_bounds": {"min": TS_BASE_MS, "max": TS_BASE_MS + 1_199_999},
            "format": "epoch_millis"
        }}},
        "query": {"bool": {"filter": [
            {"range": {"@timestamp": {
                "format": "epoch_millis",
                "gte": TS_BASE_MS,
                "lte": TS_BASE_MS + 2_000_000
            }}},
            {"query_string": {
                "analyze_wildcard": true,
                "query": "title:u117960 AND body:u117979"
            }}
        ]}},
        "size": 0
    }))
    .unwrap();
    let reader = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let view = reader.view();
    let s = view.searcher().unwrap();

    // Warm the same query (the timestamp range already brings the date fast column): the
    // aggregation needs no extra round of its own once the fast file is warmed.
    let before = counts(f.index.store());
    let _warmed = s.warm(req.query.translate(s).unwrap(), 1).await.unwrap();
    let warm = counts(f.index.store()).since(&before);
    assert_eq!(warm.rounds(), 2, "{}", describe(&warm));
    assert!(warm.total_requests() > 0, "{}", describe(&warm));

    // With that warm state, running the aggregation request makes no store request: the
    // re-warm is a cache hit and the sync collection step reads only the warmed column.
    let before_sync = counts(f.index.store());
    let (resp, executed) = view.search_dsl_with_counts(&req).await.unwrap();
    let sync = counts(f.index.store()).since(&before_sync);
    assert_eq!(
        sync.total_requests(),
        0,
        "the sync step read: {}",
        describe(&sync)
    );
    assert_eq!(sync.rounds(), 0);
    assert_eq!(executed.total_requests(), 0, "{}", describe(&executed));
    assert_eq!(resp.hits.total.value, 1);
    assert!(resp.hits.hits.is_empty());
    let buckets = &resp.aggregations.as_ref().unwrap()["2"].buckets;
    assert_eq!(buckets.len(), 20);
    let matched = buckets
        .iter()
        .find(|b| b.key == TS_BASE_MS + 840_000)
        .unwrap();
    assert_eq!(matched.doc_count, 1);
    assert_eq!(matched.key_as_string, (TS_BASE_MS + 840_000).to_string());
    assert_eq!(
        buckets.iter().filter(|b| b.doc_count > 0).count(),
        1,
        "{buckets:?}"
    );

    // A warm repeat returns the same buckets and reads nothing.
    let (again, repeat) = view.search_dsl_with_counts(&req).await.unwrap();
    assert_eq!(again.aggregations, resp.aggregations);
    assert_eq!(repeat.total_requests(), 0, "{}", describe(&repeat));
    assert_eq!(repeat.rounds(), 0);

    // A fresh cold reader takes the existing two warm/postings rounds (no stored-doc round
    // for size 0), then a repeat is zero.
    let cold = Reader::open(&f.index, ReaderConfig::default())
        .await
        .unwrap();
    let (cold_resp, c) = cold.search_dsl_with_counts(&req).await.unwrap();
    assert_eq!(cold_resp.aggregations, resp.aggregations);
    assert_eq!(cold_resp.hits.total.value, resp.hits.total.value);
    assert!(c.total_requests() > 0, "{}", describe(&c));
    assert_eq!(c.rounds(), 2, "{}", describe(&c));
    let (_, cold_repeat) = cold.search_dsl_with_counts(&req).await.unwrap();
    assert_eq!(
        cold_repeat.total_requests(),
        0,
        "{}",
        describe(&cold_repeat)
    );
    assert_eq!(cold_repeat.rounds(), 0);
}

fn ids_cold(r: &spock::query::opensearch::Response) -> Vec<String> {
    r.hits.hits.iter().map(|h| h.id.clone()).collect()
}
