//! The block fetcher over a real local store: block splitting, coalescing, eviction and disk.

use std::path::Path;
use std::sync::Arc;

use spock::index::CacheConfig;
use spock::index::cache::{BLOCK, BlockCache, COALESCE_EXTRA, plan_runs};
use spock::storage::{Kind, Store};
use tempfile::TempDir;

const KEY: &str = "obj";

/// A store with one object of `blocks` blocks and a tail, where byte `i` is `i % 251`.
fn store_with_object(dir: &TempDir, size: u64) -> Store {
    let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
    std::fs::write(dir.path().join(KEY), data).unwrap();
    Store::open(&format!("file://{}", dir.path().display())).unwrap()
}

fn expected(range: std::ops::Range<u64>) -> Vec<u8> {
    range.map(|i| (i % 251) as u8).collect()
}

fn range_gets(store: &Store) -> u64 {
    store.counters().snapshot().requests(Kind::RangeGet)
}

/// A cache of `memory` bytes, with a 32 MiB disk tier in `disk` if given. Close the config's
/// cache before another one opens the same directory.
async fn cache_with(memory: usize, disk: Option<&Path>) -> (CacheConfig, Arc<BlockCache>) {
    let config = match disk {
        Some(dir) => CacheConfig::with_disk(memory, dir, 32 << 20),
        None => CacheConfig::memory(memory),
    };
    let cache = BlockCache::new(config.open().await.unwrap());
    (config, cache)
}

#[tokio::test]
async fn reads_split_into_blocks_and_coalesce_misses() {
    let dir = TempDir::new().unwrap();
    let size = 5 * BLOCK + 123;
    let store = store_with_object(&dir, size);
    let (_config, cache) = cache_with(64 << 20, None).await;
    let url: Arc<str> = Arc::from(store.url_of(KEY));

    // A read across three blocks is one range GET; the bytes are right.
    let r = BLOCK - 10..2 * BLOCK + 10;
    let got = cache
        .read(&store, &url, KEY, size, r.clone())
        .await
        .unwrap();
    assert_eq!(got.as_slice(), expected(r.clone()));
    assert_eq!(range_gets(&store), 1);
    assert_eq!(
        cache.get(&url, size, r.clone()).unwrap().as_slice(),
        expected(r)
    );

    // Blocks 0..=2 are cached; reading 1..=4 fetches only 3..=4, in one GET.
    let r = BLOCK + 5..5 * BLOCK;
    let got = cache
        .read(&store, &url, KEY, size, r.clone())
        .await
        .unwrap();
    assert_eq!(got.as_slice(), expected(r));
    assert_eq!(range_gets(&store), 2);

    // The short last block is read to the end of the object, and a read past it is an error.
    let r = 5 * BLOCK + 100..size;
    let got = cache
        .read(&store, &url, KEY, size, r.clone())
        .await
        .unwrap();
    assert_eq!(got.as_slice(), expected(r));
    assert!(
        cache
            .read(&store, &url, KEY, size, size - 1..size + 1)
            .await
            .is_err()
    );
    assert!(cache.get(&url, size, size - 1..size + 1).is_none());

    // Everything is cached now: no more GETs.
    let before = range_gets(&store);
    for r in [0..size, 7..9, BLOCK - 1..BLOCK + 1] {
        let got = cache
            .read(&store, &url, KEY, size, r.clone())
            .await
            .unwrap();
        assert_eq!(got.as_slice(), expected(r));
    }
    assert_eq!(range_gets(&store), before);
}

#[tokio::test]
async fn the_memory_budget_evicts_the_least_recently_used_block() {
    let dir = TempDir::new().unwrap();
    let size = 6 * BLOCK;
    let store = store_with_object(&dir, size);
    // Foyer weighs an entry as its key plus its value: room for two blocks and their keys.
    let budget = 2 * BLOCK as usize + 1024;
    let (_config, cache) = cache_with(budget, None).await;
    let url: Arc<str> = Arc::from(store.url_of(KEY));
    let block = |i: u64| i * BLOCK..(i + 1) * BLOCK;

    for i in 0..3 {
        cache.read(&store, &url, KEY, size, block(i)).await.unwrap();
    }
    assert!(cache.memory_bytes() <= budget);
    // Blocks 1 and 2 stay; block 0 was evicted.
    assert!(cache.get(&url, size, block(0)).is_none());
    assert!(cache.get(&url, size, block(1)).is_some());
    cache.read(&store, &url, KEY, size, block(3)).await.unwrap();
    // Block 1 was just used, so block 2 goes when block 3 arrives.
    assert!(cache.get(&url, size, block(2)).is_none());
    assert!(cache.get(&url, size, block(1)).is_some());
    assert!(cache.get(&url, size, block(3)).is_some());
    assert!(cache.memory_bytes() <= budget);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_disk_tier_survives_a_new_cache() {
    let dir = TempDir::new().unwrap();
    let disk = TempDir::new().unwrap();
    let size = 3 * BLOCK;
    let store = store_with_object(&dir, size);
    let url: Arc<str> = Arc::from(store.url_of(KEY));

    let (config, first) = cache_with(8 << 20, Some(disk.path())).await;
    first.read(&store, &url, KEY, size, 0..size).await.unwrap();
    assert_eq!(first.stats().segments.misses, 3);
    config.close().await.unwrap();

    let before = range_gets(&store);
    let (config, second) = cache_with(8 << 20, Some(disk.path())).await;
    let got = second
        .read(&store, &url, KEY, size, 10..size - 10)
        .await
        .unwrap();
    assert_eq!(got.as_slice(), expected(10..size - 10));
    assert_eq!(range_gets(&store), before);
    assert_eq!(second.stats().segments.disk_hits, 3);
    assert_eq!(second.stats().segments.misses, 0);

    config.close().await.unwrap();
}

/// Reads issued together merge while their gaps fit the extra-bytes budget, so a round makes one
/// GET per run; a block that two reads want is fetched once.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_reads_merge_across_small_gaps_and_share_blocks() {
    merge_across_small_gaps(false).await;
    merge_across_small_gaps(true).await;
}

async fn merge_across_small_gaps(disk: bool) {
    let dir = TempDir::new().unwrap();
    let disk_dir = TempDir::new().unwrap();
    let gap = COALESCE_EXTRA / BLOCK;
    let (a, b, c) = (1, 1 + 1 + gap, 1 + 1 + gap + 1 + gap + 1);
    let size = (c + 3) * BLOCK;
    let store = store_with_object(&dir, size);
    let (_config, cache) = cache_with(64 << 20, disk.then(|| disk_dir.path())).await;
    let url: Arc<str> = Arc::from(store.url_of(KEY));
    let block = |i: u64| i * BLOCK + 3..i * BLOCK + 9;

    // `a` and `b` are `gap` blocks apart: one GET. `c` is one block further: its own GET,
    // wanted twice.
    let reads = [a, b, c, c].map(|i| {
        let (cache, store, url) = (cache.clone(), store.clone(), url.clone());
        async move { cache.read(&store, &url, KEY, size, block(i)).await.unwrap() }
    });
    let got = futures::future::join_all(reads).await;
    for (g, i) in got.iter().zip([a, b, c, c]) {
        assert_eq!(g.as_slice(), expected(block(i)));
    }
    assert_eq!(range_gets(&store), 2);
    let bytes = store.counters().snapshot().bytes(Kind::RangeGet);
    assert_eq!(bytes, (b - a + 1 + 1) * BLOCK);
    // The gap blocks were paid for, so they are cached.
    assert!(cache.get(&url, size, block(a + 1)).is_some());

    // Sequential reads do not wait for each other: each is its own GET.
    let before = range_gets(&store);
    cache.read(&store, &url, KEY, size, block(0)).await.unwrap();
    cache
        .read(&store, &url, KEY, size, block(c + 2))
        .await
        .unwrap();
    assert_eq!(range_gets(&store), before + 2);
}

/// Runs join across the smallest gaps first within `max(COALESCE_EXTRA, wanted bytes)`;
/// adjacent blocks always join; a gap over the budget splits.
#[test]
fn plan_runs_joins_within_the_gap_budget_and_splits_at_the_largest_gaps() {
    let extra = COALESCE_EXTRA / BLOCK;
    assert!(plan_runs(&[]).is_empty());
    assert_eq!(plan_runs(&[7]), vec![0..1]);
    assert_eq!(plan_runs(&[3, 4, 5]), vec![0..3]);
    // Gaps of 100 blocks (1.6 MiB) are far over the budget.
    assert_eq!(plan_runs(&[0, 101, 202]), vec![0..1, 1..2, 2..3]);
    // Scattered blocks whose gaps total the budget share one GET ...
    assert_eq!(plan_runs(&[0, 1 + extra / 2, 2 + extra]), vec![0..3]);
    // ... one block over splits at the largest gap.
    assert_eq!(plan_runs(&[0, 1 + extra / 2, 3 + extra]), vec![0..2, 2..3]);
    // The budget grows with the bytes asked for: 40 adjacent-pair blocks buy a larger gap.
    let mut ids: Vec<u64> = (0..40).collect();
    ids.push(40 + extra + 8);
    assert_eq!(plan_runs(&ids), vec![0..41]);
}

/// A read that is polled once and then parked (neither polled nor dropped) has registered
/// blocks that other reads wait on; the timer flush fetches them, so those reads finish.
#[tokio::test(flavor = "multi_thread")]
async fn a_parked_read_cannot_stall_another() {
    parked_read(false).await;
    parked_read(true).await;
}

async fn parked_read(disk: bool) {
    let dir = TempDir::new().unwrap();
    let disk_dir = TempDir::new().unwrap();
    let size = 4 * BLOCK;
    let store = store_with_object(&dir, size);
    let (_config, cache) = cache_with(64 << 20, disk.then(|| disk_dir.path())).await;
    let url: Arc<str> = Arc::from(store.url_of(KEY));

    let r = BLOCK / 2..2 * BLOCK;
    let mut parked = Box::pin(cache.read(&store, &url, KEY, size, r.clone()));
    assert!(futures::poll!(parked.as_mut()).is_pending());

    // The second read waits on the blocks the first registered.
    let got = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        cache.read(&store, &url, KEY, size, r.clone()),
    )
    .await
    .expect("the parked read stalled the second one")
    .unwrap();
    assert_eq!(got.as_slice(), expected(r.clone()));
    assert_eq!(range_gets(&store), 1);

    // The parked read itself still completes if it is polled again.
    assert_eq!(parked.await.unwrap().as_slice(), expected(r));
}

/// 32 reads of distinct blocks of one cold object, issued together: one GET, with or without a
/// disk tier, on any runtime flavour. A second cache over the same disk directory needs none.
async fn round_of_distinct_blocks() {
    const N: u64 = 40;
    let dir = TempDir::new().unwrap();
    let disk = TempDir::new().unwrap();
    let size = N * BLOCK;
    let store = store_with_object(&dir, size);
    let url: Arc<str> = Arc::from(store.url_of(KEY));
    let block = |i: u64| i * BLOCK + 3..i * BLOCK + 9;

    for iteration in 0..20 {
        let _ = std::fs::remove_dir_all(disk.path());
        let (config, cache) = cache_with(64 << 20, Some(disk.path())).await;
        let before = range_gets(&store);
        let reads = (0..32).map(|i| {
            let (cache, store, url) = (cache.clone(), store.clone(), url.clone());
            async move { cache.read(&store, &url, KEY, size, block(i)).await.unwrap() }
        });
        let got = futures::future::join_all(reads).await;
        for (i, g) in got.iter().enumerate() {
            assert_eq!(g.as_slice(), expected(block(i as u64)));
        }
        assert_eq!(range_gets(&store), before + 1, "iteration {iteration}");

        // A second cache over the same directory serves the same round from disk.
        config.close().await.unwrap();
        let (config, second) = cache_with(64 << 20, Some(disk.path())).await;
        let before = range_gets(&store);
        let reads = (0..32).map(|i| {
            let (cache, store, url) = (second.clone(), store.clone(), url.clone());
            async move { cache.read(&store, &url, KEY, size, block(i)).await.unwrap() }
        });
        let got = futures::future::join_all(reads).await;
        for (i, g) in got.iter().enumerate() {
            assert_eq!(g.as_slice(), expected(block(i as u64)));
        }
        assert_eq!(range_gets(&store), before, "iteration {iteration}");
        assert_eq!(second.stats().segments.misses, 0);
        config.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_round_with_a_disk_tier_is_one_get_on_a_multi_thread_runtime() {
    round_of_distinct_blocks().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_round_with_a_disk_tier_is_one_get_on_a_current_thread_runtime() {
    round_of_distinct_blocks().await;
}

/// A cache dropped without `close` leaves a directory that reopens: every block
/// read returns the right bytes, from disk if it was written and from the store if not.
#[test]
fn a_directory_reopens_after_a_cache_is_dropped_without_close() {
    let dir = TempDir::new().unwrap();
    let disk = TempDir::new().unwrap();
    let size = 40 * BLOCK + 77;
    let store = store_with_object(&dir, size);
    let url: Arc<str> = Arc::from(store.url_of(KEY));
    let block = |i: u64| i * BLOCK..((i + 1) * BLOCK).min(size);

    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .unwrap()
    };

    // Dropping the writer runtime stops fetch tasks that can still hold the directory lock.
    runtime().block_on(async {
        let (_config, cache) = cache_with(256 << 10, Some(disk.path())).await;
        for i in 0..=40 {
            cache.read(&store, &url, KEY, size, block(i)).await.unwrap();
        }
    });

    runtime().block_on(async {
        let (config, cache) = cache_with(256 << 10, Some(disk.path())).await;
        for i in 0..=40 {
            let got = cache.read(&store, &url, KEY, size, block(i)).await.unwrap();
            assert_eq!(got.as_slice(), expected(block(i)), "block {i}");
        }
        let stats = cache.stats().segments;
        assert_eq!(stats.memory_hits + stats.disk_hits + stats.misses, 41);
        config.close().await.unwrap();
    });
}

/// Each block of a read is counted once: hits where they hit, misses for the blocks the read
/// asked for that were not cached, and the blocks a coalesced GET added apart.
#[tokio::test(flavor = "multi_thread")]
async fn each_block_is_counted_once_and_gap_blocks_apart() {
    let dir = TempDir::new().unwrap();
    let size = 20 * BLOCK;
    let store = store_with_object(&dir, size);
    let (_config, cache) = cache_with(64 << 20, None).await;
    let url: Arc<str> = Arc::from(store.url_of(KEY));
    let block = |i: u64| i * BLOCK + 1..i * BLOCK + 5;

    // Blocks 2 and 5 wanted: one GET covers 2..=5, so 3 and 4 are gap blocks.
    let reads = [2, 5].map(|i| {
        let (cache, store, url) = (cache.clone(), store.clone(), url.clone());
        async move { cache.read(&store, &url, KEY, size, block(i)).await.unwrap() }
    });
    futures::future::join_all(reads).await;
    assert_eq!(range_gets(&store), 1);
    let s = cache.stats().segments;
    assert_eq!(
        (s.memory_hits, s.disk_hits, s.misses, s.gap_blocks),
        (0, 0, 2, 2)
    );

    // A read of blocks 3..=5 is three memory hits, however it is looked up.
    assert!(cache.get(&url, size, 3 * BLOCK..6 * BLOCK).is_some());
    cache
        .read(&store, &url, KEY, size, 3 * BLOCK..6 * BLOCK)
        .await
        .unwrap();
    let s = cache.stats().segments;
    assert_eq!((s.memory_hits, s.misses, s.gap_blocks), (6, 2, 2));
    // A failed sync lookup counts nothing; the read that follows counts each block once.
    assert!(cache.get(&url, size, 5 * BLOCK..8 * BLOCK).is_none());
    cache
        .read(&store, &url, KEY, size, 5 * BLOCK..8 * BLOCK)
        .await
        .unwrap();
    let s = cache.stats().segments;
    assert_eq!((s.memory_hits, s.misses, s.gap_blocks), (7, 4, 2));
}

#[cfg(feature = "server")]
mod retry {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::http::{HeaderMap, StatusCode, header};
    use axum::response::IntoResponse;
    use spock::storage::{RetryPolicy, StoreOptions};

    /// Serves the test object with range support; the first `fail_first` requests are 503s.
    async fn serve(data: Vec<u8>, fail_first: u64) -> (String, Arc<AtomicU64>) {
        let hits = Arc::new(AtomicU64::new(0));
        let seen = hits.clone();
        let data = Arc::new(data);
        let app = Router::new().fallback(move |headers: HeaderMap| {
            let (seen, data) = (seen.clone(), data.clone());
            async move {
                if seen.fetch_add(1, Ordering::SeqCst) < fail_first {
                    let body = "<Error><Code>SlowDown</Code></Error>";
                    return (StatusCode::SERVICE_UNAVAILABLE, body).into_response();
                }
                let range = headers
                    .get(header::RANGE)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.strip_prefix("bytes="))
                    .and_then(|v| v.split_once('-'))
                    .and_then(|(a, b)| Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?)));
                match range {
                    Some((from, to)) => {
                        let to = to.min(data.len() - 1);
                        let content_range = format!("bytes {from}-{to}/{}", data.len());
                        (
                            StatusCode::PARTIAL_CONTENT,
                            [(header::CONTENT_RANGE, content_range)],
                            data[from..=to].to_vec(),
                        )
                            .into_response()
                    }
                    None => data.to_vec().into_response(),
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), hits)
    }

    /// Two readers of one block while the store throttles: both get the right bytes, the block
    /// is fetched once, and the retries are counted once.
    #[tokio::test(flavor = "multi_thread")]
    async fn throttled_reads_of_one_block_share_one_fetch_and_its_retries() {
        let size = 4 * BLOCK + 9;
        let data: Vec<u8> = (0..size).map(|i| (i % 251) as u8).collect();
        let (endpoint, hits) = serve(data, 2).await;
        let store = Store::open_with(
            "s3://bucket/prefix",
            &StoreOptions {
                retry: RetryPolicy {
                    max_attempts: 5,
                    base_delay: Duration::from_millis(1),
                    max_delay: Duration::from_millis(10),
                },
                s3_endpoint: Some(endpoint),
                s3_credentials: Some(("key".into(), "secret".into())),
            },
        )
        .unwrap();
        let (_config, cache) = cache_with(8 << 20, None).await;
        let url: Arc<str> = Arc::from(store.url_of(KEY));
        let r = BLOCK + 5..BLOCK + 50;
        let reads = [0, 1].map(|_| {
            let (cache, store, url, r) = (cache.clone(), store.clone(), url.clone(), r.clone());
            async move { cache.read(&store, &url, KEY, size, r).await.unwrap() }
        });
        for got in futures::future::join_all(reads).await {
            assert_eq!(got.as_slice(), expected(r.clone()));
        }
        assert_eq!(
            hits.load(Ordering::SeqCst),
            3,
            "two throttled attempts, one success"
        );
        let counts = store.counters().snapshot();
        assert_eq!(counts.requests(Kind::RangeGet), 3);
        assert_eq!(counts.retries(), 2);
        let s = cache.stats().segments;
        assert_eq!(
            (s.misses, s.gap_blocks),
            (2, 0),
            "both readers missed; one GET"
        );
    }
}
