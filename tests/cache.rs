//! The block cache over a real local store: block splitting, coalescing, eviction and disk.

use std::sync::Arc;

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

#[tokio::test]
async fn reads_split_into_blocks_and_coalesce_misses() {
    let dir = TempDir::new().unwrap();
    let size = 5 * BLOCK + 123;
    let store = store_with_object(&dir, size);
    let cache = BlockCache::new(1 << 30, None).unwrap();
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
    let cache = BlockCache::new(2 * BLOCK as usize, None).unwrap();
    let url: Arc<str> = Arc::from(store.url_of(KEY));
    let block = |i: u64| i * BLOCK..(i + 1) * BLOCK;

    for i in 0..3 {
        cache.read(&store, &url, KEY, size, block(i)).await.unwrap();
    }
    assert!(cache.memory_bytes() <= 2 * BLOCK as usize);
    // Blocks 1 and 2 stay; block 0 was evicted.
    assert!(cache.get(&url, size, block(0)).is_none());
    assert!(cache.get(&url, size, block(1)).is_some());
    cache.read(&store, &url, KEY, size, block(3)).await.unwrap();
    // Block 1 was just used, so block 2 goes when block 3 arrives.
    assert!(cache.get(&url, size, block(2)).is_none());
    assert!(cache.get(&url, size, block(1)).is_some());
    assert!(cache.get(&url, size, block(3)).is_some());
    assert!(cache.memory_bytes() <= 2 * BLOCK as usize);
}

#[tokio::test]
async fn the_disk_tier_survives_a_new_cache() {
    let dir = TempDir::new().unwrap();
    let disk = TempDir::new().unwrap();
    let size = 3 * BLOCK;
    let store = store_with_object(&dir, size);
    let url: Arc<str> = Arc::from(store.url_of(KEY));

    let first = BlockCache::new(1 << 30, Some(disk.path().to_path_buf())).unwrap();
    first.read(&store, &url, KEY, size, 0..size).await.unwrap();
    assert_eq!(first.stats().fetched, 3);

    let before = range_gets(&store);
    let second = BlockCache::new(1 << 30, Some(disk.path().to_path_buf())).unwrap();
    let got = second
        .read(&store, &url, KEY, size, 10..size - 10)
        .await
        .unwrap();
    assert_eq!(got.as_slice(), expected(10..size - 10));
    assert_eq!(range_gets(&store), before);
    assert_eq!(second.stats().disk_hits, 3);
    assert_eq!(second.stats().fetched, 0);

    // A damaged block file is ignored and fetched again.
    for e in std::fs::read_dir(disk.path()).unwrap() {
        std::fs::write(e.unwrap().path(), b"short").unwrap();
    }
    let third = BlockCache::new(1 << 30, Some(disk.path().to_path_buf())).unwrap();
    let got = third.read(&store, &url, KEY, size, 0..size).await.unwrap();
    assert_eq!(got.as_slice(), expected(0..size));
    assert_eq!(third.stats().fetched, 3);
}

/// Reads issued together merge while their gaps fit the extra-bytes budget, so a round makes one
/// GET per run; a block that two reads want is fetched once.
#[tokio::test]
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
    let cache = BlockCache::new(1 << 30, disk.then(|| disk_dir.path().to_path_buf())).unwrap();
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
#[tokio::test]
async fn a_parked_read_cannot_stall_another() {
    parked_read(false).await;
    parked_read(true).await;
}

async fn parked_read(disk: bool) {
    let dir = TempDir::new().unwrap();
    let disk_dir = TempDir::new().unwrap();
    let size = 4 * BLOCK;
    let store = store_with_object(&dir, size);
    let cache = BlockCache::new(1 << 30, disk.then(|| disk_dir.path().to_path_buf())).unwrap();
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
        let cache = BlockCache::new(1 << 30, Some(disk.path().to_path_buf())).unwrap();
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
        let second = BlockCache::new(1 << 30, Some(disk.path().to_path_buf())).unwrap();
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
        assert_eq!(second.stats().fetched, 0);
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

/// Housekeeping removes the files of older layouts and leftover temp files, and nothing else.
#[test]
fn housekeeping_removes_only_stale_cache_files() {
    let dir = TempDir::new().unwrap();
    let current = format!("00000000000000ff-{BLOCK}-7.blk");
    let stale = [
        "00000000000000ff-7.blk".to_string(),
        "00000000000000ff-65536-7.blk".to_string(),
    ];
    let keep = [
        current.clone(),
        "notes.txt".to_string(),
        "short-7.blk".to_string(),
        // A recent temp file may belong to a write in progress.
        format!("00000000000000ff-{BLOCK}-7.tmp-abc"),
    ];
    for n in stale.iter().chain(&keep) {
        std::fs::write(dir.path().join(n), b"x").unwrap();
    }
    std::fs::create_dir(dir.path().join("00000000000000ff-9.blk.d")).unwrap();
    assert_eq!(BlockCache::housekeeping(dir.path()).unwrap(), stale.len());
    for n in &stale {
        assert!(!dir.path().join(n).exists(), "{n}");
    }
    for n in &keep {
        assert!(dir.path().join(n).exists(), "{n}");
    }
}
