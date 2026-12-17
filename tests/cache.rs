//! The block cache over a real local store: block splitting, coalescing, eviction and disk.

use std::sync::Arc;

use spock::index::cache::{BLOCK, BlockCache};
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
