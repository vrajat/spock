# Segment and Iceberg SSD cache

## Product requirements

Spock readers issue more object-store requests as a query touches more segments. Measure whether a bounded SSD tier under the block cache lowers that cost for a long-running reader, including when writes publish snapshots. Measure restart separately. A populated SSD should let a new reader open an unchanged snapshot with one root GET, provided all referenced objects are still cached, and answer a repeated query with no GETs.

- Keep the cache opt-in and bounded. Evaluate the bytes and time it takes to populate, alongside GET savings and latency.
- Preserve identical search results across cache settings. A refresh must pick up committed updates and deletes. A pinned view must keep its original snapshot.
- Compare the same corpus and query sequence with a RAM-only reader and a reader with the SSD tier, at several starting segment counts. Run read-only and with writes committed between queries. Measure open, refresh, and query separately.

## Technical design

Foyer is the bounded disk tier under the reader's block cache. A read goes to the RAM block cache first, then Foyer, then the object store, and a miss in both tiers is a store GET. The same order applies to segment blocks, to the head of each segment (meta, hotcache and footer), to deletion vectors and to immutable Iceberg metadata.

The unit for segments is the block cache's 16 KiB block, keyed by object URL, object size and block number. A block fetched from the store, including the gap blocks of a coalesced range read, is written to Foyer. A block found in Foyer is copied into the RAM LRU, so the next read of it does no Foyer lookup. `CacheStats` counts these as `ssd_hits`, split into `ssd_memory_hits` (served by Foyer's own memory tier) and `ssd_disk_hits`. Block fetch coalescing and in-flight deduplication are unchanged. Segments of any size benefit, because blocks fill as queries read them, and a block that Foyer evicts is fetched again on its next miss. There is no whole-segment prefetch: a refresh adds only the blocks that queries read. `disk_cache` (a directory of block files) and `segment_cache` are two choices for the same tier, and setting both is an error at `Reader::open` and at the command line.

A segment head is read through the block cache with the usual suffix read (`first_read` bytes, or the suffix start the manifest records). After a restart those blocks are in Foyer, so an unchanged snapshot opens with one root GET. Without the SSD tier the head is one suffix GET straight from the store.

Foyer also stores immutable Iceberg metadata (metadata files, manifest lists and manifests) and deletion vectors as 64 KiB chunks behind a length record. An optional per-reader Moka tier holds Iceberg metadata in RAM.

Foyer assigns a sequence number to each insert and, on restart, stops reading a disk block at the first entry whose number goes down. Concurrent inserts can reach its write queue out of order, so `SegmentCache` serializes them. The test `concurrent_block_writes_survive_a_restart` covers this. Foyer is pinned to an exact version for the same reason.

`SegmentCache::open` scans every Foyer disk block on start, at about 80 ms per GiB with 1 MiB blocks, so a 4 GiB cache cost 190 to 335 ms to open. The block size therefore grows with the disk, to about 256 blocks (1 to 16 MiB). Recovery concurrency made no difference. The `max_object_bytes` argument of `open` is ignored and kept for existing callers.

The mutable Iceberg root pointer is fetched from object storage. Its metadata location identifies the snapshot to open. Each immutable file can be reused by identity, and each deletion vector is keyed by file location and byte range. After a commit, the reader follows the new root and fetches missing objects. In-flight requests keep their original view. Old entries can be evicted by Foyer as space is needed.

| Benchmark | What to record |
|---|---|
| First open and restart | Latency, GETs and bytes for empty and populated SSD. Reopen after an intervening write to check snapshot selection. |
| Serving on an open reader | Query p50/p95, GETs and bytes. Account for the ordinary RAM block cache warming on repeated queries. |
| Refresh while serving | Partition changed and unchanged snapshots. Record latency and GETs per refresh, plus final segment count. |
| Correctness | Compare full search results for both readers. Check updated and deleted documents in the new view and in a pinned older view. |

Implementation entry points are the [Foyer cache](../../src/index/segment_cache.rs), [Iceberg FileIO](../../src/storage/iceberg_io.rs), [snapshot reader](../../src/reader.rs) and [paired benchmark](../../src/bench/live.rs).
