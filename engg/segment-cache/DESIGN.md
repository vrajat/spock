# Segment and Iceberg SSD cache

## Product requirements

Spock readers issue more object-store requests as a query touches more segments. Measure whether whole-segment caching lowers that cost for a long-running reader, including when writes publish snapshots. Measure restart separately. A populated SSD should let a new reader open an unchanged snapshot with one root GET, provided all referenced objects are still cached.

- Keep the cache opt-in and bounded. Evaluate the extra bytes and time it takes to populate, alongside GET savings and latency.
- Preserve identical search results across cache settings. A refresh must pick up committed updates and deletes. A pinned view must keep its original snapshot.
- Compare the same corpus and query sequence with 1, 4, and 8 starting segments. Run read-only and commit after every 10 or 2 queries. Measure open, refresh, and query separately.

## Technical design

Foyer is the bounded disk tier under the reader's block cache. A segment read goes to the RAM block cache first, then Foyer, then the object store. The unit is the block cache's 16 KiB block, keyed by object URL, object size and block number. A block fetched from the store, including the gap blocks of a coalesced range read, is written to Foyer. A block found in Foyer is copied into the RAM LRU, so the next read of it does no Foyer lookup (`CacheStats::ssd_hits` counts these). Block fetch coalescing and in-flight deduplication are unchanged. Segments of any size benefit, because blocks fill as queries read them, and a block that Foyer evicts is fetched again on its next miss. `disk_cache` (a directory of block files) and `segment_cache` are two choices for the same tier, and setting both is an error at `Reader::open`.

A segment of at most `max_object_bytes` is also fetched whole when it is opened, which costs one GET in place of the suffix read. The reader builds the segment head from those bytes in memory and installs the blocks into the RAM cache and Foyer. Disk writes finish in the background, and `SegmentCache::close` flushes them. One open prefetches at most a quarter of the disk budget, so a refresh cannot push out most of the blocks that the current view reads. Segments above that cap, or above `max_object_bytes`, fill by block.

Foyer also stores immutable Iceberg metadata, manifest lists, manifests, deletion vectors and each segment's suffix (meta, hotcache and footer) for segments of any size. A cached suffix lets a restart open an unchanged snapshot with one root GET. If a suffix is missing or too short, the reader first tries to build the head from blocks that memory or Foyer already hold, and only then reads the object store. An optional per-reader Moka tier holds Iceberg metadata in RAM.

Foyer assigns a sequence number to each insert and, on restart, stops reading a disk block at the first entry whose number goes down. Concurrent inserts can reach its write queue out of order, so `SegmentCache` serializes them.

The mutable Iceberg root pointer is fetched from object storage. Its metadata location identifies the snapshot to open. Each immutable file can be reused by identity, and each deletion vector is keyed by file location and byte range. After a commit, the reader follows the new root and fetches missing objects. In-flight requests keep their original view. Old entries can be evicted by Foyer as space is needed.

| Benchmark | What to record |
|---|---|
| First open and restart | Latency, GETs and bytes for empty and populated SSD. Reopen after an intervening write to check snapshot selection. |
| Serving on an open reader | Query p50/p95, GETs and bytes. Account for the ordinary RAM block cache warming on repeated queries. |
| Refresh while serving | Partition changed and unchanged snapshots. Record latency and GETs per refresh, plus final segment count. |
| Correctness | Compare full search results for both readers. Check updated and deleted documents in the new view and in a pinned older view. |

Implementation entry points are the [Foyer cache](../../src/index/segment_cache.rs), [Iceberg FileIO](../../src/storage/iceberg_io.rs), [snapshot reader](../../src/reader.rs) and [paired benchmark](../../src/bench/live.rs).
