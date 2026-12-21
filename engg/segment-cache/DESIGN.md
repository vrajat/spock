# Segment and Iceberg SSD cache

## Product requirements

Spock readers issue more object-store requests as a query touches more segments. Measure whether a bounded SSD tier under the memory cache lowers that cost for a long-running reader, including when writes publish snapshots. Measure restart separately. A populated SSD should let a new reader open an unchanged snapshot with one root GET, provided all referenced objects are still cached, and answer a repeated query with no GETs.

- Keep the cache opt-in and bounded. Evaluate the bytes and time it takes to populate, alongside GET savings and latency.
- Preserve identical search results across cache settings. A refresh must pick up committed updates and deletes. A pinned view must keep its original snapshot.
- Compare the same corpus and query sequence with a memory-only reader and a reader with the SSD tier, at several starting segment counts. Run read-only and with writes committed between queries. Measure open, refresh, and query separately.

## Technical design

Foyer is Spock's only cache, as it is in SlateDB. A process has two Foyer hybrid caches with independent budgets, because the data in them lives for different times. The segments cache holds segment blocks and deletion vectors, which live until a merge deletes the segment. The metadata cache holds Iceberg metadata files, manifest lists and manifests, which a later snapshot supersedes. A burst of metadata must never evict a segment block, so they do not share a budget. In each, the memory tier is the RAM cache and the disk tier is the SSD cache. Without a cache directory they run memory-only, so callers have one code path. With a directory they use its segments and metadata subdirectories, each with its own marker and block size. The block cache's own LRU, the file-per-block disk tier and the Moka metadata cache were removed.

`ReaderConfig::cache` holds the segments memory bytes and, optionally, a directory and a disk size, plus the metadata cache's own memory and disk sizes (defaults 32 MiB and 256 MiB). Clones of the config share one opened cache, so a server with several indexes opens Foyer once. `spock serve` takes `--cache-mib`, `--cache-dir`, `--cache-disk-mib`, `--cache-metadata-mib` and `--cache-metadata-disk-mib`.

`BlockCache` stays the fetcher in front of Foyer. A read looks in Foyer (memory, then disk), fetches what is missing with range GETs that are coalesced per round and deduplicated while in flight within one reader (the dedupe lives in each reader's `BlockCache`), and inserts the fetched blocks, gap blocks included, into Foyer. A block read from disk is promoted to memory by Foyer. The unit is a 16 KiB block keyed by object URL, object size and block number. Segments of any size benefit, because blocks fill as queries read them. There is no whole-segment prefetch.

A segment head (meta, hotcache and footer) is read through the block cache with the usual suffix read, so after a restart an unchanged snapshot opens with one root GET. Deletion vectors go to the segments cache and Iceberg metadata to the metadata cache, both as 64 KiB chunks behind a length record. Keys are the immutable object path plus block number, or the DV offset and length. A new snapshot does not rewrite segments, so refreshing a reader, pruning its open segments and dropping a view never remove cache entries; only Foyer's own eviction does. root.json is mutable and is never cached.

Sizing follows SlateDB's guide to Foyer. The disk is divided into about 256 blocks, clamped to 1 to 16 MiB, because opening scans every disk block (about 80 ms per GiB at 1 MiB). Four flushers write them. The buffer pool is at least 64 MiB and twice a block, and the submit queue holds four buffer pools. Inserts are written on insertion; what a crash loses is untested until a crash test exists.

A marker file in each cache subdirectory records the layout version, the block size and the capacity. If they differ from the running configuration, or the marker is missing, Foyer's files are wiped on open and the cache starts empty. The wipe is logged, so changing the block size or the capacity restarts the cache cold. A directory belongs to one process: Foyer writes one file per partition in it, which is why the scale and inflight warm modes copy a warmed directory per reader instead of hard-linking it.

Each disk-backed class allocates its Foyer buffer pool and its submit queue may hold up to four pools more, so a process uses up to `5 x pool` per class beyond the configured memory tiers: segments have a 64 MiB pool (320 MiB), metadata `max(2 x block, 16 MiB)` (80 MiB at the default 256 MiB disk). The metadata memory tier (default 32 MiB) is also outside `--cache-mib`. A memory-only cache has no pool or queue.

Foyer assigns a sequence number to each insert and, on restart, stops reading a disk block at the first entry whose number goes down. Concurrent inserts can reach its write queue out of order, so `SegmentCache` serializes them with a mutex. The test `concurrent_block_writes_survive_a_restart` covers this, and Foyer is pinned to an exact version for the same reason.

Foyer is built with an in-process mixtrics registry. `CacheStats` reports, for each class, memory hits, disk hits, misses (for segments, blocks fetched from the store) and writes Foyer dropped because its queue was full (`storage_queue_channel_overflow` and `storage_queue_buffer_overflow`). Dropped writes are counted for the whole shared cache. They should stay at zero; a non-zero count means the disk tier is not keeping up with the inserts and some blocks will be fetched again.

The mutable Iceberg root pointer is fetched from object storage. Its metadata location identifies the snapshot to open. Each immutable file can be reused by identity, and each deletion vector is keyed by file location and byte range. After a commit, the reader follows the new root and fetches missing objects. In-flight requests keep their original view. Old entries are evicted by Foyer as space is needed.

Livebench compares two variants: `memory` (Foyer with `--memory-mib` of memory and no disk) and `foyer` (`--foyer-memory-mib` of memory, default the same as `--memory-mib`, over `--ssd-mib` of disk).

| Benchmark | What to record |
|---|---|
| First open and restart | Latency, GETs and bytes for empty and populated SSD. Reopen after an intervening write to check snapshot selection. |
| Serving on an open reader | Query p50/p95, GETs and bytes. Account for the memory tier warming on repeated queries. |
| Refresh while serving | Partition changed and unchanged snapshots. Record latency and GETs per refresh, plus final segment count. |
| Correctness | Compare full search results for both readers. Check updated and deleted documents in the new view and in a pinned older view. |

Implementation entry points are the [Foyer cache](../../src/index/segment_cache.rs), [Iceberg FileIO](../../src/storage/iceberg_io.rs), [snapshot reader](../../src/reader.rs) and [paired benchmark](../../src/bench/live.rs).
