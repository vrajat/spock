# Segment and Iceberg SSD cache

## Product requirements

Spock readers issue more object-store requests as a query touches more segments. Measure whether whole-segment caching lowers that cost for a long-running reader, including when writes publish snapshots. Measure restart separately. A populated SSD should let a new reader open an unchanged snapshot with one root GET, provided all referenced objects are still cached.

- Keep the cache opt-in and bounded. Evaluate the extra bytes and time it takes to populate, alongside GET savings and latency.
- Preserve identical search results across cache settings. A refresh must pick up committed updates and deletes. A pinned view must keep its original snapshot.
- Compare the same corpus and query sequence with 1, 4, and 8 starting segments. Run read-only and commit after every 10 or 2 queries. Measure open, refresh, and query separately.

## Technical design

The reader fetches eligible Puffin segments in full and stores them as 64 KiB entries in Foyer. Tantivy reads the entries overlapping its requested byte range. Larger segments and cache misses follow normal range reads. Foyer also stores immutable Iceberg table metadata, manifest lists, manifests, and deletion vectors in the same bounded disk cache. An optional per-reader Moka tier holds Iceberg metadata in RAM.

The mutable Iceberg root pointer is fetched from object storage. Its metadata location identifies the snapshot to open. Each immutable file can be reused by identity, and each deletion vector is keyed by file location and byte range. After a commit, the reader follows the new root and fetches missing objects. In-flight requests keep their original view. Old entries can be evicted by Foyer as space is needed.

| Benchmark | What to record |
|---|---|
| First open and restart | Latency, GETs and bytes for empty and populated SSD. Reopen after an intervening write to check snapshot selection. |
| Serving on an open reader | Query p50/p95, GETs and bytes. Account for the ordinary RAM block cache warming on repeated queries. |
| Refresh while serving | Partition changed and unchanged snapshots. Record latency and GETs per refresh, plus final segment count. |
| Correctness | Compare full search results for both readers. Check updated and deleted documents in the new view and in a pinned older view. |

Implementation entry points are the [Foyer cache](../../src/index/segment_cache.rs), [Iceberg FileIO](../../src/storage/iceberg_io.rs), [snapshot reader](../../src/reader.rs) and [paired benchmark](../../src/bench/live.rs).
