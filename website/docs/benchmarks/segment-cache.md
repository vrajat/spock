# Segment cache

How the cache works is on [How it works: Cache](../how-it-works/cache.md). This page is about what it does to latency and GETs on W1M.

The results are pending. The runs use the W1M corpus and query set of the [other benchmarks](index.md), on real S3 from an m6gd.xlarge box in the bucket's region, with the disk tier on the box's local NVMe. They compare the Foyer cache against the earlier build's caches. An earlier synthetic fixture covered about 3 MB of segments, which fit in RAM, so it tested the cache's behaviour and snapshot correctness but not its performance.

## What the runs measure

- Restart: open and first query of a new process on an empty cache, on a cache populated by an earlier process, and on a populated cache with queries it has not seen. At 1 and 8 segments.
- Steady load: a static index, 500 queries for 3 passes, with a 32 MiB memory tier. The first pass fills the cache and is reported separately from the passes after it. At 1 and 8 segments.
- Offered load: 12, 48 and 192 queries per second at 8 segments.
- Writes: a commit every 50 queries, 10 commits, to measure what a refresh costs and how much of the cache a new snapshot keeps.

Each run records latency percentiles, GETs and bytes per query, and memory and disk hits per query, with open, refresh and query costs reported separately.
