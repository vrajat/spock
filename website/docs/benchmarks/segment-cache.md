# Segment cache

How the cache works is on [How it works: Cache](../how-it-works/cache.md). This page is what it does on W1M on S3.

- A warm reader answers in 2.6 ms at p50 on 1 segment and 4.7 ms on 8, with no GETs. With only 32 MiB of RAM to cache in, the same reader takes 80 and 95 ms and makes 11 and 29 GETs per query.
- At 192 queries per second the p50 stays at 5.5 ms and the p99 at 21 ms, against 96 and 219 ms with RAM only. S3 did not throttle and no request was retried.
- A commit costs a reader about 135 ms and 8 GETs to pick up. When nothing changed, the check costs 23 ms and 1 GET.
- A reader restarted on a filled cache opens with 1 GET and answers a query it has seen in 7 ms. Opening the cache itself takes about 180 ms, so the restart is slower than one with no disk cache. I have not explained that yet.

All runs are on real S3 from one m6gd.xlarge box (arm64, 4 vCPU) in the bucket's region, release build `f1dc8fa`, with the disk tier on the box's local NVMe. The cache has a 32 MiB memory tier and a 4 GiB disk tier, except the restart runs, which use the default 256 MiB memory tier. "RAM only" is the same cache with no disk tier. The index is W1M split into 1 or 8 segments.

## Warm queries

500 queries, 3 passes, repeated 3 times. The chart is the passes after the first: 3,000 queries per row. Across the 3 repeats the p50 moved by less than 2%.

--8<-- "snippets/charts/cache-steady.html"

RAM only does not get faster after the first pass. 32 MiB holds too little of the working set, so the cache keeps evicting blocks it needs again. With the disk tier, everything the queries touch stays local.

Going from 1 to 8 segments almost doubles the warm p50, with no GETs in either case. Tantivy searches each segment separately, so a query does every term lookup once per segment. That cost is CPU, and merging removes it.

## Filling the cache

The first pass of the same queries, on an empty cache:

--8<-- "snippets/charts/cache-fill.html"

| | 1 segment | 8 segments |
|---|---|---|
| GETs per query, first pass | 9.4 | 18.9 |
| KiB per query, first pass | 337 | 479 |
| GETs per query, after | 0 | 0 |

## Under load

The reader is offered 12, 48 and 192 queries per second for 30 s, at 8 segments, and kept up at every rate. The chart is the second wave, which replays the queries of the first, so it shows a warm cache under load.

--8<-- "snippets/charts/cache-qps.html"

RAM only is where load shows: its p99 goes from 129 ms at 12 per second to 219 ms at 192, when it is making about 4,900 GETs per second. With the disk tier the reader makes no GETs and the latency stays flat.

## Commits

A writer commits every 50 queries, 10 times, while the reader runs. The reader checks `root.json` before each query.

| | p50 | range | GETs | KiB |
|---|---|---|---|---|
| Refresh after a commit | 135 ms | 125 to 219 ms | 8 | 53 |
| Check with no change | 23 ms | | 1 | |

A refresh reads the new metadata, manifest list and manifest, and opens the new segment. All of those objects are new, so the metadata cache does not help here. It helps a reader that opens a snapshot it has already seen.

## Restarts

A new process on 8 segments, 3 times each. The first query is one query, so these numbers are indicative.

| | Open | of which, opening the cache | GETs to open | First query | GETs in it |
|---|---|---|---|---|---|
| No disk tier | 205 ms | | 19 | 95 ms | 22 |
| Empty disk cache | 425 ms | 226 ms | 19 | 99 ms | 22 |
| Filled disk cache, query it has seen | 284 ms | 182 ms | 1 | 7 ms | 0 |
| Filled disk cache, new query | 305 ms | 204 ms | 1 | 69 ms | 15 |

A filled cache saves the GETs: 1 instead of 19 to open, and none for a query it has seen. It does not save time. Opening the cache takes about 180 to 230 ms whether the cache is empty or full, which is more than the open GETs it saves. 1 segment shows the same pattern. Only one disk size, 4 GiB, was run, and the "filled" cache held only 200 queries' worth of blocks, so I do not know yet how this grows with the size of the cache.

## Not measured yet

- Why opening the cache takes about 200 ms, and how that changes with disk size and with how full the disk is.
- That a new snapshot evicts nothing. The design says so (every cached object is immutable), but the commit run reads each query once, so it cannot show how much of the cache survives a commit.
- How the reader behaves when S3 throttles. No request needed a retry in these runs.

The numbers come from `data/cache-w1m-s3.json`. To regenerate it from a box run, run `python3 scripts/cache_extract.py <results-dir>` and then `python3 scripts/cache_charts.py`.
