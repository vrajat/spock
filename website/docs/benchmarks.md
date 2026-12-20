# Benchmarks

All results are from one W1M run (1M documents) on S3, from one m6gd.xlarge box (arm64, 4 vCPU) in the same region as the bucket. They show where the design stands, not what production would do.

* 16 of the 18 goals are met or measured. G5 (warm queries on local disk) and G12 (writer memory on PMC) were not run.
* The real-S3 tests in `tests/s3.rs` passed 4 of 4 on the box.
* The second dataset, PMC, was not run in this POC.

The charts show p50, p90 and p99 per row. Each dot is labelled with its value. Hover a dot for its row and value. The axis is logarithmic when the values span more than 10x.

## A cold query

100 fresh processes, one query each, W1M merged to one segment. Opening the index takes 193 ms at p50 and the query 135 ms, for 326 ms in total (goal G1, under 500 ms).

--8<-- "snippets/charts/cold-query.html"

The query phase makes 13 GETs at p50 (goal G2: at most 20) and reads 480 KiB (at most 2 MiB).

--8<-- "snippets/charts/cold-gets.html"
--8<-- "snippets/charts/cold-bytes.html"

## Cold and warm

The warm reader is one long-lived process with a disk cache, run over 2,000 queries for 5 iterations, 10,000 measured queries in all (goal G3: p50 under 10 ms, p99 under 50 ms). Its first run, with the memory cache only, missed that goal with a p50 of 51.0 ms and a p99 of 92.6 ms.

--8<-- "snippets/charts/cold-vs-warm.html"

## Warm latency by query type

Phrase queries are the slowest because they read term positions. HighPhrase has a p50 of 9.07 ms and a p99 of 29.2 ms, from only 60 queries. MedTerm has a p50 of 0.88 ms and a p99 of 1.3 ms.

--8<-- "snippets/charts/warm-categories.html"

## Segment count

Cold latency stays at 370 to 381 ms from 1 to 10 segments. Warm p50 goes from 1.99 to 4.49 ms. The GET counts are on [What it costs to serve](cost.md#more-segments-more-gets).

--8<-- "snippets/charts/segments-latency.html"

## Load and batch times against targets

Each bar is the measured wall time divided by the goal's limit (G7, G8, G9): 95.2 / 300 = 31.7%, 2.1 / 120 = 1.8%, 19.0 / 300 = 6.3%. The line is the limit.

```mermaid
%%{init: {"themeVariables": {"xyChart": {"titleColor": "#808080", "xAxisLabelColor": "#808080", "xAxisTitleColor": "#808080", "xAxisTickColor": "#808080", "xAxisLineColor": "#808080", "yAxisLabelColor": "#808080", "yAxisTitleColor": "#808080", "yAxisTickColor": "#808080", "yAxisLineColor": "#808080", "backgroundColor": "transparent", "plotColorPalette": "#257de0, #f47230"}}}}%%
xychart-beta
    title "Wall time on S3 as % of the goal's limit (line = limit, 100%)"
    x-axis ["Load 1M docs", "1% batch", "10% batch"]
    y-axis "% of limit" 0 --> 110
    bar [31.7, 1.8, 6.3]
    line [100, 100, 100]
```

## Goals checklist

All results are on S3 (EC2).

| Goal | What | Target | Result | Status |
|---|---|---|---|---|
| G1 | Fresh process: open and first query | p50 < 500 ms | p50 326 ms | <span class="badge good">MET</span> |
| G2 | Reads, fresh process | open ≤ 5 rounds; query ≤ 3 rounds, ≤ 20 GETs, ≤ 2 MiB | open 5 rounds; query 3 rounds, 13 GETs, 480 KiB | <span class="badge good">MET</span> |
| G3 | Warm reader | p50 < 10 ms, p99 < 50 ms | p50 2.04 ms, p99 14.1 ms, 0 S3 requests | <span class="badge good">MET</span> |
| G4 | GET cost per 1,000 cold queries | ≤ $0.01 | $0.0069 | <span class="badge good">MET</span> |
| G5 | Local-disk floor | cold < 100 ms; warm p50 < 5 ms | cold p50 4.8 ms; warm not run | <span class="badge warn">PENDING</span> |
| G6 | Get by id, fresh process | p50 < 500 ms | p50 261 ms | <span class="badge good">MET</span> |
| G7 | Initial load, W1M | < 5 min | 95.2 s | <span class="badge good">MET</span> |
| G8 | 1% batch | < 2 min | 2.1 s | <span class="badge good">MET</span> |
| G9 | 10% batch | < 5 min | 19.0 s | <span class="badge good">MET</span> |
| G10 | Requests per batch | measured | 130 load, 25 (1%), 69 (10%) | <span class="badge">MEASURED</span> |
| G11 | Freshness beyond the batch wall time | ≤ 1 s | 213 ms (1%), 224 ms (10%) | <span class="badge good">MET</span> |
| G12 | Writer memory | ≤ 360 MiB | 250 MiB on W1M; PMC not run in this POC | <span class="badge warn">PENDING</span> |
| G13 | Storage | measured | 1.086 GB before, 0.996 GB after maintenance | <span class="badge">MEASURED</span> |
| G14 | Merge to one segment | measured | 81.9 s; 1.02 GiB read, 0.93 GiB written | <span class="badge">MEASURED</span> |
| G15 | Latency vs segments (1, 2, 5, 10) | measured | cold p50 370–381 ms; warm p50 2.0–4.5 ms; GETs 16.9–68.9 | <span class="badge">MEASURED</span> |
| G16 | Parity with one Tantivy index | 100% / ≥ 0.9 / 100% | 1.000 / 0.979 / 1.000, 0 count mismatches | <span class="badge good">MET</span> |
| G17 | Readers during loads and merges | 0 errors, 0 mixed | 0, 0 ([Do reads scale?](scale.md)) | <span class="badge good">MET</span> |
| G18 | Reader processes (1 to 16) and queries in flight per process | measured | S3: 197.6 queries/s at 16 (15.7×), p50 78–83 ms, 0 errors; one process with 64 in flight: about 640 queries/s from S3; warm: about 1,400 queries/s; CPU bound ([Do reads scale?](scale.md)) | <span class="badge">MEASURED</span> |

Status: <span class="badge good">MET</span> within target, <span class="badge warn">PENDING</span> no result yet or only partly run, <span class="badge">MEASURED</span> no target, the value is the result.

??? note "All numbers"
    ### Method

    `spock-bench` runs every phase of the plan as a child process of its own, so peak memory is per phase, and writes one JSON file per phase. A phase whose file exists is skipped on rerun, which is how a run survives the loss of a spot box.

    | Item | Value |
    |---|---|
    | Dataset | W1M: Wikipedia "wikimedium", first 1M documents loaded; the next 110,000 are held back as the tail for change batches. PMC: not yet run |
    | Queries | Term, intersection, union and phrase queries from the luceneutil `wikimedium.1M` task set |
    | S3 setup | EC2 arm64 box (m6gd.xlarge: 4 vCPU, local NVMe) on-demand, in the same region as the S3 bucket |
    | Local-disk setup | The same phases on a `file://` root on an Apple-silicon laptop (macOS). Shown for context, labeled "local disk" |
    | Store counters | Requests, rounds and bytes are counted per call, by the store layer |

    | Phase | Measures |
    |---|---|
    | `load` | Initial load of W1M: wall time, requests, writer memory |
    | `change-1`, `change-10` | A 1% and a 10% change batch (80% updates, 10% deletes, 10% inserts): wall time, requests, freshness |
    | `merge` | Merge to one segment after the 10% batch: wall time, bytes read and written |
    | `cold` | 100 queries, each in a fresh process with empty caches: open and query time, rounds, GETs, bytes, GET cost |
    | `get` | 50 gets by id, each in a fresh process |
    | `warm` | One long-lived reader over the whole query set, after one unmeasured pass |
    | `segments` | Cold and warm latency with the corpus split into 1, 2, 5 and 10 segments |
    | `parity` | Top 10 of 200 queries against one in-memory Tantivy index over the same documents, at each stage |
    | `race` | Readers during 20 loads and merges: errors and mixed-version results |
    | `storage` | Bytes stored after the 10% batch, after merge, after expire, and after gc |

    - Percentiles are nearest-rank. A fresh process means a new OS process with spock's memory and disk caches empty; the OS page cache is not dropped.
    - GET cost is the mean number of GET, ranged GET and HEAD requests per query (open included) at $0.0004 per 1,000.
    - Reruns resume by phase file, so a result here may be from a different build than the next one.

    ### Goal table

    !!! abstract "Status: run in progress"
        Of 18 goals, 16 are met or measured on S3 (all but G5 and G12). G12 waits for PMC (it is met on W1M), and G5 has a cold result on local disk only (warm not run).

    Status badges: <span class="badge good">MET</span> within target, <span class="badge warn">PENDING</span> no result yet or being rerun, <span class="badge">MEASURED</span> no target, the value is the result.

    | Goal | Target | S3 (EC2) | Local disk | Status |
    |---|---|---|---|---|
    | G1 Fresh process: open + first query | p50 < 500 ms | p50 326 ms (open 193, query 135) | p50 4.8 ms | <span class="badge good">MET</span> |
    | G2 Reads, fresh process | Open ≤ 5 rounds. Query p50 ≤ 3 rounds, ≤ 20 GETs, ≤ 2 MiB | Open 5 rounds. Query p50 3 rounds, 13 GETs, 480 KiB | Same | <span class="badge good">MET</span> |
    | G3 Warm long-lived reader | p50 < 10 ms, p99 < 50 ms | With a disk cache: p50 2.04 ms, p99 14.1 ms, 0 S3 requests in the measured passes (first run, memory cache only: p50 51.0 ms, p99 92.6 ms, missed) | not run | <span class="badge good">MET</span> |
    | G4 GET cost per 1,000 cold queries | ≤ $0.01 | $0.0069 | same request counts | <span class="badge good">MET</span> |
    | G5 Floor: local disk, fresh process; warm | < 100 ms; p50 < 5 ms | n/a | Cold p50 4.8 ms. Warm not run | <span class="badge warn">PENDING</span> |
    | G6 Get by id, fresh process | p50 < 500 ms | p50 261 ms | not run | <span class="badge good">MET</span> |
    | G7 Initial load, W1M | < 5 min | 95.2 s | 48.5 s | <span class="badge good">MET</span> |
    | G8 1% batch, start to exit | < 2 min | 2.1 s | 0.8 s | <span class="badge good">MET</span> |
    | G9 10% batch, start to exit | < 5 min | 19.0 s | 8.9 s | <span class="badge good">MET</span> |
    | G10 Requests per batch | measured | 130 (load), 25 (1%), 69 (10%) | 10, 23, 58 | <span class="badge">MEASURED</span> |
    | G11 Freshness: batch start until a fresh reader sees its last op (beyond the batch's wall time) | ≤ G8 + 1 s | 213 ms over the batch's wall time (1%), 224 ms (10%) | 2.8 ms, 4.0 ms | <span class="badge good">MET</span> |
    | G12 Writer peak memory | ≤ budget + 25% (360 MiB: 256 MiB heap plus the 32 MiB resolve cache) | 250 MiB held on the W1M load. PMC not yet run | 315 MiB | <span class="badge warn">PENDING</span> |
    | G13 Storage after the 10% batch, before and after maintenance | measured | 1,086,277,924 B before. 996,135,741 B after merge, expire and gc | not run | <span class="badge">MEASURED</span> |
    | G14 Merge to one segment after the 10% batch | measured | 81.9 s, 1.02 GiB read, 0.93 GiB written | 16.1 s, same bytes | <span class="badge">MEASURED</span> |
    | G15 Latency vs segment count (1, 2, 5, 10) | measured | Cold p50 370, 380, 373, 381 ms. Warm p50 2.0, 2.4, 3.2, 4.5 ms. GETs per cold query 16.9, 22.8, 40.1, 68.9 | Cold p50 4.7, 5.7, 8.4, 13.3 ms. Warm p50 1.7, 1.7, 2.1, 3.0 ms | <span class="badge">MEASURED</span> |
    | G16 Parity with one in-memory Tantivy index, 200 queries, top 10 | Initial and after merge: 100% up to ties. After changes: mean overlap ≥ 0.9 | Initial 1.000, after changes 0.9785, after merge 1.000 (up to ties), 0 count mismatches | Initial 1.000, after changes 0.978, after merge 1.000 (up to ties) | <span class="badge good">MET</span> |
    | G17 Readers during 20 loads and merges: errors, mixed versions | 0, 0 | 0, 0 (4 reader tasks, 1,494 queries, 10 merges) | not run | <span class="badge good">MET</span> |

    - G11 is the time a fresh reader needs, beyond the batch's own wall time, to see the batch's last operation (the probe); the target is 1 s.
    - G12 counts memory the process really holds (anonymous RSS on Linux, `phys_footprint` on macOS). Peak RSS was 1.15 GiB (local disk) and 1.18 GiB (S3), mostly file-backed pages the OS can drop.
    - G16 is a property of the engine, not of the store. It was run on both S3 and local disk, with the same result.
    - G2 note: GETs per query grow with the segment count, by about 3 to 4 per segment. The 20-GET target holds up to about 3 segments of W1M size, which is what merge maintains. These runs query one merged segment.

    ### What a cold query costs on S3

    100 fresh processes, one query each, W1M merged to one segment.

    | | p50 | p90 | p99 | max |
    |---|---|---|---|---|
    | Open (5 rounds, 5 GETs) | 193 ms | 206 ms | 226 ms | 231 ms |
    | Query (3 rounds) | 135 ms | 226 ms | 246 ms | 249 ms |
    | Open + query | 326 ms | 415 ms | 459 ms | 460 ms |
    | GETs in the query | 13 | 16 | 18 | 18 |
    | Bytes read by the query | 480 KiB | 768 KiB | 1.20 MiB | 2.38 MiB |

    ### Source of the numbers

    Each row of the table comes from the `goals` array of one phase file: S3 from `load`, `change-1`, `change-10`, `merge`, `cold`, `get`, `warm`, `segments`, `parity`, `race` and `storage`; local disk from `load`, `change-1`, `change-10`, `merge`, `cold`, `parity` and `segments`. To update a row, replace its value and status from the new phase file. The percentile charts come from `data/w1m-s3.json`: rerun `scripts/extract.py` and `scripts/charts.py` after a new run.

## Local MinIO: segment SSD cache

We compared range reads with the SSD segment cache using `spock-bench` against local
MinIO. Each configuration used 24 fresh processes on a 3 MB segment. A reverse proxy
added the listed delay to each storage request. “Fill” starts with an empty cache.
“Reuse” starts with a populated disk cache. Values are p50 open plus first query.

| Added delay per request | Range reads | Cache fill | Cache reused |
|---|---:|---:|---:|
| 0 ms | 23 ms | 90 ms | 72 ms |
| 15 ms | 139 ms | 177 ms | 141 ms |
| 35 ms | 291 ms | 292 ms | 226 ms |

Cache fill reduced mean requests from 11.1 to 5, while median bytes read rose from
0.65 MB to 3.03 MB. That is the main tradeoff. The first query pays to copy the whole
segment into the local cache, so it saves round trips on later queries but transfers more
data up front.

At 0 ms, range reads are 49 ms faster than filling the cache and 49 ms faster than reusing
it. At 15 ms per request, filling costs 38 ms more than range reads, while reuse is within
2 ms of range reads. At 35 ms, filling and range reads are effectively tied, then each
reused-cache query is about 66 ms faster. In this test, reuse becomes worthwhile around
15 ms per object-store request, provided the same segments are queried again.

The 19 MB segment used range reads because it exceeded the 4 MiB admission limit. Cache
startup added about 62 ms there without reducing requests. This shows why size matters:
prefetching the whole segment can waste bandwidth when a query only touches a few ranges.
These local MinIO results include simulated request delays and do not measure S3 latency.

