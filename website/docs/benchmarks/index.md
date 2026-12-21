# Benchmarks

All results are from one W1M run (1M documents) on S3, from one m6gd.xlarge box (arm64, 4 vCPU) in the same region as the bucket. They show where the design stands, not what production would do.

- A fresh process answers its first query in 326 ms at p50: 193 ms to open the index and 135 ms for the query, with 13 GETs. [Reads](reads.md)
- A warm reader with a disk cache answers in 2.0 ms at p50 and 14.1 ms at p99, with no S3 requests. [Reads](reads.md#cold-and-warm)
- Cold latency stays flat from 1 to 10 segments. Warm p50 grows from 2.0 to 4.5 ms. [Reads](reads.md#segment-count)
- Loading 1M documents takes 95 s, a 1% batch 2.1 s and a 10% batch 19 s, all far under their limits. [Writes](writes.md)
- The segment cache on W1M is being measured on S3 now. [Segment cache](segment-cache.md)

16 of the 18 goals are met or measured. G5 (warm queries on local disk) and G12 (writer memory on PMC) were not run. The real-S3 tests in `tests/s3.rs` passed 4 of 4 on the box. The second dataset, PMC, was not run in this POC.

## Goals

All results are on S3 (EC2). Targets, local-disk numbers and how each was measured are on [Method and all numbers](method.md).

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
| G17 | Readers during loads and merges | 0 errors, 0 mixed | 0, 0 ([Do reads scale?](../scale.md)) | <span class="badge good">MET</span> |
| G18 | Reader processes (1 to 16) and queries in flight per process | measured | S3: 197.6 queries/s at 16 (15.7×), p50 78–83 ms, 0 errors; one process with 64 in flight: about 640 queries/s from S3; warm: about 1,400 queries/s; CPU bound ([Do reads scale?](../scale.md)) | <span class="badge">MEASURED</span> |

Status: <span class="badge good">MET</span> within target, <span class="badge warn">PENDING</span> no result yet or only partly run, <span class="badge">MEASURED</span> no target, the value is the result.
