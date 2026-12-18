# Benchmarks

**On S3, a fresh process opens a 1M-document index and answers its first query in 326 ms (p50), in 8 rounds and about 18 GETs (5 to open, 13 for the query), and the initial load and change batches are inside their targets.** The warm-query goal is not settled yet.

!!! warning "Proof of concept"
    These numbers come from one run on one small machine. They show where the design stands, not what a production system would do. The run is still in progress: rows marked PENDING have no result yet, or are being rerun.

## Method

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

## Goals at a glance

!!! abstract "Status: run in progress"
    Of 17 goals, 10 are met or measured on S3 (G1, G2, G4, G6 to G11, G14). G3 (warm queries) missed on its first run and is being rerun with a disk cache. G12 waits for PMC, G5, G15 and G16 have local results only (G16 needs no S3 run), and G13 and G17 have no phase file yet.

Status badges: <span class="badge good">MET</span> within target, <span class="badge warn">PENDING</span> no result yet or being rerun, <span class="badge">MEASURED</span> no target, the value is the result.

| Goal | Target | S3 (EC2) | Local disk | Status |
|---|---|---|---|---|
| G1 Fresh process: open + first query | p50 < 500 ms | p50 326 ms (open 193, query 135) | p50 4.8 ms | <span class="badge good">MET</span> |
| G2 Reads, fresh process | Open ≤ 5 rounds. Query p50 ≤ 3 rounds, ≤ 20 GETs, ≤ 2 MiB | Open 5 rounds. Query p50 3 rounds, 13 GETs, 480 KiB | Same | <span class="badge good">MET</span> |
| G3 Warm long-lived reader | p50 < 10 ms, p99 < 50 ms | First run: p50 51.0 ms, p99 92.6 ms, missed. Rerun with a disk cache pending | not run | <span class="badge warn">PENDING</span> |
| G4 GET cost per 1,000 cold queries | ≤ $0.01 | $0.0069 | same request counts | <span class="badge good">MET</span> |
| G5 Floor: local disk, fresh process; warm | < 100 ms; p50 < 5 ms | n/a | Cold p50 4.8 ms. Warm not run | <span class="badge warn">PENDING</span> |
| G6 Get by id, fresh process | p50 < 500 ms | p50 261 ms | not run | <span class="badge good">MET</span> |
| G7 Initial load, W1M | < 5 min | 95.2 s | 48.5 s | <span class="badge good">MET</span> |
| G8 1% batch, start to exit | < 2 min | 2.1 s | 0.8 s | <span class="badge good">MET</span> |
| G9 10% batch, start to exit | < 5 min | 19.0 s | 8.9 s | <span class="badge good">MET</span> |
| G10 Requests per batch | measured | 130 (load), 25 (1%), 69 (10%) | 10, 23, 58 | <span class="badge">MEASURED</span> |
| G11 Freshness: batch start until a fresh reader sees its last op (beyond the batch's wall time) | ≤ G8 + 1 s | 213 ms over the batch's wall time (1%), 224 ms (10%) | 2.8 ms, 4.0 ms | <span class="badge good">MET</span> |
| G12 Writer peak memory | ≤ budget + 25% (360 MiB: 256 MiB heap plus the 32 MiB resolve cache) | 250 MiB held on the W1M load. PMC not yet run | 315 MiB | <span class="badge warn">PENDING</span> |
| G13 Storage after the 10% batch, before and after maintenance | measured | not run | not run | <span class="badge warn">PENDING</span> |
| G14 Merge to one segment after the 10% batch | measured | 81.9 s, 1.02 GiB read, 0.93 GiB written | 16.1 s, same bytes | <span class="badge">MEASURED</span> |
| G15 Latency vs segment count (1, 2, 5, 10) | measured | not run | Cold p50 4.7, 5.7, 8.4, 13.3 ms. Warm p50 1.7, 1.7, 2.1, 3.0 ms | <span class="badge warn">PENDING</span> |
| G16 Parity with one in-memory Tantivy index, 200 queries, top 10 | Initial and after merge: 100% up to ties. After changes: mean overlap ≥ 0.9 | not run | Initial 1.000, after changes 0.978, after merge 1.000 (up to ties) | <span class="badge good">MET</span> |
| G17 Readers during 20 loads and merges: errors, mixed versions | 0, 0 | not run | not run | <span class="badge warn">PENDING</span> |

- G11 is the time a fresh reader needs, beyond the batch's own wall time, to see the batch's last operation (the probe); the target is 1 s.
- G12 counts memory the process really holds (anonymous RSS on Linux, `phys_footprint` on macOS). Peak RSS was 1.15 GiB (local disk) and 1.18 GiB (S3), mostly file-backed pages the OS can drop.
- G16 is a property of the engine, not of the store, so it was run once, on local disk.
- G2 note: GETs per query grow with the segment count, by about 3 to 4 per segment. The 20-GET target holds up to about 3 segments of W1M size, which is what merge maintains. These runs query one merged segment.

## What a cold query costs on S3

100 fresh processes, one query each, W1M merged to one segment.

| | p50 | p90 | p99 | max |
|---|---|---|---|---|
| Open (5 rounds, 5 GETs) | 193 ms | 206 ms | 226 ms | 231 ms |
| Query (3 rounds) | 135 ms | 226 ms | 246 ms | 249 ms |
| Open + query | 326 ms | 415 ms | 459 ms | 460 ms |
| GETs in the query | 13 | 16 | 18 | 18 |
| Bytes read by the query | 480 KiB | 768 KiB | 1.20 MiB | 2.38 MiB |

## Source of the numbers

Each row of the table comes from the `goals` array of one phase file: S3 from `load`, `change-1`, `change-10`, `merge`, `cold`, `get` and `warm`; local disk from `load`, `change-1`, `change-10`, `merge`, `cold`, `parity` and `segments`. To update a row, replace its value and status from the new phase file.
