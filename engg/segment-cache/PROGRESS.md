# Segment cache progress

Entries are newest first. Each heading names the date, the kind of entry, and the commit it describes as `branch@sha`, with `+ uncommitted` when it covers changes not yet committed. Reviews cite the commit they reviewed. When a later entry overturns an earlier one, mark the earlier one `Superseded by <heading>` instead of editing its findings.

## 2026-12-21 results: open phases and query split, open-timing@f9a1bad, score-timing@c595cbe

Box runs on m6gd.xlarge, real S3 ap-south-1, W1M 8 segments. Raw files under `s3://hevo-iceberg-test/slatesearch/spock/results/cache-open/0ad6c7d/` and `.../cache-w1m-nq/c595cbe/`. Scripts: `box-open.sh`, `box-open-cold.sh`, `box-nq2.sh` (session temp; the commands are in the engineer reports below).

Cache open, fresh `spock-bench probe` processes, 4 GiB disk tier on NVMe, 5 runs each, p50 (built from 0ad6c7d; f9a1bad only changes probe bookkeeping):

| | cache open | rest of open | GETs |
|---|---|---|---|
| empty | 110 ms | 195 ms | 19 |
| populated | 85 ms | 100 ms | 1 |
| populated, after a throwaway cache open | 65 ms | 100 ms | 1 |
| populated, page cache dropped | 115 ms | 120 ms | 1 |

* The two classes (segments, metadata) open one after the other, 40 to 45 ms each, almost all inside Foyer `build()`. The first one in a process pays about 40 ms once: after a prewarm the metadata class takes 5 ms. Opening both classes concurrently should take the populated open from about 85 to about 50 ms. Not done.
* A cold page cache adds about 30 ms to the cache open. Direct I/O (`SPOCK_CACHE_DIRECT=1`) changes nothing at open; it worked on ext4/NVMe.

Natural Questions, first 10,000, one pass, foyer 256 MiB memory + 1 GiB disk, p50 (p99):

| | query | warm | collect | fetch |
|---|---|---|---|---|
| exact count, questions with no GET, 2nd half (2,253) | 27.4 (44.2) | 4.9 | 22.0 | 0.4 |
| top 10 only (`--no-count`), same (2,252) | 16.6 (36.0) | 4.9 | 11.3 | 0.4 |
| exact count, last 1,000 | 34.8 (74.2) | 4.9 | 22.9 | 0.5 |
| top 10 only, last 1,000 | 24.9 (64.9) | 4.9 | 11.9 | 0.5 |

* Collect (scoring, top-k and count) is 80% of a cached question. Dropping the exact count lets Tantivy use block-max WAND and halves collect; GETs per question are unchanged (0.75), as expected, since warm reads the same posting ranges.
* The 512 MiB disk tier run (`nq-512-count`) was still running at this entry.

Lead review of c595cbe (not yet fixed; the engineer is applying them):
* Blocker in write mode only: `--no-count` with `--write-every` fails the pinned commit check. These runs were static.
* Should-fix: collect is not proven to be pure CPU. Fieldnorms are not warmed and a sync read can fall back to a fetch inside collect. The questions above made no GET, so collect did not wait on S3, but it may include disk-tier reads. Per-phase I/O counters are being added.
* Should-fix: no cross-run check that top 10 match on real data; a per-query top-k hash is being added. The fixture test passes with equal scores.

Lead review of 0ad6c7d: no blockers; should-fixes applied in f9a1bad.

Next: merge both branches into segment-cache-review after the c595cbe fixes land; open the two cache classes concurrently; make `track_total_hits`-style counting opt-in for `spock serve` (improvements.md "Count matches only when asked") using these numbers; re-run count vs no-count once with the top-k hash and collect I/O counters.

## 2026-12-21 open-time instrumentation, open-timing@9c39ec8

Code only; no box run yet. `SegmentCache::open_timings()` (`src/index/segment_cache.rs`) returns `OpenTimings`: lock spawn/lock/legacy clean, and per class (`segments`, `metadata`) blocking-pool spawn, `prepare_dir`, device build, Foyer `build()` and the class total. `spock-bench probe` prints them as `open_phases.cache_open` next to `cache_open_ms` and `reader_open_ms`; `--prewarm-cache` first opens and closes a throwaway 16 MiB memory + 64 MiB disk cache in a temp dir (`open_phases.prewarm_ms`). `SPOCK_CACHE_DIRECT=1` opens the disk tier with `O_DIRECT | O_NOATIME` (Linux only; Foyer's `with_direct` does not exist elsewhere); default unchanged.

Laptop (macOS, file:// root, 20k docs, 4 segments, 4 GiB disk, 256 MiB memory, release, 3 fresh processes each), indicative only: empty cache 42-47 ms; populated 21-26 ms; populated + prewarm 27-61 ms (prewarm itself 40-92 ms). Everything outside Foyer's `build()` is under 1 ms (lock, prepare_dir, device, blocking-pool spawn); `build()` is 10-35 ms per class. Foyer's `build()` creates one file per block and recovers every block (see report); on a laptop the prewarm did not remove the cost, so it is not obviously first-in-process work here. The box must decide.

Box commands: in the report that handed this off; results go in a new entry.

## 2026-12-21 NQ results and review, segment-cache-review@f08d7ce

Box run of `~/box-nq.sh` (build `f1dc8fa`, 13:48 to 14:45 UTC): first 10,000 NQ-open questions, one pass in order, 8 segments, 256 MiB memory. All runs passed, 0 retries, 0 dropped writes. Raw JSON and `open-time.log`: `s3://hevo-iceberg-test/slatesearch/spock/results/cache-w1m-nq/f1dc8fa/`. Per-1,000 windows are in `website/data/cache-w1m-s3.json` (`scripts/cache_extract.py <results> <nq-results>`), on `website/docs/benchmarks/segment-cache.md`.

Results, recomputed by the lead from the JSON:
- No disk tier: flat after the first 1,000 at about 8 GETs/q, p50 70–74 ms. 256 MiB disk: flat at 6.5–6.8 GETs/q, p50 64–70 ms; S3 bytes 1,670 MiB against 2,010 MiB with no disk tier, so blocks are refetched (capacity misses).
- 1 GiB disk: not flat. GETs/q per window 12.5, 4.3, 3.0, 2.3, 1.8, 1.5, 1.2, 1.1, 0.9, 0.75; p50 78 to 35 ms; questions with no GET 1% to 56%. 4 GiB is identical to the count (29,375 GETs, 46,408 misses, 0 dropped): no eviction, every miss is a first touch. The stream read 725 MiB of distinct blocks (784 with gap blocks), 75% of the 971 MiB of segments, so W1M cannot separate 1 GiB from 4 GiB.
- A question with no GET takes 27 ms at p50 (luceneutil replay: 4.7 ms). Latency follows the match count (`total`): 15 ms under 0.5M matches, 29 ms over 0.9M; median 0.87M of 1M. `Warmed::collect` (`src/query/search.rs`) collects `(Count, TopDocs)`, so the exact count rules out block-max WAND. Likely CPU in scoring; not measured. One miss round adds about 24 ms (1-GET p50 51 ms).
- The disk tier runs through the OS page cache: Foyer's `FsDeviceBuilder` defaults to `direct: false` and the code never sets it; less than 1 GB written on a 16 GiB box.
- Pairing memory and foyer in one process is not a confound (order alternates per step; p50 differs by under 1 ms by position).
- The bench refreshes before every query: 1 GET each, 10,000 refresh GETs against 29,375 query GETs (5,000 against 5,455 in the last half). Cost figures must state it.

Cache open: `open_time_by_disk_size` on the box's NVMe: 64 MiB empty 127 ms / populated 58 ms; 1 GiB 70 / 16; 4 GiB 70 / 9. The test runs the same code as the restart (`CacheConfig::with_disk`, both classes, same buffer pools, lock, prepare, one file per device block), so the restart's 170–280 ms is not disk size, the second cache, buffer pools or recovery. It matches first-in-process cost: the test's first open took 127 ms, NQ runs' first opens 120–134 ms, a second open in `nq-disk256` 91 ms; reader open is about 210 ms first and 114 ms second in a process. Not yet timed by phase.

Corrections: my status note said the windows were flat after 1,000 for every tier; that holds only for no disk tier and 256 MiB.

Site: segment-cache.md rewritten around the NQ curve; improvements.md restates the open-cost item and adds "Count matches only when asked"; cache.md notes how long real questions keep touching new blocks.

Next (none started):
1. Time each phase of `SegmentCache::build` and reader open in fresh `spock-bench probe` processes at 4 GiB, 5x empty and 5x populated, plus a variant that first opens a throwaway 16 MiB cache.
2. Split warm (block reads) from collect (scoring) time per query; one run with `TopDocs` only on the zero-GET NQ questions.
3. Disk tier with direct I/O, or label disk hits as page-cache backed (done on the site).
4. A disk tier smaller than the touched set (e.g. 512 MiB) or a larger index, to make disk size matter.
5. Earlier open items: summarizer refresh split, `cost.md` rewrite, the `f1dc8fa` review's minor items.

## 2026-12-21 workloads, segment-cache-review@7440bc1

The replayed luceneutil passes only measure a fully warm cache. Two candidate realistic workloads were checked.

Natural Questions (`7440bc1`): `scripts/bench/nq-queries.py` turns NQ-open questions into `match`-style OR queries on `body` (lowercased words, no stop-word removal); the first 10,000 are 9,996 distinct, median 8 terms, dominated by common words. `summarize-live.py --windows N` reports latency, GETs and block hit rate per window of a single pass. No Rust change: `livebench --queries 0 --passes 1 --repeats 1` runs the file once in order. Box run started 13:48 UTC (tmux `nq`, `~/box-nq.sh`, log `~/nq.log`): 8 segments, 256 MiB memory, disk tier 256 MiB (paired with no disk tier), 1 GiB and 4 GiB, then the ignored test `open_time_by_disk_size` on NVMe. Results: `s3://hevo-iceberg-test/slatesearch/spock/results/cache-w1m-nq/f1dc8fa/`.

OpenSearch Benchmark `pmc` (engineer trial with OSB 2.5.0 against `spock serve` on 1,000 sampled PMC docs, file:// root; scratch in the job tmp dir, nothing in the repo): it does not run stock. OSB aborts on `GET /_cluster/health` and `/_cat/indices` (404) and on `GET /` (needs version >= 1.0.0 and `build_hash`). With `--include-tasks="type:search" --test-mode` it does not create indexes or download the corpus. Of pmc's search operations Spock answers `match_all` and `match_phrase`; `term` on `body`, `sort`, the monthly `date_histogram` and `scroll` are refused. The pmc mix is 3 fixed query bodies run hundreds of times each, so it is no use for the cache question. Smallest path to use OSB at all: a version block and `_cluster/health` in `spock serve` (about 15 lines) plus a custom OSB workload of match, match_phrase and match_all fed from a query file. Not pursued now.

## 2026-12-21 results and review, segment-cache-review@f1dc8fa

Real-S3 box run, `f1dc8fa` (variants `memory`, `foyer`) against `56a7a48` (`ram`, `file-disk`, `foyer`). m6gd.xlarge on-demand, ap-south-1, W1M, release, disk tier on instance-store NVMe, `--ssd-mib 4096`. All runs passed: 0 retries, 0 throttled, 0 dropped writes. Raw JSON and logs: `s3://hevo-iceberg-test/slatesearch/spock/results/cache-w1m/<sha>/`. The public summary is `website/data/cache-w1m-s3.json` (from `website/scripts/cache_extract.py`), shown on `website/docs/benchmarks/segment-cache.md`. `594fa81` was dropped from the run.

Results (lead review recomputed from the JSON):
- Warm steady p50 (repeat range), 8 and 1 segments: `f1dc8fa` foyer 4.67 (4.62–4.72) and 2.56 ms; `56a7a48` file-disk 4.48 and 2.44 ms; `56a7a48` foyer 4.79 and 2.59 ms. The rewrite ties the old Foyer and is 2–7% slower than the file tier in all 5 configurations (steps and QPS), outside the repeat ranges. The builds ran one after the other, so drift is unmeasured. The zero-copy hit fix is not isolated.
- GETs and bytes per query are identical across builds for matching variants. First pass 9.4 / 18.9 GETs (1 / 8 segments), steady 0. 32 MiB memory-only: 10.7 / 29.1 GETs steady, the same as the old LRU.
- QPS 12/48/192: achieved equals offered everywhere. Later-wave p50 5.5–6.1 ms with a disk tier. The first-wave GET drop with load comes from query reuse (360, 1,440, 5,172 distinct queries), not load.
- Commit refresh: median 135 ms (122–219), 8 GETs, 53 KiB, the same in every variant and build. A no-change poll is 23 ms and 1 GET. The summarizer's refresh p50/p99 mix the two; split them.
- Restart with a populated Foyer cache: open 284 ms (cache open 182 ms) with 1 GET, against 199 ms and 19 GETs with no disk tier and 171 ms and 11 GETs for the old file tier. The disk cache saves GETs, not time. Cache open is 170–280 ms whether empty or populated, about 40 ms more than the old Foyer. Unexplained.
- The write run is one cold pass and cannot test "a new snapshot evicts nothing". About 13.5 extra GETs per commit over the no-commit control, spent on new segments.
- GETs per extra segment in this run: about +2 to open, +2 for a cold first query, +2.6 steady memory-only. The "about 6" on improvements.md is from the earlier G15 run, now labelled as such.

Superseded: in the decision entry at `708cf17`, "Restart with a populated cache: open 36 to 81 ms with 1 GET, against 111 to 231 ms" was measured through the proxy and does not hold on real S3.

The 32 MiB memory tier in steps and QPS was chosen to force reads to the disk tier. Its memory-only rows are not a valid comparison against a disk tier and are not published; a fair one needs a memory tier sized to the working set.

Docs: cache.md wording fixed (warm 0 GETs only with a disk tier holding the working set; per-reader in-flight dedupe). segment-cache.md publishes the supported results and lists what is not measured.

Next:
1. Explain the cache open cost: on the box, no S3, run the ignored test `open_time_by_disk_size` (`src/index/segment_cache.rs`) in a fresh process per measurement at 1, 4 and 16 GiB, empty and full, with and without the metadata disk cache.
2. If the eviction claim should be measured: rerun the write run with a warm pass before the commits and a repeat pass after, counting GETs to pre-commit segments.
3. Summarizer: split commit refreshes from polls; fill `block_mib` for the old shape.
4. Rewrite `website/docs/cost.md` "More segments, more GETs" from these numbers.
5. The open items of the `f1dc8fa` review below.

## 2026-12-21 fixes and review, segment-cache-review@f1dc8fa

Fixes for the review at `594fa81` (merged from `fix-hot` at `1302915` and `fix-bench` at `029d33f`). Single-block hits are zero-copy again and keys are a structured `CacheKey` over an `Arc<str>` (marker layout 2 wipes older dirs). A `LOCK` file allows one cache per dir. Each block is counted once per read, with coalescing gap blocks in `gap_blocks`. Concurrent reads of one metadata object share a fetch. The metadata buffer pool floor is 16 MiB; segments keep 64 MiB. `spock serve` closes caches on SIGTERM. Bench rows carry `retries` and `throttled`; warm modes size each reader's copy to the warmed working set and record copy cost; `summarize-live.py` reads old and new result shapes. `cargo test --offline --locked --features bench,server --no-fail-fast`: 22 targets pass; clippy and fmt clean.

Lead review of `0c9b29f..f1dc8fa`: no blockers, nothing blocks the W1M rerun. Open:
1. Warm-mode auto-sizing does not check the second pass is fully warm (flusher blocks and the submit queue can drop writes at small budgets). Compare pass 2 used bytes and dropped writes with pass 1, or size as used + (flushers + 2) x block.
2. Scale and inflight `fetched` is segment misses (waiters counted, gap blocks excluded), not blocks fetched; rename and add `gap_blocks`. Compare GETs, not misses.
3. `seg_misses_per_q` is not comparable between old (`fetched`) and new result shapes; use `gets_per_q`.
4. Minor: drop without close releases the lock while Foyer may still flush (in-process reopen only); the crash test does not assert recovery and is not a kill; TRD and DESIGN still say a 64 MiB pool for every class and "until a crash test exists"; DESIGN does not mention `gap_blocks` or that `LOCK` enforces one process; how-it-works says separate readers fetch a block once each; the inflight `s3_throttling` label fires on any retry; the summarizer misses open and refresh retries; SIGTERM code is not `cfg(unix)`; two counting edge cases.
5. The hot path (zero-copy, no key allocation) is not yet measured against `56a7a48`.

The harness entry further down uses removed flags (`--segment-max-mib`, `--metadata-cache-mib`, `--variants ram,file-disk`); its run commands are superseded by the box scripts below.

Box run (m6gd.xlarge on-demand, ap-south-1, real S3, Amazon Linux 2023, cache disk on instance-store NVMe). Builds `56a7a48`, `594fa81`, then `f1dc8fa`, each: restart 1 and 8 segments, steps 8 and 1 segments at 32 MiB, QPS 12/48/192 on 8 segments, write on 8 segments. Results: `s3://hevo-iceberg-test/slatesearch/spock/results/cache-w1m/<sha>/`. The baseline's 8-segment steps run failed at 10:27 UTC on one transient S3 connection error ("error sending request", marked temporary); `56a7a48` has no retry, so one error ends a run. The queued step reruns failed runs of the first two builds before building `f1dc8fa`. Box sessions: tmux `bench` (`box-all.sh`) and `next` (`box-next.sh f1dc8fa`); logs `~/all.log`, `~/next.log`.

## 2026-12-21 review, segment-cache-review@594fa81

Lead review of `708cf17..594fa81`: the Foyer-only cache (`fa176f4`, two Foyer caches: segments and metadata) and read retry (`4f2f181`). No blockers. Read path ordering, in-flight dedup, the insert mutex and key immutability (segments, DVs, metadata files, manifests; `root.json` never cached) check out. Full suite and clippy pass on the merge.

Important, to fix before the results are published:
1. `scripts/bench/summarize-live.py` reads the old flat `cache` fields; the new `{segments, metadata}` shape breaks it.
2. Retries are counted as requests but not reported; add `retries` to bench output and flag throttled rows. TRD still says throttling errors are counted apart.
3. Hot path: a key `String` per block lookup and a copy of every single-block hit (the old path was zero-copy). Restore a zero-copy slice and a non-allocating key, and measure warm p50 against `56a7a48`.
4. The decision's numbers were measured on `56a7a48` (32 MiB LRU in front of an 8 MiB Foyer memory tier), not on this design. The harness entry's run commands use removed flags (`--segment-max-mib`, `--metadata-cache-mib`, `--variants ram,file-disk`); treat them as superseded.
5. Nothing stops two processes opening one cache dir; take a `flock`.
6. Each disk-backed class allocates a 64 MiB buffer pool (128 MiB with two flushers' double buffers), outside the memory budget; the metadata class should get a smaller one. Document per-process overhead.
7. Warm-mode copies are full-size per reader; the "served from the page cache" note is unverified and "one device file" is wrong (one file per partition).

Minor: hit and miss counters double count in places and count gap blocks as misses; segment stats are per reader while metadata stats are per process; metadata lost Moka's request coalescing; `--cache-metadata-disk-mib` cannot be 0; `CacheConfig` clones share an opened cache even if sizes are changed; the insert mutex is taken in memory-only mode; old `.blk` files are not cleaned; `spock serve` closes the cache on SIGINT but not SIGTERM; TRD line on metadata sharing one Foyer and `how-it-works.md` diagram are stale; tests to strengthen (server dir reuse asserts nothing about GETs; no two-index sharing test; no crash test; retry under the block cache).

Fixed from the review at `1c9c103`: Foyer hits bypassing RAM, fills on refresh, the fill budget, suffix re-downloads, the refresh test comparing different caches, two disk tiers.

Running: W1M on real S3 from one m6gd.xlarge on-demand box in ap-south-1 (same type and region as the published runs), for `56a7a48` then `594fa81`: restart (1 and 8 segments), steps (8 and 1 segments, 32 MiB memory), QPS (12/48/192, 8 segments), write (8 segments). Scripts are in the session's job dir and on the box (`~/box-setup.sh`, `~/box-matrix.sh`, `~/box-all.sh`); results go to `s3://hevo-iceberg-test/slatesearch/spock/results/cache-w1m/<sha>/`, indexes to `.../bench/cache-w1m/`. The box downloads the staged W1M copy from S3. `594fa81` does not report retries (item 2), so a throttled row there must be read from its log. The hot-path fix (item 3) needs a rerun of the new build.

Next: route items 1 to 7 to engineers; summarize the box results; rerun the fixed build on the same box.

## 2026-12-21 decision, segment-cache-review@708cf17

Foyer becomes Spock's only cache, in the shape SlateDB uses (`FoyerHybridCache`): Foyer's memory tier is the RAM cache and its disk tier is optional. The block cache keeps only its fetch logic (coalescing, in-flight dedup). The file-per-block disk tier, the block cache LRU and the Moka metadata cache are removed.

Why:
- On W1M through the S3 proxy (`56a7a48`, release, 3 repeats), Foyer matched or beat the file tier everywhere measured. Static serving with a 32 MiB RAM cache, steady p50: 10.8 vs 13.1 ms (8 segments), 5.4 vs 9.0 ms (1 segment), both at 0 GETs. Restart with a populated cache: open 36 to 81 ms with 1 GET, against 111 to 231 ms and 4 to 11 GETs for the file tier. (Superseded by 2026-12-21 results and review: not so on real S3.)
- The file tier has no size bound and does not cache Iceberg metadata.
- The user does not want a home-grown cache. RisingWave and SlateDB both use Foyer 0.22.6. RisingWave patches Foyer to an unreleased commit for faster recovery; SlateDB documents silent write drops under default flusher and buffer sizes.
- Cachey (s2) moved off Foyer to its own cache in 0.17.0 and keeps its disk cache ephemeral. Its 16 MiB pages do not fit Spock's small scattered reads, so it is not a candidate.

Also in flight: retry with backoff for throttled reads (a 192 QPS sweep failed on MinIO's 429), sized Foyer flushers and buffers, a block-size marker, Foyer metrics including dropped writes.

The latency proxy (`scripts/bench/delay-proxy.go`) stays. MinIO cannot inject latency, Linux `tc netem` is the standard tool but delays packets rather than requests and is not available on macOS, and the proxy is calibrated against the S3 cold run. On a Linux box, netem with a recalibrated delay is an alternative.

Pending evidence: QPS sweep, write sweep, and a Foyer run with no RAM tier, on `56a7a48` against MinIO with its request limit raised.

## 2026-12-21 review, site-minio-segment-cache-bench@1c9c103

Manager review of the handoff below, before the rework. Tests: `cargo test --features bench,server --test cold` passed 11/11.

### Architecture

- Keep: the SSD cache for Iceberg metadata, deletion vectors and segment footers. It turns a restart on an unchanged snapshot into 1 root GET instead of 26. Object names are UUIDs (`catalog.rs`, `snapshot.rs`, `writer.rs`), so caching by URL is safe.
- Whole-segment fill does not fit the workload. W1M merges to one segment of about 1 GB and a cold query reads about 480 KiB of it. The 4 MiB (or 32 MiB) cutoff never covers the segments that hold the query bytes, and fetching them whole would be about 2,000x the bytes a query needs.
- Disk reuse of segment bytes already existed: `BlockCache` has a disk tier (`the_disk_cache_serves_a_new_reader`). The new cache added a bound and whole-file prefetch, but as a second parallel cache. With both enabled, segment bytes land on disk twice.
- A Foyer hit bypassed the 256 MiB RAM block cache (`directory.rs` `BlobHandle::fetch`), and nothing promoted it into RAM. Each hot read built a key string, copied into a new `Vec`, and may read a 64 KiB chunk for a 2 KiB posting. Likely cause of the SSD reader being slightly slower in the QPS sweep (8 segments: p50 29.8 vs 25.8 ms at 12 QPS). Not verified.
- Fill ran on the refresh path and `insert` waited on `storage().wait()`, which waits for every pending write in the cache. This added 35 to 85 ms to open. The fill budget was per open, and an evicted segment was never refilled, so a long-running reader could fall back to range reads for its whole view.
- Smaller: a cached suffix too short for meta and hotcache re-downloaded the whole object; crash recovery of Foyer is untested; the refresh assertion in `caches_follow_the_root_and_apply_each_snapshots_deletes` compared a reader with the RAM metadata cache to one without.

### Benchmarks

- The write matrix used a debug build, and the QPS sweep did not record its profile.
- The baseline mixed two effects. "Ordinary" was the RAM block cache. "SSD" was prefetch plus disk. Zero query GETs came from prefetch, since the 3 MB corpus fit in RAM. No run had the existing `BlockCache` disk tier as a baseline.
- A fixed 35 ms per request against local MinIO makes bytes free, so the 3 MB vs 47 KB open read was underpriced.
- One run of 24 queries per cell: p95 is about the second-highest sample. Means mixed first-pass misses with steady state.
- The QPS sweep warmed both readers before timing and both made zero GETs, so it could only measure hit-path overhead.
- Open order was fixed (ordinary first). Integrity probes warmed both readers outside the timed steps.

### Insights

- "SSD cut query GETs from 72 to 0" is true but is prefetch, not disk.
- The restart result (1 GET open) is the strongest one and should be measured on S3 against the 193 ms G1 open.
- Under writes, refresh is the bottleneck: 162 refresh GETs with or without the cache, about 13.5 GETs and 7 to 8 serial rounds per commit, p95 260 to 300 ms at 35 ms per request. A reader cache cannot help, since new files are always misses. Fewer rounds per snapshot, or a writer that fills the cache on commit, can.
- With everything in RAM, the cache path costs a little on hits.

### Planned changes

1. Read order RAM block cache, then Foyer, then object store; promote Foyer hits into RAM.
2. Foyer as the bounded disk tier under `BlockCache`, filled per block on a miss, so large segments benefit.
3. Whole-segment prefetch only for small segments, off the refresh path.
4. Benchmarks: release build, latency and bandwidth emulation, baselines RAM-only, `BlockCache` file disk tier and Foyer tier, alternating order, repeats, first pass reported apart from steady state, W1M.

## 2026-12-21 handoff, site-minio-segment-cache-bench@1c9c103

The parts of this entry on whole-segment caching and its benchmarks are qualified by the review above. It includes the SSD metadata and deletion-vector cache, the `livebench` subcommand, the reusable runner, and the smoke results below. The public page marks the W1M comparison as pending. [Public experiment page](../../website/docs/segment-cache.md)

### Verified

- The focused cold test suite passed all 11 tests after the disk metadata and deletion-vector changes. The reopen check requires one root GET on an unchanged snapshot and zero query GETs. [Cold tests](../../tests/cold.rs)
- The nine local MinIO pairs completed using one development build. Each pair used the same index and sequence of 24 queries and alternated reader order. The harness compared complete results, checked updates and deletes after commits, and checked the SSD reader's pinned view. [CSV summary](minio-live-summary.csv)
- For 1, 4, and 8 starting segments, read-only query GETs were 36, 45, and 64 with range reads, versus zero with the SSD cache. All baseline query GETs occurred on the first pass through the 12-query mix. Both readers used zero query GETs on the second pass.
- Starting at eight segments, committing every two queries grew the index to 20 segments. SSD cut query GETs from 72 to 0 and total query-plus-refresh GETs from 234 to 162. Both configurations made 162 refresh GETs. Query work went local, while reading the new snapshots still dominated request count.

### What the run covers

Local MinIO added a fixed 35 ms per HTTP request. The development build used a 16,000-document fixture, a 64 MiB SSD budget, an 8 MiB Foyer RAM tier, and a 4 MiB segment cutoff. Both readers used the default 256 MiB block cache and 8 MiB for immutable metadata in RAM. The harness refreshed before every query and excluded writer I/O and integrity probes from timings. Writes were serialized with queries. The lead review identified that integrity probes can warm both readers outside the timed steps. The summary groups GET, range GET, and HEAD as object-store reads.

### MinIO restart across a commit

| Reader process | Root and snapshot open requests | Document check |
|---|---:|---|
| Empty SSD | 26 | Original document visible |
| Populated SSD, same snapshot | 1 GET | Original document visible |
| First open after commit | 9 | Deleted document absent |
| Populated SSD, new snapshot | 1 GET | Newly added document visible |

The one-request opens had zero range GETs and zero HEAD requests. The check uses clean process shutdown and a separate cache configuration. Raw evidence is at `/tmp/spock-minio-cache-bench/single-build-restart.json`.

### Reproduce

Use an isolated MinIO bucket and its local credentials through the standard AWS environment variables. Set `SPOCK_S3_ENDPOINT` to the local proxy URL. For the prior run the proxy listened on `127.0.0.1:19035` and forwarded to MinIO on `127.0.0.1:19000`.

```sh
cargo build --offline --locked --features bench,server --bins
target/debug/spock-bench fixture --out /tmp/spock-live-data --docs 16000
mkdir -p /tmp/spock-live-results
for segments in 1 4 8; do
  for rate in 0 10 2; do
    target/debug/spock-bench livebench \
      --root s3://spock-live/matrix --data /tmp/spock-live-data \
      --segments "$segments" --write-every "$rate" --queries 24 \
      --out "/tmp/spock-live-results/${segments}-${rate}.json"
  done
done
python3 scripts/bench/summarize-live.py /tmp/spock-live-results/*.json
cargo test --offline --locked --features bench,server --test cold
```

Raw rows and the restart script are under `/tmp/spock-minio-cache-bench/` in `single-build-results/` and `live-restart-single.py`. The repository CSV preserves the aggregated results across session changes.

### Static QPS sweep

Completed two four-second waves per mode at 12, 48, and 192 offered QPS for each of 1, 4, and 8 segments. The readers started warm on a fixed snapshot and alternated run order. The cache directory lived on ext4 via `TMPDIR`. Achieved throughput includes drain time, and p95 includes queueing from scheduled arrival. Both modes sustained within 1% of the offered rate and recorded zero object-store query reads. The CSV reports pooled per-request p95 for each pair of waves. [CSV summary](minio-qps-summary.csv)

To reproduce, use the same MinIO setup and fixture above. Run `spock-bench livebench` for each segment count with `--qps 12,48,192 --qps-secs 4` and a distinct output file. Raw JSON is under `/tmp/spock-minio-cache-bench/qps-results/`.

### Reusable cache runs

The matrix runner, delay proxy, and both CSV summaries now live in [scripts/bench](../../scripts/bench/). The earlier `/tmp` launch files are local run artifacts. Use an existing MinIO bucket and the standard AWS environment variables. In a separate terminal, run the delay proxy if the run needs simulated latency.

```sh
go run scripts/bench/delay-proxy.go -upstream http://127.0.0.1:19000 -delay 35ms
```

Build the benchmark binary, then run a static QPS sweep using a representative dataset. The numbers below are example cache budgets. Size them against the workload's active query blocks and use a disk-backed `TMPDIR` for the local cache.

```sh
cargo build --release --locked --features bench --bin spock-bench
mkdir -p target/bench-scratch
SPOCK_S3_ENDPOINT=http://127.0.0.1:19035 TMPDIR="$PWD/target/bench-scratch" \
  python3 scripts/bench/run-cache.py --bin target/release/spock-bench \
  --root s3://spock-live/larger --data /path/to/benchmark-data \
  --out target/cache-qps --segments 8 32 128 --qps 12,48,192 -- \
  --dataset my-dataset --qps-secs 30 --block-cache-mib 256 \
  --ssd-mib 4096 --segment-max-mib 32
python3 scripts/bench/summarize-live.py --qps target/cache-qps/*.json
```

The data directory needs `batches/<dataset>/load.jsonl[.gz]` and `queries/<dataset>.jsonl`. Use `--query-file` to supply a different query mix. For the original write matrix, use the smoke fixture and pass `--write-every 0 10 2` in place of `--qps`. The mutation workload uses smoke fixture document IDs.

The approximately 3 MB run is a smoke comparison. Its active query blocks fit in RAM, so it cannot establish the benefit of a disk cache under memory pressure. For the next scale run, require the ordinary reader to continue making remote reads after warm-up and choose eligible segment sizes and a disk budget that can hold the intended active segments. A larger index alone can still produce a small query working set.

### Comparable benchmark pending

Use the same staged W1M corpus and Lucene task set as the main benchmarks. The exact load, change batches, and `queries/lq-w1m.jsonl` are identified by checksum in [datasets.tsv](../../scripts/bench/datasets.tsv). Use the staged copy from the existing benchmark pipeline when available. Point the reusable static runner at `--dataset w1m --query-file <data>/queries/lq-w1m.jsonl`. The write sweep currently uses synthetic fixture IDs and needs to replay the staged W1M changes before it can support the W1M comparison.

The public experiment page now lists the W1M performance comparison as pending. The synthetic results remain in this directory as smoke evidence.

## 2026-12-21 harness, cache-bench@ffa2f57 + uncommitted

Branch `cache-bench`. Harness changes: [live.rs](../../src/bench/live.rs), [probe.rs](../../src/bench/probe.rs), [spock-bench.rs](../../src/bin/spock-bench.rs), and [scripts/bench](../../scripts/bench/) (`minio-up.sh`, `minio-down.sh`, `delay-proxy.go`, `run-cache.py`, `summarize-live.py`). The commands below were smoke-tested on the 2,000-document fixture (debug build, alternate proxy port); the W1M runs have not been executed yet.

### What changed

- `livebench --variants ram,file-disk,foyer`: `ram` is the block cache alone, `file-disk` sets `ReaderConfig::disk_cache`, `foyer` sets `segment_cache`. All variants share `--block-cache-mib` and `--metadata-cache-mib` (default 8).
- Each `--repeats` repetition opens fresh readers and rotates the variant order, including the open order and the per-step order.
- Rows carry the pass index over the query list (`pass` 0 is the first, cold pass; later passes are steady state). Nothing warms a reader before timing. Result equality is checked on the results of the timed searches, so it costs no extra reads. `--passes` (default 2) and `--queries` (queries per pass, spread over the list; 0 means all) replace the old total-steps `--queries`.
- `--load-only` loads the dataset in `--segments` batches and prints the index URL. `--index <url>` reuses it for the read-only, QPS and restart modes (`<root>/livebench/<name>`). `--index-name` picks a stable name.
- Write mode (`--write-every N`): smoke keeps the synthetic doc-0 edits and checks. Other datasets replay `--change-file` (default `change-1`) split into `--commits` chunks, one commit every N queries. After each commit every variant must have the writer's snapshot id and return equal results. Pinned views must keep their snapshot id and return the previous query's earlier result (`--skip-pinned-check` turns this off; the check runs after the timed step and adds untimed queries). Write mode loads a fresh index per repetition, because it commits to it; with `--index` it refuses unless `--allow-mutate` is given, and later repetitions then replay on the changed index.
- `--restart`: for each variant, a fresh `spock-bench probe` process with an empty cache directory, a populating process (`--restart-populate` queries), then a fresh process on the populated directory. Open and first-query ms/GETs/bytes are separate. The ram variant has no directory, so its two states are the same configuration. The probe takes `--disk-cache-dir`, `--segment-cache-dir`, `--block-cache-mib`, `--metadata-cache-mib`, `--ssd-mib`, `--segment-max-mib`, `--queries-file`, `--query-count`; its defaults are unchanged for the existing cold phase.
- QPS mode (`--qps`): warm-up is off by default (`--qps-warm true` turns it on). Every (repeat, rate, variant) opens a fresh reader and cache directory and runs `--qps-waves` (default 2) waves; wave 0 is the first (cold) wave, later waves replay the same queries. Rate order rotates per repeat and variant order per rate. A wave uses `rate * qps-secs` queries spread over the query list without repetition when the list is long enough; otherwise the list is cycled and `distinct_queries` and `repetitions_per_query` are recorded per wave. Waves record `total_sum` (sum of hit totals) as a cross-variant sanity value; there is no longer an untimed equality pass.
- Block-cache counters (memory hits, disk hits, ssd hits, fetched) are recorded for every variant at open (`open.cache`), per step row (`cache`, a delta around the query), and per QPS wave (delta). The probe reports `open_cache`, per-query `cache` deltas, and `settings` (including `foyer_memory_mib`, now honored via `--foyer-memory-mib`, default 8). Counters are read explicitly in `report::cache_json`/`cache_delta` and cover `memory_hits`, `disk_hits`, `ssd_hits`, `fetched`; switch to full serialization of `CacheStats` once it derives `Serialize`.
- Open cost is split: `open.ms` is the whole open, `open.cache_open_ms` is `SegmentCache::open` (Foyer only; the file-disk directory is set up inside `Reader::open`), `open.reader_open_ms` is `Reader::open`. Foyer opens also record `open.foyer.{memory_mib,disk_mib}`. `summarize-live.py` prints `open_ms`, `cache_open_ms`, `reader_open_ms`.
- `--restart`: the `populated` state repeats the populating process's first queries (`query_kind` is `repeat`; `empty` is `first`). `--restart-unseen N` adds a `populated-unseen` process that runs N queries from the slice after the populating range (`--restart-populate`), which the populating process has not run. The probe takes `--query-skip` and `--foyer-memory-mib` for this.
- `--segment-max-mib` is still accepted and recorded; it has no meaning once whole-segment prefetch is removed.
- `build.rs` appends `-dirty` to `git_commit` when `git status --porcelain --untracked-files=no` is non-empty (tracked changes only; `src`, `Cargo.toml` and `Cargo.lock` are watched, other tracked edits do not retrigger the build script).
- `summarize-live.py` adds per-repeat p50 min/max (`rep_p50_min`, `rep_p50_max`), cache counters per query, and, for QPS, separate `first_wave` and `later_waves` rows. `run-cache.py` keys cached index URLs by dataset, root and segment count.
- Livebench and probe JSON include `stack`: the contents of `target/bench-tools/stack.json` (override with `SPOCK_BENCH_STACK`) when it exists, besides `--latency-note`.
- Every output JSON records `build_profile`, `git_commit`, dataset, cache settings, `--latency-note`, repetitions and sample counts.

### How to run

```sh
# 1. Stack: MinIO on 127.0.0.1:19000, bucket spock-bench, emulation proxy on 127.0.0.1:19035.
scripts/bench/minio-up.sh -p50 25ms -p99 100ms -mbps 80 -aggregate-mbps 200 -conn-delay 15ms  # prints the exports below
export AWS_ACCESS_KEY_ID=spockbench AWS_SECRET_ACCESS_KEY=spockbench-secret \
       AWS_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true \
       SPOCK_S3_ENDPOINT=http://127.0.0.1:19035

# 2. Release binary, scratch directory on a real disk.
cargo build --release --locked --features bench,server --bins
mkdir -p target/bench-scratch results/w1m
D=$DATA   # directory with batches/ and queries/
NOTE="p50=25ms p99=100ms 80MiB/s localhost"

# 3. Load W1M once (8 segments); prints the index URL.
URL=$(target/release/spock-bench livebench --root s3://spock-bench/w1m --data $D --dataset w1m \
      --segments 8 --load-only --scratch target/bench-scratch | tail -1)

# 4. Read-only steps and static QPS on the loaded index, under memory pressure (32 MiB blocks).
target/release/spock-bench livebench --index $URL --data $D --dataset w1m --query-file $D/queries/lq-w1m.jsonl \
  --scratch target/bench-scratch --latency-note "$NOTE" \
  --block-cache-mib 32 --ssd-mib 4096 --segment-max-mib 64 --queries 500 --passes 3 --repeats 3 \
  --out results/w1m/steps.json
target/release/spock-bench livebench --index $URL --data $D --dataset w1m --query-file $D/queries/lq-w1m.jsonl \
  --scratch target/bench-scratch --latency-note "$NOTE" \
  --block-cache-mib 32 --ssd-mib 4096 --segment-max-mib 64 --qps 12,48,192 --qps-secs 30 --repeats 3 \
  --out results/w1m/qps.json

# 5. Write sweep: replays batches/w1m/change-1 in 10 commits, one commit every 50 queries.
#    Loads a fresh W1M index per repetition (slow); use --repeats 1 first.
target/release/spock-bench livebench --root s3://spock-bench/w1m-write --data $D --dataset w1m --query-file $D/queries/lq-w1m.jsonl \
  --scratch target/bench-scratch --latency-note "$NOTE" \
  --segments 8 --write-every 50 --commits 10 --queries 500 --passes 1 --repeats 1 \
  --block-cache-mib 32 --ssd-mib 4096 --segment-max-mib 64 --out results/w1m/write-50.json

# 6. Restart: fresh processes with empty and populated cache directories.
target/release/spock-bench livebench --index $URL --data $D --dataset w1m --query-file $D/queries/lq-w1m.jsonl \
  --scratch target/bench-scratch --latency-note "$NOTE" --restart \
  --block-cache-mib 32 --ssd-mib 4096 --segment-max-mib 64 --restart-populate 200 --repeats 3 \
  --out results/w1m/restart.json

# 7. Tables (p50/p90/p99, GETs and bytes per query; first pass and steady state apart).
python3 scripts/bench/summarize-live.py results/w1m/*.json

# 8. Stop: prints the proxy's request count and sampled delay percentiles, removes MinIO.
scripts/bench/minio-down.sh            # add --purge to delete the data volume
```

`scripts/bench/run-cache.py` wraps steps 3 to 6 for several segment counts (`--segments 8 32`, `--qps ...`, `--write-every ...`, `--restart`, options after `--` go to livebench) and remembers loaded index URLs in the output directory.

### What the proxy emulates and what it does not

The proxy sits between Spock and MinIO. Each request waits a first-byte delay drawn from a lognormal fitted to `-p50` and `-p99` (`-p99 == -p50` is a fixed delay; `-seed` fixes the sequence), then is forwarded with its headers, Range and SigV4 signature untouched (checked with curl-signed GET, ranged GET and PUT requests, and a wrong secret gets 403). Response bodies stream at `-mbps` per response (`0` is unlimited; measured at 20 MiB/s on a 64 MiB object: 3.2 s). `-aggregate-mbps` is a token bucket shared by all responses (`0` is unlimited); on the smoke stack one 32 MiB GET took 0.80 s and two parallel ones 1.60 s each at 40 MiB/s, versus 0.06 s unlimited. `-conn-delay` adds a delay to the first request of each new client TCP connection (suggested 10-20 ms for TCP+TLS setup); with 100 ms set, one kept-alive connection paid it once and three separate connections paid it each time. SIGINT prints connection and request counts and sampled delay percentiles.

It does not emulate throttling or 503 SlowDown responses, per-prefix request-rate limits, upload bandwidth, real TLS, cross-AZ variance, or anything beyond localhost TCP. `minio-up.sh` requires a native `minio` on PATH unless `MINIO_MODE=docker` is set explicitly (Docker Desktop adds latency of its own). After start it times 50 small ranged GETs on one kept-alive connection, direct and through the proxy, and writes the medians, first-request times, mode and proxy flags to `target/bench-tools/stack.json`; livebench and probe copy that file into their output. Check `proxy.log` for the sampled latencies of each run.

### Not yet verified

- Any W1M run. Query counts and cache budgets above are starting points; a 32 MiB block cache with 8 segments should keep the ordinary reader reading remotely after warm-up, which the first run must confirm.
- Debug builds are fine for the smoke fixture only; results must come from `target/release`.
- The new QPS, restart and cache-counter output was smoke-tested on the fixture with a debug build only; no W1M or release-build livebench run yet. `minio-up.sh` was exercised on an alternate proxy port (`BENCH_PROXY_LISTEN`, `BENCH_PROXY_BIN`, `BENCH_STACK_JSON`); its default-port path is unchanged but was not re-run.
