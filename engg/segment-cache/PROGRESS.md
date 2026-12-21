# Segment cache progress

Entries are newest first. Each heading names the date, the kind of entry, and the commit it describes as `branch@sha`, with `+ uncommitted` when it covers changes not yet committed. Reviews cite the commit they reviewed. When a later entry overturns an earlier one, mark the earlier one `Superseded by <heading>` instead of editing its findings.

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

## Benchmark harness (cache-bench)

Branch `cache-bench`. Harness changes: [live.rs](../../src/bench/live.rs), [probe.rs](../../src/bench/probe.rs), [spock-bench.rs](../../src/bin/spock-bench.rs), and [scripts/bench](../../scripts/bench/) (`minio-up.sh`, `minio-down.sh`, `delay-proxy.go`, `run-cache.py`, `summarize-live.py`). The commands below were smoke-tested on a 4,000-document fixture; the W1M runs have not been executed yet.

### What changed

- `livebench --variants ram,file-disk,foyer`: `ram` is the block cache alone, `file-disk` sets `ReaderConfig::disk_cache`, `foyer` sets `segment_cache`. All variants share `--block-cache-mib` and `--metadata-cache-mib` (default 8).
- Each `--repeats` repetition opens fresh readers and rotates the variant order, including the open order and the per-step order.
- Rows carry the pass index over the query list (`pass` 0 is the first, cold pass; later passes are steady state). Nothing warms a reader before timing. Result equality is checked on the results of the timed searches, so it costs no extra reads. `--passes` (default 2) and `--queries` (queries per pass, spread over the list; 0 means all) replace the old total-steps `--queries`.
- `--load-only` loads the dataset in `--segments` batches and prints the index URL. `--index <url>` reuses it for the read-only, QPS and restart modes (`<root>/livebench/<name>`). `--index-name` picks a stable name.
- Write mode (`--write-every N`): smoke keeps the synthetic doc-0 edits and checks. Other datasets replay `--change-file` (default `change-1`) split into `--commits` chunks, one commit every N queries. After each commit every variant must have the writer's snapshot id and return equal results. Pinned views must keep their snapshot id and return the previous query's earlier result (`--skip-pinned-check` turns this off; the check runs after the timed step and adds untimed queries). Write mode loads a fresh index per repetition, because it commits to it; with `--index` it refuses unless `--allow-mutate` is given, and later repetitions then replay on the changed index.
- `--restart`: for each variant, a fresh `spock-bench probe` process with an empty cache directory, a populating process (`--restart-populate` queries), then a fresh process on the populated directory. Open and first-query ms/GETs/bytes are separate. The ram variant has no directory, so its two states are the same configuration. The probe takes `--disk-cache-dir`, `--segment-cache-dir`, `--block-cache-mib`, `--metadata-cache-mib`, `--ssd-mib`, `--segment-max-mib`, `--queries-file`, `--query-count`; its defaults are unchanged for the existing cold phase.
- Every output JSON records `build_profile`, `git_commit`, dataset, cache settings, `--latency-note`, repetitions and sample counts.

### How to run

```sh
# 1. Stack: MinIO on 127.0.0.1:19000, bucket spock-bench, emulation proxy on 127.0.0.1:19035.
scripts/bench/minio-up.sh -p50 25ms -p99 100ms -mbps 80     # prints the exports below
export AWS_ACCESS_KEY_ID=spockbench AWS_SECRET_ACCESS_KEY=spockbench-secret \
       AWS_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true \
       SPOCK_S3_ENDPOINT=http://127.0.0.1:19035

# 2. Release binary, scratch directory on a real disk.
cargo build --release --locked --features bench,server --bins
mkdir -p target/bench-scratch results/w1m
D=/Users/rajatvenkatesh/personal/slatesearch-data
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

The proxy sits between Spock and MinIO. Each request waits a first-byte delay drawn from a lognormal fitted to `-p50` and `-p99` (`-p99 == -p50` is a fixed delay; `-seed` fixes the sequence), then is forwarded with its headers, Range and SigV4 signature untouched (checked with curl-signed GET, ranged GET and PUT requests, and a wrong secret gets 403). Response bodies stream at `-mbps` per response (`0` is unlimited; measured at 20 MiB/s on a 64 MiB object: 3.2 s). SIGINT prints request count and sampled delay percentiles.

It does not emulate throttling or 503 SlowDown responses, per-prefix request-rate limits, upload bandwidth, TLS or connection setup, cross-AZ variance, or anything beyond localhost TCP. Local MinIO in Docker for Mac tops out near 40 MiB/s per stream through the proxy (an unthrottled 64 MiB GET took 1.5 s), so a `-mbps` above that is not reached. Check `proxy.log` for the sampled latencies of each run.

### Not yet verified

- Any W1M run. Query counts and cache budgets above are starting points; a 32 MiB block cache with 8 segments should keep the ordinary reader reading remotely after warm-up, which the first run must confirm.
- Debug builds are fine for the smoke fixture only; results must come from `target/release`.
- Foyer restart behavior with the other engineer's cache rework; the harness only calls `SegmentCache::open` and `close`.
