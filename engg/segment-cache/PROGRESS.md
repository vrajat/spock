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
