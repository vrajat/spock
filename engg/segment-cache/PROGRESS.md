# Segment cache progress

## 2026-12-21 handoff

Handoff branch `site-minio-segment-cache-bench`. It includes the SSD metadata and deletion-vector cache, the `livebench` subcommand, the reusable runner, and the smoke results below. The public page marks the W1M comparison as pending. [Public experiment page](../../website/docs/segment-cache.md)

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
