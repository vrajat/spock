# spock: full-text and log search on object storage

Spock is a stateless full-text and log search engine where object storage (S3) is the only stateful layer. Each index is an Apache Iceberg v3 table of Tantivy segments stored in Puffin files, queried by ephemeral CLI jobs, an embedded Rust library, or `spock serve` over an OpenSearch-compatible HTTP API.

* **Zero-cluster ops:** No ZooKeeper, coordinator, or replicated local disks. `root.json` names the current Iceberg metadata, and winning a conditional write of that pointer is the commit.
* **Proven S3 economics and linear read scaling:** `$141/month` for 100M documents at 10 QPS, `35 ms` p50 warm (`326 ms` p50 cold-start from S3), and `15.7×` QPS scaling across 16 independent readers with zero coordination.
* **Batch and streaming ingest:** Load scheduled batches (`spock load`, including `--append-only`), or stream continuous logs through `POST /_bulk` → `opendata-buffer` → `spock ingest` with seconds-level visibility and crash-safe resume (`spock.last-batch-id`).
* **Built-in log lifecycle:** Hour/day Iceberg timestamp partitioning, timestamp-range pruning, per-partition `LogMergePolicy` compaction (`spock merge`), snapshot expiry, and orphan GC.
* **OpenSearch-compatible subset:** Connect Grafana's stock OpenSearch data source directly to `spock serve` (`_search`, `_msearch`, `_count`, `_cat/indices`, `_mapping`), and push logs from collectors like Vector or Fluent Bit to `POST /_bulk`.

Full documentation, interactive cost calculator, and benchmarks: **[spock.vrajat.com](https://spock.vrajat.com)**.

## Results

Benchmarks on W1M (1M Wikipedia documents, ~1 GB on S3, from one `m6gd.xlarge` in the same region):

| Result | Value |
|---|---|
| First query from a fresh process (p50) | 326 ms |
| S3 GET cost per 1,000 cold queries | $0.0069 |
| Query with a warm disk cache (p50) | 2.0 ms (synthetic) / 35 ms (Natural Questions), no S3 GETs on hit |
| A committed batch visible to readers | about 0.2 s |
| 16 reader processes vs 1, reading from S3 | 15.7× the queries per second, same latency |
| Storage for the index | 1.0 GB, about $0.023 a month |

All targets, percentiles, and methodology are on the [benchmarks page](website/docs/benchmarks/index.md).

## Install

Install the prebuilt binary (Linux/macOS, built with `server` and `ingest` features):

```sh
curl -fsSL https://spock.vrajat.com/install.sh | sh
```

Or run the container image:

```sh
docker run --rm -p 9200:9200 \
  -e SPOCK_ROOT=s3://my-bucket/indexes \
  -e SPOCK_NAMESPACE=prod \
  ghcr.io/vrajat/spock:latest \
  serve --listen 0.0.0.0:9200 --cache-dir /tmp/spock-cache
```

See [Installation](website/docs/installation.md) for version pinning, Docker `_bulk` + `spock ingest` examples, and building from source (`--features server,ingest` vs `--features server`).

## Architecture

```mermaid
flowchart LR
    W["Writer (spock load / spock ingest)"] -->|"PUT segment, delete and<br/>metadata files, then<br/>swap root.json"| S
    subgraph S["Object storage: one Iceberg table per index"]
        direction TB
        R["root.json<br/>(pointer)"]
        M["metadata and manifests"]
        D["segment and delete files<br/>(immutable)"]
    end
    S -->|"range GETs"| R1["Reader: CLI"]
    S -->|"range GETs"| R2["Reader: library"]
    S -->|"range GETs"| R3["Reader: spock serve"]
```

* A batch becomes one Tantivy segment per active partition, stored as Iceberg data files and published atomically in one snapshot. Readers see all of a batch or none of it.
* Updates and deletes write native Tantivy `.del` files in Puffin containers, so existing segments are never rewritten on write; `spock merge` compacts them later using per-partition `LogMergePolicy`.
* A reader opens an index in 5 rounds of parallel range GETs, answers a first query in 3 more, and caches blocks in memory and optionally on local disk.
* Segments are Puffin files, not Parquet, so other Iceberg engines cannot read the documents. Delete blobs are Spock-specific too, not Iceberg-standard deletion vectors.

## Quickstart

A name (a namespace and an index) is a path under a root: `<root>/<namespace>/<index>/`. Names match `[a-z0-9_-]{1,64}`. On S3, credentials come from the usual AWS environment or instance role.

### Batch load & query

```sh
export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
export SPOCK_NAMESPACE=docs

spock create --index articles --timestamp-field @timestamp
spock load   --index articles --batch day1.jsonl --batch-id 1
spock query  --index articles '"object storage" AND iceberg' --k 10
spock query  --index articles tantivy --filter lang=en
spock query  --index articles --dsl q.json            # OpenSearch query DSL
spock get    --index articles a1
spock merge  --index articles                         # then expire and gc
```

A batch id must be greater than the index's last one. Re-running a failed batch is safe; exit code 3 means the batch lost a race to another writer. A batch is `.jsonl`, `.jsonl.gz`, or stdin (`upsert`/`delete` lines or OpenSearch `_bulk` NDJSON).

### Serve & streaming `_bulk` ingest

```sh
# Serve queries and accept OpenSearch _bulk writes into a buffer:
spock serve --root s3://my-bucket/indexes --namespace docs \
  --ingest-index articles --buffer-dir /var/lib/spock/buffer

# Push logs with OpenSearch _bulk:
curl -sS -X POST http://127.0.0.1:9200/articles/_bulk \
  -H 'content-type: application/x-ndjson' \
  --data-binary @bulk.ndjson

# Commit buffered batches into Iceberg:
spock ingest --index articles --buffer-dir /var/lib/spock/buffer
```

Omit `--ingest-index` and `--buffer-*` to run `spock serve` read-only. See the full [Quickstart](website/docs/quickstart.md) for Grafana provisioning and S3 buffer settings.

## Build from source

Rust 1.95+. [mise](https://mise.jdx.dev) installs the toolchain from `mise.toml` (`mise install`).

```sh
cargo build --release --features server,ingest  # CLI, spock serve (_bulk), spock ingest
cargo build --release --features server         # CLI + read-only spock serve
cargo build --release --features bench          # includes spock-bench
make check                                      # fmt-check, test, clippy
```

The site is built with [Zensical](https://zensical.org) through [uv](https://docs.astral.sh/uv/):

```sh
make docs-build  # writes website/site/
make docs-serve  # live preview on http://localhost:8000
make learn-build # writes howsearchengineswork/site/
make learn-serve # learning site preview on http://localhost:8001
```

## Benchmarks

`spock-bench` runs each phase (load, change batches, merge, cold and warm queries, segments, parity, races, storage, reader scaling) as its own process and writes one JSON file per phase:

```sh
SPOCK_HOST=<box address> SPOCK_SSH_KEY=<key.pem> SPOCK_RUN=w1m-s3-1 SPOCK_DATASET=w1m \
  scripts/bench/ec2-run.sh
```

See the comments at the top of `scripts/bench/ec2-run.sh` and `scripts/bench/box-run.sh` for settings.

## Repository

| Path | What |
|---|---|
| `src/` | the library, `spock` CLI, `server` (`_search`, `_bulk`), `ingest` (`opendata-buffer`), and `bench` |
| `tests/` | integration tests; `tests/s3.rs` runs against real S3 |
| `docs/PRD.md`, `docs/TRD.md`, `docs/TASKS.md` | goals, design, and task history |
| `scripts/bench/` | the EC2 bench driver, box script, and dataset table |
| `tools/datasets/` | the dataset converter (`spock-data`) |
| `website/` | the project site ([Zensical](https://zensical.org)); `website/README.md` explains how to build it and redraw the charts |

## What could be better

Hour/day timestamp partitioning, timestamp-range pruning, and per-partition `LogMergePolicy` compaction are implemented. Remaining improvements — automatic background merge scheduling, whole-GET caching of small segments, manifest compaction, and `track_total_hits` — are detailed in [What could be better](website/docs/improvements.md).
