# spock: full-text and log search on object storage

Spock is a stateless full-text and log search engine where object storage (S3) is the only stateful layer. Stream Docker, Kubernetes, or application logs into `POST /_bulk`, commit them to Apache Iceberg v3 tables of Tantivy segments in Puffin files, and query them from `spock serve` over an OpenSearch-compatible HTTP API.

* **Streaming log ingest on S3:** Ship logs from Vector, Fluent Bit, or any OpenSearch client to `POST /_bulk` → `opendata-buffer` → `spock ingest` for seconds-level search visibility and crash-safe resume (`spock.last-batch-id`), or run offline batch loads with `spock load`.
* **Zero-cluster ops:** No ZooKeeper, coordinator, or replicated local disks. `root.json` names the current Iceberg metadata, and winning a conditional write of that pointer is the commit.
* **Proven S3 economics and linear read scaling:** `$141/month` for 100M documents at 10 QPS, `35 ms` p50 warm (`326 ms` p50 cold-start from S3), and `15.7×` QPS scaling across 16 independent readers with zero coordination.
* **Built-in log lifecycle:** Hour/day Iceberg timestamp partitioning, timestamp-range pruning, per-partition `LogMergePolicy` compaction (`spock merge`), snapshot expiry, and orphan GC.
* **OpenSearch-compatible subset:** Connect Grafana's stock OpenSearch data source directly to `spock serve` (`_search`, `_msearch`, `_count`, `_cat/indices`, `_mapping`), and push logs from collectors straight to `POST /_bulk`.

Full documentation, interactive cost calculator, and benchmarks: **[spock.vrajat.com](https://spock.vrajat.com)**.

## Quickstart: Docker logs in 60 seconds

Start MinIO (S3), `spock-serve`, `spock-ingest`, Vector (tailing `/var/run/docker.sock`), and Grafana with one command:

```sh
git clone https://github.com/vrajat/spock.git
cd spock/deploy/docker-compose
docker compose up -d
```

Open Grafana Explore at `http://localhost:3000/explore` and query your live container logs (`container:"spock-serve" OR timeout`). See the full [Quickstart](website/docs/quickstart.md) for Kubernetes (`deploy/k8s/logs.yaml`), CLI streaming, and Grafana provisioning.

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
    B["Collectors / Clients<br/>(POST /_bulk)"] -->|"buffer"| S3B["opendata-buffer"]
    S3B -->|"consume"| W["spock ingest / spock load"]
    W -->|"PUT segment, delete and<br/>metadata files, then<br/>swap root.json"| S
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

* `spock serve --ingest-index` validates incoming `_bulk` requests and appends them to `opendata-buffer`; `spock ingest` consumes buffered batches, builds Tantivy segments per active partition, and commits atomic Iceberg snapshots. Readers see all of a batch or none of it.
* Updates and deletes write native Tantivy `.del` files in Puffin containers, so existing segments are never rewritten on write; `spock merge` compacts them later using per-partition `LogMergePolicy`.
* A reader opens an index in 5 rounds of parallel range GETs, answers a first query in 3 more, and caches blocks in memory and optionally on local disk.
* Segments are Puffin files, not Parquet, so other Iceberg engines cannot read the documents. Delete blobs are Spock-specific too, not Iceberg-standard deletion vectors.

## Streaming & batch CLI usage

A name (a namespace and an index) is a path under a root: `<root>/<namespace>/<index>/`. Names match `[a-z0-9_-]{1,64}`. On S3, credentials come from the usual AWS environment or instance role.

### Streaming `_bulk` ingest & serve

```sh
export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
export SPOCK_NAMESPACE=prod

spock create --index k8s-logs --timestamp-field @timestamp

# Serve queries and accept OpenSearch _bulk writes into a buffer:
spock serve --listen 0.0.0.0:9200 \
  --ingest-index k8s-logs --buffer-dir /var/lib/spock/buffer

# Push logs with OpenSearch _bulk:
curl -sS -X POST http://127.0.0.1:9200/k8s-logs/_bulk \
  -H 'content-type: application/x-ndjson' \
  --data-binary @bulk.ndjson

# Commit buffered batches into Iceberg:
spock ingest --index k8s-logs --buffer-dir /var/lib/spock/buffer
```

Omit `--ingest-index` and `--buffer-*` to run `spock serve` read-only.

### Offline batch load & query

```sh
spock load   --index k8s-logs --batch day1.jsonl --batch-id 1
spock query  --index k8s-logs '"object storage" AND iceberg' --k 10
spock query  --index k8s-logs tantivy --filter container=api
spock query  --index k8s-logs --dsl q.json            # OpenSearch query DSL
spock get    --index k8s-logs log-1
spock merge  --index k8s-logs                         # then expire and gc
```

A batch id must be greater than the index's last one. Re-running a failed batch is safe; exit code 3 means the batch lost a race to another writer. A batch is `.jsonl`, `.jsonl.gz`, or stdin (`upsert`/`delete` lines or OpenSearch `_bulk` NDJSON).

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
make docs-build
make docs-serve
```
