# spock: full-text search on object storage

This project explores the cost of serving a slow-changing search index.

spock makes the following assumptions:

* Documents are ingested in batches, every 15 minutes or less often.
* Readers are ephemeral and scale with the workload.
* The index size is unbounded. The benchmarks test one size: 1M documents, about 1 GB.

Each index is one Apache Iceberg table of Tantivy segments on object storage. There is no server to keep running: a writer is a job that loads a batch and exits, and a reader opens the index straight from S3, answers and can exit.

This is a proof of concept. It stops at the benchmarks below.

## Results

Benchmarks on the POC (1M documents, W1M, on S3, from one m6gd.xlarge box in the same region):

| Result | Value |
|---|---|
| First query from a fresh process (p50) | 326 ms |
| S3 GET cost per 1,000 cold queries | $0.0069 |
| Query with a warm disk cache (p50) | 2.0 ms, no S3 requests |
| A committed batch visible to readers | about 0.2 s |
| 16 reader processes vs 1, reading from S3 | 15.7× the queries per second, same latency |
| Storage for the index | 1.0 GB, about $0.023 a month |

Every goal, with targets and percentiles, is on the [benchmarks page](website/docs/benchmarks/index.md).

## Architecture

```mermaid
flowchart LR
    W["Batch writer<br/>short-lived job"] -->|"PUT segment, delete and<br/>metadata files, then<br/>swap root.json"| S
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

* There is no coordinator, cluster or catalog service. `root.json` names the current Iceberg metadata, and winning a conditional write of that file is the commit.
* A batch becomes one Tantivy segment, stored as one Iceberg data file, published as one snapshot. A reader sees all of a batch or none of it.
* Updates and deletes write native Tantivy `.del` files in Puffin containers, so segments are never rewritten. `merge` rewrites them later.
* A reader opens an index in 5 rounds of parallel range GETs and answers a first query in 3 more. After that it caches blocks in memory and, optionally, on disk.
* Readers never write. They are the CLI, the Rust library, and `spock serve`, which speaks a subset of the OpenSearch API.
* Segments are Puffin files, not Parquet, so other Iceberg engines cannot read the documents. Delete blobs are Spock-specific too, not Iceberg-standard deletion vectors.

## Build

Rust stable. [mise](https://mise.jdx.dev) installs the toolchain from `mise.toml` (`mise install`).

```sh
cargo build --release                      # spock
cargo build --release --features server    # spock, with spock serve
cargo build --release --features bench     # spock-bench as well
```

The binaries are in `target/release/`. Checks:

```sh
make check       # fmt-check, test, clippy
```

The site is built with [Zensical](https://zensical.org) through [uv](https://docs.astral.sh/uv/):

```sh
make docs-build  # writes website/site/
make docs-serve  # live preview on http://localhost:8000
make learn-build # writes howsearchengineswork/site/
make learn-serve # learning site preview on http://localhost:8001
```

## Use

A name (a namespace and an index) is a path under a root: `<root>/<namespace>/<index>/`. Names match `[a-z0-9_-]{1,64}`. On S3, credentials come from the usual AWS environment or instance role.

```sh
export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
export SPOCK_NAMESPACE=docs

spock create --index articles
spock load   --index articles --batch day1.jsonl --batch-id 1
spock query  --index articles '"object storage" AND iceberg' --k 10
spock query  --index articles tantivy --filter lang=en
spock query  --index articles --dsl q.json            # OpenSearch query DSL
spock get    --index articles a1
spock merge  --index articles                         # then expire and gc
```

A batch id must be greater than the index's last one. Re-running a failed batch is safe. Exit code 3 means the batch lost a race to another writer.

A batch is one file, `.jsonl` or `.jsonl.gz`, or standard input:

```json
{"op":"upsert","id":"a1","title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","fields":{"lang":"en","year":2026}}
{"op":"delete","id":"a0"}
```

OpenSearch `_bulk` lines are accepted too. `fields` are flat values that become exact-match attributes.

### Serve

```sh
spock serve --root s3://my-bucket/indexes --namespace docs   # listens on 127.0.0.1:9200
curl -s localhost:9200/articles/_search -H 'content-type: application/json' \
  -d '{"query": {"match": {"body": "iceberg"}}, "size": 3}'
```

The server answers `GET /`, `_search`, `_count` and `_doc/{id}`, and never writes. The supported subset is on the [OpenSearch API page](website/docs/opensearch.md).

## Benchmarks

`spock-bench` runs each phase (load, change batches, merge, cold and warm queries, segments, parity, races, storage, reader scaling) as its own process and writes one JSON file per phase. A rerun skips phases whose file exists.

The S3 runs use an EC2 box driven from a laptop. The box downloads and converts the dataset itself, so no data is copied from the laptop:

```sh
SPOCK_HOST=<box address> SPOCK_SSH_KEY=<key.pem> SPOCK_RUN=w1m-s3-1 SPOCK_DATASET=w1m \
  scripts/bench/ec2-run.sh
```

See the comments at the top of `scripts/bench/ec2-run.sh` and `scripts/bench/box-run.sh` for every setting.

## Repository

| Path | What |
|---|---|
| `src/` | the library, the `spock` CLI, the server (`server` feature) and the bench (`bench` feature) |
| `tests/` | integration tests; `tests/s3.rs` runs against real S3 |
| `docs/PRD.md`, `docs/TRD.md`, `docs/TASKS.md` | goals, design and task history |
| `scripts/bench/` | the EC2 bench driver, the box script and the dataset table |
| `tools/datasets/` | the dataset converter (`spock-data`) |
| `website/` | the project site ([Zensical](https://zensical.org)); `website/README.md` explains how to build it and redraw the charts |

## What could be better

The measurements point to changes that would keep serving cheap as batches pile up: automatic tiered merging, whole reads of small segments, and Iceberg partition pruning, among others. They are described, with prior art and estimates, in [What could be better](website/docs/improvements.md).
