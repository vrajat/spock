# Quickstart: Docker & Kubernetes Logs with Grafana

This guide walks through setting up Spock to store Docker or Kubernetes container logs on object storage and query them from Grafana.

* **Write path:** A log collector writes batches of log lines to a Spock index on object storage (`s3://...` or `file://...`). Batches can be loaded directly with `spock load`, or streamed as OpenSearch `_bulk` requests into a buffer and committed by `spock ingest`.
* **Read path:** `spock serve` runs as a stateless HTTP server in front of object storage, and Grafana connects to it directly using the stock **OpenSearch** data source. With `--ingest-index`, the same server also accepts `_bulk` requests into the buffer; without it, the server is read-only.

## Installation

Use the [install script](installation.md#install-script) to get the prebuilt `spock` binary, or build from source with both the `server` and `ingest` features enabled so the streaming write path is available:

```sh
curl -fsSL https://spock.vrajat.com/install.sh | sh
```

Or build `spock` from source:

```sh
git clone https://github.com/vrajat/spock.git
cd spock
cargo build --release --features server,ingest
```

Both the installed binary and `target/release/spock` contain the CLI (`create`, `load`, `query`, `merge`, `expire`, `gc`), the HTTP server (`serve`, including the `_bulk` endpoints), and the ingest consumer (`ingest`). A `--features server` build has a read-only server and cannot accept `_bulk` or run `spock ingest`; a plain build has only the CLI. See [Installation](installation.md) for Docker, supported platforms, and feature combinations.

## 1. Create a logs index

Point Spock at your object storage root and namespace, then create an index with `--timestamp-field @timestamp`. The timestamp contract enables Grafana's time-range filter, date histogram, and log sorting:

```sh
export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
export SPOCK_NAMESPACE=prod

spock create --index k8s-logs --timestamp-field @timestamp
```

On S3, Spock uses standard AWS environment variables or an instance role for credentials.

## 2. Start `spock serve`

Run `spock serve` bound to the `prod` namespace. Enable `--cache-dir` so repeated queries and refreshes reuse cached segment and metadata blocks on local disk. Add `--ingest-index k8s-logs` and a buffer location to let the same process accept `_bulk` writes into the buffer:

```sh
spock serve \
  --root s3://my-bucket/indexes \
  --namespace prod \
  --listen 0.0.0.0:9200 \
  --cache-dir /var/cache/spock \
  --cache-disk-mib 1024 \
  --ingest-index k8s-logs \
  --buffer-dir /var/lib/spock/buffer
```

`spock serve` is stateless with respect to object storage and never commits writes itself, so you can run multiple replicas behind a load balancer or Kubernetes Service. By default, it checks `root.json` for newly committed log batches every `1000` ms (`--refresh-ms`).

With `--ingest-index`, the server validates `_bulk` requests for that index and appends them to the configured buffer (a local directory or S3 bucket); it does not write to the index or commit index writes. The index must already exist at startup. Use `--buffer-bucket` together with `--buffer-region` instead of `--buffer-dir` to keep the buffer in S3. Without `--ingest-index`, `spock serve` is read-only and rejects `_bulk`. If you only load batches offline with `spock load`, omit the `--ingest-index` and buffer flags.

## 3. Write container logs to Spock

Each log line is a JSON document with `title` (for example, the service or container name), `body` (the log message), `@timestamp` as a top-level epoch-millisecond integer, and exact-match Kubernetes or Docker labels. There are two ways to write documents.

### Batch loads with `spock load`

In JSONL batch files, labels live in a `fields` object:

```json
{"op":"upsert","id":"log-1","title":"api","body":"POST /checkout 504 upstream timeout","@timestamp":1766232179999,"fields":{"namespace":"prod","pod":"api-7d9c","container":"api","level":"error"}}
{"op":"upsert","id":"log-2","title":"worker","body":"Processed payment batch 42 in 18ms","@timestamp":1766232181200,"fields":{"namespace":"prod","pod":"worker-5b12","container":"worker","level":"info"}}
```

Load a batch into the index:

```sh
spock load --index k8s-logs --batch logs.jsonl --batch-id 1
```

Each subsequent `spock load` increments `--batch-id` (`2`, `3`, ...) when it is the only writer on the index. Do not run `spock load` against an index while `spock ingest` is running on it.

### Streaming with `_bulk` and `spock ingest`

For streaming writes, send OpenSearch `_bulk` NDJSON to `spock serve`. In a `_bulk` source line, attributes are flat top-level keys and `@timestamp` is a top-level integer; do not nest a `fields` object:

```json
{"index":{"_id":"log-3"}}
{"title":"api","body":"POST /checkout 504 upstream timeout","@timestamp":1766232185000,"namespace":"prod","pod":"api-7d9c","container":"api","level":"error"}
{"delete":{"_id":"log-2"}}
```

Post the request to the index's `_bulk` endpoint:

```sh
curl -sS -X POST http://localhost:9200/k8s-logs/_bulk \
  -H 'content-type: application/x-ndjson' \
  --data-binary @bulk.ndjson
```

`spock serve` validates the request against the index's schema (including its timestamp contract), appends it to the buffer, and returns an OpenSearch `_bulk` response. Buffered requests are not searchable until a consumer commits them. Run `spock ingest` as a long-running consumer with the same buffer options as the server:

```sh
spock ingest --index k8s-logs --buffer-dir /var/lib/spock/buffer
```

`spock ingest` reads the buffer (using `SPOCK_ROOT` and `SPOCK_NAMESPACE` as above, or `--root` and `--namespace`), builds one segment per buffered batch, and commits it as the next batch id. Pass the same buffer options to both commands: `--buffer-dir`, or `--buffer-bucket` with `--buffer-region`, plus any `--buffer-prefix` or `--buffer-manifest`. Once `spock ingest` commits a batch, `spock serve` sees it after its refresh interval (`--refresh-ms`, default `1000` ms).

Three rules keep the buffer and batch ids consistent:

* The index must already exist before `spock serve --ingest-index` starts or `_bulk` requests are sent.
* `spock ingest` must be the only writer advancing batch ids on the index while it runs. It resumes from the index's last batch id and assumes buffer sequence `n` commits as batch id `n + 1`, so do not run `spock load` or another writer against the index concurrently.
* Do not pass `--append-only` to `spock ingest` for a `_bulk`-fed buffer. `_bulk` accepts delete actions and append-only rejects them, so `spock ingest` exits with an error on that batch without acknowledging it; a restart sees the same batch and fails again.

## 4. Connect Grafana

Add Grafana's stock **OpenSearch** data source (`grafana-opensearch-datasource`) pointing directly at `spock serve` with no plugin and no path prefix:

| Setting | Value |
|---|---|
| URL | `http://<spock-host>:9200` |
| Index / database | `k8s-logs` |
| Time field | `@timestamp` |
| Flavor | `opensearch` |
| Version | `0.1.0` |
| Log message field | `body` |

If you provision Grafana data sources via YAML:

```yaml
apiVersion: 1
datasources:
  - name: Spock Kubernetes Logs
    uid: spock-k8s-logs
    type: grafana-opensearch-datasource
    access: proxy
    url: http://spock:9200
    jsonData:
      database: k8s-logs
      flavor: opensearch
      version: "0.1.0"
      timeField: "@timestamp"
      logMessageField: body
```

Click **Save & test** in Grafana, then open **Explore** and select the `Spock Kubernetes Logs` data source. You can filter by container or label and search log messages using `query_string` syntax — for example:

```text
container:"api" AND timeout
```
