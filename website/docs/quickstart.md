# Quickstart: Docker & Kubernetes Logs with Grafana

This guide walks through setting up Spock to store Docker or Kubernetes container logs on object storage and query them from Grafana.

* **Write path:** A log collector writes batches of log lines to a Spock index on object storage (`s3://...` or `file://...`).
* **Read path:** `spock serve` runs as a stateless read-only HTTP server in front of object storage, and Grafana connects to it directly using the stock **OpenSearch** data source.

## Installation

Spock is written in Rust. Build the `spock` binary with the `server` feature enabled so it includes `spock serve`:

```sh
git clone https://github.com/vrajat/spock.git
cd spock
cargo build --release --features server
```

This produces `target/release/spock`, which contains the CLI (`create`, `load`, `query`, `merge`, `expire`, `gc`) and the HTTP server (`serve`).

## 1. Create a logs index

Point Spock at your object storage root and namespace, then create an index with `--timestamp-field @timestamp`. The timestamp contract enables Grafana's time-range filter, date histogram, and log sorting:

```sh
export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
export SPOCK_NAMESPACE=prod

spock create --index k8s-logs --timestamp-field @timestamp
```

On S3, Spock uses standard AWS environment variables or an instance role for credentials.

## 2. Write container logs to Spock

Each log line is ingested as a JSONL document with `title` (for example, the service or container name), `body` (the log message), `@timestamp` as a top-level epoch-millisecond integer, and `fields` for exact-match Kubernetes or Docker labels:

```json
{"op":"upsert","id":"log-1","title":"api","body":"POST /checkout 504 upstream timeout","@timestamp":1766232179999,"fields":{"namespace":"prod","pod":"api-7d9c","container":"api","level":"error"}}
{"op":"upsert","id":"log-2","title":"worker","body":"Processed payment batch 42 in 18ms","@timestamp":1766232181200,"fields":{"namespace":"prod","pod":"worker-5b12","container":"worker","level":"info"}}
```

Load a batch into the index:

```sh
spock load --index k8s-logs --batch logs.jsonl --batch-id 1
```

Each subsequent `spock load` increments `--batch-id` (`2`, `3`, ...).

## 3. Start `spock serve`

Run `spock serve` bound to the `prod` namespace. Enable `--cache-dir` so repeated queries and refreshes reuse cached segment and metadata blocks on local disk:

```sh
spock serve \
  --root s3://my-bucket/indexes \
  --namespace prod \
  --listen 0.0.0.0:9200 \
  --cache-dir /var/cache/spock \
  --cache-disk-mib 1024
```

`spock serve` is stateless and never writes to object storage, so you can run multiple replicas behind a load balancer or Kubernetes Service. By default, it checks `root.json` for newly committed log batches every `1000` ms (`--refresh-ms`).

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
