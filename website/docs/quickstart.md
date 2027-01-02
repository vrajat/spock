# Quickstart: Docker & Kubernetes Logs with Grafana

The fastest way to see Spock in action is **streaming container logs** from Docker or Kubernetes into S3 object storage and querying them in Grafana — with zero ZooKeeper, coordinators, or stateful search nodes.

* **Write path:** One `spock serve --writer` process accepts `_bulk` writes from a log collector (such as Vector or Fluent Bit), buffers batches in object storage (`opendata-buffer`), commits them to Apache Iceberg snapshots with an in-process `spock ingest` runner, and runs periodic `merge`/`expire`/`gc` maintenance on the index.
* **Read path:** Stateless read-only `spock serve` replicas query the Iceberg table directly from S3 with a local memory/disk block cache (`Foyer`), and Grafana connects using its stock **OpenSearch** data source.

---

## 1. Docker logs in 60 seconds (Docker Compose)

The repository includes a complete Compose stack in [`deploy/docker-compose/`](https://github.com/vrajat/spock/tree/main/deploy/docker-compose) with MinIO (S3), `spock` (writer + in-process ingest + maintenance), Vector (reading `/var/run/docker.sock`), and a pre-provisioned Grafana instance:

```sh
git clone https://github.com/vrajat/spock.git
cd spock/deploy/docker-compose
docker compose up -d
```

What each service does:

| Service | Role |
|---|---|
| `minio` + `minio-init` | Local S3 object storage (`spock` index bucket + `spock-buffer` WAL bucket). |
| `spock` | Single writer: listens on `:9200` for Grafana OpenSearch queries and Vector `_bulk` writes (`serve --writer --ingest-index docker-logs --buffer-bucket spock-buffer --buffer-region us-east-1`), creates the `docker-logs` index if missing, commits buffered batches to Iceberg in-process, and runs periodic `merge`/`expire`/`gc` maintenance. |
| `vector` | Tails Docker container logs from `/var/run/docker.sock` and ships them to `http://spock:9200/docker-logs/_bulk`. |
| `grafana` | Pre-provisioned on `http://localhost:3000` with the stock OpenSearch data source pointed at `spock`. |

Open **Grafana Explore** at [http://localhost:3000/explore](http://localhost:3000/explore) (anonymous admin is enabled in the local Compose stack). Select **Spock Docker Logs** and run a `query_string` search — for example:

```text
container:"spock" OR timeout
```

You can also query `spock` directly over HTTP:

```sh
curl -sS -X POST http://localhost:9200/docker-logs/_search \
  -H 'content-type: application/json' \
  -d '{"query":{"query_string":{"query":"*"}},"size":5}'
```

When you are done:

```sh
docker compose down -v
```

---

## 2. Kubernetes pods ingestion

On Kubernetes, the same architecture splits cleanly into one writer that ingests and commits, stateless read-only query replicas, and a node-level log collector:

1. Apply [`deploy/k8s/logs.yaml`](https://github.com/vrajat/spock/blob/main/deploy/k8s/logs.yaml) (update `spock-env` and `--buffer-bucket` to match your buckets and AWS credentials/IRSA):

    ```sh
    kubectl apply -f deploy/k8s/logs.yaml
    ```

The writer creates the `k8s-logs` index on startup if it is missing, with a `@timestamp` timestamp contract (pass `--timestamp-field` to use a different field; it applies only when creating).

This deploys:

* **`spock-writer` (`Deployment`, 1 replica, `Recreate`, + `Service`):** The sole writer. Accepts `POST /k8s-logs/_bulk` into the S3 buffer, creates the index if missing, runs the in-process `spock ingest` runner to build Tantivy segments and commit Iceberg snapshots, and runs periodic maintenance.
* **`spock-reader` (`Deployment`, 2+ stateless read-only replicas + `Service`):** Answers Grafana OpenSearch queries from S3 (cached on `emptyDir`) using plain `spock serve --listen 0.0.0.0:9200 --cache-dir /var/cache/spock` with no writer, ingest, or buffer flags.
* **`vector-logs` (`DaemonSet`):** Tails `/var/log/pods` on every node and forwards structured pod logs (`namespace`, `pod`, `container`, `node`, `@timestamp`, `title`, `body`) to `http://spock-writer:9200/k8s-logs/_bulk`.

Point Grafana's stock **OpenSearch** data source (`grafana-opensearch-datasource`) at `http://spock-reader:9200`:

| Setting | Value |
|---|---|
| URL | `http://spock-reader:9200` |
| Index / database | `k8s-logs` |
| Time field | `@timestamp` |
| Flavor | `opensearch` |
| Version | `0.1.0` |
| Log message field | `body` |

```yaml
apiVersion: 1
datasources:
  - name: Spock Kubernetes Logs
    uid: spock-k8s-logs
    type: grafana-opensearch-datasource
    access: proxy
    url: http://spock-reader:9200
    jsonData:
      database: k8s-logs
      flavor: opensearch
      version: "0.1.0"
      timeField: "@timestamp"
      logMessageField: body
```

---

## 3. Running the streaming pipeline from the CLI

If you want to run the streaming pipeline directly with the `spock` binary (see [Installation](installation.md)):

```sh
export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
export SPOCK_NAMESPACE=prod

# Start the writer: creates k8s-logs if missing, then serves _bulk,
# ingest commits, queries, and periodic maintenance
spock serve \
  --listen 0.0.0.0:9200 \
  --cache-dir /var/cache/spock \
  --ingest-index k8s-logs \
  --buffer-bucket my-buffer-bucket \
  --buffer-region us-east-1 \
  --writer
```

The writer creates the target index if it is missing, using a `@timestamp` timestamp contract by default (`--timestamp-field` overrides it and is used only when creating). It also runs `merge`/`expire`/`gc` maintenance every 60 seconds by default; pass `--maintenance-secs 0` to disable maintenance.

Read replicas use plain `spock serve --listen 0.0.0.0:9200 --cache-dir /var/cache/spock` without `--writer`, `--ingest-index`, or `--buffer-*` flags; point Grafana at them instead of the writer.

For local single-node testing without S3, replace `--buffer-bucket ... --buffer-region ...` with `--buffer-dir /var/lib/spock/buffer` on the writer.

Each `_bulk` document requires `title`, `body`, `@timestamp` (epoch milliseconds), and `_id` on the action line:

```json
{"index":{"_id":"log-3"}}
{"title":"api","body":"POST /checkout 504 upstream timeout","@timestamp":1766232185000,"namespace":"prod","pod":"api-7d9c","container":"api","level":"error"}
{"delete":{"_id":"log-2"}}
```

```sh
curl -sS -X POST http://localhost:9200/k8s-logs/_bulk \
  -H 'content-type: application/x-ndjson' \
  --data-binary @bulk.ndjson
```

Three rules keep the buffer and batch ids consistent:

* The writer creates the index if missing with a `@timestamp` timestamp contract (`--timestamp-field` overrides it for creation; an existing index keeps its contract).
* The writer (`spock serve --writer` or an external `spock ingest`) must be the sole writer advancing batch ids on the index while it runs (`spock serve --writer` marks the index `spock.ingest-managed`; direct `spock load` requires `--force`). Do not run a separate `spock ingest` against the same buffer.
* Do not pass `--append-only` to an external `spock ingest` for a `_bulk`-fed buffer if clients send `delete` actions (`--append-only` rejects deletes).

---

## 4. Offline batch loads (`spock load`)

For scheduled offline jobs (when the writer or `spock ingest` is not managing the index), you can load `.jsonl` or `.jsonl.gz` files directly into Iceberg without a buffer:

```json
{"op":"upsert","id":"log-1","title":"api","body":"POST /checkout 504 upstream timeout","@timestamp":1766232179999,"fields":{"namespace":"prod","pod":"api-7d9c","container":"api","level":"error"}}
```

```sh
spock load --index k8s-logs --batch logs.jsonl --batch-id 1
```

Omit `--writer`, `--ingest-index`, and `--buffer-*` on `spock serve` to run a stateless read-only replica.
