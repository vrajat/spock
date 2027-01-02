# Quickstart: Docker & Kubernetes Logs with Grafana

The fastest way to see Spock in action is **streaming container logs** from Docker or Kubernetes into S3 object storage and querying them in Grafana — with zero ZooKeeper, coordinators, or stateful search nodes.

* **Write path:** A log collector (such as Vector or Fluent Bit) ships container logs to `spock serve`'s OpenSearch `_bulk` endpoint. `spock serve` validates and appends batches to an object-storage buffer (`opendata-buffer`), and `spock ingest` commits them into Apache Iceberg snapshots.
* **Read path:** Stateless `spock serve` replicas query the Iceberg table directly from S3 with a local memory/disk block cache (`Foyer`), and Grafana connects using its stock **OpenSearch** data source.

---

## 1. Docker logs in 60 seconds (Docker Compose)

The repository includes a complete Compose stack in [`deploy/docker-compose/`](https://github.com/vrajat/spock/tree/main/deploy/docker-compose) with MinIO (S3), `spock-serve`, `spock-ingest`, Vector (reading `/var/run/docker.sock`), and a pre-provisioned Grafana instance:

```sh
git clone https://github.com/vrajat/spock.git
cd spock/deploy/docker-compose
docker compose up -d
```

What each service does:

| Service | Role |
|---|---|
| `minio` + `minio-init` | Local S3 object storage (`spock` index bucket + `spock-buffer` WAL bucket). |
| `spock-init` | Runs `spock create --index docker-logs --timestamp-field @timestamp` once. |
| `spock-serve` | Listens on `:9200` for Grafana OpenSearch queries and Vector `_bulk` writes (`--ingest-index docker-logs --buffer-bucket spock-buffer`). |
| `spock-ingest` | Consumes buffered batches from `spock-buffer` and commits Tantivy/Puffin segments to Iceberg. |
| `vector` | Tails Docker container logs from `/var/run/docker.sock` and ships them to `http://spock-serve:9200/docker-logs/_bulk`. |
| `grafana` | Pre-provisioned on `http://localhost:3000` with the stock OpenSearch data source pointed at `spock-serve`. |

Open **Grafana Explore** at [http://localhost:3000/explore](http://localhost:3000/explore) (anonymous admin is enabled in the local Compose stack). Select **Spock Docker Logs** and run a `query_string` search — for example:

```text
container:"spock-serve" OR timeout
```

You can also query `spock-serve` directly over HTTP:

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

On Kubernetes, the same architecture splits cleanly into stateless query/ingest endpoints, one Iceberg committer, and a node-level log collector:

1. Create the index once against your S3 bucket:

    ```sh
    export SPOCK_ROOT=s3://my-bucket/indexes
    export SPOCK_NAMESPACE=prod
    spock create --index k8s-logs --timestamp-field @timestamp
    ```

2. Apply [`deploy/k8s/logs.yaml`](https://github.com/vrajat/spock/blob/main/deploy/k8s/logs.yaml) (update `spock-env` and `--buffer-bucket` to match your buckets and AWS credentials/IRSA):

    ```sh
    kubectl apply -f deploy/k8s/logs.yaml
    ```

This deploys:

* **`spock-serve` (`Deployment`, 2+ stateless replicas + `Service`):** Answers Grafana OpenSearch queries from S3 (cached on `emptyDir`) and accepts `POST /k8s-logs/_bulk` into the S3 buffer.
* **`spock-ingest` (`Deployment`, 1 replica, `Recreate`):** Consumes buffered batches from S3, builds Tantivy segments, and commits Iceberg snapshots.
* **`vector-logs` (`DaemonSet`):** Tails `/var/log/pods` on every node and forwards structured pod logs (`namespace`, `pod`, `container`, `node`, `@timestamp`, `title`, `body`) to `http://spock-serve:9200/k8s-logs/_bulk`.

Point Grafana's stock **OpenSearch** data source (`grafana-opensearch-datasource`) at `http://spock-serve:9200`:

| Setting | Value |
|---|---|
| URL | `http://spock-serve:9200` |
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
    url: http://spock-serve:9200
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

# 1. Create the index with a timestamp contract
spock create --index k8s-logs --timestamp-field @timestamp

# 2. Start spock serve with _bulk enabled
spock serve \
  --listen 0.0.0.0:9200 \
  --cache-dir /var/cache/spock \
  --cache-disk-mib 1024 \
  --ingest-index k8s-logs \
  --buffer-bucket my-buffer-bucket \
  --buffer-region us-east-1

# 3. Start spock ingest to commit buffered batches to Iceberg
spock ingest \
  --index k8s-logs \
  --buffer-bucket my-buffer-bucket \
  --buffer-region us-east-1
```

For local single-node testing without S3, replace `--buffer-bucket ... --buffer-region ...` with `--buffer-dir /var/lib/spock/buffer` on both `spock serve` and `spock ingest`.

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

* The index must already exist before `spock serve --ingest-index` starts or `_bulk` requests are sent.
* `spock ingest` must be the sole writer advancing batch ids on the index while it runs (`spock ingest` marks the index `spock.ingest-managed`; direct `spock load` requires `--force`).
* Do not pass `--append-only` to `spock ingest` for a `_bulk`-fed buffer if clients send `delete` actions (`--append-only` rejects deletes).

---

## 4. Offline batch loads (`spock load`)

For scheduled offline jobs (when `spock ingest` is not managing the index), you can load `.jsonl` or `.jsonl.gz` files directly into Iceberg without a buffer:

```json
{"op":"upsert","id":"log-1","title":"api","body":"POST /checkout 504 upstream timeout","@timestamp":1766232179999,"fields":{"namespace":"prod","pod":"api-7d9c","container":"api","level":"error"}}
```

```sh
spock load --index k8s-logs --batch logs.jsonl --batch-id 1
```

Omit `--ingest-index` and `--buffer-*` on `spock serve` to run the query server read-only.
