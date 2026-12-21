# spock: full-text search on object storage

This project explores the cost of serving a slow-changing search index.

spock makes the following assumptions:

* Documents are ingested in batches, every 15 minutes or less often.
* Readers are ephemeral and scale with the workload.
* The index size is unbounded. The benchmarks test one size: 1M documents, about 1 GB.

Benchmarks on a POC (1M documents, W1M, on S3) show that:

<div class="grid cards" markdown>

-   <span class="stat">326 ms</span>

    for the first query from a fresh process (p50), reading the index straight from S3.

-   <span class="stat">$0.0069</span>

    in S3 GET requests per 1,000 cold queries.

-   <span class="stat">2.0 ms</span>

    per query (p50) once a reader has a warm disk cache, with no S3 requests.

-   <span class="stat">0.2 s</span>

    for a committed batch to become visible to readers, with no errors or mixed versions while 4 readers queried through 20 loads and 10 merges.

</div>

Adding readers scales: 16 reader processes on S3 answered 15.7 times as many queries per second as one, with the same latency. See [Do reads scale?](scale.md).

## Architecture

Each index is one Apache Iceberg table of Tantivy segments under one prefix on object storage. The writer and the readers share only immutable files and one small pointer file, `root.json`.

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

The design decisions:

* There is no coordinator, cluster or catalog service. `root.json` names the current Iceberg metadata, and winning a conditional write of that file is the commit.
* A batch becomes one Tantivy segment, stored as one Iceberg data file, published as one snapshot. A reader sees all of a batch or none of it.
* Updates and deletes write native Tantivy `.del` files in Puffin containers, so segments are never rewritten. `merge` rewrites them later.
* A reader opens an index in 5 rounds of parallel range GETs and answers a first query in 3 more. After that it caches blocks in memory and, optionally, on disk.
* Readers never write. They are the CLI, the Rust library, and `spock serve`, which speaks a subset of the OpenSearch API.
* Segments are Puffin files, not Parquet, so other Iceberg engines cannot read the documents. Delete blobs are Spock-specific too, not Iceberg-standard deletion vectors.

More in [How it works](how-it-works.md).

## Ingestion

```mermaid
flowchart LR
    A["Batch file ready"] --> B["Writer builds a segment<br/>seconds to minutes"] --> C["Commit: swap root.json"] --> D["Readers see the batch<br/>about 0.2 s later"]
```

* A 1% batch (10,001 ops) took 2.1 s on S3, a 10% batch took 19.0 s, and the initial load of 1M documents took 95 s.
* After a commit, a fresh reader sees the batch's last operation about 0.2 s later (213 ms for the 1% batch, 224 ms for the 10% batch).

## Cold and warm queries

A cold query runs in a fresh process with empty caches: open the index, then query. A warm query runs in a long-lived reader that has filled its cache.

--8<-- "snippets/charts/cold-vs-warm.html"

Cold, the p50 is 326 ms and the p99 is 459 ms. Warm, the p50 is 2.0 ms and the p99 is 14.1 ms, from 10,000 measured queries with 0 S3 requests. The axis is logarithmic. Details are on the [benchmarks](benchmarks.md) page.

## Try it

A name (a namespace and an index) is a path under a root: `<root>/<namespace>/<index>/`. Names match `[a-z0-9_-]{1,64}`.

=== "Create"

    ```sh
    export SPOCK_ROOT=s3://my-bucket/indexes   # or file:///var/lib/spock
    export SPOCK_NAMESPACE=docs

    spock create --index articles
    ```

=== "Load a batch"

    ```sh
    spock load --index articles --batch day1.jsonl --batch-id 1
    spock load --index articles --batch day2.jsonl.gz --batch-id 2
    ```

    A batch id must be greater than the index's last one. Re-running a failed batch is safe. Exit code 3 means the batch lost a race to another writer.

=== "Query"

    ```sh
    spock query --index articles '"object storage" AND iceberg' --k 10
    spock query --index articles tantivy --filter lang=en
    ```

    Queries use Tantivy query syntax over `title` and `body`. `--filter k=v` adds an exact match on an attribute.

=== "Query with the OpenSearch DSL"

    ```sh
    cat > q.json <<'JSON'
    {"query": {"bool": {
        "must":   {"match": {"body": "iceberg tantivy"}},
        "filter": {"term": {"attrs.lang": "en"}}}},
     "size": 5}
    JSON
    spock query --index articles --dsl q.json
    ```

    Prints the `_search` response as JSON.

=== "Serve"

    ```sh
    spock serve --root s3://my-bucket/indexes --namespace docs
    curl -s localhost:9200/articles/_search -H 'content-type: application/json' \
      -d '{"query": {"match": {"body": "iceberg"}}, "size": 3}'
    ```

    See [OpenSearch API](opensearch.md). The server is built with the `server` feature and never writes.

`spock get <id>` fetches one document. `spock ls`, `info`, `merge`, `expire` and `gc` list and maintain indexes. See [How it works](how-it-works.md).

### Batch format

A batch is one file: `.jsonl`, `.jsonl.gz`, or standard input. The first line decides the format.

=== "JSONL"

    ```json
    {"op":"upsert","id":"a1","title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","fields":{"lang":"en","year":2026}}
    {"op":"delete","id":"a0"}
    ```

    - `id`, `title`, `body` and `url` are strings. `id` is not empty.
    - `fields` is an object of flat values (string, number or bool). They become exact-match attributes.
    - Unknown keys and blank lines are errors.

=== "_bulk"

    ```json
    {"index":{"_id":"a1"}}
    {"title":"Iceberg on S3","body":"Tables without a catalog.","url":"https://example.com/a1","lang":"en","year":2026}
    {"delete":{"_id":"a0"}}
    ```

    - A file whose first line is an OpenSearch bulk action (`index`, `create`, `delete`) is read as `_bulk` NDJSON.
    - `title`, `body` and `url` are document fields. Every other key becomes an attribute.
    - `update` is rejected.

The whole batch is validated before anything is written, and the first bad line is reported by number. For one `id`, the last line wins. An upsert replaces the whole document, and deleting a missing `id` is not an error.
