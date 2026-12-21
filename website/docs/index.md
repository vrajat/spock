# spock: full-text search on object storage

This project explores the cost of serving a slow-changing search index.

<div class="grid cards" markdown>

-   <span class="stat">$141 a month</span>

    for 100M documents at 10 queries a second. [Cost](cost.md)

-   <span class="stat">35 ms</span>

    per real question (p50) once a reader's disk cache has warmed. [Segment cache](benchmarks/segment-cache.md)

-   <span class="stat">326 ms</span>

    for a fresh process to open the index on S3 and answer its first query (p50). [Reads](benchmarks/reads.md)

-   <span class="stat">0.2 s</span>

    from commit until readers see a batch, with no errors or mixed versions. [Writes](benchmarks/writes.md)

</div>

Adding readers scales too: 16 reader processes on S3 answered 15.7 times as many queries per second as one, with the same latency. See [Do reads scale?](scale.md).

spock makes the following assumptions:

* Documents are ingested in batches, every 15 minutes or less often.
* Readers are ephemeral and scale with the workload. Each keeps a cache of the blocks it has read, in memory and on local disk.
* The index size is unbounded. The benchmarks ran on 1M documents, about 1 GB, on S3.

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

More in [How it works](how-it-works/index.md).

## Ingestion

```mermaid
flowchart LR
    A["Batch file ready"] --> B["Writer builds a segment<br/>seconds to minutes"] --> C["Commit: swap root.json"] --> D["Readers see the batch<br/>about 0.2 s later"]
```

* A 1% batch (10,001 ops) took 2.1 s on S3, a 10% batch took 19.0 s, and the initial load of 1M documents took 95 s.
* After a commit, a fresh reader sees the batch's last operation about 0.2 s later (213 ms for the 1% batch, 224 ms for the 10% batch).

## Queries

A fresh process with empty caches opens the index and answers its first query in 326 ms at p50 and 459 ms at p99.

A reader that stays up fills its cache as it goes. Over 10,000 [Natural Questions](benchmarks/segment-cache.md#real-questions), a reader with a 1 GiB disk cache went from 12.5 GETs to 0.75 GETs a question, and its p50 from 78 ms to 35 ms. A question that needs nothing from S3 still takes about 27 ms, because spock scores every matching document.

--8<-- "snippets/charts/cache-nq-ends.html"

More in [Benchmarks](benchmarks/index.md).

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

`spock get <id>` fetches one document. `spock ls`, `info`, `merge`, `expire` and `gc` list and maintain indexes. See [How it works](how-it-works/index.md). The batch file format is in [Writes and commits](how-it-works/writes.md#batch-format).
