# What is spock?

**spock is full-text search that lives only on object storage: each index is one Apache Iceberg table of Tantivy segments, loaded in batches and queried by processes that start cold, answer and exit.**

!!! warning "Proof of concept"
    spock is a proof of concept. It exists to answer two questions with measurements: is Iceberg a good publish, version and maintenance layer for Tantivy indexes on S3, and do cold, ephemeral readers get low enough latency and cost from it? See the [benchmarks](benchmarks.md) for the answers so far.

## The idea

- An index is a prefix on S3 (or a directory on local disk). Its only durable state is under that prefix.
- The prefix holds an Iceberg v3 table. There is no catalog service: a small file, `metadata/root.json`, names the current metadata.
- Each batch of documents becomes one Tantivy segment, stored as one Iceberg data file. Updates and deletes are Iceberg deletion vectors.
- A batch is published as one snapshot, atomically. A reader sees all of it or none of it.
- A fresh process with empty caches opens the index and runs its first query in a few rounds of parallel range GETs.

| Property | Value |
|---|---|
| Storage | `s3://` or `file://`, one prefix per index |
| Table format | Apache Iceberg v3, unpartitioned, no catalog service |
| Search library | Tantivy 0.27, BM25 over `title` and `body`, phrase queries |
| Writes | Batches of upserts and deletes, one snapshot per batch, last line wins per id |
| Atomic publish | Conditional write of `root.json` (`If-Match` on S3, lock and rename on local disk) |
| Cold start | 5 open rounds, then 3 query rounds |
| Compute state | Caches only. Everything durable is on object storage |
| Interfaces | CLI, Rust library, and a read-only OpenSearch-style server |

## Load and query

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

## Batch format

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

## What happens to a write

```mermaid
flowchart LR
    B[/"Batch file"/] --> P["Plan: validate,<br/>last line wins"]
    P --> R["Resolve ids<br/>in current segments"]
    R --> S["Build one segment<br/>(Puffin file)"]
    R --> D["Write deletion vectors<br/>for replaced and deleted docs"]
    S --> M["Write metadata:<br/>manifests, snapshot"]
    D --> M
    M --> C{"CAS root.json"}
    C -->|"won"| OK(["Published"])
    C -->|"lost"| R
```

- Nothing is visible until the compare-and-swap of `root.json` wins. A writer that dies earlier leaves files nobody references, and `gc` removes them.
- A writer that loses the swap re-reads the root and resolves its ids again, or exits with "lost race" if its batch id is no longer greater.

## What happens to a cold query

```mermaid
flowchart LR
    subgraph open["Open: 5 rounds"]
        direction LR
        o1["1. root.json"] --> o2["2. metadata"] --> o3["3. manifest list"] --> o4["4. manifests"] --> o5["5. segment suffixes<br/>and DVs"]
    end
    subgraph query["Query: 3 rounds"]
        direction LR
        q1["1. term blocks"] --> q2["2. postings"] --> q3["3. top-k docs"]
    end
    open --> query
```

- Each round is a set of parallel GETs. Open reads each segment's footer and hotcache with one range GET.
- The search itself runs on cached blocks and makes no requests.
- A warm reader keeps its blocks and re-checks `root.json` on a timer (the server: at most once per refresh interval), so its queries do no other metadata reads.
