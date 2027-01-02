# spock: full-text and log search on object storage

Spock is a stateless full-text and log search engine where object storage (S3) is the only stateful layer. Each index is an Apache Iceberg v3 table of Tantivy segments stored in Puffin files, queried by ephemeral CLI jobs, an embedded Rust library, or `spock serve` over an OpenSearch-compatible HTTP API.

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

Adding readers scales linearly: 16 reader processes on S3 answered 15.7 times as many queries per second as one, with the same latency. See [Do reads scale?](scale.md).

## Why Spock

* **Zero-cluster operations:** There is no coordinator, ZooKeeper, or replicated local disk. `root.json` names the current Iceberg metadata, and winning a conditional write of that pointer is the commit.
* **Batch and streaming ingest:** Load scheduled batches (`spock load`, including `--append-only`), or stream continuous logs through `POST /_bulk` → `opendata-buffer` → `spock ingest` with seconds-level visibility and crash-safe resume.
* **Built-in log lifecycle:** Hour/day Iceberg timestamp partitioning, timestamp-range pruning, per-partition `LogMergePolicy` compaction (`spock merge`), snapshot expiry, and orphan GC.
* **Drop-in OpenSearch subset:** Connect Grafana's stock OpenSearch data source directly to `spock serve`, and push logs from collectors like Vector or Fluent Bit to `POST /_bulk`.
* **Stateless, cache-backed readers:** Cold processes open an index in 5 rounds of parallel range GETs; warm `spock serve` replicas cache hot blocks in memory and on local disk.

Ready to run it? Start with [Installation](installation.md) or jump straight into [Quickstart](quickstart.md).

## Architecture

Each index is one Apache Iceberg table of Tantivy segments under one prefix on object storage. Writers and readers share only immutable files and one small pointer file, `root.json`.

<figure>
  <img src="assets/diagrams/architecture.png" width="720" height="528" alt="A batch writer, a short-lived job, PUTs segment, delete, and metadata files and then swaps root.json. Object storage holds one Iceberg table per index: the root.json pointer, metadata and manifests, and immutable segment and delete files. Three kinds of reader, the CLI, the library, and spock serve, read it with GETs.">
</figure>

* A batch becomes one Tantivy segment per active partition, stored as Iceberg data files and published in one atomic snapshot. Readers see all of a batch or none of it.
* Updates and deletes write native Tantivy `.del` files in Puffin containers, so existing segments are never rewritten on write. `spock merge` compacts them later.
* Readers never commit to Iceberg. They are the CLI, the Rust library, and `spock serve` (which only appends to the ingest buffer when `_bulk` is enabled).
* Segments are Puffin files, not Parquet, so other Iceberg engines cannot read the documents. Delete blobs are Spock-specific too, not Iceberg-standard deletion vectors.

More in [Architecture](architecture.md).

## Ingestion

<figure>
  <img src="assets/diagrams/ingestion.png" width="720" height="198" alt="Four steps: the batch file is ready, the writer builds a segment in seconds to minutes, the commit swaps root.json, and readers see the batch about 0.2 seconds later.">
</figure>

* A 1% batch (10,001 ops) took 2.1 s on S3, a 10% batch took 19.0 s, and the initial load of 1M documents took 95 s.
* After a commit, a fresh reader sees the batch's last operation about 0.2 s later (213 ms for the 1% batch, 224 ms for the 10% batch).

## Queries

A fresh process with empty caches opens the index and answers its first query in 326 ms at p50 and 459 ms at p99.

A reader that stays up fills its cache as it goes. Over 10,000 [Natural Questions](benchmarks/segment-cache.md#real-questions), a reader with a 1 GiB disk cache went from 12.5 GETs to 0.75 GETs a question, and its p50 from 78 ms to 35 ms. A question that needs nothing from S3 still takes about 27 ms, because spock scores every matching document.

--8<-- "snippets/charts/cache-nq-ends.html"

More in [Benchmarks](benchmarks/index.md).
