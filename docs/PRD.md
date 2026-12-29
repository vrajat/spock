# PRD: spock

Full-text search indexes that live only on object storage, loaded in batches and queried by ephemeral compute. Apache Iceberg is the storage and metadata layer, and Tantivy is the search library.

## Problem

- Two reasons to serve search from object storage to processes that start, answer and exit:
  - **Cheap hosting:** search embedded in an app or service, paying only for storage and GETs.
  - **Scale:** a corpus that lives on S3 and does not fit one disk.
- Many corpora change in batches, hourly to weekly. They need durable, atomic, incremental loads, not real-time indexing.
- A search index on S3 needs what a table format already gives data: atomic publishes, versions a reader can pin, safe concurrent writers, and standard maintenance (compaction, snapshot expiry, garbage collection).
- spock answers two questions with measurements:
  1. Is Iceberg a good publish, version and maintenance layer for Tantivy indexes on S3?
  2. Do cold, ephemeral readers get low enough latency and cost from it?

## Prior art

| System | What spock takes |
|---|---|
| Quickwit splits: Tantivy on object storage with a hotcache and async warm-up | Read all open-time bytes in one range; warm each query's terms, postings and docs in parallel rounds |
| sql.js-httpvfs: SQLite FTS over HTTP range reads | Headline metric: bytes and round trips per query |
| turbopuffer: namespaces on object storage | Reference cold query: 3–4 object-storage round trips, often ~400 ms; warm BM25 at 1M docs, p50 13 ms |
| Iceberg v3 deletion vectors and Puffin files | Immutable, snapshot-associated deletes; spock stores native Tantivy `.del` payloads rather than Iceberg-standard deletion-vector blobs |

## Roles and workers

| Role | Does |
|---|---|
| Writer | Applies one batch of upserts and deletes and publishes it as one Iceberg snapshot, then exits |
| Reader | Opens a snapshot from S3 through a cache and answers queries and gets; never writes |
| Maintainer | Merges segments, expires snapshots and deletes unreachable and orphan files |

- A worker is a process that runs one or more roles.
- The same library serves three worker shapes:
  - a CLI that runs once and exits;
  - a library embedded in another process;
  - a long-running server.
- Compute keeps no state except caches. Everything durable is on object storage.

## Users

| User | Need |
|---|---|
| Engineering team (primary) | Measured answers to the two questions: latency, requests, cost, freshness and footprint |
| App developer (later) | Point a library or a small server at an index URL; no search cluster |
| Corpus owner (later) | One scheduled job that applies a batch |

## Datasets

| Id | Corpus | Use |
|---|---|---|
| W1M | Wikipedia "wikimedium" (luceneutil `enwiki-20120502-lines-1k`): first 1M docs loaded, the next 110,000 held back as the tail | Main comparison point |
| PMC | PubMed Central articles (Elastic Rally track `pmc`): 564,199 loaded, the last 10,000 held back | Long documents (~40 KB); writer memory |
| W10M | Same Wikipedia file, first 10M docs | Scale point, if time allows |

| Query set | Source | Runs on |
|---|---|---|
| LQ | luceneutil `wikimedium.1M.nostopwords.tasks`: High/Med/Low term, `AndHigh*`, `OrHigh*`, exact phrases | W1M |
| SBG | quickwit search-benchmark-game `queries.txt`: term, intersection, union, phrase | W1M |
| PQ | Term-band queries from PMC's own document frequencies, seeded | PMC |

- **Change batches:** 1% and 10% of a corpus's ids, seeded: 80% updates, 10% deletes, 10% inserts from the tail. The last line is the freshness probe.
- The converted batches and query files live outside the repository, in `$SPOCK_DATA`.

## Goals and success metrics

- **Fresh process:** a new process with empty caches that opens the index and runs one query.
- **Costs:** S3 Standard list prices, $0.0004 per 1,000 GETs and $0.005 per 1,000 PUTs.
- **Setup:** W1M with LQ on S3, from an EC2 box in the same region, unless stated. SBG and PMC are reported alongside.

### Queries

| # | Metric | Target |
|---|---|---|
| G1 | Fresh process: open + first query | p50 < 500 ms |
| G2 | Reads, fresh process: open, then per query (rounds, GETs, bytes) | Open ≤ 5 rounds; per query p50 ≤ 3 rounds, ≤ 20 GETs, ≤ 2 MiB |
| G3 | Warm long-lived reader | p50 < 10 ms, p99 < 50 ms |
| G4 | GET cost per 1,000 cold queries | ≤ $0.01 |
| G5 | Floor: local disk, fresh process; warm | < 100 ms; p50 < 5 ms |
| G6 | Get by id, fresh process | p50 < 500 ms |

Note on G2: a query reads every segment in each of its 3 rounds, so GETs grow with the segment count: about 3 to 4 more per segment (term dictionary, then postings from one or two places), on top of at most 10 for the top-10 stored docs, which lie far apart. Measured on W1M (1M docs, one 2 GB segment merged, or split into N): p50 GETs 12, 17, 28 and 47 at 1, 2, 5 and 10 segments. So the 20-GET target holds up to about 3 segments of that size, and maintenance (merge) keeps segment counts there; smaller segments read fewer scattered places and hold it longer.

### Loads (ephemeral writer on S3)

| # | Metric | Target |
|---|---|---|
| G7 | Initial load, W1M: wall time | < 5 min |
| G8 | 1% batch: start to exit | < 2 min |
| G9 | 10% batch: start to exit | < 5 min |
| G10 | Requests and bytes per batch (GET, PUT, LIST, DELETE) | measured |
| G11 | Freshness: batch start until a fresh reader sees the batch's last op | ≤ G8 + 1 s |
| G12 | Writer peak memory, full PMC load (memory the process holds: macOS `phys_footprint`, Linux anonymous RSS; file-backed pages the OS can drop are not counted) | ≤ configured budget + 25% |
| G13 | Storage on S3 after the 10% batch, before and after maintenance | measured |

### Maintenance and correctness

| # | Metric | Target |
|---|---|---|
| G14 | Merge to one segment after the 10% batch: wall time, bytes read and written | measured |
| G15 | Cold and warm query latency vs segment count (1, 2, 5, 10) | measured |
| G16 | Parity with a single in-memory Tantivy index over the same docs: 200 queries, top 10 | Initial load: 100% up to ties. After change batches: mean overlap ≥ 0.9 against an index of the live docs only (BM25 statistics count deleted docs until a merge, so scores equal one index of the same docs with the same deletes); after a merge: the same matching docs and 100% up to ties, also when merged segments had native delete files (the merge makes their token totals exact; Tantivy would estimate them from quantized fieldnorms) |
| G17 | Readers during 20 loads and merges: errors, mixed-version results | 0, 0 |
| G18 | Two data points on reads. How much one reader on one machine can do: one process with 1, 2, 4, ... queries in flight until throughput stops growing (queries/s, latency, request rate, what saturates). Whether more independent reader processes scale against the same index (1–16 processes). Both from S3 and warm | measured. A POC check on one box, so warm throughput is bounded by the box's CPUs |

Targets are what we expect to reach. The bench report records the real values. A missed target is a finding, not a failure of the POC.

## Functional requirements

### Index and documents

- FR1. An index lives at `<root-url>/<namespace>/<index>/` (`file://` or `s3://`), and its only durable state is under that prefix.
  - A namespace groups indexes, for example by tenant or app. It has no metadata of its own: it is only a prefix, which gives per-namespace IAM, listing, cost reports and bulk delete.
  - Namespaces and indexes can be listed.
  - Names match `[a-z0-9_-]{1,64}`.
- FR2. A document has a string `id`, the full-text fields `title` and `body`, an optional `url`, and optional flat `fields` (string, number or bool) used as exact-match attributes.
- FR3. Configurable analysis per text field: `title` and `body` each select a named analyzer. The default and legacy profile `default-v1` is the simple tokenizer, lower case and tokens over 40 bytes dropped; positions are recorded, so phrase queries work. Built-in presets also expose Tantivy's `default`, `raw`, `whitespace` and `en_stem`, and custom ordered pipelines combine Tantivy's simple, whitespace, raw, regex and n-gram tokenizers with lowercasing, length filtering, ASCII folding, stop-word removal (language lists or explicit words), language stemming, alphanumeric filtering and compound splitting. Each index persists its versioned analyzer definitions and field assignments; index-time analysis is immutable per index, so changing it requires a new index and reindexing. `_id` and attributes keep exact match with the raw tokenizer.

- FR25. Query-time synonym expansion: an index may persist a versioned synonym dictionary in its metadata (`spock.synonyms`, directional rules and symmetric equivalence groups), normalized by each text field's analyzer at query construction. Native text literals/phrases and DSL `match`, `match_phrase`, `match_phrase_prefix` and `multi_match` expand it (phrases as unions of offset-preserving paths, same-position alternatives as disjunctions including under AND), with bounded expansion and defined max-path scoring. Index-time analysis and existing segments are unchanged, so changing the dictionary changes query behavior without reindexing; invalid or unknown-version dictionaries are rejected early. Exact `prefix`, `terms`, `range`, `term` and native `IN` clauses are not expanded.

### Writer

- FR4. A batch is one JSONL file (`.jsonl`, `.jsonl.gz` or stdin) of `upsert` and `delete` lines, with an increasing batch id. A file whose first line is an OpenSearch bulk action is read as `_bulk` NDJSON (`index`, `create`, `delete`).
- FR5. The writer validates the whole batch before writing anything, and reports the first bad line by number.
- FR6. For one `id`, the last line in the batch wins. An upsert replaces the whole document; deleting a missing `id` is not an error.
- FR7. A batch is published as one Iceberg snapshot, atomically: a reader sees all of it or none of it.
- FR8. A batch id not greater than the index's last batch id is refused, unless forced. Re-running a failed batch is safe.
- FR9. Two writers racing on the same index both finish correctly: the second rebases on the first, or exits with "lost race" when its batch id is no longer greater.
- FR10. Writer memory is bounded by configuration plus the batch's distinct ids. It does not grow with document sizes or the index size.

### Reader

- FR11. A reader opens an index at its latest snapshot or at a given snapshot id (time travel). Its results do not change while other roles commit.
- FR12. A query is Tantivy query syntax over `title` and `body`, ranked by BM25 with statistics over the whole snapshot. Optional filters are an AND of exact matches on attributes.
- FR13. A query returns the top `k` hits (1–1,000) with `id`, score and the stored document.
- FR14. Get a document by `id`.
- FR15. Remote reads are range reads through a memory cache and an optional disk cache.
- FR16. A long-lived reader follows the index's latest snapshot and switches without a restart; requests in flight finish on their snapshot.

### Maintainer

- FR17. Merge an index's segments into fewer segments, dropping deleted documents, as one snapshot. A load that commits meanwhile is never lost.
- FR18. Expire snapshots older than an age, keeping the newest `n`. Then delete the files that no kept snapshot references.
- FR19. Delete orphan files (from failed or losing writers) older than a grace period.

### Interfaces

- FR20. CLI: `ls`, `create`, `load`, `analyze`, `query`, `get`, `serve`, `merge`, `expire`, `gc`, `info`, `bench`. Each takes a root URL, namespace and index name, or one index URL.
- FR21. Library API with the same operations, usable from another process.
- FR22. `serve` answers a basic subset of the OpenSearch REST API, so that familiar examples work. A server is bound to one namespace, and one spock index in it is one OpenSearch index. It is not full compatibility.
  - `GET /`: cluster-info response with a version block.
  - `GET|POST /{index}/_search`: `query` with `match`, `match_phrase`, `match_all`, `term` and `bool` (`must`, `should`, `must_not`, `filter`); `size` and `from`. The response has `took`, `timed_out`, `hits.total` (`value`, `relation`), `hits.max_score` and `hits.hits[]` with `_index`, `_id`, `_score` and `_source`.
  - `GET /{index}/_doc/{id}`: `_index`, `_id`, `found`, `_source`.
  - `GET|POST /{index}/_count`.
  - Anything else returns 400 with the OpenSearch error shape, `{"error": {"type", "reason"}, "status"}`.
- FR23. The query DSL translation is in the library, so CLI and embedded users can send the same queries.
- FR24. `bench` runs the benchmark phases on `file://` and `s3://`, writes one JSON result per phase, and skips finished phases after a restart (spot boxes).

## Acceptance criteria

| # | Criterion | How it is checked |
|---|---|---|
| AC1 | Batch rules | Fixture files: each invalid file is rejected with its line number; valid files apply; last line wins per id |
| AC2 | Atomic publish | Kill a writer at each step before the commit; no reader ever sees part of the batch; `gc` removes the leftovers |
| AC3 | Writer race | Two writers from the same snapshot: both batches end up applied in batch-id order, or one exits "lost race"; no doc is lost or duplicated |
| AC4 | Upsert and delete | After a change batch, an updated id returns only its new version and a deleted id returns nothing, before and after a merge |
| AC5 | Parity | G16 on a fixture corpus |
| AC6 | Pinned readers | G17 |
| AC7 | Merge race | A load committing during a merge: both survive |
| AC8 | Expire and gc | After expire and gc, every file a kept snapshot references exists; nothing unreferenced and older than the grace period remains |
| AC9 | Remote reads | The same index from local disk and `s3://` gives the same results |
| AC10 | OpenSearch subset | HTTP tests send fixture requests and check response shapes and status codes; a `_bulk` file gives the same docs as its JSONL twin |
| AC11 | Bench report | `docs/BENCH.md` has G1–G17 on W1M and PMC, with the skipped query categories listed |

## Left for later

- Streaming or real-time writes.
- Vector search, snippets and highlighting, a search UI.
- Reading spock's documents with SQL engines (segments are Puffin files, not Parquet).
- Catalog services (REST, Glue); spock indexes need none.
- Browser (wasm) readers and offline bundles.
