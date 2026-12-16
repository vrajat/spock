# PRD: spock

## Goal

Full-text search over an Apache Iceberg table. Parquet data files hold the documents, and each data file has a Tantivy index. A reader pinned to an Iceberg snapshot always sees the indexes for exactly the data files in that snapshot.

The POC must be complete enough to write a POC doc and to answer the benchmark questions below on W1M and PMC.

## Roles

| Role | Does | Never does |
|---|---|---|
| Writer | Appends documents. Each commit is one Iceberg snapshot that adds data files and their indexes together. | Rewrite or delete files. |
| Reader | Pins one snapshot, runs BM25 top-k with an optional filter, returns stored fields or full rows. | Write anything. |
| Maintainer | Compacts small data files together with their indexes, expires snapshots and deletes unreachable and orphan files. | Add new documents. |

Each role is a library type and a CLI subcommand, so the roles can run as separate processes against the same table.

## Functional requirements

- FR1. One table schema: `id` (string), `title` (string), `body` (string), `date` (date, nullable).
- FR2. A writer commit adds one or more data files. Each data file has its own Tantivy index. The commit is one Iceberg snapshot.
- FR3. No snapshot references a data file whose index is missing or incomplete.
- FR4. Several writers can commit to the same table at once. A conflicting commit retries, and no acknowledged commit is lost.
- FR5. Writer memory is bounded by configuration (index heap and row buffer). It does not grow with the input size or the commit size.
- FR6. A writer records its input offset in the same commit as its data. A restarted writer resumes from that offset, without duplicating or skipping documents.
- FR7. A reader pins a snapshot: the latest one, or one given by id. Its results do not change while other roles commit.
- FR8. Queries use Tantivy query syntax over `title` and `body`. Phrase queries work.
- FR9. Scores use BM25 statistics summed over all searched indexes. An unfiltered query over many indexes gives the same scores as one index over the same documents.
- FR10. An optional `date` range filter. It prunes data files by Iceberg column bounds before any index is opened, then filters inside Tantivy.
- FR11. Each hit returns score, `id`, `title`, data file and row position. On request, the reader fetches the full row from Parquet by position.
- FR12. The maintainer compacts small data files into larger ones and builds one index per new file. The data and the index change in the same snapshot.
- FR13. Compaction never loses a concurrent writer's commit. If its commit conflicts, it rebases on the new head, or aborts when its input files are gone.
- FR14. The maintainer expires snapshots with an age and a keep-last count. It then deletes the data files, indexes and metadata files that no kept snapshot references.
- FR15. The maintainer deletes orphan files (left by failed writers or lost commits) that are older than a grace period.
- FR16. CLI: `init`, `write`, `search`, `compact`, `expire`, `orphans`, `info`.
- FR17. A loader streams the W1M and PMC JSONL files (gzip) into a writer, resumably.
- FR18. A bench command runs the benchmark phases, writes one JSON result per phase and, after a restart, skips the phases that already have a result.
- FR19. Storage is local filesystem first, then S3.

## Success criteria

| Id | Criterion | How it is checked |
|---|---|---|
| AC1 | A data file is never visible without its index | Test: kill a writer between index build and commit; no snapshot names the file; `orphans` removes it |
| AC2 | Concurrent writers lose nothing | Test: 4 writers in parallel; every document is searchable at head |
| AC3 | Pinned readers are isolated | Test: pin, then append, compact and expire (within retention); the results do not change |
| AC4 | Multi-index scores equal single-index scores | Test: same corpus in N files vs 1 file; same scores, same top-k up to ties |
| AC5 | Compaction keeps results | Test: same top-k and scores before and after `compact` |
| AC6 | Expire and orphan cleanup delete only unreachable files | Test: after `expire`, every file that a kept snapshot references still exists |
| AC7 | A load resumes | Test: stop a load mid-way, restart it; the row count equals the input and no `id` repeats |
| AC8 | Writer memory is bounded | Bench: peak RSS during the full PMC load stays under the configured budget + 25% |

## Benchmark questions

| Id | Question | Measure |
|---|---|---|
| B1 | How fast does one writer load W1M and PMC? | docs/s, MB/s, peak RSS; split Parquet vs index time |
| B2 | How does commit throughput scale with 1, 2, 4 and 8 writers? | commits/s, docs/s, commit p50/p99 ms, retries per commit |
| B3 | What is warm query latency at 1M docs, by query category? | p50/p95/p99 ms on the W1M query set and the search-benchmark-game query set |
| B4 | How does latency grow with the number of indexes, and what does compaction recover? | p50 ms vs file count (before and after `compact`) |
| B5 | What does a cold reader cost? | Open table, plan files, open indexes, first query: ms each |
| B6 | How much do Iceberg file pruning and the Tantivy filter save? | Files planned and p50 ms at 1%, 10% and 50% `date` selectivity |
| B7 | What do stored fields cost compared with fetching rows from Parquet? | p50 ms for top-10 stored fields vs top-10 full rows |
| B8 | What is the storage cost? | Data bytes, index bytes, metadata bytes; index/data ratio |
| B9 | What does maintenance cost? | Compaction time and bytes rewritten; bytes reclaimed by `expire` and `orphans` |
| B10 | What does S3 add? | B1, B3 and B5 repeated on S3 in the same region |

## Left for later

- Deletes and upserts (Iceberg delete files, or copy-on-write delete by `id`).
- Schema evolution, partitioning, more than one table.
- Catalogs other than SQL (REST, Glue).
- Tables written by engines other than spock (files without an index).
- Storing each index as one object (for example a Puffin file) for object storage.
- A query server, highlighting, vector search.
