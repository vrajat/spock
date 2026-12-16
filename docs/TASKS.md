# TASKS: spock

One task per engineer session, in order. Design is in TRD.md.

Every task is done when, in addition to its own checks:
- `cargo fmt --check` passes;
- `cargo clippy --all-targets -- -D warnings` passes;
- `cargo test` passes;
- new tests use a temp warehouse and no network.

## Phase 1: core (local filesystem)

### P1.1 Crate, schemas, table open/create
- Does: crate `spock` (lib + bin), dependencies pinned as in the TRD. Iceberg and Tantivy schemas, `Doc`, `Doc`s → Arrow `RecordBatch`. `SpockCatalog` (SqlCatalog on SQLite + its pool). `create_table` / `open_table` with the TRD's table properties. Data path ↔ index path helpers. A file name generator that returns `<uuid>.parquet`.
- Files: `Cargo.toml`, `src/lib.rs`, `src/config.rs`, `src/schema.rs`, `src/catalog.rs`, `src/table.rs`, `tests/table.rs`.
- Done when: tests show that create then open in a second `SpockCatalog` returns the same schema and properties; creating twice is an error; `index_dir(data_path)` round-trips.

### P1.2 Writer: one commit
- Does: `Writer` with `add` and `commit(offset)`. Streams rows to Parquet in `batch_rows` batches, indexes them with `pos`, rolls at `file_docs`. Commits with fast append, snapshot properties and the offset property in one transaction. `resume_offset`.
- Files: `src/writer.rs`, `tests/writer.rs`.
- Done when: tests show that after a commit of 2.5 × `file_docs` docs:
  - the snapshot has 3 data files, each with an index directory;
  - the Iceberg row count equals the doc count;
  - for sampled docs, the Tantivy `pos` points at the same `id` in Parquet;
  - `resume_offset` returns the committed offset;
  - files written but not committed are not in any snapshot (AC1).

### P1.3 Reader: pinned search with global BM25
- Does: `Reader::open`, `at`, `refresh`. Plans files for the pinned snapshot, keeps open indexes keyed by path, `GlobalStats`, per-index search on blocking threads, top-k merge with the tie-break. `Hit` with stored fields.
- Files: `src/reader.rs`, `tests/reader.rs`.
- Done when: tests show that:
  - the same corpus in 1 file vs 8 files gives equal scores and equal top-10 up to ties (AC4);
  - a reader pinned before an append returns unchanged results after it (AC3, append part);
  - a phrase query matches only adjacent terms.

### P1.4 Reader: date filter and row fetch
- Does: `date_range` → Iceberg predicate for planning + Tantivy range query. `fetch_rows` → Parquet `RowSelection` by position, grouped by file.
- Files: `src/reader.rs`, `tests/reader_filter.rs`.
- Done when: tests show that:
  - with files over disjoint date ranges, a narrow range plans only the matching files;
  - filtered hits all fall in the range and equal the unfiltered hits restricted to it;
  - fetched rows equal the written docs.

### P1.5 Concurrent writers
- Does: harden the writer for parallel commits (retry properties, per-writer offsets). Test helper that runs N writers in separate tasks, each with its own `SpockCatalog`.
- Files: `src/writer.rs`, `tests/concurrency.rs`.
- Done when: a test with 4 writers × 5 commits shows that every doc is searchable at head, there are 20 snapshots, each writer's offset is its last one, and no `id` is duplicated (AC2).

### P1.6 Replace commit
- Does: `commit_replace` (manifest, manifest list, snapshot, metadata, `swap_metadata`) with `Conflict` and `Gone`.
- Files: `src/replace.rs`, `src/catalog.rs`, `tests/replace.rs`.
- Done when: tests show that:
  - replacing files A and B with C gives a head whose scan has the same rows, operation `Replace`, and a readable parent snapshot;
  - a stale base returns `Conflict`;
  - removing a file that is not live returns `Gone`;
  - a fast append after the Replace keeps all rows.

### P1.7 Maintainer: compact
- Does: bin planning, rewrite of each bin into one data file + index, Replace commit with rebase on `Conflict` and cleanup on `Gone`.
- Files: `src/maintainer.rs`, `tests/compact.rs`.
- Done when: tests show that:
  - 20 small files become `ceil(total / target)` files, and top-10 and scores are unchanged (AC5);
  - a writer committing during compaction keeps its rows;
  - two compactions started on the same head end with every row present exactly once.

### P1.8 Maintainer: expire and orphans
- Does: `reach(snapshots)`, `expire(older_than, retain_last)` with file deletion, `orphans(grace)` over `data/`, `index/` and `metadata/`.
- Files: `src/reach.rs`, `src/maintainer.rs`, `tests/expire.rs`.
- Done when: tests show that:
  - after compact + expire, the replaced files and indexes are gone and every file kept snapshots reference exists (AC6);
  - a reader pinned to a kept snapshot still returns results;
  - an uncommitted writer's files are removed by `orphans` after the grace period and kept before it (AC1).

### P1.9 CLI and end-to-end test
- Does: `spock init | write | search | compact | expire | orphans | info`. `write` reads JSONL (`{id, title, body, date}`) from a file or stdin. `search` prints hits as JSON lines. `info` prints snapshots, file counts and bytes for data, index and metadata.
- Files: `src/main.rs`, `tests/cli.rs`.
- Done when: an end-to-end test runs the binary through init → 3 writes → search → compact → expire → orphans → search with identical results, and `info` matches the expected counts.

## Phase 2: utilities

### P2.1 Dataset loader
- Does: `spock load --dataset w1m|pmc --input <file.jsonl.gz>`. Streams gzip JSONL, parses W1M and PMC dates, skips non-upsert lines, commits every `commit_docs`, resumes from the writer offset. `--limit`.
- Files: `src/load.rs`, `src/main.rs`, `tests/load.rs`.
- Done when: a test on a small gzip fixture of both formats, stopped after the first commit and restarted, ends with row count = input upserts and no duplicate `id` (AC7).

### P2.2 Bench harness
- Does: `spock bench --phases ... --out <dir> --run-id <id>`. Phases: `load` (B1, AC8), `writers` (B2), `query` (B3, B7), `fanout` (B4), `cold` (B5), `filter` (B6), `storage` (B8), `maintain` (B9). Per-phase JSON with options, host, git commit, percentiles and peak RSS. Skips completed phases; `load` resumes.
- Files: `src/bench/*.rs`, `src/main.rs`, `tests/bench_smoke.rs`.
- Done when: a smoke test runs every phase on a 2,000-doc fixture; a rerun with the same run id skips all phases.

### P2.3 S3 storage
- Does: `s3://` warehouses via `iceberg-storage-opendal`. Index upload before commit; reader index cache on local disk; `orphans` listing through opendal.
- Files: `src/table.rs`, `src/writer.rs`, `src/reader.rs`, `src/maintainer.rs`, `tests/s3.rs` (ignored unless `SPOCK_S3_TEST_URI` is set).
- Done when: the P1.9 end-to-end flow passes against a real S3 prefix with `SPOCK_S3_TEST_URI` set.

### P2.4 EC2 bench runner
- Does: scripts to build on a spot instance, run `spock bench` with a run id, sync results to S3 after each phase, and resume after an interruption. Plus a cleanup script.
- Files: `scripts/bench/ec2-run.sh`, `scripts/bench/ec2-cleanup.sh`.
- Done when: `shellcheck` passes, and a run interrupted mid-load and restarted produces the same per-phase files as an uninterrupted run.
