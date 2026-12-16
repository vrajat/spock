# TRD: spock

Design for the PRD. Requirement ids (FR#, AC#, B#) refer to PRD.md.

## Crates

| Crate | Version | Used for |
|---|---|---|
| `iceberg` | 0.11.0 | Table metadata, Parquet data file writer, fast append, scan planning, manifest read/write, expire snapshots |
| `iceberg-catalog-sql` | 0.11.0 | Catalog on SQLite; no server |
| `tantivy` | 0.27.0 | One index per data file |
| `parquet`, `arrow-array`, `arrow-schema` | 58.4 (the line `iceberg` 0.11 pins) | Writer properties, row fetch by position |
| `sqlx` | 0.8 (`sqlite`, `any`, `runtime-tokio`) | SQLite driver for the catalog; the maintainer's commit |
| `tokio`, `futures`, `uuid`, `chrono`, `clap`, `serde_json`, `flate2` | current | Runtime, CLI, JSONL input |

`iceberg` 0.11.0 is the latest release (2026-11-03). Rust 1.95 or newer.

## What the spike proved

The spike ran against a local warehouse with the versions above (code kept out of the repo). Each line is an observed result.

| # | Check | Result | API used |
|---|---|---|---|
| 1 | Local catalog without a server | Works | `SqlCatalogBuilder` + `LocalFsStorageFactory`, URI `sqlite:<path>?mode=rwc`, `SqlBindStyle::QMark`; `sqlx::any::install_default_drivers()` first |
| 2 | Write path | Works | `ParquetWriterBuilder` → `RollingFileWriterBuilder` → `DataFileWriterBuilder::build(None)`, `write(RecordBatch)`, `close()` → `Vec<DataFile>` |
| 3 | Concurrent fast append | 4 writers × 3 commits, each writer with its own catalog instance: 12 snapshots, 12 files, none lost | `Transaction::fast_append().add_data_files().set_snapshot_properties()`, `Transaction::commit` (retries `CatalogCommitConflicts` and re-applies the actions on the new head) |
| 4 | Writer offset in the same commit | Each writer's last offset present after the concurrent run | `update_table_properties().set(..)` in the same `Transaction` as the append |
| 5 | File pruning | `date`-style filter planned 2 of 12 files | `table.scan().snapshot_id(id).with_filter(pred).build()?.plan_files()` |
| 6 | Multi-index BM25 | Scores over 12 per-file indexes equal a single index over the same docs; top-5 equal up to ties | `Searcher::search_with_statistics_provider` + a `Bm25StatisticsProvider` summing over all searchers |
| 7 | Rewrite / replace action | **Not in the crate** (0.11.0 or `main`; only open PRs). Hand-built Replace snapshot works: 6 files → 1, rows unchanged, old snapshot still readable, later fast append rebases on it | `ManifestWriterBuilder::build_v2_data` with `add_file` / `add_existing_file` / `add_delete_file`; `ManifestListWriter::v2`; `Snapshot::builder`; `TableMetadataBuilder::new_from_metadata().add_snapshot().set_ref()`; `TableMetadata::write_to`; `MetadataLocation::with_next_version` |
| 8 | Maintainer commit | CAS on the catalog row; of two maintainers on the same base, one wins and one gets a conflict | `UPDATE iceberg_tables SET metadata_location=?, previous_metadata_location=? WHERE … AND metadata_location=?` (the statement `SqlCatalog::update_table` runs) |
| 9 | Expire snapshots | Works on metadata only: 15 → 2 snapshots; the files stay on disk | `Transaction::expire_snapshots().expire_older_than_ms().retain_last()` |
| 10 | Puffin and statistics files | Write, read back, and set on a snapshot all work | `PuffinWriter`, `PuffinReader`, `update_statistics().set_statistics(StatisticsFile)` |

Other facts that shape the design:
- `FileIO` has no `list`. Orphan cleanup lists the table directory itself (`std::fs` locally; opendal on S3).
- The core crate ships only local and memory storage. S3 needs `iceberg-storage-opendal` 0.11.0.
- Fast append accepts only data files (`Only data content type is allowed for fast append`).

## Decisions

| Topic | Decision | Why |
|---|---|---|
| Catalog | `SqlCatalog` on SQLite at `<warehouse>/catalog.db` | No server; SQLite locking makes it safe across processes on one host |
| Index granularity | One Tantivy index per data file | Data and index share a lifecycle: append adds both, compaction replaces both, expiry deletes both |
| Snapshot ↔ index binding | Index path is a pure function of the data file path: `data/<uuid>.parquet` ↔ `index/<uuid>/` | A snapshot's file list is also its index list; no extra metadata to commit or keep consistent |
| Index visibility | The index is complete and durable before the data file is committed | FR3: no snapshot can name a file without an index |
| Doc → row | Tantivy stores `id`, `title` and a `pos` (row position in the file). `body` is indexed, not stored. Full rows come from Parquet by `(file, pos)` | Small stored fields; no copy of `body`; the row fetch is a real Iceberg read for B7 |
| Scoring | Global BM25 statistics summed over the searched indexes | FR9; per-index statistics would rank documents differently depending on which file they landed in |
| Filter | Iceberg predicate for file pruning, plus a Tantivy range query on `date` | Pruning is coarse (column bounds per file); Tantivy makes it exact |
| Replace commit | spock builds the manifest, manifest list, snapshot and metadata itself, then CAS-swaps the catalog row | The crate has no rewrite action and `TableCommit`'s builder is crate-private |
| Puffin | Not used in phase 1 | Tantivy reads a directory of files by mmap; per-file directories need no container |
| Deletes | Not supported | No delete-file commit in the crate; see PRD "Left for later" |

## Repo layout (root of vrajat/spock)

```
Cargo.toml
src/
  lib.rs
  main.rs          CLI (clap): init, write, search, compact, expire, orphans, info; later load, bench
  config.rs        TableConfig: warehouse path, table ident, writer and reader knobs
  schema.rs        Iceberg schema, Tantivy schema, Doc, Arrow batch building
  table.rs         open/create table, paths (data file ↔ index dir), file name generator
  catalog.rs       SpockCatalog: SqlCatalog + SQLite pool; swap_metadata (CAS)
  writer.rs        Writer
  reader.rs        Reader, GlobalStats, Hit
  replace.rs       Build and commit a Replace snapshot
  maintainer.rs    compact, expire, orphans
  reach.rs         Set of files reachable from a set of snapshots
tests/             one file per role plus an end-to-end CLI test
docs/              PRD.md, TRD.md, TASKS.md
```

One crate, library plus one binary `spock`. Every role is a library type the CLI wraps.

## On-disk layout

```
<warehouse>/
  catalog.db                           SqlCatalog tables (iceberg_tables, iceberg_namespace_properties)
  <namespace>/<table>/
    metadata/  NNNNN-<uuid>.metadata.json, snap-*.avro (manifest lists), *-m*.avro (manifests)
    data/      <uuid>.parquet
    index/     <uuid>/meta.json, <segment>.{idx,term,pos,store,fast,fieldnorm}
```

- Table format v2, unpartitioned.
- Default table ident `spock.docs`; the CLI takes `--warehouse` (env `SPOCK_WAREHOUSE`) and `--table`.
- Table properties set at `init`: `spock.index-format=1`, `commit.retry.num-retries=20`, `commit.retry.min-wait-ms=20`, `commit.retry.max-wait-ms=2000`, `commit.retry.total-timeout-ms=300000`.

## Schemas

| Field | Iceberg (id) | Tantivy |
|---|---|---|
| `id` | string, required (1) | `STRING | STORED` |
| `title` | string, required (2) | `TEXT | STORED` (positions on) |
| `body` | string, required (3) | `TEXT` (positions on, not stored) |
| `date` | date, optional (4) | `i64` days since epoch, `INDEXED | FAST` |
| `pos` | — | `u64`, `FAST | STORED`: row position in the data file |

## Writer

`Writer::new(table, WriterConfig { writer_id, file_docs, index_heap_bytes, batch_rows })`; `add(Doc)`; `commit(offset) -> SnapshotId`.

1. On the first `add` after a commit, pick a `uuid`. Open a `DataFileWriter` whose file name generator returns exactly `<uuid>.parquet` (one file, `target_file_size = usize::MAX`), and a Tantivy `IndexWriter` at `index/<uuid>/` with `index_heap_bytes`.
2. `add` appends the doc to an Arrow row buffer and to the `IndexWriter` with `pos = rows so far in this file`. When the buffer reaches `batch_rows`, it goes to the Parquet writer as one `RecordBatch`. Memory is the row buffer, the Parquet row group and the index heap (FR5).
3. At `file_docs`, roll: flush the buffer, close the Parquet file, `IndexWriter::commit()` then `wait_merging_threads()`, and start the next file.
4. `commit(offset)`: roll the open file, then one `Transaction`:
   - `fast_append().add_data_files(files)` with snapshot properties `spock.writer-id` and `spock.docs`;
   - `update_table_properties().set("spock.writer.<id>.offset", offset)`.
5. `Transaction::commit` retries conflicts with the table's retry properties. On a conflict it reloads the head and re-applies both actions, so the writer never conflicts with another writer or with the maintainer.
6. If the commit fails for good, the files stay as orphans for `orphans` to remove.

Resume (FR6): `Writer::resume_offset(table, writer_id)` reads `spock.writer.<id>.offset` from the head metadata. The loader skips that many input lines.

## Reader

`Reader::open(table)` pins the head snapshot; `Reader::at(table, snapshot_id)` pins one by id; `refresh()` moves to the head.

`search(SearchRequest { query, k, date_range, fetch_rows }) -> Vec<Hit>`:
1. `table.scan().snapshot_id(pinned).select_empty()`, plus `with_filter(date >= from AND date < to)` when a range is given. `plan_files()` gives the data file paths.
2. Open `index/<uuid>/` for each file (`Index::open_in_dir`, mmap). The reader keeps the open `IndexReader`s in a map keyed by path. Paths are immutable, so the map never goes stale.
3. Parse the query with `QueryParser` over `title` and `body`. With a range, wrap it as `Must(text) + Must(RangeQuery on date)`.
4. `GlobalStats` sums `total_num_tokens`, `total_num_docs` and `doc_freq` over the planned searchers. Run `search_with_statistics_provider(query, TopDocs(k), &stats)` on each searcher, on blocking threads in parallel.
5. Merge to top-k by score, breaking ties by `(file path, pos)`.
6. `Hit { score, id, title, file, pos }`. With `fetch_rows`, group hits by file and read the rows with a Parquet `RowSelection` built from the positions.

With a filter, the statistics cover only the planned files. AC4 is checked without a filter.

## Maintainer

### Replace commit (`replace.rs`)

`commit_replace(table, remove: Set<path>, add: Vec<DataFile>, props) -> Result<SnapshotId, Conflict>`:
1. Read the head snapshot's manifest list and manifests (`table.manifest_list_reader`, `table.manifest_reader`).
2. Write one new manifest (`ManifestWriterBuilder::build_v2_data`, snapshot id = new id) with:
   - each live entry in `remove`: `add_delete_file(file, seq, file_seq)`;
   - each other live entry: `add_existing_file(file, snapshot_id, seq, file_seq)`;
   - each new file: `add_file(file, new_seq)`.
   If an entry in `remove` is not live, return `Gone`.
3. Write the manifest list (`ManifestListWriter::v2`). Build a `Snapshot` with operation `Replace`, parent = head and `sequence_number = last_sequence_number + 1`.
4. `TableMetadataBuilder::new_from_metadata(head, Some(head_location)).add_snapshot(s)?.set_ref(MAIN_BRANCH, branch(s))?.build()`, then write it to `MetadataLocation::with_next_version()`.
5. `SpockCatalog::swap_metadata(ident, head_location, new_location)`: the `UPDATE … WHERE metadata_location = head_location` from the spike. No row changed means `Conflict`.

### Compact

1. Load the head. Group live files below `small_file_docs` into bins of up to `target_file_docs`, by commit order.
2. For each bin, read the rows from Parquet in file order and write them through a `Writer`-style file builder. This gives one new data file and one new index.
3. `commit_replace`. On `Conflict`, reload and run step 3 of the Replace commit again on the new head; the new file is reused. On `Gone`, delete the new file and index and skip the bin.

A writer that commits during compaction is not affected: its fast append rebases on the Replace snapshot, and the Replace rebases on its append.

### Expire

1. `reach(before)` = every file the current snapshots reference: manifest lists, manifests, data files, their index directories and statistics files.
2. Commit `expire_snapshots().expire_older_than_ms(now - older_than).retain_last(n)`.
3. Delete `reach(before) − reach(after)`. Old metadata JSON files beyond the metadata log are deleted too.

Readers pinned to a snapshot older than `older_than` may lose files. The default `older_than` is 1 h.

### Orphans

List `data/`, `index/` and `metadata/` under the table location. Delete each entry that is not in `reach(all current snapshots)` and whose modification time is older than `grace` (default 1 h). An index directory goes when its data file is unreachable.

## Concurrency

| Race | Who detects it | Outcome |
|---|---|---|
| Writer vs writer | Catalog CAS inside `SqlCatalog::update_table` | The loser's `Transaction::commit` reloads the head, re-applies append and properties, and retries |
| Writer vs maintainer (writer loses) | Same | The writer rebases on the Replace snapshot |
| Maintainer vs writer (maintainer loses) | `swap_metadata` | The maintainer rebuilds the manifests on the new head and reuses its compacted file |
| Maintainer vs maintainer | `swap_metadata` or `Gone` | One wins; the other rebases, or drops a bin whose inputs are gone |
| Reader vs anyone | — | A reader never writes. Its snapshot's files are immutable until `expire` removes them, after `older_than` |

Assumptions: one host for the SQLite catalog file; only spock writes the table.

## Storage

- Local: `file://` warehouse, `LocalFsStorageFactory`.
- S3 (phase 2): `iceberg-storage-opendal` for Iceberg files. The writer builds the index in a local temp directory and uploads its files to `index/<uuid>/` before the commit. The reader downloads each index directory into a local cache once and opens it from disk. `catalog.db` stays on the local disk of the bench host.

## Bench and loader

- Input: the converted gzip JSONL files: `{id, title, body, url, fields: {date, journal?}, op}`. W1M dates look like `30-APR-2012 03:25:17.000`; PMC dates look like `2015 Sep 27`. Only `op = upsert` lines are loaded, as appends.
- The loader streams lines, so its memory does not depend on the file size. Its offset is the input line number.
- Query sets: JSONL `{category, q, top_k}` in Tantivy syntax with `body:` and `title:` prefixes; spock's field names match.
- `spock bench` writes `<out>/<run-id>/<phase>.json` with options, host, commit and the measurements. On a restart it skips phases whose file exists and resumes a load from the writer offset, so a spot interruption costs at most one commit.
- Peak RSS is sampled from `/proc/self/status` (Linux) or `getrusage` (macOS).
