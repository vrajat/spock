# TASKS: spock

One task per engineer session, in order. Design is in TRD.md; ids refer to PRD.md.

Every task is done when, besides its own checks:
- `cargo fmt --check` passes;
- `cargo clippy --all-targets -- -D warnings` passes;
- `cargo test` passes;
- tests use temp `file://` indexes and no network, unless the task says otherwise.

## Phase 1: core (local filesystem)

### P1.1 Store, iceberg IO, root CAS, namespaces
- **Does:**
  - `Store` over opendal `fs`, with a counting layer, range and suffix reads, conditional PUT, delimited list;
  - the local CAS (lock file + compare + rename);
  - spock `StorageFactory` for iceberg `FileIO`;
  - `root.json` read, create and CAS;
  - root / namespace / index addressing and listing;
  - `SpockCatalog`, the iceberg `Catalog` impl over the root CAS.
- **Files:** `Cargo.toml` (features `server`, `bench`), `src/lib.rs`, `src/storage/{store,local_cas,iceberg_io}.rs`, `src/catalog/{root,namespace,catalog}.rs`, `tests/catalog.rs`.
- **Done when** tests show that:
  - two commits from the same base give one success and one `Conflict`;
  - the same holds for several OS processes racing on one fs root, with no lost commit;
  - creating an existing index fails;
  - listing returns the namespaces and indexes created;
  - a crate `Transaction` (set a property) commits through `SpockCatalog`;
  - the counters see every metadata read.

### P1.2 Schema and batches
- **Does:** Tantivy schema and analyzer; JSONL and `_bulk` parsing; whole-file validation with line numbers; the last-wins plan (pass 1).
- **Files:** `src/format/schema.rs`, `src/ingest/{batch,plan}.rs`, `fixtures/batches/*`, `tests/batch.rs`.
- **Done when:**
  - each invalid fixture fails with the expected line number;
  - each `_bulk` fixture yields the same ops as its JSONL twin;
  - the plan keeps only each id's last line (AC1, AC10 bulk part).

### P1.3 Segment build and Puffin file
- **Does:** build one merged segment from a stream of docs in a temp dir; write it as `*.seg.puffin` with the segment meta and the recorded hotcache.
- **Files:** `src/format/segment.rs`, `tests/segment.rs`.
- **Done when** tests show that:
  - the Puffin footer lists every segment file;
  - the hotcache covers every range read by open + searcher + probe term lookups (a reopen from it makes no other reads);
  - peak heap stays at or below 1.1 × `heap_mib` for a 50k-doc build, and for 1,500 docs of about 40 KB at `heap_mib` 48 whose build merges more than 10 flushed segments in rounds.

### P1.4 Snapshots and native delete files
- **Does:** native Tantivy `.del` serialization and `*.del.puffin` files; Append, Overwrite and Replace v3 snapshots with row lineage; the one-delete-file-per-segment union rule.
- **Files:** `src/format/deletes.rs` (`format::deletes`), `src/format/puffin.rs`, `src/table/snapshot.rs`, `tests/snapshot.rs`.
- **Done when** tests show that, after Append → Overwrite → Overwrite on the same segment → Replace:
  - `plan_files` returns the expected segments, each with exactly its current delete file;
  - complete `.del` bytes, including the Tantivy footer, round-trip through `spock-tantivy-delete-v1` blobs;
  - `next_row_id` advances by the added docs;
  - a Replace whose merged segments' `DeleteRef`s changed since the merge read them is refused with `Stale`.

### P1.5 Reader: snapshot directory, query, get (built and reviewed together with P1.7)
- **Does:** `SnapshotDirectory` (blob ranges, in-memory `meta.json`, and stored `.del` bytes exposed directly), view open at the head or a snapshot id, sync query with filters, get by id, memory cache.
- **Files:** `src/index/directory.rs`, `src/query/{search,get}.rs`, `src/reader.rs`, `tests/reader.rs`.
- **Done when** tests show that:
  - 3 segments give the same top 10 and scores as one in-memory Tantivy index over the same docs (G16 initial case);
  - 3 segments with native delete files give the same top 10 and scores as one in-memory Tantivy index over the same docs with the same docs deleted and not merged, and the same matching docs as an index of the live docs only;
  - deleted docs never appear;
  - a view pinned to an old snapshot is unchanged by later commits.
- **Deferred note:** a metadata or segment file that the root or a manifest references but that is missing is `Unexpected`, not `TableNotFound`.
- **Deferred from P1.2:** register `spock_default` on every index open and check `spock.analyzer` (extended to versioned per-field analyzer configs in #15); attribute filter terms use the stored value's type (string, i64, u64, f64, bool).
- **Deferred from P1.3:** `SegmentHead::read` checks the footer magic and that every blob range lies inside the file size.

### P1.6 Writer
- **Does:** the full load (pass 1, head and batch-id check, resolve, pass 2, upload, native delete files, commit, conflict rebase, exit code 3), and the library `Writer`.
- **Files:** `src/writer.rs`, `tests/writer.rs`.
- **Done when** tests show that:
  - a failure injected at each step before the commit leaves readers on the old snapshot (AC2);
  - two writers racing end in batch-id order or "lost race", with no lost or duplicate id (AC3);
  - after a change batch, updated ids return only the new version and deleted ids nothing (AC4);
  - re-running a failed batch gives the same docs.

### P1.7 Cold-read path (built and reviewed together with P1.5)
- **Does:** async warm-up rounds (terms, postings, docs); block fetcher in front of one Foyer cache (memory tier plus optional disk tier); round accounting in the counters; follow root with `ArcSwap`, reusing open segments.
- **Files:** `src/index/{directory,cache}.rs`, `src/query/search.rs`, `src/reader.rs`, `tests/cold.rs`.
- **Done when** tests show that:
  - a fresh view's open plus first query take ≤ 5 + 3 rounds, and the sync search step makes no reads;
  - a repeated query makes no reads;
  - a following reader switches to a new snapshot within `reload_secs` while a request in flight finishes on the old one.
- **Deferred from P1.3:** turn fieldnorms off for `_id` and `attrs` (only `title`/`body` need them); about 3.5 B/doc today makes the suffix exceed 1 MiB above about 300k docs.

### P1.8 Maintainer: merge (built and reviewed together with P1.9)
- **Does:** segment choice, download, unchanged `.del` materialization, Tantivy merge, Puffin write, Replace commit, rebase or redo on conflict; uses `SnapshotBuilder::live()` to pick segments and passes the `merged → DeleteRef` map from `LiveSegment.delete` that it applied to `replace`.
- **Files:** `src/maintainer/merge.rs`, `tests/merge.rs`.
- **Done when** tests show that:
  - after a merge of segments without delete files, top 10 and scores equal one in-memory index over the live docs exactly; after a merge of segments with delete files, the matching docs are the same and scores are within 1% on the fixture (G16 merged case);
  - a writer committing during a merge loses nothing (AC7);
  - deleted docs are gone from the merged segment.
- **Deferred from P1.7:** a merge leaves deleted docs counted in the statistics of unmerged segments; compare with the live-docs reference only when no delete file remains.
- **Deferred from P1.6:** test that a writer whose resolved segment is merged away before its commit gets `Stale`, rebases on the merged segment and loses no doc.

### P1.9 Maintainer: expire and gc (built and reviewed together with P1.8)
- **Does:** expire through `SpockCatalog`, reachability, deletion of unreachable files, and gc over a LIST with grace.
- **Files:** `src/maintainer/{expire,gc}.rs`, `tests/expire.rs`.
- **Done when** tests show that:
  - after load → change → merge → expire → gc, every file a kept snapshot references exists, and leftovers of a failed writer and a losing committer's metadata file are removed after the grace period but not before (AC8);
  - a view on a kept snapshot still answers.
- **Deferred note:** gc removes `root.json.tmp-*` leftovers older than the grace period, and never deletes `root.json` or `root.json.lock`.
- **Deferred from P1.4:** a `*.del.puffin` is reachable while any `Existing`/`Added` entry in a kept snapshot points at it (one file holds native delete blobs for several segments).

### P1.10 CLI and end-to-end test
- **Does:** `ls`, `create`, `load`, `query`, `get`, `merge`, `expire`, `gc` and `info` (snapshots, segments, deleted ratio, bytes by kind); `--root`, `--namespace`, `--index` or `--index-url`; env `SPOCK_ROOT`, `SPOCK_NAMESPACE`.
- **Files:** `src/bin/spock.rs`, `tests/cli.rs`.
- **Done when** an end-to-end test runs the binary through create → load → change batch → query → merge → expire → gc → query with the expected results, and `ls` and `info` match.

## Phase 2: utilities

### P2.1 S3
- **Does:** `s3://` roots: opendal `s3` config, multipart upload, root CAS with `If-Match` and creation with `If-None-Match: *`, region and credentials from the environment.
- **Files:** `src/storage/store.rs`, `src/catalog/root.rs`, `tests/s3.rs` (runs only with `SPOCK_S3_TEST_URL`).
- **Done when:**
  - the P1.10 flow passes on a real S3 prefix with the same results as `file://` (AC9);
  - a two-writer race on S3 gives one `Conflict` (412).
- **Real S3:** `tests/s3.rs` passes against MinIO; the run on real S3 is pending the P2.5 EC2 box.
- **Deferred from P1.6 (done):** `settle` re-reads an unmoved root once more after 1 s; the residual case is in the TRD.
- **Deferred from P1.8 (done):** the merge's Replace commit settles an unclear error through the shared `table::settle` (test: `a_lost_commit_response_is_settled_as_committed`).
- **Deferred from P1.9 (done):** gc uses the LIST entry's last-modified and falls back to a HEAD; the TRD notes S3's multipart Last-Modified and that `grace` must exceed upload-to-commit.

### P2.2 OpenSearch query DSL in the library
- **Does:** `query/opensearch.rs` (request parsing, translation, response types, error shapes); `query --dsl <file>`.
- **Files:** `src/query/opensearch.rs`, `src/bin/spock.rs`, `tests/opensearch.rs`.
- **Done when** every clause in the TRD table is covered, and unknown clauses give `parsing_exception`.
- **Deferred from P1.2 (done):** `_search` responses flatten `_source` back to `{title, body, url, ...fields}` so `_bulk` input round-trips; the library type is `query::opensearch::Response` (and `CountResponse`, `OsError`) for P2.3 to serve.
- **Deferred to phase 3 (attribute typing):** a `term` (or `--filter`) value is typed like the stored value, so `3.0` does not match an attribute stored as the integer `3`. Fix in `filter_term` for both paths: for an integral number, match a `Should` of the i64 and f64 terms.

### P2.3 Server
- **Status:** done in `src/server/*.rs` (feature `server`), `fixtures/opensearch/*.json` (34 request/response-shape cases), `tests/server.rs`, plus `tests/cache.rs` (parked read, housekeeping). All four deferred items below are handled.
- **Does:** `spock serve --root <url> --namespace <ns>` (feature `server`): axum routes for the OpenSearch subset, `/{index}` resolved inside the namespace, indexes opened lazily and following their roots.
- **Files:** `src/server/*.rs`, `src/bin/spock.rs`, `fixtures/opensearch/*`, `tests/server.rs`.
- **Done when:**
  - the fixture requests return the expected shapes and status codes (AC10);
  - an index outside the namespace returns 404;
  - `cargo build` without the feature pulls in no axum.
- **Deferred from P1.2 (done):** `_doc` responses flatten `_source` the same way (`query::opensearch::flatten_source`; `_search` is done in P2.2).
- **Deferred from P1.7 (done):** disk-cache lookups are async, and `SegmentReader::inverted_index` runs on `spawn_blocking`, never on async workers.
- **Deferred from P2.4a (done, timer flush in the cache plus no parking in the server):** a read whose future is polled once and then parked (neither polled nor dropped) stalls other requests waiting on its coalesced blocks; make sure request handling never parks futures, or flush on a timer.
- **Deferred from P2.4a (superseded):** old-format disk-cache files were never cleaned. The file-per-block disk tier is gone; Foyer is the only cache, and a cache directory whose block size, capacity or layout differs from the marker file is wiped on open.
- **Deferred from P2.3 review:**
  - Client compatibility, query parameters: accept `track_total_hits=true` (totals are always exact); reject `rest_total_hits_as_int`, `filter_path`, `scroll`, and `_source`, `_source_includes`, `_source_excludes` on `GET _doc` with 400 instead of ignoring them.
  - Server memory: the server opens one Foyer cache of `--cache-mib` shared by all indexes, but open indexes are never evicted; add a shared budget or LRU eviction of idle handles.
  - Hardening: a request for a valid but missing index name costs one root GET each time; cache 404s for the refresh interval.

### P2.4 Bench harness
- **Does:**
  - `spock-bench` (feature `bench`) `--root <url> --namespace <ns> --data $SPOCK_DATA --phases ... --out <dir> --run <id>`, with the TRD phases;
  - per-phase JSON with percentiles, rounds, requests, bytes and peak RSS;
  - resume by skipping phases that have a file;
  - a `parity` phase against an in-memory Tantivy index.
- **Files:** `src/bench/*.rs`, `src/bin/spock-bench.rs`, `tests/bench_smoke.rs`.
- **Done when** a smoke run on a 2,000-doc fixture writes every phase, and a rerun with the same run id skips them all.
- **Done (P2.4a), deferred from P1.4:** add standard summary totals (`added-data-files`, `total-records`, `total-delete-files`) if bench or external tools need them.
- **Done (P2.4a), deferred from P1.7:** per-object coalescing of each round's range reads (merge ranges within 64 KiB, one GET per segment file per round), plus in-flight block dedupe, so GETs per round are bounded by the segments touched (G2 ≤ 20 GETs); choose `BLOCK` (64 KiB today, 16 KiB or 4 KiB-aligned exact ranges) from bytes per query (G2 ≤ 2 MiB).
- **Done (P2.4a), deferred from P1.7:** count rounds, requests and bytes per request, not store-wide.
- **Done (P2.4a), deferred from P2.1:** a multipart upload counts as one PUT, but it is at least 3 S3 requests (initiate, parts, complete); count the parts.
- **Done (P2.4a), deferred from P1.10:** a Replace or reclaim leaves a data manifest with only Deleted entries that later snapshots carry forever; drop manifests with no live entries when building the next snapshot's list.
- **Done (P2.4c), deferred from P1.8:** the parity phase measures mean top-10 overlap after a merge with delete files (≥ 0.99); if it misses, make merged token totals exact. Strict overlap was 0.975 on W1M; merged token totals are now exact (`maintainer::tokens`), overlap up to ties is 1.0 and the gate is 100% up to ties.
- **Done (P2.4b):** `spock-bench` with every TRD phase, per-phase JSON, resume by phase file (an interrupted `change-*` or `merge` rebuilds `main` unmeasured), cold/get probes on per-request counters. Still to check on real data: G2 GETs at realistic segment counts (a round can make more than one GET per segment when its runs are more than 64 KiB apart) and the 16 KiB `BLOCK` choice.
- **Done (P2.4c), G16:** a merge of segments with deleted docs writes exact token totals (stored total minus the analyzer's count over the deleted docs' `_source`, patched into the merged `.idx` with its checksum); `merge_drops_deleted_docs_and_leaves_no_delete_file` compares top 10 and every score with an index of the live docs (1e-5).
- **Done (P2.4c), G2:** coalescing joins runs across the smallest gaps within `max(256 KiB, bytes wanted)` per object per round (`plan_runs`), splitting at the largest gaps. On the W1M segments the runs of a round are MiB apart, so p50 GETs barely move (12, 17, 28, 47 at 1, 2, 5, 10 segments; bytes up about 15%): GETs grow by 3 to 4 per segment plus up to 10 for the stored docs. PRD G2 now notes that the 20-GET target holds up to about 3 segments of W1M size; segment counts must stay there (merge policy, P3).
- **Done (P2.4c), G12:** the bench reports `held_bytes` / `peak_held_bytes` (macOS `phys_footprint`, Linux `RssAnon`, sampled) next to `peak_rss_bytes`; G12 uses the held peak. W1M load: held 315 MiB against 360 MiB allowed (peak RSS 1,177 MiB was file-backed pages); merge: held 236 MiB for a 256 MiB heap. No writer or merge change was needed.
- **Deferred from P2.4c:** a multi-round merge test (more than MERGE_FANIN inputs with delete files); measure or remove the block-max residue under the exact average; gap blocks are not registered in-flight, so concurrent runs can fetch the same gap twice (bytes only); on the P2.5 box measure merge wall (12.7 to 16.1 s on W1M locally, partly re-analysis of deleted docs), validate the Linux RssAnon sampler against a cgroup peak, and re-check G2 bytes on S3.
- **Deferred from P2.4c:** the G2 GET count past 3 segments needs a different read plan (for example fewer, larger segments by merge policy, or a block-level term-dictionary index kept in the hotcache); coalescing cannot close MiB gaps within 2 MiB per query.

### P2.5 EC2 runner
- **Does:** scripts to start a same-region spot box, build, run `spock-bench` phase by phase, sync results to S3 after each phase, resume after an interruption, and clean up.
- **Files:** `scripts/bench/ec2-run.sh`, `scripts/bench/ec2-cleanup.sh`.
- **Done when** `shellcheck` passes, and a run killed mid-phase and restarted finishes with the same phase files.
- **Deferred from P2.4b:** phase files are not fsynced; the per-phase S3 sync is what makes results survive a lost box.
- **Done (P2.5 local):** `scripts/bench/{ec2-run,box-run,ec2-cleanup}.sh` and `test-resume-local.sh` (shellcheck clean; the kill test passes in local mode; the fsync before each sync lives in `box-run.sh`); hidden `spock-bench fixture`. The real spot run (EC2 launch, S3 sync, `tests/s3.rs` on real S3) is pending launch details from the user.

- **For the real spot run:** check the AMI's ssh user and root device, the SSM AMI parameter (arm64 by default now), SSH reachability (public IP or `SPOCK_USE_PRIVATE_IP`), `iceberg-slate` access to the bench bucket prefix, instance-role credentials in spock's S3 store (`tests/s3.rs` on the box), the `fresh=1` path (new box, `file://` root), and that the instance store mounts. The dataset is fetched on the box (P2.5b), so no laptop copy is involved. A box is left up after a run for inspection until `ec2-cleanup.sh` runs.
- **Deferred from P2.5b review:** if a box dies after `_STAGED` is put but before the download cleanup, a rerun on that box skips fetch_convert and leaves the raw downloads and convert/<d> on disk; remove them in stage_data's staged branch when SPOCK_DOWNLOADS is unset.

### P2.5b Box-side dataset fetch
- **Does:** an EC2 bench box never receives a dataset from the laptop. When a dataset is not staged in S3, the box downloads the raw files from their public URLs, converts them with `tools/datasets` (`spock-data`, moved into this repo as its own workspace), verifies every download and output against `scripts/bench/datasets.tsv`, and stages the outputs to S3. `ec2-run.sh` ships only the source tarball, runs against a box you started (`SPOCK_HOST`), and defaults to Graviton (`m6gd.xlarge`, arm64 AMIs; `SPOCK_ARCH=x86_64` for x86). `box-run.sh` passes each dataset's query file with `--queries` because `queries/` is shared.
- **Files:** `tools/datasets/` (the converter, its tests, samples and ingest fixtures), `scripts/bench/datasets.tsv`, `scripts/bench/{box-run,ec2-run,test-resume-local}.sh`.
- **Done when** `cargo test --manifest-path tools/datasets/Cargo.toml` passes; the converter reproduces the sha256 of the W1M and PMC files the bench was developed on from the raw downloads; `test-resume-local.sh` passes through the fetch-and-convert path (and rejects a wrong hash); `shellcheck` is clean; `ec2-run.sh --dry-run` makes no S3 call and copies no dataset.

### P2.7 Reader scaling (bench `scale`)
- **Does:** a bench phase `scale` (G18) that measures what happens to throughput and latency when independent reader processes are added against one index. Per mode (`s3`: 16 MiB cache, no disk tier; `warm`: own pre-warmed disk tier) and reader count (`--scale-readers 1,2,4,8,16`, `--scale-secs 60`, `--scale-modes s3,warm`), N child processes (hidden `scale-reader`) open `main` and run queries in a closed loop behind a common start time; the runner merges queries/s, latency percentiles, GETs/s, bytes/s, errors, throttles and retries, peak RSS and box CPU. Warm mode sizes each reader's disk budget to the warmed working set and records the copy bytes and seconds per step.
- **Files:** `src/bench/scale.rs`, `src/bench/mod.rs`, `src/bin/spock-bench.rs`, `tests/bench_smoke.rs`, `scripts/bench/box-run.sh`, `docs/PRD.md` (G18), `docs/TRD.md`.
- **Done when:** the smoke test runs `scale` on `file://` (readers 1,2; 2 s; both modes) and sees qps > 0 and no errors; the aggregation (percentiles over merged readers, rates) is unit-tested; the gate passes. The numbers on S3 come from a box run.
- **Deferred from P2.7 review:** store request timeout and retry policy (opendal `TimeoutLayer` / `RetryLayer`); without it one stuck S3 GET fails the scale step at window end + 60 s, so the phase fails.

### P2.8 In-flight queries per reader (bench `inflight`)
- **Does:** a bench phase `inflight` (G18) that asks how much one reader on one machine can do. One hidden `scale-reader` child (new `--concurrency C`, default 1, so `scale` is unchanged) opens `main` once and runs C query tasks sharing the one `Reader` and its cache. `--inflight auto` (default) starts at C=1 and doubles until throughput plateaus (under 10% gain twice), errors pass 1%, p50 passes 10x the C=1 p50, `--inflight-max 4096` is reached, or the projected GETs of the next s3 step pass `--inflight-max-gets 3000000`; `--inflight 1,4,16` runs a fixed list. Per mode it records `stop_reason`, where it stopped, and which resource looked saturated (CPU, network vs m6gd.xlarge limits, throttles); one progress line per step. Uses `--scale-secs` and `--scale-modes`; writes `inflight.json`, leaving `scale.json` alone. Readers share one `Reader` safely: `search(&self)` holds no lock across a query, and the cache's two mutexes guard only short map updates.
- **Files:** `src/bench/inflight.rs`, `src/bench/scale.rs`, `src/bench/mod.rs`, `src/bin/spock-bench.rs`, `tests/bench_smoke.rs`, `scripts/bench/box-run.sh`, `docs/PRD.md` (G18), `docs/TRD.md`.
- **Done when:** the smoke test runs `inflight` on `file://` (levels 1,4; 2 s; both modes) and sees qps > 0, no errors and the expected JSON shape; the stop rules, level doubling, cost projection and saturation labels are unit-tested; the gate passes. The numbers on S3 come from a box run.

### P2.6 Website
- **Does:** the project site, built with Zensical (`website/zensical.toml`, pages in `website/docs/`): What is spock?, How it works, OpenSearch API, Benchmarks (a "Goals at a glance" table, one row per goal with S3 and local-disk columns, filled from the `spock-bench` phase JSON files). Light and dark palettes, mermaid diagrams, tabbed command examples.
- **Files:** `website/zensical.toml`, `website/README.md`, `website/docs/{index,how-it-works,opensearch,benchmarks}.md`, `website/docs/stylesheets/extra.css`, `.gitignore` (`website/site/`, `website/.cache/`).
- **Done when:** `uvx zensical build` in `website/` finishes with no warnings, and every number on the benchmarks page traces to a phase file.
- **Open:** deployment (for example GitHub Pages) is not set up. The benchmarks page has PENDING rows (G3 rerun with a disk cache, G12 on PMC, G13, G15 and G17 on S3, G5 warm) to fill when those phase files exist; the OpenSearch page describes the server (P2.3) per the TRD and should be checked against it once it lands.

### P2.6b Website: visual redesign
- **Does:** the site now leads with the question (what if real-time ingestion is given up: how cheap is serving, and do reads scale with more readers) and the answers so far. New pages `cost.md` (cost per 1,000 cold and warm queries, GETs by segment count, requests per batch, all from measured request counts times PRD prices) and `scale.md` (design argument, G15 chart, pending race and N-concurrent-readers experiment). `how-it-works.md` and `benchmarks.md` use mermaid flowcharts, sequences and xychart-beta charts in place of most tables; the full numbers sit in a collapsible on the benchmarks page.
- **Also:** the prose is rewritten in the author's plain first-person voice. Percentile charts (p50, p90, p99 per row, log axis when the values span more than 10x) are static inline SVG made by `website/scripts/extract.py` (bench phase files to `website/data/w1m-s3.json`) and `website/scripts/charts.py` (to `website/snippets/charts/`), included with pymdownx.snippets.
- **Files:** `website/docs/{index,cost,scale,how-it-works,benchmarks,opensearch}.md`, `website/docs/stylesheets/extra.css`, `website/zensical.toml` (nav, markdown extensions), `website/scripts/`, `website/data/`, `website/snippets/`, `website/README.md`.
- **Done when:** `uvx zensical build --clean` reports no issues and every number traces to a phase JSON file.
- **Open:** the S3 run of W1M is complete and on the site (segments, parity, race, storage, real-S3 tests 4/4). Pending: PMC (G12 and PMC columns), the N-concurrent-readers experiment, and G5 warm on local disk.

### #15 Configurable Tantivy analyzers per text field
- **Does:** versioned per-field analyzer configuration in `spock.analyzer` (`default-v1` or `analyzers-v1:<json>`), built-in presets (`default-v1`, `default`, `raw`, `whitespace`, `en_stem`) and ordered custom Tantivy pipelines (simple/whitespace/raw/regex/ngram tokenizers; lowercase, remove-long, ASCII folding, stop words, language stemming, alphanumeric-only, compound split), validation at create/open/merge, analyzer-driven segment build, reader refresh, merge, deleted-doc token accounting, CLI create flags and load report, and `spock info` reporting; immutable index analysis with schema-tokenizer checks so incompatible postings cannot be combined.
- **Files:** `src/format/{analysis,schema,segment}.rs`, `src/{writer,reader}.rs`, `src/maintainer/{info,merge,tokens}.rs`, `src/bin/spock.rs`, `tests/{common/mod,writer,reader,merge,segment}.rs`, `docs/{PRD,TRD}.md`.
- **Done when:** `make check` passes; CLI creates a per-field `en_stem` index where `Running-shoes` matches `run`, while a default-v1 index keeps `spock.analyzer=default-v1` and the 40-byte boundary and query behaviour unchanged; configured English-stemmed/different-analyzer fields match local Tantivy across append, reopen, refresh and merge with deletes including BM25 parity after merge.

### #14 Expose field analysis and token inspection
- **Does:** library and CLI inspection (`AnalyzerConfig::inspect`/`analyze`, `inspect_index`, `spock analyze <text>`) that resolves a field's persisted analyzer or an explicit analyzer override from the index's metadata (also on an empty index) and reports each token's text, UTF-8 byte offsets, position and position length, plus analyzer/tokenizer name, provenance (`index`/`override`) and stage (`index_and_query`); validation errors name the valid fields or known analyzers.
- **Files:** `src/format/analysis.rs`, `src/bin/spock.rs`, `tests/analyze.rs`, `tests/cli.rs`, `docs/{PRD,TRD,TASKS}.md`.
- **Done when:** `make check` passes; `Running-shoes` analyzes to `running shoes` on legacy `title` and `run shoe` on stemmed `body`; punctuation, non-ASCII, the legacy 40-byte boundary, accent folding, stop-word position gaps and zero-token input match Tantivy pipelines; unknown fields/analyzers fail clearly; an empty index resolves from its metadata.
