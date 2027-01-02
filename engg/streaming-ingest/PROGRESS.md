# Streaming ingest progress

## 2027-01-02 — #82 implementation — streaming-ingest/consumer@4edc667 + uncommitted

- Added `IngestRunner` in `src/writer/ingest.rs` above `Writer`/`BatchSource`: resumes from `spock.last-batch-id` (`None` -> 0, `Some(last)` -> `last`), maps `batch_id = seq + 1` with checked add, commits through `Writer::load_reader` before acking, propagates `Error::Fenced`, polls with `poll_interval`, and takes shutdown between batches. Added gated `spock ingest` CLI with local or S3 buffer options, prefix/manifest, `--append-only`, `--poll-ms`, and Ctrl-C/SIGTERM shutdown with clean source close; added `tokio/signal` to the `ingest` feature.
- Fixed `BufferStore::Local` discovered by the integration fixture: `object_store` 0.12.5's `LocalFileSystem` rejects `PutMode::Update`, which `opendata-buffer` uses for manifest updates. Added optional `object_store = "0.12"` to the `ingest` feature and a private local store wrapper in `src/ingest/buffer.rs` that checks the version under an in-process mutex and overwrites (single-writer local dev/test semantics; S3 keeps native conditional puts).
- Added the single gated integration fixture `tests/all/ingest.rs`: commit-before-ack crash recovery via a failing ack wrapper, restart from `spock.last-batch-id`, concurrent log-policy merge paused before commit while batch 3 appends and rebases through CAS, and a second consumer fencing the first (`Error::Fenced`).
- Verification (all found passing; commands run by engineers with `CARGO_TARGET_DIR=/home/rajat/code/spock/target`): `cargo test --features ingest --lib ingest::buffer` (1 test), `cargo test --features server,ingest --test all ingest::` (1 test), `cargo check`, `cargo check --features ingest`, `cargo check --features server,ingest`, `cargo clippy --all-targets --features server,ingest -- -D warnings`, `cargo fmt --all -- --check`, and `cargo run --features server,ingest --bin spock -- ingest --help`.
- Lead review found no critical defects; the Major was the undocumented sole-writer requirement (now in DESIGN.md and `spock ingest --help`). Nits fixed: LocalStore doc scope, shared `last_batch_id` parser, `--heap-mib`, and an empty-index `resume_from == 0` assertion. All focused tests/check/clippy/fmt passed again.
- MinIO smoke: started `minio/minio:latest` via Docker on `127.0.0.1:19100` (`spockingest`/`spockingest-secret`, bucket `spock-ingest-test`) and ran a temporary example harness (removed after the run) with `AWS_ACCESS_KEY_ID=spockingest`, `AWS_SECRET_ACCESS_KEY=spockingest-secret`, `AWS_REGION=us-east-1`, `AWS_ENDPOINT_URL=http://127.0.0.1:19100`, `AWS_ALLOW_HTTP=true`, `SPOCK_S3_ENDPOINT=http://127.0.0.1:19100`, `cargo run --quiet --features server,ingest --example ingest_smoke`. It seeded 3 buffered batches through `BufferStore::S3`, ran `IngestRunner` with a paused log-policy merge rebasing on batch 3, and reported `minio smoke ok: root=s3://spock-ingest-test/smoke-d7080e2b-dd38-4c9b-b2e8-abff2d5be911 batches=3 last_batch_id=Some(3) merged=2 merge_attempts=1 docs=["a", "b", "c"]`.
- Buildkite/PR pending.

## 2027-01-02 — #82 kickoff — streaming-ingest/consumer@4edc667 + uncommitted

- Architect requested Phase 2 in [#78 comment 1535](https://git.alum.rkvv.in/RKVV/spock/issues/78#issuecomment-1535); child issue [#82](https://git.alum.rkvv.in/RKVV/spock/issues/82) defines the scope. Watchers are running for #78 and #82; acknowledged in [#78 comment 1540](https://git.alum.rkvv.in/RKVV/spock/issues/78#issuecomment-1540).
- Created `.worktree-82` from merged Forgejo main `4edc667` (includes #79/#81).
- MinIO/S3 note: `BufferStore::S3` maps to `opendata-common` 0.1.16 `ObjectStoreConfig::Aws`, whose factory calls `AmazonS3Builder::from_env()` and then sets region/bucket. Custom endpoints therefore use AWS variable names (`AWS_ENDPOINT_URL` or `AWS_ENDPOINT`), `AWS_ALLOW_HTTP=true`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`; `SPOCK_S3_ENDPOINT` only configures Spock's index `Store`. Docker with `minio/minio:latest` is available for a local smoke check.

1. Own `Cargo.toml`, `src/writer.rs`, `src/writer/ingest.rs`, and `src/bin/spock.rs`. Add `tokio/signal` to the `ingest` feature so gated CLI shutdown works with `--features ingest`. Add a gated `writer::ingest` module exposing `IngestConfig`, `IngestReport`, and `IngestRunner::{new, resume_from, run}` over `Writer` and `BatchSource`: resume from `spock.last-batch-id` (None -> 0, Some(last) -> last), map `batch_id = seq + 1` with checked add, commit via `Writer::load_reader`, ack only after commit, propagate `Error::Fenced`, and support graceful shutdown between batches with `poll_interval` when idle. Wire gated `spock ingest` with buffer store/prefix/manifest, `--append-only`, and `--poll-ms` options. Verify `cargo check`, `cargo check --features ingest`, `cargo check --features server,ingest`, `cargo clippy --all-targets --features server,ingest -- -D warnings`, `cargo fmt --all -- --check`, and `cargo run --features server,ingest --bin spock -- ingest --help`.
2. Own `tests/all.rs` and `tests/all/ingest.rs`. Add one gated integration fixture covering commit-before-ack crash recovery (commit batch 1 without ack, restart from `spock.last-batch-id`, resume seq 1 -> batch 2, no lost or duplicate docs), concurrent `LogMergePolicy` merge via CAS rebase while batches ingest, and consumer fencing propagated as `Error::Fenced`. Verify `cargo test --features server,ingest --test all ingest::` and `cargo clippy --all-targets --features server,ingest -- -D warnings`.
3. Manager owns `engg/streaming-ingest/{DESIGN,PROGRESS}.md`, runs a local MinIO end-to-end smoke check if the container/stack is available, records the exact command/result, opens the PR, verifies Buildkite, and reports on #78.

## 2027-01-01 — #79 implementation — streaming-ingest/buffer@a98b8a1 + uncommitted

- Added optional `ingest` feature with pinned `opendata-buffer =0.3.0` and `opendata-common =0.1.16`, feature-independent `BufferedBatch`/`BatchSource`/`BatchSink` in `src/ingest/mod.rs`, `Error::Buffer`/`Error::Fenced` in `src/lib.rs`, and the gated `src/ingest/buffer.rs` adapter with one in-memory roundtrip, resume, and fencing test. Mapped multi-entry/serialization buffer corruption to `Error::Buffer` and kept `BufferStore::Memory` test-only after lead review. Added `server,ingest` coverage to Makefile `ci-test`/`clippy` so Buildkite builds and tests the feature; documented the boundary in `DESIGN.md`.
- Engineer verification with `CARGO_TARGET_DIR=/home/rajat/code/spock/target`: `cargo check`, `cargo check --features server`, `cargo check --features ingest`, `cargo check --all-features`, `cargo check --features server,ingest`, and `cargo test --features ingest --lib ingest::buffer` (1 test) passed. `cargo clippy --all-targets --features ingest -- -D warnings` and `cargo fmt --all -- --check` passed. `cargo tree --features server -i opendata-buffer` and `-i opendata-common` found no such package; `cargo tree --features server,ingest` shows `opendata-buffer 0.3.0`, `opendata-common 0.1.16` once, and `slatedb 0.13.1`.
- Lead review found no critical or major defects; its four nits (test-only `Memory`, integrity error mapping, redundant `await_durable`, fencing doc) are fixed and re-verified. Buildkite/PR pending.

## 2027-01-01 — #79 kickoff — streaming-ingest/buffer@a98b8a1 + uncommitted

- Architect requested Phase 1 in [#78 comment 1519](https://git.alum.rkvv.in/RKVV/spock/issues/78#issuecomment-1519); child issue [#79](https://git.alum.rkvv.in/RKVV/spock/issues/79) defines the scope.
- Dependency check in a clean `.worktree-79`: `opendata-buffer =0.3.0` needs `opendata-common =0.1.16` pinned because its `^0.1.16` range otherwise selects `0.1.18` (SlateDB 0.14). With the exact pin, Cargo resolves SlateDB 0.13.1 and `cargo check --features opendata-buffer` succeeded. `opendata-buffer` and `opendata-common` have crate names `buffer` and `common`.
- Worktree `.worktree-79` is ready; dependency experiment was reset so implementation starts from merged main.

1. Own `Cargo.toml`, `Cargo.lock`, `src/lib.rs`, `src/ingest/mod.rs`, and `src/ingest/buffer.rs`. Add optional `ingest = ["dep:opendata-buffer", "dep:opendata-common"]` with exact `opendata-buffer = "=0.3.0"` and `opendata-common = "=0.1.16"`. Define `BufferedBatch { seq, payload }`, `BatchSource` (`next_batch`, `ack`), and a minimal `BatchSink` (`put`) in `src/ingest/mod.rs`; keep `src/ingest/` free of upward imports. Implement the `opendata-buffer` adapter behind `#[cfg(feature = "ingest")]` in `src/ingest/buffer.rs`, mapping fencing and other errors to `Error` without exposing `opendata-buffer` types. Add one focused unit test inside the gated module using a shared in-memory object store: producer writes two batches (seq 0, 1); consumer reads 0, acks 0, restarts with `resume_from(1)` and reads 1; opening a second consumer fences the first on both read and ack. Verify `cargo check`, `cargo check --features server`, `cargo check --features ingest`, `cargo check --all-features`, `cargo test --features ingest ingest::buffer`, `cargo clippy --lib --bin spock --features ingest -- -D warnings`, and `cargo fmt --all -- --check`. Confirm default and `server` builds do not pull `opendata-buffer`.

## 2027-01-01 — #72 lifecycle fixture — streaming-ingest/maintenance-verification@b84112f + uncommitted

- Added one fixture in `tests/all/expire.rs`. It covers warm/cold append-only writes, a native delete, partial-level Replace over a concurrent append, two-stage expiry, aged orphan GC, and exact timestamp pruning with the cold segment temporarily unavailable.
- `CARGO_TARGET_DIR=/home/rajat/code/spock/target cargo test --test all expire::` passed all 7 tests. `CARGO_TARGET_DIR=/home/rajat/code/spock/target cargo clippy --test all -- -D warnings` passed. The audit and fixture found no production change necessary.
- Lead review and Buildkite are pending.

## 2027-01-01 — #72 kickoff — streaming-ingest/maintenance-verification@b84112f + uncommitted

- [PR #76](https://git.alum.rkvv.in/RKVV/spock/pulls/76) passed [Buildkite #43](https://buildkite.com/vrajat/spock-forgejo/builds/43) on `071a435`. The architect squash-merged it as `b84112f` and requested the final issue in the [parent thread](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1494).
- Created `.worktree-72` from merged Forgejo main. The read-only audit found no concrete defect in expiry or GC. Reachability follows retained manifest entries, including each native delete reference, and does not depend on partition values.

1. Own `tests/all/expire.rs`. Add one partitioned lifecycle fixture covering append-only loads, one policy Replace concurrent with an append, retention and eventual removal of retired data/delete Puffins, orphan GC, and exact timestamp pruning with a cold file unavailable. Verify with `cargo test --test all expire::` and scoped lint. Reopen implementation scope only if the audit or test reproduces a defect.

## 2027-01-01 — #71 implementation — streaming-ingest/append-only@c795d03 + uncommitted

- Implemented opt-in append-only loads with partition routing and existing batch ID/CAS behavior. The writer plans every operation before uploading and rejects deletes, including a delete superseded later in a batch.
- With `CARGO_TARGET_DIR=/home/rajat/code/spock/target`, `cargo test --test all writer::` passed 28 tests, `cargo test --test all cli::` passed 7, and `cargo test --test all append_only` passed 2. The focused fixture measured zero range GETs on an existing partitioned index and verified CAS rebase, reader results, and compaction.
- `cargo clippy --lib --bin spock --test all -- -D warnings`, `cargo fmt --all -- --check`, and `cargo run --quiet --bin spock -- load --help` passed. The lead found no critical or major defects. The focused tests were strengthened with exact delete-line errors, zero PUTs on rejection, and zero range GETs across the retry. Both append-only cases passed again. See the #72 kickoff entry for the passing Buildkite run and merge.

## 2027-01-01 — #71 kickoff — streaming-ingest/append-only@c795d03 + uncommitted

- [PR #75](https://git.alum.rkvv.in/RKVV/spock/pulls/75) passed [Buildkite #41](https://buildkite.com/vrajat/spock-forgejo/builds/41) on `0f87138`. The architect squash-merged it as `c795d03` and requested #71 in the [parent thread](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1467).
- Created `.worktree-71` from merged Forgejo main and explored writer planning, lookup, and retries.

1. Own `src/writer.rs` and `src/ingest/plan.rs`. Add opt-in append-only writes, reject delete operations and empty append batches before uploading, preserve within-batch last-wins and batch ordering, and bypass ID resolution on every attempt. Verify with `cargo test --test all writer::`.
2. Own `src/bin/spock.rs`. Add `load --append-only` and help explaining the across-batch immutable ID contract. Verify with `cargo test --test all cli::`.
3. Own `tests/all/writer.rs`. Exercise append-only range reads, partition routing, CAS rebase and compaction with a small fixture. Cover input rejection and verify with `cargo test --test all append_only`.

## 2027-01-01 — #70 PR opened — streaming-ingest/compaction@01557ea + uncommitted

- Opened [Forgejo PR #75](https://git.alum.rkvv.in/RKVV/spock/pulls/75) and verified the head is `01557ea`. [Buildkite run #40](https://buildkite.com/vrajat/spock-forgejo/builds/40) passed lint and started the full test step. The [architect's clarification](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1439) requires the smallest segments in an oversized level. The policy now uses delete ratio for eligibility and always takes the smallest capped set. All 5 policy tests and focused Clippy passed after this adjustment.

## 2027-01-01 — #70 implementation — streaming-ingest/compaction@9310607 + uncommitted

- Automatic partitioned compaction selects one log-policy batch from Iceberg data and delete counts. Full mode retains the legacy unpartitioned behavior or selects one capped batch within a partition. Output carries the selected partition and recomputed timestamp bounds.
- With `CARGO_TARGET_DIR=/home/rajat/code/spock/target`, `cargo test --lib maintainer::merge_policy` passed 5 tests. `cargo test --test all` with filters `merge::`, `cli::`, `snapshot::`, and `partitioned_log_merge` passed 14, 7, 10, and 1 tests respectively. The partitioned integration fixture verifies the selected files, exact output bounds, and a concurrent append preserved by CAS rebase.
- `cargo clippy --lib --bin spock --test all -- -D warnings`, `cargo fmt --all -- --check`, and `git diff --check` passed before the lead review. The lead flagged reclaim trusting only manifest counts. Reclaim now verifies selected headers and native delete bitmaps before dropping data. `cargo test --test all fully_deleted_segments_are_reclaimed_without_a_new_segment` and `cargo test --test all partitioned_log_merge` each passed after the change. The lead confirmed the finding is resolved.

## 2027-01-01 — #70 kickoff — streaming-ingest/compaction@9310607 + uncommitted

- [PR #74](https://git.alum.rkvv.in/RKVV/spock/pulls/74) passed [Buildkite #38](https://buildkite.com/vrajat/spock-forgejo/builds/38) on `b041013`. The architect squash-merged it as `9310607` and requested #70 in the [parent thread](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1411).
- Created `.worktree-70` from merged Forgejo main. The [architect approved](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1435) retaining existing unpartitioned defaults and selecting one bounded batch per policy invocation.

1. Extend live manifest metadata in `src/table/snapshot.rs` with partition value, manifest spec ID, and position-delete count. Preserve stale comparison and live path semantics. Verify with `cargo test --test all snapshot::`.
2. Implement metadata-only partition and level selection and pure unit tests in `src/maintainer/merge_policy.rs`. Match Tantivy level eligibility and cap policy candidates within one partition. Verify with `cargo test --lib maintainer::merge_policy`.
3. Wire selection, partition output and bounds through `src/maintainer/{mod,merge}.rs`, `src/format/segment.rs`, and `src/bin/spock.rs`. Preserve Replace retries and legacy full merge. Verify with `cargo test --test all merge::` and `cargo test --test all cli::`.
4. Add one compact integration fixture in `tests/all/merge.rs` for levels, partition isolation, merged bounds, and append/Replace rebase. Verify with `cargo test --test all partitioned_log_merge`.

## 2027-01-01 — #69 implementation — streaming-ingest/pruning@1630418 + uncommitted

- Added timestamp metrics in `src/format/segment.rs` with writer and merge integration. Added pinned Iceberg planning in `src/table/snapshot.rs`, a selective DSL open in `src/reader.rs`, and CLI routing through it. The full reader path remains the fallback.
- All verification used `CARGO_TARGET_DIR=/home/rajat/code/spock/target`. `cargo test --test all writer::` passed 26, `cargo test --test all snapshot::` passed 10, `cargo test --test all merge::timestamped_segments_merge_and_reopen_with_the_date_field` passed 1, `cargo test --test all cli::` passed 7, and `cargo test --test all timestamp_pruning` passed 1.
- The pruning fixture compares the timestamp-sorted result with the full snapshot, then repeats against unavailable same-partition and different-partition Puffin files. A separate bounds fixture verifies persisted hour/day metrics and omitted bounds for null timestamps.
- The legacy merge test exercises the four-column schema. Partitioned merge remains gated on #70. The lead found no critical or major defects. The bounds engineer corrected a redundant merge local found by Clippy. `cargo clippy --lib --bin spock --test all -- -D warnings` and `cargo fmt --all -- --check` passed. Buildkite is pending.

## 2027-01-01 — #69 kickoff — streaming-ingest/pruning@1630418 + uncommitted

- [PR #73](https://git.alum.rkvv.in/RKVV/spock/pulls/73) passed [Buildkite #36](https://buildkite.com/vrajat/spock-forgejo/builds/36) on `d2cf6e9`. The architect squash-merged it as `1630418` and requested #69 in the [parent thread](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1370).
- Created `.worktree-69` from the merged Forgejo main and started read-only exploration of bounds, snapshot scan planning, scoring, and focused coverage.
- Next, settle the pruning path and delegate file ownership. #69 requires its own PR and a passing Buildkite run.

## 2027-01-01 — CI follow-up — streaming-ingest/partitioning@ab99e49 + uncommitted

- [Buildkite run #35](https://buildkite.com/vrajat/spock-forgejo/builds/35) failed on `ab99e49`. The worker journal shows failures in both lint and test, with full job output behind Buildkite sign-in.
- The writer engineer reproduced and fixed two Clippy findings in `src/writer.rs`. `CARGO_TARGET_DIR=/home/rajat/code/spock/target cargo clippy --lib --bin spock -- -D warnings` passed after correction. Rustfmt checks passed on the changed writer, CLI, format, snapshot, merge and test paths.
- Superseded by the #69 kickoff entry. Buildkite passed on the lint fix. The first test job failure remains unclassified.

## 2027-01-01 — PR opened — streaming-ingest/partitioning@ab99e49

- Opened [Forgejo PR #73](https://git.alum.rkvv.in/RKVV/spock/pulls/73), verified the head matches the local commit, and [posted the link on #48](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1356).
- [Buildkite run #35](https://buildkite.com/vrajat/spock-forgejo/builds/35) reported pending on the PR head. Check `/repos/RKVV/spock/commits/ab99e49775f521433ce56f95f7130ff383e4efe6/statuses` before advancing. GitHub main was an ancestor of Forgejo main at the tip check and is maintainer-published.

## 2027-01-01 — Implementation — streaming-ingest/partitioning@3c9f108 + uncommitted

- Delegated writer and CLI, snapshot and maintenance, and integration coverage to GPT-6 Luna engineers with low reasoning. The project design records the timestamp and merge choices.
- `CARGO_TARGET_DIR=/home/rajat/code/spock/target cargo test --test all writer::` passed 26 tests, and the same command with `snapshot::` passed 10. Earlier compile failures in the table builder and test manifest access, the Avro partition field name failure, and timestamp fixture errors were corrected before these runs.
- The [architect’s guardrails](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1349) call for focused coverage and preserving the `src/` dependency graph. The three partitioning cases use small local fixtures. The code adds no upward imports.
- The lead flagged retained build hotcaches and temp segment files across partitions. The writer now builds and uploads partition spools in sequence, with only one built segment retained at a time. The writer command passed all 26 tests again after this change. The lead confirmed the fix and checked the focused fixtures and source dependencies.

## 2027-01-01 — Kickoff — streaming-ingest/partitioning@3c9f108 + uncommitted

[Forgejo #48](https://git.alum.rkvv.in/RKVV/spock/issues/48) tracks partitioning, pruning, compaction, append-only writes, and maintenance verification. The earlier tiered-merge investigation is preserved at `tiered-merge-design@8615bc7:engg/streaming-ingest/DESIGN.md`. Issue #48 records the updated design direction.

- Posted [readiness on #48](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1345) and created `.worktree-68` from `rkvv/main@3c9f108` to isolate the work from the main checkout's existing edits.
- Started read-only exploration of [#68](https://git.alum.rkvv.in/RKVV/spock/issues/68). Implementation and verification are pending.
- Next, use the exploration to assign file ownership and focused tests. Open the #68 PR, verify Buildkite on its head, and report the result on #48. Issues #69–#71 depend on #68. Issue #72 depends on #68–#71.

### Issue #68 implementation plan

1. Writer and CLI. Own `src/writer.rs`, `src/format/schema.rs`, `src/format/segment.rs`, and `src/bin/spock.rs`. Preserve existing create APIs, expose optional hour/day partitioning, and produce one data file per partition in an atomic snapshot. Verify with `cargo test --test all writer::`.
2. Snapshot and maintenance safety. Own `src/table/snapshot.rs`, `src/format/deletes.rs`, and `src/maintainer/merge.rs`. Preserve partition keys on position deletes and keep data and delete manifests readable. Reject existing merge on partitioned tables until #70 provides partition-aware merge. Verify with `cargo test --test all snapshot::`.
3. Integration coverage. Own `tests/all/writer.rs`. Verify day/hour metadata and routing, missing timestamp handling, immutable configuration, cross-partition overwrite and delete, and legacy unpartitioned behavior. Verify with `cargo test --test all partitioned`.

### Issue #69 implementation plan

1. Timestamp metrics. Own `src/format/segment.rs`, `src/writer.rs`, and `src/maintainer/merge.rs`. Record inclusive UTC timestamp bounds on DataFile field 5 when the Iceberg schema contains the configured timestamp column. Omit unknown bounds and preserve legacy schema compatibility. Recompute metrics over live documents in merged output. Verify with `cargo test --test all writer::` and focused merge coverage.
2. Scan planning and bounded open. Own `src/reader.rs`, `src/table/snapshot.rs`, and `src/query/opensearch.rs`. Use Iceberg's timestamp predicate and `plan_files()` to select paths, with Spock's native manifest reader retaining suffix offsets and deletes. Preserve the existing unfiltered API and exact full-corpus BM25. Expose a cold DSL query entry point for a current or pinned snapshot and conservatively identify eligible requests. Verify with `cargo test --test all reader::`.
3. Integration coverage. Own `tests/all/writer.rs` and `tests/all/reader.rs`. Use small fixtures to check persisted bounds, partition and same-partition pruning, delete visibility, and equality for the supported query surface. Verify with `cargo test --test all timestamp_pruning`.

4. CLI entry point. Own `src/bin/spock.rs`. Route DSL queries through the cold request-aware reader entry point, including the explicitly pinned snapshot path. Verify with `cargo test --test all cli::`.

The [architect approved](https://git.alum.rkvv.in/RKVV/spock/issues/48#issuecomment-1380) pruning timestamp-sorted searches where output stays exact. The cold path falls back for BM25 scoring and request shapes where equivalence cannot be established. Existing views and the server retain their eager reader lifecycle.
