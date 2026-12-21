# Progress: native Tantivy delete files

## Current state

- Branch `feature/tantivy-delete-files`, based on refreshed `main` at `bc71056` after a clean rebase; the original work started from the pre-rewrite `main` tip `03cfce1`.
- All implementation, documentation and validation are recorded in this commit.
- [DESIGN.md](DESIGN.md) records the native `.del`-in-Puffin format and the POC decision: no migration, dual-format reader, or other backward-compatibility work; `spock.format=1` stays unchanged.

## What changed

- Replaced `format::dv` with `format::deletes`: complete native Tantivy `.del` bytes (alive bitset plus footer) in `spock-tantivy-delete-v1` blobs in `*.del.puffin`.
- Added footer/version/CRC, exact alive-bitset length, `max_doc`, and padding validation. Malformed stored bytes return errors instead of reaching Tantivy assertions.
- `SnapshotBuilder` unions new Roaring doc ids with existing native deletes and writes replacement blobs; `DvRef`/`LiveSegment.dv` became `DeleteRef`/`LiveSegment.delete`.
- Reader caches validated `DeleteData` and `SnapshotDirectory` serves its stored bytes directly. Merge copies those bytes unchanged into its local Tantivy directory.
- Updated info suffix accounting, expire/gc tests, benchmark terminology, canonical docs, public website, and the deletes lesson.

## Validation

- Rebased cleanly onto refreshed `main` (`bc71056`); no source or test conflicts. The rewritten delete-lesson base commit was skipped as an equivalent cherry-pick.
- `mise exec -- cargo fetch`: passed.
- `mise exec -- cargo test --test reader`: 11 passed.
- `mise exec -- cargo test --test snapshot`: 10 passed, including native round-trip/corruption and Puffin metadata checks.
- `mise exec -- cargo test --test merge --test expire --test cold --test writer`: 37 passed (9 cold, 6 expire, 9 merge, 13 writer). Existing cold-open round/read assertions passed unchanged.
- `git diff --check` and `mise exec -- cargo fmt --all --check`: passed.
- `mise exec -- cargo test`: full default suite passed (3 pre-existing ignored memory tests).
- `mise exec -- make docs-build learn-build`: both sites built with no issues.
- `mise exec -- cargo test --features server`: full suite passed, including 10 server tests (3 pre-existing ignored memory tests).
- `mise exec -- make clippy`: passed for default, server and bench all-target configurations. The first default run found one collapsible `if` in `format/deletes.rs`; it was collapsed and the rerun passed.
- Final `mise exec -- cargo test --test snapshot`: 10 passed after the Clippy cleanup.
- Independent lead review: no blocking findings. It confirmed format validation, metadata cardinality, cache identity, direct reader/merge bytes, reachability and stale checks. A stale test name in `docs/TASKS.md` was fixed. Its only testing suggestion was an additional merge-local byte-for-byte assertion; reader byte identity and merge behavior are already covered.

## Next

The POC replacement is ready on `feature/tantivy-delete-files`. No services or cloud benchmarks are required. Native alive sets are denser than sparse Roaring DVs (roughly one bit per segment document plus footer), so a future production decision should measure storage/open-byte impact on realistic large segments. The parity report key is now `merged_segments_had_deletes`.
