# Dependency cleanup progress

## 2027-01-01 CI lint fix · dep-cleanup/cache@52f1e00 + uncommitted

[PR #67](https://git.alum.rkvv.in/RKVV/spock/pulls/67) failed [Buildkite run 32](https://buildkite.com/vrajat/spock-forgejo/builds/32). Clippy flagged `mod cache` inside `src/cache/mod.rs` with `module_inception`, superseding the earlier lead assessment of that lint. The engineer renamed the private module to `block`, preserving the public exports, and updated the TRD paths.

The engineer reproduced the failure with `CARGO_TARGET_DIR=/home/rajat/code/spock/.worktree-62/target cargo clippy --all-targets --all-features -- -D warnings`. The same command passed after the rename, and `cargo fmt --all -- --check` passed. Next: push the fix to PR #67 and confirm Buildkite on the updated head.

## 2027-01-01 implementation verified · dep-cleanup/cache@d48d4da + uncommitted

The engineer moved the coalescing block cache and both Foyer pools to [src/cache/](../../src/cache/mod.rs) and migrated callers. The moved implementations differ only in imports and a doc link. The branch fast-forwarded to Forgejo main at `d48d4da` before implementation.

- `cargo fmt --all --check` passed.
- `CARGO_TARGET_DIR=/home/rajat/code/spock/.worktree-62/target cargo test --all-features --test all cache` passed all 17 selected tests.
- `rg -n 'index::' src/cache src/catalog` found no matches. The adapter directory contains `mod.rs`, `directory.rs`, and `resolve.rs`.

The lead reviewed the diff against `d48d4da` and confirmed the module boundaries and test evidence. The engineer corrected the moved-file references in [TRD](../../docs/TRD.md) and the [SSD cache design](../segment-cache/DESIGN.md), including the adjacent Iceberg FileIO link. `git diff --check` and file existence checks for all three targets passed.

Next: open the authorized Forgejo PR and verify Buildkite on its head.

## 2027-01-01 plan · dep-cleanup/cache@d48d4da + uncommitted

[Issue 66](https://git.alum.rkvv.in/RKVV/spock/issues/66) moves the Foyer pools and coalescing block cache below the Tantivy adapter so the catalog can use the cache directly. The [cache design](../segment-cache/DESIGN.md) describes the existing behavior.

1. Engineer owns `src/cache/`, `src/index/`, `src/lib.rs`, `src/catalog/{catalog,iceberg_io}.rs`, `src/{reader,writer}.rs`, `src/bin/spock.rs`, `src/bench/{live,probe,report,scale}.rs`, and `tests/all/{cache,cold,reader,server}.rs`. Re-export the moved cache API, preserve both Foyer pools and existing read behavior, and migrate all callers. Verify the module boundary with `rg -n 'index::' src/cache src/catalog` and inspect the adapter file list. Verify formatting with `cargo fmt --all --check` and behavior with `cargo test --all-features --test all cache`.
2. Lead reviews the integrated changes and engineer evidence. Manager records the result and the status of Buildkite verification on a PR head.

3. Review follow-up owns `docs/TRD.md` and `engg/segment-cache/DESIGN.md`. Update references to the moved cache files and verify the referenced paths exist with `test -f` and the diff passes `git diff --check`.
