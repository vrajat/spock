# Integration test suite progress

## 2027-01-01 Implementation and lead review · ci/integration-test-suite@649405a + uncommitted

- [The suite](../../tests/all.rs) registers all 23 modules. [The allocator helper](../../tests/common/alloc.rs) runs heap measurements in filtered subprocesses, preserving their process-wide counters. The catalog worker filters and Grafana fixtures follow their new module paths.
- The [benchmark S3 check](../../scripts/bench/box-run.sh) selects the S3 module through the consolidated target. `bash -n scripts/bench/box-run.sh` passed.
- The engineer passed `cargo fmt --all --check`, `git diff --check`, `cargo metadata --no-deps --format-version 1`, and `cargo nextest list --test all`. Lead review found no defects in the working diff.
- Next step is the agit PR and Buildkite verification. `cargo nextest list --features server,bench --test all` passed and listed the bench and server-backed modules. The engineer removed redundant inner feature gates in the reviewed snapshot `f1010de` and rechecked formatting and whitespace. Opening the PR requires explicit authorization after automatic approval review blocked publication.

## 2027-01-01 Plan · ci/integration-test-suite@649405a + uncommitted

[Issue 62](https://git.alum.rkvv.in/RKVV/spock/issues/62) specifies the goal, test layout, and acceptance criteria. The branch starts at Forgejo main in a dedicated worktree.

1. Consolidate the integration crates. Own `tests/*.rs`, `tests/all/*.rs`, and `Cargo.toml`. Keep all tests, fixtures, ignores, feature gates, and shared helper behavior. Check `cargo fmt --all --check`, Cargo metadata, and focused Nextest discovery. Verify full lint and execution on the PR head through CI.
2. Keep the benchmark S3 check working with the consolidated binary. Own `scripts/bench/box-run.sh`. Preserve its release profile, S3-only selection, and logging. Verify with `bash -n scripts/bench/box-run.sh`.
