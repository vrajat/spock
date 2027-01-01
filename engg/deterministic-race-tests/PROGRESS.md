# Deterministic race tests progress

## 2027-01-01 Integrated review · ci/deterministic-race-tests@a916424 + uncommitted

- The lead reviewed the issue 64 diff and engineer verification against the implementation plan. No defects were reported. `git diff --check` passed.
- The debug-only `ReaderConfig` field is covered by default initialization. External debug builds using exhaustive config literals need to set the field or use the default struct update.
- The authorized Forgejo PR and its Buildkite result are the next checkpoint.

## 2027-01-01 Focused verification · ci/deterministic-race-tests@a916424 + uncommitted

- A Python `tomllib` assertion passed for `profile.dev.package."*".opt-level == 2` and the unchanged default Spock optimization level of 0.
- `cargo test --test all reader::view_at_survives_concurrent_refresh -- --exact` passed in 0.07 seconds after the build. The test refreshes to a replacement while the historical open holds a cached segment and delete vector and still needs one segment.
- `cargo test --bin spock a_lost_race_exits_with_code_3` passed in under 0.01 seconds after the build. The unit test exercises the CLI error reporter and checks status 3 and its stderr prefix. The cold optimized build took 6 minutes 29 seconds.
- The engineers checked formatting for the changed Rust files. Integrated review and Buildkite verification are next.

## 2027-01-01 Verification checkpoint · ci/deterministic-race-tests@a916424 + uncommitted

- The dependency profile and both test changes are in the isolated worktree. `git diff --check` passed. The focused reader and CLI commands are building the optimized profile.
- The base commit passed [Buildkite run 29](https://buildkite.com/vrajat/spock-forgejo/builds/29). Forgejo reports 103 seconds between the pending and success callbacks. That interval includes build and job overhead. The Buildkite log returned HTTP 403.
- The maintainer authorized opening a Forgejo PR and verifying its Buildkite run. GitHub main is an ancestor of the Forgejo base and remains maintainer-pushed.

## 2027-01-01 Implementation plan · ci/deterministic-race-tests@a916424 + uncommitted

The isolated worktree starts at Forgejo main after the integration suite consolidation. See [the design](DESIGN.md) for issue scope and baseline evidence.

1. Own `Cargo.toml`. Set dependency optimization to level 2 in the dev profile. Verify with a `tomllib` assertion over the dev package override.
2. Own `src/reader.rs`, `tests/all/reader.rs`, and ReaderConfig literals in `src/bench/` and `tests/all/cold.rs` if required. Pause one historical open after pinning cache entries, refresh to a new head, and assert the old view opens with expected contents. Verify with `cargo test --test all reader::view_at_survives_concurrent_refresh -- --exact`.
3. Own `src/bin/spock.rs` and `tests/all/cli.rs`. Replace the timing race with a unit test that verifies the lost-race exit status and stderr diagnostic through the CLI error path. Verify with `cargo test --bin spock a_lost_race_exits_with_code_3`.
