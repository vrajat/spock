# Deterministic race tests

[Issue 64](https://git.alum.rkvv.in/RKVV/spock/issues/64) targets two timing-dependent tests and indexing time in CI. The [Forgejo CI timings](../forgejo-ci/PROGRESS.md) record about 21 seconds for the reader race and 12.6 seconds for the CLI race.

Optimize dependencies at level 2 in the dev profile. Replace the reader stress loop with a single historical view paused while refresh publishes its new snapshot and prunes the caches. Check the CLI's error reporting directly with a lost-race error and retain coverage for status 3 and the stderr diagnostic.

Verify each change locally with a focused check. Use a Buildkite run to verify the full suite and compare elapsed test time against a baseline measured under comparable conditions.
