# Forgejo CI progress

## Slow-test notes and reader ownership · ci/forgejo-buildkite@fdcfa8e + uncommitted

Timings below are individual Nextest elapsed times from the Buildkite output. They include fixture setup and overlap with other tests. The `cold` tests listed here each rebuild the same wide fixture: three 4,000-document segments and four Iceberg commits, including the delete snapshot. They then exercise their own reader or cache behavior.

| Test | Observed time | Work that explains the time |
| --- | ---: | --- |
| `segment::build_heap_stays_near_heap_mib` | 28.775s | Builds and writes a 50,000-document Tantivy segment under a 64 MiB heap budget, records peak heap, then reads the segment header and checks the memory and suffix bounds. |
| `reader::view_at_survives_concurrent_refresh` | 21.058s, 21.548s | Repeats 50 sequential rounds. Each writes and commits a segment, then overlaps `view_at` and `refresh` for the new snapshot and again for an older snapshot. |
| `cold::a_restart_opens_with_one_get_and_queries_with_none` | 13.993s, 13.641s | Builds the wide fixture, runs baseline and cached queries, closes and reopens a disk cache, then asserts one GET to open and zero reads to query. |
| `cold::a_disk_hit_is_promoted_to_memory` | 13.977s, 13.485s | Builds the wide fixture, populates and reopens a disk cache, then verifies a disk hit promotes the block to memory. |
| `cold::a_refresh_after_an_append_fetches_only_the_new_snapshots_objects` | 13.708s | Builds the wide fixture, warms a reader, appends and commits one document, then checks refresh reads only new snapshot objects. |
| `cold::a_cold_get_takes_at_most_three_rounds` | 13.691s, 13.443s | Builds the wide fixture and reader, then checks the round count for a cold document fetch. |
| `cold::blocks_of_a_large_segment_serve_a_second_reader_process` | 13.485s, 13.606s | Builds the wide fixture, fills a disk cache with one reader, reopens it with another, and verifies no store reads are needed for the query. |
| `cold::concurrent_identical_cold_queries_do_not_double_fetch` | 13.523s | Builds the wide fixture, measures a baseline query, then runs four identical cold queries concurrently and checks fetch deduplication. |
| `cold::a_cold_query_makes_one_get_per_segment_file_per_round` | 13.399s, 13.214s | Builds the wide fixture and checks range GET grouping for a cold query. |
| `cold::per_request_counts_are_each_requests_own` | 13.217s | Builds the wide fixture, runs open, get, and search operations, and reconciles per-request with store-wide counters. |
| `cold::cold_open_and_first_query_take_at_most_eight_rounds` | 13.085s | Builds the wide fixture, opens a fresh reader, then checks cold open and first query round budgets. |
| `cold::a_repeated_query_makes_no_reads` | 13.019s | Builds the wide fixture, warms a query, then verifies repeating it needs no store reads. |
| `cli::a_lost_race_exits_with_code_3` | 12.621s | Writes 40,000 documents and starts a real CLI load, races it against a one-document load, then waits for the larger load to lose and verifies the committed winner. |

These elapsed times are not additive because Nextest runs tests concurrently. The repeated `cold` fixture creation is a likely shared cost, but setup and measured operation durations have not been split yet.

### Reader snapshot and in-memory sharing

Iceberg snapshot IDs identify immutable table states. `Reader::view_at(id)` reads the current table metadata, selects the requested snapshot from that metadata, and opens its view. `Reader::refresh()` reads the latest root and table metadata, opens the current snapshot view, atomically swaps `Reader.current`, then prunes old entries from the reader's shared in-memory maps.

One `Reader` owns one `Arc<Shared>`. Its current view, `view_at`, and `refresh` all use that same `Shared`, whose `segments` map holds `Arc<OpenSegment>` by object path and whose `deletes` map holds `Arc<DeleteData>`. `refresh_lock` serializes refresh calls with each other. It does not serialize `view_at` against refresh. Different `Reader` instances construct different `Shared` maps. Their configured block cache may be shared through cloned `CacheConfig`, and they refer to the same object store, but they do not share these `segments` or `deletes` maps.

While opening a view, `Shared::open` resolves the requested snapshot's manifest entries. Under the segment and delete map mutexes it clones `Arc`s for entries already present. Those clones pin the objects while the open later awaits missing segment suffixes or delete files and builds a searcher. `refresh` calls `prune` after publishing its new current view. Prune removes map entries whose strong reference count says only the map owns them. A clone already held by an in-flight open survives removal from the map. Newly opened objects are inserted into the maps and cloned into that open's local `held` maps.

The test named `view_at_survives_concurrent_refresh` establishes that an explicit historical `view_at(id)` and `refresh()` can overlap on one Reader while shared maps are reused and pruned. Each round first commits a new snapshot, overlaps opening that snapshot with refresh, then overlaps opening an older snapshot with another refresh. The test checks both calls succeed. Its 50 rounds increase repeated exposure to different interleavings; the code has no barrier that proves the vulnerable timing occurred, so this is stress coverage rather than deterministic race reproduction. The files inspected for this explanation are `src/reader.rs` and `tests/reader.rs`.

## 2027-01-01 Cache recovery test · ci/forgejo-buildkite@ff76619

- Run the cache recovery test's writer and reader phases on separate Tokio runtimes. Writer runtime shutdown releases background task references before reopening, while the writer still drops the cache without calling `close()`.
- `git diff --check` passed. Pushed to PR #51 for Buildkite verification. No local test was started on the shared agent host.

## 2027-01-01 Project Nextest tool · ci/forgejo-buildkite@1fc1edb

- Declared the verified Aqua Nextest version `0.9.155` in `mise.toml`. CI now uses the bootstrap's `mise install` and runs the existing test target through `mise exec`.
- TOML parsing, `bash -n .buildkite/forgejo-ci.sh`, and `git diff --check` passed. Pushed to PR #51. The cache-reopen failure observed on the prior run remains open.

## 2027-01-01 Mise tool and cache fix · ci/forgejo-buildkite@82388be

- The agent rejected the `cargo-nextest` shorthand and ran Make without Nextest. The shared Mise cache restore also attempted to overwrite protected JDK files. Switched to an explicit Aqua tool identifier and installation and removed the shared Mise cache from the Forgejo pipeline.
- `bash -n .buildkite/forgejo-ci.sh`, `git diff --check`, and the strict Buildkite upload dry run passed. Pushed to PR #51. Live verification is pending.

## 2027-01-01 Cargo cache cleanup · ci/forgejo-buildkite@eaf270c

- Removed the Cargo Git cache from the Forgejo YAML because `Cargo.lock` contains no Git sources. Strict Buildkite YAML dry run and `git diff --check` passed. Pushed the change to PR #51.

## 2027-01-01 Nextest and lint · ci/forgejo-buildkite@83b0bc8

- Added a dedicated Buildkite lint step using `make fmt-check clippy` and a CI-only Nextest target that runs the default and server test binaries plus Cargo doctests. Mise resolves Nextest through its Aqua registry entry. The test step checks the lint outcome before reporting success.
- `bash -n .buildkite/forgejo-ci.sh`, `make -n ci-test`, `git diff --check`, and strict Buildkite pipeline upload dry run passed. Pushed to PR #51 and verified its head. Live verification is pending. During run #3, the server-feature Cargo command was observed executing the merge integration binary after compilation.

## 2027-01-01 Cache integration rerun · ci/forgejo-buildkite@fe80b68

- Run #2 passed the unit-test phase and hit `EMFILE` in `a_round_with_a_disk_tier_is_one_get_on_a_multi_thread_runtime` in `tests/cache.rs`. The test repeatedly opens and reopens a disk cache.
- Set the job's soft file limit to the agent's hard limit and log the effective value. `bash -n .buildkite/forgejo-ci.sh` and `git diff --check` passed. The PR update triggered [run #3](https://buildkite.com/vrajat/spock-forgejo/builds/3). `/proc/<cargo-pid>/limits` confirmed Cargo inherited 524,288. The build reached the segment integration test executable.

## 2027-01-01 CI file limit · ci/forgejo-buildkite@48ea67f

- Run #1 exhausted the agent's 1,024 soft file descriptor limit during parallel unit tests. `systemctl show buildkite-agent -p LimitNOFILE -p LimitNOFILESoft` confirmed a hard limit of 524,288, and Forgejo recorded the failure callback.
- Raised the soft limit to at least 16,384 for Spock CI before `make test`. `bash -n .buildkite/forgejo-ci.sh` and `git diff --check` passed. The push to PR #51 triggered [Buildkite run #2](https://buildkite.com/vrajat/spock-forgejo/builds/2), and Forgejo reported `pending` for `48ea67f`.
- Forgejo subsequently reported `failure`. The agent journal recorded a successful upload and exit status 2 from the test step. The test output is needed to identify the remaining failure.

## 2027-01-01 PR verification · ci/forgejo-buildkite@a523b54

- Opened [Forgejo PR #51](https://git.alum.rkvv.in/RKVV/spock/pulls/51) through the agit ref. Verified `refs/pull/51/head` at `a523b54` and confirmed both remote `main` tips still matched at `b8a91f8`.
- The PR event triggered [Buildkite run #1](https://buildkite.com/vrajat/spock-forgejo/builds/1). The live agent checkout used the requested Forgejo SSH URL and contained `a523b54` and the repository CI YAML. Forgejo received `pending` in the `buildkite/spock-forgejo` context while Cargo was compiling. The terminal callback will be visible on the same commit.

## 2027-01-01 PR preparation · ci/forgejo-buildkite@b8a91f8 + uncommitted

- Forgejo webhook `2` is active at the internal relay URL and includes push and pull request events. The homelab route configuration now maps `RKVV/spock` to `spock-forgejo`. This supersedes the earlier observation that the webhook and route were absent.
- Fetched both remotes and confirmed `main` matched at `b8a91f8`. Rechecked the dedicated YAML with the Buildkite agent's strict dry run. The PR will include the dedicated YAML and its scripts. The test build and commit status are pending the PR event.

## 2027-01-01 setup · main@b8a91f8 + uncommitted

- Updated the dedicated [pipeline YAML](../../.buildkite/pipeline-forgejo.yml) and [status wrapper](../../.buildkite/forgejo-ci.sh) from the local worktree. Left the default YAML and bootstrap as supplied. The [design](DESIGN.md) records the initial Buildkite upload step and webhook settings.
- Registered Forgejo deploy key `2` as read-only. A `git clone --depth=1 --branch main ssh://git@git.alum.rkvv.in:2222/RKVV/spock.git` under `sudo -n -Hu buildkite-agent` checked out `b8a91f8`. The service was active and its current journal contained `queue=getafix`. Both remote `main` tips matched before setup.
- `bash -n` and `buildkite-agent pipeline upload --dry-run --no-interpolation .buildkite/pipeline-forgejo.yml` passed. A local harness with stubbed `curl`, `mise`, and bootstrap checked pending and terminal payloads, CI and bootstrap failure, relay failure with either CI outcome, exit codes, and token handling. No live build ran.
- The live relay answered `/healthz` with HTTP 200 and had only the `RKVV/pmgmt` route. Its Buildkite token had only `write_builds`. Forgejo had no Spock webhook. Once Buildkite management access and the Spock secret are available, verify the pipeline settings and cluster secret, publish the CI files to the refs the pipeline will build, and complete the relay and webhook setup. The live upload and Forgejo status round trip remain unverified.
