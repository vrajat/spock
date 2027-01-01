# Forgejo CI progress

## 2027-01-01 PR preparation · ci/forgejo-buildkite@b8a91f8 + uncommitted

- Forgejo webhook `2` is active at the internal relay URL and includes push and pull request events. The homelab route configuration now maps `RKVV/spock` to `spock-forgejo`. This supersedes the earlier observation that the webhook and route were absent.
- Fetched both remotes and confirmed `main` matched at `b8a91f8`. Rechecked the dedicated YAML with the Buildkite agent's strict dry run. The PR will include the dedicated YAML and its scripts. The test build and commit status are pending the PR event.

## 2027-01-01 setup · main@b8a91f8 + uncommitted

- Updated the dedicated [pipeline YAML](../../.buildkite/pipeline-forgejo.yml) and [status wrapper](../../.buildkite/forgejo-ci.sh) from the local worktree. Left the default YAML and bootstrap as supplied. The [design](DESIGN.md) records the initial Buildkite upload step and webhook settings.
- Registered Forgejo deploy key `2` as read-only. A `git clone --depth=1 --branch main ssh://git@git.alum.rkvv.in:2222/RKVV/spock.git` under `sudo -n -Hu buildkite-agent` checked out `b8a91f8`. The service was active and its current journal contained `queue=getafix`. Both remote `main` tips matched before setup.
- `bash -n` and `buildkite-agent pipeline upload --dry-run --no-interpolation .buildkite/pipeline-forgejo.yml` passed. A local harness with stubbed `curl`, `mise`, and bootstrap checked pending and terminal payloads, CI and bootstrap failure, relay failure with either CI outcome, exit codes, and token handling. No live build ran.
- The live relay answered `/healthz` with HTTP 200 and had only the `RKVV/pmgmt` route. Its Buildkite token had only `write_builds`. Forgejo had no Spock webhook. Once Buildkite management access and the Spock secret are available, verify the pipeline settings and cluster secret, publish the CI files to the refs the pipeline will build, and complete the relay and webhook setup. The live upload and Forgejo status round trip remain unverified.
