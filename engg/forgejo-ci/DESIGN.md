# Forgejo-triggered Buildkite CI

A push or pull request in `RKVV/spock` should run `make test` on the Buildkite `getafix` queue and report the result on the Forgejo commit. The Forgejo relay starts builds through the Buildkite API. Keep source-provider triggers disabled and use a separate pipeline so existing pipeline definitions and settings stay intact.

The target pipeline is [vrajat/spock-forgejo](https://buildkite.com/vrajat/spock-forgejo). Set its repository to `ssh://git@git.alum.rkvv.in:2222/RKVV/spock.git` and use the agent's read-only Forgejo deploy key. Configure its initial steps as follows.

```yaml
steps:
  - label: ":pipeline: Upload Forgejo CI steps"
    command: buildkite-agent pipeline upload .buildkite/pipeline-forgejo.yml
    agents:
      queue: getafix
```

The [CI YAML](../../.buildkite/pipeline-forgejo.yml) maps `spock_forgejo_webhook_secret` to `FORGEJO_STATUS_TOKEN`. The [CI script](../../.buildkite/forgejo-ci.sh) uses `BUILDKITE_PIPELINE_SLUG`, `BUILDKITE_COMMIT`, and `BUILDKITE_BUILD_URL` to send pending and terminal states to `https://forgejo-relay.alum.rkvv.in/agent-status`. A callback failure leaves the CI exit code intact.

The Forgejo webhook sends push and pull request events as JSON to `http://forgejo-buildkite-relay:8080/forgejo`. The webhook, relay route, and Buildkite Secret use the same Spock secret. Enable the hook after the Spock route is active. Verify with a push and a pull request that the expected commit is checked out, the repository CI YAML is uploaded, and the pending status becomes terminal.
