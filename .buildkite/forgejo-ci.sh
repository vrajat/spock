#!/usr/bin/env bash
set -Eeuo pipefail
set +x

: "${BUILDKITE_PIPELINE_SLUG:?Buildkite did not provide BUILDKITE_PIPELINE_SLUG}"
: "${BUILDKITE_COMMIT:?Buildkite did not provide BUILDKITE_COMMIT}"
: "${BUILDKITE_BUILD_URL:?Buildkite did not provide BUILDKITE_BUILD_URL}"
: "${FORGEJO_STATUS_TOKEN:?Grant this step access to the spock_forgejo_webhook_secret Buildkite Secret}"
export -n FORGEJO_STATUS_TOKEN

status_url="https://forgejo-relay.alum.rkvv.in/agent-status"

report_status() {
  local state="$1"
  local payload
  payload="$(python3 - "$state" <<'PY'
import json
import os
import sys

print(json.dumps({
    "pipeline": os.environ["BUILDKITE_PIPELINE_SLUG"],
    "commit": os.environ["BUILDKITE_COMMIT"],
    "state": sys.argv[1],
    "build_url": os.environ["BUILDKITE_BUILD_URL"],
}))
PY
  )" || return

  printf 'Authorization: Bearer %s\n' "$FORGEJO_STATUS_TOKEN" |
    curl --disable --fail --silent --show-error --output /dev/null \
      --connect-timeout 3 --max-time 15 -H @- \
      -H 'Content-Type: application/json' \
      --data-binary "$payload" \
      "$status_url"
}

completed=0

finish() {
  local result=$?
  trap - EXIT TERM INT HUP
  local state=failure
  if (( result == 0 && completed == 1 )); then
    state=success
  fi
  if ! report_status "$state"; then
    echo "Failed to report Forgejo commit status" >&2
  fi
  exit "$result"
}

trap finish EXIT
trap 'completed=0; exit 143' TERM
trap 'completed=0; exit 130' INT
trap 'completed=0; exit 129' HUP
if ! report_status pending; then
  echo "Could not set the Forgejo commit status to pending; continuing CI" >&2
fi

.buildkite/scripts/bootstrap.sh

# Cache integration tests repeatedly open disk tiers on parallel runtimes.
# Use the agent's configured hard limit as the soft limit for this job.
open_file_limit=$(ulimit -Hn)
ulimit -Sn "$open_file_limit"
printf 'Spock CI open-file limit: %s\n' "$open_file_limit"
mise exec -- make ci-test

if [[ "$(buildkite-agent step get outcome --step lint)" != passed ]]; then
  echo "Spock CI lint step did not pass" >&2
  exit 1
fi

completed=1
