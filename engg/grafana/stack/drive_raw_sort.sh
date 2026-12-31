#!/usr/bin/env bash
# Seed the equal-timestamp corpus and capture stock Grafana's Raw Data
# @timestamp + _doc sort behavior (#42).
#
#   ./run.sh && ./drive_raw_sort.sh
#
# Seeds the `raw-sort-ties` index from seed/raw-sort-ties-mapping.json and
# seed/raw-sort-ties-seed.ndjson (eight docs: a three-doc tie at
# 1797768060000 and a two-doc tie at 1797768120000), registers the additive
# `spock-raw-sort` data source through Grafana's API before the capture reset
# (the shared provisioned data source file is unchanged), and drives the two
# Raw Data target models (desc and asc) through POST /api/ds/query. Both flows
# are recorded under the single marker `raw-data-sort-ties`.
#
# The script asserts the exact requests, statuses, hit ids and `[timestamp_ms,
# _doc]` sort arrays against the capture, sanitizes to a temporary directory,
# re-asserts the sanitized fixture, and only then installs
# fixtures/grafana/raw-data-sort-ties.json. Existing fixtures are untouched.
#
# Uses the shared stack at .state/captures; serialize stack commands with
# `flock /tmp/spock-grafana-stack.lock` when sharing the stack with another
# engineer.
set -euo pipefail

cd "$(dirname "$0")"

GRAFANA=http://localhost:3300
PROXY=http://localhost:19200
DS_UID=spock-raw-sort
CAPTURE=.state/captures/capture.jsonl
FIXTURE_TMP=.state/raw-sort-fixture
FIXTURE_OUT=../../../fixtures/grafana/raw-data-sort-ties.json

fail() { echo "RAW SORT CAPTURE FAILED: $*" >&2; exit 1; }

get_code() { curl -sS -o "${2:-/dev/null}" -w '%{http_code}' "$1"; }

# --- wait for Grafana and the provisioned data-source plugin ---------------
deadline=$((SECONDS + 300))
while [ $SECONDS -lt $deadline ]; do
    if [ "$(get_code "$GRAFANA/api/datasources/uid/spock-checkout")" = 200 ]; then
        break
    fi
    sleep 2
done
[ "$(get_code "$GRAFANA/api/datasources/uid/spock-checkout")" = 200 ] \
    || fail "provisioned data source not ready within 300s — check 'docker compose logs grafana'"

# --- seed raw-sort-ties ----------------------------------------------------
# Idempotent reseed; all of this happens before the capture reset so the
# sanitized fixture starts at the flow marker, not at the seed.
curl -s -o /dev/null -X DELETE "$PROXY/raw-sort-ties" || true
code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT "$PROXY/raw-sort-ties" \
    -H 'Content-Type: application/json' --data-binary @seed/raw-sort-ties-mapping.json)
[ "$code" = 200 ] || fail "mapping PUT returned $code"
curl -fsS -X POST "$PROXY/_bulk" -H 'Content-Type: application/x-ndjson' \
    --data-binary @seed/raw-sort-ties-seed.ndjson \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if not d.get("errors") else 1)' \
    || fail "bulk indexing reported errors"
curl -fsS -X POST "$PROXY/raw-sort-ties/_refresh" >/dev/null
count=$(curl -fsS "$PROXY/raw-sort-ties/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
[ "$count" = 8 ] || fail "expected 8 seeded raw-sort-ties docs, got $count"
echo ">> seeded raw-sort-ties (8 events; ties at 1797768060000 x3 and 1797768120000 x2)"

# --- register the additive raw-sort data source before the reset -----------
curl -s -o /dev/null -X DELETE "$GRAFANA/api/datasources/uid/$DS_UID" || true
code=$(curl -sS -o /dev/null -w '%{http_code}' -X POST "$GRAFANA/api/datasources" \
    -H 'Content-Type: application/json' --data-binary @- <<'EOF'
{
  "name": "Spock raw sort ties",
  "uid": "spock-raw-sort",
  "type": "grafana-opensearch-datasource",
  "access": "proxy",
  "url": "http://capture:9200",
  "jsonData": {
    "database": "raw-sort-ties",
    "flavor": "opensearch",
    "version": "3.10.1",
    "timeField": "@timestamp",
    "logMessageField": "body"
  }
}
EOF
)
[ "$code" = 200 ] || fail "creating data source spock-raw-sort returned $code"

# --- reset the capture log --------------------------------------------------
rm -f "$CAPTURE"

# --- drive stock Grafana and assert the captured exchanges -----------------
python3 drive_raw_sort.py

# --- sanitize to scratch, assert the fixture, then install it ---------------
rm -rf "$FIXTURE_TMP"
mkdir -p "$FIXTURE_TMP"
python3 sanitize.py "$CAPTURE" --out "$FIXTURE_TMP"
python3 - "$FIXTURE_TMP" <<'PY'
import os, sys
names = sorted(os.listdir(sys.argv[1]))
assert names == ["raw-data-sort-ties.json"], names
PY
python3 drive_raw_sort.py --verify-fixture "$FIXTURE_TMP/raw-data-sort-ties.json"
install -m 0644 "$FIXTURE_TMP/raw-data-sort-ties.json" "$FIXTURE_OUT"
rm -rf "$FIXTURE_TMP"

echo ">> wrote $FIXTURE_OUT"
echo ">> capture log: $CAPTURE"
