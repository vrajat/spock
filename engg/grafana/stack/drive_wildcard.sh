#!/usr/bin/env bash
# Seed the wildcard/regex corpus and capture the stock Grafana `Http*` and
# `/Http.*/` requests (#31 item: wildcard/regex, #43) as labeled flows through
# the recording proxy.
#
# The stack is shared across capture work, so run every stack command under
# the shared lock (including `docker compose down` when finishing):
#
#   flock /tmp/spock-grafana-stack.lock bash -lc '
#     ./run.sh && ./drive_wildcard.sh
#     python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
#     docker compose down
#   '
#
# The script resets the capture log, so run it after ./run.sh (and run
# ./drive.sh + sanitize separately for the checkout-corpus fixtures, or
# ./drive_attributes.sh / ./drive_terms.sh for theirs). It seeds its own
# index `wildcard-logs`, creates a transient API data source `spock-wildcard`
# (file-provisioned data sources are read-only), and adds no traffic to the
# existing fixtures.
set -euo pipefail

cd "$(dirname "$0")"

GRAFANA=http://localhost:3300
PROXY=http://localhost:19200
DS_UID=spock-wildcard
CAPTURE=.state/captures/capture.jsonl

fail() { echo "WILDCARD CAPTURE FAILED: $*" >&2; exit 1; }

get_code() { curl -sS -o "${2:-/dev/null}" -w '%{http_code}' "$1"; }

# --- wait for the provisioned data source so Grafana is ready --------------
ds_deadline=$((SECONDS + 300))
while [ $SECONDS -lt $ds_deadline ]; do
    if [ "$(get_code "$GRAFANA/api/datasources/uid/spock-checkout")" = 200 ]; then break; fi
    sleep 2
done
[ "$(get_code "$GRAFANA/api/datasources/uid/spock-checkout")" = 200 ] \
    || fail "stock data source not provisioned within 300s — check 'docker compose logs grafana'"

# --- seed wildcard-logs -----------------------------------------------------
# Idempotent reseed; all of this happens before the capture reset so the
# sanitized fixtures start at the wildcard/regex flows, not at the seed.
curl -s -o /dev/null -X DELETE "$PROXY/wildcard-logs" || true
curl -fsS -X PUT "$PROXY/wildcard-logs" -H 'Content-Type: application/json' \
    --data-binary @seed/wildcard-mapping.json >/dev/null
curl -fsS -X POST "$PROXY/_bulk" -H 'Content-Type: application/x-ndjson' \
    --data-binary @seed/wildcard-seed.ndjson \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if not d.get("errors") else 1)' \
    || fail "bulk indexing reported errors"
curl -fsS -X POST "$PROXY/wildcard-logs/_refresh" >/dev/null
count=$(curl -fsS "$PROXY/wildcard-logs/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
[ "$count" = 12 ] || fail "expected 12 seeded wildcard docs, got $count"
echo ">> seeded wildcard-logs (12 events with mixed-case/camelCase/lowercase variants)"

# --- create the transient data source for wildcard-logs --------------------
curl -s -o /dev/null -X DELETE "$GRAFANA/api/datasources/uid/$DS_UID" || true
curl -fsS -X POST "$GRAFANA/api/datasources" -H 'Content-Type: application/json' -o /dev/null -d '{
  "name": "Spock wildcard logs",
  "uid": "spock-wildcard",
  "type": "grafana-opensearch-datasource",
  "access": "proxy",
  "url": "http://capture:9200",
  "jsonData": {
    "database": "wildcard-logs",
    "flavor": "opensearch",
    "version": "3.10.1",
    "timeField": "@timestamp",
    "logMessageField": "body"
  }
}' || fail "could not create the wildcard data source"

# --- reset the capture log --------------------------------------------------
rm -f "$CAPTURE"

# --- drive the stock Grafana /api/ds/query surface --------------------------
python3 drive_wildcard.py

echo ">> capture complete: $CAPTURE"
echo ">> sanitize into fixtures: python3 sanitize.py $CAPTURE --out ../../../fixtures/grafana"
