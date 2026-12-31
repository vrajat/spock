#!/usr/bin/env bash
# Seed the attribute corpus and capture stock Grafana's terms-by-attribute
# panel requests (#31 item 3 / #37) as labeled flows through the proxy.
#
#   ./run.sh && ./drive_terms.sh
#   python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
#
# The script resets the capture log, so run it after ./run.sh (and run
# ./drive.sh + sanitize separately for the checkout-corpus fixtures, or
# ./drive_attributes.sh for the Filter for value fixtures). It seeds its own
# index `attribute-logs` and adds no traffic to the checkout fixtures.
#
# In the captured flow, stock Grafana issues
# GET /<index>/_settings/index.number_of_shards?flat_settings=true for the
# service-breakdown (terms + date_histogram) query and does not repeat it for
# the later terms-only query in the same process (the plugin backend appears
# to cache the shard count per Grafana process). The capture cannot tell
# whether any terms group-by or only a terms + date_histogram query triggers
# the lookup. The script therefore restarts Grafana (keeping the same stack
# and data) after seeding and drives the flows in a fixed order
# (service-breakdown first, then terms-only) so the lookup is always captured
# before the service-breakdown _msearch and the fixtures stay deterministic.
# The capture log is reset after the restart.
set -euo pipefail

cd "$(dirname "$0")"

GRAFANA=http://localhost:3300
PROXY=http://localhost:19200
DS_UID=spock-attributes
CAPTURE=.state/captures/capture.jsonl

fail() { echo "TERMS CAPTURE FAILED: $*" >&2; exit 1; }

get_code() { curl -sS -o "${2:-/dev/null}" -w '%{http_code}' "$1"; }

# Shells whose credentials predate the docker-group addition need sg.
sg='false'
if ! docker ps >/dev/null 2>&1; then
    sg='true'
fi
compose() {
    if [ "$sg" = 'true' ]; then sg docker -c "docker compose $*" ; else docker compose "$@" ; fi
}

wait_ds() {
    local deadline=$((SECONDS + 300))
    while [ $SECONDS -lt $deadline ]; do
        if [ "$(get_code "$GRAFANA/api/datasources/uid/$DS_UID")" = 200 ]; then return 0; fi
        sleep 2
    done
    return 1
}

# --- wait for the provisioned attribute data source ------------------------
wait_ds || fail "attribute data source not provisioned within 300s — check 'docker compose logs grafana'"

# --- seed attribute-logs ----------------------------------------------------
# Idempotent reseed; all of this happens before the capture reset so the
# sanitized fixtures start at the terms flows, not at the seed.
curl -s -o /dev/null -X DELETE "$PROXY/attribute-logs" || true
code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT "$PROXY/attribute-logs" \
    -H 'Content-Type: application/json' --data-binary @seed/attribute-mapping.json)
[ "$code" = 200 ] || fail "mapping PUT returned $code"
curl -fsS -X POST "$PROXY/_bulk" -H 'Content-Type: application/x-ndjson' \
    --data-binary @seed/attribute-seed.ndjson \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if not d.get("errors") else 1)' \
    || fail "bulk indexing reported errors"
curl -fsS -X POST "$PROXY/attribute-logs/_refresh" >/dev/null
count=$(curl -fsS "$PROXY/attribute-logs/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
[ "$count" = 7 ] || fail "expected 7 seeded attribute docs, got $count"
echo ">> seeded attribute-logs (7 events with container attributes)"

# --- clear the plugin's in-process shard-count cache ------------------------
echo ">> restarting Grafana to clear the cached _settings shard count"
compose restart grafana >/dev/null
deadline=$((SECONDS + 300))
while [ $SECONDS -lt $deadline ]; do
    curl -fsS -m 3 "$GRAFANA/api/health" >/dev/null 2>&1 && break
    sleep 2
done
curl -fsS -m 3 "$GRAFANA/api/health" >/dev/null 2>&1 || fail "Grafana not healthy within 300s after restart"
wait_ds || fail "attribute data source not ready within 300s after Grafana restart"

# --- reset the capture log --------------------------------------------------
rm -f "$CAPTURE"

# --- drive the stock Grafana /api/ds/query surface --------------------------
python3 drive_terms.py

echo ">> capture complete: $CAPTURE"
echo ">> sanitize into fixtures: python3 sanitize.py $CAPTURE --out ../../../fixtures/grafana"
