#!/usr/bin/env bash
# Seed the attribute corpus and capture the stock Grafana "Filter for value"
# clicks (#31/#34) as labeled flows through the recording proxy.
#
#   ./run.sh && ./drive_attributes.sh
#   python3 sanitize.py .state/captures/capture.jsonl --out ../../../fixtures/grafana
#
# The script resets the capture log, so run it after ./run.sh (and run
# ./drive.sh + sanitize separately for the checkout-corpus fixtures). It
# seeds its own index `attribute-logs` and adds no traffic to the checkout
# fixtures. Requires Node with `playwright` resolvable (NODE_PATH or local
# node_modules) and a Chromium browser installed for it. If the worktree's
# temp filesystem is small, set TMPDIR to a larger scratch directory for the
# browser profile.
set -euo pipefail

cd "$(dirname "$0")"

GRAFANA=http://localhost:3300
PROXY=http://localhost:19200
DS_UID=spock-attributes
CAPTURE=.state/captures/capture.jsonl
PARTIAL=.state/captures/filter-for-value.partial.jsonl

fail() { echo "ATTRIBUTE CAPTURE FAILED: $*" >&2; exit 1; }

get_code() { curl -sS -o "${2:-/dev/null}" -w '%{http_code}' "$1"; }

# --- wait for the provisioned attribute data source ------------------------
ds_deadline=$((SECONDS + 300))
while [ $SECONDS -lt $ds_deadline ]; do
    if [ "$(get_code "$GRAFANA/api/datasources/uid/$DS_UID")" = 200 ]; then break; fi
    sleep 2
done
[ "$(get_code "$GRAFANA/api/datasources/uid/$DS_UID")" = 200 ] \
    || fail "attribute data source not provisioned within 300s — check 'docker compose logs grafana'"

# --- seed attribute-logs ----------------------------------------------------
# Idempotent reseed; all of this happens before the capture reset so the
# sanitized fixtures start at the UI click, not at the seed.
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

rm -f "$CAPTURE" "$PARTIAL"

# --- flow 1: click Filter for value on the container attribute -------------
node drive_filter_for_value.js --flow filter-for-value
cp "$CAPTURE" "$PARTIAL"

# A second page load fires its own initial Explore queries; give the title
# click its own capture segment so those queries don't land in flow 1.
rm -f "$CAPTURE"
node drive_filter_for_value.js --flow filter-for-value-title

# One capture log with both labeled flows for sanitize.py.
cat "$PARTIAL" "$CAPTURE" > "$CAPTURE.combined"
mv "$CAPTURE.combined" "$CAPTURE"
rm -f "$PARTIAL"

echo ">> capture complete: $CAPTURE"
echo ">> sanitize into fixtures: python3 sanitize.py $CAPTURE --out ../../../fixtures/grafana"
