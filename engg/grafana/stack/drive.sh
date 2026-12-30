#!/usr/bin/env bash
# Seed the checkout corpus and drive every capture flow through Grafana's own
# surfaces (#22 wave 0; #26 acceptance numbers).
#
#   ./drive.sh
#
# Each flow is bracketed by a marker request the proxy records without
# forwarding, so sanitize.py can split capture.jsonl by label. The second half
# re-drives every flow against the provisioned prefixed data source
# (spock-checkout-prefix, base URL http://capture:9200/spock — the #23
# routing experiment); the proxy strips the prefix before forwarding, and the
# capture log must show the prefix preserved on every path.
set -euo pipefail

cd "$(dirname "$0")"

GRAFANA=http://localhost:3300
PROXY=http://localhost:19200
DS_UID=spock-checkout
CAPTURE=.state/captures/capture.jsonl

mark() { curl -fsS -X POST "$PROXY/_spockcapture/mark/$1" >/dev/null; }

get_code() { curl -sS -o "${2:-/dev/null}" -w '%{http_code}' "$1"; }

fail() { echo "DRIVE FAILED: $*" >&2; exit 1; }

# --- wait for the provisioned data source ---------------------------------
# Grafana's first start runs DB migrations before provisioning data sources;
# the same deadline run.sh uses for /api/health.
ds_deadline=$((SECONDS + 300))
while [ $SECONDS -lt $ds_deadline ]; do
    if [ "$(get_code "$GRAFANA/api/datasources/uid/$DS_UID")" = 200 ]; then break; fi
    sleep 2
done
[ "$(get_code "$GRAFANA/api/datasources/uid/$DS_UID")" = 200 ] \
    || fail "datasource not provisioned within 300s — check 'docker compose logs grafana'"

# Idempotent reseed: drop any previous index BEFORE the capture reset. The
# DELETE's response is state-dependent (200 on a warmed stack, 404 on a
# fresh one) and must never reach the fixtures — the recorded prelude
# starts at the mapping PUT.
curl -s -o /dev/null -X DELETE "$PROXY/checkout-logs" || true

# Reset the capture log: run.sh's readiness probes (and the DELETE above)
# pass through the recording proxy, and the fixtures must start at the seed.
rm -f "$CAPTURE"

# --- seed the seven-event corpus -------------------------------------------
code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT "$PROXY/checkout-logs" -H 'Content-Type: application/json' --data-binary @seed/mapping.json)
[ "$code" = 200 ] || fail "mapping PUT returned $code"
curl -fsS -X POST "$PROXY/_bulk" -H 'Content-Type: application/x-ndjson' --data-binary @seed/seed.ndjson \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if not d.get("errors") else 1)' \
    || fail "bulk indexing reported errors"
curl -fsS -X POST "$PROXY/checkout-logs/_refresh" >/dev/null
count=$(curl -fsS "$PROXY/checkout-logs/_count" | python3 -c 'import json,sys; print(json.load(sys.stdin)["count"])')
[ "$count" = 7 ] || fail "expected 7 seeded docs, got $count"
echo ">> seeded checkout-logs (7 events)"

# --- Save & test ------------------------------------------------------------
mark save-test
health=$(curl -fsS "$GRAFANA/api/datasources/uid/$DS_UID/health")
echo "$health" | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get("status")=="OK" else 1)' \
    || fail "Save & test not OK: $health"
echo "   save-test: $(echo "$health" | python3 -c 'import json,sys; print(json.load(sys.stdin)["message"])')"

# --- version detect, field discovery, mapping, index list -------------------
mark version-detect
code=$(get_code "$GRAFANA/api/datasources/uid/$DS_UID/resources/" version-body.json)
if [ "$code" != 200 ]; then code=$(get_code "$GRAFANA/api/datasources/uid/$DS_UID/resources" version-body.json); fi
[ "$code" = 200 ] || fail "version detect returned $code"
python3 - <<'EOF'
import json
v = json.load(open("version-body.json"))["version"]
print(f"   version-detect: {v['distribution']} {v['number']}")
EOF

mark field-discovery
code=$(get_code "$GRAFANA/api/datasources/uid/$DS_UID/resources/checkout-logs/_field_caps" fieldcaps.json)
[ "$code" = 200 ] || fail "field discovery returned $code"
python3 - <<'EOF'
import json
caps = json.load(open("fieldcaps.json"))
f = caps["fields"]["@timestamp"]
assert "date" in f, f"@timestamp not a date: {list(f)}"
print("   field-discovery: @timestamp reported as date")
EOF

mark mapping
code=$(get_code "$GRAFANA/api/datasources/uid/$DS_UID/resources/checkout-logs/_mapping" mapping.json)
[ "$code" = 200 ] || fail "mapping returned $code"

mark cat-indices
code=$(get_code "$GRAFANA/api/datasources/uid/$DS_UID/resources/_cat/indices" cat.json)
[ "$code" = 200 ] || fail "_cat/indices returned $code"
python3 -c 'import json; d=json.load(open("cat.json")); assert any(e["index"]=="checkout-logs" for e in d); print("   cat-indices: checkout-logs listed")'

# --- Explore logs and count panels (Grafana's own /api/ds/query) ------------
python3 drive_flows.py

# --- per-item error beside a success, through the _msearch resource path ----
mark msearch-item-error
printf '%s\n' '{"index":"checkout-logs"}' '{"query":{"match_all":{}}}' '{"index":"checkout-missing"}' '{"query":{"match_all":{}}}' \
    | curl -fsS -X POST "$GRAFANA/api/datasources/uid/$DS_UID/resources/_msearch" -H 'Content-Type: application/x-ndjson' --data-binary @- -o msearch-items.json \
    || fail "_msearch resource call failed"
python3 - <<'EOF'
import json
d = json.load(open("msearch-items.json"))
statuses = [r.get("status", 200) for r in d["responses"]]
assert statuses == [200, 404], statuses
assert d["responses"][1]["error"]["type"] == "index_not_found_exception", d["responses"][1]
print("   msearch-item-error: per-item [200, 404] with index_not_found_exception")
EOF

# --- Save & test against an unknown index ----------------------------------
curl -s -o /dev/null -X DELETE "$GRAFANA/api/datasources/uid/spock-bad-index" || true
curl -fsS -X POST "$GRAFANA/api/datasources" -H 'Content-Type: application/json' -o /dev/null -d '{
  "name": "spock bad index", "uid": "spock-bad-index", "type": "grafana-opensearch-datasource",
  "access": "proxy", "url": "http://capture:9200",
  "jsonData": {"database": "checkout-missing", "flavor": "opensearch", "version": "3.10.1", "timeField": "@timestamp"}
}' || fail "could not create the bad-index datasource"
mark save-test-bad-index
# Grafana reports a failed health check as HTTP 400 with the plugin's message.
health_code=$(curl -sS -o bad-health.json -w '%{http_code}' "$GRAFANA/api/datasources/uid/spock-bad-index/health")
python3 - bad-health.json "$health_code" <<'EOF'
import json, sys
body = json.load(open(sys.argv[1]))
code = sys.argv[2]
assert code == "400", f"bad-index health returned HTTP {code}, expected 400"
assert body.get("status") == "ERROR", body
assert "index_not_found_exception" in body.get("message", "") and "checkout-missing" in body.get("message", ""), body
print("   save-test-bad-index: ERROR reported for the unknown index (HTTP 400, index_not_found_exception)")
EOF
curl -fsS -X DELETE "$GRAFANA/api/datasources/uid/spock-bad-index" >/dev/null

# --- the URL-prefix probe (#23) ---------------------------------------------
# A file-provisioned data source is read-only in Grafana, so the probe runs
# against its own provisioned twin whose base URL carries the /spock prefix.
PREFIX_DS=spock-checkout-prefix
for _ in $(seq 1 30); do
    if [ "$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS")" = 200 ]; then break; fi
    sleep 2
done
[ "$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS")" = 200 ] || fail "prefixed datasource not provisioned"

mark prefix-save-test
health_code=$(curl -sS -o prefix-health.json -w '%{http_code}' "$GRAFANA/api/datasources/uid/$PREFIX_DS/health")
[ "$health_code" = 200 ] || fail "prefixed Save & test returned HTTP $health_code"
python3 -c 'import json; d=json.load(open("prefix-health.json")); assert d["status"]=="OK", d' || fail "prefixed Save & test not OK"
echo "   prefix-save-test: OK"

mark prefix-version-detect
code=$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS/resources/" version-body-prefix.json)
if [ "$code" != 200 ]; then code=$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS/resources" version-body-prefix.json); fi
[ "$code" = 200 ] || fail "prefixed version detect returned $code"

mark prefix-field-discovery
code=$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS/resources/checkout-logs/_field_caps" fieldcaps-prefix.json)
[ "$code" = 200 ] || fail "prefixed field discovery returned $code"

mark prefix-mapping
code=$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS/resources/checkout-logs/_mapping" mapping-prefix.json)
[ "$code" = 200 ] || fail "prefixed mapping returned $code"

mark prefix-cat-indices
code=$(get_code "$GRAFANA/api/datasources/uid/$PREFIX_DS/resources/_cat/indices" cat-prefix.json)
[ "$code" = 200 ] || fail "prefixed _cat/indices returned $code"

python3 drive_flows.py --marker-prefix prefix- --ds-uid "$PREFIX_DS"

# the prefixed twins of the two error flows: every flow has one
curl -s -o /dev/null -X DELETE "$GRAFANA/api/datasources/uid/spock-bad-index-prefix" || true
curl -fsS -X POST "$GRAFANA/api/datasources" -H 'Content-Type: application/json' -o /dev/null -d '{
  "name": "spock bad index (prefixed)", "uid": "spock-bad-index-prefix", "type": "grafana-opensearch-datasource",
  "access": "proxy", "url": "http://capture:9200/spock",
  "jsonData": {"database": "checkout-missing", "flavor": "opensearch", "version": "3.10.1", "timeField": "@timestamp"}
}' || fail "could not create the prefixed bad-index datasource"
mark prefix-save-test-bad-index
health_code=$(curl -sS -o prefix-bad-health.json -w '%{http_code}' "$GRAFANA/api/datasources/uid/spock-bad-index-prefix/health")
python3 - prefix-bad-health.json "$health_code" <<'EOF'
import json, sys
body = json.load(open(sys.argv[1]))
code = sys.argv[2]
assert code == "400", f"prefixed bad-index health returned HTTP {code}, expected 400"
assert body.get("status") == "ERROR", body
assert "index_not_found_exception" in body.get("message", ""), body
print("   prefix-save-test-bad-index: ERROR through the prefix (HTTP 400, index_not_found_exception)")
EOF
curl -fsS -X DELETE "$GRAFANA/api/datasources/uid/spock-bad-index-prefix" >/dev/null

mark prefix-msearch-item-error
printf '%s\n' '{"index":"checkout-logs"}' '{"query":{"match_all":{}}}' '{"index":"checkout-missing"}' '{"query":{"match_all":{}}}' \
    | curl -fsS -X POST "$GRAFANA/api/datasources/uid/$PREFIX_DS/resources/_msearch" -H 'Content-Type: application/x-ndjson' --data-binary @- -o msearch-items-prefix.json \
    || fail "prefixed _msearch resource call failed"
python3 - <<'EOF'
import json
d = json.load(open("msearch-items-prefix.json"))
statuses = [r.get("status", 200) for r in d["responses"]]
assert statuses == [200, 404], statuses
print("   prefix-msearch-item-error: per-item [200, 404] through the prefix")
EOF

# --- check the capture log for prefix preservation ---------------------------
python3 - "$CAPTURE" <<'EOF'
import json, sys

path = sys.argv[1]
label = None
prefixed_paths = []
violations = []
for line in open(path):
    rec = json.loads(line)
    if "marker" in rec:
        label = rec["marker"]
        continue
    if label and label.startswith("prefix-"):
        p = rec["path"]
        if p.startswith("/spock"):
            prefixed_paths.append(f"{rec['method']} {p}")
        else:
            violations.append(f"{label}: {rec['method']} {p}")
assert prefixed_paths, "no prefixed requests recorded — the prefixed data source never reached the proxy"
if violations:
    print("PREFIX VIOLATIONS:")
    for v in violations:
        print("  " + v)
    sys.exit(1)
print(f"   prefix check: {len(set(prefixed_paths))} distinct prefixed paths, every path preserved the prefix:")
for p in sorted(set(prefixed_paths)):
    print("     " + p)
EOF

rm -f version-body.json fieldcaps.json mapping.json cat.json msearch-items.json bad-health.json prefix-health.json \
      msearch-items-prefix.json prefix-bad-health.json \
      version-body-prefix.json fieldcaps-prefix.json mapping-prefix.json cat-prefix.json

echo ">> capture complete: $CAPTURE"
echo ">> sanitize into fixtures: python3 sanitize.py $CAPTURE --out ../../../fixtures/grafana"
