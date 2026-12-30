#!/usr/bin/env bash
# Bring up the pinned Grafana capture rig (#22 wave 0).
#
#   ./run.sh
#
# Downloads the pinned data source plugin if missing, then starts OpenSearch
# 3.10.1, the recording proxy and Grafana 13.4.1 with the checkout data source
# provisioned. Leaves the stack running; drive.sh seeds and drives the flows.
#
# Requires: docker (compose v2), python3, curl. .state/ is scratch and is
# never committed.
set -euo pipefail

cd "$(dirname "$0")"

DS_VERSION=2.34.9
DS_ID=grafana-opensearch-datasource
STATE=.state
PLUGIN_DIR="$STATE/plugins/$DS_ID"
ZIP_URL="https://grafana.com/api/plugins/$DS_ID/versions/$DS_VERSION/download"

mkdir -p "$STATE/captures" "$STATE/plugins"

if [ ! -f "$PLUGIN_DIR/plugin.json" ]; then
    echo ">> downloading $DS_ID $DS_VERSION"
    rm -rf "$STATE/plugins/$DS_ID" "$STATE/plugins/.unzip"
    mkdir -p "$STATE/plugins/.unzip"
    curl -fsSL "$ZIP_URL" -o "$STATE/plugins/ds.zip"
    python3 -m zipfile -e "$STATE/plugins/ds.zip" "$STATE/plugins/.unzip"
    # The zip may contain the plugin folder or unpack flat.
    if [ -f "$STATE/plugins/.unzip/plugin.json" ]; then
        mv "$STATE/plugins/.unzip" "$PLUGIN_DIR"
    else
        mv "$STATE/plugins/.unzip/$DS_ID" "$PLUGIN_DIR"
        rmdir "$STATE/plugins/.unzip"
    fi
    rm -f "$STATE/plugins/ds.zip"
    # The zip ships backend binaries without the exec bit; Grafana cannot
    # exec them (and the plugins dir is mounted read-only).
    find "$PLUGIN_DIR" -name 'gpx_*' -exec chmod +x {} +
    test -f "$PLUGIN_DIR/plugin.json"
    echo ">> plugin at $PLUGIN_DIR"
fi

sg='false'
if ! docker ps >/dev/null 2>&1; then
    # Shells whose credentials predate a docker-group addition need sg.
    sg='true'
fi

compose() {
    if [ "$sg" = 'true' ]; then sg docker -c "docker compose $*" ; else docker compose "$@" ; fi
}

# Wait for a URL, fail loudly when the deadline is exhausted. Grafana's
# first start runs its DB migrations before serving; the default deadlines
# accommodate that (observed: connections reset for a while on a fresh
# data directory, since the compose stack keeps no Grafana volume).
wait_for() {
    local name="$1" url="$2" deadline="$3"
    local start=$SECONDS
    while [ $((SECONDS - start)) -lt "$deadline" ]; do
        if curl -fsS -m 3 "$url" >/dev/null 2>&1; then
            return 0
        fi
        sleep 2
    done
    echo "RUN FAILED: $name not ready within ${deadline}s ($url)" >&2
    echo "   hint: check 'docker compose logs' for the service" >&2
    return 1
}

echo ">> starting the stack"
compose up -d --build

echo ">> waiting for OpenSearch (through the capture proxy)"
wait_for opensearch http://localhost:19200/ 180
curl -fsS http://localhost:19200/ | python3 -c 'import json,sys; d=json.load(sys.stdin); print("   opensearch", d["version"]["number"])'

# Stock OpenSearch 3.10.1 records top queries into a date-named local index
# (search.insights.top_queries.*). The rig disables those recorders and drops
# any index an earlier stack made: the index's name embeds the date and its
# row count grows with query history, so it would drift through the
# _cat/indices fixtures on every regeneration.
echo ">> disabling OpenSearch query-insights recorders"
curl -fsS -X PUT http://localhost:19200/_cluster/settings -H 'Content-Type: application/json' -d '{
  "persistent": {
    "search.insights.top_queries.cpu.enabled": false,
    "search.insights.top_queries.latency.enabled": false,
    "search.insights.top_queries.memory.enabled": false
  }
}' >/dev/null
curl -fsS 'http://localhost:19200/_cat/indices?format=json&h=index' \
    | python3 -c 'import json,sys; sys.stdout.writelines(i["index"] + "\n" for i in json.load(sys.stdin) if i["index"].startswith("top_queries-"))' \
    | while read -r idx; do
        [ -n "$idx" ] && curl -fsS -X DELETE "http://localhost:19200/$idx" >/dev/null
    done

echo ">> waiting for Grafana"
wait_for grafana http://localhost:3300/api/health 300

echo ">> stack up: grafana http://localhost:3300 (anonymous admin), proxy http://localhost:19200"
echo ">> next: ./drive.sh"
