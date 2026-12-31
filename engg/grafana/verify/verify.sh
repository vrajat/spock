#!/usr/bin/env bash
# Verify stock Grafana 13.4.1 (grafana-opensearch-datasource 2.34.9) pointed
# directly at a running `spock serve` (#23 task C, #34 attribute filter, #41 terms,
# #42 Raw Data sort, #43 wildcard query_string). No OpenSearch server or OpenSearch
# plugin is involved.
#
#   bash engg/grafana/verify/verify.sh [--keep]
#   NODE_PATH=/path/to/node_modules bash engg/grafana/verify/verify.sh [--keep]
#
# Run from anywhere (paths resolve from this file); usually from the repo root.
# Builds spock with --features server, seeds a fresh file:// root with the
# seven-event checkout corpus (#26), the seven-event attribute corpus
# (#31/#34), the eight-event equal-timestamp Raw Data corpus (#42), the
# twelve-event wildcard/regex corpus (#43) and a built-in collision document
# through the CLI, starts
# `spock serve` on 127.0.0.1, runs Grafana (network host, bound to 127.0.0.1)
# with the pinned data source plugin mounted read-only, creates the data
# sources through the admin API, and runs the checks below. Every check prints
# PASS/FAIL and the script exits nonzero if any fails.
#
# When Node can resolve `playwright` (set NODE_PATH to a node_modules directory
# containing it, or install it locally) and Chromium is available, the script
# also drives stock Grafana Explore with a headless browser to click the stock
# "Filter for value in query A" button on `container=api` and built-in
# `title=checkout` against `spock serve`. Without Playwright, that live UI
# check is skipped and the stock-Grafana `/api/ds/query` and direct spock HTTP
# checks still cover the captured request; the click itself is pinned by the
# checked-in capture fixture (`ee4072e`).
#
# Isolation:
# - A non-blocking exclusive flock on .state/run.lock is held for this
#   checkout's lifetime; a concurrent invocation in the same checkout refuses
#   to start (nonzero) without touching scratch, containers or processes.
# - Each invocation gets its own run directory .state/runs/<run-id>/ (root,
#   logs, dumps, pid/container-id files). The downloaded datasource plugin is
#   cached once under .state/plugins/ and installed atomically. Successful past
#   runs are pruned to the newest 10; --keep and failed run directories are
#   preserved.
# - Each invocation creates a uniquely named Grafana container
#   spock-grafana-verify-<repo-hash>-<run-id>; logs and cleanup use the
#   container ID returned by `docker run -d`, never a shared name. The exit
#   trap stops only this run's spock serve and removes only this run's
#   container, unless --keep is passed.
# - With --keep the lock is released on exit, but the container, spock process
#   and run directory remain; the unique container name/ID, pid, ports and
#   paths are printed for manual cleanup, and a later run uses a new run
#   directory without touching them.
#
# Builds into CARGO_TARGET_DIR when set (useful when this checkout shares a
# Cargo cache with another repo), otherwise <repo>/target. Immediately after
# the build succeeds, the executable is copied into this invocation's run
# directory (.state/runs/<run-id>/spock); seeding and serving use that
# run-private absolute path, so another checkout rebuilding in a shared target
# cannot replace the binary this run is using.
#
# Set VERIFY_STATE_DIR to place the plugin cache, run roots and logs outside
# the checkout (for example when the checkout's filesystem is small); it
# defaults to engg/grafana/verify/.state.
#
# Requires: bash, docker, curl, python3, cargo, flock. Optional for the live UI
# click check: node with `playwright` resolvable and Chromium installed.
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/../../.." && pwd)

KEEP=false
for arg in "$@"; do
    case "$arg" in
        --keep) KEEP=true ;;
        -h|--help)
            awk 'NR == 1 { next } /^set -euo/ { exit } { sub(/^# ?/, ""); print }' "${BASH_SOURCE[0]}"
            exit 0
            ;;
        *)
            echo "unknown argument: $arg" >&2
            echo "usage: bash engg/grafana/verify/verify.sh [--keep]" >&2
            exit 2
            ;;
    esac
done

GRAFANA_IMAGE=grafana/grafana:13.4.1
DS_VERSION=2.34.9
DS_ID=grafana-opensearch-datasource
DS_ZIP_URL="https://grafana.com/api/plugins/$DS_ID/versions/$DS_VERSION/download"
DS_UID=spock-checkout
ATTRIBUTE_DS_UID=spock-attributes
COLLISION_DS_UID=spock-collision
RAW_SORT_DS_UID=spock-raw-sort
WILDCARD_DS_UID=spock-wildcard
NAMESPACE=verify
INDEX=checkout-logs
ATTRIBUTE_INDEX=attribute-logs
COLLISION_INDEX=collision-logs
RAW_SORT_INDEX=raw-sort-ties
WILDCARD_INDEX=wildcard-logs
SEED="$REPO_ROOT/engg/grafana/stack/seed/seed.ndjson"
ATTRIBUTE_SEED="$REPO_ROOT/engg/grafana/stack/seed/attribute-seed.ndjson"
RAW_SORT_SEED="$REPO_ROOT/engg/grafana/stack/seed/raw-sort-ties-seed.ndjson"
WILDCARD_SEED="$REPO_ROOT/engg/grafana/stack/seed/wildcard-seed.ndjson"
FIXTURES_DIR="$REPO_ROOT/fixtures/grafana"
VERIFY_DIR="$SCRIPT_DIR"

STATE="${VERIFY_STATE_DIR:-$SCRIPT_DIR/.state}"
PLUGIN_DIR="$STATE/plugins/$DS_ID"
LOCK_FILE="$STATE/run.lock"
RUNS_DIR="$STATE/runs"
MAX_PASSED_RUNS=10

SPOCK_PID=""
SPOCK_PORT=""
GRAFANA_PORT=""
CONTAINER_ID=""

command -v flock >/dev/null 2>&1 || {
    echo "FAIL: flock is required (util-linux)" >&2
    exit 1
}

# Acquire the per-checkout lock before creating scratch or touching Docker.
mkdir -p "$STATE"
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
    echo "FAIL: another verify.sh run is active in this checkout (lock held: $LOCK_FILE); refusing to start" >&2
    exit 1
fi

REPO_HASH=$(python3 - "$REPO_ROOT" <<'PY'
import hashlib, sys
print(hashlib.sha256(sys.argv[1].encode()).hexdigest()[:8])
PY
)
RUN_ID="$(date -u +%Y%m%d%H%M%S)-$$-$RANDOM"
CONTAINER_NAME="spock-grafana-verify-${REPO_HASH}-${RUN_ID}"

RUN_DIR="$RUNS_DIR/$RUN_ID"
ROOT_DIR="$RUN_DIR/root"
LOGS="$RUN_DIR/logs"
DUMPS="$RUN_DIR/dumps"
SPOCK_PID_FILE="$RUN_DIR/spock.pid"
CONTAINER_ID_FILE="$RUN_DIR/container-id"
CONTAINER_NAME_FILE="$RUN_DIR/container-name"
STATUS_FILE="$RUN_DIR/status"

mkdir -p "$ROOT_DIR" "$LOGS" "$DUMPS" "$STATE/plugins"
printf '%s\n' "$CONTAINER_NAME" >"$CONTAINER_NAME_FILE"

prune_passed_runs() {
    python3 - "$RUNS_DIR" "$MAX_PASSED_RUNS" <<'PY'
import shutil, sys
from pathlib import Path

runs = Path(sys.argv[1])
keep = int(sys.argv[2])
passed = []
if runs.is_dir():
    for entry in runs.iterdir():
        if not entry.is_dir():
            continue
        status = entry / "status"
        try:
            if status.read_text().strip() == "passed":
                passed.append(entry)
        except OSError:
            continue
passed.sort(key=lambda p: p.stat().st_mtime, reverse=True)
for old in passed[keep:]:
    shutil.rmtree(old, ignore_errors=True)
PY
}

cleanup() {
    local rc=$?
    trap - EXIT INT TERM

    # Dump Grafana logs from the container ID this invocation created only.
    if [ -n "$CONTAINER_ID" ] && docker inspect "$CONTAINER_ID" >/dev/null 2>&1; then
        docker logs "$CONTAINER_ID" >"$LOGS/grafana-docker.log" 2>&1 || true
    fi

    local status=failed
    if [ "$rc" -eq 0 ]; then
        if [ "$KEEP" = true ]; then status=kept; else status=passed; fi
    fi
    printf '%s\n' "$status" >"$STATUS_FILE" 2>/dev/null || true

    if [ "$KEEP" = true ]; then
        local cid="${CONTAINER_ID:-<not-started>}"
        local cname="${CONTAINER_NAME:-<not-created>}"
        local spid="${SPOCK_PID:-<not-started>}"
        echo ">> --keep: leaving this run's resources running (lock released)"
        echo ">>   container: $cname (id $cid)"
        echo ">>   spock pid: $spid  http://127.0.0.1:${SPOCK_PORT:-?}  grafana http://127.0.0.1:${GRAFANA_PORT:-?}"
        echo ">>   run dir:   $RUN_DIR"
        echo ">>   cleanup:   kill $spid 2>/dev/null || true; docker rm -f $cid; rm -rf '$RUN_DIR'"
    else
        # Stop only this invocation's spock process and remove only the
        # container ID returned by this invocation's `docker run -d`.
        if [ -n "$SPOCK_PID" ] && kill -0 "$SPOCK_PID" 2>/dev/null; then
            kill "$SPOCK_PID" 2>/dev/null || true
            wait "$SPOCK_PID" 2>/dev/null || true
        fi
        if [ -n "$CONTAINER_ID" ]; then
            docker rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
        fi
    fi

    if [ "$status" = passed ]; then
        prune_passed_runs || true
    fi
    echo ">> run artifacts: $RUN_DIR (status: $status)"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# --- 1. build Spock, fetch the pinned plugin, find the image ---------------
echo ">> building spock (--features server)"
if ! (cd "$REPO_ROOT" && cargo build --features server) >"$LOGS/cargo-build.log" 2>&1; then
    tail -n 60 "$LOGS/cargo-build.log" >&2
    echo "FAIL build: cargo build --features server failed (log: $LOGS/cargo-build.log)" >&2
    exit 1
fi
TARGET_DIR="${CARGO_TARGET_DIR:-$REPO_ROOT/target}"
if [[ "$TARGET_DIR" != /* ]]; then
    TARGET_DIR="$REPO_ROOT/$TARGET_DIR"
fi
BUILT_SPOCK="$TARGET_DIR/debug/spock"
if [ ! -x "$BUILT_SPOCK" ]; then
    echo "FAIL build: missing $BUILT_SPOCK" >&2
    exit 1
fi
# Bind this invocation to the binary just built: copy it into the run
# directory (pruned with the run) before any seed/serve command uses it, so a
# later rebuild in a shared CARGO_TARGET_DIR cannot swap it under this run.
SPOCK="$RUN_DIR/spock"
cp -p -- "$BUILT_SPOCK" "$SPOCK"
if [ ! -x "$SPOCK" ]; then
    echo "FAIL build: run-private binary missing or not executable: $SPOCK" >&2
    exit 1
fi
echo ">> using run-private spock binary: $SPOCK (copied from $BUILT_SPOCK)"

ensure_plugin() {
    if [ -f "$PLUGIN_DIR/plugin.json" ]; then
        find "$PLUGIN_DIR" -name 'gpx_*' -exec chmod +x {} +
        return 0
    fi
    echo ">> downloading $DS_ID $DS_VERSION"
    local tmp="$RUN_DIR/plugin-download"
    rm -rf "$tmp"
    mkdir -p "$tmp/unzip"
    curl -fsSL "$DS_ZIP_URL" -o "$tmp/ds.zip"
    python3 -m zipfile -e "$tmp/ds.zip" "$tmp/unzip"
    local src
    if [ -f "$tmp/unzip/plugin.json" ]; then
        src="$tmp/unzip"
    else
        src="$tmp/unzip/$DS_ID"
    fi
    if [ ! -f "$src/plugin.json" ]; then
        echo "FAIL: downloaded $DS_ID archive has no plugin.json" >&2
        rm -rf "$tmp"
        return 1
    fi
    # The zip ships backend binaries without the exec bit; Grafana mounts the
    # plugin directory read-only, so make them executable before installing.
    find "$src" -name 'gpx_*' -exec chmod +x {} +
    # Install atomically under a short cache lock; a concurrent run reuses a
    # complete entry instead of clobbering the download.
    exec 8>"$STATE/plugins/.lock"
    flock -x 8
    if [ ! -f "$PLUGIN_DIR/plugin.json" ]; then
        if [ -e "$PLUGIN_DIR" ]; then
            rm -rf "$PLUGIN_DIR"
        fi
        if ! mv -T "$src" "$PLUGIN_DIR"; then
            flock -u 8
            exec 8>&-
            rm -rf "$tmp"
            echo "FAIL: could not install plugin cache at $PLUGIN_DIR" >&2
            return 1
        fi
    fi
    flock -u 8
    exec 8>&-
    find "$PLUGIN_DIR" -name 'gpx_*' -exec chmod +x {} +
    rm -rf "$tmp"
    test -f "$PLUGIN_DIR/plugin.json"
}
ensure_plugin

if ! docker image inspect "$GRAFANA_IMAGE" >/dev/null 2>&1; then
    echo ">> pulling $GRAFANA_IMAGE"
    docker pull "$GRAFANA_IMAGE"
else
    echo ">> using cached $GRAFANA_IMAGE"
fi

# --- 2. seed a fresh file:// root through the CLI ---------------------------
echo ">> seeding $INDEX (seven-event corpus)"
ROOT_URL="file://$ROOT_DIR"
{
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$INDEX" \
        create --timestamp-field @timestamp
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$INDEX" \
        load --batch "$SEED" --batch-id 1
} >"$LOGS/seed.log" 2>&1

echo ">> seeding $ATTRIBUTE_INDEX (seven-event attribute corpus)"
{
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$ATTRIBUTE_INDEX" \
        create --timestamp-field @timestamp
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$ATTRIBUTE_INDEX" \
        load --batch "$ATTRIBUTE_SEED" --batch-id 1
} >"$LOGS/seed-attribute.log" 2>&1

echo ">> seeding $COLLISION_INDEX (built-in title/body collision documents)"
COLLISION_SEED="$RUN_DIR/collision-seed.jsonl"
cat >"$COLLISION_SEED" <<'EOF'
{"op":"upsert","id":"title-collide","title":"builtin-title","body":"title collision row","@timestamp":1797768000000,"fields":{"title":"attr-title","_id":"attr-id","attrs":"attr-attrs"}}
{"op":"upsert","id":"body-collide","title":"plain-title","body":"builtin-body","@timestamp":1797768001000,"fields":{"body":"attr-body"}}
EOF
{
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$COLLISION_INDEX" \
        create --timestamp-field @timestamp
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$COLLISION_INDEX" \
        load --batch "$COLLISION_SEED" --batch-id 1
} >"$LOGS/seed-collision.log" 2>&1

echo ">> seeding $RAW_SORT_INDEX (eight-event equal-timestamp Raw Data corpus)"
{
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$RAW_SORT_INDEX" \
        create --timestamp-field @timestamp
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$RAW_SORT_INDEX" \
        load --batch "$RAW_SORT_SEED" --batch-id 1
} >"$LOGS/seed-raw-sort.log" 2>&1

echo ">> seeding $WILDCARD_INDEX (twelve-event wildcard/regex corpus)"
{
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$WILDCARD_INDEX" \
        create --timestamp-field @timestamp
    "$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" --index "$WILDCARD_INDEX" \
        load --batch "$WILDCARD_SEED" --batch-id 1
} >"$LOGS/seed-wildcard.log" 2>&1

# --- 3. start spock serve and Grafana --------------------------------------
pick_port() {
    python3 - <<'PY'
import socket
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind(("127.0.0.1", 0))
port = s.getsockname()[1]
s.close()
print(port)
PY
}

SPOCK_PORT=$(pick_port)
GRAFANA_PORT=$(pick_port)
while [ "$GRAFANA_PORT" = "$SPOCK_PORT" ]; do
    GRAFANA_PORT=$(pick_port)
done

echo ">> starting spock serve on 127.0.0.1:$SPOCK_PORT"
# Close the checkout lock fd (9) in this long-lived child: --keep leaves spock
# running after the script exits, and it must not keep the lock held.
"$SPOCK" --root "$ROOT_URL" --namespace "$NAMESPACE" serve \
    --listen "127.0.0.1:$SPOCK_PORT" >"$LOGS/spock-serve.log" 2>&1 9>&- &
SPOCK_PID=$!
echo "$SPOCK_PID" >"$SPOCK_PID_FILE"

wait_url() {
    local name="$1" url="$2" deadline="$3" pid="${4:-}"
    local start=$SECONDS
    while [ $((SECONDS - start)) -lt "$deadline" ]; do
        if curl -fsS -m 3 "$url" >/dev/null 2>&1; then
            return 0
        fi
        if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
            echo "FAIL start: $name exited before becoming ready" >&2
            return 1
        fi
        sleep 0.5
    done
    echo "FAIL start: $name not ready within ${deadline}s ($url)" >&2
    return 1
}

if ! wait_url "spock serve" "http://127.0.0.1:$SPOCK_PORT/" 30 "$SPOCK_PID"; then
    cat "$LOGS/spock-serve.log" >&2 || true
    exit 1
fi

SPOCK_BASE="http://127.0.0.1:$SPOCK_PORT"
curl -fsS "$SPOCK_BASE/" >"$LOGS/spock-root.json"
SPOCK_VERSION=$(python3 - "$LOGS/spock-root.json" <<'PY'
import json, sys
print(json.load(open(sys.argv[1]))["version"]["number"])
PY
)
echo ">> spock version: $SPOCK_VERSION"

echo ">> starting Grafana $GRAFANA_IMAGE on 127.0.0.1:$GRAFANA_PORT (network host, container $CONTAINER_NAME)"
# --network host shares the loopback namespace with spock serve: Grafana's
# datasource URL is http://127.0.0.1:<spock port> directly, and Grafana itself
# binds 127.0.0.1 only through GF_SERVER_HTTP_ADDR.
CONTAINER_ID=$(docker run -d --name "$CONTAINER_NAME" \
    --network host \
    -e GF_SERVER_HTTP_ADDR=127.0.0.1 \
    -e GF_SERVER_HTTP_PORT="$GRAFANA_PORT" \
    -e GF_AUTH_ANONYMOUS_ENABLED=true \
    -e GF_AUTH_ANONYMOUS_ORG_ROLE=Admin \
    -e GF_SECURITY_ADMIN_PASSWORD=admin \
    -v "$STATE/plugins:/var/lib/grafana/plugins:ro" \
    "$GRAFANA_IMAGE")
echo "$CONTAINER_ID" >"$CONTAINER_ID_FILE"
echo "$CONTAINER_ID" >"$LOGS/grafana-container-id.txt"

GRAFANA_BASE="http://127.0.0.1:$GRAFANA_PORT"
if ! wait_url "grafana" "$GRAFANA_BASE/api/health" 300; then
    docker logs "$CONTAINER_ID" >"$LOGS/grafana-docker.log" 2>&1 || true
    tail -n 60 "$LOGS/grafana-docker.log" >&2 || true
    exit 1
fi

# --- 4/5. create the data source and run every check ------------------------
export SPOCK_URL="$SPOCK_BASE"
export GRAFANA_URL="$GRAFANA_BASE"
export DS_UID
export ATTRIBUTE_DS_UID
export COLLISION_DS_UID
export RAW_SORT_DS_UID
export WILDCARD_DS_UID
export SPOCK_VERSION
export DUMPS
export ATTRIBUTE_INDEX
export COLLISION_INDEX
export RAW_SORT_INDEX
export WILDCARD_INDEX
export FIXTURES_DIR

python3 - <<'PY'
import base64
import json
import os
import time
import urllib.error
import urllib.request
from pathlib import Path

SPOCK = os.environ["SPOCK_URL"].rstrip("/")
GRAFANA = os.environ["GRAFANA_URL"].rstrip("/")
DS_UID = os.environ["DS_UID"]
ATTRIBUTE_DS_UID = os.environ["ATTRIBUTE_DS_UID"]
COLLISION_DS_UID = os.environ["COLLISION_DS_UID"]
RAW_SORT_DS_UID = os.environ["RAW_SORT_DS_UID"]
WILDCARD_DS_UID = os.environ["WILDCARD_DS_UID"]
SPOCK_VERSION = os.environ["SPOCK_VERSION"]
DUMPS = Path(os.environ["DUMPS"])
DUMPS.mkdir(parents=True, exist_ok=True)
AUTH = "Basic " + base64.b64encode(b"admin:admin").decode()
ATTRIBUTE_INDEX = os.environ["ATTRIBUTE_INDEX"]
COLLISION_INDEX = os.environ["COLLISION_INDEX"]
RAW_SORT_INDEX = os.environ["RAW_SORT_INDEX"]
WILDCARD_INDEX = os.environ["WILDCARD_INDEX"]
FIXTURES_DIR = Path(os.environ["FIXTURES_DIR"])

FROM_MS = 1797768000000
TO_MS = 1797768179999
BUCKET_STARTS = [1797768000000, 1797768060000, 1797768120000]
LOGS_BODIES_DESC = [
    "timeout writing confirmation",
    "timeout retrying inventory",
    "timeout contacting inventory",
]
ATTRIBUTE_API_BODY = "attribute row written by the api container"
ATTRIBUTE_TITLE_BODIES_DESC = [
    ATTRIBUTE_API_BODY,
    "attribute row order completed in the worker",
    "attribute row retrying in the worker",
    "attribute row starting in the worker",
]
MAX_REQUEST_BYTES = 1_048_576
MAX_MSEARCH_ITEMS = 64
# Spock's analyzed title/body legacy analyzer lowercases both fields, so the Spock
# expected hit sets differ from the stock keyword-title capture (the title-only
# controls match on Spock). Newest first, at the captured desc timestamp sort.
WILDCARD_FULL_IDS = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-title-upper-only",
    "http-camel",
    "http-title-lower-only",
    "http-title-only",
    "http-lower",
]
WILDCARD_BODY_IDS = [
    "httpclient-lower",
    "http-split",
    "https-lower",
    "http-standalone",
    "http-upper",
    "http-camel",
    "http-lower",
]
WILDCARD_TITLE_IDS = [
    "http-upper",
    "http-title-upper-only",
    "http-title-lower-only",
    "http-title-only",
    "http-lower",
]


def http(method, url, data=None, headers=None, timeout=30):
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    if url.startswith(GRAFANA + "/") or url == GRAFANA:
        req.add_header("Authorization", AUTH)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.headers.get("Content-Type", ""), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.headers.get("Content-Type", ""), exc.read()


def dump(name, raw):
    try:
        parsed = json.loads(raw.decode("utf-8"))
    except Exception:
        (DUMPS / f"{name}.txt").write_bytes(raw)
        return None
    (DUMPS / f"{name}.json").write_text(json.dumps(parsed, indent=2) + "\n")
    return parsed


def jbody(name, raw):
    body = dump(name, raw)
    if body is None:
        raise AssertionError(f"{name}: response is not JSON: {raw[:200]!r}")
    return body


def assert_opensearch_error(body, status, kind, what):
    assert isinstance(body, dict), f"{what}: body is not an object: {body!r}"
    assert body.get("status") == status, f"{what}: status={body.get('status')!r}, expected {status}"
    err = body.get("error")
    assert isinstance(err, dict), f"{what}: missing error object: {body}"
    assert err.get("type") == kind, f"{what}: error.type={err.get('type')!r}, expected {kind!r}"
    roots = err.get("root_cause")
    assert isinstance(roots, list) and roots, f"{what}: missing error.root_cause: {err}"
    assert roots[0].get("type") == kind, f"{what}: root_cause type={roots[0].get('type')!r}, expected {kind!r}"
    assert isinstance(err.get("reason"), str) and err["reason"], f"{what}: missing error.reason"


results = []


def check(name, fn):
    try:
        detail = fn()
        results.append((name, True, detail))
        print(f"PASS {name}: {detail}", flush=True)
    except AssertionError as exc:
        results.append((name, False, str(exc)))
        print(f"FAIL {name}: {exc}", flush=True)
    except Exception as exc:
        results.append((name, False, f"{type(exc).__name__}: {exc}"))
        print(f"FAIL {name}: {type(exc).__name__}: {exc}", flush=True)


def check_seed_count():
    status, _, raw = http("GET", f"{SPOCK}/checkout-logs/_count")
    body = jbody("seed-checkout-count", raw)
    assert status == 200, f"HTTP {status}: {body}"
    assert body.get("count") == 7, f"expected count 7, got {body.get('count')!r}"
    status, _, raw = http("GET", f"{SPOCK}/{ATTRIBUTE_INDEX}/_count")
    attr = jbody("seed-attribute-count", raw)
    assert status == 200, f"attribute HTTP {status}: {attr}"
    assert attr.get("count") == 7, f"expected 7 attribute docs, got {attr.get('count')!r}"
    status, _, raw = http("GET", f"{SPOCK}/{COLLISION_INDEX}/_count")
    coll = jbody("seed-collision-count", raw)
    assert status == 200, f"collision HTTP {status}: {coll}"
    assert coll.get("count") == 2, f"expected 2 collision docs, got {coll.get('count')!r}"
    status, _, raw = http("GET", f"{SPOCK}/{RAW_SORT_INDEX}/_count")
    raw_sort = jbody("seed-raw-sort-count", raw)
    assert status == 200, f"raw-sort HTTP {status}: {raw_sort}"
    assert raw_sort.get("count") == 8, f"expected 8 raw-sort-ties docs, got {raw_sort.get('count')!r}"
    status, _, raw = http("GET", f"{SPOCK}/{WILDCARD_INDEX}/_count")
    wildcard = jbody("seed-wildcard-count", raw)
    assert status == 200, f"wildcard HTTP {status}: {wildcard}"
    assert wildcard.get("count") == 12, f"expected 12 wildcard docs, got {wildcard.get('count')!r}"
    return (
        "/checkout-logs/_count count=7; /attribute-logs/_count count=7; "
        "/collision-logs/_count count=2; /raw-sort-ties/_count count=8; "
        "/wildcard-logs/_count count=12"
    )


def create_generic_datasource(name, uid, database, dump_name):
    payload = {
        "name": name,
        "uid": uid,
        "type": "grafana-opensearch-datasource",
        "access": "proxy",
        "url": SPOCK,
        "jsonData": {
            "database": database,
            "timeField": "@timestamp",
            "flavor": "opensearch",
            "version": SPOCK_VERSION,
            "logMessageField": "body",
        },
    }
    status, _, raw = http(
        "POST",
        f"{GRAFANA}/api/datasources",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"},
    )
    body = jbody(dump_name, raw)
    assert status in (200, 201), f"HTTP {status}: {body}"
    ds = body.get("datasource") if isinstance(body, dict) else None
    if isinstance(ds, dict) and "uid" in ds:
        assert ds["uid"] == uid, f"created uid={ds.get('uid')!r}"
    elif isinstance(body, dict) and "uid" in body:
        assert body["uid"] == uid, f"created uid={body.get('uid')!r}"
    return f"uid={uid} url={SPOCK} database={database} timeField=@timestamp version={SPOCK_VERSION}"


def create_datasource():
    summary = create_generic_datasource(
        "Spock checkout logs", DS_UID, "checkout-logs", "datasource-create"
    )
    add = create_generic_datasource(
        "Spock attribute logs",
        ATTRIBUTE_DS_UID,
        ATTRIBUTE_INDEX,
        "datasource-create-attribute",
    )
    coll = create_generic_datasource(
        "Spock collision logs",
        COLLISION_DS_UID,
        COLLISION_INDEX,
        "datasource-create-collision",
    )
    raw_sort = create_generic_datasource(
        "Spock raw sort ties",
        RAW_SORT_DS_UID,
        RAW_SORT_INDEX,
        "datasource-create-raw-sort",
    )
    wildcard = create_generic_datasource(
        "Spock wildcard logs",
        WILDCARD_DS_UID,
        WILDCARD_INDEX,
        "datasource-create-wildcard",
    )
    return (
        f"checkout: {summary}; attribute: {add}; collision: {coll}; "
        f"raw-sort: {raw_sort}; wildcard: {wildcard}"
    )


def check_save_test():
    status, _, raw = http("GET", f"{GRAFANA}/api/datasources/uid/{DS_UID}/health")
    body = jbody("a-save-test-health", raw)
    assert status == 200, f"HTTP {status}: {body}"
    assert body.get("status") == "OK", f"status={body.get('status')!r} body={body}"
    msg = body.get("message", "")
    low = msg.lower()
    assert (
        "@timestamp" in msg
        or "time field" in low
        or ("date" in low and "timestamp" in low)
    ), f"health message does not mention the time field: {msg!r}"
    return f"HTTP 200 status=OK message={msg!r}"


def check_version_detect():
    url = f"{GRAFANA}/api/datasources/uid/{DS_UID}/resources/"
    status, _, raw = http("GET", url)
    name = "b-version-detect"
    if status != 200:
        status, _, raw = http("GET", url.rstrip("/"))
        name = "b-version-detect-noslash"
    body = jbody(name, raw)
    assert status == 200, f"HTTP {status}: {body}"
    version = body.get("version")
    assert isinstance(version, dict), f"missing version block: {body}"
    assert version.get("distribution") == "opensearch", (
        f"version.distribution={version.get('distribution')!r}"
    )
    assert version.get("number") == SPOCK_VERSION, (
        f"version.number={version.get('number')!r}, expected {SPOCK_VERSION!r}"
    )
    return f"distribution=opensearch number={SPOCK_VERSION}"


def check_field_caps():
    url = (
        f"{GRAFANA}/api/datasources/uid/{DS_UID}"
        "/resources/checkout-logs/_field_caps?fields=*"
    )
    status, _, raw = http("GET", url)
    body = jbody("c-field-caps", raw)
    assert status == 200, f"HTTP {status}: {body}"
    assert "checkout-logs" in body.get("indices", []), f"indices={body.get('indices')!r}"
    fields = body.get("fields", {})
    assert "@timestamp" in fields, f"missing @timestamp in fields: {list(fields)}"
    date = fields["@timestamp"].get("date", {})
    assert date.get("type") == "date", f"@timestamp caps={fields['@timestamp']}"
    for name in ("body", "title"):
        assert name in fields, f"missing {name} in fields: {list(fields)}"
    return "@timestamp.date.type=date, body and title present"


def check_mapping():
    url = f"{GRAFANA}/api/datasources/uid/{DS_UID}/resources/checkout-logs/_mapping"
    status, _, raw = http("GET", url)
    body = jbody("c-mapping", raw)
    assert status == 200, f"HTTP {status}: {body}"
    mapping = body.get("checkout-logs")
    assert isinstance(mapping, dict), f"missing checkout-logs mapping: {body}"
    props = mapping.get("mappings", {}).get("properties", {})
    ts = props.get("@timestamp", {})
    assert ts.get("type") == "date", f"@timestamp mapping={ts!r}"
    return "checkout-logs @timestamp type=date"


def check_cat_indices():
    url = (
        f"{GRAFANA}/api/datasources/uid/{DS_UID}"
        "/resources/_cat/indices?format=json&h=index,status,health,docs.count"
    )
    status, _, raw = http("GET", url)
    body = jbody("c-cat-indices", raw)
    assert status == 200, f"HTTP {status}: {body}"
    assert isinstance(body, list), f"expected a JSON array: {body}"
    row = next((r for r in body if isinstance(r, dict) and r.get("index") == "checkout-logs"), None)
    assert row is not None, f"checkout-logs missing from {body}"
    assert row.get("docs.count") == "7", f"docs.count={row.get('docs.count')!r}"
    return f"checkout-logs docs.count=7 ({row})"


def ds_query(name, query, extras, uid=None, from_ms=FROM_MS, to_ms=TO_MS):
    uid = uid or DS_UID
    target = {
        "refId": "A",
        "datasource": {"type": "grafana-opensearch-datasource", "uid": uid},
        "query": query,
        "queryType": "lucene",
        "intervalMs": 60000,
        "maxDataPoints": 1000,
    }
    target.update(extras)
    status, _, raw = http(
        "POST",
        f"{GRAFANA}/api/ds/query",
        data=json.dumps({"queries": [target], "from": str(from_ms), "to": str(to_ms)}).encode(),
        headers={"Content-Type": "application/json"},
    )
    body = jbody(name, raw)
    assert status == 200, f"HTTP {status}: {body}"
    assert "results" in body and "A" in body["results"], f"no result A: {body}"
    res = body["results"]["A"]
    assert not res.get("error"), f"query error: {res.get('error')}"
    assert isinstance(res.get("frames"), list), f"no data frames: {res}"
    return res


def logs_extras():
    return {
        "luceneQueryType": "",
        "format": "logs",
        "timeField": "@timestamp",
        "metrics": [{"id": "1", "type": "logs", "settings": {"size": "500"}}],
        "bucketAggs": [],
    }


def count_extras():
    return {
        "luceneQueryType": "Metric",
        "format": "time_series",
        "timeField": "@timestamp",
        "metrics": [{"id": "1", "type": "count"}],
        "bucketAggs": [
            {
                "id": "2",
                "type": "date_histogram",
                "field": "@timestamp",
                "settings": {"interval": "60s", "min_doc_count": "0", "trimEdges": "0"},
            }
        ],
    }


def message_values(res):
    candidates = []
    for frame in res["frames"]:
        schema = frame.get("schema", {}).get("fields", [])
        for i, field in enumerate(schema):
            vals = frame["data"]["values"][i]
            if vals and all(isinstance(v, str) for v in vals if v is not None):
                strings = [v for v in vals if v]
                if not strings:
                    continue
                name = (field.get("name") or "").lower()
                preferred = 1 if name in ("body", "message", "line", "log") else 0
                candidates.append((preferred, len(strings), field.get("name"), strings))
    assert candidates, "no message column in response frames"
    best = max(candidates, key=lambda c: (c[0], c[1]))
    return best[3], best[2]


def check_explore_logs():
    res = ds_query(
        "d1-explore-logs",
        "title:checkout AND body:timeout",
        logs_extras(),
    )
    got, name = message_values(res)
    assert got == LOGS_BODIES_DESC, f"log order: got {got}, expected {LOGS_BODIES_DESC}"
    return f"message column {name!r} = {got} (newest first)"


def check_count_panel(name, query, expected):
    res = ds_query(name, query, count_extras())
    got_times = None
    got_counts = None
    for frame in res["frames"]:
        schema = frame.get("schema", {}).get("fields", [])
        time_idx = None
        number_idx = None
        for i, field in enumerate(schema):
            if field.get("type") == "time" and time_idx is None:
                time_idx = i
            if field.get("type") == "number" and number_idx is None:
                number_idx = i
        if time_idx is not None and number_idx is not None:
            got_times = frame["data"]["values"][time_idx]
            got_counts = frame["data"]["values"][number_idx]
            break
    assert got_times is not None, "no time series frame in response"
    got = list(zip(got_times, got_counts))
    want = list(zip(BUCKET_STARTS, expected))
    assert got == want, f"per-minute counts: got {got}, expected {want}"
    return f"times/counts={got}"


def check_counts():
    c1 = check_count_panel(
        "d2-count-panel",
        "title:checkout AND body:timeout",
        [2, 0, 1],
    )
    c2 = check_count_panel(
        "d3-count-panel-body-timeout",
        "body:timeout",
        [2, 1, 1],
    )
    return f"checkout+timeout -> {c1}; body:timeout -> {c2}"


def check_msearch_item_error():
    ndjson = (
        '{"index":"checkout-logs"}\n'
        '{"query":{"match_all":{}}}\n'
        '{"index":"checkout-missing"}\n'
        '{"query":{"match_all":{}}}\n'
    )
    status, _, raw = http(
        "POST",
        f"{GRAFANA}/api/datasources/uid/{DS_UID}/resources/_msearch",
        data=ndjson.encode(),
        headers={"Content-Type": "application/x-ndjson"},
    )
    body = jbody("e-msearch-item-error", raw)
    assert status == 200, f"HTTP {status}: {body}"
    responses = body.get("responses")
    assert isinstance(responses, list) and len(responses) == 2, f"responses={responses!r}"
    assert responses[0].get("status") == 200, f"first status={responses[0].get('status')!r}: {responses[0]}"
    assert responses[1].get("status") == 404, f"second status={responses[1].get('status')!r}: {responses[1]}"
    assert responses[0].get("hits", {}).get("total", {}).get("value") == 7, (
        f"first hits.total={responses[0].get('hits', {}).get('total')!r}"
    )
    assert responses[1].get("error", {}).get("type") == "index_not_found_exception", (
        f"second error={responses[1].get('error')!r}"
    )
    assert "hits" not in responses[1], f"error item returned hits: {responses[1]}"
    return "responses statuses [200, 404]; first hits.total.value=7; second index_not_found_exception"


def check_unknown_index_field_caps():
    status, _, raw = http("GET", f"{SPOCK}/checkout-missing/_field_caps?fields=*")
    body = jbody("f1-unknown-index-field-caps", raw)
    assert status == 404, f"HTTP {status}: {body}"
    assert_opensearch_error(body, 404, "index_not_found_exception", "checkout-missing")
    assert "fields" not in body and "indices" not in body, f"error response leaked data: {body}"
    return "HTTP 404 OpenSearch-shaped index_not_found_exception, no data"


def check_wildcard_mixed_discovery():
    notes = []
    for name in ("checkout-*", "checkout-logs,other"):
        status, _, raw = http("GET", f"{SPOCK}/{name}/_field_caps?fields=*")
        tag = f"wildcard-{name}".replace("/", "_").replace(",", "-")
        body = jbody(f"f2-discovery-{tag}", raw)
        assert status == 404, f"{name}: HTTP {status}: {body}"
        assert_opensearch_error(body, 404, "index_not_found_exception", name)
        assert "fields" not in body and "indices" not in body, f"{name}: leaked data: {body}"
        notes.append(f"{name} -> 404 index_not_found_exception")
        # Also record that the returned JSON contains no index data at all.
        assert "hits" not in body, f"{name}: error leaked hits: {body}"
    return "; ".join(notes)


def check_msearch_wildcard_mixed():
    ndjson = (
        '{"index":"checkout-*"}\n'
        '{"query":{"match_all":{}}}\n'
        '{"index":"checkout-logs,other"}\n'
        '{"query":{"match_all":{}}}\n'
    )
    status, _, raw = http(
        "POST",
        f"{SPOCK}/_msearch",
        data=ndjson.encode(),
        headers={"Content-Type": "application/x-ndjson"},
    )
    body = jbody("f3-msearch-wildcard-mixed", raw)
    assert status == 200, f"HTTP {status}: {body}"
    responses = body.get("responses")
    assert isinstance(responses, list) and len(responses) == 2, f"responses={responses!r}"
    for i, item in enumerate(responses):
        assert item.get("status") == 400, f"item {i} status={item.get('status')!r}: {item}"
        assert item.get("error", {}).get("type") == "parsing_exception", (
            f"item {i} error={item.get('error')!r}"
        )
        assert "hits" not in item, f"item {i} returned hits: {item}"
    text = raw.decode("utf-8", "replace")
    assert "_source" not in text and "timeout" not in text, "wildcard/mixed msearch leaked data"
    return "per-item statuses [400, 400] parsing_exception, no data"


def check_oversized_msearch():
    payload = b" " * (MAX_REQUEST_BYTES + 1)
    started = time.monotonic()
    status, ctype, raw = http(
        "POST",
        f"{SPOCK}/_msearch",
        data=payload,
        headers={"Content-Type": "application/x-ndjson"},
        timeout=20,
    )
    elapsed = time.monotonic() - started
    body = jbody("f4-oversized-msearch", raw)
    assert status == 413, f"HTTP {status}: {body}"
    assert ctype.startswith("application/json"), f"content-type={ctype!r}"
    assert_opensearch_error(body, 413, "content_too_large_exception", "oversized _msearch")
    assert "responses" not in body and "hits" not in body, f"oversized response leaked data: {body}"
    assert elapsed < 10.0, f"oversized response took {elapsed:.2f}s"
    return f"HTTP 413 content_too_large_exception in {elapsed * 1000:.1f}ms"


def check_over_item_cap_msearch():
    pair = '{"index":"checkout-logs"}\n{}\n'
    payload = (pair * (MAX_MSEARCH_ITEMS + 1)).encode()
    started = time.monotonic()
    status, ctype, raw = http(
        "POST",
        f"{SPOCK}/_msearch",
        data=payload,
        headers={"Content-Type": "application/x-ndjson"},
        timeout=20,
    )
    elapsed = time.monotonic() - started
    body = jbody("f5-over-item-cap-msearch", raw)
    assert status == 400, f"HTTP {status}: {body}"
    assert ctype.startswith("application/json"), f"content-type={ctype!r}"
    assert_opensearch_error(body, 400, "illegal_argument_exception", "over-cap _msearch")
    reason = body["error"]["reason"]
    assert str(MAX_MSEARCH_ITEMS + 1) in reason and str(MAX_MSEARCH_ITEMS) in reason, (
        f"reason does not name the limit {MAX_MSEARCH_ITEMS}: {reason!r}"
    )
    assert "responses" not in body and "hits" not in body, f"over-cap response leaked data: {body}"
    return f"HTTP 400 illegal_argument_exception in {elapsed * 1000:.1f}ms ({reason!r})"


def check_recovery_after_failures():
    started = time.monotonic()
    status, _, raw = http("GET", f"{SPOCK}/checkout-logs/_count", timeout=10)
    elapsed = time.monotonic() - started
    body = jbody("f6-recovery-count", raw)
    assert status == 200, f"count HTTP {status}: {body}"
    assert body.get("count") == 7, f"count={body.get('count')!r}"
    assert elapsed < 10.0, f"recovery count took {elapsed:.2f}s"
    status2, _, raw2 = http(
        "GET",
        f"{GRAFANA}/api/datasources/uid/{DS_UID}/health",
        timeout=20,
    )
    body2 = jbody("f6-recovery-health", raw2)
    assert status2 == 200, f"health HTTP {status2}: {body2}"
    assert body2.get("status") == "OK", f"health status={body2.get('status')!r}: {body2}"
    return f"spock /checkout-logs/_count=7 in {elapsed * 1000:.1f}ms; grafana health OK"


def check_attribute_direct_fixtures():
    notes = []
    fixtures = [
        (
            "filter-for-value.json",
            ["at-end"],
            [(1797768179500, 1)],
        ),
        (
            "filter-for-value-title.json",
            ["at-end", "success", "retry", "at-start"],
            [
                (1797768000000, 1),
                (1797768042000, 1),
                (1797768105000, 1),
                (1797768179500, 1),
            ],
        ),
    ]
    max_buckets = 10_000
    for name, expected_ids, expected_nonzero in fixtures:
        fixture = json.loads((FIXTURES_DIR / name).read_text())
        request_item = fixture["exchanges"][0]["request"]["body"]["ndjson"][1]
        expected = fixture["exchanges"][0]["response"]["body"]["responses"][0]
        # Replay the full captured request including the 500ms date_histogram.
        body = json.loads(json.dumps(request_item))
        assert body["aggs"]["1"]["date_histogram"]["interval"] == "500ms", (
            f"{name}: request aggs={body.get('aggs')!r}"
        )
        status, _, raw = http(
            "POST",
            f"{SPOCK}/{ATTRIBUTE_INDEX}/_search",
            data=json.dumps(body).encode(),
            headers={"Content-Type": "application/json"},
        )
        resp = jbody(f"g1-{name}", raw)
        assert status == 200, f"{name}: HTTP {status}: {resp}"
        assert resp.get("hits") == expected["hits"], (
            f"{name}: hits mismatch: got {resp.get('hits')!r}, expected {expected['hits']!r}"
        )
        buckets = resp.get("aggregations", {}).get("1", {}).get("buckets")
        assert isinstance(buckets, list), f"{name}: missing aggregation buckets: {resp}"
        assert len(buckets) == 360, f"{name}: got {len(buckets)} buckets, expected 360"
        assert len(buckets) <= max_buckets, (
            f"{name}: {len(buckets)} buckets exceeds the {max_buckets} bucket limit"
        )
        assert buckets[0] == {
            "key_as_string": "1797768000000",
            "key": 1797768000000,
            "doc_count": 0 if name == "filter-for-value.json" else 1,
        }, f"{name}: first bucket {buckets[0]!r}"
        assert buckets[-1] == {
            "key_as_string": "1797768179500",
            "key": 1797768179500,
            "doc_count": 1,
        }, f"{name}: last bucket {buckets[-1]!r}"
        nonzero = [
            (b["key"], b["doc_count"]) for b in buckets if b["doc_count"]
        ]
        assert nonzero == expected_nonzero, (
            f"{name}: nonzero buckets {nonzero!r}, expected {expected_nonzero!r}"
        )
        assert resp["aggregations"] == expected["aggregations"], (
            f"{name}: aggregations mismatch"
        )
        ids = [h["_id"] for h in resp["hits"]["hits"]]
        assert ids == expected_ids, f"{name}: ids={ids!r}, expected {expected_ids!r}"
        if name == "filter-for-value.json":
            source = resp["hits"]["hits"][0]["_source"]
            assert source.get("container") == "api", f"flattened source: {source!r}"
            assert "fields" not in source, f"nested fields leaked: {source!r}"
            assert source.get("id") == "at-end", f"flattened source: {source!r}"
            assert source.get("title") == "checkout", f"flattened source: {source!r}"
        notes.append(f"{name} -> {ids}, 360 buckets")
    return "; ".join(notes) + " (flattened _source top-level container=api)"


def check_terms_direct_fixtures():
    notes = []
    for name in ("terms-only.json", "terms-service-breakdown.json"):
        fixture = json.loads((FIXTURES_DIR / name).read_text())
        if name == "terms-service-breakdown.json":
            settings_exchange = fixture["exchanges"][0]
            assert settings_exchange["request"]["path"] == (
                "/attribute-logs/_settings/index.number_of_shards"
            ), settings_exchange["request"]
            status, _, raw = http(
                "GET",
                f"{SPOCK}/{ATTRIBUTE_INDEX}/_settings/index.number_of_shards?flat_settings=true",
            )
            settings_body = jbody(f"terms-settings-{name}", raw)
            assert status == 200, f"{name}: _settings HTTP {status}: {settings_body}"
            assert settings_body == settings_exchange["response"]["body"], (
                f"{name}: _settings body {settings_body!r}, expected "
                f"{settings_exchange['response']['body']!r}"
            )
        exchange = next(
            e
            for e in fixture["exchanges"]
            if e["request"]["method"] == "POST" and e["request"]["path"] == "/_msearch"
        )
        request_body = exchange["request"]["body"]["ndjson"][1]
        expected_item = exchange["response"]["body"]["responses"][0]

        status, _, raw = http(
            "POST",
            f"{SPOCK}/{ATTRIBUTE_INDEX}/_search",
            data=json.dumps(request_body).encode(),
            headers={"Content-Type": "application/json"},
        )
        response = jbody(f"terms-search-{name}", raw)
        assert status == 200, f"{name}: _search HTTP {status}: {response}"
        got = json.loads(json.dumps(response))
        got.pop("took", None)
        want = json.loads(json.dumps(expected_item))
        want.pop("took", None)
        want.pop("status", None)
        assert got == want, f"{name}: _search response {got!r}, expected {want!r}"

        buckets = response["aggregations"]["3"]["buckets"]
        got_buckets = [(b["key"], b["doc_count"]) for b in buckets]
        assert got_buckets == [("worker", 3), ("db", 1), ("api", 1)], (
            f"{name}: buckets {got_buckets!r}"
        )
        assert response["aggregations"]["3"]["doc_count_error_upper_bound"] == 0
        assert response["aggregations"]["3"]["sum_other_doc_count"] == 0
        if name == "terms-service-breakdown.json":
            series = {
                b["key"]: [inner["doc_count"] for inner in b["2"]["buckets"]]
                for b in buckets
            }
            assert series == {"worker": [2, 1, 0], "db": [0, 1, 0], "api": [0, 0, 1]}, (
                f"{name}: nested series {series!r}"
            )
            assert [b["key"] for b in response["aggregations"]["3"]["buckets"]] == [
                "worker",
                "db",
                "api",
            ]
            for b in buckets:
                inner = b["2"]["buckets"]
                assert [x["key"] for x in inner] == BUCKET_STARTS, (b["key"], inner)
                assert [x["key_as_string"] for x in inner] == [
                    str(k) for k in BUCKET_STARTS
                ], (b["key"], inner)
        else:
            for b in buckets:
                assert "key_as_string" not in b and "2" not in b, b

        lines = exchange["request"]["body"]["ndjson"]
        ndjson = "\n".join(json.dumps(line) for line in lines) + "\n"
        status, ctype, raw = http(
            "POST",
            f"{SPOCK}/_msearch?max_concurrent_shard_requests=5",
            data=ndjson.encode(),
            headers={"Content-Type": "application/x-ndjson"},
        )
        envelope = jbody(f"terms-msearch-{name}", raw)
        assert status == 200, f"{name}: _msearch HTTP {status}: {envelope}"
        assert ctype.startswith("application/json"), f"{name}: content-type {ctype!r}"
        items = envelope["responses"]
        assert len(items) == 1, f"{name}: responses {items!r}"
        got = json.loads(json.dumps(items[0]))
        got.pop("took", None)
        want = json.loads(json.dumps(expected_item))
        want.pop("took", None)
        assert got == want, f"{name}: _msearch item {got!r}, expected {want!r}"
        notes.append(
            f"{name}: _search/_msearch exact buckets worker=3 db=1 api=1"
            + (", series worker=[2,1,0] db=[0,1,0] api=[0,0,1]" if "breakdown" in name else "")
            + ("; _settings exact" if "breakdown" in name else "")
        )
    return "; ".join(notes)


def check_raw_sort_direct_fixtures():
    notes = []
    fixtures = [
        ("raw-data-sort.json", ATTRIBUTE_INDEX),
        ("raw-data-sort-ties.json", RAW_SORT_INDEX),
    ]
    for name, index in fixtures:
        fixture = json.loads((FIXTURES_DIR / name).read_text())
        for exchange_index, exchange in enumerate(fixture["exchanges"]):
            lines = exchange["request"]["body"]["ndjson"]
            body = lines[1]
            expected = exchange["response"]["body"]["responses"][0]
            tag = f"{name}[{exchange_index}]"

            status, _, raw = http(
                "POST",
                f"{SPOCK}/{index}/_search",
                data=json.dumps(body).encode(),
                headers={"Content-Type": "application/json"},
            )
            response = jbody(f"raw-sort-search-{name}-{exchange_index}", raw)
            assert status == 200, f"{tag}: _search HTTP {status}: {response}"
            got = json.loads(json.dumps(response))
            got.pop("took", None)
            got.pop("status", None)
            want = json.loads(json.dumps(expected))
            want.pop("took", None)
            want.pop("status", None)
            assert got == want, f"{tag}: _search response {got!r}, expected {want!r}"
            hits = response["hits"]["hits"]
            expected_hits = expected["hits"]["hits"]
            assert response["hits"]["max_score"] is None, f"{tag}: max_score"
            assert all(h.get("_score") is None for h in hits), f"{tag}: _score"
            assert [h["_id"] for h in hits] == [h["_id"] for h in expected_hits], (
                f"{tag}: hit ids"
            )
            assert [h["sort"] for h in hits] == [h["sort"] for h in expected_hits], (
                f"{tag}: sort arrays"
            )
            assert [h["_source"] for h in hits] == [
                h["_source"] for h in expected_hits
            ], f"{tag}: _source"
            assert [h.get("fields") for h in hits] == [
                h.get("fields") for h in expected_hits
            ], f"{tag}: fields"

            ndjson = "\n".join(json.dumps(line) for line in lines) + "\n"
            status, ctype, raw = http(
                "POST",
                f"{SPOCK}/_msearch?max_concurrent_shard_requests=5",
                data=ndjson.encode(),
                headers={"Content-Type": "application/x-ndjson"},
            )
            envelope = jbody(f"raw-sort-msearch-{name}-{exchange_index}", raw)
            assert status == 200, f"{tag}: _msearch HTTP {status}: {envelope}"
            assert ctype.startswith("application/json"), f"{tag}: content-type {ctype!r}"
            items = envelope["responses"]
            assert len(items) == 1, f"{tag}: responses {items!r}"
            got = json.loads(json.dumps(items[0]))
            got.pop("took", None)
            want = json.loads(json.dumps(expected))
            want.pop("took", None)
            assert got == want, f"{tag}: _msearch item {got!r}, expected {want!r}"
            notes.append(
                f"{tag}: ids={[h['_id'] for h in hits]}, "
                f"sort={[h['sort'] for h in hits]}"
            )

    bad = {
        "sort": [
            {"@timestamp": {"order": "desc", "unmapped_type": "boolean"}},
            {"_doc": {"order": "asc"}},
        ]
    }
    status, _, raw = http(
        "POST",
        f"{SPOCK}/{ATTRIBUTE_INDEX}/_search",
        data=json.dumps(bad).encode(),
        headers={"Content-Type": "application/json"},
    )
    body = jbody("raw-sort-bad-sort", raw)
    assert status == 400, f"unsupported sort HTTP {status}: {body}"
    assert_opensearch_error(body, 400, "parsing_exception", "unsupported raw sort")
    assert "hits" not in body, f"unsupported sort leaked hits: {body}"
    return "; ".join(notes) + "; mismatched _doc direction -> 400 parsing_exception"


def wildcard_expected_aggregations(counts):
    return {
        "1": {
            "buckets": [
                {
                    "key_as_string": str(key),
                    "key": key,
                    "doc_count": count,
                }
                for key, count in zip(BUCKET_STARTS, counts)
            ]
        }
    }


def wildcard_direct_request(body, tag):
    status, _, raw = http(
        "POST",
        f"{SPOCK}/{WILDCARD_INDEX}/_search",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
    )
    resp = jbody(f"wildcard-direct-{tag}", raw)
    assert status == 200, f"{tag}: HTTP {status}: {resp}"
    return resp


def check_wildcard_direct_fixtures():
    fixture = json.loads((FIXTURES_DIR / "wildcard-http-star.json").read_text())
    exchange = fixture["exchanges"][0]
    body = exchange["request"]["body"]["ndjson"][1]
    assert body["query"]["bool"]["filter"][1]["query_string"] == {
        "analyze_wildcard": True,
        "query": "Http*",
    }, body["query"]
    expected_full = (WILDCARD_FULL_IDS, (5, 2, 3))
    expected_body = (WILDCARD_BODY_IDS, (2, 2, 3))
    expected_title = (WILDCARD_TITLE_IDS, (4, 1, 0))

    def variant(query, tag):
        item = json.loads(json.dumps(body))
        item["query"]["bool"]["filter"][1]["query_string"]["query"] = query
        return wildcard_direct_request(item, tag)

    full = variant("Http*", "full")
    for tag, resp, (want_ids, buckets) in [
        ("full", full, expected_full),
        ("body", variant("body:Http*", "body"), expected_body),
        ("title", variant("title:Http*", "title"), expected_title),
    ]:
        ids = [hit["_id"] for hit in resp["hits"]["hits"]]
        assert ids == want_ids, f"{tag}: ids={ids!r}, expected {want_ids!r}"
        assert resp["hits"]["total"] == {"value": len(want_ids), "relation": "eq"}, resp["hits"]["total"]
        assert resp["hits"]["max_score"] is None, resp["hits"]
        assert all(hit["_score"] is None for hit in resp["hits"]["hits"]), resp["hits"]
        assert resp["aggregations"] == wildcard_expected_aggregations(buckets), (
            f"{tag}: aggregations={resp['aggregations']!r}"
        )
    full_ids = [hit["_id"] for hit in full["hits"]["hits"]]
    for included in (
        "http-title-only",
        "http-title-lower-only",
        "http-title-upper-only",
        "http-camel",
        "https-lower",
    ):
        assert included in full_ids, f"missing Spock expected {included}: {full_ids!r}"
    for excluded in ("other", "myhttp-camel"):
        assert excluded not in full_ids, f"unexpected {excluded}: {full_ids!r}"
    body_ids = [hit["_id"] for hit in variant("body:Http*", "body-check")["hits"]["hits"]]
    for excluded in ("http-title-only", "http-title-lower-only", "http-title-upper-only"):
        assert excluded not in body_ids, f"body:Http* included title-only {excluded}: {body_ids!r}"

    # Replay the exact captured NDJSON `_msearch` envelope: same Spock hits and buckets.
    ndjson = "\n".join(json.dumps(line) for line in exchange["request"]["body"]["ndjson"]) + "\n"
    status, ctype, raw = http(
        "POST",
        f"{SPOCK}/_msearch?max_concurrent_shard_requests=5",
        data=ndjson.encode(),
        headers={"Content-Type": "application/x-ndjson"},
    )
    envelope = jbody("wildcard-direct-msearch", raw)
    assert status == 200, f"wildcard _msearch HTTP {status}: {envelope}"
    assert ctype.startswith("application/json"), f"wildcard _msearch content-type {ctype!r}"
    items = envelope.get("responses")
    assert isinstance(items, list) and len(items) == 1, envelope
    item = items[0]
    assert item.get("status") == 200, item
    assert item.get("hits") == full["hits"], f"_msearch hits={item.get('hits')!r}"
    assert item.get("aggregations") == full["aggregations"], item.get("aggregations")

    # Disabled analysis on a wildcard form is rejected before storage reads.
    disabled = json.loads(json.dumps(body))
    disabled["query"]["bool"]["filter"][1]["query_string"]["analyze_wildcard"] = False
    status, _, raw = http(
        "POST",
        f"{SPOCK}/{WILDCARD_INDEX}/_search",
        data=json.dumps(disabled).encode(),
        headers={"Content-Type": "application/json"},
    )
    disabled_err = jbody("wildcard-direct-disabled", raw)
    assert status == 400, f"disabled wildcard HTTP {status}: {disabled_err}"
    assert_opensearch_error(disabled_err, 400, "illegal_argument_exception", "disabled wildcard")
    assert "analyze_wildcard" in disabled_err["error"]["reason"], disabled_err
    assert "hits" not in disabled_err, disabled_err

    return (
        "Spock expected Http* 10 ids buckets [5,2,3] including title controls "
        "(http-title-only/lower-only/upper-only) and excluding myhttp-camel/other; "
        "body:Http* 7 ids [2,2,3] excluding title-only; title:Http* 5 ids [4,1,0]; "
        "captured _msearch matches; analyze_wildcard:false 400"
    )


def check_regex_direct_fixtures():
    fixture = json.loads((FIXTURES_DIR / "wildcard-regex-http-dot-star.json").read_text())
    exchange = fixture["exchanges"][0]
    body = exchange["request"]["body"]["ndjson"][1]
    assert body["query"]["bool"]["filter"][1]["query_string"] == {
        "analyze_wildcard": True,
        "query": "/Http.*/",
    }, body["query"]

    def variant(query):
        item = json.loads(json.dumps(body))
        item["query"]["bool"]["filter"][1]["query_string"]["query"] = query
        return item

    full = wildcard_direct_request(body, "regex-full")
    for tag, item, want_ids, buckets in [
        ("full", variant("/Http.*/"), WILDCARD_FULL_IDS, (5, 2, 3)),
        ("body", variant("body:/Http.*/"), WILDCARD_BODY_IDS, (2, 2, 3)),
        ("title", variant("title:/Http.*/"), WILDCARD_TITLE_IDS, (4, 1, 0)),
    ]:
        resp = full if tag == "full" else wildcard_direct_request(item, f"regex-{tag}")
        ids = [hit["_id"] for hit in resp["hits"]["hits"]]
        assert ids == want_ids, f"regex {tag}: ids={ids!r}, expected {want_ids!r}"
        assert resp["hits"]["total"] == {"value": len(want_ids), "relation": "eq"}, resp["hits"]["total"]
        assert resp["hits"]["max_score"] is None, resp["hits"]
        assert all(
            hit["_score"] is None and "_source" in hit and "fields" in hit and "sort" in hit
            for hit in resp["hits"]["hits"]
        ), resp["hits"]
        assert resp["aggregations"] == wildcard_expected_aggregations(buckets), (
            f"regex {tag}: aggregations={resp['aggregations']!r}"
        )
    full_ids = [hit["_id"] for hit in full["hits"]["hits"]]
    for included in (
        "http-title-only",
        "http-title-lower-only",
        "http-title-upper-only",
        "http-camel",
        "https-lower",
    ):
        assert included in full_ids, f"missing Spock expected {included}: {full_ids!r}"
    for excluded in ("other", "myhttp-camel"):
        assert excluded not in full_ids, f"unexpected {excluded}: {full_ids!r}"
    body_ids = [
        hit["_id"]
        for hit in wildcard_direct_request(
            variant("body:/Http.*/"), "regex-body-only"
        )["hits"]["hits"]
    ]
    for excluded in ("http-title-only", "http-title-lower-only", "http-title-upper-only"):
        assert excluded not in body_ids, f"body:/Http.*/ included title-only {excluded}: {body_ids!r}"

    ndjson = "\n".join(json.dumps(line) for line in exchange["request"]["body"]["ndjson"]) + "\n"
    status, ctype, raw = http(
        "POST",
        f"{SPOCK}/_msearch?max_concurrent_shard_requests=5",
        data=ndjson.encode(),
        headers={"Content-Type": "application/x-ndjson"},
    )
    envelope = jbody("regex-direct-msearch", raw)
    assert status == 200, f"regex _msearch HTTP {status}: {envelope}"
    assert ctype.startswith("application/json"), f"regex _msearch content-type {ctype!r}"
    items = envelope.get("responses")
    assert isinstance(items, list) and len(items) == 1, envelope
    item = items[0]
    assert item.get("status") == 200, item
    assert item.get("hits") == full["hits"], f"regex _msearch hits={item.get('hits')!r}"
    assert item.get("aggregations") == full["aggregations"], item.get("aggregations")

    # General regex forms and disabled analysis reject explicitly on both routes.
    bad = json.loads(json.dumps(body))
    bad["query"]["bool"]["filter"][1]["query_string"]["query"] = "/Http.+/"
    status, _, raw = http(
        "POST",
        f"{SPOCK}/{WILDCARD_INDEX}/_search",
        data=json.dumps(bad).encode(),
        headers={"Content-Type": "application/json"},
    )
    err = jbody("regex-direct-bad", raw)
    assert status == 400, f"general regex _search HTTP {status}: {err}"
    assert_opensearch_error(err, 400, "illegal_argument_exception", "general regex _search")
    assert "regex" in err["error"]["reason"], err
    assert "hits" not in err, err
    bad_ndjson = "\n".join(json.dumps(line) for line in [exchange["request"]["body"]["ndjson"][0], bad]) + "\n"
    status, _, raw = http(
        "POST",
        f"{SPOCK}/_msearch?max_concurrent_shard_requests=5",
        data=bad_ndjson.encode(),
        headers={"Content-Type": "application/x-ndjson"},
    )
    bad_envelope = jbody("regex-direct-bad-msearch", raw)
    assert status == 200, f"general regex _msearch HTTP {status}: {bad_envelope}"
    bad_item = bad_envelope["responses"][0]
    assert bad_item.get("status") == 400, bad_item
    assert bad_item.get("error", {}).get("type") == "illegal_argument_exception", bad_item
    assert "regex" in bad_item.get("error", {}).get("reason", ""), bad_item
    assert "hits" not in bad_item, bad_item

    disabled = json.loads(json.dumps(body))
    disabled["query"]["bool"]["filter"][1]["query_string"]["analyze_wildcard"] = False
    status, _, raw = http(
        "POST",
        f"{SPOCK}/{WILDCARD_INDEX}/_search",
        data=json.dumps(disabled).encode(),
        headers={"Content-Type": "application/json"},
    )
    disabled_err = jbody("regex-direct-disabled", raw)
    assert status == 400, f"disabled regex HTTP {status}: {disabled_err}"
    assert_opensearch_error(disabled_err, 400, "illegal_argument_exception", "disabled regex")
    assert "analyze_wildcard" in disabled_err["error"]["reason"], disabled_err
    assert "hits" not in disabled_err, disabled_err

    return (
        "Spock expected /Http.*/ 10 ids buckets [5,2,3] including title controls "
        "(http-title-only/lower-only/upper-only) and excluding myhttp-camel/other; "
        "body:/Http.*/ 7 ids [2,2,3] excluding title-only; title:/Http.*/ 5 ids [4,1,0]; "
        "captured _msearch matches; general /Http.+/ and analyze_wildcard:false 400 "
        "illegal_argument_exception on _search and _msearch"
    )


def string_column(res, name):
    for frame in res["frames"]:
        fields = frame.get("schema", {}).get("fields", [])
        for i, field in enumerate(fields):
            if field.get("name") == name:
                return frame["data"]["values"][i]
    return None


def time_series_points(res):
    for frame in res["frames"]:
        fields = frame.get("schema", {}).get("fields", [])
        time_idx = None
        number_idx = None
        for i, field in enumerate(fields):
            if field.get("type") == "time" and time_idx is None:
                time_idx = i
            if field.get("type") == "number" and number_idx is None:
                number_idx = i
        if time_idx is not None and number_idx is not None:
            return list(
                zip(frame["data"]["values"][time_idx], frame["data"]["values"][number_idx])
            )
    raise AssertionError(f"no time series frame in response: {res}")


def histogram_extras(interval):
    return {
        "luceneQueryType": "Metric",
        "format": "time_series",
        "timeField": "@timestamp",
        "metrics": [{"id": "1", "type": "count"}],
        "bucketAggs": [
            {
                "id": "2",
                "type": "date_histogram",
                "field": "@timestamp",
                "settings": {
                    "interval": interval,
                    "min_doc_count": "0",
                    "trimEdges": "0",
                },
            }
        ],
    }


def check_attribute_grafana_filter_for_value():
    res = ds_query(
        "g2-attribute-filter-for-value",
        'container:"api"',
        logs_extras(),
        uid=ATTRIBUTE_DS_UID,
    )
    got, msg_field = message_values(res)
    assert got == [ATTRIBUTE_API_BODY], (
        f"container:\"api\" messages: got {got!r}, expected {[ATTRIBUTE_API_BODY]!r}"
    )
    assert string_column(res, "_id") == ["at-end"], (
        f"container:\"api\" hit ids: {string_column(res, '_id')!r}"
    )
    res_title = ds_query(
        "g2-attribute-filter-for-value-title",
        'title:"checkout"',
        logs_extras(),
        uid=ATTRIBUTE_DS_UID,
    )
    got_title, title_field = message_values(res_title)
    assert got_title == ATTRIBUTE_TITLE_BODIES_DESC, (
        f"title:\"checkout\" messages: got {got_title!r}, expected {ATTRIBUTE_TITLE_BODIES_DESC!r}"
    )
    assert string_column(res_title, "_id") == ["at-end", "success", "retry", "at-start"], (
        f"title:\"checkout\" hit ids: {string_column(res_title, '_id')!r}"
    )
    # The three-minute range's 500ms histogram returned through stock Grafana: exact 360
    # points at floor-aligned keys and exact counts for both captured filters.
    keys = [FROM_MS + i * 500 for i in range(360)]
    for query, name, nonzero in [
        (
            'container:"api"',
            "g2-attribute-500ms-container",
            {1797768179500: 1},
        ),
        (
            'title:"checkout"',
            "g2-attribute-500ms-title",
            {
                1797768000000: 1,
                1797768042000: 1,
                1797768105000: 1,
                1797768179500: 1,
            },
        ),
    ]:
        res_hist = ds_query(
            name,
            query,
            histogram_extras("500ms"),
            uid=ATTRIBUTE_DS_UID,
        )
        got_points = time_series_points(res_hist)
        want_points = [(k, nonzero.get(k, 0)) for k in keys]
        assert got_points == want_points, (
            f"{name}: 500ms histogram mismatch: {len(got_points)} points "
            f"first={got_points[:2]!r} last={got_points[-2:]!r}"
        )
    return (
        f"container:\"api\" -> {got} ({msg_field!r}) ids=['at-end']; "
        f"built-in title:\"checkout\" -> {got_title} newest first ({title_field!r}) "
        "ids=['at-end','success','retry','at-start']; 500ms histograms 360 points exact"
    )


def check_terms_grafana_panels():
    service_extras = {
        "alias": "",
        "luceneQueryType": "Metric",
        "format": "time_series",
        "timeField": "@timestamp",
        "metrics": [{"type": "count", "id": "1"}],
        "bucketAggs": [
            {
                "id": "3",
                "type": "terms",
                "field": "container",
                "settings": {
                    "min_doc_count": "1",
                    "size": "10",
                    "order": "desc",
                    "orderBy": "_term",
                },
            },
            {
                "id": "2",
                "type": "date_histogram",
                "field": "@timestamp",
                "settings": {
                    "interval": "auto",
                    "min_doc_count": "0",
                    "trimEdges": "0",
                },
            },
        ],
    }
    res = ds_query(
        "g5-terms-service-breakdown",
        "*",
        service_extras,
        uid=ATTRIBUTE_DS_UID,
    )
    got = {}
    for frame in res["frames"]:
        fields = {}
        for i, field in enumerate(frame.get("schema", {}).get("fields", [])):
            fields[field.get("name", field.get("type"))] = frame["data"]["values"][i]
        labels = None
        for field in frame["schema"]["fields"]:
            if field.get("type") == "number":
                labels = field.get("labels")
        assert labels and set(labels) == {"container"}, labels
        got[labels["container"]] = (fields["Time"], fields["Value"])
    assert list(got) == ["worker", "db", "api"], list(got)
    for key, expected in (
        ("worker", [2, 1, 0]),
        ("db", [0, 1, 0]),
        ("api", [0, 0, 1]),
    ):
        times, values = got[key]
        assert times == BUCKET_STARTS, (key, times)
        assert values == expected, (key, values, expected)

    terms_extras = {
        "alias": "",
        "luceneQueryType": "Metric",
        "format": "time_series",
        "timeField": "@timestamp",
        "metrics": [{"type": "count", "id": "1"}],
        "bucketAggs": [
            {
                "id": "3",
                "type": "terms",
                "field": "container",
                "settings": {
                    "min_doc_count": "1",
                    "size": "10",
                    "order": "desc",
                    "orderBy": "_term",
                },
            },
        ],
    }
    res_terms = ds_query(
        "g5-terms-only",
        "*",
        terms_extras,
        uid=ATTRIBUTE_DS_UID,
    )
    frames = res_terms["frames"]
    assert len(frames) == 1, f"terms-only frames: {frames!r}"
    fields = {
        field.get("name", field.get("type")): frames[0]["data"]["values"][i]
        for i, field in enumerate(frames[0].get("schema", {}).get("fields", []))
    }
    got_terms = list(zip(fields["container"], fields["Count"]))
    assert got_terms == [("worker", 3), ("db", 1), ("api", 1)], got_terms
    return (
        "stock Grafana terms service breakdown: series worker=[2,1,0] db=[0,1,0] "
        "api=[0,0,1]; terms-only table worker=3 db=1 api=1"
    )


def check_wildcard_grafana():
    notes = []
    for query, label, expected in [
        ("Http*", "full", WILDCARD_FULL_IDS),
        ("body:Http*", "body", WILDCARD_BODY_IDS),
        ("title:Http*", "title", WILDCARD_TITLE_IDS),
    ]:
        res = ds_query(
            f"g7-wildcard-{label}",
            query,
            logs_extras(),
            uid=WILDCARD_DS_UID,
        )
        ids = string_column(res, "_id")
        assert ids == expected, (
            f"stock Grafana {query}: ids={ids!r}, expected {expected!r}"
        )
        notes.append(f"{query} -> {ids}")
    res_hist = ds_query(
        "g7-wildcard-histogram",
        "Http*",
        histogram_extras("60s"),
        uid=WILDCARD_DS_UID,
    )
    got_points = time_series_points(res_hist)
    want_points = [
        (BUCKET_STARTS[0], 5),
        (BUCKET_STARTS[1], 2),
        (BUCKET_STARTS[2], 3),
    ]
    assert got_points == want_points, (
        f"stock Grafana Http* histogram: got {got_points!r}, expected {want_points!r}"
    )
    notes.append(f"Http* 1m histogram points={got_points}")
    return "; ".join(notes)


def check_regex_grafana():
    notes = []
    for query, label, expected in [
        ("/Http.*/", "full", WILDCARD_FULL_IDS),
        ("body:/Http.*/", "body", WILDCARD_BODY_IDS),
        ("title:/Http.*/", "title", WILDCARD_TITLE_IDS),
    ]:
        res = ds_query(
            f"g8-regex-{label}",
            query,
            logs_extras(),
            uid=WILDCARD_DS_UID,
        )
        ids = string_column(res, "_id")
        assert ids == expected, (
            f"stock Grafana {query}: ids={ids!r}, expected {expected!r}"
        )
        notes.append(f"{query} -> {ids}")
    res_hist = ds_query(
        "g8-regex-histogram",
        "/Http.*/",
        histogram_extras("60s"),
        uid=WILDCARD_DS_UID,
    )
    got_points = time_series_points(res_hist)
    want_points = [
        (BUCKET_STARTS[0], 5),
        (BUCKET_STARTS[1], 2),
        (BUCKET_STARTS[2], 3),
    ]
    assert got_points == want_points, (
        f"stock Grafana /Http.*/ histogram: got {got_points!r}, expected {want_points!r}"
    )
    notes.append(f"/Http.*/ 1m histogram points={got_points}")
    return "; ".join(notes)


def check_raw_data_grafana():
    expected = {
        "desc": {
            "ids": [
                "at-end",
                "pair-beta",
                "pair-alpha",
                "unique-mid",
                "tie-third",
                "tie-second",
                "tie-first",
                "at-start",
            ],
            "times": [
                1797768179999,
                1797768120000,
                1797768120000,
                1797768090000,
                1797768060000,
                1797768060000,
                1797768060000,
                1797768000000,
            ],
        },
        "asc": {
            "ids": [
                "at-start",
                "tie-first",
                "tie-second",
                "tie-third",
                "unique-mid",
                "pair-alpha",
                "pair-beta",
                "at-end",
            ],
            "times": [
                1797768000000,
                1797768060000,
                1797768060000,
                1797768060000,
                1797768090000,
                1797768120000,
                1797768120000,
                1797768179999,
            ],
        },
    }
    notes = []
    for order in ("desc", "asc"):
        extras = {
            "alias": "",
            "luceneQueryType": "RawData",
            "format": "time_series",
            "timeField": "@timestamp",
            "metrics": [
                {
                    "id": "1",
                    "type": "raw_data",
                    "settings": {"size": "500", "order": order, "useTimeRange": True},
                }
            ],
            "bucketAggs": [
                {
                    "id": "2",
                    "type": "date_histogram",
                    "field": "@timestamp",
                    "settings": {
                        "interval": "auto",
                        "min_doc_count": "0",
                        "trimEdges": "0",
                    },
                }
            ],
        }
        res = ds_query(
            f"g6-raw-data-{order}", "*", extras, uid=RAW_SORT_DS_UID
        )
        frames = res["frames"]
        assert len(frames) == 1, f"{order}: frames {frames!r}"
        fields = {
            field.get("name", field.get("type")): frames[0]["data"]["values"][i]
            for i, field in enumerate(frames[0].get("schema", {}).get("fields", []))
        }
        assert fields["_id"] == expected[order]["ids"], (
            f"{order}: _id {fields.get('_id')!r}"
        )
        assert fields["@timestamp"] == expected[order]["times"], (
            f"{order}: @timestamp {fields.get('@timestamp')!r}"
        )
        notes.append(
            f"raw-data {order}: ids={fields['_id']}, times={fields['@timestamp']}"
        )
    return "; ".join(notes)


def collision_query_ids(q, dump_name):
    status, _, raw = http(
        "POST",
        f"{SPOCK}/{COLLISION_INDEX}/_search",
        data=json.dumps(
            {"query": {"query_string": {"analyze_wildcard": True, "query": q}}, "size": 10}
        ).encode(),
        headers={"Content-Type": "application/json"},
    )
    body = jbody(dump_name, raw)
    assert status == 200, f"{q}: HTTP {status}: {body}"
    return [hit["_id"] for hit in body["hits"]["hits"]]


def check_collision_direct_http():
    cases = [
        ('title:"builtin-title"', ["title-collide"]),
        ('title:"attr-title"', []),
        ('attrs.title:"attr-title"', ["title-collide"]),
        ('attrs.title:"builtin-title"', []),
        ('body:"builtin-body"', ["body-collide"]),
        ('body:"attr-body"', []),
        ('attrs.body:"attr-body"', ["body-collide"]),
        ('attrs.body:"builtin-body"', []),
        ('_id:"title-collide"', ["title-collide"]),
        ('_id:"attr-id"', []),
        ('attrs._id:"attr-id"', ["title-collide"]),
        ('attrs._id:"title-collide"', []),
        ('attrs.attrs:"attr-attrs"', ["title-collide"]),
        ('attrs:"attr-attrs"', []),
    ]
    for i, (q, want) in enumerate(cases):
        got = collision_query_ids(q, f"g3-collision-{i}")
        assert got == want, f"{q}: ids={got!r}, expected {want!r}"

    # Missing attributes match nothing in bool filter/query; configured timestamp wins.
    for name, query in [
        (
            "g3-missing-filter",
            {"bool": {"filter": [
                {"query_string": {"analyze_wildcard": True, "query": 'missing:"x"'}}
            ]}},
        ),
        (
            "g3-missing-query",
            {"bool": {"must": [
                {"query_string": {"query": 'missing:"x"'}}
            ]}},
        ),
        (
            "g3-attrs-timestamp",
            {"query_string": {"query": 'attrs.@timestamp:"x"'}},
        ),
    ]:
        status, _, raw = http(
            "POST",
            f"{SPOCK}/{COLLISION_INDEX}/_search",
            data=json.dumps({"query": query, "size": 10}).encode(),
            headers={"Content-Type": "application/json"},
        )
        body = jbody(name, raw)
        assert status == 200, f"{name}: HTTP {status}: {body}"
        assert body["hits"]["total"]["value"] == 0, f"{name}: {body}"
    for name, q in [
        ("g3-bare-timestamp", '@timestamp:"1797768000000"'),
        ("g3-invalid-attrs-empty", 'attrs.:"x"'),
        ("g3-invalid-attrs-dotted", 'attrs.a.b:"x"'),
        ("g3-invalid-bare-dotted", 'missing.field:"x"'),
    ]:
        status, _, raw = http(
            "POST",
            f"{SPOCK}/{COLLISION_INDEX}/_search",
            data=json.dumps(
                {"query": {"query_string": {"query": q}}, "size": 10}
            ).encode(),
            headers={"Content-Type": "application/json"},
        )
        body = jbody(name, raw)
        assert status == 400, f"{q}: HTTP {status}: {body}"
        assert body.get("error", {}).get("type") == "illegal_argument_exception", (
            f"{q}: {body}"
        )
    return (
        f"{len(cases)} built-in/attrs collision queries; missing attribute bool filter/query "
        "zero hits; bare timestamp rejects, attrs.@timestamp zero"
    )


def check_collision_grafana():
    def messages(name, q):
        res = ds_query(name, q, logs_extras(), uid=COLLISION_DS_UID)
        assert res.get("status", 200) == 200, f"{name}: result status={res.get('status')!r}: {res}"
        assert not res.get("error"), f"{name}: Grafana query error: {res.get('error')!r}"
        try:
            got, _ = message_values(res)
            return got
        except AssertionError as exc:
            # Only a legitimate empty hit list may have no message column; a Grafana or
            # query error must fail rather than masquerade as zero hits.
            frames = res.get("frames")
            empty = isinstance(frames, list) and all(
                not frame.get("schema", {}).get("fields")
                and not any(frame.get("data", {}).get("values", []))
                for frame in frames
            )
            assert empty, f"{name}: unexpected frame shape: {exc}: {res}"
            return []

    builtin = messages("g4-title-builtin", 'title:"builtin-title"')
    assert builtin == ["title collision row"], f"title builtin: {builtin!r}"
    bare_attr = messages("g4-title-attr-bare", 'title:"attr-title"')
    assert bare_attr == [], f"bare title attr must match nothing: {bare_attr!r}"
    explicit = messages("g4-attrs-title-attr", 'attrs.title:"attr-title"')
    assert explicit == ["title collision row"], f"attrs.title attr: {explicit!r}"
    explicit_builtin = messages(
        "g4-attrs-title-builtin", 'attrs.title:"builtin-title"'
    )
    assert explicit_builtin == [], (
        f"attrs.title builtin must match nothing: {explicit_builtin!r}"
    )
    return (
        "title:\"builtin-title\" hits, bare title:\"attr-title\" 0, "
        "attrs.title:\"attr-title\" hits, attrs.title:\"builtin-title\" 0"
    )


check("seed-count-7", check_seed_count)
check("datasource-create", create_datasource)
check("a.save-and-test", check_save_test)
check("b.version-detect", check_version_detect)
check("c.field-caps", check_field_caps)
check("c.mapping", check_mapping)
check("c.cat-indices", check_cat_indices)
check("d.explore-logs", check_explore_logs)
check("d.count-panel", check_counts)
check("d.attribute-direct-fixtures", check_attribute_direct_fixtures)
check("d.terms-direct-fixtures", check_terms_direct_fixtures)
check("d.raw-sort-direct-fixtures", check_raw_sort_direct_fixtures)
check("d.wildcard-direct-fixtures", check_wildcard_direct_fixtures)
check("d.regex-direct-fixtures", check_regex_direct_fixtures)
check("e.msearch-item-error", check_msearch_item_error)
check("f.unknown-index-field-caps", check_unknown_index_field_caps)
check("f.wildcard-mixed-discovery", check_wildcard_mixed_discovery)
check("f.wildcard-mixed-msearch", check_msearch_wildcard_mixed)
check("f.oversized-msearch-413", check_oversized_msearch)
check("f.over-item-cap-400", check_over_item_cap_msearch)
check("f.recovery-after-failures", check_recovery_after_failures)
check("g.attribute-grafana-filter-for-value", check_attribute_grafana_filter_for_value)
check("g.terms-grafana-panels", check_terms_grafana_panels)
check("g.wildcard-grafana", check_wildcard_grafana)
check("g.regex-grafana", check_regex_grafana)
check("g.raw-data-grafana", check_raw_data_grafana)
check("g.collision-direct-http", check_collision_direct_http)
check("g.collision-grafana", check_collision_grafana)

passed = sum(1 for _, ok, _ in results if ok)
failed = len(results) - passed
print(
    f"SUMMARY: {passed}/{len(results)} checks passed"
    + (f", {failed} failed" if failed else ""),
    flush=True,
)
raise SystemExit(0 if failed == 0 else 1)
PY

# --- 6. optional live stock Grafana UI click through spock serve -----------
if command -v node >/dev/null 2>&1 && node -e "require('playwright')" >/dev/null 2>&1; then
    echo ">> running live stock Grafana Filter for value click check (Playwright)"
    mkdir -p "$RUN_DIR/tmp"
    export TMPDIR="$RUN_DIR/tmp"
    if GRAFANA_URL="$GRAFANA_BASE" DS_UID="$ATTRIBUTE_DS_UID" \
        node "$VERIFY_DIR/verify_filter_for_value.js"; then
        echo 'PASS ui.filter-for-value-click: container:"api" and built-in title:"checkout" clicks through stock Grafana to spock serve with exact hit ids and the 500ms histogram in the captured three-minute range'
    else
        echo 'FAIL ui.filter-for-value-click: Playwright UI click check failed'
        exit 1
    fi
else
    echo 'SKIP ui.filter-for-value-click: Node with playwright is not resolvable (set NODE_PATH=...); the click request including its 500ms histogram is pinned by fixture capture ee4072e and covered by d.attribute-direct-fixtures and g.attribute-grafana-filter-for-value'
fi

echo ">> verify complete"
