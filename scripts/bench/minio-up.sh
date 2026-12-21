#!/usr/bin/env bash
# Starts the local S3 emulation stack: MinIO on 127.0.0.1:19000, the bucket `spock-bench`,
# and the latency/bandwidth proxy on 127.0.0.1:19035. MinIO runs natively (data in
# target/minio-data); the script fails when no `minio` binary is on PATH unless MINIO_MODE=docker
# is set explicitly (data in a docker volume; on macOS Docker Desktop adds about 25 ms per
# request on its own, which stacks with the proxy delay, so do not use it for latency results).
# Extra arguments go to the proxy, e.g. `minio-up.sh -p50 30ms -p99 150ms -mbps 40
# -aggregate-mbps 200 -conn-delay 15ms` (-conn-delay of 10-20ms stands in for TCP+TLS setup).
# After start it times 50 small ranged GETs directly and through the proxy and writes the
# medians, the mode and the proxy flags to target/bench-tools/stack.json (BENCH_STACK_JSON).
# BENCH_PROXY_LISTEN, BENCH_PROXY_BIN pick another proxy address and binary name (to test a
# new proxy build beside a running one). Prints the environment to export.
# Stop with scripts/bench/minio-down.sh.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
tools="$root/target/bench-tools"
name=spock-bench-minio
volume=spock-bench-minio-data
bucket=spock-bench
user=spockbench
pass=spockbench-secret
mkdir -p "$tools"

proxy_listen="${BENCH_PROXY_LISTEN:-127.0.0.1:19035}"
proxy_bin="${BENCH_PROXY_BIN:-delay-proxy}"
stack_json="${BENCH_STACK_JSON:-$tools/stack.json}"
pidfile="$tools/proxy.pid"
[ "$proxy_bin" = delay-proxy ] || pidfile="$tools/$proxy_bin.pid"

mode="${MINIO_MODE:-native}"
if [ "$mode" = native ] && ! command -v minio >/dev/null; then
  echo "minio is not on PATH. Install it (brew install minio/stable/minio) or set MINIO_MODE=docker explicitly." >&2
  exit 1
fi
if [ "$mode" = native ]; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  if ! curl -fsS http://127.0.0.1:19000/minio/health/ready >/dev/null 2>&1; then
    mkdir -p "$root/target/minio-data"
    # MinIO limits concurrent API requests from RAM (546 here) and answers 429 above it;
    # raise it so the limit under test is the proxy, not MinIO.
    MINIO_API_REQUESTS_MAX="${MINIO_API_REQUESTS_MAX:-20000}" \
    MINIO_ROOT_USER="$user" MINIO_ROOT_PASSWORD="$pass" nohup minio server \
      --address 127.0.0.1:19000 --console-address 127.0.0.1:19001 "$root/target/minio-data" \
      >"$tools/minio.log" 2>&1 &
    echo $! >"$tools/minio.pid"
  fi
elif [ "$(docker ps -q -f "name=^${name}$")" = "" ]; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  docker run -d --name "$name" -p 127.0.0.1:19000:9000 \
    -e MINIO_ROOT_USER="$user" -e MINIO_ROOT_PASSWORD="$pass" \
    -v "$volume":/data minio/minio:latest server /data >/dev/null
fi
for _ in $(seq 1 60); do
  curl -fsS http://127.0.0.1:19000/minio/health/ready >/dev/null 2>&1 && break
  sleep 1
done
curl -fsS http://127.0.0.1:19000/minio/health/ready >/dev/null

# Create the bucket with a SigV4-signed PUT; 409 means it exists.
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user "$user:$pass" "http://127.0.0.1:19000/$bucket")
case "$code" in 200|409) ;; *) echo "bucket create failed: HTTP $code" >&2; exit 1 ;; esac

# Build the proxy for this machine (Go runs in a container; the binary runs natively).
if [ ! -x "$tools/$proxy_bin" ] || [ "$root/scripts/bench/delay-proxy.go" -nt "$tools/$proxy_bin" ]; then
  case "$(uname -s)-$(uname -m)" in
    Darwin-arm64) goos=darwin; goarch=arm64 ;;
    Darwin-x86_64) goos=darwin; goarch=amd64 ;;
    Linux-aarch64) goos=linux; goarch=arm64 ;;
    *) goos=linux; goarch=amd64 ;;
  esac
  docker run --rm -v "$root/scripts/bench":/src:ro -v "$tools":/out \
    -e GOOS=$goos -e GOARCH=$goarch -e CGO_ENABLED=0 -e GOFLAGS=-buildvcs=false \
    -e GOCACHE=/tmp/gocache -w /src golang:1.23-alpine \
    go build -o /out/$proxy_bin /src/delay-proxy.go
fi

if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
  kill -INT "$(cat "$pidfile")" || true
  sleep 1
fi
nohup "$tools/$proxy_bin" -listen "$proxy_listen" -upstream http://127.0.0.1:19000 "$@" \
  >"$tools/$proxy_bin.log" 2>&1 &
echo $! >"$pidfile"
sleep 1
kill -0 "$(cat "$pidfile")" || { cat "$tools/$proxy_bin.log"; exit 1; }

# Calibration: 50 small ranged GETs on one kept-alive connection, direct and through the proxy.
# The first request (which pays -conn-delay) is reported apart from the median of all 50.
obj="http://127.0.0.1:19000/$bucket/_calibration/object"
head -c 65536 /dev/urandom | curl -fsS -o /dev/null -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" \
  --user "$user:$pass" --data-binary @- "$obj"
timings() { # base url -> one time_total (seconds) per line
  local base="$1" urls=()
  for _ in $(seq 1 50); do urls+=(-o /dev/null "$base/$bucket/_calibration/object"); done
  curl -fsS -w '%{time_total}\n' -r 0-1023 --aws-sigv4 "aws:amz:us-east-1:s3" \
    --user "$user:$pass" "${urls[@]}"
}
direct="$(timings http://127.0.0.1:19000)"
proxied="$(timings "http://$proxy_listen")"
mkdir -p "$(dirname "$stack_json")"
DIRECT="$direct" PROXIED="$proxied" MODE="$mode" FLAGS="${*:-defaults}" LISTEN="$proxy_listen" \
python3 - "$stack_json" <<'PY'
import json, os, statistics, sys, time
def ms(text): return [float(x) * 1000 for x in text.split()]
d, p = ms(os.environ["DIRECT"]), ms(os.environ["PROXIED"])
out = {
    "minio_mode": os.environ["MODE"],
    "proxy_listen": os.environ["LISTEN"],
    "proxy_flags": os.environ["FLAGS"],
    "calibration": {
        "requests": len(d), "object_bytes": 65536, "range_bytes": 1024,
        "note": "one kept-alive connection; first request includes connection setup",
        "direct_p50_ms": round(statistics.median(d), 2), "direct_first_ms": round(d[0], 2),
        "proxy_p50_ms": round(statistics.median(p), 2), "proxy_first_ms": round(p[0], 2),
    },
    "measured_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
}
json.dump(out, open(sys.argv[1], "w"), indent=2)
print(json.dumps(out["calibration"]), file=sys.stderr)
PY

cat <<ENV
# MinIO ($mode) is up; proxy log: $tools/$proxy_bin.log; stack: $stack_json; proxy settings: ${*:-defaults (p50 25ms, p99 100ms, 80 MiB/s)}
export AWS_ACCESS_KEY_ID=$user
export AWS_SECRET_ACCESS_KEY=$pass
export AWS_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true
export SPOCK_S3_ENDPOINT=http://$proxy_listen
export SPOCK_BENCH_STACK=$stack_json
# direct MinIO (no emulation): SPOCK_S3_ENDPOINT=http://127.0.0.1:19000
# root URL for livebench: s3://$bucket/<prefix>
ENV
