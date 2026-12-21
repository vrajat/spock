#!/usr/bin/env bash
# Starts the local S3 emulation stack: MinIO on 127.0.0.1:19000, the bucket `spock-bench`,
# and the latency/bandwidth proxy on 127.0.0.1:19035. MinIO runs natively when a `minio`
# binary is on PATH (data in target/minio-data), else in docker (data in a docker volume).
# Set MINIO_MODE=docker to force docker. On macOS, Docker Desktop adds about 25 ms per
# request on its own, which stacks with the proxy delay, so prefer native MinIO.
# Extra arguments go to the proxy, e.g. `minio-up.sh -p50 30ms -p99 150ms -mbps 40`.
# Prints the environment to export. Stop with scripts/bench/minio-down.sh.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
tools="$root/target/bench-tools"
name=spock-bench-minio
volume=spock-bench-minio-data
bucket=spock-bench
user=spockbench
pass=spockbench-secret
mkdir -p "$tools"

mode="${MINIO_MODE:-$(command -v minio >/dev/null && echo native || echo docker)}"
if [ "$mode" = native ]; then
  docker rm -f "$name" >/dev/null 2>&1 || true
  if ! curl -fsS http://127.0.0.1:19000/minio/health/ready >/dev/null 2>&1; then
    mkdir -p "$root/target/minio-data"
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
if [ ! -x "$tools/delay-proxy" ] || [ "$root/scripts/bench/delay-proxy.go" -nt "$tools/delay-proxy" ]; then
  case "$(uname -s)-$(uname -m)" in
    Darwin-arm64) goos=darwin; goarch=arm64 ;;
    Darwin-x86_64) goos=darwin; goarch=amd64 ;;
    Linux-aarch64) goos=linux; goarch=arm64 ;;
    *) goos=linux; goarch=amd64 ;;
  esac
  docker run --rm -v "$root/scripts/bench":/src:ro -v "$tools":/out \
    -e GOOS=$goos -e GOARCH=$goarch -e CGO_ENABLED=0 -e GOFLAGS=-buildvcs=false \
    -e GOCACHE=/tmp/gocache -w /src golang:1.23-alpine \
    go build -o /out/delay-proxy /src/delay-proxy.go
fi

if [ -f "$tools/proxy.pid" ] && kill -0 "$(cat "$tools/proxy.pid")" 2>/dev/null; then
  kill -INT "$(cat "$tools/proxy.pid")" || true
  sleep 1
fi
nohup "$tools/delay-proxy" -listen 127.0.0.1:19035 -upstream http://127.0.0.1:19000 "$@" \
  >"$tools/proxy.log" 2>&1 &
echo $! >"$tools/proxy.pid"
sleep 1
kill -0 "$(cat "$tools/proxy.pid")" || { cat "$tools/proxy.log"; exit 1; }

cat <<ENV
# MinIO ($mode) is up; proxy log: $tools/proxy.log; proxy settings: ${*:-defaults (p50 25ms, p99 100ms, 80 MiB/s)}
export AWS_ACCESS_KEY_ID=$user
export AWS_SECRET_ACCESS_KEY=$pass
export AWS_REGION=us-east-1
export AWS_EC2_METADATA_DISABLED=true
export SPOCK_S3_ENDPOINT=http://127.0.0.1:19035
# direct MinIO (no emulation): SPOCK_S3_ENDPOINT=http://127.0.0.1:19000
# root URL for livebench: s3://$bucket/<prefix>
ENV
