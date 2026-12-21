#!/usr/bin/env bash
# Stops the proxy (printing its latency summary to target/bench-tools/proxy.log) and MinIO.
# Pass --purge to delete the data volume as well.
set -euo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
tools="$root/target/bench-tools"
if [ -f "$tools/proxy.pid" ]; then
  pid="$(cat "$tools/proxy.pid")"
  if kill -0 "$pid" 2>/dev/null; then
    kill -INT "$pid" || true
    sleep 1
  fi
  rm -f "$tools/proxy.pid"
  tail -n 1 "$tools/proxy.log" || true
fi
if [ -f "$tools/minio.pid" ]; then
  kill "$(cat "$tools/minio.pid")" 2>/dev/null || true
  rm -f "$tools/minio.pid"
fi
docker rm -f spock-bench-minio >/dev/null 2>&1 || true
if [ "${1:-}" = "--purge" ]; then
  docker volume rm spock-bench-minio-data >/dev/null 2>&1 || true
  rm -rf "$root/target/minio-data"
fi
