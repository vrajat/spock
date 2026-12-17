#!/usr/bin/env bash
# test-resume-local.sh: the kill test of the EC2 runner, in local mode (no AWS).
#
# Runs box-run.sh with SPOCK_BENCH_SYNC=dir:... on a 2,000-doc fixture, once uninterrupted and
# once killed hard (kill -9 of the whole process group) while a mid phase runs, then restarted
# with the same run id. Asserts that both runs end with all 11 phase files, that the phases
# finished before the kill were skipped and their files are byte-identical, and that the
# interrupted phase completed.
#
# Environment:
#   SPOCK_BENCH_BIN   prebuilt spock-bench (default: build it into $SPOCK_TEST_TARGET)
#   SPOCK_TEST_TARGET cargo target dir for that build (default <repo>/target)
#   SPOCK_KILL_AT     phase whose start triggers the kill (default change-10)
#   KEEP              1 to keep the temp dir
set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$SELF_DIR/../.." && pwd)"
KILL_AT="${SPOCK_KILL_AT:-change-10}"
PHASES="load change-1 change-10 merge cold warm get segments parity race storage"

fail() { echo "FAIL: $*" >&2; exit 1; }

if [ -z "${SPOCK_BENCH_BIN:-}" ]; then
  export CARGO_TARGET_DIR="${SPOCK_TEST_TARGET:-$REPO/target}"
  (cd "$REPO" && cargo build --release --features bench --bin spock-bench)
  SPOCK_BENCH_BIN="$CARGO_TARGET_DIR/release/spock-bench"
fi
[ -x "$SPOCK_BENCH_BIN" ] || fail "no binary at $SPOCK_BENCH_BIN"
export SPOCK_BENCH_BIN

T="$(mktemp -d "${TMPDIR:-/tmp}/spock-resume.XXXXXX")"
trap '[ "${KEEP:-0}" = 1 ] || rm -rf "${T:?}"' EXIT
echo "temp dir $T"

"$SPOCK_BENCH_BIN" fixture --out "$T/incoming" --docs 2000

export SPOCK_RUN=r1 SPOCK_DATASET=smoke SPOCK_PHASES=all SPOCK_INCOMING="$T/incoming"
export SPOCK_BENCH_ARGS="--cold-samples 3 --warm-iterations 1 --get-samples 3 --segment-counts 1,2 --segment-samples 2 --parity-queries 10 --race-loads 3 --race-merge-every 2 --race-readers 2 --race-seed-docs 100 --heap-mib 64"

# env_for NAME: a fresh sync dir and work dir.
env_for() {
  export SPOCK_BENCH_SYNC="dir:$T/$1/sync" SPOCK_WORK="$T/$1/work" SPOCK_BENCH_ROOT="file://$T/$1/sroot"
  mkdir -p "$T/$1" "$T/$1/sroot"
}

files_of() { for f in "$1"/*.json; do basename "$f"; done | sort | tr '\n' ' '; }
# shellcheck disable=SC2086
EXPECT="$(printf '%s.json\n' $PHASES | sort | tr '\n' ' ')"

echo "== uninterrupted run"
START=$(date +%s)
env_for clean
bash "$SELF_DIR/box-run.sh" > "$T/clean.log" 2>&1 || { cat "$T/clean.log"; fail "uninterrupted run failed"; }
[ "$(files_of "$T/clean/sync/results/r1")" = "$EXPECT" ] || fail "uninterrupted run: wrong file set: $(files_of "$T/clean/sync/results/r1")"
echo "ok: all 11 phase files after $(( $(date +%s) - START ))s"

echo "== killed run (kill -9 at the start of $KILL_AT)"
attempt=0
while true; do
  attempt=$((attempt + 1))
  [ "$attempt" -le 4 ] || fail "could not kill inside $KILL_AT after 4 attempts"
  rm -rf "${T:?}/kill"
  env_for kill
  RES="$T/kill/sync/results/r1"
  # A new session: the pid is the process group id, so kill -9 -pid reaches spock-bench too.
  python3 -c 'import os,sys; os.setsid(); os.execvp("bash", ["bash", sys.argv[1]])' "$SELF_DIR/box-run.sh" > "$T/kill1.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 6000); do
    grep -q "run $KILL_AT\$" "$T/kill1.log" 2>/dev/null && break
    kill -0 "$PID" 2>/dev/null || break
    sleep 0.02
  done
  kill -9 -- "-$PID" 2>/dev/null || true
  wait "$PID" 2>/dev/null || true
  if [ ! -e "$RES/$KILL_AT.json" ] && [ -e "$RES/load.json" ]; then break; fi
  echo "retry: the kill landed outside $KILL_AT"
done
BEFORE="$(files_of "$RES")"
echo "after the kill: $BEFORE"
[ "$BEFORE" != "$EXPECT" ] || fail "nothing left to resume"
SUMS="$(cd "$RES" && cksum ./*.json)"

echo "== restart with the same run id"
export SPOCK_WORK="$T/kill/work2"   # new box: local disk lost
bash "$SELF_DIR/box-run.sh" > "$T/kill2.log" 2>&1 || { cat "$T/kill2.log"; fail "restart failed"; }
[ "$(files_of "$RES")" = "$EXPECT" ] || fail "restart: wrong file set: $(files_of "$RES")"
for f in $BEFORE; do
  p="${f%.json}"
  grep -q "skip $p (phase file exists)" "$T/kill2.log" || fail "phase $p was not skipped"
  [ "$(cd "$RES" && cksum "./$f")" = "$(printf '%s\n' "$SUMS" | grep " ./$f\$")" ] || fail "$f changed"
done
grep -q "run $KILL_AT\$" "$T/kill2.log" || fail "interrupted phase $KILL_AT did not run again"
[ -s "$RES/$KILL_AT.json" ] || fail "interrupted phase $KILL_AT has no file"
[ "$(files_of "$RES")" = "$(files_of "$T/clean/sync/results/r1")" ] || fail "file sets differ between the two runs"
[ -z "$(find "$RES" -name '*tmp*')" ] || fail "partial files left in the sync dir"

echo "PASS: killed during $KILL_AT, skipped [$BEFORE], finished all 11 phases"
