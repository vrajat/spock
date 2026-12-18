#!/usr/bin/env bash
# test-resume-local.sh: the kill test of the EC2 runner, in local mode (no AWS).
#
# Runs box-run.sh with SPOCK_BENCH_SYNC=dir:... on a 2,000-doc dataset, once uninterrupted and
# once killed hard (kill -9 of the whole process group) while a mid phase runs, then restarted
# with the same run id. Asserts that both runs end with all 11 phase files, that the phases
# finished before the kill were skipped and their files are byte-identical, and that the
# interrupted phase completed.
#
# The dataset is not staged, so box-run.sh takes the fetch-and-convert path: the raw file is a
# generated luceneutil-style lines file in a downloads dir (SPOCK_DOWNLOADS, no curl), and the
# sources file is a test one written here (the hashes of a reference run of the converter). Two
# query files are produced, so the run also checks that the dataset's query file is passed with
# --queries. A wrong output hash and a wrong download hash must fail the run, staging nothing.
#
# Environment:
#   SPOCK_BENCH_BIN   prebuilt spock-bench (default: build it into $SPOCK_TEST_TARGET)
#   SPOCK_TEST_TARGET cargo target dir for that build (default <repo>/target)
#   SPOCK_TEST_DATA_TARGET  cargo target dir of the spock-data build (default <repo>/tools/datasets/target)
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

# A deterministic luceneutil-style lines file: 2,000 docs plus 220 for the tail.
RAW="$T/raw"
mkdir -p "$RAW"
cat > "$T/gen.py" <<'PY'
import sys
M = 2**64 - 1
def mix(x):
    x = (x + 0x9E3779B97F4A7C15) & M
    x = ((x ^ (x >> 30)) * 0xBF58476D1CE4E5B9) & M
    x = ((x ^ (x >> 27)) * 0x94D049BB133111EB) & M
    return x ^ (x >> 31)
def word(s):
    n = (mix(s) % 20) * (mix(s ^ 77) % 15) % 300
    return "tok" + chr(97 + n // 26) + chr(97 + n % 26)
out = ["FIELDS_HEADER_INDICATOR###\tdoctitle\tdocdate\tbody\tRandomLabel"]
for i in range(2220):
    sents = [" ".join(word(i * 1000 + j * 10 + k) for k in range(7)).capitalize() + "." for j in range(8)]
    out.append("Title %d\t01-JAN-2012 00:00:00.000\t %s\tlabel%d" % (i, " ".join(sents), i % 7))
open(sys.argv[1], "w").write("\n".join(out) + "\n")
PY
python3 "$T/gen.py" "$RAW/smoke-lines.txt"
cp "$REPO/tools/datasets/samples/sbg-queries.txt" "$RAW/sbg-queries.txt"

# The converter, built the way box-run.sh builds it; a reference run gives the expected hashes.
export SPOCK_DATA_TARGET="${SPOCK_TEST_DATA_TARGET:-$REPO/tools/datasets/target}"
(cd "$REPO" && CARGO_TARGET_DIR="$SPOCK_DATA_TARGET" cargo build --release --locked --manifest-path tools/datasets/Cargo.toml)
CONV="$SPOCK_DATA_TARGET/release/spock-data"
[ -x "$CONV" ] || fail "no converter at $CONV"
CMDS="wiki --lines {DL}/smoke-lines.txt --docs 2000 --name smoke
changes --base smoke --pct 1
changes --base smoke --pct 10
term-bands --corpus smoke --name lq-smoke
sbg-queries {DL}/sbg-queries.txt"
OUTS="batches/smoke/load.jsonl.gz batches/smoke/change-1.jsonl.gz batches/smoke/change-10.jsonl.gz batches/smoke/tail.jsonl.gz queries/lq-smoke.jsonl queries/sbg.jsonl"
sha() { if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi; }
size() { stat -c %s "$1" 2>/dev/null || stat -f %z "$1"; }
mkdir -p "$T/ref"
while IFS= read -r c; do
  # shellcheck disable=SC2086
  SPOCK_DATA="$T/ref" "$CONV" ${c//\{DL\}/$RAW} > /dev/null
done <<< "$CMDS"

# sources_file OUT [BAD]: the test sources file; BAD is "out" or "src" to break one hash.
sources_file() {
  local f rel
  {
    for f in smoke-lines.txt sbg-queries.txt; do
      printf 'src\t%s\t%s\t%s\thttp://127.0.0.1:9/unused/%s\n' "$f" "$(size "$RAW/$f")" "$(sha "$RAW/$f")" "$f"
    done
    printf 'use\tsmoke\tsmoke-lines.txt\nuse\tsmoke\tsbg-queries.txt\n'
    while IFS= read -r c; do printf 'cmd\tsmoke\t%s\n' "$c"; done <<< "$CMDS"
    printf 'bench-queries\tsmoke\tlq-smoke.jsonl\n'
    for rel in $OUTS; do printf 'out\tsmoke\t%s\t%s\n' "$rel" "$(sha "$T/ref/$rel")"; done
  } > "$1"
  if [ "${2:-}" = out ]; then
    sed -i.bak 's/^\(out\tsmoke\tbatches\/smoke\/tail.jsonl.gz\t\)./\10/' "$1"
  elif [ "${2:-}" = src ]; then
    sed -i.bak 's/^\(src\tsbg-queries.txt\t[0-9]*\t\)./\10/' "$1"
  fi
  rm -f "$1.bak"
}
sources_file "$T/sources.tsv"

export SPOCK_RUN=r1 SPOCK_DATASET=smoke SPOCK_PHASES=all SPOCK_SOURCES="$T/sources.tsv" SPOCK_DOWNLOADS="$RAW"
export SPOCK_BENCH_ARGS="--cold-samples 3 --warm-iterations 1 --get-samples 3 --segment-counts 1,2 --segment-samples 2 --parity-queries 10 --race-loads 3 --race-merge-every 2 --race-readers 2 --race-seed-docs 100 --heap-mib 64"

echo "== a wrong hash fails before anything is staged"
for bad in out src; do
  sources_file "$T/bad-$bad.tsv" "$bad"
  rm -rf "${T:?}/bad"; mkdir -p "$T/bad"
  if SPOCK_SOURCES="$T/bad-$bad.tsv" SPOCK_PHASES=load SPOCK_BENCH_SYNC="dir:$T/bad/sync" SPOCK_WORK="$T/bad/work" \
      SPOCK_BENCH_ROOT="file://$T/bad/sroot" bash "$SELF_DIR/box-run.sh" > "$T/bad-$bad.log" 2>&1; then
    fail "a wrong $bad hash did not fail the run"
  fi
  grep -q "sha256" "$T/bad-$bad.log" || { cat "$T/bad-$bad.log"; fail "no sha256 error for a wrong $bad hash"; }
  [ ! -e "$T/bad/sync/data/smoke/_STAGED" ] || fail "dataset staged despite a wrong $bad hash"
done
echo "ok: wrong output and download hashes are rejected"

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
grep -q "dataset smoke is not staged: fetching and converting" "$T/clean.log" || fail "the uninterrupted run did not fetch and convert"
grep -q "query file: queries/lq-smoke.jsonl" "$T/clean.log" || fail "the dataset's query file was not selected"
for rel in $OUTS; do
  [ "$(sha "$T/clean/sync/data/smoke/$rel")" = "$(sha "$T/ref/$rel")" ] || fail "staged $rel differs from the reference"
done
[ ! -e "$T/clean/sync/data/smoke/queries/skipped.json" ] || fail "skipped.json was staged"
[ -f "$RAW/smoke-lines.txt" ] || fail "SPOCK_DOWNLOADS file was removed"
[ "$(files_of "$T/clean/sync/results/r1")" = "$EXPECT" ] || fail "uninterrupted run: wrong file set: $(files_of "$T/clean/sync/results/r1")"
echo "ok: all 11 phase files after $(( $(date +%s) - START ))s"

echo "== a staged prefix is checked against the sources file"
sources_file "$T/stale.tsv" out
env_for clean
if SPOCK_SOURCES="$T/stale.tsv" SPOCK_PHASES=load bash "$SELF_DIR/box-run.sh" > "$T/stale.log" 2>&1; then
  fail "a staged prefix with other hashes was accepted"
fi
grep -q "was staged with other hashes" "$T/stale.log" || { cat "$T/stale.log"; fail "no staged-hashes error"; }
echo "ok: a prefix staged with other hashes is rejected"

echo "== S3 mode passes --warm-disk-cache and --queries (stub aws and spock-bench)"
mkdir -p "$T/s3/bin" "$T/s3/remote"
cat > "$T/s3/bin/aws" <<'AWS'
#!/usr/bin/env bash
# Minimal aws stub: s3 ls / s3 cp over a local dir; s3://stub/ maps to $STUB_REMOTE/.
shift  # s3
cmd="$1"; shift
args=()
while [ $# -gt 0 ]; do
  case "$1" in --only-show-errors|--recursive) ;; --exclude) shift ;; *) args+=("$1") ;; esac
  shift
done
m() { case "$1" in s3://stub/*) echo "$STUB_REMOTE/${1#s3://stub/}" ;; *) echo "$1" ;; esac; }
case "$cmd" in
  ls) [ -e "$(m "${args[0]}")" ] ;;
  cp)
    src="$(m "${args[0]}")"; dst="$(m "${args[1]}")"
    if [ "$dst" = - ]; then cat "$src"; exit 0; fi
    if [ -d "$src" ]; then mkdir -p "$dst"; cp -R "$src/." "$dst/"; else mkdir -p "$(dirname "$dst")"; cp "$src" "$dst"; fi ;;
esac
AWS
cat > "$T/s3/bin/stub-bench" <<'BENCH'
#!/usr/bin/env bash
echo "$*" >> "$STUB_ARGS"
out=""; run=""; phases=""
while [ $# -gt 0 ]; do
  case "$1" in --out) out="$2" ;; --run) run="$2" ;; --phases) phases="$2" ;; esac
  shift
done
mkdir -p "$out/$run"; echo '{}' > "$out/$run/$phases.json"
BENCH
printf '#!/bin/sh\nexit 1\n' > "$T/s3/bin/mountpoint"; printf '#!/bin/sh\nexit 0\n' > "$T/s3/bin/lsblk"
chmod +x "$T/s3/bin/mountpoint" "$T/s3/bin/lsblk" "$T/s3/bin/aws" "$T/s3/bin/stub-bench"
cp -R "$T/clean/sync/data" "$T/s3/remote/data"
STUB_REMOTE="$T/s3/remote" STUB_ARGS="$T/s3/args.log" PATH="$T/s3/bin:$PATH" SPOCK_BENCH_SYNC=s3 \
  SPOCK_S3_BASE=s3://stub SPOCK_BENCH_BIN="$T/s3/bin/stub-bench" SPOCK_WORK="$T/s3/work" \
  SPOCK_BENCH_ROOT="file://$T/s3/sroot" SPOCK_PHASES=warm SPOCK_RUN=s3r \
  bash "$SELF_DIR/box-run.sh" > "$T/s3.log" 2>&1 || { cat "$T/s3.log"; fail "S3 mode stub run failed"; }
grep -q -- "--warm-disk-cache $T/s3/work/warm-cache" "$T/s3/args.log" || { cat "$T/s3/args.log"; fail "S3 mode lost --warm-disk-cache"; }
grep -q -- "--queries $T/s3/work/data/queries/lq-smoke.jsonl" "$T/s3/args.log" || fail "S3 mode lost --queries"
echo "ok: both flags reach spock-bench in S3 mode"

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
