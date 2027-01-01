#!/usr/bin/env bash
# box-run.sh: build spock-bench and run its phases one at a time, syncing each phase file
# after it finishes. Runs on the EC2 box (uses the instance role), or locally with
# SPOCK_BENCH_SYNC=dir:/path (no AWS, no installs). Safe to re-run with the same run id: it
# pulls the phase files that exist, skips those phases, and continues.
#
# Usage: box-run.sh [--check-data]
#   --check-data   exit 0 if the dataset(s) are staged in the sync target, 10 if not; run nothing else.
#
# A dataset that is not staged yet is fetched and converted on the box (never copied from the
# laptop): the raw files are downloaded from their public URLs, converted by tools/datasets
# (spock-data) with the commands in scripts/bench/datasets.tsv, every output is checked against
# the sha256 in that file, and the outputs are staged in the sync target for later boxes.
#
# Environment:
#   SPOCK_RUN              run id (required)
#   SPOCK_DATASET          dataset name(s), comma or space separated (required). With more than
#                          one dataset the run id of each is "<run>-<dataset>".
#   SPOCK_PHASES           comma list of phases or "all" (default all): load, change-1, change-10,
#                          merge, cold, warm, get, segments, parity, race, storage, scale, inflight
#   SPOCK_BENCH_SYNC       "s3" (default) or "dir:/path" (local mode: sync target is that dir)
#   SPOCK_S3_BASE          S3 base (default: the bench bucket prefix, DEFAULT_S3_BASE below);
#                          layout below it: data/<dataset>/, results/<run>/, bench/<run>/, p2-1-test/<run>/
#   SPOCK_REGION           AWS region for the box (default ap-south-1; exported as AWS_REGION)
#   SPOCK_BENCH_ROOT       bench root URL (default: S3 mode <base>/bench/<run>, local mode file://<work>/root/<run>)
#   SPOCK_WORK             work dir (default ~/spock-work): data/, out/, root/, target/
#   SPOCK_SRC              source tree to build (default: the repo this script is in)
#   SPOCK_SOURCES          sources file (default scripts/bench/datasets.tsv in SPOCK_SRC): downloads
#                          (URL, size, sha256), converter commands, sha256 of every output
#   SPOCK_DOWNLOADS        dir that already holds the raw files named in the sources file; skips curl
#                          and keeps the files (the local test uses it). Default: download into
#                          $SPOCK_WORK/downloads, deleted after the dataset is staged
#   SPOCK_DATA_BIN         prebuilt spock-data converter; skips its build
#   SPOCK_DATA_TARGET      cargo target dir of the converter build (default $SPOCK_WORK/target-data)
#   SPOCK_BENCH_BIN        prebuilt spock-bench binary; skips install and build
#   SPOCK_BENCH_ARGS       extra arguments for every spock-bench call (sizing knobs); --queries <file>
#                          here overrides the dataset's query file from the sources file. In S3 mode
#                          "--warm-cache-dir $SPOCK_WORK/warm-cache" is added too (emptied before the
#                          warm and segments phases); a --warm-cache-dir of your own replaces it
#   SPOCK_INSTALL_DEPS     1 to install the aws cli, rustup, gcc, pkg-config when missing (default 1 in S3 mode, 0 in local mode)
#   SPOCK_RUN_S3_TESTS     1 to run tests/s3.rs once per run against <base>/p2-1-test/<run>/ (S3 mode only)
#   SPOCK_NAMESPACE        bench namespace (default bench)
set -euo pipefail

# The only place the bench bucket prefix appears.
DEFAULT_S3_BASE="s3://hevo-iceberg-test/slatesearch/spock"

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${SPOCK_RUN:?SPOCK_RUN is required}"
: "${SPOCK_DATASET:?SPOCK_DATASET is required}"
SPOCK_PHASES="${SPOCK_PHASES:-all}"
SPOCK_BENCH_SYNC="${SPOCK_BENCH_SYNC:-s3}"
SPOCK_S3_BASE="${SPOCK_S3_BASE:-$DEFAULT_S3_BASE}"
SPOCK_S3_BASE="${SPOCK_S3_BASE%/}"
SPOCK_REGION="${SPOCK_REGION:-ap-south-1}"
SPOCK_WORK="${SPOCK_WORK:-$HOME/spock-work}"
SPOCK_SRC="${SPOCK_SRC:-$(cd "$SELF_DIR/../.." && pwd)}"
SPOCK_SOURCES="${SPOCK_SOURCES:-$SPOCK_SRC/scripts/bench/datasets.tsv}"
SPOCK_DATA_TARGET="${SPOCK_DATA_TARGET:-$SPOCK_WORK/target-data}"
SPOCK_BENCH_ARGS="${SPOCK_BENCH_ARGS:-}"
SPOCK_RUN_S3_TESTS="${SPOCK_RUN_S3_TESTS:-0}"
SPOCK_NAMESPACE="${SPOCK_NAMESPACE:-bench}"
export AWS_REGION="$SPOCK_REGION" AWS_DEFAULT_REGION="$SPOCK_REGION"

ALL_PHASES="load change-1 change-10 merge cold warm get segments parity race storage scale inflight"

log() { printf '[box-run %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { log "error: $*" >&2; exit 1; }

MODE=s3
SYNC_DIR=""
case "$SPOCK_BENCH_SYNC" in
  s3) ;;
  dir:*)
    MODE=local
    SYNC_DIR="${SPOCK_BENCH_SYNC#dir:}"
    [ -n "$SYNC_DIR" ] || die "empty dir in SPOCK_BENCH_SYNC"
    ;;
  *) die "SPOCK_BENCH_SYNC must be s3 or dir:/path" ;;
esac
if [ "$MODE" = s3 ]; then
  SPOCK_INSTALL_DEPS="${SPOCK_INSTALL_DEPS:-1}"
else
  SPOCK_INSTALL_DEPS="${SPOCK_INSTALL_DEPS:-0}"
fi

# ---- sync target: the same operations on S3 (instance role) and on a local dir ----

# sync_exists REL: does the object or file exist in the sync target?
sync_exists() {
  if [ "$MODE" = s3 ]; then
    aws s3 ls "$SPOCK_S3_BASE/$1" >/dev/null 2>&1
  else
    [ -e "$SYNC_DIR/$1" ]
  fi
}

# sync_put FILE REL: copy a file to the sync target (atomic in local mode).
sync_put() {
  if [ "$MODE" = s3 ]; then
    aws s3 cp --only-show-errors "$1" "$SPOCK_S3_BASE/$2"
  else
    mkdir -p "$(dirname "$SYNC_DIR/$2")"
    if [ -e "$SYNC_DIR/$2" ] && cmp -s "$1" "$SYNC_DIR/$2"; then return 0; fi
    cp "$1" "$SYNC_DIR/$2.tmp.$$"
    mv "$SYNC_DIR/$2.tmp.$$" "$SYNC_DIR/$2"
  fi
}

# sync_put_dir DIR REL: copy a directory tree to the sync target.
sync_put_dir() {
  if [ "$MODE" = s3 ]; then
    aws s3 cp --only-show-errors --recursive "$1" "$SPOCK_S3_BASE/$2"
  else
    mkdir -p "$SYNC_DIR/$2"
    cp -R "$1/." "$SYNC_DIR/$2/"
  fi
}

# sync_get_dir REL DIR: copy the files of a prefix or dir from the sync target (partial files excluded).
sync_get_dir() {
  mkdir -p "$2"
  if [ "$MODE" = s3 ]; then
    aws s3 cp --only-show-errors --recursive --exclude '*.tmp' "$SPOCK_S3_BASE/$1" "$2"
  elif [ -d "$SYNC_DIR/$1" ]; then
    find "$SYNC_DIR/$1" -maxdepth 1 -type f ! -name '*.tmp*' -exec cp {} "$2/" \;
  fi
}

# fsync_file FILE: flush a file to disk before it is uploaded.
fsync_file() {
  sync -f "$1" 2>/dev/null \
    || python3 -c 'import os,sys; fd=os.open(sys.argv[1], os.O_RDONLY); os.fsync(fd); os.close(fd)' "$1" 2>/dev/null \
    || sync
}

# ---- datasets ----

DATASETS=$(printf '%s' "$SPOCK_DATASET" | tr ',' ' ')

staged_marker() { echo "data/$1/_STAGED"; }

check_data() {
  local d rc=0
  for d in $DATASETS; do
    sync_exists "$(staged_marker "$d")" || rc=10
  done
  return "$rc"
}

# fsize FILE: size in bytes (GNU or BSD stat).
fsize() { stat -c %s "$1" 2>/dev/null || stat -f %z "$1" 2>/dev/null; }

# sha256_of FILE
sha256_of() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1" | awk '{print $1}'; else shasum -a 256 "$1" | awk '{print $1}'; fi
}

# source_rows KIND KEY: the fields after KEY of the rows of the sources file with that kind and key,
# tab-separated, one row per line.
source_rows() {
  [ -r "$SPOCK_SOURCES" ] || die "sources file $SPOCK_SOURCES not found"
  awk -F'\t' -v k="$1" -v key="$2" '$1 == k && $2 == key { o = $3; for (i = 4; i <= NF; i++) o = o "\t" $i; print o }' "$SPOCK_SOURCES"
}

# fetch_download FILE DIR: FILE of the sources file in DIR, with its size and sha256 checked.
# Resumable (curl -C -); a verified file is not hashed again.
fetch_download() {
  local f="$1" dir="$2" size sha url p have
  # A bad file must not survive on a box: a rerun would skip curl and fail the same way.
  bad() { [ -n "${SPOCK_DOWNLOADS:-}" ] || rm -f "$p" "$p.verified"; die "$@"; }
  IFS=$'\t' read -r size sha url < <(source_rows src "$f")
  [ -n "${url:-}" ] || die "no src row for $f in $SPOCK_SOURCES"
  p="$dir/$f"
  if [ -n "${SPOCK_DOWNLOADS:-}" ]; then
    [ -f "$p" ] || die "SPOCK_DOWNLOADS: $p not found"
  else
    mkdir -p "$dir"
    if [ ! -f "$p" ]; then
      have="$(fsize "$p.part" || echo 0)"
      [ "${have:-0}" -le "$size" ] || { rm -f "$p.part"; have=0; }
      if [ "$have" != "$size" ]; then
        log "downloading $f ($size bytes; $have already here)"
        curl -fL -C - --retry 5 --retry-delay 10 --retry-all-errors --connect-timeout 30 -o "$p.part" "$url" \
          || die "download of $url failed"
      fi
      mv "$p.part" "$p"
    fi
  fi
  [ "$(fsize "$p")" = "$size" ] || bad "$p: size $(fsize "$p"), expected $size"
  if [ -n "${SPOCK_DOWNLOADS:-}" ] || [ ! -e "$p.verified" ]; then
    log "checking sha256 of $f"
    have="$(sha256_of "$p")"
    [ "$have" = "$sha" ] || bad "$p: sha256 $have, expected $sha (the source file changed or the download is corrupt)"
    [ -n "${SPOCK_DOWNLOADS:-}" ] || : > "$p.verified"
  fi
}

# build_converter: DBIN is the spock-data binary (tools/datasets, release, its own target dir).
build_converter() {
  if [ -n "${SPOCK_DATA_BIN:-}" ]; then
    DBIN="$SPOCK_DATA_BIN"
    [ -x "$DBIN" ] || die "SPOCK_DATA_BIN $DBIN is not executable"
    return 0
  fi
  install_deps
  source_cargo_env
  log "building spock-data (tools/datasets, release)"
  (cd "$SPOCK_SRC" && env CARGO_TARGET_DIR="$SPOCK_DATA_TARGET" \
    cargo build --release --locked --manifest-path tools/datasets/Cargo.toml)
  DBIN="$SPOCK_DATA_TARGET/release/spock-data"
}

# fetch_convert DATASET: download the raw files, convert them, check every output against the
# sources file, stage the outputs in the sync target (marker last), and leave them in the data dir.
fetch_convert() {
  local d="$1" data="$SPOCK_WORK/data" dl conv f rel sha got args
  local -a argv
  [ -n "$(source_rows use "$d")" ] || die "dataset $d is not staged and has no entry in $SPOCK_SOURCES"
  dl="${SPOCK_DOWNLOADS:-$SPOCK_WORK/downloads}"
  log "dataset $d is not staged: fetching and converting it here"
  while IFS= read -r f; do fetch_download "$f" "$dl"; done < <(source_rows use "$d")
  build_converter
  conv="$SPOCK_WORK/convert/$d"
  rm -rf "${conv:?}"; mkdir -p "$conv"
  while IFS= read -r args; do
    argv=(); read -ra argv <<< "${args//\{DL\}/$dl}"
    log "spock-data ${argv[*]}"
    SPOCK_DATA="$conv" "$DBIN" "${argv[@]}" || die "spock-data ${argv[*]} failed"
  done < <(source_rows cmd "$d")
  while IFS=$'\t' read -r rel sha; do
    [ -f "$conv/$rel" ] || die "converter did not write $rel"
    got="$(sha256_of "$conv/$rel")"
    [ "$got" = "$sha" ] || die "$rel: sha256 $got, expected $sha (see $SPOCK_SOURCES)"
    log "verified $rel"
  done < <(source_rows out "$d")
  while IFS=$'\t' read -r rel sha; do
    fsync_file "$conv/$rel"
    sync_put "$conv/$rel" "data/$d/$rel"
  done < <(source_rows out "$d")
  source_rows out "$d" > "$SPOCK_WORK/_STAGED"
  sync_put "$SPOCK_WORK/_STAGED" "$(staged_marker "$d")"
  log "dataset $d staged in the sync target"
  mkdir -p "$data"
  while IFS=$'\t' read -r rel sha; do
    mkdir -p "$data/$(dirname "$rel")"
    mv "$conv/$rel" "$data/$rel"
  done < <(source_rows out "$d")
  : > "$data/.staged-$d"
  rm -rf "${conv:?}"
  if [ -z "${SPOCK_DOWNLOADS:-}" ]; then
    while IFS= read -r f; do rm -f "$dl/$f" "$dl/$f.part" "$dl/$f.verified"; done < <(source_rows use "$d")
  fi
}

# check_staged_rows DATASET: the staged prefix must have been staged with the hashes of the
# sources file in use (the marker holds its out rows).
check_staged_rows() {
  local d="$1" want have
  want="$(source_rows out "$d")"
  [ -n "$want" ] || return 0
  if [ "$MODE" = s3 ]; then
    have="$(aws s3 cp --only-show-errors "$SPOCK_S3_BASE/$(staged_marker "$d")" - || true)"
  else
    have="$(cat "$SYNC_DIR/$(staged_marker "$d")")"
  fi
  [ "$have" = "$want" ] || die "data/$d in the sync target was staged with other hashes than $SPOCK_SOURCES; delete that prefix to restage"
}

# stage_data DATASET: fetch and convert the dataset if it is not staged yet, then have it on disk.
stage_data() {
  local d="$1" data="$SPOCK_WORK/data" f
  mkdir -p "$data"
  if ! sync_exists "$(staged_marker "$d")"; then
    fetch_convert "$d"
  else
    check_staged_rows "$d"
  fi
  if [ -d "$data/batches/$d" ] && [ -e "$data/.staged-$d" ]; then
    log "dataset $d already on disk"
  else
    log "pulling dataset $d"
    if [ "$MODE" = s3 ]; then
      aws s3 cp --only-show-errors --recursive --exclude '_STAGED' "$SPOCK_S3_BASE/data/$d/" "$data/"
    else
      while IFS= read -r -d '' f; do
        mkdir -p "$data/$(dirname "$f")"
        cp "$SYNC_DIR/data/$d/$f" "$data/$f"
      done < <(cd "$SYNC_DIR/data/$d" && find . -type f ! -name _STAGED -print0)
    fi
    : > "$data/.staged-$d"
  fi
}

# ---- toolchain and build ----

source_cargo_env() {
  if [ -r "$HOME/.cargo/env" ]; then
    # shellcheck disable=SC1091
    . "$HOME/.cargo/env"
  fi
}

install_deps() {
  [ "$SPOCK_INSTALL_DEPS" = 1 ] || return 0
  if ! command -v cc >/dev/null 2>&1 || ! command -v pkg-config >/dev/null 2>&1; then
    log "installing build dependencies"
    if command -v apt-get >/dev/null 2>&1; then
      sudo apt-get update -y && sudo apt-get install -y build-essential pkg-config git tmux
    elif command -v dnf >/dev/null 2>&1; then
      sudo dnf install -y gcc gcc-c++ make pkgconfig git tmux
    else
      die "no apt-get or dnf: install gcc and pkg-config by hand"
    fi
  fi
  command -v cargo >/dev/null 2>&1 || source_cargo_env
  if ! command -v cargo >/dev/null 2>&1; then
    log "installing rustup"
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
    source_cargo_env
  fi
}

build() {
  if [ -n "${SPOCK_BENCH_BIN:-}" ]; then
    BIN="$SPOCK_BENCH_BIN"
    [ -x "$BIN" ] || die "SPOCK_BENCH_BIN $BIN is not executable"
    return 0
  fi
  install_deps
  source_cargo_env
  if [ -z "${SPOCK_GIT_COMMIT:-}" ] && [ -r "$SPOCK_SRC/COMMIT" ]; then
    SPOCK_GIT_COMMIT="$(cat "$SPOCK_SRC/COMMIT")"
    export SPOCK_GIT_COMMIT
  fi
  export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$SPOCK_WORK/target}"
  log "building spock-bench (release, feature bench)"
  (cd "$SPOCK_SRC" && cargo build --release --features bench --bin spock-bench)
  BIN="$CARGO_TARGET_DIR/release/spock-bench"
}

# ---- one dataset ----

phase_list() {
  if [ "$SPOCK_PHASES" = all ]; then echo "$ALL_PHASES"; else printf '%s' "$SPOCK_PHASES" | tr ',' ' '; fi
}

run_dataset() {
  local d="$1" run out root phase file n qf qargs=() warm=""
  run="$SPOCK_RUN"
  read -ra n <<< "$DATASETS"
  [ "${#n[@]}" = 1 ] || run="$SPOCK_RUN-$d"
  out="$SPOCK_WORK/out"
  if [ -n "${SPOCK_BENCH_ROOT:-}" ]; then
    root="${SPOCK_BENCH_ROOT%/}"
  elif [ "$MODE" = s3 ]; then
    root="$SPOCK_S3_BASE/bench/$run"
  else
    root="file://$SPOCK_WORK/root/$run"
    mkdir -p "$SPOCK_WORK/root/$run"
  fi
  local fresh=0
  if [ "$MODE" = s3 ] && [ "${root#file://}" != "$root" ] && [ ! -e "${root#file://}" ]; then fresh=1; mkdir -p "${root#file://}"; fi
  mkdir -p "$out/$run"
  stage_data "$d"
  # queries/ is shared by name across datasets: say which file this dataset's bench runs.
  qf=""
  [ ! -r "$SPOCK_SOURCES" ] || qf="$(source_rows bench-queries "$d" | head -n 1)"
  case " $SPOCK_BENCH_ARGS " in *" --queries "*|*" --queries="*) qf="" ;; esac
  # S3 mode: the warm reader gets a disk cache on the work dir, emptied before every warm and
  # segments phase so a measured reader never starts pre-warmed by an earlier attempt.
  case " $SPOCK_BENCH_ARGS " in
    *" --warm-cache-dir "*|*" --warm-cache-dir="*) ;;
    *) if [ "$MODE" = s3 ]; then warm="$SPOCK_WORK/warm-cache"; qargs+=(--warm-cache-dir "$warm"); fi ;;
  esac
  if [ -n "$qf" ]; then
    [ -f "$SPOCK_WORK/data/queries/$qf" ] || die "query file queries/$qf of dataset $d is not in the data dir"
    qargs+=(--queries "$SPOCK_WORK/data/queries/$qf")
    log "query file: queries/$qf"
  fi
  if [ "$fresh" = 1 ]; then
    log "local root is new on this box: rerunning every phase"
  else
    log "pulling existing phase files of run $run"
    sync_get_dir "results/$run/" "$out/$run"
  fi
  rm -f "${out:?}/${run:?}"/*.tmp

  for phase in $(phase_list); do
    file="$out/$run/$phase.json"
    if [ -e "$file" ]; then
      log "skip $phase (phase file exists)"
    else
      log "run $phase"
      case "$phase" in warm|segments) [ -z "$warm" ] || rm -rf "${warm:?}" ;; esac
      # shellcheck disable=SC2086
      "$BIN" --root "$root" --namespace "$SPOCK_NAMESPACE" --data "$SPOCK_WORK/data" \
        --dataset "$d" --phases "$phase" --out "$out" --run "$run" ${qargs[@]+"${qargs[@]}"} $SPOCK_BENCH_ARGS
      [ -e "$file" ] || die "phase $phase wrote no file"
    fi
    fsync_file "$file"
    sync_put "$file" "results/$run/$phase.json"
    log "synced $phase"
  done
}

s3_tests() {
  [ "$SPOCK_RUN_S3_TESTS" = 1 ] || return 0
  if [ "$MODE" != s3 ]; then
    log "skip S3 tests in local mode"
    return 0
  fi
  if sync_exists "results/$SPOCK_RUN/s3-tests.done"; then
    log "skip S3 tests (done)"
    return 0
  fi
  log "running tests/s3.rs"
  source_cargo_env
  (
    cd "$SPOCK_SRC"
    export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$SPOCK_WORK/target}"
    export SPOCK_S3_TEST_URL="$SPOCK_S3_BASE/p2-1-test/$SPOCK_RUN"
    cargo test --release --test all s3:: 2>&1 | tee "$SPOCK_WORK/s3-tests.log"
  )
  fsync_file "$SPOCK_WORK/s3-tests.log"
  sync_put "$SPOCK_WORK/s3-tests.log" "results/$SPOCK_RUN/s3-tests.log"
  : > "$SPOCK_WORK/s3-tests.done"
  sync_put "$SPOCK_WORK/s3-tests.done" "results/$SPOCK_RUN/s3-tests.done"
}

# ensure_awscli: Ubuntu AMIs ship without it; AL2023 has it.
ensure_awscli() {
  [ "$MODE" = s3 ] || return 0
  command -v aws >/dev/null 2>&1 && return 0
  [ "$SPOCK_INSTALL_DEPS" = 1 ] || die "aws cli not found"
  log "installing the aws cli"
  local arch tmp
  arch="$(uname -m)"
  tmp="$(mktemp -d)"
  if command -v apt-get >/dev/null 2>&1; then sudo apt-get update -y && sudo apt-get install -y unzip curl; fi
  curl -sSf "https://awscli.amazonaws.com/awscli-exe-linux-$arch.zip" -o "$tmp/awscli.zip"
  unzip -q "$tmp/awscli.zip" -d "$tmp"
  sudo "$tmp/aws/install"
}

# mount_instance_store: in S3 mode put the work dir on the instance store NVMe, if the box has one.
mount_instance_store() {
  [ "$MODE" = s3 ] || return 0
  mountpoint -q "$SPOCK_WORK" && return 0
  local dev; dev="$(lsblk -dpno NAME,MODEL | awk '/Instance Storage/ {print $1; exit}')"
  [ -n "$dev" ] || { log "no instance store; work dir on the root volume"; return 0; }
  log "formatting $dev for $SPOCK_WORK"
  sudo mkfs.ext4 -F -q "$dev"; mkdir -p "$SPOCK_WORK"
  sudo mount -o noatime "$dev" "$SPOCK_WORK"; sudo chown "$(id -u):$(id -g)" "$SPOCK_WORK"
}

main() {
  mount_instance_store >&2
  mkdir -p "$SPOCK_WORK"
  ensure_awscli >&2
  if [ "${1:-}" = "--check-data" ]; then
    if check_data; then echo staged; else echo "not staged"; return 10; fi
    return 0
  fi
  build
  local d
  for d in $DATASETS; do run_dataset "$d"; done
  s3_tests
  log "done"
}

main "$@"
