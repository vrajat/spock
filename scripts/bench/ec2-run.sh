#!/usr/bin/env bash
# ec2-run.sh: run a spock-bench run on one EC2 spot box, driven from the laptop.
#
# It launches a spot box (or reuses the live one recorded in the run's state file, or the box
# you started yourself: SPOCK_HOST), ships the source (git archive of HEAD), starts
# scripts/bench/box-run.sh on the box detached (setsid + nohup, so a laptop disconnect does not
# kill it), polls until it exits and copies the phase files back with scp. The laptop never
# sends a dataset: if the dataset is not staged in S3 yet, the box downloads the raw files from
# their public URLs, converts and checks them, and stages them (see box-run.sh). If the box is
# reclaimed (instance gone or SSH dead), it launches a new box and resumes the same run id: the
# box script pulls the phase files already synced to S3 and runs the rest. The laptop never
# touches S3; the box does, with its instance role.
#
# Usage: ec2-run.sh [--dry-run] [--run <id>]
#   --dry-run   print every aws, ssh and scp command instead of running it (and write no state)
#
# Environment (laptop side):
#   SPOCK_HOST             address of a box you started yourself: nothing is launched or
#                          relaunched and no ec2 call is made; SPOCK_EC2_PROFILE, SPOCK_KEY_NAME and
#                          SPOCK_SG_ID are then not needed, SPOCK_SSH_KEY is (SPOCK_AMI_OS picks the
#                          ssh user). The box needs the instance role of SPOCK_INSTANCE_PROFILE for S3.
#                          If it becomes unreachable the script stops; rerun it to reattach.
#   SPOCK_EC2_PROFILE      laptop AWS profile; REQUIRED unless SPOCK_HOST; used only for ec2 and
#                          ssm get-parameter calls, never for S3
#   SPOCK_RUN              run id (or --run); REQUIRED
#   SPOCK_DATASET          dataset name(s) (required); it must have rows in scripts/bench/datasets.tsv
#                          unless it is already staged in S3
#   SPOCK_REGION           region (default ap-south-1)
#   SPOCK_ARCH             arm64 (default, Graviton) or x86_64; picks the default AMI and instance type
#   SPOCK_INSTANCE_TYPE    instance type (default m6gd.xlarge, or m6id.xlarge for x86_64); spot only,
#                          never on-demand
#   SPOCK_AMI              AMI id; default: resolved at run time through the SSM public parameter
#   SPOCK_AMI_OS           ubuntu (default, Ubuntu 24.04) or al2023 (Amazon Linux 2023); picks the
#                          SSM parameter, the ssh user and the root device name
#   SPOCK_INSTANCE_PROFILE instance profile name (default iceberg-slate)
#   SPOCK_KEY_NAME         EC2 key pair name; REQUIRED unless SPOCK_HOST
#   SPOCK_SSH_KEY          private key file (default ~/.ssh/$SPOCK_KEY_NAME.pem)
#   SPOCK_SUBNET_ID        subnet id (default: the default VPC's choice)
#   SPOCK_SG_ID            security group id; REQUIRED unless SPOCK_HOST (inbound TCP 22 from the laptop)
#   SPOCK_USE_PRIVATE_IP   1 to ssh to the private IP (VPN or bastion setups; default 0)
#   SPOCK_VOLUME_GB        root volume size in GiB (default 200)
#   SPOCK_STATE_ROOT       local state and results dir (default ~/personal/spock-bench); the run
#                          lives in $SPOCK_STATE_ROOT/<run>/ with state.env and the phase files
#   SPOCK_MAX_LAUNCHES     most boxes launched for one invocation (default 5)
#   SPOCK_POLL_SECS        seconds between polls of the box (default 30)
#   Forwarded to the box script (see box-run.sh): SPOCK_PHASES, SPOCK_S3_BASE, SPOCK_BENCH_ARGS,
#   SPOCK_RUN_S3_TESTS, SPOCK_NAMESPACE.
set -euo pipefail

SELF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SELF_DIR/../.." && pwd)"

DRY=0
SPOCK_RUN="${SPOCK_RUN:-}"
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY=1 ;;
    --run) SPOCK_RUN="${2:?--run needs a value}"; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d'; exit 0 ;;
    *) echo "ec2-run.sh: unknown argument $1" >&2; exit 2 ;;
  esac
  shift
done

FIXED_HOST="${SPOCK_HOST:-}"
: "${SPOCK_RUN:?SPOCK_RUN or --run is required}"
: "${SPOCK_DATASET:?SPOCK_DATASET is required}"
if [ -z "$FIXED_HOST" ]; then
  : "${SPOCK_EC2_PROFILE:?SPOCK_EC2_PROFILE is required (or SPOCK_HOST)}"
  : "${SPOCK_KEY_NAME:?SPOCK_KEY_NAME is required (or SPOCK_HOST)}"
  : "${SPOCK_SG_ID:?SPOCK_SG_ID is required (or SPOCK_HOST)}"
elif [ -z "${SPOCK_SSH_KEY:-}" ] && [ -z "${SPOCK_KEY_NAME:-}" ]; then
  echo "ec2-run.sh: SPOCK_HOST needs SPOCK_SSH_KEY" >&2; exit 2
fi
REGION="${SPOCK_REGION:-ap-south-1}"
ARCH="${SPOCK_ARCH:-arm64}"
case "$ARCH" in
  arm64) ITYPE="${SPOCK_INSTANCE_TYPE:-m6gd.xlarge}"; UBUNTU_ARCH=arm64; AL_ARCH=arm64 ;;
  x86_64) ITYPE="${SPOCK_INSTANCE_TYPE:-m6id.xlarge}"; UBUNTU_ARCH=amd64; AL_ARCH=x86_64 ;;
  *) echo "ec2-run.sh: SPOCK_ARCH must be arm64 or x86_64" >&2; exit 2 ;;
esac
PROFILE_NAME="${SPOCK_INSTANCE_PROFILE:-iceberg-slate}"
AMI_OS="${SPOCK_AMI_OS:-ubuntu}"
case "$AMI_OS" in
  ubuntu)
    SSM_PARAM="/aws/service/canonical/ubuntu/server/24.04/stable/current/$UBUNTU_ARCH/hvm/ebs-gp3/ami-id"
    SSH_USER=ubuntu
    ROOT_DEV=/dev/sda1
    ;;
  al2023)
    SSM_PARAM="/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-$AL_ARCH"
    SSH_USER=ec2-user
    ROOT_DEV=/dev/xvda
    ;;
  *) echo "ec2-run.sh: SPOCK_AMI_OS must be ubuntu or al2023" >&2; exit 2 ;;
esac
SSH_KEY="${SPOCK_SSH_KEY:-$HOME/.ssh/${SPOCK_KEY_NAME:-}.pem}"
VOLUME_GB="${SPOCK_VOLUME_GB:-200}"
STATE_ROOT="${SPOCK_STATE_ROOT:-$HOME/personal/spock-bench}"
STATE_DIR="$STATE_ROOT/$SPOCK_RUN"
STATE_FILE="$STATE_DIR/state.env"
MAX_LAUNCHES="${SPOCK_MAX_LAUNCHES:-5}"
POLL_SECS="${SPOCK_POLL_SECS:-30}"

log() { printf '[ec2-run %s] %s\n' "$(date -u +%H:%M:%S)" "$*"; }
die() { log "error: $*" >&2; exit 1; }

[[ "$SPOCK_RUN" =~ ^[A-Za-z0-9._-]+$ ]] || die "run id: letters, digits, . _ - only"
[[ "$SPOCK_DATASET" =~ ^[A-Za-z0-9._,-]+$ ]] || die "dataset: letters, digits, . _ - , only"

# dry: print a command (shell-quoted) instead of running it.
show() { printf 'DRY-RUN:'; printf ' %q' "$@"; printf '\n'; }

# EC2 and SSM calls only; the profile is never used for anything else.
aws_ec2() { aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ec2 "$@"; }
aws_ssm() { aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ssm "$@"; }

INSTANCE_ID=""
SPOT_REQUEST_ID=""
HOST=""
if [ -z "$FIXED_HOST" ] && [ -f "$STATE_FILE" ]; then
  # shellcheck disable=SC1090
  . "$STATE_FILE"
fi
trap 'log "interrupted: box ${INSTANCE_ID:-${FIXED_HOST:-none}} keeps running; rerun ec2-run.sh --run $SPOCK_RUN to reattach (ec2-cleanup.sh --run $SPOCK_RUN stops a launched box)"; exit 130' INT TERM

save_state() {
  [ "$DRY" = 1 ] && return 0
  [ -z "$FIXED_HOST" ] || return 0
  mkdir -p "$STATE_DIR"
  {
    echo "INSTANCE_ID=$INSTANCE_ID"
    echo "SPOT_REQUEST_ID=$SPOT_REQUEST_ID"
    echo "HOST=$HOST"
    echo "REGION=$REGION"
  } > "$STATE_FILE.tmp"
  mv "$STATE_FILE.tmp" "$STATE_FILE"
}

clear_state() {
  INSTANCE_ID=""; SPOT_REQUEST_ID=""; HOST=""
  [ "$DRY" = 1 ] && return 0
  [ -z "$FIXED_HOST" ] || return 0
  rm -f "$STATE_FILE"
}

SSH_OPTS=(-i "$SSH_KEY" -o StrictHostKeyChecking=accept-new -o "UserKnownHostsFile=$STATE_DIR/known_hosts"
  -o ConnectTimeout=10 -o ServerAliveInterval=15 -o ServerAliveCountMax=4 -o BatchMode=yes)

# rssh CMD: run a command on the box.
rssh() {
  if [ "$DRY" = 1 ]; then show ssh "${SSH_OPTS[@]}" "$SSH_USER@${HOST:-BOX_HOST}" "$1"; return 0; fi
  # shellcheck disable=SC2029
  ssh "${SSH_OPTS[@]}" "$SSH_USER@$HOST" "$1"
}

# rscp ARGS...: scp with the box options.
rscp() {
  if [ "$DRY" = 1 ]; then show scp "${SSH_OPTS[@]}" "$@"; return 0; fi
  scp "${SSH_OPTS[@]}" "$@"
}

resolve_ami() {
  if [ -n "${SPOCK_AMI:-}" ]; then echo "$SPOCK_AMI"; return 0; fi
  if [ "$DRY" = 1 ]; then
    show aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ssm get-parameter --name "$SSM_PARAM" \
      --query Parameter.Value --output text >&2
    echo ami-DRYRUN
    return 0
  fi
  aws_ssm get-parameter --name "$SSM_PARAM" --query Parameter.Value --output text
}

# launch_box: a new spot instance, then wait until it runs and has an address.
launch_box() {
  local ami args
  ami="$(resolve_ami)"
  log "launching spot $ITYPE ($ami) in $REGION"
  [ "$DRY" = 1 ] || rm -f "$STATE_DIR/known_hosts"
  args=(run-instances --image-id "$ami" --instance-type "$ITYPE" --count 1
    --key-name "$SPOCK_KEY_NAME" --security-group-ids "$SPOCK_SG_ID"
    --iam-instance-profile "Name=$PROFILE_NAME"
    --instance-market-options 'MarketType=spot,SpotOptions={SpotInstanceType=one-time,InstanceInterruptionBehavior=terminate}'
    --block-device-mappings "DeviceName=$ROOT_DEV,Ebs={VolumeSize=$VOLUME_GB,VolumeType=gp3,DeleteOnTermination=true}"
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=spock-bench-$SPOCK_RUN},{Key=spock-run,Value=$SPOCK_RUN}]"
      "ResourceType=spot-instances-request,Tags=[{Key=spock-run,Value=$SPOCK_RUN}]"
    --query 'Instances[0].InstanceId' --output text)
  [ -n "${SPOCK_SUBNET_ID:-}" ] && args+=(--subnet-id "$SPOCK_SUBNET_ID")
  if [ "$DRY" = 1 ]; then
    show aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ec2 "${args[@]}"
    INSTANCE_ID="i-DRYRUN"
  else
    INSTANCE_ID="$(aws_ec2 "${args[@]}")"
    SPOT_REQUEST_ID=""
    save_state
  fi
  wait_running
}

# wait_running: wait for the state, record the spot request id and the address.
wait_running() {
  local field=PublicIpAddress
  [ "${SPOCK_USE_PRIVATE_IP:-0}" = 1 ] && field=PrivateIpAddress
  if [ "$DRY" = 1 ]; then
    show aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ec2 wait instance-running --instance-ids "$INSTANCE_ID"
    show aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ec2 describe-instances --instance-ids "$INSTANCE_ID" \
      --query "Reservations[0].Instances[0].[$field,SpotInstanceRequestId]" --output text
    HOST=203.0.113.10
    return 0
  fi
  aws_ec2 wait instance-running --instance-ids "$INSTANCE_ID"
  local out
  out="$(aws_ec2 describe-instances --instance-ids "$INSTANCE_ID" \
    --query "Reservations[0].Instances[0].[$field,SpotInstanceRequestId]" --output text)"
  HOST="$(echo "$out" | awk '{print $1}')"
  SPOT_REQUEST_ID="$(echo "$out" | awk '{print $2}')"
  [ "$SPOT_REQUEST_ID" = None ] && SPOT_REQUEST_ID=""
  [ -n "$HOST" ] && [ "$HOST" != None ] || die "instance $INSTANCE_ID has no address"
  save_state
}

# instance_state: running, pending, terminated, ... or gone (not found) or unknown (describe failed).
instance_state() {
  local out
  if out="$(aws_ec2 describe-instances --instance-ids "$INSTANCE_ID" \
      --query 'Reservations[0].Instances[0].State.Name' --output text 2>&1)"; then echo "$out"
  elif grep -q InvalidInstanceID.NotFound <<< "$out"; then echo gone
  else echo unknown; fi
}

wait_ssh() {
  if [ "$DRY" = 1 ]; then rssh true; return 0; fi
  for _ in $(seq 1 60); do
    if rssh true 2>/dev/null; then return 0; fi
    sleep 5
  done
  return 1
}

# ensure_box: reuse the live recorded box, else launch one. Returns 1 if ssh never came up.
ensure_box() {
  if [ -n "$FIXED_HOST" ]; then
    HOST="$FIXED_HOST"
    log "using the box at $HOST (SPOCK_HOST): nothing is launched"
    wait_ssh
    return
  fi
  if [ -n "$INSTANCE_ID" ] && [ "$DRY" = 0 ]; then
    local st
    st="$(instance_state)"
    if [ "$st" = running ] || [ "$st" = pending ]; then
      log "reusing $INSTANCE_ID ($st)"
      wait_running
    elif [ "$st" = unknown ]; then
      die "cannot read the state of $INSTANCE_ID (network or credentials); rerun ec2-run.sh --run $SPOCK_RUN"
    else
      log "recorded box $INSTANCE_ID is $st; launching a new one"
      clear_state
    fi
  fi
  [ -n "$INSTANCE_ID" ] || launch_box
  wait_ssh
}

ship_source() {
  local tarball="$STATE_DIR/src.tar.gz" commit
  commit="$(git -C "$REPO_DIR" rev-parse HEAD)"
  log "shipping source $commit"
  if [ "$DRY" = 1 ]; then
    show git -C "$REPO_DIR" archive --format=tar.gz -o "$tarball" HEAD
  else
    mkdir -p "$STATE_DIR"
    git -C "$REPO_DIR" archive --format=tar.gz -o "$tarball" HEAD
  fi
  rscp "$tarball" "$SSH_USER@${HOST:-BOX_HOST}:spock-src.tar.gz"
  rssh "rm -rf spock-src && mkdir spock-src && tar -xzf spock-src.tar.gz -C spock-src && echo $commit > spock-src/COMMIT"
}

# box_env: the environment of the box script, as a shell-quoted assignment list.
box_env() {
  local v out=""
  for v in SPOCK_RUN SPOCK_DATASET SPOCK_PHASES SPOCK_S3_BASE SPOCK_BENCH_ARGS SPOCK_RUN_S3_TESTS \
    SPOCK_NAMESPACE SPOCK_REGION; do
    if [ -n "${!v:-}" ]; then out+="export $v=$(printf '%q' "${!v}")"$'\n'; fi
  done
  printf '%s' "$out"
}

# start_box_script: detached, only when it is not already running on this box.
start_box_script() {
  local envfile="$STATE_DIR/spock-run.env"
  if [ "$DRY" = 1 ]; then
    log "writing the box environment:"
    box_env | sed 's/^/DRY-RUN:   /'
  else
    mkdir -p "$STATE_DIR"
    box_env > "$envfile"
  fi
  rscp "$envfile" "$SSH_USER@${HOST:-BOX_HOST}:spock-run.env"
  # shellcheck disable=SC2016
  rssh 'if [ -f spock-run.pid ] && kill -0 "$(cat spock-run.pid)" 2>/dev/null; then echo already-running; else rm -f spock-run.exit; setsid nohup bash -c '"'"'set -a; . ./spock-run.env; set +a; bash spock-src/scripts/bench/box-run.sh >> spock-run.log 2>&1; echo $? > spock-run.exit'"'"' >/dev/null 2>&1 < /dev/null & echo $! > spock-run.pid; echo started; fi'
}

# shellcheck disable=SC2016
POLL_CMD='if [ -f spock-run.exit ]; then echo "exit $(cat spock-run.exit)"; elif kill -0 "$(cat spock-run.pid)" 2>/dev/null; then echo running; else echo dead; fi; tail -n'

# poll_box: 0 finished fine, 1 finished with an error, 2 box lost, 3 script died without an exit file.
poll_box() {
  local out misses=0 st
  if [ "$DRY" = 1 ]; then
    rssh "$POLL_CMD 3 spock-run.log"
    log "(dry run: would poll every ${POLL_SECS}s until the exit file appears or the box is lost)"
    return 0
  fi
  while true; do
    if out="$(rssh "$POLL_CMD 1 spock-run.log" 2>/dev/null)"; then
      misses=0
      log "box: $(echo "$out" | tr '\n' ' ')"
      case "$out" in
        "exit 0"*) return 0 ;;
        exit*) return 1 ;;
        dead*) return 3 ;;
      esac
    else
      misses=$((misses + 1))
      log "ssh to $HOST failed ($misses)"
      if [ -n "$FIXED_HOST" ]; then
        if [ "$misses" -ge 20 ]; then log "ssh dead for 20 polls: box lost"; return 2; fi
      elif [ "$misses" -ge 3 ]; then
        st="$(instance_state)"
        case "$st" in running|pending|unknown) ;; *) log "instance is $st: box lost"; return 2 ;; esac
        if [ "$st" = running ] && [ "$misses" -ge 20 ]; then log "ssh dead for 20 polls on a running instance: box lost"; return 2; fi
      fi
    fi
    sleep "$POLL_SECS"
  done
}

fetch_results() {
  local names n dest
  mkdir -p "$STATE_DIR" 2>/dev/null || true
  if [ "$DRY" = 1 ]; then
    names="$SPOCK_RUN"
  else
    names="$(rssh "ls spock-work/out | grep -E '^$SPOCK_RUN(-.*)?\$' || true")"
  fi
  for n in $names; do
    dest="$STATE_DIR"
    [ "$n" = "$SPOCK_RUN" ] || dest="$STATE_DIR/$n"
    [ "$DRY" = 1 ] || mkdir -p "$dest"
    log "fetching $n to $dest"
    rscp -r "$SSH_USER@${HOST:-BOX_HOST}:spock-work/out/$n/." "$dest/"
  done
  rscp "$SSH_USER@${HOST:-BOX_HOST}:spock-run.log" "$STATE_DIR/box-run.log" || true
}

main() {
  local launches=0 rc
  [ "$DRY" = 1 ] || mkdir -p "$STATE_DIR"
  while true; do
    launches=$((launches + 1))
    [ "$launches" -le "$MAX_LAUNCHES" ] || die "gave up after $MAX_LAUNCHES boxes"
    if ! ensure_box; then
      [ -z "$FIXED_HOST" ] || die "cannot ssh to $FIXED_HOST (SPOCK_HOST); nothing was launched"
      log "box did not come up; replacing it"
      if [ "$DRY" = 0 ] && [ -n "$INSTANCE_ID" ]; then aws_ec2 terminate-instances --instance-ids "$INSTANCE_ID" >/dev/null; fi
      clear_state
      continue
    fi
    # shellcheck disable=SC2016
    if [ "$DRY" = 0 ] && rssh 'test -f spock-run.pid && kill -0 "$(cat spock-run.pid)" 2>/dev/null'; then
      log "box script already running on $INSTANCE_ID; reattaching"
    else
      ship_source; start_box_script
    fi
    rc=0
    poll_box || rc=$?
    case "$rc" in
      0) fetch_results; log "run $SPOCK_RUN finished; results in $STATE_DIR"; log "box $INSTANCE_ID is still up: ec2-cleanup.sh --run $SPOCK_RUN"; return 0 ;;
      1) fetch_results; die "box script failed; see $STATE_DIR/box-run.log (box left up for inspection)" ;;
      3) log "box script died on a live box; restarting it" ;;
      *)
        [ -z "$FIXED_HOST" ] || die "box $FIXED_HOST (SPOCK_HOST) is unreachable; rerun ec2-run.sh --run $SPOCK_RUN to reattach"
        log "box lost; launching a replacement and resuming run $SPOCK_RUN"
        if [ "$DRY" = 0 ]; then aws_ec2 terminate-instances --instance-ids "$INSTANCE_ID" >/dev/null 2>&1 || true; fi
        clear_state
        ;;
    esac
    [ "$DRY" = 1 ] && return 0
  done
}

main
