#!/usr/bin/env bash
# ec2-cleanup.sh: terminate the run's spot instance and cancel its spot request, from the
# run's state file. Never deletes anything in S3 and never calls any S3 command.
#
# Usage: ec2-cleanup.sh [--dry-run] [--run <id>]
#   --dry-run   print the aws commands instead of running them; the state file is kept
#
# Environment:
#   SPOCK_EC2_PROFILE   laptop AWS profile; REQUIRED; used only for ec2 calls
#   SPOCK_RUN           run id (or --run); REQUIRED
#   SPOCK_REGION        region (default: the one in the state file, else ap-south-1)
#   SPOCK_STATE_ROOT    state dir root (default ~/personal/spock-bench); reads <root>/<run>/state.env
set -euo pipefail

DRY=0
SPOCK_RUN="${SPOCK_RUN:-}"
while [ $# -gt 0 ]; do
  case "$1" in
    --dry-run) DRY=1 ;;
    --run) SPOCK_RUN="${2:?--run needs a value}"; shift ;;
    -h|--help) sed -n '2,/^set -euo/p' "${BASH_SOURCE[0]}" | sed '$d'; exit 0 ;;
    *) echo "ec2-cleanup.sh: unknown argument $1" >&2; exit 2 ;;
  esac
  shift
done
: "${SPOCK_EC2_PROFILE:?SPOCK_EC2_PROFILE is required}"
: "${SPOCK_RUN:?SPOCK_RUN or --run is required}"

STATE_FILE="${SPOCK_STATE_ROOT:-$HOME/personal/spock-bench}/$SPOCK_RUN/state.env"
[[ "$SPOCK_RUN" =~ ^[A-Za-z0-9._-]+$ ]] || { echo "ec2-cleanup.sh: run id: letters, digits, . _ - only" >&2; exit 2; }
INSTANCE_ID=""; SPOT_REQUEST_ID=""; REGION=""
if [ -f "$STATE_FILE" ]; then
  # shellcheck disable=SC1090
  . "$STATE_FILE"
else
  echo "ec2-cleanup.sh: no state file $STATE_FILE; looking for tagged boxes only"
fi
REGION="${SPOCK_REGION:-${REGION:-ap-south-1}}"

# ec2 CMD...: print under --dry-run, else run (ec2 service only).
ec2() {
  if [ "$DRY" = 1 ]; then
    printf 'DRY-RUN:'; printf ' %q' aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ec2 "$@"; printf '\n'
  else
    aws --profile "$SPOCK_EC2_PROFILE" --region "$REGION" ec2 "$@"
  fi
}

# The recorded box plus every live box tagged with this run (covers a lost or stale state file).
TAGGED=""
if [ "$DRY" = 1 ]; then
  ec2 describe-instances --filters "Name=tag:spock-run,Values=$SPOCK_RUN" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text
else
  TAGGED="$(ec2 describe-instances --filters "Name=tag:spock-run,Values=$SPOCK_RUN" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query 'Reservations[].Instances[].InstanceId' --output text)"
fi
IDS="$(printf '%s\n%s\n' "$INSTANCE_ID" "$TAGGED" | tr -s '[:space:]' '\n' | grep -v '^$' | sort -u | tr '\n' ' ' || true)"
if [ "$DRY" = 1 ]; then
  ec2 terminate-instances --instance-ids "${INSTANCE_ID:-<ids found by the describe above>}"
elif [ -n "$IDS" ]; then
  echo "terminating $IDS (run $SPOCK_RUN, $REGION)"
  # shellcheck disable=SC2086
  ec2 terminate-instances --instance-ids $IDS
else
  echo "ec2-cleanup.sh: no instance recorded or tagged for run $SPOCK_RUN"
fi
if [ -n "$SPOT_REQUEST_ID" ]; then
  echo "cancelling spot request $SPOT_REQUEST_ID"
  ec2 cancel-spot-instance-requests --spot-instance-request-ids "$SPOT_REQUEST_ID"
fi
if [ "$DRY" = 1 ]; then
  echo "(dry run: state file kept)"
elif [ -f "$STATE_FILE" ]; then
  mv "$STATE_FILE" "$STATE_FILE.cleaned"
fi
