#!/usr/bin/env bash
# Watch a Forgejo issue for comments or a pull request for comments and reviews.
# Wake an OpenCode or Codex session when new activity arrives. See AGENTS.md,
# "Forgejo issue and PR coordination". Tested with fj on git.alum.rkvv.in.
#
# Usage:
#   ops/pr-watch.sh --repo RKVV/spock --pr 5 --session <id> [options]
#   ops/pr-watch.sh --repo RKVV/spock --issue 31 --session <id> [options]
#
# Options:
#   --agy                wake Antigravity CLI (`agy --conversation <id> -p`)
#   --codex-remote ADDR  wake Codex via the app server that owns the thread
#   --state-dir DIR      state directory (default /tmp/<repo>-<kind><number>-<session>)
#   --host HOST          Forgejo host (default git.alum.rkvv.in)
#   --interval SECS      poll interval (default 90)
#   --wake-timeout SECS  wake timeout (default 600)
#   --baseline           set both cursors to the current maxima and exit
#   --dry-run            print the activity and actions; deliver nothing,
#                       write no state
#
# State, all under --state-dir:
#   comments.cursor   highest comment id confirmed delivered to the recipient
#   reviews.cursor    highest review id confirmed delivered
#   own-comment-ids   comment ids this side posted (one per line); never woken on
#   own-review-ids    review ids this side posted (one per line)
#   pending/          one file per undelivered wake, holding the message and
#                     the cursor targets; retried on the next tick, and left
#                     in place for manual recovery while retrying fails
#   watch.log         every composed message and every delivery attempt
#
# Delivery semantics: a cursor advances only on a confirmed wake, meaning
# the wake command exited zero. A wake that fails or times out writes a pending
# record and leaves the cursors unchanged, so the notification is retried
# instead of lost. While a pending record exists it owns delivery: the next
# ticks retry it and hold any newer activity until it succeeds. A failed
# fetch (comments, reviews, or a review's inline notes) or a malformed
# state file skips the tick the same way, leaving the activity eligible
# for the next one. The wake itself runs under a timeout, because
# `opencode run` streams the session's reply and can stay attached across
# turn boundaries, which would block this loop forever.
#
# Reviews never appear in the issue-comments feed, so both endpoints are
# polled. The issue timeline shows both comments and reviews, but it has not
# been verified to catch inline notes added to a review after it is submitted,
# so inline notes are fetched per new review instead.
#
# After posting a comment of your own, append the id the posting command
# prints to the state directory's own-comment-ids at once (a review's id
# goes to own-review-ids); each line must be the bare numeric id:
#   fj pr comment <n> -R RKVV/spock --body-file <file>   # ...#issuecomment-<id>
#   echo <id> >> <state-dir>/own-comment-ids
# Advancing a cursor past your own post instead can skip someone else's
# intervening reply, and both sides may post as the same Forgejo account.
#
# The watcher drains its pending records and any final activity before it
# retires, with one final wake, when the issue or pull request reports a state other
# than open; a drain that cannot complete retires with an error and leaves
# the records for manual recovery.
set -u

HOST=git.alum.rkvv.in
REPO=
PR=
ISSUE=
SESSION=
CODEX_REMOTE=
AGY=0
STATE=
INTERVAL=90
WAKE_TIMEOUT=600
BASELINE=0
DRY_RUN=0

while [ $# -gt 0 ]; do
  case "$1" in
    --repo) REPO=$2; shift 2 ;;
    --pr) PR=$2; shift 2 ;;
    --issue) ISSUE=$2; shift 2 ;;
    --session) SESSION=$2; shift 2 ;;
    --agy) AGY=1; shift ;;
    --codex-remote) CODEX_REMOTE=${2:?--codex-remote requires an app-server address}; shift 2 ;;
    --state-dir) STATE=$2; shift 2 ;;
    --host) HOST=$2; shift 2 ;;
    --interval) INTERVAL=$2; shift 2 ;;
    --wake-timeout) WAKE_TIMEOUT=$2; shift 2 ;;
    --baseline) BASELINE=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

if [ -z "$REPO" ] || [ -z "$SESSION" ] ||
   { [ -z "$PR" ] && [ -z "$ISSUE" ]; } ||
   { [ -n "$PR" ] && [ -n "$ISSUE" ]; }; then
  echo "usage: pr-watch.sh --repo OWNER/NAME (--pr N | --issue N) --session ID [options]" >&2
  exit 2
fi

if [ -n "$ISSUE" ]; then
  NUMBER=$ISSUE
  KIND=issue
  STATE_ENDPOINT="/repos/$REPO/issues/$NUMBER"
  THREAD="$REPO issue #$NUMBER ($HOST/$REPO/issues/$NUMBER)"
else
  NUMBER=$PR
  KIND=pr
  STATE_ENDPOINT="/repos/$REPO/pulls/$NUMBER"
  THREAD="$REPO PR #$NUMBER ($HOST/$REPO/pulls/$NUMBER)"
fi
if [ -n "$CODEX_REMOTE" ]; then
  WAKE_COMMAND=(codex exec resume --remote "$CODEX_REMOTE" "$SESSION")
elif [ "$AGY" -eq 1 ]; then
  WAKE_COMMAND=(agy --conversation "$SESSION" --dangerously-skip-permissions -p)
else
  WAKE_COMMAND=(opencode run --session "$SESSION")
fi

# The default state directory includes the recipient session, so two sides
# watching the same thread never share cursors, pending records, or own ids.
# Run one watcher per session: the state directory is not locked against a
# second concurrent instance.
[ -n "$STATE" ] || STATE="/tmp/${REPO//\//-}-$KIND$NUMBER-${SESSION//\//-}"

CCUR="$STATE/comments.cursor"
RCUR="$STATE/reviews.cursor"
OWNC="$STATE/own-comment-ids"
OWNR="$STATE/own-review-ids"
PENDING="$STATE/pending"
LOG="$STATE/watch.log"

if [ "$DRY_RUN" -eq 0 ]; then
  mkdir -p "$PENDING"
  [ -f "$CCUR" ] || echo 0 >"$CCUR"
  [ -f "$RCUR" ] || echo 0 >"$RCUR"
  [ -f "$OWNC" ] || : >"$OWNC"
  [ -f "$OWNR" ] || : >"$OWNR"
fi

# Dry run writes nothing: log lines go to stderr, and state files are read
# only when present.
log() {
  if [ "$DRY_RUN" -eq 1 ]; then
    printf '%s [dry-run] %s\n' "$(date -u +%FT%TZ)" "$*" >&2
  else
    printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >>"$LOG"
  fi
}
api() { fj --host "$HOST" --no-pager api "$@" 2>/dev/null; }

# State readers tolerate missing files so a dry run needs no state at all.
read_cur() { if [ -s "$1" ]; then cat "$1"; else echo 0; fi; }
ids_json() {
  if [ -s "$1" ]; then
    jq -Rs 'split("\n") | map(select(length > 0) | tonumber)' "$1"
  else
    echo '[]'
  fi
}
# A fetched page is usable only as a JSON array; a failed or malformed
# response fails this check.
json_is_array() { printf '%s' "$1" | jq -e 'type == "array"' >/dev/null 2>&1; }
is_num() { [[ "$1" =~ ^[0-9]+$ ]]; }

fetch_comments() { api --paginate "/repos/$REPO/issues/$NUMBER/comments?limit=50"; }
fetch_reviews() { api --paginate "/repos/$REPO/pulls/$PR/reviews?limit=50"; }
fetch_inline() { api "/repos/$REPO/pulls/$PR/reviews/$1/comments"; }

wake() { timeout "$WAKE_TIMEOUT" "${WAKE_COMMAND[@]}" "$1" </dev/null >>"$LOG" 2>&1; }

pending_first() { ls -1 "$PENDING" 2>/dev/null | sort | head -1; }

# collect: sets WATCH_MSG to a human-readable message of new activity (empty
# if none), and NEW_CMAX / NEW_RMAX to the highest comment and review ids
# seen, regardless of ownership (the targets the cursors advance to on
# delivery). Called in the main shell; it must not run in a subshell.
# Returns non-zero when any fetch fails or any state file is malformed; the
# caller then skips the tick with the cursors untouched, so the activity
# stays eligible for the next one — in particular, a review whose inline
# notes failed to fetch is never delivered without them, and a malformed
# own-ids file never drops an activity class while its cursor advances.
# Command substitution strips trailing newlines, so every appended section
# carries its own separator; otherwise bodies run into the next header.
collect() {
  local clast rlast own_c own_r page rid rids ipage cmsg imsg
  clast=$(read_cur "$CCUR"); rlast=$(read_cur "$RCUR")
  if ! is_num "$clast" || ! is_num "$rlast"; then
    log "invalid cursor under $STATE; tick skipped"
    return 1
  fi
  own_c=$(ids_json "$OWNC")
  if ! json_is_array "$own_c"; then
    log "$OWNC is malformed (each line must be one bare numeric id); tick skipped"
    return 1
  fi
  own_r=$(ids_json "$OWNR")
  if ! json_is_array "$own_r"; then
    log "$OWNR is malformed (each line must be one bare numeric id); tick skipped"
    return 1
  fi
  WATCH_MSG=""

  page=$(fetch_comments)
  if ! json_is_array "$page"; then
    log "comments fetch failed; tick skipped, activity stays eligible"
    return 1
  fi
  NEW_CMAX=$(printf '%s' "$page" | jq '[.[].id] | max // 0')
  if ! is_num "$NEW_CMAX"; then
    log "comments page carried non-numeric ids; tick skipped"
    return 1
  fi
  cmsg=$(printf '%s' "$page" | jq -r --argjson last "$clast" --argjson own "$own_c" '
    .[] | select(.id > $last) | select(.id as $i | ($own | index($i)) | not) |
    "#\(.id) @\(.user.login) \(.html_url)\n\(.body)\n"')
  [ -n "$cmsg" ] && WATCH_MSG+="$cmsg"$'\n'

  if [ "$KIND" = issue ]; then
    NEW_RMAX=0
    return 0
  fi

  page=$(fetch_reviews)
  if ! json_is_array "$page"; then
    log "reviews fetch failed; tick skipped, activity stays eligible"
    return 1
  fi
  NEW_RMAX=$(printf '%s' "$page" | jq '[.[].id] | max // 0')
  if ! is_num "$NEW_RMAX"; then
    log "reviews page carried non-numeric ids; tick skipped"
    return 1
  fi
  rids=$(printf '%s' "$page" | jq -r --argjson last "$rlast" --argjson own "$own_r" '
    .[] | select(.id > $last) | select(.id as $i | ($own | index($i)) | not) | .id')
  for rid in $rids; do
    [ -n "$WATCH_MSG" ] && WATCH_MSG+=$'\n'
    WATCH_MSG+=$(printf '%s' "$page" | jq -r --argjson id "$rid" '
      .[] | select(.id == $id) |
      "review \(.id) @\(.user.login) state=\(.state) \(.submitted_at)\n\(.body // "(no body)")\n"')
    WATCH_MSG+=$'\n'
    ipage=$(fetch_inline "$rid")
    if ! json_is_array "$ipage"; then
      log "inline notes for review $rid failed to fetch; review stays eligible"
      return 1
    fi
    imsg=$(printf '%s' "$ipage" | jq -r '.[] | "on \(.path)\n\(.body)\n---"')
    [ -n "$imsg" ] && WATCH_MSG+="$imsg"$'\n'
  done
  return 0
}

# deliver MESSAGE CMAX RMAX: wake the session; advance cursors only on a
# confirmed wake; otherwise leave a pending record for the next tick.
deliver() {
  local msg="$1" cmax="$2" rmax="$3" rc=0
  log "attempting wake; message follows:
$msg
-- end of message --"
  if [ "$DRY_RUN" -eq 1 ]; then
    echo "[dry-run] would wake session $SESSION and advance cursors to $cmax/$rmax"
    return 0
  fi
  wake "$msg"
  rc=$?
  if [ "$rc" -eq 0 ]; then
    if [ "$cmax" -gt "$(read_cur "$CCUR")" ]; then echo "$cmax" >"$CCUR"; fi
    if [ "$rmax" -gt "$(read_cur "$RCUR")" ]; then echo "$rmax" >"$RCUR"; fi
    log "delivered (rc 0): comments up to $cmax, reviews up to $rmax"
  else
    local pending_file
    pending_file="$PENDING/$(date -u +%Y%m%dT%H%M%SZ)-$$"
    { echo "ctarget=$cmax"; echo "rtarget=$rmax"; echo "--"; printf '%s\n' "$msg"; } >"$pending_file"
    log "wake rc $rc; pending record $pending_file left for retry; cursors stay"
  fi
  return "$rc"
}

# retry_pending: re-attempt the oldest pending record once, directly; on
# success apply its cursor targets and remove it, on failure keep the
# original record for the next tick (retries never write new records).
# Sets PENDING_HELD=1 whenever a record is still undelivered afterwards;
# while it is set the pending record owns delivery, so the main loop holds
# any newer activity for a later tick and one tick never delivers the same
# activity twice.
retry_pending() {
  local oldest head ctarget rtarget msg clast rlast
  PENDING_HELD=0
  oldest=$(pending_first)
  [ -n "$oldest" ] || return 0
  head=$(sed -n '1,2p' "$PENDING/$oldest")
  ctarget=$(printf '%s\n' "$head" | sed -n 's/^ctarget=//p')
  rtarget=$(printf '%s\n' "$head" | sed -n 's/^rtarget=//p')
  clast=$(read_cur "$CCUR"); rlast=$(read_cur "$RCUR")
  if ! is_num "$clast" || ! is_num "$rlast" || ! is_num "$ctarget" || ! is_num "$rtarget"; then
    log "invalid cursor or delivery target under $STATE; pending record $oldest kept"
    PENDING_HELD=1
    return 0
  fi
  msg=$(sed '1,3d' "$PENDING/$oldest")
  if [ "$DRY_RUN" -eq 1 ]; then
    echo "[dry-run] would retry pending record $oldest (targets $ctarget/$rtarget)"
    PENDING_HELD=1
    return 0
  fi
  log "retrying pending record $oldest"
  log "retry message follows:
$msg
(retry of an earlier undelivered notification)
-- end of message --"
  if ! wake "$msg

(retry of an earlier undelivered notification)"; then
    log "pending retry failed; record $oldest kept for the next tick"
    PENDING_HELD=1
    return 0
  fi
  if [ "$ctarget" -gt "$clast" ]; then echo "$ctarget" >"$CCUR"; fi
  if [ "$rtarget" -gt "$rlast" ]; then echo "$rtarget" >"$RCUR"; fi
  rm -f "$PENDING/$oldest"
  log "pending record $oldest delivered and cleared"
}

# baseline: set both cursors to the current maxima. Both responses and both
# maxima are validated before either file is written, so a failed baseline
# cannot erase existing cursors; it exits non-zero instead.
baseline() {
  local cpage rpage
  cpage=$(fetch_comments)
  rpage='[]'
  if [ "$KIND" = pr ]; then
    rpage=$(fetch_reviews)
  fi
  if ! json_is_array "$cpage" || ! json_is_array "$rpage"; then
    echo "baseline: the comments or reviews fetch failed; cursors unchanged" >&2
    log "baseline failed; cursors unchanged"
    return 1
  fi
  NEW_CMAX=$(printf '%s' "$cpage" | jq '[.[].id] | max // 0')
  NEW_RMAX=$(printf '%s' "$rpage" | jq '[.[].id] | max // 0')
  if ! is_num "$NEW_CMAX" || ! is_num "$NEW_RMAX"; then
    echo "baseline: could not read the current maxima; cursors unchanged" >&2
    log "baseline failed: invalid maxima; cursors unchanged"
    return 1
  fi
  if [ "$DRY_RUN" -eq 1 ]; then
    echo "[dry-run] would baseline: comments up to $NEW_CMAX, reviews up to $NEW_RMAX"
    return 0
  fi
  echo "$NEW_CMAX" >"$CCUR"
  echo "$NEW_RMAX" >"$RCUR"
  log "baselined: comments up to $NEW_CMAX, reviews up to $NEW_RMAX"
  echo "baselined: comments up to $NEW_CMAX, reviews up to $NEW_RMAX"
  return 0
}

log "pr-watch started: repo $REPO $KIND $NUMBER session $SESSION state $STATE dry-run $DRY_RUN"
WATCH_MSG=""
NEW_CMAX=0
NEW_RMAX=0
PENDING_HELD=0

if [ "$BASELINE" -eq 1 ]; then
  baseline || exit 1
  exit 0
fi

# drain: deliver every pending record and any final activity before the
# watcher retires, so closing the thread never strands an undelivered
# notification. Pending records go first, oldest first; then one final
# collect delivers whatever arrived since. Bounded to three rounds; a drain
# that still cannot complete returns 1 with the records left in place for
# manual recovery.
drain() {
  local round=0
  if [ "$DRY_RUN" -eq 1 ]; then
    echo "[dry-run] would drain pending records and final activity before retiring"
    return 0
  fi
  while [ "$round" -lt 3 ]; do
    PENDING_HELD=0
    while :; do
      [ -n "$(pending_first)" ] || break
      retry_pending
      [ "$PENDING_HELD" -eq 1 ] && break
    done
    if [ "$PENDING_HELD" -eq 0 ]; then
      if collect; then
        if [ -n "$WATCH_MSG" ]; then
          deliver "Final activity on $THREAD; the watcher is retiring after this delivery. Handle each item and reply with fj if a reply is due. The final activity:

$WATCH_MSG" "$NEW_CMAX" "$NEW_RMAX" || PENDING_HELD=1
        fi
      else
        PENDING_HELD=1
      fi
    fi
    if [ "$PENDING_HELD" -eq 0 ] && [ -z "$(pending_first)" ]; then
      return 0
    fi
    round=$((round + 1))
    [ "$round" -lt 3 ] && sleep 5
  done
  return 1
}

while true; do
  state=$(api "$STATE_ENDPOINT" | jq -r '.state // empty')
  if [ -n "$state" ] && [ "$state" != "open" ]; then
    log "$KIND state is $state; draining pending and final activity before retiring"
    if ! drain; then
      log "drain incomplete; $(ls -1 "$PENDING" 2>/dev/null | wc -l) pending record(s) remain under $PENDING and any undelivered final activity is in this log; exiting with error"
      echo "pr-watch: could not drain the pending activity before retiring; see $STATE (pending records and watch.log)" >&2
      exit 1
    fi
    if [ "$DRY_RUN" -eq 1 ]; then
      echo "[dry-run] would send the retirement notice to session $SESSION"
      exit 0
    fi
    log "retirement notice follows:
The watcher for $THREAD retired because its state is $state. No further monitoring."
    if ! wake "The watcher for $THREAD retired because its state is $state. No further monitoring."; then
      log "retirement notice failed to deliver"
      echo "pr-watch: the retirement notice failed to deliver; the pull request is $state and watching has stopped" >&2
      exit 1
    fi
    exit 0
  fi

  retry_pending
  if [ "$PENDING_HELD" -eq 1 ]; then
    log "a pending record holds this tick; newer activity waits for a successful retry"
    sleep "$INTERVAL"
    continue
  fi

  if ! collect; then
    sleep "$INTERVAL"
    continue
  fi
  if [ -n "$WATCH_MSG" ]; then
    deliver "New activity on $THREAD. The watcher treats these as delivered to you by this wake; handle each, and reply with fj if a reply is due. Pending records, if any, carry their own retry note. The new activity:

$WATCH_MSG" "$NEW_CMAX" "$NEW_RMAX"
  fi

  sleep "$INTERVAL"
done
