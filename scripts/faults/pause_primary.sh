#!/usr/bin/env bash
# Usage: pause_primary.sh <cluster> [seconds=10]
# docker pause the current primary, unpause after <seconds> (also on EXIT/INT/TERM).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

[ $# -ge 1 ] && [ $# -le 2 ] || die "usage: $0 <cluster> [seconds]"
SECS="${2:-10}"
[[ "$SECS" =~ ^[1-9][0-9]*$ ]] || die "seconds must be a positive integer, got '$SECS'"
resolve_primary "$1"
require_running "$PRIMARY"

PAUSED=""
SLEEPER=""
unpause() {
  [ -z "$SLEEPER" ] || kill "$SLEEPER" 2>/dev/null || true
  if [ -n "$PAUSED" ]; then
    local c=$PAUSED
    PAUSED=""
    if docker unpause "$c" >/dev/null 2>&1; then log "unpaused $c"; else log "warning: could not unpause $c"; fi
  fi
}
trap unpause EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

log "pausing $PRIMARY (host $HOST) of cluster $1 for ${SECS}s"
docker pause "$PRIMARY" >/dev/null
PAUSED=$PRIMARY
record pause "$1" "$PRIMARY" "$HOST"
sleep "$SECS" &
SLEEPER=$!
wait "$SLEEPER" # interruptible by INT/TERM
unpause
