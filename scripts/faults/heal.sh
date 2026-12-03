#!/usr/bin/env bash
# Usage: heal.sh <cluster>
# Undo pause and partition faults for every member's instance and host container:
# unpause if paused, reconnect to the network if detached. Stateless and idempotent.
# Never starts a stopped container (that is the agent's / reconciler's job).
# Prints one line "<time> heal <cluster> - -" on stdout.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

[ $# -eq 1 ] || die "usage: $0 <cluster>"
check_cluster_id "$1"
read_topology "$1"

FAILED=0
while read -r c; do
  [ -n "$c" ] || continue
  container_exists "$c" || { log "heal: $c does not exist, skipped"; continue; }
  if is_paused "$c"; then
    if docker unpause "$c" >/dev/null; then log "heal: unpaused $c"; else log "heal: FAILED to unpause $c"; FAILED=1; fi
  fi
  if ! on_network "$c"; then
    if docker network connect "$NET" "$c" >/dev/null; then log "heal: reconnected $c to $NET"; else log "heal: FAILED to reconnect $c"; FAILED=1; fi
  fi
done < <(jq -r '.members[]? | .instance, .host' <<<"$TOPO" | sort -u)

record heal "$1" - -
[ "$FAILED" -eq 0 ] || exit 1
