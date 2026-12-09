#!/usr/bin/env bash
# Usage: partition_primary.sh <cluster>
# Disconnect the primary's host agent, then the primary itself, from the docker network.
# heal.sh reconnects them.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

[ $# -eq 1 ] || die "usage: $0 <cluster>"
resolve_primary "$1"
require_running "$PRIMARY" "$HOST"
log "partitioning $PRIMARY and host agent $HOST of cluster $1 from network $NET"
docker network disconnect "$NET" "$HOST" >/dev/null || die "could not disconnect $HOST, nothing changed"
if ! docker network disconnect "$NET" "$PRIMARY" >/dev/null; then
  log "could not disconnect $PRIMARY, reconnecting $HOST"
  docker network connect "$NET" "$HOST" >/dev/null || log "warning: could not reconnect $HOST, run heal.sh $1"
  exit 1
fi
record partition "$1" "$PRIMARY" "$HOST"
