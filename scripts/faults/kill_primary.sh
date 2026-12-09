#!/usr/bin/env bash
# Usage: kill_primary.sh <cluster>
# docker kill the current primary's container.
set -euo pipefail
. "$(dirname "$0")/lib.sh"

[ $# -eq 1 ] || die "usage: $0 <cluster>"
resolve_primary "$1"
require_running "$PRIMARY"
log "killing $PRIMARY (host $HOST) of cluster $1"
docker kill "$PRIMARY" >/dev/null
record kill "$1" "$PRIMARY" "$HOST"
