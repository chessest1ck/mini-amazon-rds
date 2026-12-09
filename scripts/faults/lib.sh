# Shared helpers for the fault scripts. Source it; do not run it.
# Logs go to stderr, stdout carries only the one-line fault record.
#
# Assumptions: the instance container is named by its instance id and the host
# agent container by its host id (both attached to docker network "minirds").

NET="${MINIRDS_NETWORK:-minirds}"
ETCD_NODES="${MINIRDS_ETCD_NODES:-etcd1 etcd2 etcd3}"

die() { echo "error: $*" >&2; exit 1; }
log() { echo "$*" >&2; }

command -v jq >/dev/null || die "jq is required"

# RFC3339 UTC with milliseconds (macOS date has no %N).
now_rfc3339() {
  perl -MTime::HiRes=gettimeofday -MPOSIX=strftime -e \
    '($s,$u)=gettimeofday; printf "%s.%03dZ\n", strftime("%Y-%m-%dT%H:%M:%S", gmtime($s)), $u/1000'
}

# record <fault> <cluster> <instance> <host>: the one stdout line.
record() { echo "$(now_rfc3339) $1 $2 $3 $4"; }

# Same rule as the API: ^[a-z][a-z0-9-]{2,30}$
check_cluster_id() {
  [[ "$1" =~ ^[a-z][a-z0-9-]{2,30}$ ]] || die "invalid cluster id '$1' (must match ^[a-z][a-z0-9-]{2,30}\$)"
}

# read_topology <cluster>: sets TOPO to the topology JSON.
read_topology() {
  local n out
  for n in $ETCD_NODES; do
    if out=$(docker exec "$n" etcdctl --command-timeout=3s get "/minirds/clusters/$1/topology" --print-value-only 2>/dev/null); then
      [ -n "$out" ] || die "cluster '$1' not found in etcd"
      jq -e . >/dev/null 2>&1 <<<"$out" || die "topology of '$1' is not valid JSON"
      TOPO=$out
      return 0
    fi
  done
  die "cannot read etcd through any of: $ETCD_NODES"
}

container_exists() { docker inspect "$1" >/dev/null 2>&1; }
is_running() { [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
is_paused() { [ "$(docker inspect -f '{{.State.Paused}}' "$1" 2>/dev/null)" = true ]; }
on_network() { docker inspect -f '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}' "$1" 2>/dev/null | tr ' ' '\n' | grep -qx "$NET"; }

# resolve_primary <cluster>: sets PRIMARY and HOST, or dies without changing anything.
resolve_primary() {
  check_cluster_id "$1"
  read_topology "$1"
  PRIMARY=$(jq -r '.primary // empty' <<<"$TOPO")
  [ -n "$PRIMARY" ] || die "cluster '$1' has no primary right now (failover in progress?)"
  HOST=$(jq -r --arg p "$PRIMARY" '[.members[]? | select(.instance == $p) | .host][0] // empty' <<<"$TOPO")
  [ -n "$HOST" ] || die "primary '$PRIMARY' of '$1' is not in its members list"
}

# require_running <container>...
require_running() {
  local c
  for c in "$@"; do
    is_running "$c" || die "container '$c' is not running"
  done
}
