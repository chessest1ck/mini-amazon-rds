# Shared helpers for the smoke scripts. Source it; do not run it.
# The sourcing script sets LABEL (failure prefix).

IMAGE="${IMAGE:-minirds/postgres:17}"
NET="${MINIRDS_NETWORK:-minirds}"

fail() { echo "$LABEL FAIL: $*" >&2; exit 1; }

ensure_network() { docker network inspect "$NET" >/dev/null 2>&1 || docker network create "$NET" >/dev/null; }

rm_pg() { # rm_pg <name>...: remove containers and their data volumes
  local c
  for c in "$@"; do
    docker rm -fv "$c" >/dev/null 2>&1 || true
    docker volume rm -f "${c}-data" >/dev/null 2>&1 || true
  done
}

q() { # q <container> <sql>. Over TCP: the image first runs a temporary socket-only server.
  docker exec -u postgres -e PGPASSWORD=postgres "$1" psql -h 127.0.0.1 -U postgres -d postgres -Atq -c "$2"
}

run_pg() { # run_pg <name> <role> [extra docker args...]
  local name=$1 role=$2; shift 2
  docker run -d --name "$name" --network "$NET" -v "${name}-data:/var/lib/postgresql/data" \
    -e POSTGRES_PASSWORD=postgres -e MINIRDS_ROLE="$role" -e MINIRDS_INSTANCE="$name" \
    -e AWS_ACCESS_KEY_ID=minioadmin -e AWS_SECRET_ACCESS_KEY=minioadmin \
    -e AWS_ENDPOINT=http://minio:9000 -e AWS_S3_FORCE_PATH_STYLE=true -e AWS_REGION=us-east-1 \
    "$@" "$IMAGE" >/dev/null
}

wait_eq() { # wait_eq <container> <sql> <expected> <desc>
  local i got=""
  for i in $(seq 1 90); do
    if [ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" != true ]; then
      docker logs "$1" >&2 || true; fail "$1 exited ($4)"
    fi
    got=$(q "$1" "$2" 2>/dev/null || true)
    [ "$got" = "$3" ] && return 0
    sleep 1
  done
  docker logs "$1" >&2 || true
  fail "$4: expected '$3', got '$got'"
}

wait_ready() { wait_eq "$1" "select 1" 1 "$1 ready"; }
