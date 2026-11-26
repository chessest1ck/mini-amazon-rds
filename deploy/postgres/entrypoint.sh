#!/usr/bin/env bash
# Mini-RDS postgres entrypoint: primary | replica | restore.
set -euo pipefail

PGDATA="${PGDATA:-/var/lib/postgresql/data}"
export PGDATA
ROLE="${MINIRDS_ROLE:-primary}"
INSTANCE="${MINIRDS_INSTANCE:-pg}"
export PGPASSWORD="${POSTGRES_PASSWORD:-postgres}"

wipe_pgdata() { find "$PGDATA" -mindepth 1 -delete || true; }

# Build postgresql.conf fragment for primary.
primary_conf() {
  cat <<CONF

# --- minirds ---
listen_addresses = '*'
wal_level = replica
max_wal_senders = 10
max_replication_slots = 10
hot_standby = on
wal_log_hints = on
max_slot_wal_keep_size = 1GB
archive_mode = on
archive_command = 'wal-g wal-push %p'
archive_timeout = 10s
cluster_name = '${INSTANCE}'
CONF
  if [ -n "${MINIRDS_SYNC_NAMES:-}" ]; then
    local out="" n
    IFS=',' read -ra names <<< "$MINIRDS_SYNC_NAMES"
    for n in "${names[@]}"; do
      n="${n// /}"
      [ -z "$n" ] && continue
      out+="${out:+,}\"${n}\""
    done
    if [ -n "$out" ]; then
      echo "synchronous_standby_names = 'ANY 1 (${out})'"
      echo "synchronous_commit = on"
    fi
  fi
}

if [ "${1:-}" = "postgres" ] && [ ! -s "$PGDATA/PG_VERSION" ]; then
  case "$ROLE" in
    primary)
      # Hook into the stock initdb flow: a late init script adds our settings.
      mkdir -p /docker-entrypoint-initdb.d
      cat > /docker-entrypoint-initdb.d/zz-minirds.sh <<'INIT'
#!/usr/bin/env bash
set -e
echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"
INIT
      cat >> /docker-entrypoint-initdb.d/zz-minirds.sh <<INIT
cat >> "\$PGDATA/postgresql.conf" <<'CONF'
$(primary_conf)
CONF
INIT
      chmod 0755 /docker-entrypoint-initdb.d/zz-minirds.sh
      exec docker-entrypoint.sh "$@"
      ;;
    replica)
      : "${MINIRDS_UPSTREAM:?MINIRDS_UPSTREAM required}"
      mkdir -p "$PGDATA"; chown postgres:postgres "$PGDATA"; chmod 0700 "$PGDATA"
      slot="slot_${INSTANCE//-/_}"
      # Drop a stale inactive slot of ours on the upstream, if any.
      PGPASSWORD="$PGPASSWORD" psql -h "$MINIRDS_UPSTREAM" -U postgres -d postgres -Atqc \
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='${slot}' AND NOT active" \
        >/dev/null 2>&1 || true
      if ! gosu postgres env PGPASSWORD="$PGPASSWORD" pg_basebackup -h "$MINIRDS_UPSTREAM" -U postgres \
            -D "$PGDATA" -X stream -R -C -S "$slot" -d "application_name=$INSTANCE"; then
        echo "pg_basebackup failed" >&2
        wipe_pgdata
        exit 1
      fi
      # Clear inherited sync settings so the clone cannot block on the source's standbys.
      echo "synchronous_standby_names = ''" >> "$PGDATA/postgresql.auto.conf"
      echo "cluster_name = '${INSTANCE}'" >> "$PGDATA/postgresql.auto.conf"
      chown -R postgres:postgres "$PGDATA"
      ;;
    restore)
      : "${MINIRDS_RESTORE_PREFIX:?MINIRDS_RESTORE_PREFIX required}"
      mkdir -p "$PGDATA"; chown postgres:postgres "$PGDATA"; chmod 0700 "$PGDATA"
      backup=LATEST
      target=""
      if [ -n "${MINIRDS_RESTORE_TARGET:-}" ]; then
        if ! target=$(date -u -d "$MINIRDS_RESTORE_TARGET" +%Y-%m-%dT%H:%M:%SZ 2>/dev/null); then
          echo "cannot parse MINIRDS_RESTORE_TARGET: $MINIRDS_RESTORE_TARGET" >&2
          exit 1
        fi
        if ! list=$(gosu postgres env WALG_S3_PREFIX="$MINIRDS_RESTORE_PREFIX" wal-g backup-list --detail --json); then
          echo "wal-g backup-list failed" >&2
          exit 1
        fi
        if ! backup=$(printf '%s' "$list" | jq -r --arg t "$target" \
              'def ts: sub("\\.[0-9]+";"") | sub("\\+00:00$";"Z") | fromdateiso8601; [.[] | select((.finish_time | ts) <= ($t | ts))] | sort_by(.finish_time | ts) | last | .backup_name // empty'); then
          echo "failed to parse wal-g backup-list output" >&2
          exit 1
        fi
        if [ -z "$backup" ]; then
          echo "no backup finished before $target" >&2
          exit 1
        fi
      fi
      if ! gosu postgres env WALG_S3_PREFIX="$MINIRDS_RESTORE_PREFIX" wal-g backup-fetch "$PGDATA" "$backup"; then
        echo "wal-g backup-fetch failed" >&2
        wipe_pgdata
        exit 1
      fi
      touch "$PGDATA/recovery.signal"
      {
        echo "restore_command = 'WALG_S3_PREFIX=$MINIRDS_RESTORE_PREFIX wal-g wal-fetch %f %p'"
        if [ -n "$target" ]; then t_pg="${target%Z}"; echo "recovery_target_time = '${t_pg/T/ }+00'"; fi
        echo "recovery_target_action = 'promote'"
        echo "synchronous_standby_names = ''"
        echo "cluster_name = '${INSTANCE}'"
      } >> "$PGDATA/postgresql.auto.conf"
      chown -R postgres:postgres "$PGDATA"
      ;;
    *) echo "unknown MINIRDS_ROLE=$ROLE" >&2; exit 1 ;;
  esac
fi

exec docker-entrypoint.sh "$@"
