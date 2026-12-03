#!/usr/bin/env bash
set -euo pipefail

echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"

cat >> "$PGDATA/postgresql.conf" <<CONF
wal_level = replica
max_wal_senders = 10
max_replication_slots = 10
hot_standby = on
wal_log_hints = on
max_slot_wal_keep_size = 1GB
CONF
