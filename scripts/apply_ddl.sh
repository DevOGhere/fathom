#!/usr/bin/env bash
# Apply storage DDL to the running stack. Idempotent — safe to run repeatedly
# (this IS the L3 "DDL idempotent, 2x apply" regression path). initdb.d mounts
# only fire on a fresh volume; this applies to an already-running instance.
set -euo pipefail
cd "$(dirname "$0")/.."

# shellcheck disable=SC1091
set -a; source .env; set +a

echo "→ TimescaleDB"
docker exec -i fathom-timescaledb \
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
    < sql/timescaledb_init.sql

echo "→ ClickHouse"
docker exec -i fathom-clickhouse \
    clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" \
    --multiquery < sql/clickhouse_init.sql

echo "DDL applied."
