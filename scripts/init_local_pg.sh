#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PG_BIN="/opt/homebrew/opt/postgresql@17/bin"
PGDATA="${ROOT_DIR}/.pgdata"
PGSOCK="/tmp/datanexus_pg"
PGPORT="${DATANEXUS_PG_PORT:-55432}"

if [ ! -d "$PG_BIN" ]; then
  echo "PostgreSQL 17 binaries not found at $PG_BIN" >&2
  exit 1
fi

mkdir -p "$PGSOCK"

if [ ! -f "${PGDATA}/PG_VERSION" ]; then
  rm -rf "$PGDATA"
  "$PG_BIN/initdb" -D "$PGDATA" -U datanexus --auth=trust --encoding=UTF8 --locale=C >/dev/null
  echo "Initialized PostgreSQL 17 cluster at ${PGDATA}"
fi

if ! "$PG_BIN/pg_isready" -h 127.0.0.1 -p "$PGPORT" >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "$PGDATA" -l "${PGSOCK}/postgres.log" \
    -o "-k ${PGSOCK} -p ${PGPORT} -h 127.0.0.1" start >/dev/null
  echo "Started PostgreSQL 17 on 127.0.0.1:${PGPORT}"
fi

"$PG_BIN/psql" -h 127.0.0.1 -p "$PGPORT" -U datanexus -d postgres -tc \
  "SELECT 1 FROM pg_database WHERE datname = 'datanexus'" | grep -q 1 || \
  "$PG_BIN/createdb" -h 127.0.0.1 -p "$PGPORT" -U datanexus datanexus

echo "PostgreSQL 17 ready: postgresql+psycopg://datanexus@127.0.0.1:${PGPORT}/datanexus"
