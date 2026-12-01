#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

for name in api dashboard; do
  PID_FILE="${ROOT_DIR}/logs/${name}.pid"
  if [ -f "$PID_FILE" ]; then
    PID="$(cat "$PID_FILE")"
    if kill -0 "$PID" 2>/dev/null; then
      kill "$PID"
      echo "Stopped ${name} (PID ${PID})"
    fi
    rm -f "$PID_FILE"
  fi
done

PG_BIN="/opt/homebrew/opt/postgresql@17/bin"
if [ -d "${ROOT_DIR}/.pgdata" ] && "$PG_BIN/pg_isready" -h 127.0.0.1 -p "${DATANEXUS_PG_PORT:-55432}" >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "${ROOT_DIR}/.pgdata" stop >/dev/null
  echo "Stopped local PostgreSQL 17 cluster."
fi
