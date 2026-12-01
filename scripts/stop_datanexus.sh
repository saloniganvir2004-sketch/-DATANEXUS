#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

stop_service() {
  local name="$1"
  local port="$2"
  local pid_file="${ROOT_DIR}/logs/${name}.pid"

  if [ -f "$pid_file" ]; then
    local pid
    pid="$(cat "$pid_file" || true)"
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
      sleep 1
      echo "Stopped ${name} (PID ${pid})"
    fi
    rm -f "$pid_file"
  fi

  local listener_pid
  listener_pid="$(lsof -tiTCP:${port} -sTCP:LISTEN | head -n1 || true)"
  if [ -n "$listener_pid" ]; then
    local cmd
    cmd="$(ps -p "$listener_pid" -o command= 2>/dev/null || true)"
    if [[ "$cmd" == *"datanexus"* ]] || [[ "$cmd" == *"dashboard/app.py"* ]]; then
      kill "$listener_pid" 2>/dev/null || true
      echo "Stopped ${name} listener (PID ${listener_pid})"
    fi
  fi
}

stop_service "api" "${DATANEXUS_API_PORT:-8000}"
stop_service "dashboard" "${DATANEXUS_DASHBOARD_PORT:-8501}"

PG_BIN="/opt/homebrew/opt/postgresql@17/bin"
if [ -d "${ROOT_DIR}/.pgdata" ] && "$PG_BIN/pg_isready" -h 127.0.0.1 -p "${DATANEXUS_PG_PORT:-55432}" >/dev/null 2>&1; then
  "$PG_BIN/pg_ctl" -D "${ROOT_DIR}/.pgdata" stop >/dev/null
  echo "Stopped local PostgreSQL 17 cluster."
fi
