#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR${PYTHONPATH:+:$PYTHONPATH}"

mkdir -p logs

API_HOST="${DATANEXUS_API_HOST:-127.0.0.1}"
API_PORT="${DATANEXUS_API_PORT:-8000}"
DASH_HOST="127.0.0.1"
DASH_PORT="${DATANEXUS_DASHBOARD_PORT:-8501}"

wait_for_http() {
  local url="$1"
  local attempts="$2"
  for _ in $(seq 1 "$attempts"); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

echo "1/4 Ensuring local PostgreSQL 17 cluster is running..."
bash "${ROOT_DIR}/scripts/init_local_pg.sh"

echo "2/4 Generating sample datasets if missing..."
if [ ! -f "${ROOT_DIR}/data/raw_samples/orders_batch.csv" ]; then
  "${ROOT_DIR}/.venv/bin/python" "${ROOT_DIR}/scripts/generate_sample_data.py"
fi

echo "3/4 Checking FastAPI backend on http://${API_HOST}:${API_PORT}..."
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home}"
export SPARK_LOCAL_IP="127.0.0.1"

if curl -sf "http://${API_HOST}:${API_PORT}/api/v1/health" >/dev/null 2>&1; then
  EXISTING_API_PID="$(lsof -tiTCP:${API_PORT} -sTCP:LISTEN | head -n1 || true)"
  if [ -n "$EXISTING_API_PID" ]; then
    echo "$EXISTING_API_PID" > "${ROOT_DIR}/logs/api.pid"
  fi
  echo "  FastAPI already healthy (PID ${EXISTING_API_PID:-unknown}); skipping duplicate launch."
else
  if lsof -tiTCP:${API_PORT} -sTCP:LISTEN >/dev/null 2>&1; then
    echo "ERROR: Port ${API_PORT} is already in use by an unhealthy/unrelated process." >&2
    lsof -nP -iTCP:${API_PORT} -sTCP:LISTEN >&2 || true
    exit 1
  fi
  nohup "${ROOT_DIR}/.venv/bin/uvicorn" datanexus.api.app:app \
    --host "$API_HOST" --port "$API_PORT" > "${ROOT_DIR}/logs/api.log" 2>&1 &
  API_PID=$!
  echo "$API_PID" > "${ROOT_DIR}/logs/api.pid"
  if ! wait_for_http "http://${API_HOST}:${API_PORT}/api/v1/health" 20; then
    echo "ERROR: FastAPI failed health check on port ${API_PORT}. Check logs/api.log." >&2
    exit 1
  fi
  echo "  FastAPI started and verified healthy (PID ${API_PID})."
fi

echo "4/4 Checking Streamlit dashboard on http://${DASH_HOST}:${DASH_PORT}..."
if curl -sf "http://${DASH_HOST}:${DASH_PORT}" >/dev/null 2>&1; then
  EXISTING_DASH_PID="$(lsof -tiTCP:${DASH_PORT} -sTCP:LISTEN | head -n1 || true)"
  if [ -n "$EXISTING_DASH_PID" ]; then
    echo "$EXISTING_DASH_PID" > "${ROOT_DIR}/logs/dashboard.pid"
  fi
  echo "  Streamlit already healthy (PID ${EXISTING_DASH_PID:-unknown}); skipping duplicate launch."
else
  if lsof -tiTCP:${DASH_PORT} -sTCP:LISTEN >/dev/null 2>&1; then
    echo "ERROR: Port ${DASH_PORT} is already in use by an unrelated process." >&2
    lsof -nP -iTCP:${DASH_PORT} -sTCP:LISTEN >&2 || true
    exit 1
  fi
  nohup "${ROOT_DIR}/.venv/bin/streamlit" run "${ROOT_DIR}/dashboard/app.py" \
    --server.port "$DASH_PORT" --server.address "$DASH_HOST" --server.headless true \
    > "${ROOT_DIR}/logs/dashboard.log" 2>&1 &
  DASH_PID=$!
  echo "$DASH_PID" > "${ROOT_DIR}/logs/dashboard.pid"
  if ! wait_for_http "http://${DASH_HOST}:${DASH_PORT}" 20; then
    echo "ERROR: Streamlit failed health check on port ${DASH_PORT}. Check logs/dashboard.log." >&2
    exit 1
  fi
  echo "  Streamlit started and verified healthy (PID ${DASH_PID})."
fi

echo "DATANEXUS is running:"
echo "  FastAPI Docs : http://${API_HOST}:${API_PORT}/docs"
echo "  Dashboard UI : http://${DASH_HOST}:${DASH_PORT}"
