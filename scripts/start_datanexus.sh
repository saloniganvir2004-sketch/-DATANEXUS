#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p logs

echo "1/4 Ensuring local PostgreSQL 17 cluster is running..."
bash "${ROOT_DIR}/scripts/init_local_pg.sh"

echo "2/4 Generating sample datasets if missing..."
if [ ! -f "${ROOT_DIR}/data/raw_samples/orders_batch.csv" ]; then
  "${ROOT_DIR}/.venv/bin/python" "${ROOT_DIR}/scripts/generate_sample_data.py"
fi

echo "3/4 Starting FastAPI backend on http://127.0.0.1:8000..."
export JAVA_HOME="${JAVA_HOME:-/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home}"
export SPARK_LOCAL_IP="127.0.0.1"
nohup "${ROOT_DIR}/.venv/bin/uvicorn" datanexus.api.app:app \
  --host 127.0.0.1 --port 8000 > "${ROOT_DIR}/logs/api.log" 2>&1 &
echo $! > "${ROOT_DIR}/logs/api.pid"

sleep 2

echo "4/4 Starting Streamlit dashboard on http://127.0.0.1:8501..."
nohup "${ROOT_DIR}/.venv/bin/streamlit" run "${ROOT_DIR}/dashboard/app.py" \
  --server.port 8501 --server.address 127.0.0.1 --server.headless true \
  > "${ROOT_DIR}/logs/dashboard.log" 2>&1 &
echo $! > "${ROOT_DIR}/logs/dashboard.pid"

echo "DATANEXUS is running:"
echo "  FastAPI Docs : http://127.0.0.1:8000/docs"
echo "  Dashboard UI : http://127.0.0.1:8501"
