#!/usr/bin/env bash
# ==============================================================================
# run_batch_dag_test_local.sh
#
# Local-backend fallback for test_batch_dag_flow.py.
#
# What this script does:
#   1. Opens the Cloud SQL IAP tunnel (localhost:5433 → Cloud SQL)
#   2. Exports the required backend env vars (DB_*, JWT_SECRET, etc.)
#   3. Starts the FastAPI backend via uvicorn on localhost:8080
#   4. Waits until the backend health check passes
#   5. Runs test_batch_dag_flow.py --local [any extra args you pass]
#   6. Cleans up uvicorn + tunnel on exit (Ctrl+C or error)
#
# Usage:
#   chmod +x tests/api/run_batch_dag_test_local.sh
#
#   ./tests/api/run_batch_dag_test_local.sh                     # generate + deploy all jobs
#   ./tests/api/run_batch_dag_test_local.sh --generate-only     # generate only
#   ./tests/api/run_batch_dag_test_local.sh --dry-run           # preview without HTTP calls
#   ./tests/api/run_batch_dag_test_local.sh \
#       --trigger d0000000-0000-0000-0000-000000000004          # generate, deploy, trigger
#
# Prerequisites:
#   • gcloud auth application-default login   (ADC set up)
#   • GCP IAP tunnel access to sql-bastion    (see docs/api-test-suite.md)
#   • pip install -r ui/backend/requirements.txt   (backend deps)
#   • DB_PASSWORD set here or exported in your shell
#
# One-command entry point from repo root:
#   make batch-dags-deploy
#
# ==============================================================================
set -euo pipefail

# ------------------------------------------------------------------------------
# Config
# ------------------------------------------------------------------------------
GCP_PROJECT_ID="atg-event-streaming-platform"
ZONE="asia-south1-a"
BASTION_GCP="sql-bastion"
CLOUD_SQL_DB_INSTANCE="atg-eve-str-pg-control-plane-db"

LOCAL_CLOUD_SQL_PORT=5433
BACKEND_PORT=8080

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
BACKEND_DIR="${REPO_ROOT}/ui/backend"
CONFIG_FILE="${SCRIPT_DIR}/test_config.yaml"

# ------------------------------------------------------------------------------
# Backend env vars — edit DB_PASSWORD or set it in your shell before running.
# JWT_SECRET is a dev-only value; replace with your Secret Manager secret ID
# via JWT_SECRET_SECRET_ID if you want to match production behaviour.
# ------------------------------------------------------------------------------
export DB_HOST="127.0.0.1"
export DB_PORT="${LOCAL_CLOUD_SQL_PORT}"
export DB_NAME="atg_eve_str_db"
export DB_USER="atg_eve_str_user"
export DB_PASSWORD="${DB_PASSWORD:-}"       # set this in your shell: export DB_PASSWORD=...
export GCP_PROJECT_ID
export BACKEND_GCP_PROJECT_ID="${GCP_PROJECT_ID}"
export GOOGLE_APPLICATION_CREDENTIALS="${GOOGLE_APPLICATION_CREDENTIALS:-${HOME}/.config/gcloud/application_default_credentials.json}"
export JWT_SECRET="${JWT_SECRET:-b65451ec60d091e3e8f81a7b3c2d6f51259e8f42fa35b55018a36c93db0d9225}"
export BATCH_TEST_BYPASS_AUTH="${BATCH_TEST_BYPASS_AUTH:-1}"
export BATCH_REPO_ROOT="${REPO_ROOT}"
export REPO_ROOT="${REPO_ROOT}"

CLOUD_SQL_TUNNEL_PID=""
BACKEND_PID=""

# ------------------------------------------------------------------------------
# Cleanup — kill uvicorn + tunnel on exit
# ------------------------------------------------------------------------------
cleanup() {
  echo ""
  echo "==> Shutting down..."
  if [[ -n "$BACKEND_PID" ]]; then
    kill "$BACKEND_PID" 2>/dev/null && echo "    backend stopped (PID $BACKEND_PID)" || true
  fi
  if [[ -n "$CLOUD_SQL_TUNNEL_PID" ]]; then
    kill "$CLOUD_SQL_TUNNEL_PID" 2>/dev/null && echo "    Cloud SQL tunnel closed (PID $CLOUD_SQL_TUNNEL_PID)" || true
  fi
}
trap cleanup EXIT

# ------------------------------------------------------------------------------
# Guard: DB_PASSWORD — fall back to test_config.yaml infra.db.password
# ------------------------------------------------------------------------------
if [[ -z "$DB_PASSWORD" ]]; then
  echo "==> DB_PASSWORD not set — reading from test_config.yaml (infra.db.password)..."
  DB_PASSWORD="$(python3 -c "
import yaml, sys
cfg = yaml.safe_load(open('${CONFIG_FILE}'))
pw = (cfg.get('infra') or {}).get('db') or {}
pw = pw.get('password') or ''
if not pw:
    print('ERROR: infra.db.password is blank in test_config.yaml', file=sys.stderr)
    sys.exit(1)
print(pw)
" 2>&1)" || { echo "$DB_PASSWORD"; exit 1; }
  export DB_PASSWORD
  echo "    DB_PASSWORD loaded from test_config.yaml"
fi

export CONTROL_PLANE_PG_URL="postgresql://${DB_USER}:${DB_PASSWORD}@${DB_HOST}:${DB_PORT}/${DB_NAME}"

# ------------------------------------------------------------------------------
# 1. Cloud SQL IAP tunnel (port 5433)
# ------------------------------------------------------------------------------
echo "==> Resolving Cloud SQL private IP..."
CLOUD_SQL_IP="$(gcloud sql instances describe "${CLOUD_SQL_DB_INSTANCE}" \
  --project="${GCP_PROJECT_ID}" --format="value(ipAddresses[0].ipAddress)")"
echo "    Cloud SQL IP: ${CLOUD_SQL_IP}"

echo "==> Opening Cloud SQL IAP tunnel → ${CLOUD_SQL_IP}:5432 on localhost:${LOCAL_CLOUD_SQL_PORT}..."
gcloud compute ssh "${BASTION_GCP}" \
  --project="${GCP_PROJECT_ID}" \
  --zone="${ZONE}" \
  --tunnel-through-iap \
  -- -L "${LOCAL_CLOUD_SQL_PORT}:${CLOUD_SQL_IP}:5432" -N &
CLOUD_SQL_TUNNEL_PID=$!
echo "    Tunnel PID: ${CLOUD_SQL_TUNNEL_PID}"

echo "==> Waiting for Cloud SQL tunnel to bind on localhost:${LOCAL_CLOUD_SQL_PORT}..."
for i in $(seq 1 20); do
  if nc -z 127.0.0.1 "${LOCAL_CLOUD_SQL_PORT}" 2>/dev/null; then
    echo "    localhost:${LOCAL_CLOUD_SQL_PORT} ready"
    break
  fi
  if [[ $i -eq 20 ]]; then
    echo "ERROR: Cloud SQL tunnel not ready after 20s."
    echo "  Check that sql-bastion is running and you have IAP access:"
    echo "    gcloud compute instances list --project=${GCP_PROJECT_ID}"
    exit 1
  fi
  sleep 1
done

# ------------------------------------------------------------------------------
# 2. Start the local backend
# ------------------------------------------------------------------------------
if ! command -v uvicorn &>/dev/null; then
  echo "ERROR: uvicorn not found. Install backend deps first:"
  echo "  pip install -r ui/backend/requirements.txt"
  exit 1
fi

echo ""
echo "==> Starting backend (uvicorn) on localhost:${BACKEND_PORT}..."
echo "    DB_HOST=${DB_HOST}  DB_PORT=${DB_PORT}  DB_NAME=${DB_NAME}  DB_USER=${DB_USER}"
echo "    GOOGLE_APPLICATION_CREDENTIALS=${GOOGLE_APPLICATION_CREDENTIALS}"
echo ""

cd "${BACKEND_DIR}"
uvicorn app.main:app --host 127.0.0.1 --port "${BACKEND_PORT}" \
  --log-level info \
  > /tmp/uvicorn_batch_test.log 2>&1 &
BACKEND_PID=$!
echo "    uvicorn PID: ${BACKEND_PID}  (logs → /tmp/uvicorn_batch_test.log)"

echo "==> Waiting for backend health check on localhost:${BACKEND_PORT}..."
for i in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:${BACKEND_PORT}/health" > /dev/null 2>&1 || \
     curl -sf "http://127.0.0.1:${BACKEND_PORT}/api/v1/health" > /dev/null 2>&1; then
    echo "    Backend ready."
    break
  fi
  # Also bail early if uvicorn died during startup
  if ! kill -0 "$BACKEND_PID" 2>/dev/null; then
    echo ""
    echo "ERROR: uvicorn exited during startup. Last log lines:"
    tail -30 /tmp/uvicorn_batch_test.log
    exit 1
  fi
  if [[ $i -eq 30 ]]; then
    echo ""
    echo "WARNING: health endpoint not responding after 30s — continuing anyway."
    echo "  If the test fails immediately, check: tail -50 /tmp/uvicorn_batch_test.log"
  fi
  sleep 1
done

# ------------------------------------------------------------------------------
# 3. Run the test
# ------------------------------------------------------------------------------
echo ""
echo "==> Running test_batch_dag_flow.py --local ..."
echo ""

cd "${REPO_ROOT}"
python tests/api/test_batch_dag_flow.py \
  --config "${CONFIG_FILE}" \
  --local \
  "$@"
