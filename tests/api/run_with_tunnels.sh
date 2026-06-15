#!/usr/bin/env bash
# ==============================================================================
# run_with_tunnels.sh
#
# Opens both tunnels, starts the local backend, runs the API test suite
# against that local backend, then cleans everything up.
#
# Tunnel layout (avoids port conflicts):
#   5432  — reserved for any local Postgres instance
#   5433  — IAP tunnel → Cloud SQL control-plane DB
#   5434  — SSH tunnel  → source RDS (via EC2 bastion)
#
# Usage:
#   chmod +x tests/api/run_with_tunnels.sh
#   ./tests/api/run_with_tunnels.sh                        # run full suite
#   ./tests/api/run_with_tunnels.sh --groups auth,storage  # specific groups
#   ./tests/api/run_with_tunnels.sh --dry-run              # preview only
# ==============================================================================
set -euo pipefail

# ------------------------------------------------------------------------------
# Config — edit these paths/values for your environment
# ------------------------------------------------------------------------------
GCP_PROJECT_ID="atg-event-streaming-platform"
ZONE="asia-south1-a"
BASTION_GCP="sql-bastion"

RDS_BASTION_INSTANCE_ID="i-0b8c101f050b86e4a"   # EC2 instance ID — update if the bastion was recreated
RDS_BASTION_HOST="13.233.102.26"
RDS_BASTION_USER="ec2-user"
RDS_BASTION_KEY="${HOME}/Documents/Atgeir/keys/rds_source_instance_key/batch-bastion-key.pem"
RDS_ENDPOINT="batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com"
AWS_REGION_BASTION="ap-south-1"

LOCAL_CLOUD_SQL_PORT=5433
LOCAL_RDS_PORT=5434
BACKEND_PORT=8080

GOOGLE_APPLICATION_CREDENTIALS="${GOOGLE_APPLICATION_CREDENTIALS:-${HOME}/.config/gcloud/application_default_credentials.json}"
export GOOGLE_APPLICATION_CREDENTIALS

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
BACKEND_DIR="${REPO_ROOT}/ui/backend"
CONFIG_FILE="${SCRIPT_DIR}/test_config.yaml"

CLOUD_SQL_TUNNEL_PID=""
RDS_TUNNEL_PID=""
BACKEND_PID=""

# ------------------------------------------------------------------------------
# Cleanup — kill backend + tunnels on exit (Ctrl+C, error, or normal finish)
# ------------------------------------------------------------------------------
cleanup() {
  echo ""
  echo "Closing local services..."
  [[ -n "$BACKEND_PID"          ]] && kill "$BACKEND_PID"          2>/dev/null && echo "  Backend stopped (PID $BACKEND_PID)"
  [[ -n "$CLOUD_SQL_TUNNEL_PID" ]] && kill "$CLOUD_SQL_TUNNEL_PID" 2>/dev/null && echo "  Cloud SQL tunnel closed (PID $CLOUD_SQL_TUNNEL_PID)"
  [[ -n "$RDS_TUNNEL_PID"       ]] && kill "$RDS_TUNNEL_PID"       2>/dev/null && echo "  RDS tunnel closed (PID $RDS_TUNNEL_PID)"
}
trap cleanup EXIT

# ------------------------------------------------------------------------------
# Backend env vars — same control-plane DB settings used by the local batch flow
# ------------------------------------------------------------------------------
export DB_HOST="127.0.0.1"
export DB_PORT="${LOCAL_CLOUD_SQL_PORT}"
export DB_NAME="atg_eve_str_db"
export DB_USER="atg_eve_str_user"
export DB_PASSWORD="${DB_PASSWORD:-}"
export GCP_PROJECT_ID
export BACKEND_GCP_PROJECT_ID="${GCP_PROJECT_ID}"
export JWT_SECRET="${JWT_SECRET:-b65451ec60d091e3e8f81a7b3c2d6f51259e8f42fa35b55018a36c93db0d9225}"
export BATCH_REPO_ROOT="${REPO_ROOT}"
export REPO_ROOT="${REPO_ROOT}"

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
# 0. Ensure EC2 RDS bastion is running
# ------------------------------------------------------------------------------
echo "==> Checking EC2 RDS bastion state (${RDS_BASTION_INSTANCE_ID})..."
EC2_STATE="$(aws ec2 describe-instances \
  --instance-ids "$RDS_BASTION_INSTANCE_ID" \
  --region "$AWS_REGION_BASTION" \
  --query "Reservations[0].Instances[0].State.Name" \
  --output text 2>/dev/null || echo "unknown")"
echo "    EC2 state: ${EC2_STATE}"

if [[ "$EC2_STATE" == "stopped" ]]; then
  echo "==> Starting EC2 bastion..."
  aws ec2 start-instances --instance-ids "$RDS_BASTION_INSTANCE_ID" --region "$AWS_REGION_BASTION" > /dev/null
  echo "    Waiting for running state (up to 60s)..."
  aws ec2 wait instance-running --instance-ids "$RDS_BASTION_INSTANCE_ID" --region "$AWS_REGION_BASTION"
  echo "    EC2 bastion is running. Waiting 15s for SSH daemon to come up..."
  sleep 15
elif [[ "$EC2_STATE" == "running" ]]; then
  echo "    EC2 bastion already running."
elif [[ "$EC2_STATE" == "unknown" ]]; then
  echo "    WARNING: could not query EC2 state (aws CLI not configured or instance ID wrong)."
  echo "             Check: aws ec2 describe-instances --instance-ids $RDS_BASTION_INSTANCE_ID --region $AWS_REGION_BASTION"
  echo "             Attempting SSH tunnel anyway..."
else
  echo "    WARNING: EC2 bastion is in state '${EC2_STATE}' — SSH tunnel may fail."
  echo "             Start it manually: aws ec2 start-instances --instance-ids $RDS_BASTION_INSTANCE_ID --region $AWS_REGION_BASTION"
fi

# Resolve current public IP of the EC2 bastion (changes on restart if no Elastic IP)
RESOLVED_HOST="$(aws ec2 describe-instances \
  --instance-ids "$RDS_BASTION_INSTANCE_ID" \
  --region "$AWS_REGION_BASTION" \
  --query "Reservations[0].Instances[0].PublicIpAddress" \
  --output text 2>/dev/null || echo "")"
if [[ -n "$RESOLVED_HOST" && "$RESOLVED_HOST" != "None" ]]; then
  if [[ "$RESOLVED_HOST" != "$RDS_BASTION_HOST" ]]; then
    echo "    NOTE: EC2 public IP changed from ${RDS_BASTION_HOST} to ${RESOLVED_HOST} (update RDS_BASTION_HOST if permanent)"
  fi
  RDS_BASTION_HOST="$RESOLVED_HOST"
fi
echo "    EC2 bastion host: ${RDS_BASTION_HOST}"

# ------------------------------------------------------------------------------
# 0b. Kill any stale processes holding the tunnel ports from previous runs
# ------------------------------------------------------------------------------
for port in "$LOCAL_CLOUD_SQL_PORT" "$LOCAL_RDS_PORT"; do
  stale_pids="$(lsof -ti tcp:"$port" 2>/dev/null || true)"
  if [[ -n "$stale_pids" ]]; then
    echo "==> Killing stale process(es) on port ${port}: ${stale_pids}"
    echo "$stale_pids" | xargs kill -9 2>/dev/null || true
    sleep 1
  fi
done

# ------------------------------------------------------------------------------
# 1. Cloud SQL IAP tunnel (port 5433)
# ------------------------------------------------------------------------------
echo "==> Resolving Cloud SQL private IP..."
CLOUD_SQL_IP="$(gcloud sql instances describe atg-eve-str-pg-control-plane-db \
  --project="$GCP_PROJECT_ID" --format="value(ipAddresses[0].ipAddress)")"
echo "    Cloud SQL private IP: ${CLOUD_SQL_IP}"

echo "==> Opening Cloud SQL IAP tunnel → ${CLOUD_SQL_IP}:5432 on localhost:${LOCAL_CLOUD_SQL_PORT}..."
gcloud compute ssh "$BASTION_GCP" \
  --project="$GCP_PROJECT_ID" \
  --zone="$ZONE" \
  --tunnel-through-iap \
  -- -L "${LOCAL_CLOUD_SQL_PORT}:${CLOUD_SQL_IP}:5432" -N &
CLOUD_SQL_TUNNEL_PID=$!
echo "    Cloud SQL tunnel PID: ${CLOUD_SQL_TUNNEL_PID}"

# ------------------------------------------------------------------------------
# 2. Source RDS SSH tunnel (port 5434)
# ------------------------------------------------------------------------------
echo "==> Opening RDS SSH tunnel → ${RDS_ENDPOINT}:5432 on localhost:${LOCAL_RDS_PORT}..."
ssh -i "$RDS_BASTION_KEY" \
  -L "${LOCAL_RDS_PORT}:${RDS_ENDPOINT}:5432" \
  -N \
  -o StrictHostKeyChecking=no \
  -o ExitOnForwardFailure=yes \
  -o ServerAliveInterval=30 \
  -o ServerAliveCountMax=6 \
  -o ConnectTimeout=15 \
  "${RDS_BASTION_USER}@${RDS_BASTION_HOST}" &
RDS_TUNNEL_PID=$!
echo "    RDS tunnel PID: ${RDS_TUNNEL_PID}"

# ------------------------------------------------------------------------------
# 3. Wait for both tunnels to be ready (local port bound)
# ------------------------------------------------------------------------------
echo "==> Waiting for tunnel local ports to be ready..."
for port in "$LOCAL_CLOUD_SQL_PORT" "$LOCAL_RDS_PORT"; do
  for i in $(seq 1 15); do
    if nc -z 127.0.0.1 "$port" 2>/dev/null; then
      echo "    localhost:${port} — local port bound"
      break
    fi
    if [[ $i -eq 15 ]]; then
      echo ""
      echo "ERROR: localhost:${port} not ready after 15s."
      if [[ "$port" -eq "$LOCAL_CLOUD_SQL_PORT" ]]; then
        echo "  Cloud SQL tunnel failed. Check:"
        echo "    1. GCP bastion VM is running:  gcloud compute instances list --project=$GCP_PROJECT_ID"
        echo "    2. IAP tunnel access:          gcloud compute instances get-iam-policy $BASTION_GCP --project=$GCP_PROJECT_ID"
        echo "    3. Run manually:               gcloud compute ssh $BASTION_GCP --project=$GCP_PROJECT_ID --zone=$ZONE --tunnel-through-iap -- -L ${LOCAL_CLOUD_SQL_PORT}:${CLOUD_SQL_IP}:5432 -N"
      else
        echo "  RDS SSH tunnel failed. Check:"
        echo "    1. EC2 bastion is running:     aws ec2 describe-instances --instance-ids $RDS_BASTION_INSTANCE_ID --region $AWS_REGION_BASTION --query 'Reservations[0].Instances[0].State.Name'"
        echo "    2. EC2 public IP is correct:   current=$RDS_BASTION_HOST"
        echo "    3. SSH key exists:             ls -la $RDS_BASTION_KEY"
        echo "    4. Run manually:               ssh -i $RDS_BASTION_KEY -L ${LOCAL_RDS_PORT}:${RDS_ENDPOINT}:5432 -N ${RDS_BASTION_USER}@${RDS_BASTION_HOST}"
      fi
      exit 1
    fi
    sleep 1
  done
done

# ------------------------------------------------------------------------------
# 3b. Verify end-to-end RDS connectivity through the tunnel using pg_isready
#     nc -z only checks the local SSH port is bound — the SSH process creates
#     the listener immediately, before the first connection to RDS is attempted.
#     pg_isready speaks the PostgreSQL handshake so it actually tests the full
#     path: local port → SSH tunnel → EC2 bastion → RDS.
# ------------------------------------------------------------------------------
echo "==> Verifying end-to-end RDS connectivity through tunnel (port ${LOCAL_RDS_PORT})..."
RDS_E2E_OK=false

if command -v pg_isready &>/dev/null; then
  for i in $(seq 1 10); do
    PG_OUT="$(pg_isready -h 127.0.0.1 -p "$LOCAL_RDS_PORT" -t 10 2>&1)"
    PG_RC=$?
    if [[ $PG_RC -eq 0 ]]; then
      RDS_E2E_OK=true
      echo "    pg_isready: ${PG_OUT}"
      break
    fi
    echo "    attempt ${i}/10: ${PG_OUT}"
    sleep 3
  done
else
  echo "    pg_isready not found — skipping deep check (install postgresql-client to enable)"
  RDS_E2E_OK=true   # assume OK; nc-z already confirmed the local port is bound
fi

if [[ "$RDS_E2E_OK" == "false" ]]; then
  echo ""
  echo "ERROR: RDS is not responding on localhost:${LOCAL_RDS_PORT} after 20s."
  echo ""
  echo "  Tunnel:   ${RDS_BASTION_USER}@${RDS_BASTION_HOST} → ${RDS_ENDPOINT}:5432"
  echo "  SSH PID:  ${RDS_TUNNEL_PID} ($(ps -p "$RDS_TUNNEL_PID" -o state= 2>/dev/null || echo 'not running'))"
  echo ""
  echo "  Things to check:"
  echo "    1. Verify the SSH tunnel process is still alive:"
  echo "       kill -0 ${RDS_TUNNEL_PID} && echo alive || echo dead"
  echo "    2. Test the SSH connection directly (without port forward):"
  echo "       ssh -i ${RDS_BASTION_KEY} -o StrictHostKeyChecking=no ${RDS_BASTION_USER}@${RDS_BASTION_HOST} echo ok"
  echo "    3. From the EC2 bastion, confirm RDS is reachable:"
  echo "       ssh -i ${RDS_BASTION_KEY} ${RDS_BASTION_USER}@${RDS_BASTION_HOST} 'nc -zv ${RDS_ENDPOINT} 5432'"
  echo "    4. Check RDS security group allows port 5432 inbound from the EC2 bastion's SG"
  echo "    5. Confirm RDS is 'available' in AWS console (not 'stopped' or 'starting')"
  echo ""
  echo "  Continue anyway (validate_db / batch_conn tests will fail)? [y/N]"
  read -r confirm
  if [[ "$confirm" != "y" && "$confirm" != "Y" ]]; then
    exit 1
  fi
else
  echo "    RDS end-to-end connectivity confirmed."
fi

# ------------------------------------------------------------------------------
# 4. Start the local backend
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
  > /tmp/uvicorn_api_test.log 2>&1 &
BACKEND_PID=$!
echo "    uvicorn PID: ${BACKEND_PID}  (logs → /tmp/uvicorn_api_test.log)"

echo "==> Waiting for backend health check on localhost:${BACKEND_PORT}..."
for i in $(seq 1 30); do
  if curl -sf "http://127.0.0.1:${BACKEND_PORT}/health" > /dev/null 2>&1 || \
     curl -sf "http://127.0.0.1:${BACKEND_PORT}/api/v1/health" > /dev/null 2>&1; then
    echo "    Backend ready."
    break
  fi
  if ! kill -0 "$BACKEND_PID" 2>/dev/null; then
    echo ""
    echo "ERROR: uvicorn exited during startup. Last log lines:"
    tail -30 /tmp/uvicorn_api_test.log
    exit 1
  fi
  if [[ $i -eq 30 ]]; then
    echo ""
    echo "WARNING: health endpoint not responding after 30s."
    echo "  Check: tail -50 /tmp/uvicorn_api_test.log"
    exit 1
  fi
  sleep 1
done

# ------------------------------------------------------------------------------
# 5. Run the test suite (pass any extra args through, e.g. --groups, --dry-run)
# ------------------------------------------------------------------------------
echo ""
echo "==> Running API test suite against local backend..."
echo "    GOOGLE_APPLICATION_CREDENTIALS=${GOOGLE_APPLICATION_CREDENTIALS}"
echo ""

cd "$REPO_ROOT"
python tests/api/run_tests.py --config "$CONFIG_FILE" --base-url "http://127.0.0.1:${BACKEND_PORT}" "$@"
