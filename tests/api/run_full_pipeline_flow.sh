#!/usr/bin/env bash
set -euo pipefail

# ==============================================================================
# run_full_pipeline_flow.sh
#
# UI-flow-oriented local runner for both streaming and batch pipeline setup.
#
# Current behavior:
#   - skips signup/login and uses a locally-minted dev JWT
#   - follows the intended UI step order
#   - checkpoints progress by UI step
#   - applies post-deploy streaming config where the backend requires pipeline_id
#
# Notes:
#   - some desired UI steps still have no first-class backend draft endpoint
#   - those steps are checkpointed as "captured" and applied later when possible
# ==============================================================================

GCP_PROJECT_ID="atg-event-streaming-platform"
ZONE="asia-south1-a"
BASTION_GCP="sql-bastion"
RDS_BASTION_INSTANCE_ID="i-0b8c101f050b86e4a"
RDS_BASTION_HOST="13.233.102.26"
RDS_BASTION_USER="ec2-user"
RDS_BASTION_KEY="${HOME}/Documents/Atgeir/keys/rds_source_instance_key/batch-bastion-key.pem"
RDS_ENDPOINT="batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com"
AWS_REGION_BASTION="ap-south-1"
LOCAL_CLOUD_SQL_PORT=5433
LOCAL_RDS_PORT=5434
BACKEND_PORT=8080

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
BACKEND_DIR="${REPO_ROOT}/ui/backend"
CONFIG_FILE="${SCRIPT_DIR}/test_config.yaml"
STATE_FILE="${STATE_FILE:-${SCRIPT_DIR}/.run_full_pipeline_flow_state.json}"

RUN_STREAMING=1
RUN_BATCH=1
RUN_API=0
DRY_RUN=0
RESET_STATE=0

STREAMING_TIMEOUT_SECONDS="${STREAMING_TIMEOUT_SECONDS:-1800}"
STREAMING_DEPLOYMENT_ID="${STREAMING_DEPLOYMENT_ID:-streaming-deploy-$(date +%Y%m%d%H%M%S)}"
STREAMING_SCHEDULER_CRON="${STREAMING_SCHEDULER_CRON:-*/5 * * * *}"
STREAMING_SCHEDULER_TIMEZONE="${STREAMING_SCHEDULER_TIMEZONE:-UTC}"
STREAMING_BUCKET_PREFIX="${STREAMING_BUCKET_PREFIX:-streaming-source}"
STREAMING_SOURCE_BUCKET_NAME="${STREAMING_SOURCE_BUCKET_NAME:-}"

FLOW_USER_EMAIL="${FLOW_USER_EMAIL:-}"
API_GROUPS="${API_GROUPS:-auth,infra,storage,validate,deployments,batch_conn,batch_jobs,batch_tables,batch_dags,batch_trigger,pipelines,run_logs}"

CLOUD_SQL_TUNNEL_PID=""
RDS_TUNNEL_PID=""
BACKEND_PID=""
HTTP_AUTH_TOKEN=""
BASE_URL=""

usage() {
  cat <<EOF
Usage: bash tests/api/run_full_pipeline_flow.sh [options]

Options:
  --config PATH         Override test_config.yaml path
  --state-file PATH     Override checkpoint state file
  --reset-state         Delete saved progress and start from scratch
  --skip-streaming      Skip streaming flow
  --skip-batch          Skip batch flow
  --run-api             Run tests/api/run_tests.py after the wizard flows
  --api-groups GROUPS   Comma-separated groups for tests/api/run_tests.py
  --dry-run             Print actions without making HTTP calls
  --help                Show this help

Relevant environment overrides:
  FLOW_USER_EMAIL
  STREAMING_DEPLOYMENT_ID
  STREAMING_SCHEDULER_CRON
  STREAMING_SCHEDULER_TIMEZONE
  STREAMING_SOURCE_BUCKET_NAME
  STREAMING_SQS_QUEUE_URL
  STREAMING_AWS_ACCESS_KEY_ID
  STREAMING_AWS_SECRET_ACCESS_KEY
  STREAMING_PUBSUB_TOPIC
  STREAMING_BQ_PROJECT
  STREAMING_BQ_DATASET
  STREAMING_BQ_TABLE
  STREAMING_CONTRACT_SERVICE_NAME
  STATE_FILE
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --config)
      CONFIG_FILE="$2"
      shift 2
      ;;
    --state-file)
      STATE_FILE="$2"
      shift 2
      ;;
    --reset-state)
      RESET_STATE=1
      shift
      ;;
    --skip-streaming)
      RUN_STREAMING=0
      shift
      ;;
    --skip-batch)
      RUN_BATCH=0
      shift
      ;;
    --run-api)
      RUN_API=1
      shift
      ;;
    --api-groups)
      API_GROUPS="$2"
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage
      exit 1
      ;;
  esac
done

log() {
  printf '==> %s\n' "$*"
}

note() {
  printf '    %s\n' "$*"
}

cleanup() {
  echo ""
  echo "Closing local services..."
  [[ -n "$BACKEND_PID" ]] && kill "$BACKEND_PID" 2>/dev/null && echo "  Backend stopped (PID $BACKEND_PID)"
  [[ -n "$CLOUD_SQL_TUNNEL_PID" ]] && kill "$CLOUD_SQL_TUNNEL_PID" 2>/dev/null && echo "  Cloud SQL tunnel closed (PID $CLOUD_SQL_TUNNEL_PID)"
  [[ -n "$RDS_TUNNEL_PID" ]] && kill "$RDS_TUNNEL_PID" 2>/dev/null && echo "  RDS tunnel closed (PID $RDS_TUNNEL_PID)"
}
trap cleanup EXIT

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "ERROR: required command not found: $1" >&2
    exit 1
  fi
}

yaml_get() {
  local dot_path="$1"
  python3 - "$CONFIG_FILE" "$dot_path" <<'PY'
import json
import sys
from pathlib import Path
try:
    import yaml
except ImportError:
    print("", end="")
    sys.exit(0)

path = Path(sys.argv[1])
dot_path = sys.argv[2]
if not path.exists():
    print("", end="")
    sys.exit(0)
data = yaml.safe_load(path.read_text()) or {}
val = data
for part in dot_path.split("."):
    if isinstance(val, dict):
        val = val.get(part)
    else:
        val = None
        break
if val is None:
    print("", end="")
elif isinstance(val, bool):
    print("true" if val else "false")
elif isinstance(val, (dict, list)):
    print(json.dumps(val))
else:
    print(val)
PY
}

json_minify() {
  python3 - <<'PY'
import json, sys
data = sys.stdin.read().strip()
if not data:
    print("", end="")
else:
    print(json.dumps(json.loads(data), separators=(",", ":")))
PY
}

json_field() {
  local field="$1"
  python3 - "$field" <<'PY'
import json, sys
field = sys.argv[1]
raw = sys.stdin.read().strip()
if not raw:
    print("", end="")
    sys.exit(0)
data = json.loads(raw)
val = data
for part in field.split("."):
    if isinstance(val, dict):
        val = val.get(part)
    elif isinstance(val, list):
        try:
          val = val[int(part)]
        except Exception:
          val = None
          break
    else:
        val = None
        break
if val is None:
    print("", end="")
elif isinstance(val, bool):
    print("true" if val else "false")
elif isinstance(val, (dict, list)):
    print(json.dumps(val))
else:
    print(val)
PY
}

json_length() {
  python3 - <<'PY'
import json, sys
raw = sys.stdin.read().strip()
if not raw:
    print(0)
    sys.exit(0)
val = json.loads(raw)
if isinstance(val, (list, dict)):
    print(len(val))
else:
    print(0)
PY
}

state_init() {
  mkdir -p "$(dirname "$STATE_FILE")"
  if [[ "$RESET_STATE" -eq 1 && -f "$STATE_FILE" ]]; then
    rm -f "$STATE_FILE"
  fi
  if [[ ! -f "$STATE_FILE" ]]; then
    printf '%s\n' '{"version":1,"steps":{},"meta":{},"streaming":{},"batch":{}}' > "$STATE_FILE"
  fi
}

state_get() {
  local dot_path="$1"
  python3 - "$STATE_FILE" "$dot_path" <<'PY'
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
dot_path = sys.argv[2]
if not path.exists():
    print("", end="")
    sys.exit(0)
data = json.loads(path.read_text() or "{}")
val = data
for part in dot_path.split("."):
    if isinstance(val, dict):
        val = val.get(part)
    else:
        val = None
        break
if val is None:
    print("", end="")
elif isinstance(val, bool):
    print("true" if val else "false")
elif isinstance(val, (dict, list)):
    print(json.dumps(val))
else:
    print(val)
PY
}

state_set() {
  local dot_path="$1"
  local value="${2:-}"
  python3 - "$STATE_FILE" "$dot_path" "$value" <<'PY'
import json
import sys
from pathlib import Path

path = Path(sys.argv[1])
dot_path = sys.argv[2]
raw_value = sys.argv[3]

if path.exists():
    data = json.loads(path.read_text() or "{}")
else:
    data = {"version": 1, "steps": {}, "meta": {}, "streaming": {}, "batch": {}}

try:
    value = json.loads(raw_value)
except json.JSONDecodeError:
    value = raw_value

cur = data
parts = dot_path.split(".")
for part in parts[:-1]:
    nxt = cur.get(part)
    if not isinstance(nxt, dict):
        nxt = {}
        cur[part] = nxt
    cur = nxt
cur[parts[-1]] = value
path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")
PY
}

state_mark_step() {
  local step="$1"
  local status="$2"
  local detail="${3:-}"
  local now
  now="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  state_set "steps.${step}.status" "\"${status}\""
  state_set "steps.${step}.updated_at" "\"${now}\""
  if [[ -n "$detail" ]]; then
    state_set "steps.${step}.detail" "\"${detail}\""
  fi
  if [[ "$status" == "done" ]]; then
    state_set "steps.${step}.completed_at" "\"${now}\""
  fi
}

run_checkpointed_step() {
  local step="$1"
  local label="$2"
  shift 2

  if [[ "$(state_get "steps.${step}.status")" == "done" ]]; then
    log "Skipping ${label} (already completed in ${STATE_FILE})"
    return 0
  fi

  state_mark_step "$step" "running" "$label"
  state_set "meta.last_step" "\"${step}\""
  state_set "meta.last_step_label" "\"${label}\""
  log "${label}"

  if "$@"; then
    state_mark_step "$step" "done" "$label"
    state_set "meta.last_successful_step" "\"${step}\""
    state_set "meta.last_failed_step" "\"\""
    return 0
  fi

  state_mark_step "$step" "failed" "$label"
  state_set "meta.last_failed_step" "\"${step}\""
  return 1
}

print_resume_hint() {
  note "Checkpoint file: ${STATE_FILE}"
  local failed_step last_step
  failed_step="$(state_get "meta.last_failed_step")"
  last_step="$(state_get "meta.last_successful_step")"
  [[ -n "$failed_step" ]] && note "Last failed step: ${failed_step}"
  [[ -n "$last_step" ]] && note "Last successful step: ${last_step}"
}

python_json_request() {
  local method="$1"
  local url="$2"
  local body_json="${3:-}"
  local auth_token="${4:-}"
  python3 - "$method" "$url" "$body_json" "$auth_token" <<'PY'
import json
import sys
import urllib.request
import urllib.error

method, url, body_json, auth_token = sys.argv[1:5]
headers = {"Content-Type": "application/json", "Accept": "application/json"}
if auth_token:
    headers["Authorization"] = f"Bearer {auth_token}"
payload = body_json.encode() if body_json else None
req = urllib.request.Request(url, data=payload, headers=headers, method=method)
try:
    with urllib.request.urlopen(req, timeout=180) as resp:
        body = resp.read().decode()
        print(json.dumps({"status": resp.status, "body": body}))
except urllib.error.HTTPError as exc:
    body = exc.read().decode()
    print(json.dumps({"status": exc.code, "body": body, "error": str(exc)}))
    sys.exit(1)
except Exception as exc:
    print(json.dumps({"status": 0, "body": "", "error": str(exc)}))
    sys.exit(1)
PY
}

http_request() {
  local method="$1"
  local path="$2"
  local body_json="${3:-}"
  python_json_request "$method" "${BASE_URL}${path}" "$body_json" "$HTTP_AUTH_TOKEN"
}

http_request_body() {
  local method="$1"
  local path="$2"
  local body_json="${3:-}"
  local resp
  resp="$(http_request "$method" "$path" "$body_json")"
  printf '%s' "$resp" | json_field "body"
}

make_local_dev_token() {
  local email="$1"
  python3 - "$email" <<'PY'
import base64
import hashlib
import hmac
import json
import os
import sys
import time

email = sys.argv[1]
secret = os.environ.get("JWT_SECRET", "").encode()
if not secret:
    print("", end="")
    sys.exit(1)

def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

header = {"alg": "HS256", "typ": "JWT"}
now = int(time.time())
payload = {
    "sub": "local-ui-flow-user",
    "email": email,
    "login_type": "password",
    "iat": now,
    "exp": now + 86400,
}

header_b64 = b64url(json.dumps(header, separators=(",", ":")).encode())
payload_b64 = b64url(json.dumps(payload, separators=(",", ":")).encode())
signing_input = f"{header_b64}.{payload_b64}".encode()
sig = hmac.new(secret, signing_input, hashlib.sha256).digest()
print(f"{header_b64}.{payload_b64}.{b64url(sig)}")
PY
}

wait_for_local_port() {
  local port="$1"
  local attempts="${2:-20}"
  for _ in $(seq 1 "$attempts"); do
    if nc -z 127.0.0.1 "$port" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  return 1
}

ensure_db_password() {
  export DB_HOST="127.0.0.1"
  export DB_PORT="${LOCAL_CLOUD_SQL_PORT}"
  export DB_NAME="atg_eve_str_db"
  export DB_USER="atg_eve_str_user"
  export DB_PASSWORD="${DB_PASSWORD:-}"
  export GCP_PROJECT_ID
  export BACKEND_GCP_PROJECT_ID="${GCP_PROJECT_ID}"
  export GOOGLE_APPLICATION_CREDENTIALS="${GOOGLE_APPLICATION_CREDENTIALS:-${HOME}/.config/gcloud/application_default_credentials.json}"
  export JWT_SECRET="${JWT_SECRET:-b65451ec60d091e3e8f81a7b3c2d6f51259e8f42fa35b55018a36c93db0d9225}"
  export BATCH_REPO_ROOT="${REPO_ROOT}"
  export REPO_ROOT="${REPO_ROOT}"

  if [[ -z "${DB_PASSWORD}" ]]; then
    log "DB_PASSWORD not set; reading infra.db.password from $(basename "$CONFIG_FILE")"
    DB_PASSWORD="$(yaml_get "infra.db.password")"
    if [[ -z "${DB_PASSWORD}" ]]; then
      echo "ERROR: DB_PASSWORD is empty and infra.db.password is not set in ${CONFIG_FILE}" >&2
      exit 1
    fi
    export DB_PASSWORD
  fi

  export CONTROL_PLANE_PG_URL="postgresql://${DB_USER}:${DB_PASSWORD}@${DB_HOST}:${DB_PORT}/${DB_NAME}"
}

start_rds_bastion_if_needed() {
  log "Checking EC2 RDS bastion state (${RDS_BASTION_INSTANCE_ID})"
  local ec2_state resolved_host
  ec2_state="$(aws ec2 describe-instances \
    --instance-ids "$RDS_BASTION_INSTANCE_ID" \
    --region "$AWS_REGION_BASTION" \
    --query "Reservations[0].Instances[0].State.Name" \
    --output text 2>/dev/null || echo "unknown")"
  note "EC2 state: ${ec2_state}"

  if [[ "$ec2_state" == "stopped" ]]; then
    log "Starting EC2 bastion"
    aws ec2 start-instances --instance-ids "$RDS_BASTION_INSTANCE_ID" --region "$AWS_REGION_BASTION" >/dev/null
    aws ec2 wait instance-running --instance-ids "$RDS_BASTION_INSTANCE_ID" --region "$AWS_REGION_BASTION"
    sleep 15
  fi

  resolved_host="$(aws ec2 describe-instances \
    --instance-ids "$RDS_BASTION_INSTANCE_ID" \
    --region "$AWS_REGION_BASTION" \
    --query "Reservations[0].Instances[0].PublicIpAddress" \
    --output text 2>/dev/null || echo "")"
  if [[ -n "$resolved_host" && "$resolved_host" != "None" ]]; then
    RDS_BASTION_HOST="$resolved_host"
  fi
  note "EC2 bastion host: ${RDS_BASTION_HOST}"
}

kill_stale_ports() {
  local port stale_pids
  for port in "$LOCAL_CLOUD_SQL_PORT" "$LOCAL_RDS_PORT"; do
    stale_pids="$(lsof -ti tcp:"$port" 2>/dev/null || true)"
    if [[ -n "$stale_pids" ]]; then
      log "Killing stale process(es) on port ${port}: ${stale_pids}"
      echo "$stale_pids" | xargs kill -9 2>/dev/null || true
      sleep 1
    fi
  done
}

open_tunnels() {
  local cloud_sql_ip
  log "Resolving Cloud SQL private IP"
  cloud_sql_ip="$(gcloud sql instances describe atg-eve-str-pg-control-plane-db \
    --project="$GCP_PROJECT_ID" --format="value(ipAddresses[0].ipAddress)")"
  note "Cloud SQL private IP: ${cloud_sql_ip}"

  log "Opening Cloud SQL IAP tunnel on localhost:${LOCAL_CLOUD_SQL_PORT}"
  gcloud compute ssh "$BASTION_GCP" \
    --project="$GCP_PROJECT_ID" \
    --zone="$ZONE" \
    --tunnel-through-iap \
    -- -L "${LOCAL_CLOUD_SQL_PORT}:${cloud_sql_ip}:5432" -N &
  CLOUD_SQL_TUNNEL_PID=$!

  log "Opening RDS SSH tunnel on localhost:${LOCAL_RDS_PORT}"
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

  log "Waiting for local tunnel ports"
  wait_for_local_port "$LOCAL_CLOUD_SQL_PORT" 20 || {
    echo "ERROR: Cloud SQL tunnel not ready on port ${LOCAL_CLOUD_SQL_PORT}" >&2
    exit 1
  }
  wait_for_local_port "$LOCAL_RDS_PORT" 20 || {
    echo "ERROR: RDS tunnel not ready on port ${LOCAL_RDS_PORT}" >&2
    exit 1
  }
}

start_backend() {
  log "Starting backend on localhost:${BACKEND_PORT}"
  cd "${BACKEND_DIR}"
  uvicorn app.main:app --host 127.0.0.1 --port "${BACKEND_PORT}" \
    --log-level info \
    > /tmp/uvicorn_full_pipeline_flow.log 2>&1 &
  BACKEND_PID=$!

  for _ in $(seq 1 30); do
    if curl -sf "http://127.0.0.1:${BACKEND_PORT}/health" >/dev/null 2>&1 || \
       curl -sf "http://127.0.0.1:${BACKEND_PORT}/api/v1/health" >/dev/null 2>&1; then
      note "Backend ready"
      return 0
    fi
    if ! kill -0 "$BACKEND_PID" 2>/dev/null; then
      echo "ERROR: backend exited during startup" >&2
      tail -30 /tmp/uvicorn_full_pipeline_flow.log >&2 || true
      exit 1
    fi
    sleep 1
  done

  echo "ERROR: backend health check did not pass after 30s" >&2
  tail -30 /tmp/uvicorn_full_pipeline_flow.log >&2 || true
  exit 1
}

capture_step_payload() {
  local state_path="$1"
  local payload_json="$2"
  [[ -n "$payload_json" ]] && state_set "$state_path" "$payload_json"
}

streaming_step_capture_source() {
  local aws_region queue_url aws_key aws_secret batch_size wait_seconds visibility_timeout payload
  aws_region="${STREAMING_AWS_REGION:-$(yaml_get "aws.region")}"
  queue_url="${STREAMING_SQS_QUEUE_URL:-$(yaml_get "aws.sqs_queue_url")}"
  aws_key="${STREAMING_AWS_ACCESS_KEY_ID:-$(yaml_get "aws.access_key_id")}"
  aws_secret="${STREAMING_AWS_SECRET_ACCESS_KEY:-$(yaml_get "aws.secret_access_key")}"
  batch_size="${STREAMING_SQS_BATCH_SIZE:-10}"
  wait_seconds="${STREAMING_SQS_WAIT_TIME_SECONDS:-5}"
  visibility_timeout="${STREAMING_SQS_VISIBILITY_TIMEOUT:-120}"

  payload="$(python3 -c 'import json,sys; print(json.dumps({
    "aws_access_key_id": sys.argv[1],
    "aws_secret_access_key": sys.argv[2],
    "aws_region": sys.argv[3],
    "sqs_queue_url": sys.argv[4],
    "sqs_batch_size": int(sys.argv[5]),
    "sqs_wait_time_seconds": int(sys.argv[6]),
    "sqs_visibility_timeout": int(sys.argv[7]),
  }))' "$aws_key" "$aws_secret" "$aws_region" "$queue_url" "$batch_size" "$wait_seconds" "$visibility_timeout")"

  if [[ -z "$aws_region" || -z "$queue_url" || -z "$aws_key" || -z "$aws_secret" ]]; then
    echo "ERROR: missing streaming source config. Set AWS/SQS values in ${CONFIG_FILE} or environment variables." >&2
    return 1
  fi

  capture_step_payload "streaming.source" "$payload"
  note "$payload"
}

streaming_step_validate_source() {
  local source_json req body
  source_json="$(state_get "streaming.source")"
  req="$(python3 -c 'import json,sys; src=json.loads(sys.argv[1]); print(json.dumps({
    "aws_region": src["aws_region"],
    "sqs_queue_url": src["sqs_queue_url"],
    "aws_access_key_id": src["aws_access_key_id"],
    "aws_secret_access_key": src["aws_secret_access_key"],
    "gcp_project_id": sys.argv[2],
  }))' "$source_json" "$(yaml_get "gcp.project_id")")"
  body="$(http_request_body "POST" "/api/v1/validate/source/sqs" "$req")"
  capture_step_payload "streaming.source_validation" "$body"
  note "$body"
}

streaming_step_capture_dedupe() {
  local dedupe_paths event_id_path event_time_path generate_event_id strategy window payload
  dedupe_paths="${STREAMING_DEDUPE_ID_PATH:-$(yaml_get "ui_flow.streaming.dedupe_id_path")}"
  event_id_path="${STREAMING_EVENT_ID_PATH:-$(yaml_get "ui_flow.streaming.event_id_path")}"
  event_time_path="${STREAMING_EVENT_TIME_PATH:-$(yaml_get "ui_flow.streaming.event_time_path")}"
  generate_event_id="${STREAMING_GENERATE_EVENT_ID:-$(yaml_get "ui_flow.streaming.generate_event_id")}"
  strategy="${STREAMING_EVENT_ID_STRATEGY:-$(yaml_get "ui_flow.streaming.event_id_strategy")}"
  window="${STREAMING_DEDUPE_WINDOW_SECONDS:-$(yaml_get "ui_flow.streaming.dedupe_window_seconds")}"
  [[ -z "$dedupe_paths" ]] && dedupe_paths='[]'
  [[ -z "$generate_event_id" ]] && generate_event_id="false"
  [[ -z "$window" ]] && window="0"

  payload="$(python3 -c 'import json,sys; print(json.dumps({
    "dedupe_id_path": json.loads(sys.argv[1]),
    "event_id_path": sys.argv[2] or None,
    "event_time_path": sys.argv[3] or None,
    "generate_event_id": sys.argv[4].lower() == "true",
    "event_id_strategy": sys.argv[5] or None,
    "dedupe_window_seconds": int(sys.argv[6]) if sys.argv[6] and sys.argv[6] != "0" else None,
  }))' "$dedupe_paths" "$event_id_path" "$event_time_path" "$generate_event_id" "$strategy" "$window")"
  capture_step_payload "streaming.dedupe" "$payload"
  note "$payload"
}

streaming_step_capture_sinks() {
  local pubsub_topic pubsub_project bq_project bq_dataset bq_table bq_location payload
  pubsub_topic="${STREAMING_PUBSUB_TOPIC:-$(yaml_get "streaming.pubsub.topic_id")}"
  pubsub_project="${STREAMING_PUBSUB_PROJECT:-$(yaml_get "gcp.project_id")}"
  bq_project="${STREAMING_BQ_PROJECT:-$(yaml_get "streaming.bigquery.bq_project_id")}"
  [[ -z "$bq_project" ]] && bq_project="$(yaml_get "gcp.project_id")"
  bq_dataset="${STREAMING_BQ_DATASET:-$(yaml_get "streaming.bigquery.dataset_id")}"
  bq_table="${STREAMING_BQ_TABLE:-$(yaml_get "streaming.bigquery.table_id")}"
  bq_location="${STREAMING_BQ_LOCATION:-$(yaml_get "gcp.location")}"

  payload="$(python3 -c 'import json,sys; print(json.dumps({
    "pubsub": {
      "enabled": bool(sys.argv[1]),
      "gcp_project_id": sys.argv[2] or None,
      "topic_id": sys.argv[1] or None
    },
    "bigquery": {
      "enabled": bool(sys.argv[3] and sys.argv[4]),
      "bq_project_id": sys.argv[5] or None,
      "dataset_id": sys.argv[3] or None,
      "table_id": sys.argv[4] or None,
      "location": sys.argv[6] or None
    }
  }))' "$pubsub_topic" "$pubsub_project" "$bq_dataset" "$bq_table" "$bq_project" "$bq_location")"
  capture_step_payload "streaming.sinks" "$payload"
  note "$payload"
}

streaming_step_validate_sinks() {
  local sinks_json req body
  sinks_json="$(state_get "streaming.sinks")"
  req="$(python3 -c 'import json,sys; sinks=json.loads(sys.argv[1]); out={};
if sinks.get("pubsub",{}).get("enabled"):
    out["pubsub"]={"gcp_project_id": sinks["pubsub"]["gcp_project_id"], "topic_id": sinks["pubsub"]["topic_id"]}
if sinks.get("bigquery",{}).get("enabled"):
    out["bigquery"]={"bq_project_id": sinks["bigquery"]["bq_project_id"], "dataset_id": sinks["bigquery"]["dataset_id"], "table_id": sinks["bigquery"]["table_id"], "location": sinks["bigquery"].get("location")}
print(json.dumps(out))' "$sinks_json")"
  body="$(http_request_body "POST" "/api/v1/validate/sinks" "$req")"
  capture_step_payload "streaming.sink_validation" "$body"
  note "$body"
}

streaming_step_select_contract() {
  local service_name catalog_body contract_body
  service_name="${STREAMING_CONTRACT_SERVICE_NAME:-$(yaml_get "ui_flow.streaming.contract_service_name")}"
  if [[ -z "$service_name" ]]; then
    note "No streaming contract configured; checkpointing empty selection"
    capture_step_payload "streaming.contract" '{}'
    return 0
  fi
  catalog_body="$(http_request_body "GET" "/api/v1/streaming/contracts/catalog")"
  capture_step_payload "streaming.contract_catalog" "$catalog_body"
  contract_body="$(http_request_body "GET" "/api/v1/streaming/contracts/catalog/${service_name}")"
  capture_step_payload "streaming.contract" "$contract_body"
  note "$contract_body"
}

streaming_step_capture_dq() {
  local dq_json
  dq_json="${STREAMING_DQ_MAPPINGS:-$(yaml_get "ui_flow.streaming.dq_mappings")}"
  [[ -z "$dq_json" ]] && dq_json='[]'
  capture_step_payload "streaming.dq" "$dq_json"
  note "$dq_json"
}

streaming_step_capture_alerts() {
  local alerts_json
  alerts_json="${STREAMING_ALERTS:-$(yaml_get "ui_flow.streaming.alerts")}"
  [[ -z "$alerts_json" ]] && alerts_json='[]'
  capture_step_payload "streaming.alerts" "$alerts_json"
  note "$alerts_json"
}

streaming_step_deploy() {
  local project_id region location source_json sinks_json bucket_name bucket_body deployment_body resp body
  project_id="$(yaml_get "gcp.project_id")"
  region="$(yaml_get "gcp.region")"
  location="$(yaml_get "gcp.location")"
  source_json="$(state_get "streaming.source")"
  sinks_json="$(state_get "streaming.sinks")"
  bucket_name="$STREAMING_SOURCE_BUCKET_NAME"
  if [[ -z "$bucket_name" ]]; then
    bucket_body="$(python3 -c 'import json,sys; print(json.dumps({"project_id": sys.argv[1], "location": sys.argv[2], "prefix": sys.argv[3]}))' "$project_id" "$location" "$STREAMING_BUCKET_PREFIX")"
    body="$(http_request_body "POST" "/api/v1/storage/buckets/ensure" "$bucket_body")"
    capture_step_payload "streaming.bucket" "$body"
    bucket_name="$(printf '%s' "$body" | json_field "bucket_name")"
    [[ -z "$bucket_name" ]] && bucket_name="$(printf '%s' "$body" | json_field "name")"
  fi

  deployment_body="$(python3 -c 'import json,sys; src=json.loads(sys.argv[1]); sinks=json.loads(sys.argv[2]); print(json.dumps({
    "deployment_id": sys.argv[3],
    "project_id": sys.argv[4],
    "region": sys.argv[5],
    "location": sys.argv[6],
    "aws_region": src["aws_region"],
    "aws_sqs_queue_url": src["sqs_queue_url"],
    "aws_access_key_id": src["aws_access_key_id"],
    "aws_secret_access_key": src["aws_secret_access_key"],
    "pubsub_topic_name": sinks.get("pubsub",{}).get("topic_id") if sinks.get("pubsub",{}).get("enabled") else None,
    "pubsub_project_id": sinks.get("pubsub",{}).get("gcp_project_id") if sinks.get("pubsub",{}).get("enabled") else None,
    "bq_project_id": sinks.get("bigquery",{}).get("bq_project_id") if sinks.get("bigquery",{}).get("enabled") else None,
    "bq_dataset_id": sinks.get("bigquery",{}).get("dataset_id") if sinks.get("bigquery",{}).get("enabled") else None,
    "bq_table_id": sinks.get("bigquery",{}).get("table_id") if sinks.get("bigquery",{}).get("enabled") else None,
    "source_bucket_name": sys.argv[7] or None,
    "scheduler_cron": sys.argv[8],
    "scheduler_timezone": sys.argv[9],
    "created_by": sys.argv[10],
  }))' "$source_json" "$sinks_json" "$STREAMING_DEPLOYMENT_ID" "$project_id" "$region" "$location" "$bucket_name" "$STREAMING_SCHEDULER_CRON" "$STREAMING_SCHEDULER_TIMEZONE" "$FLOW_USER_EMAIL")"

  resp="$(http_request_body "POST" "/api/v1/deployments" "$deployment_body")"
  capture_step_payload "streaming.deployment_request" "$deployment_body"
  capture_step_payload "streaming.deployment_status" "$resp"
  note "$resp"
}

streaming_step_poll_deploy() {
  local body status pipeline_id
  local start_ts now_ts
  start_ts="$(date +%s)"
  while true; do
    body="$(http_request_body "GET" "/api/v1/deployments/${STREAMING_DEPLOYMENT_ID}")"
    capture_step_payload "streaming.deployment_status" "$body"
    status="$(printf '%s' "$body" | json_field "status")"
    pipeline_id="$(printf '%s' "$body" | json_field "details.pipeline_id")"
    [[ -n "$pipeline_id" ]] && state_set "streaming.pipeline_id" "\"${pipeline_id}\""
    note "deployment_status=${status} pipeline_id=${pipeline_id:-unknown}"
    if [[ "$status" == "SUCCEEDED" ]]; then
      return 0
    fi
    if [[ "$status" == "FAILED" || "$status" == "ROLLED_BACK" ]]; then
      echo "ERROR: streaming deployment finished with status ${status}" >&2
      return 1
    fi
    now_ts="$(date +%s)"
    if (( now_ts - start_ts > STREAMING_TIMEOUT_SECONDS )); then
      echo "ERROR: streaming deployment polling timed out after ${STREAMING_TIMEOUT_SECONDS}s" >&2
      return 1
    fi
    sleep 10
  done
}

streaming_step_apply_pipeline_patch() {
  local pipeline_id dedupe_json contract_json patch_json resp
  pipeline_id="$(state_get "streaming.pipeline_id")"
  if [[ -z "$pipeline_id" ]]; then
    echo "ERROR: streaming pipeline_id is not available after deployment" >&2
    return 1
  fi
  dedupe_json="$(state_get "streaming.dedupe")"
  contract_json="$(state_get "streaming.contract")"
  [[ -z "$dedupe_json" ]] && dedupe_json='{}'
  [[ -z "$contract_json" ]] && contract_json='{}'

  patch_json="$(python3 -c 'import json,sys; dedupe=json.loads(sys.argv[1]); contract=json.loads(sys.argv[2]); patch={};
for key in ("event_id_path","dedupe_id_path","event_time_path","dedupe_window_seconds","generate_event_id","event_id_strategy"):
    if key in dedupe and dedupe[key] not in ("", None, []):
        patch[key]=dedupe[key]
if contract.get("service_name"):
    patch["contract_service_name"]=contract.get("service_name")
    patch["contract_schema"]=contract.get("contract_schema")
    patch["service_identifier_field"]=contract.get("service_identifier_field")
    patch["service_identifier_value"]=contract.get("service_identifier_value")
print(json.dumps(patch))' "$dedupe_json" "$contract_json")"

  if [[ "$(printf '%s' "$patch_json" | json_length)" -eq 0 ]]; then
    note "No streaming dedupe/contract patch to apply"
    return 0
  fi

  resp="$(http_request_body "PATCH" "/api/v1/pipelines/${pipeline_id}" "$patch_json")"
  capture_step_payload "streaming.pipeline_patch" "$resp"
  note "$resp"
}

streaming_step_apply_dq() {
  local pipeline_id dq_json req resp
  pipeline_id="$(state_get "streaming.pipeline_id")"
  dq_json="$(state_get "streaming.dq")"
  [[ -z "$dq_json" ]] && dq_json='[]'
  if [[ "$(printf '%s' "$dq_json" | json_length)" -eq 0 ]]; then
    note "No streaming DQ mappings configured"
    return 0
  fi
  req="$(python3 -c 'import json,sys; arr=json.loads(sys.argv[1]); pid=sys.argv[2];
for item in arr:
    item["pipeline_id"]=pid
    item.pop("table_config_id", None)
print(json.dumps({"mappings": arr}))' "$dq_json" "$pipeline_id")"
  resp="$(http_request_body "POST" "/api/v1/dq/mappings" "$req")"
  capture_step_payload "streaming.dq_result" "$resp"
  note "$resp"
}

streaming_step_apply_alerts() {
  local pipeline_id alerts_json resp
  pipeline_id="$(state_get "streaming.pipeline_id")"
  alerts_json="$(state_get "streaming.alerts")"
  [[ -z "$alerts_json" ]] && alerts_json='[]'
  if [[ "$(printf '%s' "$alerts_json" | json_length)" -eq 0 ]]; then
    note "No streaming alerts configured"
    return 0
  fi
  resp="$(http_request_body "PUT" "/api/v1/pipelines/${pipeline_id}/alerts" "$alerts_json")"
  capture_step_payload "streaming.alerts_result" "$resp"
  note "$resp"
}

run_streaming_flow() {
  run_checkpointed_step "streaming.source_credentials" "Streaming: capture source credentials" streaming_step_capture_source
  run_checkpointed_step "streaming.validate_source" "Streaming: validate source connection" streaming_step_validate_source
  run_checkpointed_step "streaming.dedupe" "Streaming: capture dedupe field selection" streaming_step_capture_dedupe
  run_checkpointed_step "streaming.sink_credentials" "Streaming: capture sink credentials" streaming_step_capture_sinks
  run_checkpointed_step "streaming.validate_sinks" "Streaming: validate sink connection" streaming_step_validate_sinks
  run_checkpointed_step "streaming.contract" "Streaming: select data contract" streaming_step_select_contract
  run_checkpointed_step "streaming.dq_capture" "Streaming: capture DQ field mappings" streaming_step_capture_dq
  run_checkpointed_step "streaming.alerts_capture" "Streaming: capture alert configuration" streaming_step_capture_alerts
  run_checkpointed_step "streaming.deploy" "Streaming: start deployment" streaming_step_deploy
  run_checkpointed_step "streaming.deploy_poll" "Streaming: wait for deployment completion" streaming_step_poll_deploy
  run_checkpointed_step "streaming.postdeploy_patch" "Streaming: apply dedupe and contract to pipeline" streaming_step_apply_pipeline_patch
  run_checkpointed_step "streaming.postdeploy_dq" "Streaming: apply DQ mappings" streaming_step_apply_dq
  run_checkpointed_step "streaming.postdeploy_alerts" "Streaming: apply alert configuration" streaming_step_apply_alerts
}

batch_step_capture_source() {
  local payload
  payload="$(python3 -c 'import json,sys; print(json.dumps({
    "env_id": sys.argv[1],
    "name": sys.argv[2],
    "db_type": sys.argv[3],
    "jdbc_url": sys.argv[4],
    "driver_class": sys.argv[5],
    "driver_jar_gcs": sys.argv[6],
    "username": sys.argv[7],
    "secret_ref": sys.argv[8],
  }))' "$(yaml_get "batch.env_id")" "$(yaml_get "batch.connection.name")" "$(yaml_get "batch.connection.db_type")" "$(yaml_get "batch.connection.jdbc_url")" "$(yaml_get "batch.connection.driver_class")" "$(yaml_get "batch.connection.driver_jar_gcs")" "$(yaml_get "batch.connection.username")" "$(yaml_get "batch.connection.secret_ref")")"
  capture_step_payload "batch.connection_request" "$payload"
  note "$payload"
}

batch_step_validate_source() {
  local req body
  req="$(python3 -c 'import json,sys; print(json.dumps({
    "db_type": sys.argv[1],
    "jdbc_url": sys.argv[2],
    "username": sys.argv[3],
    "secret_ref": sys.argv[4],
  }))' "$(yaml_get "batch.db_validation.db_type")" "$(yaml_get "batch.db_validation.jdbc_url")" "$(yaml_get "batch.db_validation.username")" "$(yaml_get "batch.db_validation.secret_ref")")"
  body="$(http_request_body "POST" "/api/v1/validate/source/db" "$req")"
  capture_step_payload "batch.source_validation" "$body"
  note "$body"
}

batch_step_create_connection() {
  local req body connection_id
  req="$(state_get "batch.connection_request")"
  body="$(http_request_body "POST" "/api/v1/batch/connections" "$req")"
  connection_id="$(printf '%s' "$body" | json_field "connection_id")"
  capture_step_payload "batch.connection_response" "$body"
  [[ -n "$connection_id" ]] && state_set "batch.connection_id" "\"${connection_id}\""
  note "$body"
}

batch_step_discover_tables() {
  local connection_id body
  connection_id="$(state_get "batch.connection_id")"
  body="$(http_request_body "GET" "/api/v1/batch/connections/${connection_id}/tables")"
  capture_step_payload "batch.discovery" "$body"
  note "$body"
}

batch_step_capture_selection() {
  local selected tables_json count payload
  selected="${BATCH_TABLE_SELECTIONS:-$(yaml_get "ui_flow.batch.tables")}"
  if [[ -z "$selected" ]]; then
    tables_json="$(state_get "batch.discovery.tables")"
    count="$(printf '%s' "$tables_json" | json_length)"
    if [[ "$count" -eq 0 ]]; then
      echo "ERROR: no tables discovered for batch selection" >&2
      return 1
    fi
    payload="$(python3 -c 'import json,sys; tables=json.loads(sys.argv[1]); first=tables[0]; print(json.dumps([{
      "source_schema": first.get("schema") or first.get("schema_name"),
      "source_table": first.get("table_name"),
      "load_type": sys.argv[2],
      "scd_type": sys.argv[3] or None,
      "schedule": sys.argv[4],
      "bq_project": sys.argv[5],
      "bq_dataset": sys.argv[6],
      "bq_table": first.get("table_name"),
      "bq_staging_dataset": sys.argv[7],
      "merge_key": sys.argv[8] or None,
      "incremental_column": sys.argv[9] or None,
      "incremental_default": sys.argv[10] or None,
      "incremental_bq_aggr": sys.argv[11] or None,
      "filter_condition": sys.argv[12] or None
    }]))' "$tables_json" "$(yaml_get "batch.table_config.load_type")" "$(yaml_get "batch.table_config.scd_type")" "$(yaml_get "batch.job.schedule")" "$(yaml_get "batch.table_config.bq_project")" "$(yaml_get "batch.table_config.bq_dataset")" "$(yaml_get "batch.table_config.bq_staging_dataset")" "$(yaml_get "batch.table_config.merge_key")" "$(yaml_get "batch.table_config.incremental_column")" "$(yaml_get "batch.table_config.incremental_default")" "$(yaml_get "batch.table_config.incremental_bq_aggr")" "$(yaml_get "batch.table_config.filter_condition")")"
  else
    payload="$selected"
  fi
  capture_step_payload "batch.table_selection" "$payload"
  note "$payload"
}

batch_step_configure_tables() {
  local selections_json connection_id env_id service_account dataflow_region temp_bucket template machine_type num_workers max_workers composer_bucket gcp_project
  local count idx selection_json source_schema source_table load_type scd_type schedule job_name job_req job_resp job_id
  local columns_resp ensure_req ensure_resp table_req table_resp table_config_id column_payload refresh_resp

  selections_json="$(state_get "batch.table_selection")"
  connection_id="$(state_get "batch.connection_id")"
  env_id="$(yaml_get "batch.env_id")"
  service_account="$(yaml_get "batch.job.service_account")"
  dataflow_region="$(yaml_get "batch.job.dataflow_region")"
  temp_bucket="$(yaml_get "batch.job.temp_bucket")"
  template="$(yaml_get "batch.job.dataflow_template_gcs_path")"
  machine_type="$(yaml_get "batch.job.machine_type")"
  num_workers="$(yaml_get "batch.job.num_workers")"
  max_workers="$(yaml_get "batch.job.max_workers")"
  composer_bucket="$(yaml_get "batch.dag.composer_bucket")"
  gcp_project="$(yaml_get "gcp.project_id")"

  count="$(printf '%s' "$selections_json" | json_length)"
  for idx in $(seq 0 $((count - 1))); do
    selection_json="$(printf '%s' "$selections_json" | json_field "$idx")"
    source_schema="$(printf '%s' "$selection_json" | json_field "source_schema")"
    source_table="$(printf '%s' "$selection_json" | json_field "source_table")"
    load_type="$(printf '%s' "$selection_json" | json_field "load_type")"
    scd_type="$(printf '%s' "$selection_json" | json_field "scd_type")"
    schedule="$(printf '%s' "$selection_json" | json_field "schedule")"
    job_name="$(printf '%s' "$selection_json" | json_field "job_name")"
    [[ -z "$job_name" ]] && job_name="ui-flow-${source_table}-${load_type,,}"

    job_req="$(python3 -c 'import json,sys; print(json.dumps({
      "env_id": sys.argv[1],
      "name": sys.argv[2],
      "load_type": sys.argv[3],
      "schedule": sys.argv[4],
      "service_account": sys.argv[5],
      "dataflow_region": sys.argv[6],
      "temp_bucket": sys.argv[7],
      "dataflow_template_gcs_path": sys.argv[8],
      "machine_type": sys.argv[9],
      "num_workers": int(sys.argv[10]),
      "max_workers": int(sys.argv[11]),
      "created_by": sys.argv[12]
    }))' "$env_id" "$job_name" "$load_type" "$schedule" "$service_account" "$dataflow_region" "$temp_bucket" "$template" "$machine_type" "$num_workers" "$max_workers" "$FLOW_USER_EMAIL")"
    job_resp="$(http_request_body "POST" "/api/v1/batch/jobs" "$job_req")"
    job_id="$(printf '%s' "$job_resp" | json_field "job_id")"

    columns_resp="$(http_request_body "GET" "/api/v1/batch/connections/${connection_id}/tables/${source_table}/columns?schema=${source_schema}")"

    ensure_req="$(python3 -c 'import json,sys; sel=json.loads(sys.argv[1]); print(json.dumps({
      "bq_project": sel["bq_project"],
      "bq_dataset": sel["bq_dataset"],
      "bq_table": sel["bq_table"],
      "bq_staging_dataset": sel["bq_staging_dataset"],
      "bq_staging_table": sel.get("bq_staging_table") or (sel["bq_table"] + "_stg"),
      "load_type": sel["load_type"],
      "scd_type": sel.get("scd_type") or "SCD1",
      "columns": [{"column_name": c["column_name"], "target_data_type": c["bq_type"]} for c in json.loads(sys.argv[2]).get("columns", [])]
    }))' "$selection_json" "$columns_resp")"
    ensure_resp="$(http_request_body "POST" "/api/v1/batch/bq/tables/ensure" "$ensure_req")"

    table_req="$(python3 -c 'import json,sys; sel=json.loads(sys.argv[1]); print(json.dumps({
      "job_id": sys.argv[2],
      "connection_id": sys.argv[3],
      "tables": [{
        "source_schema": sel["source_schema"],
        "source_table": sel["source_table"],
        "bq_project": sel["bq_project"],
        "bq_dataset": sel["bq_dataset"],
        "bq_table": sel["bq_table"],
        "bq_staging_dataset": sel["bq_staging_dataset"],
        "load_type": sel["load_type"],
        "scd_type": sel.get("scd_type"),
        "merge_key": sel.get("merge_key"),
        "incremental_column": sel.get("incremental_column"),
        "incremental_bq_aggr": sel.get("incremental_bq_aggr"),
        "incremental_default": sel.get("incremental_default"),
        "filter_condition": sel.get("filter_condition")
      }]
    }))' "$selection_json" "$job_id" "$connection_id")"
    table_resp="$(http_request_body "POST" "/api/v1/batch/table-configs" "$table_req")"
    table_config_id="$(printf '%s' "$table_resp" | json_field "tables.0.table_config_id")"

    column_payload="$(python3 - "$selection_json" "$columns_resp" <<'PY'
import json, sys
sel = json.loads(sys.argv[1])
cols = json.loads(sys.argv[2]).get("columns", [])
provided = sel.get("columns")
if provided:
    out = provided
else:
    pk_cols = set(sel.get("primary_keys", []))
    not_null_cols = set(sel.get("not_null_columns", []))
    partition_cols = set(sel.get("partition_keys", []))
    incr_col = sel.get("incremental_column")
    out = []
    for idx, c in enumerate(cols, start=1):
        nullable = c.get("is_nullable")
        if nullable is None:
            nullable = c["column_name"] not in not_null_cols
        out.append({
            "column_name": c["column_name"],
            "target_data_type": c["bq_type"],
            "is_primary_key": bool(c.get("is_primary_key")) or c["column_name"] in pk_cols,
            "is_nullable": bool(nullable),
            "is_incremental_col": c["column_name"] == incr_col,
            "is_partition_key": c["column_name"] in partition_cols,
            "is_active": True,
            "include": True,
            "source_cast_expr": c.get("cast_expr"),
            "column_order": c.get("ordinal_position") or idx,
        })
print(json.dumps({"columns": out}))
PY
)"
    refresh_resp="$(http_request_body "PATCH" "/api/v1/batch/column-configs/${table_config_id}" "$column_payload")"

    state_set "batch.results.${idx}" "$(python3 -c 'import json,sys; print(json.dumps({
      "source_schema": sys.argv[1],
      "source_table": sys.argv[2],
      "job_id": sys.argv[3],
      "table_config_id": sys.argv[4],
      "ensure_bq": json.loads(sys.argv[5]),
      "table_config": json.loads(sys.argv[6]),
      "column_refresh": json.loads(sys.argv[7]),
    }))' "$source_schema" "$source_table" "$job_id" "$table_config_id" "$ensure_resp" "$table_resp" "$refresh_resp")"
    note "configured ${source_schema}.${source_table} job_id=${job_id} table_config_id=${table_config_id}"
  done
}

batch_step_apply_dq() {
  local selections_json count idx selection_json dq_json table_config_id req resp all_mappings='[]'
  selections_json="$(state_get "batch.table_selection")"
  count="$(printf '%s' "$selections_json" | json_length)"
  for idx in $(seq 0 $((count - 1))); do
    selection_json="$(printf '%s' "$selections_json" | json_field "$idx")"
    dq_json="$(printf '%s' "$selection_json" | json_field "dq_mappings")"
    [[ -z "$dq_json" ]] && dq_json='[]'
    if [[ "$(printf '%s' "$dq_json" | json_length)" -eq 0 ]]; then
      continue
    fi
    table_config_id="$(state_get "batch.results.${idx}.table_config_id")"
    req="$(python3 -c 'import json,sys; arr=json.loads(sys.argv[1]); tcid=sys.argv[2];
for item in arr:
    item["table_config_id"]=tcid
    item.pop("pipeline_id", None)
print(json.dumps({"mappings": arr}))' "$dq_json" "$table_config_id")"
    resp="$(http_request_body "POST" "/api/v1/dq/mappings" "$req")"
    state_set "batch.results.${idx}.dq" "$resp"
    note "DQ mappings saved for table_config_id=${table_config_id}"
  done
}

batch_step_capture_alerts() {
  local alerts_json
  alerts_json="${BATCH_ALERTS:-$(yaml_get "ui_flow.batch.alerts")}"
  [[ -z "$alerts_json" ]] && alerts_json='[]'
  capture_step_payload "batch.alerts" "$alerts_json"
  note "$alerts_json"
}

batch_step_review_and_save() {
  local results_json job_counts_json finalize_req finalize_resp generate_req generate_resp composer_bucket gcp_project
  results_json="$(state_get "batch.results")"
  composer_bucket="$(yaml_get "batch.dag.composer_bucket")"
  gcp_project="$(yaml_get "gcp.project_id")"

  job_counts_json="$(python3 - "$results_json" <<'PY'
import json, sys
data = json.loads(sys.argv[1] or "{}")
counts = {}
for item in data.values():
    job_id = item.get("job_id")
    if job_id:
        counts[job_id] = counts.get(job_id, 0) + 1
print(json.dumps(counts))
PY
)"

  for job_id in $(printf '%s' "$job_counts_json" | python3 -c 'import json,sys; data=json.load(sys.stdin); print("\n".join(data.keys()))'); do
    finalize_req="$(python3 -c 'import json,sys; data=json.loads(sys.argv[1]); print(json.dumps({"added_table_count": data[sys.argv[2]]}))' "$job_counts_json" "$job_id")"
    finalize_resp="$(http_request_body "POST" "/api/v1/batch/jobs/${job_id}/finalize" "$finalize_req")"
    state_set "batch.jobs.${job_id}.finalize" "$finalize_resp"

    generate_req="$(python3 -c 'import json,sys; body={"job_id": sys.argv[1]};
if sys.argv[2]:
    body["deploy"] = True
    body["composer_dags_bucket"] = sys.argv[2]
    body["gcp_project_id"] = sys.argv[3]
print(json.dumps(body))' "$job_id" "$composer_bucket" "$gcp_project")"
    generate_resp="$(http_request_body "POST" "/api/v1/batch/dags/generate" "$generate_req")"
    state_set "batch.jobs.${job_id}.generate" "$generate_resp"
    note "finalized and generated DAGs for job_id=${job_id}"
  done
}

batch_step_apply_alerts() {
  local alerts_json
  alerts_json="$(state_get "batch.alerts")"
  [[ -z "$alerts_json" ]] && alerts_json='[]'
  if [[ "$(printf '%s' "$alerts_json" | json_length)" -eq 0 ]]; then
    note "No batch alerts configured"
    return 0
  fi
  local batch_jobs_json
  batch_jobs_json="$(state_get "batch.jobs")"
  [[ -z "$batch_jobs_json" ]] && batch_jobs_json='{}'
  for job_id in $(printf '%s' "$batch_jobs_json" | python3 -c 'import json,sys; data=json.load(sys.stdin); print("\n".join(data.keys()))' 2>/dev/null || true); do
    if [[ -n "$job_id" ]]; then
      local resp
      resp="$(http_request_body "PUT" "/api/v1/pipelines/${job_id}/alerts" "$alerts_json")"
      state_set "batch.jobs.${job_id}.alerts" "$resp"
      note "alerts applied to batch job pipeline_id=${job_id}"
    fi
  done
}

run_batch_flow() {
  run_checkpointed_step "batch.source_credentials" "Batch: capture source credentials" batch_step_capture_source
  run_checkpointed_step "batch.validate_source" "Batch: validate source connection" batch_step_validate_source
  run_checkpointed_step "batch.connection" "Batch: create source connection" batch_step_create_connection
  run_checkpointed_step "batch.discover_tables" "Batch: discover schemas and tables" batch_step_discover_tables
  run_checkpointed_step "batch.table_selection" "Batch: capture selected tables and load design" batch_step_capture_selection
  run_checkpointed_step "batch.table_configuration" "Batch: configure columns, watermark, filters, and save tables" batch_step_configure_tables
  run_checkpointed_step "batch.dq" "Batch: apply DQ mappings" batch_step_apply_dq
  run_checkpointed_step "batch.alerts_capture" "Batch: capture alert configuration" batch_step_capture_alerts
  run_checkpointed_step "batch.review_save" "Batch: finalize jobs and generate DAGs" batch_step_review_and_save
  run_checkpointed_step "batch.apply_alerts" "Batch: apply alert configuration" batch_step_apply_alerts
}

api_step_run_suite() {
  local extra_args=()
  cd "${REPO_ROOT}"
  if [[ -n "${API_TEST_ARGS:-}" ]]; then
    read -r -a extra_args <<< "${API_TEST_ARGS}"
  fi
  if [[ "$DRY_RUN" -eq 1 ]]; then
    python tests/api/run_tests.py --config "${CONFIG_FILE}" --base-url "${BASE_URL}" --groups "${API_GROUPS}" --dry-run "${extra_args[@]}"
  else
    python tests/api/run_tests.py --config "${CONFIG_FILE}" --base-url "${BASE_URL}" --groups "${API_GROUPS}" "${extra_args[@]}"
  fi
}

main() {
  require_cmd python3
  require_cmd gcloud
  require_cmd aws
  require_cmd ssh
  require_cmd nc
  require_cmd curl
  require_cmd uvicorn

  state_init
  ensure_db_password
  kill_stale_ports
  start_rds_bastion_if_needed
  open_tunnels
  start_backend

  BASE_URL="http://127.0.0.1:${BACKEND_PORT}"
  FLOW_USER_EMAIL="${FLOW_USER_EMAIL:-$(yaml_get "auth.email")}"
  [[ -z "$FLOW_USER_EMAIL" ]] && FLOW_USER_EMAIL="local-ui-flow@example.com"
  HTTP_AUTH_TOKEN="$(make_local_dev_token "$FLOW_USER_EMAIL")"
  if [[ -z "$HTTP_AUTH_TOKEN" ]]; then
    echo "ERROR: could not mint local JWT. Ensure JWT_SECRET is set for the backend." >&2
    exit 1
  fi
  state_set "meta.flow_user_email" "\"${FLOW_USER_EMAIL}\""
  print_resume_hint

  if [[ "$RUN_STREAMING" -eq 1 ]]; then
    run_streaming_flow
  fi
  if [[ "$RUN_BATCH" -eq 1 ]]; then
    run_batch_flow
  fi
  if [[ "$RUN_API" -eq 1 ]]; then
    run_checkpointed_step "api.suite" "API suite: run selected groups" api_step_run_suite
  fi
}

main "$@"
