#!/usr/bin/env bash
# =============================================================================
# run_local_test.sh — One-shot script to set up and test the batch pipeline
#                     DAG generator locally (v2).
#
# What this does
# --------------
#  1. Starts PostgreSQL (control plane) + Airflow via docker-compose.test.yml
#  2. Waits for the control-plane DB to be healthy
#  3. Generates all scheduled DAGs into batch/dags/generated/
#  4. Tests on-demand single-table DAG generation (v2: --ondemand-* CLI mode)
#  5. Runs the pytest validation suite (includes schema_sync + on-demand tests)
#  6. (Optional) Tears down Docker services
#
# Usage
# -----
#   bash batch/tests/run_local_test.sh            # full run, keep stack running
#   bash batch/tests/run_local_test.sh --teardown # tear down after tests
#   bash batch/tests/run_local_test.sh --db-only  # only start the DB, skip Airflow
#
# Prerequisites
# -------------
#   docker, docker compose v2, python 3.11+, psycopg2-binary, pytest
# =============================================================================

set -euo pipefail

# ---------------------------------------------------------------------------
# Resolve repo root regardless of where the script is called from
# ---------------------------------------------------------------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
COMPOSE_FILE="$SCRIPT_DIR/docker-compose.test.yml"

export CONTROL_PLANE_PG_URL="postgresql://cp_user:cp_password@localhost:5433/control_plane"
export BATCH_REPO_ROOT="$REPO_ROOT"

# ---------------------------------------------------------------------------
# Argument parsing
# ---------------------------------------------------------------------------
TEARDOWN=false
DB_ONLY=false

for arg in "$@"; do
  case "$arg" in
    --teardown) TEARDOWN=true ;;
    --db-only)  DB_ONLY=true  ;;
  esac
done

# ---------------------------------------------------------------------------
# Colour helpers
# ---------------------------------------------------------------------------
GREEN='\033[0;32m'; YELLOW='\033[1;33m'; RED='\033[0;31m'; NC='\033[0m'
info()    { echo -e "${GREEN}[INFO]${NC}  $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; }

# ---------------------------------------------------------------------------
# Step 1 — Start Docker services
# ---------------------------------------------------------------------------
info "Step 1/5 — Starting Docker services..."

if $DB_ONLY; then
  docker compose -f "$COMPOSE_FILE" up control-plane-db -d
else
  docker compose -f "$COMPOSE_FILE" up -d
fi

# ---------------------------------------------------------------------------
# Step 2 — Wait for control-plane DB to be healthy
# ---------------------------------------------------------------------------
info "Step 2/5 — Waiting for control-plane DB to be healthy..."

MAX_WAIT=60
ELAPSED=0
until docker compose -f "$COMPOSE_FILE" exec -T control-plane-db \
        pg_isready -U cp_user -d control_plane -q 2>/dev/null; do
  if (( ELAPSED >= MAX_WAIT )); then
    error "Timed out waiting for control-plane-db after ${MAX_WAIT}s"
    docker compose -f "$COMPOSE_FILE" logs control-plane-db
    exit 1
  fi
  sleep 2
  ELAPSED=$(( ELAPSED + 2 ))
done
info "Control-plane DB is healthy."

# ---------------------------------------------------------------------------
# Step 3 — Generate scheduled DAGs
# ---------------------------------------------------------------------------
info "Step 3/5 — Generating scheduled DAGs..."

DAG_OUTPUT="$REPO_ROOT/batch/dags/generated"
mkdir -p "$DAG_OUTPUT"

PYTHON=$(command -v python3 || command -v python)
if [[ -z "$PYTHON" ]]; then
  error "No python3 or python executable found on PATH."
  exit 1
fi

"$PYTHON" "$REPO_ROOT/batch/dag_generator/generate_dags.py" \
  --output-dir "$DAG_OUTPUT"

GENERATED=$(ls "$DAG_OUTPUT"/batch_*.py 2>/dev/null | wc -l | tr -d ' ')
info "Generated ${GENERATED} scheduled DAG file(s) in $DAG_OUTPUT"

if (( GENERATED == 0 )); then
  error "No DAG files were generated. Check DB seed data."
  exit 1
fi

# Copy dag_util.py alongside the DAG files — Airflow needs it as a sibling
# import. On real Composer, generate_dags.py --deploy handles this; locally
# we replicate that step manually (nested file bind-mounts are unsupported).
cp "$REPO_ROOT/batch/utilities/dag_util.py" "$DAG_OUTPUT/dag_util.py"
info "Copied dag_util.py into $DAG_OUTPUT"
rm -rf "$DAG_OUTPUT/dq_handlers"
cp -R "$REPO_ROOT/data_quality/src/dq_handlers" "$DAG_OUTPUT/dq_handlers"
info "Copied dq_handlers into $DAG_OUTPUT"

echo ""
echo "  Generated DAGs:"
ls "$DAG_OUTPUT"/batch_*.py | while read -r f; do
  echo "    $(basename "$f")"
done
echo ""

# ---------------------------------------------------------------------------
# Step 4 — Smoke-test on-demand DAG generation  (v2: --ondemand-* CLI mode)
# ---------------------------------------------------------------------------
info "Step 4/5 — Smoke-testing on-demand DAG generation..."

ONDEMAND_OUTPUT=$(mktemp -d)
ONDEMAND_RUN_ID="smoke$(date +%s | tail -c 5)"

# Use orders (d...0004) as the test table — it has a filter_condition set
ONDEMAND_OUTPUT_LINE=$(
  "$PYTHON" "$REPO_ROOT/batch/dag_generator/generate_dags.py" \
    --ondemand-table-config-id "d0000000-0000-0000-0000-000000000004" \
    --ondemand-load-mode "incremental" \
    --ondemand-run-id "$ONDEMAND_RUN_ID" \
    --output-dir "$ONDEMAND_OUTPUT" \
  | grep "^ONDEMAND_RESULT:" || true
)

if [[ -z "$ONDEMAND_OUTPUT_LINE" ]]; then
  error "On-demand DAG generation did not emit ONDEMAND_RESULT: marker."
  exit 1
fi

# Parse dag_id and path from ONDEMAND_RESULT:<dag_id>:<path>
ONDEMAND_DAG_ID=$(echo "$ONDEMAND_OUTPUT_LINE" | cut -d: -f2)
ONDEMAND_DAG_PATH=$(echo "$ONDEMAND_OUTPUT_LINE" | cut -d: -f3-)

if [[ ! -f "$ONDEMAND_DAG_PATH" ]]; then
  error "On-demand DAG file not found at: $ONDEMAND_DAG_PATH"
  exit 1
fi

# Quick sanity checks on the generated on-demand DAG
if ! grep -q "schedule_interval=None" "$ONDEMAND_DAG_PATH"; then
  error "On-demand DAG must have schedule_interval=None"
  exit 1
fi
if ! grep -q "_schema_sync" "$ONDEMAND_DAG_PATH"; then
  error "On-demand DAG must contain a schema_sync task"
  exit 1
fi
if ! grep -q "ondemand" "$ONDEMAND_DAG_PATH"; then
  error "On-demand DAG must be tagged with 'ondemand'"
  exit 1
fi

info "On-demand DAG generated: $ONDEMAND_DAG_ID"
info "  schedule_interval=None ✓  schema_sync task ✓  ondemand tag ✓"
rm -rf "$ONDEMAND_OUTPUT"

# ---------------------------------------------------------------------------
# Step 5 — Run pytest validation suite
# ---------------------------------------------------------------------------
info "Step 5/5 — Running pytest validation suite..."

"$PYTHON" -m pytest \
  "$SCRIPT_DIR/test_scripts/test_dag_generator.py" \
  -v \
  --tb=short \
  --no-header \
  -p no:warnings

echo ""
info "All tests passed."

# ---------------------------------------------------------------------------
# Print Airflow UI info
# ---------------------------------------------------------------------------
if ! $DB_ONLY; then
  echo ""
  echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
  echo -e "${GREEN}  Airflow UI:   http://localhost:8080  (admin / admin)${NC}"
  echo -e "${GREEN}  Control DB:   postgresql://cp_user:cp_password@localhost:5433/control_plane${NC}"
  echo -e "${GREEN}━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━${NC}"
  echo ""
  warn "The generated DAGs are mounted into the Airflow container."
  warn "Airflow will parse them automatically — check the UI for import errors."
fi

# ---------------------------------------------------------------------------
# Optional teardown
# ---------------------------------------------------------------------------
if $TEARDOWN; then
  info "Tearing down Docker services..."
  docker compose -f "$COMPOSE_FILE" down -v
  info "Stack removed."
fi
