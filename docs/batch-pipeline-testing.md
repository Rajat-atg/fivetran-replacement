# Batch Pipeline — Testing Guide

This document covers two levels of testing for the batch pipeline:

- **DAG generator validation** — local Docker stack, no GCP required. Validates that `generate_dags.py` produces correct DAG files for every load-type and routing combination.
- **End-to-end load testing** — requires a real AWS RDS PostgreSQL instance and a GCP project (Cloud Composer, Dataflow, BigQuery). Validates that data actually moves from source to BigQuery correctly for each load strategy.

For the terminal wrappers around local backend startup, tunnel management, DAG deployment, and API tests, see [api-test-suite.md](api-test-suite.md).

---

## Part 1 — DAG Generator Validation (local)

The test stack replaces Cloud Composer and Cloud SQL with Docker containers so you can validate the full generate → parse → schedule cycle without a GCP project.

```
seed_batch_test_data.sql
        │
        ▼
PostgreSQL (control-plane-db)   ◄─── docker-compose.test.yml
        │
        │  generate_dags.py
        ▼
batch/dags/generated/*.py
        │
        ├── pytest validation suite
        │     (task presence, dependency chains, routing paths)
        │
        └── Airflow (scheduler + webserver)
              DAGs volume-mounted, parsed on startup
              http://localhost:8080
```

---

## Prerequisites

| Requirement | Version |
|---|---|
| Docker + Docker Compose v2 | any recent |
| Python | 3.11+ |
| `psycopg2-binary` | `pip install psycopg2-binary` |
| `pytest` | `pip install pytest` |

---

## Test DB layout

The seed file (`batch/dag_generator/samples/seed_batch_test_data.sql`) populates **11 tables across 4 jobs**, covering every load-type and routing combination.

| Job | Load type | Schedule | Tables | Routing |
|---|---|---|---|---|
| c...0001 | `FULL_LOAD` | `@daily` | customers (MySQL), products (PG), inventory (MSSQL) | CF + Dataflow |
| c...0002 | `INCREMENTAL` | `0 2 * * *` | orders — SCD1 (MySQL), transactions — SCD2 (MySQL), audit_events — SCD1 (PG) | CF + Dataflow |
| c...0003 | `INCREMENTAL` | `0 6 * * *` | user_sessions — SCD1 (MySQL), employee_history — SCD2 (PG), contract_history — SCD2 (MSSQL) | Dataflow |
| c...0004 | `FULL_LOAD` | `0 1 * * *` | reference_data (PG), config_settings (MSSQL) | CF only |

**Load-type × routing coverage matrix**

| Load type | SCD type | Routing | Example table |
|---|---|---|---|
| `FULL_LOAD` | — | Cloud Function (`small`) | customers, inventory, reference_data |
| `FULL_LOAD` | — | Dataflow (`large`) | products |
| `INCREMENTAL` | SCD1 | Cloud Function (`small`) | orders, audit_events, user_sessions |
| `INCREMENTAL` | SCD1 | Dataflow (`large`) | *(auto-downgrades from Dataflow via size check)* |
| `INCREMENTAL` | SCD2 | Dataflow (`large`) | transactions, employee_history, contract_history |

---

## Quick start — one command

```bash
# From repo root
bash batch/tests/run_local_test.sh
```

This script:
1. Starts PostgreSQL (control plane) and Airflow via `docker-compose.test.yml`
2. Waits for the DB health check to pass
3. Runs `generate_dags.py` → writes 4 DAG files to `batch/dags/generated/`
4. Runs `pytest batch/tests/test_scripts/test_dag_generator.py -v`
5. Prints the Airflow UI URL

**Flags**

```bash
bash batch/tests/run_local_test.sh --teardown  # tear down stack after tests
bash batch/tests/run_local_test.sh --db-only   # start only the DB, skip Airflow
```

---

## Step-by-step manual run

### 1. Start the control-plane DB

```bash
docker compose -f batch/tests/docker-compose.test.yml up control-plane-db -d
```

The container runs the schema DDL and seed DML automatically on first start (via `/docker-entrypoint-initdb.d/`). Wait for it to be healthy:

```bash
docker compose -f batch/tests/docker-compose.test.yml ps
# control-plane-db should show "(healthy)"
```

### 2. Generate DAGs

```bash
export CONTROL_PLANE_PG_URL="postgresql://cp_user:cp_password@localhost:5433/control_plane"
export BATCH_REPO_ROOT="$(pwd)"

python batch/dag_generator/generate_dags.py
```

Expected output: 4 files written to `batch/dags/generated/`:

```
batch_full_load_daily_001.py
batch_incremental_daily_0200_001.py
batch_incremental_daily_0600_001.py
batch_full_load_nightly_0100_001.py
```

To preview without writing files:

```bash
python batch/dag_generator/generate_dags.py --dry-run
```

To generate a single job:

```bash
python batch/dag_generator/generate_dags.py \
  --job-id c0000000-0000-0000-0000-000000000001
```

### 3. Run the pytest suite

```bash
pytest batch/tests/test_scripts/test_dag_generator.py -v
```

### 4. Start Airflow (optional — for visual DAG inspection)

```bash
docker compose -f batch/tests/docker-compose.test.yml up -d
```

Open **http://localhost:8080** — login: `admin` / `admin`.

The generated DAGs in `batch/dags/generated/` are volume-mounted into the Airflow container and parsed automatically. Check the **DAGs** list for import errors.

---

## What the tests validate

Tests live in `batch/tests/test_scripts/test_dag_generator.py`.

### T-01 — Generator output

| Check | Detail |
|---|---|
| Exit code zero | `generate_dags.py` returns `0` for all jobs |
| Exactly 4 DAG files | One per job in the seed |
| Valid Python syntax | `compile()` passes for every generated file |
| DAG ID naming | Matches `batch_{load_type_slug}_{schedule_label}_{chunk:03d}` |
| `--dry-run` writes no files | Output directory stays empty |

### T-02 — `FULL_LOAD @daily` (Job c...0001)

| Check | Expected |
|---|---|
| Schedule | `schedule_interval="@daily"` |
| 3 tables present | `customers_extract`, `products_extract`, `inventory_extract` |
| Task type | `_truncate_load` for all 3, no `_upsert` or `_scd2_merge` |
| Small tables use CF | `customers`, `inventory` → `call_small_extractor_cf` |
| Large table uses Dataflow | `products` → `DataflowStartFlexTemplateOperator` |
| Dependency chain | `extract >> truncate_load >> run_dq` |

### T-03 — `INCREMENTAL 0 2 * * *` (Job c...0002)

| Check | Expected |
|---|---|
| Schedule | `schedule_interval="0 2 * * *"` |
| Watermark tasks | `_get_watermark` present for all 3 tables |
| SCD1 tables | `orders_upsert`, `audit_events_upsert` → `big_query_merge_function` |
| SCD2 table | `transactions_scd2_merge` → `big_query_scd2_merge_function` |
| Routing | `orders` → CF, `transactions` → Dataflow |
| Merge keys | `order_id` embedded in DAG |
| Incremental default | `1970-01-01 00:00:00` embedded |
| Dependency chain | `get_watermark >> extract >> upsert/scd2_merge >> run_dq` |

### T-04 — `INCREMENTAL 0 6 * * *` (Job c...0003)

| Check | Expected |
|---|---|
| SCD1 table | `user_sessions_upsert` |
| SCD2 tables | `employee_history_scd2_merge`, `contract_history_scd2_merge` |
| SCD2 column names | `eff_from`, `eff_to`, `is_current`, `is_active` embedded |

### T-05 — `FULL_LOAD 0 1 * * *` (Job c...0004)

| Check | Expected |
|---|---|
| Both tables use CF | `reference_data`, `config_settings` → `call_small_extractor_cf` |
| No watermark tasks | `_get_watermark` absent |

### T-06 — `--job-id` flag

| Check | Expected |
|---|---|
| Single-job generation | `--job-id c...0001` produces exactly 1 file |
| Unknown job-id | No files written, non-zero exit or empty output |

### T-07 — Coverage matrix (across all DAGs)

| Check | Expected |
|---|---|
| FULL_LOAD CF + Dataflow paths | Both present |
| INCREMENTAL SCD1 | `big_query_merge_function` present |
| INCREMENTAL SCD2 | `big_query_scd2_merge_function` present |
| 3 DB types | `jdbc:mysql://`, `jdbc:postgresql://`, `jdbc:sqlserver://` all present |
| DQ checks | `run_dq_checks_for_table` in every generated DAG |
| Size check task | `check_dataflow_extract_size` present for Dataflow tables |

---

## Inspecting DAGs in Airflow

After starting the full stack, the Airflow scheduler parses `batch/dags/generated/`. To check for import errors:

```bash
# From inside the scheduler container
docker exec airflow_scheduler_test airflow dags list-import-errors
```

To manually trigger a DAG run (tasks will fail without real GCP, but the task graph is exercised):

```bash
docker exec airflow_scheduler_test \
  airflow dags trigger batch_full_load_daily_001
```

To inspect the task graph:

```bash
docker exec airflow_scheduler_test \
  airflow tasks list batch_full_load_daily_001 --tree
```

---

## Tear down

```bash
docker compose -f batch/tests/docker-compose.test.yml down -v
```

The `-v` flag removes the named volumes (`cp_db_data`, `airflow_meta_data`, `airflow_logs`). Omit it to preserve the DB state between runs.

---

## Part 2 — End-to-End Load Testing (against real AWS RDS + GCP)

This section covers testing that actual data moves correctly from the source database through Dataflow into BigQuery for each load type.

### Prerequisites

| Requirement | Notes |
|---|---|
| AWS RDS PostgreSQL instance | All 11 source tables will be created here |
| GCP project with Cloud Composer | DAGs deployed via `generate_dags.py --deploy` |
| BigQuery datasets | `raw`, `hr`, `work` datasets must exist in the target project |
| Secret Manager secret | JDBC credentials for the RDS instance |

---

### Step 1 — Seed the source database

Recommended path:

```bash
RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh
```

That script provisions the RDS and bastion resources if needed and seeds the batch source tables. See [rds-source-setup.md](rds-source-setup.md) for details.

Manual fallback: run [`batch/tests/source_data/rds_postgres_source_seed.sql`](../batch/tests/source_data/rds_postgres_source_seed.sql) against your RDS PostgreSQL instance.

This creates three schemas that mirror the `source_schema` values in `batch_table_config`, so the Dataflow JDBC queries resolve without any changes to the control-plane config:

| Schema | Tables | Load type |
|---|---|---|
| `app_db` | customers, orders, transactions, user_sessions | FULL_LOAD + INCREMENTAL SCD1/SCD2 |
| `public` | products, audit_events, employee_history, reference_data | FULL_LOAD + INCREMENTAL SCD1/SCD2 |
| `dbo` | inventory, contract_history, config_settings | FULL_LOAD + INCREMENTAL SCD2 |

Verify the seed:

```sql
SELECT 'app_db.customers'        AS tbl, COUNT(*) AS rows FROM app_db.customers
UNION ALL SELECT 'public.products',        COUNT(*) FROM public.products
UNION ALL SELECT 'dbo.inventory',          COUNT(*) FROM dbo.inventory
UNION ALL SELECT 'public.reference_data',  COUNT(*) FROM public.reference_data
UNION ALL SELECT 'app_db.orders',          COUNT(*) FROM app_db.orders
UNION ALL SELECT 'public.audit_events',    COUNT(*) FROM public.audit_events
UNION ALL SELECT 'app_db.user_sessions',   COUNT(*) FROM app_db.user_sessions
UNION ALL SELECT 'app_db.transactions',    COUNT(*) FROM app_db.transactions
UNION ALL SELECT 'public.employee_history',COUNT(*) FROM public.employee_history
UNION ALL SELECT 'dbo.contract_history',   COUNT(*) FROM dbo.contract_history
UNION ALL SELECT 'dbo.config_settings',    COUNT(*) FROM dbo.config_settings;
```

Expected row counts: 10, 12, 8, 10, 9, 10, 8, 8, 9, 8, 7.

---

### Step 2 — Create the RDS credentials secret in Secret Manager

The batch extractor reads the RDS username and password from a GCP Secret Manager secret at runtime. The secret payload must be a JSON object with `username` and `password` keys.

```bash
# Create the secret (first time)
echo -n '{"username":"dbadmin","password":"<RDS_PASSWORD>"}' | \
  gcloud secrets create rds-batch-test-creds \
    --data-file=- \
    --project=<GCP_PROJECT_ID>

# Add a new version if the secret already exists
echo -n '{"username":"dbadmin","password":"<RDS_PASSWORD>"}' | \
  gcloud secrets versions add rds-batch-test-creds \
    --data-file=- \
    --project=<GCP_PROJECT_ID>

# Verify the value was stored correctly
gcloud secrets versions access latest \
  --secret=rds-batch-test-creds \
  --project=<GCP_PROJECT_ID>
```

Replace `<RDS_PASSWORD>` with the value used when provisioning the RDS instance (the `RDS_PASSWORD` env var from Step 1).

The `secret_ref` to use in the next step is:
```
projects/<GCP_PROJECT_ID>/secrets/rds-batch-test-creds/versions/latest
```

---

### Step 3 — Point the control-plane connections at RDS

Run [`batch/tests/source_data/update_connections_to_rds.sql`](../batch/tests/source_data/update_connections_to_rds.sql) against the **control-plane PostgreSQL DB** (Cloud SQL), after filling in your RDS host, port, and Secret Manager path:

```sql
-- Replace these three values before running
-- <RDS_HOST>    e.g. mydb.cluster-abc.us-east-1.rds.amazonaws.com
-- <RDS_PORT>    e.g. 5432
-- <SECRET_ARN>  e.g. projects/<GCP_PROJECT_ID>/secrets/rds-batch-test-creds/versions/latest
```

This rewires all three `batch_connection` rows (originally MySQL, PostgreSQL, MSSQL) to point at the single RDS instance using the PostgreSQL JDBC driver.

---

### Step 4 — Generate and deploy DAGs via the API

Recommended path from the repo root:

```bash
make batch-dags-deploy
```

Common variants:

```bash
make batch-dags-generate
make batch-dags-deploy ARGS="--jobs c0000000-0000-0000-0000-000000000002"
make batch-dags-deploy ARGS="--trigger d0000000-0000-0000-0000-000000000004"
```

This wrapper opens the Cloud SQL tunnel, starts the local backend, authenticates, and runs the seeded DAG generation flow. Deployment happens only when `batch.dag.composer_bucket` is set in [`tests/api/test_config.yaml`](../tests/api/test_config.yaml).

If you need the raw script instead of the Make target:

```bash
bash tests/api/run_batch_dag_test_local.sh
```

Manual API fallback:

```bash
curl -s -X POST http://localhost:8080/api/v1/batch/dags/generate \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <TOKEN>" \
  -d '{
    "job_id": "<BATCH_JOB_UUID>",
    "gcp_project_id": "<GCP_PROJECT_ID>",
    "composer_dags_bucket": "gs://<COMPOSER_BUCKET>/dags",
    "deploy": true
  }' | jq .
```

**Response shape:**

```json
{
  "ok": true,
  "dag_ids": ["batch_full_load_daily_001", "batch_incremental_daily_0200_001"],
  "files_written": ["/repo/batch/dags/generated/batch_full_load_daily_001.py"],
  "job_count": 2,
  "dry_run": false,
  "deployed": true,
  "errors": []
}
```

The CLI (`python batch/dag_generator/generate_dags.py`) still works for local development and is driven by `dag_config.json`.

---

### Step 5 — Trigger and verify each load type

#### FULL_LOAD — verify complete replacement

Trigger `batch_full_load_daily_001` or `batch_full_load_nightly_0100_001`.

After the run, verify in BigQuery:

```sql
-- All rows from source should be present; row count matches RDS
SELECT COUNT(*) FROM raw.customers;      -- expect 10
SELECT COUNT(*) FROM raw.products;       -- expect 12
SELECT COUNT(*) FROM raw.inventory;      -- expect 8
SELECT COUNT(*) FROM raw.reference_data; -- expect 10
SELECT COUNT(*) FROM raw.config_settings;-- expect 7
```

Re-trigger the DAG. Row counts must stay the same (truncate + reload, not append).

---

#### INCREMENTAL SCD1 — verify upsert behaviour

The seed data is split into Batch A (older `updated_at`) and Batch B (newer `updated_at`). On first run, all rows land because the watermark default is `1970-01-01 00:00:00`. To test the incremental step:

1. After the first run, confirm all rows landed in BQ.
2. Delete Batch B rows from the source and re-insert them with a bumped `updated_at` timestamp to simulate a second extraction window.
3. Trigger the DAG again — only the re-inserted rows should be extracted and merged.

Key assertions after the second run:

```sql
-- orders/1005: status must be DELIVERED (updated from SHIPPED in Batch B)
SELECT status FROM raw.orders WHERE order_id = 1005;  -- expect DELIVERED

-- No duplicate rows — SCD1 overwrites in-place
SELECT order_id, COUNT(*) FROM raw.orders GROUP BY order_id HAVING COUNT(*) > 1;  -- expect 0 rows
```

---

#### INCREMENTAL SCD2 — verify history preservation

After the first run all rows land with `is_current = TRUE`. After the second run (Batch B changes applied), verify history was preserved:

```sql
-- employee 201 (Sarah Connor): promoted in Batch B
-- Old row must be expired, new row must be current
SELECT employee_id, job_title, is_current, effective_from, effective_to
FROM hr.employee_history
WHERE employee_id = 201
ORDER BY effective_from;

-- Expected: 2 rows
--   row 1: job_title='Software Engineer II', is_current=FALSE, effective_to set
--   row 2: job_title='Staff Engineer',       is_current=TRUE,  effective_to NULL

-- No two current rows for the same entity
SELECT employee_id, COUNT(*) FROM hr.employee_history
WHERE is_current = TRUE
GROUP BY employee_id HAVING COUNT(*) > 1;  -- expect 0 rows
```

Apply the same pattern for `raw.transactions` (txn_id=5005: PENDING→SETTLED) and `hr.contract_history` (contract_id=3003: CONTRACT→PERMANENT).

---

### End-to-end verification checklist

| Test | Pass condition |
|---|---|
| FULL_LOAD row count matches source | ✓ |
| FULL_LOAD re-run does not duplicate rows | ✓ |
| INCREMENTAL SCD1 upserts updated rows | ✓ |
| INCREMENTAL SCD1 no duplicate PKs in BQ | ✓ |
| INCREMENTAL SCD2 old version expired (`is_current=FALSE`, `effective_to` set) | ✓ |
| INCREMENTAL SCD2 new version inserted (`is_current=TRUE`, `effective_to NULL`) | ✓ |
| INCREMENTAL SCD2 no two current rows for same entity | ✓ |
| `batch_run_log` rows written for each task | ✓ |

---

## Related docs

- [batch-pipeline-architecture.md](batch-pipeline-architecture.md) — DAG structure, load types, task callables
- [backend-api-testing-guide.md](backend-api-testing-guide.md) — Control-plane API testing
- [local-dev-setup.md](local-dev-setup.md) — General local environment setup
