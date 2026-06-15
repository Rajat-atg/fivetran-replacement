# Batch DAG Generator

Reads active batch pipeline configuration from the **PostgreSQL control-plane DB** and generates Apache Airflow DAG files automatically. Generated files are written to `batch/dags/generated/` and can be deployed to Cloud Composer in the same step.

---

## Overview

Instead of hand-writing one DAG file per source table, the generator reads control-plane metadata and reconciles shared `batch_dag_group` records before producing DAG files. Any change to table configuration is reflected the next time the generator runs.

The exact grouping key is:

```text
(env_id, destination_region, connector_type,
 source_database_if_rdbms, schedule, load_type)
```

`batch_job` remains pipeline-owned. `batch_dag_group_member` links its table
configs into shared DAGs. RDBMS, Google Sheets, and Google Drive are executable;
S3 and webhook landing are rejected.

Every object chain uses target locking, schema sync, connector extraction to
staging, target load/merge, DQ, all-done lock release, and telemetry. Regional
extractor URLs are resolved from `small_extractor_cf_url.<region>` and
`workspace_extractor_url.<region>`.

---

## Files

| File | Purpose |
|---|---|
| `generate_dags.py` | Main script — run this to produce DAG files |
| `dag_config.json` | Tunable settings (chunk size, GCS paths, schedule labels, GCP config) |
| `samples/seed_batch_test_data.sql` | DML to seed test data covering all scenarios |
| `README.md` | This file |

Generated DAG files are written to `batch/dags/generated/` (gitignored — they are build artefacts).
`dag_util.py` lives in `batch/utilities/` and must be deployed alongside the DAG files (see [Deployment](#deployment)).

---

## Prerequisites

```bash
pip install psycopg2-binary google-cloud-bigquery google-auth apache-airflow
```

---

## `CONTROL_PLANE_PG_URL` — PostgreSQL connection setup

`generate_dags.py` reads all configuration from the control-plane PostgreSQL DB (Cloud SQL). It locates the DB via the `CONTROL_PLANE_PG_URL` environment variable — a standard PostgreSQL DSN:

```
postgresql://USERNAME:PASSWORD@HOST:5432/DB_NAME
```

### Local development

Export the variable before running the generator. Use the **public IP** of the Cloud SQL instance (requires your machine's IP to be authorised — see below):

```bash
export CONTROL_PLANE_PG_URL="postgresql://USERNAME:PASSWORD@PUBLIC_IP:5432/DB_NAME"

# dry run — no DB writes, no files generated
python batch/dag_generator/generate_dags.py --dry-run

# full run — writes DAG files to batch/dags/generated/
python batch/dag_generator/generate_dags.py
```

Credentials are stored in `terraform/terraform.control-plane.auto.tfvars` as `sql_user_name`, `sql_user_password`, and `sql_db_name`. The public IP is visible in the Cloud SQL console.

### Authorising your IP for public access

```bash
# Add your current IP to Cloud SQL authorised networks
gcloud sql instances patch YOUR_INSTANCE_NAME \
  --authorized-networks=$(curl -s https://checkip.amazonaws.com)/32 \
  --project=PROJECT_ID
```

> `--authorized-networks` **replaces** the full list. Include any existing IPs alongside your new one.

### Cloud Composer

In Composer, use the **private IP** (Composer runs inside the same VPC). Set `CONTROL_PLANE_PG_URL` as an Airflow Variable:

```bash
gcloud composer environments update YOUR_COMPOSER_ENV \
  --location=REGION \
  --project=PROJECT_ID \
  --update-airflow-variables=CONTROL_PLANE_PG_URL="postgresql://USERNAME:PASSWORD@PRIVATE_IP:5432/DB_NAME"
```

Or set it in the Composer UI: **Admin → Variables → Add**.

`CONTROL_PLANE_PG_URL` is the only Airflow Variable the generated batch DAGs require. Shared runtime settings such as `small_extractor_cf_url` and `composer_dags_bucket` are read from `control_plane_runtime_config` in the control-plane DB.

> The private IP is stored in the `DB_HOST` Secret Manager secret created by Terraform, or visible in the Cloud SQL console under **Overview → Connect**.

---

## Usage

```bash
# Dry run — prints plan, no DB connection, no files written
python batch/dag_generator/generate_dags.py --dry-run

# Generate all active jobs
python batch/dag_generator/generate_dags.py

# Generate for a single job_id only
python batch/dag_generator/generate_dags.py --job-id c0000000-0000-0000-0000-000000000002

# Override output directory
python batch/dag_generator/generate_dags.py --output-dir /tmp/test-dags

# Override max tables per DAG chunk (without editing dag_config.json)
python batch/dag_generator/generate_dags.py --max-tables 10

# Generate and upload to Cloud Composer
python batch/dag_generator/generate_dags.py --deploy
```

---

## How the generator works — end to end

```
dag_config.json
      │
      ▼
_load_config()              reads and strips comment keys from JSON
      │
      ▼
_fetch_active_jobs()        queries batch_job JOIN pipelines from control-plane PG
      │
      ▼
  for each active job:
      │
      ├─ _fetch_table_configs()     queries batch_table_config JOIN batch_connection
      │
      ├─ resolve_control_plane_runtime_config_for_job() resolves env-scoped runtime settings
      │
      ├─ math.ceil(tables / max_tables_per_dag) chunks
      │
      └─ for each chunk:
            │
            ├─ _fetch_column_configs()   queries batch_column_config per table
            ├─ _build_source_query()     builds JDBC SELECT (with watermark WHERE for INCREMENTAL)
            ├─ _build_schema_json()      builds BQ schema JSON for MERGE
            ├─ _render_dag()             fills DAG file template
            └─ writes <dag_id>.py to output_dir
                  │
                  ▼
            (if --deploy)
            deploy_to_composer()    uploads dag_util.py + DAG files to GCS via gcloud
```

---

## Generated DAG patterns (per table)

### FULL_LOAD  (`scd_type` is irrelevant — NULL)
```
<table>_extract        DataflowStartFlexTemplateOperator  (JDBC → BQ staging)
<table>_truncate_load  PythonOperator → truncate_bigquery_table + load from staging
```

### INCREMENTAL + SCD1  (upsert / overwrite)
```
<table>_get_watermark  PythonOperator → get_max_dt_tm_func_default
<table>_extract        DataflowStartFlexTemplateOperator  (JDBC → BQ staging, WHERE col >= watermark)
<table>_upsert         PythonOperator → big_query_merge_function  (MERGE upsert)
```

### INCREMENTAL + SCD2  (history-preserving)
```
<table>_get_watermark  PythonOperator → get_max_dt_tm_func_default
<table>_extract        DataflowStartFlexTemplateOperator  (JDBC → BQ staging, WHERE col >= watermark)
<table>_scd2_merge     PythonOperator → big_query_scd2_merge_function  (MERGE + INSERT)
```

> `FULL_LOAD + SCD2` is intentionally not supported — truncate-and-reload destroys SCD2 history.

---

## Deployment

`deploy_to_composer()` uploads two things to the GCS DAGs bucket:

| File | Destination | Purpose |
|---|---|---|
| `batch/utilities/dag_util.py` | `gs://bucket/dags/dag_util.py` | Utility module imported by all DAGs |
| `batch/dags/generated/*.py` | `gs://bucket/dags/<dag_id>.py` | Generated DAG files |

Generated DAGs import `dag_util` as a sibling file (`from dag_util import ...`). Composer adds the DAGs bucket root to `sys.path` automatically, so no path manipulation is needed in Composer.

---

## Configuration — `dag_config.json`

| Key | Type | Description |
|---|---|---|
| `max_tables_per_dag` | `int` | Max source tables per DAG chunk. Increase if scheduler lag is acceptable. |
| `dag_start_date` | `string` | Airflow `start_date` in `YYYY-MM-DD`. |
| `output_dir` | `string` | Where generated `.py` files are written. Relative to repo root. |
| `pg_conn_str_env_var` | `string` | Name of the env var / Airflow Variable holding the PG DSN. Default: `CONTROL_PLANE_PG_URL`. |
| `repo_root_env_var` | `string` | Env var name for local repo root override. Default: `BATCH_REPO_ROOT`. |
| `schedule_labels` | `object` | Maps cron expressions to readable labels used in DAG IDs. |
| `gcp.project_id` | `string` | GCP project — required for `--deploy`. |
| `gcp.composer_dags_bucket` | `string` | GCS URI of the Composer DAGs folder, e.g. `gs://your-bucket/dags`. |

---

## Testing with seed data

`samples/seed_batch_test_data.sql` seeds the control-plane DB with:

| Job | Load type | Schedule | Tables | DB type |
|---|---|---|---|---|
| `batch_full_load_daily` | FULL_LOAD | `@daily` | customers, products | MySQL + PostgreSQL |
| `batch_incremental_daily_0200` | INCREMENTAL | `0 2 * * *` | orders (SCD1), transactions (SCD2) | MySQL |
| `batch_incremental_daily_0600` | INCREMENTAL | `0 6 * * *` | audit_events (SCD1) | PostgreSQL |

Apply it against a fresh control-plane DB:

```bash
psql "$CONTROL_PLANE_PG_URL" -f batch/dag_generator/samples/seed_batch_test_data.sql
```

Then run the generator:

```bash
python batch/dag_generator/generate_dags.py --dry-run   # verify config
python batch/dag_generator/generate_dags.py              # generate files
ls batch/dags/generated/                                 # inspect output
```
