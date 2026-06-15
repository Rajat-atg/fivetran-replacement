# Batch Pipeline Architecture — Version 2

> This is the **second version** of the batch pipeline architecture, reflecting design decisions made after the initial implementation. The original document is at [batch-pipeline-architecture.md](batch-pipeline-architecture.md). Do not modify the v1 document.

End-to-end technical reference for the batch ingestion pipeline: PostgreSQL/MySQL/MSSQL (via SSH tunnel) → Dataflow Flex Template → BigQuery via Cloud Composer.

---

## Overview

The batch pipeline extracts data from relational databases through an **SSH tunnel** managed by the Cloud team, and loads it into BigQuery using **Google Dataflow Flex Templates** (`Jdbc_to_BigQuery_Flex`). Cloud Composer (managed Airflow) schedules and orchestrates the DAGs. Pipeline configuration is stored in the shared PostgreSQL control-plane database.

```
Source DB (PostgreSQL / MySQL / MSSQL)
        │
        │  SSH tunnel (owned by Cloud team)
        │  JDBC (via Dataflow Flex Template)
        ▼
   Dataflow Job
   (Jdbc_to_BigQuery_Flex)
        │  optional: WHERE filter_condition AND incremental_col >= watermark
        │  appends: _sync_date, _sync_user audit fields
        ▼
   BigQuery staging table
        │
        │  MERGE SQL (SCD1 or SCD2)
        │  or TRUNCATE + load (FULL_LOAD)
        ▼
   BigQuery target table
        │
        │  run outcome → batch_run_log
        ▼
   Control-plane DB (PostgreSQL on Cloud SQL)
```

---

## v2 Design Decisions

### SSH Tunnel Connection

PostgreSQL (and other RDBMS) sources are accessed via an SSH tunnel fully owned and managed by the Cloud team. The platform does **not** manage the tunnel itself.

The Cloud team hands over:
- `hostname` — the actual database hostname, reachable through the tunnel
- `username`
- `password`

These credentials are stored in **Google Secret Manager** by the backend at connection-creation time. The control-plane DB stores only the `secret_ref` path. The Dataflow job retrieves credentials from Secret Manager at runtime using the Composer service account identity.

> Note: In the current Fivetran workflow, passwords are auto-generated and injected into the connection. In this platform, the Cloud team provides credentials explicitly and the data team enters them in the UI once.

---

### Schema Change Management

Schema changes are handled additively, mirroring Fivetran's behavior:

| Change type | Behavior |
|---|---|
| New column added at source | Added to `batch_column_config` with `include = FALSE` (unselected by default). User must activate it. |
| Column removed at source | Marked `is_active = FALSE` in `batch_column_config`. Column is **not** removed from the BigQuery target. Shown as "Deleted" in UI. |
| Column type changed | Flagged in `batch_schema_change_log` for user review. No automatic type change is applied. |

**"Refresh Schema" UI action:**

A button on the pipeline detail screen triggers:
1. `POST /api/v1/batch/table-configs/{table_config_id}/refresh-schema`
2. Backend calls `INFORMATION_SCHEMA` on the source (through the SSH tunnel)
3. Diffs result against current `batch_column_config` rows
4. New columns → inserted with `include = FALSE` (unselected; user must explicitly activate)
5. Missing columns → updated to `is_active = FALSE` (shown as "Deleted" in UI; left in BQ untouched)
6. All changes appended to `batch_schema_change_log`
7. UI renders a diff view: green for new (unselected), red strikethrough for deleted

**BQ column addition — when does it happen?**

Dataflow does **not** automatically add new columns to an existing BigQuery table. The column is added to BQ by the `<table>_schema_sync` DAG task, which runs at the start of every scheduled and on-demand DAG run. When the user activates a new column (sets `include = TRUE`), it will be picked up and added to BQ on the next run of the `schema_sync` task — no manual BQ schema change is needed. Deleted/inactive columns (`is_active = FALSE`) are never removed from BQ.

---

### Flexible Load Type Triggers

Any table can be run in full-load or incremental mode at any time, independently of its default configuration. Two types of UI-triggered runs exist alongside the scheduled runs:

| Table default | Scheduled runs | UI trigger: Full Load | UI trigger: Incremental |
|---|---|---|---|
| `FULL_LOAD` | Full load on cron | Yes | Not applicable |
| `INCREMENTAL` | Incremental on cron | Yes (re-seeds table) | Yes |

Trigger endpoints:
- `POST /api/v1/pipelines/{pipeline_id}/trigger/full-load` — ignores watermark, extracts all rows, truncates + loads target
- `POST /api/v1/pipelines/{pipeline_id}/trigger/incremental` — uses last watermark, merges into target

The `batch_run_log` records `triggered_by` as `'schedule'`, `'manual_full'`, or `'manual_incremental'`.

`FULL_LOAD` with schedule `@once` is treated as a persisted one-time bootstrap config, not as a manual trigger. It should be stored as its own `batch_table_config` row and generated into a normal DAG with `schedule_interval='@once'`. The manual trigger endpoint remains the ad hoc re-run path.

---

### Filter Conditions

In addition to the incremental watermark (`WHERE incremental_col >= watermark`), users can define an **arbitrary SQL filter condition** per table. This is appended to the Dataflow query's WHERE clause.

Example: `status = 'ACTIVE'` or `region_code = 'APAC'`

Final query template:
```sql
SELECT <col_list>
FROM <schema>.<table>
WHERE (<filter_condition>)          -- user-defined, optional
  AND <incremental_col> >= '<watermark>'  -- incremental only
```

For full-load tables with a filter condition:
```sql
SELECT <col_list>
FROM <schema>.<table>
WHERE (<filter_condition>)
```

The filter condition is stored in `batch_table_config.filter_condition`. It is validated at config-save time by the backend (basic SQL injection guard — only allow `WHERE` clause fragments, no subqueries, no semicolons).

---

### Audit Fields

Every ingested row in every target BigQuery table receives two platform-managed audit columns automatically appended by the DAG at load time:

| Column | Type | Description |
|---|---|---|
| `_sync_date` | `TIMESTAMP` | Timestamp of the ingestion run (Airflow task execution time) |
| `_sync_user` | `STRING` | Service account email that executed the DAG |

These columns are injected in the `upsert`/`truncate_load` step, not by Dataflow. They are appended to the MERGE SQL as literals. BigQuery target tables are created with these columns included (via `POST /api/v1/batch/bq/tables/ensure`).

The column names are prefixed with `_` to avoid collision with source columns.

---

### Column Metadata in UI

During the column discovery step, users can specify per-column metadata:

| Property | UI control | Stored in |
|---|---|---|
| Primary key (PK) | Checkbox | `batch_column_config.is_pk` |
| NOT NULL | Checkbox | `batch_column_config.is_not_null` |
| Partition key | Checkbox (one column per table) | `batch_column_config.is_partition_key` |

The PK columns are used to derive the `merge_key` for SCD1/SCD2 operations. The partition key is used when creating the BigQuery target table (PARTITION BY this column). NOT NULL is used in schema validation at DQ rule time.

---

## Load Strategies

### FULL_LOAD

Extracts all rows (filtered by `filter_condition` if set). Truncates the BigQuery target then loads from staging. Appends audit fields.

```
Dataflow (SELECT <cols> FROM table [WHERE filter_condition])
  → BQ staging (isTruncate=true)
  → dag_util.truncate_bigquery_table(target)
  → dag_util.big_query_merge_function(target ← staging)
  → Append _sync_date, _sync_user literals
```

### INCREMENTAL + SCD Type 1

Extracts rows modified since the last watermark (also filtered by `filter_condition` if set). Merges into target — matched rows updated, new rows inserted. No history preserved.

```
dag_util.get_max_dt_tm_func_default(BQ target, incremental_column)
  → XCom watermark string

Dataflow (SELECT <cols> FROM table
          WHERE (filter_condition) AND incremental_col >= '<watermark>')
  → BQ staging (isTruncate=true)
  → MERGE INTO target
       WHEN MATCHED     → UPDATE SET col = src.col, ..., _sync_date = NOW(), _sync_user = SA
       WHEN NOT MATCHED → INSERT (..., _sync_date, _sync_user)
```

### INCREMENTAL + SCD Type 2

Extracts rows modified since the last watermark. Preserves full row history using `is_current` and `is_active` flags. Audit fields added to both new and expired rows.

```
dag_util.get_max_dt_tm_func_default(BQ target, incremental_column)
  → XCom watermark string

Dataflow (SELECT <cols> FROM table
          WHERE (filter_condition) AND incremental_col >= '<watermark>')
  → BQ staging (isTruncate=true)
  → SCD2 MERGE (two SQL statements):
       1. Expire changed rows:
            UPDATE target SET is_current=FALSE, is_active=FALSE,
                              eff_to = CURRENT_TIMESTAMP
            WHERE merge_key IN (SELECT merge_key FROM staging)
              AND row_hash <> incoming_hash
       2. Insert new current versions:
            INSERT INTO target SELECT ...,
                               TRUE as is_current, TRUE as is_active,
                               CURRENT_TIMESTAMP as eff_from, NULL as eff_to,
                               CURRENT_TIMESTAMP as _sync_date, '<sa>' as _sync_user
            FROM staging
```

---

## DAG Task Topology

Each source object currently runs a guarded connector-specific chain: target lock,
schema sync, extraction to staging, target load/merge, DQ, all-done lock
release, and telemetry. The planned live-discovery, decision, policy, drift
alert, and same-run dynamic-bootstrap preamble is specified in
`batch-connector-api-overhaul-dag-generation-and-schema-evolution.md` and is
not yet emitted by the generator.

### Schema Sync Task (runs first for every table, every run)

```
<table>_schema_sync            PythonOperator
    dag_util.sync_bq_schema(table_config_id=<id>, bq_project=..., sa=...)
    → reads batch_column_config WHERE table_config_id = X
        AND include = TRUE AND is_active = TRUE
    → compares against actual BQ target table schema (via BQ API)
    → for each column present in config but missing from BQ:
        calls bq_client.update_table() to ADD COLUMN
    → columns marked is_active = FALSE are skipped (left in BQ untouched, not selected)
    → no columns are ever removed from BQ
```

> This task is idempotent — if the BQ schema already matches the config it is a no-op. Running it every DAG execution means schema drift is always caught before Dataflow starts, not mid-run.

### INCREMENTAL + SCD1

```
<table>_schema_sync            PythonOperator  (see above)
        │
        ▼
<table>_get_watermark          PythonOperator
    dag_util.get_max_dt_tm_func_default(bq_project, dataset.table, sa, aggr_expr, default)
    → pushes watermark string to XCom
        │
        ▼
<table>_dataflow_extract       DataflowStartFlexTemplateOperator
    template: Jdbc_to_BigQuery_Flex
    query: SELECT <col_list> FROM <schema>.<table>   -- col_list = include=TRUE, is_active=TRUE columns only
           WHERE (<filter_condition>)                 -- injected if set
             AND <incremental_col> >= '{{ xcom_pull }}'
    outputTable: bq_project:staging_dataset.staging_table  (isTruncate=true)
        │
        ▼
<table>_upsert                 PythonOperator
    dag_util.big_query_merge_function(
        bq_project, sa, target, staging, merge_key, schema_json,
        audit_sync_date=True, audit_sync_user=sa)
        │
        ▼
<table>_dq_check               PythonOperator
    dag_util.run_dq_checks(table_config_id=<id>, bq_project=..., run_id=...)
    → loads rules from dq_rule_mapping WHERE table_config_id = X
      (also includes dataset-level rules WHERE bq_project = X AND bq_dataset = X)
    → executes each generic rule against the BQ target table
    → writes results to batch_run_log (pass/fail per rule)
```

### FULL_LOAD

```
<table>_schema_sync            PythonOperator  (see above)
        │
        ▼
<table>_dataflow_extract       DataflowStartFlexTemplateOperator
    query: SELECT <col_list> FROM <schema>.<table>
           [WHERE (<filter_condition>)]   -- injected if set
    outputTable: staging  (isTruncate=true)
        │
        ▼
<table>_truncate_load          PythonOperator
    dag_util.truncate_bigquery_table(project, dataset, table, sa)
    dag_util.big_query_merge_function(..., audit_sync_date=True, audit_sync_user=sa)
        │
        ▼
<table>_dq_check               PythonOperator
    dag_util.run_dq_checks(table_config_id=<id>, bq_project=..., run_id=...)
```

### INCREMENTAL + SCD2

Same as SCD1 but the upsert step calls `dag_util.big_query_scd2_merge_function(...)`. The `_schema_sync` and `_dq_check` tasks are identical.

---

## On-Demand Single-Table Triggers

Scheduled DAGs group multiple tables under one `batch_job`. Triggering an individual table from the UI (full load or incremental) cannot be done by re-running the scheduled DAG — that would run all tables in the group. Instead, the backend generates a **temporary, single-use DAG** for that table.

### Flow

```
UI: "Run Now" button (full load or incremental)
    │
    ▼
POST /api/v1/batch/table-configs/{table_config_id}/trigger
     body: { "load_mode": "full" | "incremental" }
    │
    ▼
Backend: DAG generator produces temp_ondemand_{table_config_id}_{run_id}.py
    - schedule = None  (will not run again on its own)
    - contains the guarded object-processing chain for this one table
    - load_mode baked in at generation time:
        full-load  → schema_sync → dataflow (no WHERE) → truncate_load → dq_check
        incremental → schema_sync → get_watermark → dataflow → upsert → dq_check
    │
    ▼
Backend: uploads temp DAG file to gs://<composer-dags-bucket>/dags/
    │
    ▼  (~30–60s Airflow DAG file sync interval)
    ▼
Backend: polls Airflow REST API until DAG appears:
    GET /api/v1/dags/temp_ondemand_{table_config_id}_{run_id}
    │
    ▼
Backend: triggers DAG run:
    POST /api/v1/dags/{dag_id}/dagRuns
    → returns { dag_run_id }  to the UI for status polling
    │
    ▼
UI polls: GET /api/v1/batch/table-configs/{table_config_id}/trigger/{run_id}/status
    → backend polls Airflow REST API: GET /api/v1/dags/{dag_id}/dagRuns/{dag_run_id}
    │
    ▼  (on terminal state: success | failed)
Backend cleanup (async):
    1. DELETE gs://<composer-dags-bucket>/dags/temp_ondemand_{...}.py
    2. DELETE /api/v1/dags/{dag_id}  (Airflow REST API — removes DAG from Airflow metadata DB)
    3. Write outcome to batch_run_log with triggered_by = 'manual_full' | 'manual_incremental'
```

### Naming convention

```
temp_ondemand_{table_config_id_short}_{unix_ts}
e.g. temp_ondemand_a1b2c3_1711440000
```

The `table_config_id_short` is the first 8 chars of the UUID to keep the name manageable. The full `table_config_id` is stored in the DAG file as a comment and in `batch_run_log`.

### Constraints and considerations

- The Airflow DAG file sync interval (default 30–60 seconds in Composer 2) adds latency before the temp DAG appears. The UI should show a "queuing" state during this window.
- The temp DAG must be deleted promptly after completion. A background FastAPI task or a separate Airflow DAG that periodically scans for and cleans up stale `temp_ondemand_*` DAGs and files provides a safety net.
- Only one on-demand run per `table_config_id` can be active at a time. The backend checks for an existing `temp_ondemand_*` file for that table before generating a new one and rejects duplicate requests.

---

## Control-Plane Tables (v2)

### `batch_connection` (updated)

Credentials are provided by the Cloud team (SSH tunnel owner). No tunnel configuration is stored in this table — the platform connects to the hostname over the tunnel as if it were a direct connection.

```sql
CREATE TABLE IF NOT EXISTS batch_connection (
  connection_id   UUID      PRIMARY KEY,
  env_id          UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name            TEXT      NOT NULL,
  db_type         TEXT      NOT NULL,       -- mysql | postgres | mssql
  host            TEXT      NOT NULL,       -- hostname provided by Cloud team (reachable via tunnel)
  port            INT       NOT NULL DEFAULT 5432,
  database_name   TEXT      NOT NULL,
  secret_ref      TEXT      NOT NULL,       -- Secret Manager path for username + password
  kms_key_ref     TEXT,
  status          TEXT      NOT NULL DEFAULT 'active',
  created_at      TIMESTAMP NOT NULL,
  updated_at      TIMESTAMP NOT NULL,
  created_by      TEXT      NOT NULL,
  UNIQUE (env_id, name)
);
```

> v1 stored a full JDBC URL, driver class, and driver JAR path. v2 simplifies to host/port/database, and the backend constructs the JDBC URL at DAG-generation time.

---

### `batch_table_config` (updated)

New columns in v2: `filter_condition`, `partition_key`.

```sql
CREATE TABLE IF NOT EXISTS batch_table_config (
  table_config_id         UUID      PRIMARY KEY,
  job_id                  UUID      NOT NULL REFERENCES batch_job (job_id) ON DELETE CASCADE,
  connection_id           UUID      NOT NULL REFERENCES batch_connection (connection_id),
  -- Source
  source_schema           TEXT      NOT NULL,
  source_table            TEXT      NOT NULL,
  source_query_override   TEXT,                    -- optional hand-written SELECT
  filter_condition        TEXT,                    -- [NEW v2] arbitrary WHERE clause fragment
  -- Target (BigQuery)
  bq_project              TEXT      NOT NULL,
  bq_dataset              TEXT      NOT NULL,
  bq_table                TEXT      NOT NULL,
  bq_staging_dataset      TEXT      NOT NULL DEFAULT 'work',
  bq_staging_table        TEXT,
  partition_key           TEXT,                    -- [NEW v2] BQ partition column name
  -- Load strategy
  load_type               TEXT      NOT NULL,      -- FULL_LOAD | INCREMENTAL
  scd_type                TEXT      NOT NULL DEFAULT 'SCD1',
  merge_key               TEXT,                    -- comma-separated PK columns
  -- Incremental watermark
  incremental_column      TEXT,
  incremental_bq_aggr     TEXT,
  incremental_default     TEXT,
  -- SCD2 columns
  scd2_effective_from_col TEXT,
  scd2_effective_to_col   TEXT,
  scd2_is_current_col     TEXT,
  scd2_is_active_col      TEXT,
  -- Dataflow overrides
  num_workers_override    INT,
  machine_type_override   TEXT,
  active                  BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at              TIMESTAMP NOT NULL,
  updated_at              TIMESTAMP NOT NULL,
  created_by              TEXT      NOT NULL,
  UNIQUE (job_id, source_schema, source_table, load_type)
);
```

---

### `batch_column_config` (updated)

New columns in v2: `is_pk`, `is_not_null`, `is_partition_key`, `is_active`.

```sql
CREATE TABLE IF NOT EXISTS batch_column_config (
  column_config_id  UUID      PRIMARY KEY,
  table_config_id   UUID      NOT NULL REFERENCES batch_table_config (table_config_id) ON DELETE CASCADE,
  source_column     TEXT      NOT NULL,
  bq_column         TEXT      NOT NULL,
  bq_type           TEXT      NOT NULL,
  include           BOOLEAN   NOT NULL DEFAULT TRUE,
  cast_expression   TEXT,
  is_pk             BOOLEAN   NOT NULL DEFAULT FALSE,   -- [NEW v2] marks this as primary/merge key
  is_not_null       BOOLEAN   NOT NULL DEFAULT FALSE,   -- [NEW v2] enforces NOT NULL in DQ
  is_partition_key  BOOLEAN   NOT NULL DEFAULT FALSE,   -- [NEW v2] BQ partition column
  is_active         BOOLEAN   NOT NULL DEFAULT TRUE,    -- [NEW v2] FALSE = column deleted from source
  ordinal_position  INT,
  created_at        TIMESTAMP NOT NULL,
  updated_at        TIMESTAMP NOT NULL,
  UNIQUE (table_config_id, source_column)
);
```

---

### `batch_schema_change_log` (new in v2)

Tracks all schema drift events detected during "Refresh Schema" actions.

```sql
CREATE TABLE IF NOT EXISTS batch_schema_change_log (
  change_id         UUID      PRIMARY KEY,
  table_config_id   UUID      NOT NULL REFERENCES batch_table_config (table_config_id),
  detected_at       TIMESTAMP NOT NULL DEFAULT NOW(),
  change_type       TEXT      NOT NULL,    -- COLUMN_ADDED | COLUMN_REMOVED | TYPE_CHANGED
  column_name       TEXT      NOT NULL,
  old_type          TEXT,                  -- populated for TYPE_CHANGED
  new_type          TEXT,                  -- populated for COLUMN_ADDED and TYPE_CHANGED
  resolved          BOOLEAN   NOT NULL DEFAULT FALSE,
  resolved_at       TIMESTAMP,
  resolved_by       TEXT
);
```

---

### `batch_run_log` (updated)

New columns in v2: `triggered_by`, `filter_applied`, `temp_dag_id`.

`triggered_by` values:
- `'schedule'` — normal Airflow scheduled run
- `'manual_full'` — on-demand full-load trigger from UI (temp DAG)
- `'manual_incremental'` — on-demand incremental trigger from UI (temp DAG)

```sql
CREATE TABLE IF NOT EXISTS batch_run_log (
  run_id            UUID      PRIMARY KEY,
  table_config_id   UUID      NOT NULL REFERENCES batch_table_config (table_config_id),
  dag_run_id        TEXT,
  run_start_ts      TIMESTAMP NOT NULL,
  run_end_ts        TIMESTAMP,
  status            TEXT,                  -- RUNNING | SUCCESS | FAILED | SKIPPED
  load_type_used    TEXT,                  -- FULL_LOAD | INCREMENTAL (actual type used for this run)
  triggered_by      TEXT,                  -- [NEW v2] 'schedule' | 'manual_full' | 'manual_incremental'
  filter_applied    TEXT,                  -- [NEW v2] copy of filter_condition used in this run
  temp_dag_id       TEXT,                  -- [NEW v2] set for manual runs; name of the temp DAG that was created and deleted
  watermark_from    TEXT,
  watermark_to      TEXT,
  rows_extracted    BIGINT,
  rows_loaded       BIGINT,
  error_message     TEXT
);
```

---

## Shared Parent Table: `pipelines`

Unchanged from v1. Both streaming and batch pipelines share the `pipelines` parent table for unified dashboard queries.

```
pipelines (shared parent)
├── pipeline_id   UUID PK
├── env_id        FK → environments
├── name          TEXT  (unique per environment)
├── pipeline_type TEXT  ('streaming' | 'batch')
├── state         TEXT  (draft | active | paused | deleted)
├── created_by    TEXT
│
├── streaming_pipelines  (child)
└── batch_table_config   (child)
```

---

## Service Accounts and IAM

| Service Account | Used By | Key Roles |
|---|---|---|
| `batch-composer-sa` | Cloud Composer / Airflow workers | `bigquery.dataEditor`, `cloudsql.client`, `secretmanager.secretAccessor`, `dataflow.developer` |
| `terraform-deployer-sa` | Backend Terraform execution | Scoped deployer roles |
| `cloud-run-sa` | Backend + frontend Cloud Run | `cloudsql.client`, `secretmanager.secretAccessor` |

---

## Monitoring

| Signal | Source |
|---|---|
| Run history per table | `batch_run_log` |
| Schema drift events | `batch_schema_change_log` |
| On-demand trigger history | `batch_run_log.triggered_by` + `temp_dag_id` |
| Watermark tracking | `batch_run_log.watermark_to` |
| BQ schema sync outcome | Cloud Composer task logs for `<table>_schema_sync` |
| DAG run logs | Cloud Composer / Airflow UI |
| Deployment history | `deployments` table |
| User actions | `audit_log` table |

---

## Key Files

| File | Purpose |
|---|---|
| `batch/dag_generator/` | DAG generation logic — produces scheduled DAGs and temp on-demand single-table DAGs |
| `batch/dag_generator/dag_util.py` | Airflow utility functions: watermark fetch, BQ schema sync, MERGE, SCD2 MERGE, truncate, DQ checks |
| `ui/backend/app/` | FastAPI routes for batch connection, table config, column config, trigger, schema refresh |
| `ui/backend/schema/control_plane_data_plane.sql` | PostgreSQL schema (canonical DDL) |
| `terraform/` | Terraform config for Composer environment and batch infrastructure |
