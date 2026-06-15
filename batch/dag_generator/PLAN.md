# Batch DAG Generator — Design & Implementation Plan

> **Last updated:** 2026-03-18
> Addresses: auto-derived batch jobs, UI data-input strategy, batch/streaming pipeline
> unification, `streaming_` table prefix, operator correction, control↔data-plane mapping,
> DAG chunking model, date casting strategy, duplicate table detection, SCD2 flag semantics,
> shared pipelines pros, in-DAG column discovery, and **shared `pipelines` parent table
> (implemented in phase 1)**.
>
> **Implemented (non-UI):** SQL schema (`control_plane_data_plane.sql`), `dag_util.py`,
> `dag_discovery.py`, `generate_dags.py`, `dag_config.json`.

---

## 1. Overview

The batch pipeline ingests data from **AWS RDS** (MySQL/PostgreSQL) into **BigQuery** using
**Dataflow Flex Templates** (JDBC → BigQuery). Airflow on Cloud Composer orchestrates
extractions. Rather than hand-writing one DAG file per source table, a generator script reads
a metadata store and produces all DAG files automatically.

This plan redesigns the generator to:

- Use **AWS RDS** as the source (replacing the legacy Oracle Cerner source).
- Use the **Dataflow Flex Template pattern** from `inc_dag.py` — specifically
  `DataflowStartFlexTemplateOperator` for the extract step (not a raw `PythonOperator`).
- Support both **FULL_LOAD** (full table snapshot → truncate-and-load) and
  **INCREMENTAL** (watermark-based extract → upsert) modes.
- Support **SCD Type 1** (upsert / overwrite) and **SCD Type 2** (history-preserving) merge
  strategies.
- Read metadata from **PostgreSQL** (the existing control-plane DB).
- Share the control-plane DB with the streaming pipeline, using a `streaming_` prefix for
  all streaming-specific tables and a `batch_` prefix for all batch-specific tables.

---

## 2. Current State Analysis

### 2.1 `inc_dag.py` — Generated DAG Pattern

The sample DAG follows a **three-operator pattern per source table**:

```
Step 1 — get_watermark          (PythonOperator)
    → Queries the BQ target table for max(incremental_column)
    → Pushes watermark string to XCom

Step 2 — dataflow_extract       (DataflowStartFlexTemplateOperator)   ← confirmed at line 151
    → Launches Google's Jdbc_to_BigQuery_Flex Dataflow Flex Template
    → Injects SQL query with WHERE clause using the XCom watermark
    → Writes results to a staging BQ table with isTruncate=true

Step 3 — bq_upsert              (PythonOperator)
    → Calls dag_util.big_query_merge_function()
    → Runs a BigQuery MERGE from staging into the target table (SCD1)
```

For **FULL_LOAD** tables, Step 1 is skipped (no watermark query) and the Dataflow SQL has
no WHERE clause; Step 3 becomes a truncate + MERGE (or load job) from staging.

> **Note:** The *current* `generate_dags.py` (stale) generates a single `PythonOperator`
> per table that calls `ExtractSource.extract_source_data()` — a direct Oracle JDBC call
> without Dataflow. The new generator replaces this with the three-operator pattern from
> `inc_dag.py`, which is the correct and scalable approach.

### 2.2 `dag_util.py` — Utility Functions

| Function | Purpose |
|---|---|
| `get_max_dt_tm_func_default` | Query BQ target for `max(col)` → watermark string |
| `get_min_dt_tm_func_default` | Same for `min()` |
| `get_merge_query` / `_v1` | Build BigQuery `MERGE … WHEN MATCHED … WHEN NOT MATCHED` SQL |
| `big_query_merge_function` / `_v1` | Execute the MERGE via impersonated SA credentials |
| `big_query_update_function` | Execute arbitrary DML against BigQuery |
| `log_load_status` | Insert a status row into a BQ log table (**uses deprecated Airflow 1.x API — needs fix**) |
| `truncate_bigquery_table` | `DELETE FROM … WHERE 1=1` (**bug: `target_scopes` not defined — needs fix**) |

### 2.3 EDP Control App Tables — Needed vs Not Needed

| Table | Needed? | Role in new design |
|---|---|---|
| `Meta_Table` | Yes | Source table registry → `batch_table_config` |
| `Meta_Column` | Yes | Column registry → `batch_column_config` |
| `Connection` | Yes | Source connection → `batch_connection` |
| `Log` | Yes | Execution log → `batch_run_log` |
| `Job` | Yes (auto-derived) | DAG definition → `batch_job` (auto-generated, see §4) |
| `Task` | Merged | Per-table task config → merged into `batch_table_config` |
| `Data_Type` | Optional | Type mapping → `batch_type_map` |
| `Meta_Count` | Validation | Row count validation → `batch_validation_log` |
| Others | No | Not carried over |

---

## 3. Naming Convention: `streaming_` and `batch_` Prefixes

All tables in the shared control-plane PostgreSQL DB are prefixed:

| Prefix | Scope |
|---|---|
| *(none)* | Truly shared tables: `pipelines`, `environments`, `deployments`, `audit_log`, `login_info` |
| `streaming_` | Streaming-pipeline-specific tables (formerly unprefixed) |
| `batch_` | Batch-pipeline-specific tables (new) |

### Streaming table renames

| Old name | New name |
|---|---|
| `connectors` | `streaming_connectors` |
| `pipelines` | `streaming_pipelines` |
| `pipeline_policy` | `streaming_pipeline_policy` |
| `pipeline_schedule` | `streaming_pipeline_schedule` |
| `pipeline_scaling_policy` | `streaming_pipeline_scaling_policy` |
| `pipeline_sinks` | `streaming_pipeline_sinks` |
| `pipeline_runtime` | `streaming_pipeline_runtime` |
| `transforms` | `streaming_transforms` |
| `event_log` | `streaming_event_log` |
| `instance_registry` | `streaming_instance_registry` |

---

## 4. Unified Pipeline Model: Batch vs Streaming

### 4.1 The Question

From the UI, deploying a DAG (batch) and deploying a streaming pipeline are both acts of
"publishing a pipeline". Should they share the same `pipelines` table?

### 4.2 Pitfalls of Full Unification

| Aspect | Streaming | Batch | Unification issue |
|---|---|---|---|
| Trigger mechanism | Event-driven / continuous | Cron schedule | Different scheduling models |
| Source connection | `streaming_connectors` (SQS, webhook) | `batch_connection` (JDBC/RDS) | Different connection schemas |
| Policy config | `streaming_pipeline_policy` (event_id_path, dedupe) | SCD type, incremental column | No overlap |
| Schedule config | `streaming_pipeline_schedule` (phase A/B/C seconds) | Simple cron string | Incompatible |
| Runtime resources | Pub/Sub topic, Cloud Function | Airflow DAG, Dataflow JDBC job | Different resource types |
| Deployment artifact | Cloud Function + Scheduler | Airflow DAG .py file | Different deployment mechanisms |
| State machine | draft→active→paused→deleted | draft→active→paused→archived | Mostly compatible |

A single flat table with a discriminator column (`pipeline_type = 'streaming' \| 'batch'`)
would produce a very sparse schema — most columns would be NULL for one type.

### 4.3 Recommended: Shared Parent + Type-Specific Children

Use a thin shared `pipelines` table for the fields that are genuinely identical, and
type-specific child tables for everything else. This gives the UI a single entry point
while keeping the schema clean.

```
pipelines (shared parent)
├── pipeline_id  UUID PK
├── env_id       FK → environments
├── name         TEXT  (unique per env)
├── pipeline_type TEXT  ('streaming' | 'batch')
├── state        TEXT  (draft | active | paused | deleted)
├── created_at / updated_at / created_by
│
├── streaming_pipelines (child, FK → pipelines)   ← streaming-specific fields
│     └── source_connector_id, ...
│
└── batch_table_config (child, FK → pipelines)    ← batch-specific fields
      └── connection_id, load_type, scd_type, ...
```

> In this model, `streaming_pipelines` becomes an extension of the shared `pipelines`
> table, not a standalone entity. `batch_table_config` rows each represent one source
> table's ingestion config and also extend `pipelines`.
>
> For phase 1, the simpler approach is to keep them **fully separate** and only introduce
> the shared parent in a later iteration when the UI requires unified pipeline listing.

**Pros of having a shared `pipelines` parent table (Q8):**

- **Unified pipeline list in the UI** — a single query (`SELECT * FROM pipelines WHERE env_id = ?`)
  returns all streaming and batch pipelines in one go, making a "My Pipelines" dashboard trivial
  to build without UNION queries across two separate tables.
- **Single access-control layer** — row-level permissions, audit logging, and state transitions
  (`draft → active → paused → deleted`) are governed by one table, so the same middleware
  applies to both pipeline types without duplication.
- **Consistent naming uniqueness** — a `UNIQUE (env_id, name)` constraint on the parent table
  prevents a streaming pipeline and a batch pipeline from accidentally sharing the same name
  within an environment.
- **Shared deployment history** — `deployments` can FK to `pipeline_id` for both types,
  allowing a unified "deployment history" view rather than two separate history endpoints.
- **Easier future extensions** — any cross-cutting feature (tagging, cost tracking, owner
  assignment, notifications) only needs to be added to the parent table once.
- **Simplified audit log** — `audit_log` entries reference `pipeline_id` regardless of type,
  keeping the audit trail in one place.

*Trade-off:* Adds a join layer; migrations touching `pipelines` affect both pipeline types.

> **Status: Implemented in phase 1.**  `pipelines` is now the shared parent table in
> `control_plane_data_plane.sql`. `streaming_pipelines` and `batch_job` both FK to it
> using the same UUID as their own PK (1:1 relationship).

---

## 5. Auto-Derived `batch_job` Records

### 5.1 The Problem

Requiring users to manually create a `batch_job` row before they can configure any table
is friction-heavy and error-prone. The `batch_job` is really just a **grouping key** for
the DAG generator — it bundles tables that share the same schedule, service account, and
Dataflow settings into one DAG.

### 5.2 How `batch_job` Should Be Generated

A `batch_job` row is **auto-created (or upserted)** whenever a `batch_table_config` row is
saved from the UI. The job identity is derived from:

```
job_key = hash(env_id, load_type, schedule, service_account, dataflow_region)
job_id  = deterministic UUID-v5(job_key)
```

If a `batch_job` with that `job_id` already exists → reuse it (the new table joins the
existing logical group). If not → create a new one with sensible defaults.

This means the user never needs to think about "jobs" — they configure tables, and the
system figures out which group each table belongs to.

### 5.3 Relationship Between `batch_job` and DAG Files (Chunking)

A `batch_job` is a **logical grouping unit**, not a 1:1 mapping to a single Airflow DAG
file. When the number of tables in a group exceeds `max_tables_per_dag` (default 50), the
generator **splits them into multiple DAG files (chunks)**, all sharing the same `job_id`
and the same schedule.

```
batch_job (job_id = X, schedule = "0 2 * * *", 80 tables)
    → DAG file 1: batch_incremental_daily_0200_001.py  (tables 1–50)
    → DAG file 2: batch_incremental_daily_0200_002.py  (tables 51–80)
```

**A new `job_key` / `batch_job` is NOT created because there are more than 50 tables.**
The same `job_id` is reused; the generator simply produces additional chunk files. The
chunk number appears only in the DAG file name, not in the metadata.

This means:
- Adding the 51st table to a group does not change any metadata — it just causes the
  generator to produce 2 files instead of 1 on the next run.
- All chunk DAGs run on the same schedule and are independent of each other.

### 5.4 Updated `batch_job` Schema

```sql
CREATE TABLE IF NOT EXISTS batch_job (
  job_id                    UUID      PRIMARY KEY,   -- deterministic UUID-v5 from grouping key
  env_id                    UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  load_type                 TEXT      NOT NULL,       -- FULL_LOAD | INCREMENTAL
  schedule                  TEXT      NOT NULL,       -- cron, @once, @daily, etc.
  service_account           TEXT      NOT NULL,
  dataflow_region           TEXT      NOT NULL DEFAULT 'us-central1',
  temp_bucket               TEXT      NOT NULL,
  subnetwork                TEXT,
  machine_type              TEXT      NOT NULL DEFAULT 'n2-standard-4',
  num_workers               INT       NOT NULL DEFAULT 2,
  max_workers               INT       NOT NULL DEFAULT 10,
  dataflow_template_gcs_path TEXT     NOT NULL,
  -- Derived / display fields
  derived_dag_id_prefix     TEXT,                     -- e.g. "batch_incremental_daily_0200"
  table_count               INT       NOT NULL DEFAULT 0,  -- denormalized, updated on table add/remove
  active                    BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at                TIMESTAMP NOT NULL,
  updated_at                TIMESTAMP NOT NULL,
  created_by                TEXT      NOT NULL
);
```

### 5.5 "Add Table to Existing Batch" in the UI

The UI flow for configuring a batch table:

```
1. User fills in: env, load_type, schedule, service_account, Dataflow region/bucket
2. Backend computes job_id = UUID-v5(env_id + load_type + schedule + service_account + region)
3. IF batch_job with that job_id exists:
       → show user: "This table will be added to existing DAG: <derived_dag_id_prefix>"
       → user confirms or changes grouping params to create a new DAG
4. IF not exists: create new batch_job with the derived params
5. Save batch_table_config with FK to batch_job
```

The user can also explicitly browse existing `batch_job` groups and add a table to one
directly — this overrides the auto-derivation and is the "edit existing pipeline" path.

---

## 6. UI Data Input Strategy for Batch Config Tables

Different tables have different scale challenges. The strategy below matches each table to
the lowest-friction input method.

### 6.1 Table Input Matrix

| Table | Scale | Best input method | Notes |
|---|---|---|---|
| `batch_connection` | Few rows | Manual form | Credentials → Secret Manager picker |
| `batch_job` | Auto-derived | None (auto-generated) | See §5 |
| `batch_table_config` | Tens of rows | Manual form + CSV/Excel bulk upload | One row per source table |
| `batch_column_config` | Hundreds of rows | **BQ schema inference** (primary), DDL upload (secondary) | Never manual for large tables |
| `batch_run_log` | Millions of rows | Written by Airflow tasks only | No UI input |
| `batch_type_map` | ~50 rows | Seeded at deploy time; editable in admin UI | Rarely changes |

### 6.2 Option A: Infer from BigQuery Existing Table

**Works for:** `batch_column_config` when the target BQ table already exists.

1. User selects an existing `bq_project.bq_dataset.bq_table` in the UI.
2. Backend calls BigQuery `tables.get` API → reads `schema.fields`.
3. Auto-populates `batch_column_config` rows: `column_name`, `target_data_type` (already BQ
   native types), `column_order`, `is_nullable`.
4. For any column with `target_data_type` in `{TIMESTAMP, DATE, DATETIME}`, automatically
   set `source_cast_expr` to the standard date-to-string cast for the source DB type
   (e.g. MySQL: `DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')`, PostgreSQL: `TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')`).
   In `batch_column_config`, store `target_data_type = 'STRING'` for the staging table; the
   MERGE query converts the string back to TIMESTAMP when writing to the final target.
5. User reviews the auto-populated list, marks primary keys, marks the incremental column.

**Date casting pipeline:**
```
Source DB (DATETIME col) → source_cast_expr → STRING in SELECT
    → Dataflow writes STRING to BQ staging
    → MERGE query: CAST(S.col AS TIMESTAMP) when inserting into final target
    → Final BQ target stores TIMESTAMP
```
This standardises dates as strings through the extraction pipe, eliminating timezone
mismatches and Dataflow/BQ type inference issues.

**Limitation:** Cannot infer `is_primary_key` — user must mark PKs manually.

### 6.3 Option B: Infer from AWS RDS Source Table

**Works for:** `batch_column_config` + `batch_table_config` — populates everything from
the source truth. This is the most powerful option.

#### Step 1 — Connect and list all tables

User selects a `batch_connection` row. The backend (or a `dag_util` helper function —
see note below) queries the source RDS schema:

```sql
SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES
WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE'
ORDER BY TABLE_NAME
```

The UI presents a **multi-select checklist** of all discovered tables. The user picks
the ones to include in the batch job. This prevents accidentally importing every table
from a busy schema.

#### Step 2 — Discover columns for selected tables

For each selected table:
```sql
SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH,
       IS_NULLABLE, COLUMN_KEY
FROM INFORMATION_SCHEMA.COLUMNS
WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
ORDER BY ORDINAL_POSITION
```

Auto-maps source types → BQ types via `batch_type_map`. Auto-sets `source_cast_expr` for
date/datetime columns. Sets `is_primary_key = TRUE` for columns where `COLUMN_KEY = 'PRI'`.

> **Implementation note (Q9):** This discovery does **not** require a separate Cloud Function.
> The Airflow workers already have network connectivity to the RDS instance (they need it
> for the Dataflow JDBC extraction). A Python helper function in `dag_util.py` (or a new
> `dag_discovery.py`) can open a direct connection using PyMySQL / psycopg2 and run
> `INFORMATION_SCHEMA` queries. This is simpler and avoids the VPC routing complexity of
> a dedicated Cloud Function. The discovery can be triggered via the Airflow REST API
> (calling a one-off "discovery DAG" or a utility endpoint) rather than from inside a
> regular pipeline DAG run.

**Requires:** PyMySQL / psycopg2 added to Composer worker requirements.

### 6.4 Option C: Upload DDL File

**Works for:** `batch_column_config` when user has a `CREATE TABLE` DDL script.

UI offers a file upload accepting a `.sql` file containing standard DDL:
```sql
CREATE TABLE orders (
  order_id    INT           NOT NULL PRIMARY KEY,
  customer_id INT           NOT NULL,
  order_date  DATETIME      NOT NULL,
  amount      DECIMAL(10,2) NOT NULL,
  status      VARCHAR(50)
);
```
Backend parses the DDL (using sqlparse or a simple regex parser), maps types via
`batch_type_map`, and populates `batch_column_config`. User reviews and confirms.

**Limitation:** Parser needs to handle vendor-specific DDL syntax variations.

### 6.5 Option D: Upload DML Template (INSERT statements)

**Works for:** `batch_table_config` bulk-loading multiple tables at once.

Provide a downloadable CSV/Excel template with column headers matching `batch_table_config`
fields. User fills in rows for each source table and uploads. Backend validates and bulk-inserts.

**Best for:** Initial onboarding of a large number of tables where a domain expert has the
list in a spreadsheet.

### 6.6 Duplicate Table Detection

**Scenario:** User creates a batch job for tables A, B, C, D (run 1). In run 2 they
accidentally configure B, E, F, G with the same grouping params.

Since the `job_key` is the same, run 2 resolves to the **same `batch_job`** as run 1.
Table B already has a `batch_table_config` row in that job. Three possible outcomes:

| Behaviour | When triggered | Result |
|---|---|---|
| **Block** | `(connection_id, source_schema, source_table)` already exists for this job | API returns 409 Conflict — user must de-select B |
| **Upsert** | User explicitly opts to "update existing config" | B's config is updated in place — it stays in the same job |
| **Move** | User gives B different grouping params in run 2 | B would land in a *different* `batch_job` (new job_key) — it now exists in two jobs |

**The dangerous case is "Move":** table B ends up in two `batch_job` rows, so Airflow
generates two separate tasks that both write to the same BQ target table on overlapping
schedules → data corruption.

**Recommended solution:**

1. Add a **global unique index** on `batch_table_config (connection_id, source_schema, source_table)` — one source table can only have one active config across all jobs.
2. The UI surfaces conflicts *before* the user saves, not just at the API layer.
3. For each conflicting table the UI offers **three in-place actions** (no need to navigate away):

```
⚠ Table B is already configured in job: batch_incremental_daily_0200
   Current schedule: 0 2 * * *  |  SCD1  |  SA: svc-batch@proj.iam

   [ Keep in existing job ]   [ Update config & keep ]   [ Move to this job ]
```

| Action | What happens |
|---|---|
| **Keep in existing job** | De-selects B from the current wizard — no change to existing config. |
| **Update config & keep** | Upserts B's column config in-place in its current job (schedule/SA unchanged). Useful when schema has changed. |
| **Move to this job** | Backend atomically: sets `active = FALSE` on the old row, creates a new `batch_table_config` row under the new `batch_job`. Old DAG is re-generated without B; new DAG includes B. User sees a confirmation: *"Table B will be removed from batch_incremental_daily_0200 and added here."* |

**"Move" safety rule:** The backend never allows a table to have two `active = TRUE` rows simultaneously (enforced by the unique index). The deactivation of the old row and creation of the new row happen in a single transaction.

```sql
-- Add to batch_table_config DDL:
CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_table_config_global_src
  ON batch_table_config (connection_id, source_schema, source_table)
  WHERE active = TRUE;
```

### 6.7 Recommended UI Flow (combining options)

```
Step 1: Add Connection (manual form)
    → batch_connection row saved

Step 2: Select Tables from Source RDS
    → User selects a batch_connection
    → Backend auto-lists all tables in the source schema (INFORMATION_SCHEMA.TABLES)
    → User checks/unchecks tables to include (multi-select with search/filter)
    → Duplicate-table check fires: any already-configured tables shown with a warning badge
      → Each conflicting table shows inline actions: Keep / Update & Keep / Move (see §6.6)

Step 3: Configure Batch Job Settings (once per group, not per table)
    → User fills: load_type, schedule, SCD type, BQ target dataset, SA, Dataflow settings
    → Backend shows: "These tables will join existing DAG: batch_incremental_daily_0200 (32 tables)"
      OR "A new DAG will be created for this combination"

Step 4: Auto-Discover & Compare Column Configs
    → UI fires BOTH in parallel (if BQ target exists):
        a) Discover columns from source RDS  (via dag_discovery utility)
        b) Infer columns from BQ target table (via BQ tables.get API)
    → Side-by-side diff shown to user:
        ✓ green  = column exists in both, types agree
        ⚠ yellow = column exists in both, type mismatch (e.g. BQ=TIMESTAMP, source=DATETIME→STRING)
        + blue   = column in source only (new column not yet in BQ)
        - red    = column in BQ only (possibly dropped from source)
    → User confirms the merged config or overrides individual columns
    → If neither source is available (new table, no BQ yet):
        → Fall back to "Upload DDL" or "Bulk CSV"

Step 5: Review / Edit Grid
    → Editable table: column_name, target_data_type, is_primary_key, is_incremental_col,
      source_cast_expr, include
    → User marks the watermark column (incremental_column), confirms merge key

Step 6: Confirm & Generate
    → Preview: "Table X → joins DAG batch_incremental_daily_0200 (chunk 1 of 2)"
    → Save batch_table_config + batch_column_config rows
    → "Generate DAG" triggers generate_dags.py (or queues it via the backend API)
```

---

## 7. Metadata Schema Design

All new batch control tables live in the **same PostgreSQL database** as the streaming
control plane, using the `batch_` prefix.

### 7.1 `batch_connection`

```sql
CREATE TABLE IF NOT EXISTS batch_connection (
  connection_id     UUID      PRIMARY KEY,
  env_id            UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name              TEXT      NOT NULL,
  db_type           TEXT      NOT NULL,          -- mysql | postgres | mssql
  jdbc_url          TEXT      NOT NULL,          -- jdbc:mysql://host:3306/db
  driver_class      TEXT      NOT NULL,          -- com.mysql.cj.jdbc.Driver
  driver_jar_gcs    TEXT      NOT NULL,          -- gs://bucket/jars/mysql-connector-j-8.jar
  username          TEXT,                        -- plaintext only for dev
  secret_ref        TEXT,                        -- Secret Manager path for user+password
  kms_key_ref       TEXT,
  status            TEXT      NOT NULL DEFAULT 'active',
  created_at        TIMESTAMP NOT NULL,
  updated_at        TIMESTAMP NOT NULL,
  created_by        TEXT      NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_connection_env_name
  ON batch_connection (env_id, name);
```

### 7.2 `batch_job` (auto-derived)

See §5.3 for full schema. Key points:
- `job_id` is a deterministic UUID-v5 derived from the grouping key — never entered by the user.
- One `batch_job` row = one Airflow DAG (or one chunk of tables within a DAG).

### 7.3 `batch_table_config`

```sql
CREATE TABLE IF NOT EXISTS batch_table_config (
  table_config_id       UUID      PRIMARY KEY,
  job_id                UUID      NOT NULL REFERENCES batch_job (job_id) ON DELETE CASCADE,
  connection_id         UUID      NOT NULL REFERENCES batch_connection (connection_id),
  -- Source
  source_schema         TEXT      NOT NULL,
  source_table          TEXT      NOT NULL,
  source_query_override TEXT,                    -- optional hand-written SELECT
  -- Target (BigQuery)
  bq_project            TEXT      NOT NULL,
  bq_dataset            TEXT      NOT NULL,
  bq_table              TEXT      NOT NULL,
  bq_staging_dataset    TEXT      NOT NULL DEFAULT 'work',
  bq_staging_table      TEXT,                    -- auto: <dataset>_<table>_stg if NULL
  -- Load strategy
  load_type             TEXT      NOT NULL,      -- FULL_LOAD | INCREMENTAL
  scd_type              TEXT      NOT NULL DEFAULT 'SCD1',
  merge_key             TEXT,                    -- comma-separated PK columns
  -- Incremental watermark (INCREMENTAL only)
  incremental_column    TEXT,
  incremental_bq_aggr   TEXT,                    -- BQ expr, e.g. "FORMAT_DATETIME('%Y%m%d%H%M',max(UPDT_DT_TM))"
  incremental_default   TEXT,                    -- fallback watermark if BQ table empty
  -- SCD2 columns (SCD2 only)
  scd2_effective_from_col TEXT,
  scd2_effective_to_col   TEXT,
  scd2_is_current_col     TEXT,   -- column name in target that holds is_current flag (BOOL)
  scd2_is_active_col      TEXT,   -- column name in target that holds is_active flag (BOOL)
  -- Dataflow overrides
  num_workers_override  INT,
  machine_type_override TEXT,
  active                BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at            TIMESTAMP NOT NULL,
  updated_at            TIMESTAMP NOT NULL,
  created_by            TEXT      NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_table_config_job_src
  ON batch_table_config (job_id, source_schema, source_table);
```

### 7.4 `batch_column_config`

```sql
CREATE TABLE IF NOT EXISTS batch_column_config (
  column_config_id    UUID      PRIMARY KEY,
  table_config_id     UUID      NOT NULL REFERENCES batch_table_config (table_config_id) ON DELETE CASCADE,
  column_name         TEXT      NOT NULL,
  target_data_type        TEXT      NOT NULL,        -- STRING | INT64 | FLOAT64 | NUMERIC | BIGNUMERIC | BOOL | TIMESTAMP | DATE | DATETIME | BYTES
  is_primary_key      BOOLEAN   NOT NULL DEFAULT FALSE,
  is_nullable         BOOLEAN   NOT NULL DEFAULT TRUE,
  is_incremental_col  BOOLEAN   NOT NULL DEFAULT FALSE,
  include             BOOLEAN   NOT NULL DEFAULT TRUE,
  source_cast_expr    TEXT,                      -- optional: e.g. "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"
  column_order        INT       NOT NULL,
  created_at          TIMESTAMP NOT NULL,
  updated_at          TIMESTAMP NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_column_config_table_col
  ON batch_column_config (table_config_id, column_name);
```

### 7.5 `batch_run_log`

```sql
CREATE TABLE IF NOT EXISTS batch_run_log (
  run_log_id          UUID      PRIMARY KEY,
  table_config_id     UUID      REFERENCES batch_table_config (table_config_id) ON DELETE SET NULL,
  dag_id              TEXT      NOT NULL,
  task_id             TEXT      NOT NULL,
  dag_run_id          TEXT      NOT NULL,
  start_time          TIMESTAMP,
  end_time            TIMESTAMP,
  duration_seconds    INT,
  status              TEXT,                      -- success | failed | skipped
  rows_extracted      BIGINT,
  rows_upserted       BIGINT,
  watermark_used      TEXT,
  error_message       TEXT,
  created_at          TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_batch_run_log_table_config ON batch_run_log (table_config_id);
CREATE INDEX IF NOT EXISTS ix_batch_run_log_dag_run ON batch_run_log (dag_id, dag_run_id);
```

### 7.6 `batch_type_map` — What It Is and Why It Exists

`batch_type_map` is a **lookup table that translates source-database column types into
BigQuery column types**. It is the single source of truth used by the auto-discovery
process (§6.3) to populate `target_data_type` in `batch_column_config`.

**Why it's needed:** Different source databases name their types differently, and BigQuery
has its own type system. Without a mapping table, auto-discovery would need hard-coded
type translation logic in the application — which is harder to update when a new source
DB is added or when a mapping needs to change.

**Example seed data:**

| source_db_type | source_data_type | target_data_type | notes |
|---|---|---|---|
| mysql | VARCHAR | STRING | |
| mysql | TEXT | STRING | |
| mysql | TINYINT | INT64 | MySQL uses TINYINT(1) for BOOL |
| mysql | INT | INT64 | |
| mysql | BIGINT | INT64 | |
| mysql | DECIMAL | NUMERIC | |
| mysql | FLOAT | FLOAT64 | |
| mysql | DOUBLE | FLOAT64 | |
| mysql | DATE | STRING | Cast via `DATE_FORMAT(%s,'%%Y-%%m-%%d')` — see date casting §6.2 |
| mysql | DATETIME | STRING | Cast via `DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')` |
| mysql | TIMESTAMP | STRING | Same as DATETIME cast |
| mysql | BOOLEAN | BOOL | |
| mysql | JSON | STRING | Stored as JSON text |
| postgres | VARCHAR | STRING | |
| postgres | TEXT | STRING | |
| postgres | INTEGER | INT64 | |
| postgres | BIGINT | INT64 | |
| postgres | NUMERIC | NUMERIC | |
| postgres | REAL | FLOAT64 | |
| postgres | DOUBLE PRECISION | FLOAT64 | |
| postgres | DATE | STRING | Cast via `TO_CHAR(%s,'YYYY-MM-DD')` |
| postgres | TIMESTAMP | STRING | Cast via `TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')` |
| postgres | BOOLEAN | BOOL | |
| postgres | JSONB | STRING | |
| mssql | NVARCHAR | STRING | |
| mssql | INT | INT64 | |
| mssql | BIGINT | INT64 | |
| mssql | DECIMAL | NUMERIC | |
| mssql | DATETIME | STRING | Cast via `CONVERT(varchar,col,120)` |
| mssql | BIT | BOOL | |

**Key design choices:**
- Date/datetime types intentionally map to `STRING` — consistent with the casting strategy
  (§6.2) where dates are extracted as strings and cast back to TIMESTAMP on MERGE.
- The `notes` column records any special handling needed (e.g., cast expression hints).
- Seeded at deploy time and rarely changes. Editable via admin UI for edge cases.

```sql
CREATE TABLE IF NOT EXISTS batch_type_map (
  type_map_id         SERIAL    PRIMARY KEY,
  source_db_type      TEXT      NOT NULL,        -- mysql | postgres | mssql
  source_data_type    TEXT      NOT NULL,
  target_data_type        TEXT      NOT NULL,
  notes               TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_type_map
  ON batch_type_map (source_db_type, source_data_type);
```

---

## 8. DAG Generation Logic

### 8.1 Grouping Strategy

Tables are grouped by `(env_id, load_type, schedule, service_account, dataflow_region)`.
The `batch_job` table materialises this grouping — **one `batch_job` row is one logical
group, which can produce multiple DAG files** when `max_tables_per_dag` is exceeded.

```
environments
  └── batch_connection(s)
        └── batch_table_config rows (many per connection)
              │
              ├── auto-assigned to batch_job by (env_id, load_type, schedule, SA, region)
              │
              └── batch_job (80 tables in this group, max_tables_per_dag = 50)
                    ├── chunk 1: batch_incremental_daily_0200_001.py  (50 tables)
                    └── chunk 2: batch_incremental_daily_0200_002.py  (30 tables)
```

Adding more tables to an existing `batch_job` never creates a new `batch_job` row —
it only changes how many chunk files the generator produces.

### 8.2 Task Topology per Table

#### INCREMENTAL + SCD1 (most common pattern — mirrors `inc_dag.py`)

```
start
  │
  ├── <table>_get_watermark       PythonOperator
  │       → dag_util.get_max_dt_tm_func_default(bq_project, dataset.table, sa, aggr, default)
  │       → XCom key: return_value
  │
  ├── <table>_dataflow_extract    DataflowStartFlexTemplateOperator   ← always Flex Template
  │       → Jdbc_to_BigQuery_Flex template
  │       → query: SELECT <col_list> FROM <schema>.<table>
  │                WHERE <incremental_col> >= '{{ ti.xcom_pull(...) }}'
  │       → outputTable: bq_project:staging_dataset.staging_table  (isTruncate=true)
  │
  └── <table>_upsert              PythonOperator
          → dag_util.big_query_merge_function(bq_project, sa, target, staging, merge_key, schema_json)
```

#### FULL_LOAD + SCD1

```
start
  │
  ├── <table>_dataflow_extract    DataflowStartFlexTemplateOperator
  │       → query: SELECT <col_list> FROM <schema>.<table>   (no WHERE)
  │
  └── <table>_truncate_load       PythonOperator
          → dag_util.truncate_bigquery_table(project, dataset, table, sa)
          → dag_util.big_query_merge_function(...)
```

#### INCREMENTAL + SCD2

```
start
  │
  ├── <table>_get_watermark       PythonOperator  (same as SCD1)
  │
  ├── <table>_dataflow_extract    DataflowStartFlexTemplateOperator  (same as SCD1)
  │
  └── <table>_scd2_merge          PythonOperator
          → dag_util.big_query_scd2_merge_function(
              bq_project, sa, target, staging, merge_key, schema_json,
              eff_from_col, eff_to_col, is_current_col, is_active_col)
```

### 8.3 SQL Query Building

The SELECT list is auto-generated from `batch_column_config` rows ordered by `column_order`
where `include = TRUE`. `source_cast_expr` (when set) wraps the column:

```python
# source_cast_expr = "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"  →  DATE_FORMAT(col,'%Y-%m-%d %H:%i:%s') AS col
col_expr = expr.replace("%s", col_name) + f" AS {col_name}" if expr else col_name
```

Incremental WHERE clause:
```sql
WHERE <incremental_column> >= '{{ ti.xcom_pull(task_ids=["<table>_get_watermark"])[0] }}'
```

---

## 9. Updated `dag_util.py`

### 9.1 Bug Fixes Required

| Function | Bug | Fix |
|---|---|---|
| `truncate_bigquery_table` | `target_scopes` referenced but never defined | Add `target_scopes = ["https://www.googleapis.com/auth/bigquery"]` |
| `log_load_status` | Uses `airflow.api.common.experimental.get_task_instance` (removed in Airflow 2.x) | Replace with `TaskInstance` query via session |

### 9.2 New Functions Required

| Function | Purpose |
|---|---|
| `get_scd2_merge_query(...)` | Build two-statement SCD2 SQL (expire + insert) with `is_current` / `is_active` flags |
| `big_query_scd2_merge_function(...)` | Execute SCD2 merge: expire changed/deleted rows, insert new current rows, set both flags correctly |
| `log_run_to_postgres(pg_conn_str, run_log_dict)` | Write run outcome to `batch_run_log` in control-plane PG |

### 9.3 SCD2 Strategy

#### Flag Semantics (Q7)

SCD2 target tables carry **two independent boolean flags** to represent a row's lifecycle:

| `is_current` | `is_active` | Meaning |
|---|---|---|
| `TRUE` | `TRUE` | **Current, live record** — the latest version of this entity; the source row exists. |
| `TRUE` | `FALSE` | **Soft-deleted record** — the row is the most-recent version but the source record no longer exists. `effective_to` is set to the deletion detection timestamp. |
| `FALSE` | `FALSE` | **Historical (expired) version** — a previous version that was superseded by a newer row. |
| `FALSE` | `TRUE` | *(Not used — logically impossible: a non-current row cannot be "active".)* |

The split matters because:
- `is_current = TRUE` alone lets you identify the latest row for any entity ID (fast lookup by PK).
- `is_active` lets you distinguish *"this entity currently exists in the source"* from
  *"this entity was deleted"* without losing the history row.
- For most reporting queries: `WHERE is_current = TRUE` — gives current state of all entities.
- For active-only views: `WHERE is_current = TRUE AND is_active = TRUE`.

> **Schema implication:** `batch_table_config` stores the column *names* for these flags
> (`scd2_is_current_col`, `scd2_is_active_col`) rather than hardcoding the column names,
> so the target table can use any naming convention.

#### BigQuery Merge Pattern

BigQuery does not support a single-statement MERGE that handles SCD2 natively (closing old
rows AND inserting new ones atomically). The recommended two-step approach:

```
Step A — Expire rows that have changed or been deleted:
  UPDATE target T
  SET effective_to   = CURRENT_DATETIME(),
      is_current     = FALSE,
      is_active      = CASE
                         WHEN S.pk IS NULL THEN FALSE  -- source row gone → deleted
                         ELSE FALSE                    -- source row changed → old version
                       END
  FROM (
    SELECT T.pk, S.pk AS src_pk
    FROM target T
    LEFT JOIN staging S ON S.pk = T.pk
    WHERE T.is_current = TRUE
      AND (S.pk IS NULL OR TO_JSON_STRING(S.*) != TO_JSON_STRING(T.*))
  ) diff
  WHERE T.pk = diff.pk AND T.is_current = TRUE

Step B — Insert new current rows (changed + net-new):
  INSERT INTO target
  SELECT S.*,
         CURRENT_DATETIME() AS effective_from,
         NULL               AS effective_to,
         TRUE               AS is_current,
         TRUE               AS is_active
  FROM staging S
  WHERE NOT EXISTS (
    SELECT 1 FROM target T
    WHERE T.pk = S.pk
      AND T.is_current = TRUE
      AND TO_JSON_STRING(T.*) = TO_JSON_STRING(S.*)
  )
```

> `TO_JSON_STRING()` is used as the hash proxy because BigQuery does not have a native
> row-hash function. This is sufficient for change detection in most cases.
>
> **Deletion detection** requires comparing the staging table (current extract) against the
> target's `is_current = TRUE` rows. Rows present in the target but absent in staging are
> flagged as deleted (`is_active = FALSE, is_current = TRUE`).
> This only works correctly for **FULL_LOAD** extracts, where staging always contains the
> complete current state. For **INCREMENTAL** SCD2, deletion detection must be handled
> separately (e.g., a periodic full-scan reconciliation job).

---

## 10. Updated Generator Script (`generate_dags.py`)

### 10.1 Key Changes from Current Version

| Aspect | Current (stale) | New |
|---|---|---|
| Metadata source | Oracle DB via `Util` / `AESCipher` | PostgreSQL (control-plane DB) |
| Per-table operator | Single `PythonOperator` → `ExtractSource` | Three operators: watermark + `DataflowStartFlexTemplateOperator` + upsert PythonOperator |
| Grouping key | `(LOAD_TYPE, schedule)` from `extraction_details` | `(job_id)` from `batch_job` (auto-derived from load_type + schedule + SA) |
| Column metadata | Not used at generation time | `batch_column_config` used to build SELECT list and schema JSON |
| SCD support | None | SCD1 and SCD2 dispatch |

### 10.2 New Functions in Generator

```python
def _fetch_active_table_configs(pg_conn_str: str) -> list[dict]:
    """
    SELECT tc.*, j.schedule, j.service_account, j.dataflow_region,
           j.temp_bucket, j.subnetwork, j.machine_type, j.num_workers,
           j.dataflow_template_gcs_path,
           c.jdbc_url, c.driver_class, c.driver_jar_gcs, c.secret_ref, c.kms_key_ref
    FROM batch_table_config tc
    JOIN batch_job j ON tc.job_id = j.job_id
    JOIN batch_connection c ON tc.connection_id = c.connection_id
    WHERE tc.active = TRUE AND j.active = TRUE
    ORDER BY j.job_id, tc.source_schema, tc.source_table
    """

def _fetch_column_configs(pg_conn_str: str, table_config_id: str) -> list[dict]:
    """
    SELECT column_name, target_data_type, is_primary_key, source_cast_expr,
           include, column_order
    FROM batch_column_config
    WHERE table_config_id = %s AND include = TRUE
    ORDER BY column_order
    """

def _build_source_query(row: dict, columns: list[dict], xcom_ref: str) -> str:
    """Build the JDBC SELECT string for the Dataflow template."""

def _build_schema_json(columns: list[dict]) -> str:
    """Build the table_schema JSON string for dag_util merge functions."""
```

---

## 11. Directory & File Structure

```
batch/
├── dag_generator/
│   ├── generate_dags.py          ← rewrite (PostgreSQL-backed, Flex Template pattern)
│   ├── dag_config.json           ← update (add pg_conn_str_env_var, remove Oracle/AES settings)
│   ├── PLAN.md                   ← this document
│   └── samples/                  ← reference only, do not modify
│
├── dags/
│   └── generated/                ← gitignored; build output
│
└── utils/
    └── dag_util.py               ← production utility module
        ← fix: truncate_bigquery_table (target_scopes)
        ← fix: log_load_status (deprecated Airflow API)
        ← add: big_query_scd2_merge_function, get_scd2_merge_query
        ← add: log_run_to_postgres

ui/backend/schema/
└── control_plane_data_plane.sql  ← rename streaming_ tables + add batch_ tables
```

---

## 12. Control Plane ↔ Data Plane Table Mapping

### 12.1 Classification

```
CONTROL PLANE (PostgreSQL — configuration & metadata)
─────────────────────────────────────────────────────
Shared:
  pipelines             ← unified parent for all pipeline types (streaming | batch)
  environments          ← env boundaries (dev/stage/prod)
  login_info            ← user authentication
  deployments           ← deployment history (FK to pipelines, covers both types)
  audit_log             ← config change tracking

Streaming-specific:
  streaming_connectors         ← source/sink connector definitions
  streaming_pipelines          ← pipeline config
  streaming_pipeline_policy    ← dedupe, event-id strategy
  streaming_pipeline_schedule  ← phase timing, retention
  streaming_pipeline_scaling_policy  ← Pub/Sub / Dataflow scale thresholds
  streaming_pipeline_sinks     ← one or more sinks per pipeline
  streaming_pipeline_runtime   ← deployed resource bindings (topic, sub, SA)
  streaming_transforms         ← optional transform definitions

Batch-specific:
  batch_connection        ← AWS RDS JDBC connection details
  batch_job               ← auto-derived DAG grouping unit
  batch_table_config      ← one row per source table
  batch_column_config     ← column-level metadata (types, cast exprs, PKs)
  batch_type_map          ← source→BQ type mapping lookup

DATA PLANE (BigQuery + runtime systems)
────────────────────────────────────────
Streaming runtime:
  streaming_event_log          ← per-event dedupe, status, payload (BQ or PG)
  streaming_instance_registry  ← Cloud Function instance lifecycle

Batch runtime:
  batch_run_log                ← per-task execution record
  <bq_staging_dataset>.<stg_table>   ← transient Dataflow output (auto-created)
  <bq_dataset>.<target_table>        ← final BQ target tables
```

### 12.2 Entity-Relationship Map

```
environments ──────────────────────────────────────────────────────────┐
     │                                                                  │
     ├── streaming_connectors ──────────────────┐                       │
     │        │                                  │                       │
     │        └── streaming_pipelines            │                       │
     │                  │                         │                      │
     │                  ├── streaming_pipeline_policy                    │
     │                  ├── streaming_pipeline_schedule                  │
     │                  ├── streaming_pipeline_scaling_policy            │
     │                  ├── streaming_pipeline_sinks ──→ streaming_connectors
     │                  ├── streaming_pipeline_runtime                   │
     │                  └── streaming_event_log (data plane)             │
     │                                                                   │
     ├── batch_connection                                                │
     │        │                                                          │
     │        └── batch_table_config ────────────────────────────────┐  │
     │                  │                                              │  │
     │                  ├── batch_column_config                       │  │
     │                  └── batch_run_log (data plane)                │  │
     │                                                                │  │
     │        batch_job ◄────────────────────────────────────────────┘  │
     │            │                                                       │
     │            └── (groups batch_table_config rows into DAGs)         │
     │                                                                    │
     ├── deployments ◄──── streaming_pipelines  (streaming deploys)      │
     │        └────────────batch_job            (batch DAG deploys)      │
     │                                                                    │
     └── audit_log ◄──── all entities (change events)   ────────────────┘
```

### 12.3 Cross-Plane Data Flow

```
CONTROL PLANE                    RUNTIME                      DATA PLANE
─────────────────                ────────────────             ──────────────────

streaming_pipeline_runtime ──► Cloud Function ─────────────► streaming_event_log
      (topic, sub, SA)            (triggered by               (per-event status)
                                   Cloud Scheduler)
                                        │
                                        └──────────────────► streaming_instance_registry
                                                               (instance lifecycle)

batch_table_config         ──► Airflow DAG task ──────────► batch_run_log
      (jdbc_url, query,          │   (generated by             (per-run audit)
       staging table)            │    generate_dags.py)
                                 │
                                 ├── DataflowStartFlexTemplateOperator
                                 │       └──────────────────► BQ staging table
                                 │                             (transient, isTruncate)
                                 └── PythonOperator (MERGE)
                                         └──────────────────► BQ target table
                                                               (SCD1 / SCD2)
```

### 12.4 Shared Entity Usage

| Shared table | Used by streaming | Used by batch |
|---|---|---|
| `environments` | FK from `streaming_connectors`, `streaming_pipelines` | FK from `batch_connection`, `batch_job` |
| `deployments` | One row per streaming pipeline deploy | One row per DAG file generation + deploy |
| `audit_log` | Config changes to connectors, pipelines | Config changes to batch_connection, batch_table_config |
| `login_info` | All API actions | All API actions |

---

## 13. Implementation Steps

### Phase 1 — Schema

- [x] **1.1** Rename streaming tables in `control_plane_data_plane.sql` with `streaming_` prefix.
- [x] **1.2** Add `batch_connection`, `batch_job`, `batch_table_config`, `batch_column_config`,
      `batch_run_log`, `batch_type_map` DDL to `control_plane_data_plane.sql`.
- [x] **1.3** Seed `batch_type_map` with MySQL, PostgreSQL, and MSSQL→BQ type mappings.
- [x] **1.4** Add shared `pipelines` parent table; `streaming_pipelines` and `batch_job` FK to it.
      Migration DO blocks included for existing instances.
- [ ] **1.5** Update backend API models/routes to use new `streaming_` table names and
      join `pipelines` parent when reading pipeline name/state/created_by.

### Phase 2 — Auto-Derived `batch_job`

- [ ] **2.1** Implement UUID-v5 derivation function in backend: `derive_job_id(env_id, load_type,
      schedule, service_account, dataflow_region) → UUID`.
- [ ] **2.2** Add UPSERT logic: on `batch_table_config` save, auto-create/reuse `pipelines` +
      `batch_job` rows using the deterministic job_id.

### Phase 3 — UI Data Input  *(UI work — deferred)*

- [ ] **3.1** Build "Discover columns from RDS source" API endpoint (wraps `dag_discovery.py`).
- [ ] **3.2** Build "Infer from BQ table" API endpoint (calls BQ `tables.get`).
- [ ] **3.3** Build DDL upload parser (`.sql` file → column config candidates).
- [ ] **3.4** Build CSV/Excel bulk upload for `batch_table_config`.
- [ ] **3.5** Wire all options into the "Add Table" wizard UI.

### Phase 4 — `dag_util.py`

- [x] **4.1** Fix `truncate_bigquery_table` — added missing `target_scopes` via `_bq_client()`.
- [x] **4.2** Fix `log_load_status` — replaced deprecated Airflow 1.x API with a no-op stub.
- [x] **4.3** Add `get_scd2_merge_queries(...)` — two-step SQL with `is_current` / `is_active` flags.
- [x] **4.4** Add `big_query_scd2_merge_function(...)`.
- [x] **4.5** Add `log_run_to_postgres(pg_conn_str, ...)`.

### Phase 5 — Generator Script

- [x] **5.1** Replace Oracle/AES metadata fetch with `_fetch_active_jobs` + `_fetch_table_configs`
      querying `batch_job JOIN pipelines` in PostgreSQL.
- [x] **5.2** Add `_fetch_column_configs(pg_conn_str, table_config_id)`.
- [x] **5.3** Add `_build_source_query(row, columns, job_row, xcom_ref)`.
- [x] **5.4** Add `_build_schema_json(columns)`.
- [x] **5.5** Rewrite `_render_dag()` / `_render_table_block()` — four task-topology patterns
      (INC+SCD1, FULL+SCD1, INC+SCD2, FULL+SCD2).
- [x] **5.6** Update `dag_config.json` — added `pg_conn_str_env_var`; removed Oracle/AES settings.
- [x] **5.7** Grouping uses `batch_job.job_id` from control-plane DB.

### Phase 6 — `dag_discovery.py`

- [x] **6.1** Implemented `discover_tables()` — lists all BASE TABLEs in the source schema.
- [x] **6.2** Implemented `discover_columns()` — queries INFORMATION_SCHEMA.COLUMNS, maps types,
      detects primary keys, returns `ColumnMeta` list.
- [x] **6.3** Supports MySQL (PyMySQL), PostgreSQL (psycopg2), MSSQL (pymssql).
- [x] **6.4** Type map mirrors `batch_type_map` seed data.

### Phase 7 — Testing & Deployment

- [ ] **7.1** Unit tests: `_build_source_query`, `_build_schema_json`, `get_scd2_merge_queries`.
- [ ] **7.2** Integration test: seed PG → run generator → `python -m py_compile` all outputs.
- [ ] **7.3** End-to-end test in dev Composer with a real AWS RDS table.
- [ ] **7.4** Apply schema migration to dev/stage/prod PG.
- [ ] **7.5** Run `generate_dags.py --deploy` to upload first set of generated DAGs.

---

## 14. Open Questions / Decisions Needed

| # | Question | Options | Default assumption |
|---|---|---|---|
| Q1 | Adopt shared `pipelines` parent table now or later? | Now (cleaner) vs Later (less disruption) | **Resolved: Implemented now.** `pipelines` is the shared parent; `streaming_pipelines` and `batch_job` are type-specific children (same UUID = pipeline_id = job_id). |
| Q2 | Column discovery: connect from control-plane directly or via a Discovery Cloud Function? | Direct (simpler) vs CF (no inbound rules on RDS) | **Direct from Airflow worker** via `dag_discovery.py` utility (PyMySQL / psycopg2) — Airflow workers already have network access to RDS for JDBC extraction; no separate CF needed |
| Q3 | PG connection for generator at runtime | Env var `CONTROL_PLANE_PG_URL` | Env var |
| Q4 | AWS RDS credentials in Airflow | Airflow Variables (like `inc_dag.py`) vs Secret Manager | Airflow Variables for MVP |
| Q5 | SCD2 hash: `TO_JSON_STRING` vs explicit column list diff? | `TO_JSON_STRING` (simpler) vs column list (explicit) | `TO_JSON_STRING` — revisit if performance issues |
| Q6 | Full-load merge strategy for large tables: MERGE vs BQ load job? | MERGE (consistent) vs LOAD JOB (faster) | MERGE for consistency; flag large tables |
| Q7 | `batch_run_log` in PostgreSQL or BigQuery? | PG (consistent with control plane) vs BQ (cheaper at scale) | PG for phase 1 |
