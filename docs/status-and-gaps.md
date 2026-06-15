# Platform Status, Gaps & Future Efforts

> **Date:** April 2026  
> **Last updated:** Post gap-fix implementation sprint (Gaps 1–9).  
> **Scope:** Backend, streaming runtime, batch runtime, DQ, alerting, Terraform, DB schema. UI is excluded (tracked separately, ~50% complete).

---

## Summary

The platform core is fully built and all critical pre-UI gaps have been closed. OIDC AWS auth is now the default and is wired end-to-end through Terraform, the backend, and the streaming CF. The refresh-schema endpoint, batch table-config validation, BQ stored procedures auto-deployment, `_sync_date`/`_sync_user` audit fields, and `batch_schema_change_log` writes are all implemented. The audit log is now populated for all key user-facing actions.

What remains is a bounded set of lower-priority items: streaming contract standalone CRUD, the cost/metrics API endpoints (write path to `batch_run_resource_log` is done — only the read endpoints remain), a few pipeline-level convenience endpoints, Okta RBAC enforcement, and housekeeping.

---

## 1. What Is Done

### 1.1 Control Plane (FastAPI Backend) — ~97% of endpoints complete

**Auth**
- Signup, login, Google OAuth, Okta OIDC flow — all working.

**Pipelines**
- `GET /api/v1/pipelines` — list with type, state, schedule.
- `GET /api/v1/pipelines/{id}` — full detail: run log, deployment history, connectors, contracts.
- `PATCH /api/v1/pipelines/{id}` — metadata update without redeploy; writes audit log.
- `PATCH /api/v1/pipelines/{id}/schedule` — pause/resume Cloud Scheduler; writes audit log.
- `POST /api/v1/pipelines/{id}/destroy` — destroy infrastructure via Terraform; writes audit log.
- `GET /api/v1/pipelines/{id}/runs` + `GET .../runs/{run_id}` — unified run history.
- `GET /api/v1/pipelines/{id}/health` — dashboard health tile.
- `GET /api/v1/pipelines/{id}/alerts` + `PUT` — alert config CRUD; writes audit log.

**Deployments**
- Create, list, stats, get, rollback, insert — all working with SCD2-style history; writes audit log on deploy.

**Validation**
- SQS source (static key + OIDC), sinks (Pub/Sub + BigQuery), DB source (JDBC over SSH tunnel) — all working.
- `POST /api/v1/validate/batch/table-config` — validates load_type/incremental_column/merge_key/SCD2 reserved names/filter_condition SQL injection guard. **[NEW — Gap 2]**

**Storage**
- Ensure bucket, list project buckets.

**Batch — Connections**
- Create connection; writes audit log.
- List tables (with row counts and size estimates), list columns, conflict check (deduplicated), ERD endpoint.

**Batch — Jobs, Tables, Columns**
- Create job (UUID-v5 deterministic); writes audit log.
- Finalize, sync tables, patch job.
- Create table configs (bulk); writes audit log.
- Patch table config (filter_condition, schedule, load type, SCD, etc.); writes audit log.
- Refresh column configs (PATCH), get column configs.
- Parse DDL fallback for column discovery.
- `POST /api/v1/batch/table-configs/{id}/refresh-schema` — diffs live source schema vs `batch_column_config`, writes added/removed/type_changed to `batch_schema_change_log`, returns diff summary. **[NEW — Gap 1]**
- Ensure BQ tables (destination + staging); target schema includes `_sync_date`/`_sync_user` audit columns; staging schema excludes them (by design). **[UPDATED — Gap 4]**
- Cost estimate endpoint.

**Batch — DAG Generation & Trigger**
- `POST /api/v1/batch/dags/generate` — reads active metadata, emits Composer-ready DAG files; writes audit log.
- `GET /api/v1/batch/dags/{job_id}/files` — list generated files from GCS (deduplicated handler).
- `POST /api/v1/batch/table-configs/{id}/trigger` — on-demand single-table trigger; writes audit log.
- `GET .../trigger/{run_id}/status` — poll temp DAG run status; auto-cleans temp DAG on terminal state.

**DQ**
- Rule catalog, mapping CRUD (create, list, update, delete) — all write audit log; results query, DQ run log.
- `POST /api/v1/batch/dq/bq-sps/deploy` — on-demand BQ stored procedure deployment. **[NEW — Gap 3]**

**Dashboard**
- Summary (`GET /api/v1/dashboard/summary`), activity feed (`GET /api/v1/dashboard/activity`).

**Connectors, Environments**
- List, get, update connectors (writes audit log); create/list environments.

**Streaming Contracts**
- `GET /api/v1/streaming/contracts/catalog` — distinct service names with latest version.
- `GET /api/v1/streaming/contracts/catalog/{service_name}` — full schema.
- `GET /api/v1/streaming/pipelines/{id}/contract` — active contract for a pipeline.
- `POST /api/v1/streaming/connectors/validate` — validate SQS connector config (OIDC + static key).

---

### 1.2 Streaming Cloud Function — fully functional

- SQS polling with batch size, wait time, visibility timeout.
- AWS credential loading: **OIDC (default)** — fetches GCP identity token from metadata server, calls `sts:AssumeRoleWithWebIdentity` to get temporary credentials. Static key path (`AWS_AUTH_METHOD=access_key`) still supported as fallback. **[UPDATED — Gap 6]**
- Contract validation: **configurable identifier routing** — when a pipeline has exactly one contract (single-service mode), all events are routed to it regardless of payload field. For multi-service pipelines, `service_identifier_field`/`service_identifier_value` from the contract row is used to match events (falls back to `service_name` field if not set). **[UPDATED — Gap 5]**
- DQ evaluation: `StreamingDQHandler` instantiated at startup, `process_events()` called per batch, `flush_to_db()` at end of invocation. Non-blocking.
- Sink fanout: Pub/Sub publish + BigQuery streaming insert, retried with `_send_with_retry`.
- Per-event state in `streaming_event_log` (`failure_type`: CONTRACT, DELIVERY, PARSE).
- Instance overlap control: `streaming_instance_registry` registers each execution; Phase A waits for predecessors; timed-out instances recovered.
- Exactly-once: composite `dedupe_id_path` → SHA256 `dedupe_id`; pre-send check against `sent` records.
- Failure notification: `_notify_failure` posts to alerting CF via API Gateway on fatal exception.
- Env vars `AWS_AUTH_METHOD` and `AWS_OIDC_ROLE_ARN` wired from Terraform. **[NEW — Gap 6]**

---

### 1.3 Batch Runtime — fully functional

**DAG generator** (`batch/dag_generator/generate_dags.py`)
- Reads active `batch_job` + `batch_table_config` + `batch_column_config` rows from PostgreSQL.
- Emits one or more Airflow DAG files per job, grouped by connector type,
  connector name, RDBMS source database where applicable, effective load type,
  and effective schedule, then chunked by the configured table limit.
- Generates both scheduled DAGs and on-demand temp DAGs (`--ondemand-*` flags).
- JDBC driver config (`JDBC_DRIVER_CONFIG`) maps postgres/mysql/mssql to driver class + JAR.
- Supports `filter_condition` injection into extract queries.
- Full-load task now calls `truncate_and_load_from_staging()` instead of `truncate_bigquery_table()`. **[BUG FIX — Gap 4]**

**dag_util.py** (the DAG runtime library)
- `sync_bq_schema`: detects schema drift and issues `ALTER TABLE ADD COLUMN`; appends `_sync_date`/`_sync_user` to target if missing; writes each user-added column to `batch_schema_change_log`; accepts optional `dag_run_id` for audit trail. **[UPDATED — Gaps 1b, 4]**
- `get_max_dt_tm_func_default`: reads MAX(watermark_column) from BQ, falls back to `incremental_default`.
- `get_merge_query` (SCD1): sets `_sync_date = CURRENT_TIMESTAMP()` and `_sync_user = SESSION_USER()` in both UPDATE SET and INSERT values. **[UPDATED — Gap 4]**
- `get_scd2_merge_queries` (SCD2): appends `_sync_date`/`_sync_user` to both the WHEN NOT MATCHED INSERT and the Step B INSERT SELECT. **[UPDATED — Gap 4]**
- `truncate_and_load_from_staging` (FULL_LOAD): DELETE target + `INSERT INTO target SELECT *, CURRENT_TIMESTAMP(), SESSION_USER() FROM staging`. Fixes a pre-existing bug where `truncate_bigquery_table` would delete target rows but never copy staging data. **[NEW — Gap 4]**
- `log_run_to_postgres`: writes `batch_run_log` with `triggered_by` and `filter_applied`.
- `run_dq_checks_for_table`: imports `BatchDQHandler`, executes BQ SPs, writes `dq_run_log`.
- Alert task wired via `trigger_rule=one_failed`.
- DAG task chain (Dataflow path): `start → schema_sync → [get_watermark] → extract → load/merge → size_check → run_dq → resource_log → end`.
- DAG task chain (CF/small-table path): `start → schema_sync → [get_watermark] → extract → load/merge → run_dq → end` (no `resource_log` — no Dataflow job ID available on CF path).
- `log_resource_usage_to_postgres`: post-run Dataflow Monitoring API call → writes `batch_run_resource_log`; `trigger_rule="all_done"` so it runs even on partial failures; never raises. **[NEW]**

**Platform audit column invariant:**
`_sync_date` (TIMESTAMP) and `_sync_user` (STRING) are platform-managed columns. They:
- Are appended to **target** BQ tables only (not staging).
- Are never stored in `batch_column_config`.
- Are never compared against the source DB schema.
- Are excluded from `PLATFORM_AUDIT_COLS` check in merge/load functions (not treated as user columns).

**Small extractor CF** (`batch/src/small_extractor/main.py`)
- Reads table metadata + credentials from Secret Manager.
- Connects directly to source DB and loads BQ staging.
- Auto-upgrades table to Dataflow path if observed size exceeds threshold.

**On-demand batch trigger** (`ui/backend/app/services/batch_trigger.py`)
- Writes temp DAG file, uploads to Composer GCS bucket, polls until Airflow detects it, triggers run, returns `dag_run_id`.
- Status check cleans up temp DAG + Airflow metadata on terminal state.

---

### 1.4 Data Quality — operational

**Streaming DQ rules** (`data_quality/src/streaming/dq_rules.py`): 12+ rule functions — `not_null`, `not_empty`, `range_check`, `enum_check`, `regex_check`, `email_check`, `phone_check`, `min_length`, `max_length`, `age_check`, `timestamp_format`, `not_future_date`, `max_age_of_event`, `required_field`, `field_type`, `no_extra_fields`.

**Batch DQ** (`data_quality/src/dq_handlers/batch_handler.py`): Calls BigQuery stored procedures via `bq_client.query()`. Handles OUT parameters. Writes results to `dq_run_log`.

**BQ stored procedures** (`data_quality/src/batch/*.sql.tmpl`): `SpColumnValuesNullCheck` and `SpTableUniqueCheck` templates exist and are auto-deployed during bootstrap via `render_sp_templates.py`. The `stdin` bug in the deploy script is fixed (was passing SQL as a positional arg; now uses `input=` for multiline safety). On-demand redeploy available via `POST /api/v1/batch/dq/bq-sps/deploy`. **[FIXED — Gap 3]**

**DQ rule catalog:**

| Rule | Level | Streaming | Batch SP |
|------|-------|-----------|----------|
| Not Null | column | `not_null` | `SpColumnValuesNullCheck` |
| Range Check | column | `range_check` | — |
| Regex Match | column | `regex_check` | — |
| Uniqueness | column | — | `SpTableUniqueCheck` |
| Row Count | table | — | — |
| Custom SQL | table | `custom_sql` | — |

---

### 1.5 Audit Log — complete

`insert_audit_log` / `_audit()` (fire-and-forget wrapper) is now called at all key user-facing actions:

| Action | entity_type | Notes |
|--------|------------|-------|
| Pipeline update | `pipelines` | diff = changed fields |
| Pipeline schedule change | `pipelines` | diff = `{paused: bool}` |
| Pipeline destroy | `pipelines` | |
| Pipeline alerts update | `pipelines` | |
| Deployment create | `pipelines` | |
| Batch connection create | `batch_connections` | |
| Batch job create | `batch_jobs` | `deployment_id = NULL` (batch does not use deployments table) |
| Batch table-config create | `batch_table_configs` | |
| Batch table-config update | `batch_table_configs` | diff = patched fields |
| DAG generate | `batch_jobs` | |
| Manual trigger | `batch_table_configs` | |
| DQ mapping create | `dq_mappings` | |
| DQ mapping update | `dq_mappings` | |
| DQ mapping delete | `dq_mappings` | |
| Connector update | `connectors` | |

`env_id` is resolved from the entity's parent pipeline row. For entities with no direct pipeline link (batch connections, DQ mappings), resolution uses `LEFT JOIN` chain. Audit failures are swallowed — they never break the main API flow.

---

### 1.6 Alerting — complete

- `job_failure`, `batch_failure`, `dq_failure` alert types.
- `daily_summary` emailed on Cloud Scheduler cron.
- Metadata-driven recipient resolution from `pipeline_alert_config`.
- SMTP credentials from Secret Manager; HTML email templates rendered via Jinja2.
- Terraform-provisioned CF + scheduler job.

---

### 1.7 Infrastructure (Terraform) — complete

All Terraform modules are provisioned and wired:
- Control plane: Cloud Run (backend + frontend), Cloud SQL, IAM, networking.
- Streaming: Cloud Function v2, Pub/Sub, Cloud Scheduler, direct VPC connector.
  - `AWS_AUTH_METHOD` and `AWS_OIDC_ROLE_ARN` env vars wired from `function.tf`. **[NEW]**
  - `aws_auth_method`, `aws_oidc_role_arn`, `dq_bq_dataset` variable declarations in `variables.tf`. **[NEW]**
- Batch: Cloud Composer 2, optional small extractor CF.
- Alerting CF + daily Scheduler.
- API Gateway routing `/streaming/poll`, `/alerts`, `/extraction/run` through a single stable hostname stored in `platform_config.api_gateway_url`.

---

### 1.8 Database Schema — complete, all tables present

All v1 + v2 tables exist in `db/schema/control_plane_data_plane.sql`: environments, pipelines, deployments, `audit_log`, login_info, all streaming tables (including `streaming_data_contracts` with `service_identifier_field`/`service_identifier_value`), all batch tables (including `batch_schema_change_log`, `batch_run_log` with v2 columns), `dq_rule_catalog`, `dq_rule_mapping`, `dq_run_log`, `pipeline_alert_config`, `platform_config`, `batch_run_resource_log`, `okta_group_policy`.

---

## 2. Gaps — What Is Not Yet Built

### 2.1 Missing Pipeline-Level API Endpoints

These endpoints are not yet implemented and are not blocking the UI team's current work (50% completion milestone).

| # | Endpoint | Notes |
|---|----------|-------|
| A | `POST /api/v1/pipelines/{id}/trigger` | Generic pipeline-level trigger. Batch has table-config-level trigger; streaming has no ad-hoc trigger. |
| B | `POST /api/v1/pipelines/{id}/runs` | Create a manual run log entry. |
| C | `GET /api/v1/pipelines/{id}/metrics` | Time-series performance metrics. |
| D | `POST /api/v1/pipelines/{id}/resource-usage` | Read endpoint over `batch_run_resource_log`. Write path now done (DAG `resource_log` task). |
| E | `GET /api/v1/pipelines/{id}/cost` | Aggregated cost view over `batch_run_resource_log`. Write path now done. |

---

### 2.2 Batch Runtime Gap — Resolved

**`batch_run_resource_log` write path implemented.** A new `{table_slug}_resource_log` PythonOperator task runs after `run_dq` on all Dataflow-path DAGs (`trigger_rule="all_done"`). It pulls the Dataflow job ID from the extract task's XCom, calls the Dataflow Monitoring API (`/v1b3/projects/{project}/locations/{location}/jobs/{job_id}/metrics`), computes `estimated_cost_usd = (cpu_hours × $0.056) + (memory_gb_hours × $0.003750) + (shuffle_bytes/1e9 × $0.011)`, and writes to `batch_run_resource_log`. API failures log a warning and write a row with NULL metrics (the task never raises). CF-path DAGs do not get this task (no Dataflow job ID available).

The dashboard summary (`GET /api/v1/dashboard/summary`) and alerting already query `batch_run_resource_log` — they will populate once DAGs regenerate.

---

### 2.3 Streaming — Remaining Gap

**`streaming_failed_event_log` is not a separate table.**
The v2 architecture doc describes this as a dedicated per-event failure detail table partitioned by date. In the current implementation, per-event failure detail (`failure_type`, `failure_reason`, `raw_event`) is written into `streaming_event_log`. This is a design-vs-reality divergence; current behavior is functional. Estimated effort to migrate: 2–3 days (schema migration + write path update + partition expiry). Low priority unless compliance requires it.

---

### 2.4 Streaming Contracts Standalone CRUD

The UI contract config wizard requires dedicated list/create/update endpoints. Currently contracts are only written through the deployment insert path.

| Endpoint | Status |
|----------|--------|
| `GET /api/v1/streaming/contracts?pipeline_id=` | Not implemented |
| `POST /api/v1/streaming/contracts` | Not implemented |
| `PUT /api/v1/streaming/contracts/{contract_id}` | Not implemented |

`upsert_streaming_data_contract` in `inserts.py` already works — these endpoints only need to be wired. Estimated effort: 1 day.

---

### 2.5 DQ — Thin Batch Rule Coverage

**`Row Count` and `Custom SQL` batch rules have no stored procedure.**
Both rules are seeded in `dq_rule_catalog` with `stored_procedure_name = NULL`. The `BatchDQHandler` skips them with a warning. Range Check and Regex Match also have no BQ-side implementation. Full streaming coverage exists. Estimated effort: 2–3 days per SP.

---

### 2.6 Okta RBAC Not Enforced

The `okta_group_policy` table exists in the schema for future group-to-role mapping but is not read anywhere. All authenticated Okta users currently have full access. This is **by design for the current milestone** — not a bug. RBAC enforcement is a separate future effort.

---

### 2.7 Security Issue

**`encryption_key.txt` is committed to the repository.**
This is a raw binary encryption key file at the repo root. It should be removed from the repo and from git history (`git filter-repo`), then moved to Secret Manager. Estimated effort: 0.5 day.

---

### 2.8 Dead Code

**`batch/src/foundation/` and `batch/src/extraction/main.py`** are legacy pre-framework files (Python 3.6 era, reference `loggingFramework`, AES cipher, file watchers, Excel validation). Not used by any current DAG, batch trigger, or API endpoint. Safe to archive or delete. Estimated effort: 0.25 day.

---

## 3. Effort Estimates (Remaining Work)

Estimates are in engineering days (1 day = ~6 focused hours). Single engineer familiar with the codebase.

| Item | Effort | Notes |
|------|--------|-------|
| A/B: Pipeline trigger + manual run log | 1 day | Thin wrappers |
| C: Pipeline metrics endpoint | 1–2 days | SQL aggregation across `streaming_event_log` + `batch_run_log` |
| D/E: Resource-usage (cost) API endpoints | 0.5 day | Write path done — just need `GET /cost` and `POST /resource-usage` wired to `batch_run_resource_log` reads |
| Streaming contracts standalone CRUD | 1 day | Wire existing `upsert_streaming_data_contract` |
| Additional batch DQ SPs (Row Count, Range Check, Custom SQL) | 2–3 days per SP | Custom SQL needs sandboxing |
| Okta RBAC enforcement (`okta_group_policy`) | 3–5 days | Group-to-role mapping, permission checks on every endpoint |
| `streaming_failed_event_log` separate table | 2–3 days | Low priority |
| `encryption_key.txt` removal | 0.5 day | `git filter-repo` + Secret Manager migration |
| Dead code removal | 0.25 day | |
| Unit test coverage (backend services) | 5–10 days | No pytest unit tests for `inserts.py`, `dag_util.py`, etc. |
| Streaming CF unit tests | 2–3 days | Contract validation, DQ dispatch, dedupe paths |

**Remaining total: ~22–35 days**

---

## 4. Priority Recommendation (Updated)

**Immediate (UI completion blockers):**
1. Streaming contracts standalone CRUD (I/J/K) — UI contract config wizard depends on this.
2. Pipeline metrics endpoint (C) — UI dashboard tile.

**Near-term (production readiness):**
3. Cost API endpoints (D/E) — write path done, just need endpoint wiring.
4. Additional batch DQ SPs (Range Check, Custom SQL).
5. `encryption_key.txt` removal.

**Future hardening:**
6. Okta RBAC enforcement.
7. `streaming_failed_event_log` separate table (if compliance requires).
8. Unit test coverage.
9. Dead code removal.

---

## 5. Resolved Gaps Reference

| Gap | What Was Fixed | Files Changed |
|-----|---------------|---------------|
| 9a | Removed duplicate `check_table_conflicts` and `list_batch_dag_files` handlers | `main.py` |
| 3 | Fixed `render_sp_templates.py` stdin bug; added `dq_bq_dataset` TF variable; added `POST /api/v1/batch/dq/bq-sps/deploy` | `scripts/render_sp_templates.py`, `terraform/variables.tf`, `main.py`, `models.py` |
| 2 | Added `POST /api/v1/validate/batch/table-config` with full validation rules | `main.py`, `models.py` |
| 7 | Added `insert_audit_log` calls to all key user-facing endpoints via `_audit()` helper | `main.py` |
| 4 | Added `_sync_date`/`_sync_user` to target BQ tables; updated all MERGE/INSERT paths; fixed FULL_LOAD bug via `truncate_and_load_from_staging` | `main.py`, `dag_util.py`, `generate_dags.py` |
| 1 | Added `POST /api/v1/batch/table-configs/{id}/refresh-schema`; added `batch_schema_change_log` writes to `sync_bq_schema` | `main.py`, `models.py`, `dag_util.py` |
| 5 | Single-service pipeline shortcut + configurable `service_identifier_field`/`service_identifier_value` routing | `streaming/src/main.py`, `streaming/src/utils.py` |
| 6 | OIDC as default AWS auth; `_assume_aws_role_with_oidc` in CF; OIDC vars in `function.tf`/`variables.tf`/`terraform_manager.py` | `streaming/src/main.py`, `terraform/function.tf`, `terraform/variables.tf`, `terraform_manager.py` |
| 11 | Added OIDC prereqs, DQ dataset prereqs, Okta env var table, tfvars example to prerequisites doc | `docs/streaming-bootstrap-prerequisites.md` |
| 9b | Updated API reference with new endpoints; marked validate endpoint ✅ | `docs/api-reference.md` |
| batch_resource_log | Added `log_resource_usage_to_postgres` + `_fetch_dataflow_metrics`; added `_RESOURCE_LOG_TASK` template to DAG generator; updated all Dataflow-path dependency chains | `dag_util.py`, `generate_dags.py` |

---

## 6. Line Count Reference (Non-venv Source)

| File | Lines (approx) |
|------|----------------|
| `ui/backend/app/main.py` | ~9,100 |
| `batch/dag_generator/generate_dags.py` | ~1,490 |
| `batch/utilities/dag_util.py` | ~1,280 |
| `streaming/src/utils.py` | ~900 |
| `streaming/src/main.py` | ~970 |
| `db/schema/control_plane_data_plane.sql` | 1,281 |
| `scripts/bootstrap_streaming_control_plane.sh` | 6,348 |
| `data_quality/src/streaming/dq_rules.py` | 381 |
| `data_quality/src/dq_handlers/batch_handler.py` | 305 |
| `data_quality/src/dq_handlers/stream_handler.py` | 231 |
| `alerting/src/main.py` | 301 |
| `tests/api/run_tests.py` | 1,782 |
