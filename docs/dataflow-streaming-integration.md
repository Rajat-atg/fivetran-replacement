# Dataflow Streaming Mode Design

**Date:** 2026-04-09  
**Scope:** Add Google Cloud Dataflow as a new streaming execution mode for SQS -> BigQuery pipelines while retaining the existing Cloud Function runtime as a supported alternate mode.

---

## 1. Purpose

This document defines the **v1 implementation** for streaming pipelines when the platform supports two runtime modes:

- **Default mode:** `dataflow`
- **Alternate mode:** `cloud_function`

This is not a replacement plan for the current Cloud Function pipeline. Cloud Function remains supported as an alternate runtime. Dataflow is added as the default mode for new pipelines.

For v1, the Dataflow design is intentionally simple:

- **1 SQS queue -> 1 streaming pipeline -> 1 raw BigQuery table**
- **1 Dataflow job -> 1 queue**
- no shared/grouped Dataflow jobs in v1

The goal is to deliver a reliable first version with minimal control-plane change and low orchestration complexity.

For the more advanced shared-job approach, see:

- [docs/dataflow-streaming-grouping-design.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/dataflow-streaming-grouping-design.md)

---

## 2. Core Decisions

### 2.1 Runtime model

- Every streaming pipeline has a runtime selector: `runtime_mode`
- Allowed values:
  - `dataflow`
  - `cloud_function`
- Default for new pipelines: `dataflow`
- Cloud Function mode is used only when explicitly selected

### 2.2 Queue-to-table model

- Phase 1 keeps the existing pipeline abstraction:
  - **1 SQS queue -> 1 streaming pipeline -> 1 raw BigQuery table**
- A queue may still carry messages from multiple services
- Service-level contracts are still used for routing and validation
- Per-service table routing is out of scope for v1

### 2.3 Dataflow topology for v1

- Each Dataflow-mode pipeline gets its **own dedicated Dataflow job**
- No group placement logic is required in v1
- No queue rebalancing or cross-job movement is required in v1
- If a pipeline is Dataflow-mode, its queue is processed only by that pipeline's Dataflow job

Reasoning:

- simplest deployment and operational model
- easiest failure isolation
- easiest observability and rollback
- avoids early complexity in placement, splitting, promotion, and consolidation logic

Tradeoff:

- higher baseline cost than shared-job grouping

### 2.4 Sink constraints for Dataflow mode

- `runtime_mode=dataflow` requires BigQuery as the only user-configured sink
- Pub/Sub as a user sink is **not allowed** in Dataflow mode and is rejected at pipeline creation time
- An intermediate Pub/Sub topic is provisioned automatically as system infrastructure (not user-configured); it is not exposed as a pipeline sink

### 2.5 Intermediate Pub/Sub topic

- Dataflow cannot poll AWS SQS natively — there is no first-party Beam SQS IO connector suitable for production streaming
- A thin relay bridge is used: the Cloud Function polls SQS and publishes raw messages to a system-managed intermediate Pub/Sub topic; the Dataflow job reads from that topic
- One intermediate Pub/Sub topic and subscription are provisioned per pipeline at deploy time by Terraform
- Topic and subscription references are stored in the canonical
  `streaming_pipeline_runtime.pubsub_topic` and `pubsub_subscription` columns.
  Streaming runtime code exposes these values under the backward-compatible
  keys `relay_pubsub_topic` and `relay_pubsub_subscription`.
- The relay topic is not visible to the user as a sink; it is internal infrastructure

### 2.6 Cloud Function relay behavior in Dataflow mode

- The Cloud Function in Dataflow mode operates as a thin relay only
- The Cloud Function is still deployed for every streaming pipeline, regardless of runtime mode
- Cloud Scheduler is still deployed for every streaming pipeline and triggers the Cloud Function on schedule
- It continues to run with Phase A/B/C logic because of the 30-minute Cloud Function timeout constraint
- Phase B is reduced to: poll SQS → publish raw message to intermediate Pub/Sub topic → confirm delivery (`future.result()`) → delete from SQS
- Contract validation, DQ checks, BQ writes, and event log writes are **not** performed by the CF in Dataflow mode — these move to the Dataflow job
- `streaming_instance_registry` is still written by the relay CF to track its own lifecycle and cost

### 2.7 Contract validation

- Contract validation happens inside the Dataflow job, before raw insert
- Contract-invalid records do **not** land in the main raw table
- Invalid records are routed to quarantine

### 2.8 Data quality

- DQ checks run inside the Dataflow job, after raw insert
- DQ does not block raw insertion in v1
- DQ outcomes are logged through the existing DQ framework

### 2.9 Payload flattening

- Payload flattening happens inside the Dataflow job before BigQuery write, in Beam transforms
- For Cloud Function mode, the current runtime stays intact
- Top-level runtime metadata columns are preserved alongside flattened event fields

---

## 3. Shared Control Plane Model

The control plane remains the single source of truth for both runtime modes.

Shared concepts remain the same:

- SQS source connector
- BigQuery raw destination
- data contracts
- DQ mappings
- schedule metadata
- deployments and audit logs
- runtime metrics

The runtime mode changes **how** the pipeline executes, not **what** the pipeline is.

### 3.1 Minimal metadata addition

Add a pipeline-level runtime selector, referred to in this document as `runtime_mode`.

Recommended values:

- `dataflow`
- `cloud_function`

Recommended default:

- `dataflow`

Recommended placement:

- add `runtime_mode` to `streaming_pipelines`

Reasoning:

- it represents intended pipeline behavior, not only deployed artifacts
- it should be visible before deployment and after deployment
- it should drive orchestration directly

### 3.2 Runtime-specific metadata

Shared metadata should stay in current tables where possible:

- `streaming_connectors`
- `streaming_pipelines`
- `streaming_pipeline_policy`
- `streaming_pipeline_schedule`
- `streaming_pipeline_sinks`
- `streaming_data_contracts`
- `streaming_pipeline_scaling_policy`
- `streaming_pipeline_runtime`

For v1 dedicated Dataflow mode, `streaming_pipeline_runtime` stores:

- `dataflow_job_id` — the running Dataflow job ID
- `dataflow_template_gcs_path` — GCS path to the Flex Template metadata JSON
- `service_account_email` — the Dataflow worker SA (`sa-streaming-df-relay`)
- `last_deployed_at` — last deploy timestamp
- `pubsub_topic` — the system-deployed intermediate Pub/Sub relay topic
- `pubsub_subscription` — the intermediate Pub/Sub subscription for the Dataflow job

`streaming_pipeline_scaling_policy` stores worker sizing for the Dataflow job:

- `worker_machine_type` — GCE machine type (default: `n1-standard-2`)
- `min_workers` — autoscaling floor (default: 1)
- `max_workers` — autoscaling ceiling (default: 5)
- existing threshold columns (`backlog_threshold`, `lag_seconds_threshold`, etc.) feed into rebalance logic

No job-group table is required for v1.

---

## 4. Runtime Behavior

### 4.1 Behavior common to both modes

Regardless of runtime mode, the platform should preserve these behaviors:

1. Read events from AWS SQS.
2. Identify the originating service using contract metadata.
3. Validate the event against `streaming_data_contracts`.
4. Write valid events to the configured raw BigQuery table.
5. Apply DQ mappings after raw insertion.
6. Record operational and failure metrics in the control plane.

### 4.2 Dataflow mode

Dataflow mode is the default for new streaming pipelines.

The execution is split across two components: a Cloud Function relay and a dedicated Dataflow streaming job.

**Cloud Function relay (Phase B loop — unchanged timeout/phase logic):**

1. Poll SQS (`receive_message`, long-poll with configured batch size and wait time).
2. For each message batch: call `publish_events_to_pubsub()`, which blocks on `future.result()` until the Pub/Sub broker confirms receipt.
3. On confirmed delivery: delete each message from SQS (`delete_message`).
4. On publish failure: do not delete — message reappears in SQS after visibility timeout.
5. Update `streaming_instance_registry` with relay status, events relayed, and cost metrics.

**Dataflow streaming job (always-on, reads from intermediate Pub/Sub subscription):**

1. Read messages from the intermediate Pub/Sub subscription (`relay_pubsub_subscription`) via `PubSubIO`.
2. Parse and identify the originating service using contract metadata.
3. Load matching active contract from `streaming_data_contracts` (cached in memory, refreshed every 60 seconds by background poll — see Section 15).
4. Validate payload against the contract schema.
5. If invalid: write `validation_rejected` status to `streaming_event_log`; route to quarantine BigQuery table.
6. If valid: check deduplication against `streaming_event_log` (query for existing `dedupe_id` with status `sent`).
7. Flatten payload using Beam transform.
8. Write flattened row to BigQuery via Storage Write API.
9. Write `sent` status to `streaming_event_log` with `sink_status_bq=confirmed`.
10. Run DQ checks post-insert; write results to `dq_run_log`.
11. Write own row to `streaming_instance_registry` with `instance_id=df-{job_id}`, `runtime_type=dataflow` at job startup; update on drain.

### 4.3 Cloud Function mode

Cloud Function mode remains supported as a legacy or alternate runtime.

Execution path:

- preserve the current scheduler-driven poller architecture as much as possible
- retain the existing deploy path and runtime behavior
- use this mode only when the user explicitly opts out of Dataflow

---

## 5. Dataflow Deployment Model for v1

### 5.1 Pipeline creation behavior

When a new pipeline is created with `runtime_mode=dataflow`, the backend should:

1. Validate pipeline metadata; reject if a Pub/Sub user sink is configured.
2. Persist shared control-plane records.
3. Persist contracts, sinks, schedules, DQ mappings, and scaling policy (`enable_dataflow=true`, `enable_pubsub=true`, worker sizing).
4. Invoke Terraform to provision per-pipeline infrastructure:
   - Intermediate Pub/Sub topic (`{prefix}-relay-{pipeline_id}`)
   - Intermediate Pub/Sub subscription (`{prefix}-relay-sub-{pipeline_id}`)
   - IAM bindings for relay CF SA and Dataflow worker SA
   - Dataflow Flex Template streaming job (launched immediately)
5. Read Terraform outputs and store in `streaming_pipeline_runtime`:
   - `pubsub_topic`, `pubsub_subscription`, `dataflow_job_id`
6. Record deployment and audit history.

No attach-to-group logic is required in v1.

### 5.2 Sample orchestration pseudocode

```python
def deploy_streaming_pipeline(request, repo, terraform):
    if request.runtime_mode == "dataflow" and has_pubsub_user_sink(request):
        raise ValueError("Pub/Sub user sink is not allowed in Dataflow mode.")

    pipeline = repo.upsert_pipeline_metadata(request)

    if request.runtime_mode == "cloud_function":
        return deploy_cloud_function_runtime(pipeline, request, repo)

    # Persist scaling policy with Dataflow flags and worker sizing
    repo.upsert_streaming_pipeline_scaling_policy(
        pipeline_id=pipeline.pipeline_id,
        enable_pubsub=True,
        enable_dataflow=True,
        worker_machine_type=request.worker_machine_type or "n1-standard-2",
        min_workers=request.min_workers or 1,
        max_workers=request.max_workers or 5,
    )

    # Terraform provisions relay topic, subscription, IAM, and launches Dataflow job
    tf_outputs = terraform.apply(
        pipeline_id=pipeline.pipeline_id,
        enable_dataflow_mode=True,
        dataflow_flex_template_gcs_path=platform_config["streaming_dataflow_flex_template_gcs_path"],
        worker_machine_type=request.worker_machine_type or "n1-standard-2",
        min_workers=request.min_workers or 1,
        max_workers=request.max_workers or 5,
    )

    repo.upsert_streaming_pipeline_runtime(
        pipeline_id=pipeline.pipeline_id,
        pubsub_topic=tf_outputs["relay_pubsub_topic"],
        pubsub_subscription=tf_outputs["relay_pubsub_subscription"],
        dataflow_job_id=tf_outputs["dataflow_job_id"],
        dataflow_template_gcs_path=platform_config["streaming_dataflow_flex_template_gcs_path"],
        service_account_email="sa-streaming-df-relay@{project}.iam.gserviceaccount.com",
        last_deployed_at=utcnow(),
    )

    repo.insert_deployment_audit(
        pipeline_id=pipeline.pipeline_id,
        action="deploy_dataflow_runtime",
        details={"job_id": tf_outputs["dataflow_job_id"]},
    )
```

### 5.3 Operational behavior

Operationally, each Dataflow-mode pipeline behaves independently:

- a failure in one pipeline affects only that pipeline's queue
- scaling decisions affect only that pipeline's job
- rollback affects only that pipeline
- pause/resume decisions are isolated per pipeline

This is the main benefit of the v1 dedicated-job approach.

---

## 6. Data Contract and Quarantine Flow

### 6.1 Contract source of truth

`streaming_data_contracts` remains the source of truth for contract enforcement.

Contracts define:

- service identification fields and values
- schema expectations
- required vs optional fields
- supported value-level constraints

### 6.2 Validation sequence

Recommended sequence for both runtimes:

1. Read message from SQS
2. Parse message
3. Identify service
4. Load matching active contract
5. Validate payload
6. If valid:
   - continue to raw insert
7. If invalid:
   - do not insert into raw
   - route to quarantine
   - log failure metadata

### 6.3 Quarantine sink

Quarantine should capture:

- pipeline id
- queue name
- service name if identified
- contract version if available
- failure reason
- raw payload
- source message id
- ingest timestamp

Preferred v1 implementation:

- BigQuery quarantine table

Optional later enhancement:

- replay-oriented Pub/Sub path

---

## 7. Raw Insert and DQ Flow

### 7.1 Raw insert

Raw-layer ingestion means:

- contract-valid events are inserted into the raw target table
- the runtime flattens payloads before write
- runtime metadata columns are added consistently

Recommended metadata columns:

- `_pipeline_id`
- `_service_name`
- `_ingested_at`
- `_source_message_id`
- `_contract_version`

### 7.2 DQ processing

DQ checks apply to rows already inserted into raw.

This means:

- DQ measures quality of ingested raw data
- DQ failures are logged and surfaced
- DQ failures do not prevent raw insertion in v1

---

## 8. Payload Flattening

Flattening happens before BigQuery write and should be contract-driven rather than payload-inference-driven.

Recommended default behavior:

- scalar fields map directly to columns
- nested objects flatten into prefixed columns
- top-level metadata is retained
- arrays are preserved in a predictable representation unless explicit transform rules say otherwise

One open design point remains:

- whether flattening rules can be fully derived from `contract_schema`
- or whether a small amount of explicit transform metadata is needed

Until confirmed, the design should prefer reusing existing transform metadata rather than creating a separate large schema-management subsystem.

---

## 9. Deployment and Orchestration

Backend orchestration should branch on `runtime_mode` while persisting to the same control-plane entities.

### 9.1 Deploy flow

Common deploy flow:

1. validate pipeline metadata
2. persist shared control-plane records
3. persist or update contracts, sinks, policy, schedule, and DQ mappings
4. choose runtime artifacts based on `runtime_mode`
5. deploy runtime-specific infrastructure
6. record deployment and runtime state

### 9.2 Runtime-specific deploy behavior

For `runtime_mode=dataflow`:

- create or update the existing Cloud Function and Scheduler resources
- create one dedicated Dataflow job for the pipeline
- persist Dataflow runtime identifiers
- do not place the pipeline into a shared job group in v1

For `runtime_mode=cloud_function`:

- create or update the existing Cloud Function and Scheduler resources
- preserve the current poller-based runtime path

### 9.3 Terraform and infrastructure interpretation

Terraform and backend orchestration should describe runtime-specific resources explicitly:

- Dataflow resources are created only for `runtime_mode=dataflow`
- Cloud Function and Cloud Scheduler resources are created for all streaming pipelines

---

## 10. API and UI Impact

The intended product impact is deliberately small.

### 10.1 API impact

Minimal additions:

- support `runtime_mode` in create/update/deploy flows
- support runtime-specific read models in pipeline detail views
- support Dataflow job details for a dedicated job per pipeline

No grouping APIs are required for v1.

### 10.2 UI impact

Recommended approach:

- add a runtime selection control
- preselect `dataflow`
- keep Cloud Function clearly labeled as legacy or alternate
- do not expose grouping controls in v1

The v1 user experience should remain simple:

- choose Dataflow or Cloud Function
- if Dataflow is chosen, a dedicated Dataflow job is created automatically

---

## 11. Effort Estimate

### Option A: v1 dedicated Dataflow per queue

Estimated effort: **medium**

Main work:

- add `runtime_mode`
- build one-pipeline-one-job Dataflow deploy path
- wire Dataflow runtime metadata into backend and Terraform flow
- implement contract validation, flattening, quarantine, and DQ in the Dataflow job

Why it is medium:

- runtime work is still significant
- orchestration logic stays straightforward
- no placement engine, regrouping workflow, or shared-job controls

### Option B: grouped Dataflow jobs

Estimated effort: **high**

Main additional work beyond Option A:

- design and implement group metadata
- build attach/create/split/promote/consolidate orchestration
- implement job membership refresh or safe relaunch workflow
- add per-group and per-pipeline placement metrics
- implement rebalance policy and operational controls

Why it is high:

- substantially more orchestration complexity
- more operational edge cases
- more backend and control-plane metadata design
- harder rollout and harder rollback

For the full grouped design, see:

- [docs/dataflow-streaming-grouping-design.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/dataflow-streaming-grouping-design.md)

---

## 12. Open Review Items

These decisions remain open for follow-up review:

1. final home for `runtime_mode`
   - `streaming_pipelines`
   - `streaming_pipeline_runtime`
   - or a small dedicated config table

2. Cloud Function parity stance
   - keep near-feature-parity with Dataflow
   - or document Cloud Function mode as supported but limited/legacy

3. flattening metadata model
   - derive entirely from `contract_schema`
   - or extend existing transform metadata minimally

4. quarantine path
   - BigQuery only
   - or BigQuery plus replay-oriented Pub/Sub path

---

## 13. Implementation Summary

This v1 design intentionally preserves one shared control plane while adding a second streaming runtime.

What changes:

- add `runtime_mode`
- add dedicated Dataflow runtime deployment per pipeline
- branch deployment orchestration by runtime
- make Dataflow the default runtime for new pipelines

What does not fundamentally change:

- pipeline abstraction
- source/sink model
- contract model
- DQ model
- control-plane ownership of metadata
- availability of the existing Cloud Function path

The result is a dual-runtime streaming platform where Dataflow is the default operational mode and Cloud Function remains the explicit opt-in alternate path, while Dataflow grouping is deferred to a later version.

---

## 14. Infrastructure Provisioning for Dataflow Mode

### 14.1 Shared service account (control-plane deployment, singleton)

One shared Dataflow worker SA is created at control-plane bootstrap time and reused by all Dataflow-mode streaming pipelines:

- **Account ID:** `sa-streaming-df-relay`
- **Roles:**
  - `roles/dataflow.worker`
  - `roles/pubsub.subscriber`
  - `roles/pubsub.viewer`
  - `roles/bigquery.dataEditor`
  - `roles/bigquery.jobUser`
  - `roles/cloudsql.client`
  - `roles/secretmanager.secretAccessor`

This SA is created in `terraform/iam.tf` gated by `var.deploy_control_plane`.

The orchestrator backend SA also requires `roles/dataflow.admin` (added to its existing roles) to launch and cancel Dataflow streaming jobs.

### 14.2 Per-pipeline resources (Terraform, created at pipeline deploy time)

Provisioned by `terraform/streaming_dataflow.tf`, gated by `var.deploy_pipeline && var.enable_dataflow_mode`:

| Resource | Name pattern | Purpose |
|---|---|---|
| `google_pubsub_topic` | `{prefix}-relay-{pipeline_id}` | Intermediate relay topic; 24-hour message retention |
| `google_pubsub_subscription` | `{prefix}-relay-sub-{pipeline_id}` | Subscription for Dataflow job; 60s ack deadline; never expires |
| IAM binding (topic) | CF relay SA → `pubsub.publisher` | CF relay can publish to intermediate topic |
| IAM binding (subscription) | `sa-streaming-df-relay` → `pubsub.subscriber` | Dataflow job can read from subscription |
| `google_dataflow_flex_template_job` | `{prefix}-df-{pipeline_id}` | Streaming job; drain-on-delete; streaming engine enabled |

The Dataflow job starts automatically when `google_dataflow_flex_template_job` is applied. It runs continuously until drained or cancelled.

### 14.3 Flex Template

The Dataflow Flex Template is built from `streaming/dataflow/` and stored in GCS:

```
streaming/
  dataflow/
    pipeline.py        ← Beam entrypoint (PubSubIO → transforms → BigQueryIO)
    transforms/
      validate.py      ← contract validation DoFn
      flatten.py       ← payload flattening DoFn
      dq.py            ← DQ checks DoFn
      event_log.py     ← streaming_event_log write DoFn
    utils/
      db.py            ← PostgreSQL connection helper
      contracts.py     ← contract cache + background version poll (Section 15)
    requirements.txt
    Dockerfile
    metadata.json      ← Flex Template parameter schema
```

Build flow:
1. `docker build` the image → push to Artifact Registry
2. `gcloud dataflow flex-template build` → upload `metadata.json` to GCS
3. GCS path → stored in `platform_config.streaming_dataflow_flex_template_gcs_path` at control-plane deployment time and reused by pipeline deploys

Python Flex Template images must include the Google Dataflow launcher binary at
`/opt/google/dataflow/python_template_launcher`. Build the streaming template
from `streaming/dataflow/Dockerfile`; a plain Apache Beam SDK image will fail at
launch with `stat /opt/google/dataflow/python_template_launcher: no such file or directory`.

### 14.4 Shared CF relay SAs

CF relay (and CF-mode pipelines) use three shared service accounts created **once at control-plane deployment** (`var.deploy_control_plane`), not per-pipeline:

| SA account ID | Purpose |
|---|---|
| `sa-streaming-cf-rt` | Shared CF runtime SA — all streaming Cloud Functions (relay and CF-mode) run as this SA |
| `sa-streaming-cf-bd` | Shared CF build SA — all streaming Cloud Function builds use this SA |
| `sa-streaming-cf-sc` | Shared scheduler invoker SA — per-pipeline `roles/run.invoker` binding on the CF service accumulated at pipeline deploy time |

Project roles for `sa-streaming-cf-rt` are granted once at control-plane deployment. Per-pipeline scoped roles (topic `pubsub.publisher`, BQ dataset `bigquery.dataEditor`) accumulate on the shared SA as pipelines are deployed.

In Dataflow mode, the relay CF SA (`sa-streaming-cf-rt`) publishes only to the intermediate Pub/Sub relay topic — not to any user-configured Pub/Sub sink. The `pubsub.publisher` binding on `var.pubsub_topic_name` in `terraform/iam.tf` is gated to `!var.enable_dataflow_mode`.

---

## 15. Schema Drift Handling

Streaming contract schemas (`streaming_data_contracts.contract_schema`) can change at any time and from any source — UI, backend API, direct database edit, or automated pipeline from a contracts repository. The streaming platform must detect these changes, keep the Dataflow job's validation cache current, and keep the BigQuery table schema in sync.

### 15.1 Plan A — Dataflow job background poll (fallback, always-on)

`streaming/dataflow/utils/contracts.py` runs a background thread that polls every 60 seconds:

```sql
SELECT contract_id, version, contract_schema
FROM streaming_data_contracts
WHERE pipeline_id = %s AND is_active = TRUE;
```

**On version increment:**

1. Reload `contract_schema` into the in-memory validation cache.
2. Fetch current BQ table schema via `bq_client.get_table(table_ref).schema`.
3. Diff new contract fields against current BQ columns.
4. For new fields: `bq_client.update_table(table_obj, ["schema"])` to add nullable columns (same API used by `batch/utilities/dag_util.py:332`).
5. For removed fields: log only — BQ columns cannot be dropped safely.
6. For type changes: log only — BQ does not support column type alteration.
7. Write all changes to `streaming_schema_change_log`.

No new IAM permissions are required: `sa-streaming-df-relay` already holds `roles/bigquery.dataEditor` (includes `bigquery.tables.update`) and `roles/cloudsql.client`.

### 15.2 Plan B — GitHub Actions on contracts repo merge (primary trigger)

The contracts repository maintains a GitHub Actions workflow that fires on every merge to `main`. This is the primary, auditable path for contract schema changes:

1. GitHub Action calls `POST /api/v1/streaming/contracts/sync` on the platform backend.
2. Backend upserts `streaming_data_contracts` (increments `version`).
3. Backend calls `sync_streaming_bq_schema(pipeline_id, service_name, new_schema)`:
   - Diffs new contract fields against current BQ table schema.
   - Issues `ALTER TABLE ADD COLUMN` for new fields immediately.
   - Logs all changes to `streaming_schema_change_log` with `bq_alter_applied=true`.
4. Dataflow job detects the version increment on its next 60-second poll and reloads the validation cache. BQ schema is already updated — no BQ action needed in Plan A for these columns.

**Endpoint requirements:**

- Auth: HMAC signature header or GCP service account token from the GitHub Action.
- Body: array of `{ service_name, pipeline_id, contract_schema }`.
- The contracts repo workflow requires two secrets: `INGESTION_PLATFORM_API_URL` and `INGESTION_PLATFORM_API_KEY`.

### 15.3 Combined flow

```
Contract change via contracts repo PR merge
        ↓  Plan B — primary path
GitHub Action → POST /api/v1/streaming/contracts/sync
  ├── upsert streaming_data_contracts (version++)
  ├── diff schema vs BQ → ALTER TABLE ADD COLUMN
  └── write streaming_schema_change_log (bq_alter_applied=true)
        ↓  within 60 seconds — Plan A — cache reload only
Dataflow job poll detects version increment
  └── reload contract_schema into validation cache
      (skips BQ update — already applied by Plan B)

Contract change via direct DB edit or script
        ↓  Plan A — full fallback path
Dataflow job poll detects version increment (within 60s)
  └── reload schema + diff vs BQ + update_table + write change log
```

### 15.4 `streaming_schema_change_log` table

Modelled on the existing `batch_schema_change_log`. Written by both Plan A (Dataflow job) and Plan B (backend). Readable via the control plane UI for observability and acknowledgement.

```sql
CREATE TABLE IF NOT EXISTS streaming_schema_change_log (
  change_id        UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  pipeline_id      UUID      NOT NULL REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  service_name     TEXT      NOT NULL,
  contract_id      UUID      REFERENCES streaming_data_contracts (contract_id),
  old_version      INT,
  new_version      INT,
  column_name      TEXT      NOT NULL,
  change_type      TEXT      NOT NULL,  -- 'added' | 'removed' | 'type_changed'
  old_schema_type  TEXT,
  new_schema_type  TEXT,
  bq_alter_applied BOOLEAN   NOT NULL DEFAULT FALSE,
  detected_at      TIMESTAMP NOT NULL DEFAULT NOW(),
  acknowledged_at  TIMESTAMP,
  acknowledged_by  TEXT
);
CREATE INDEX ix_streaming_schema_change_log_pipeline
  ON streaming_schema_change_log (pipeline_id, detected_at DESC);
```

---

## 16. DQ in Dataflow Mode

DQ in the Dataflow pipeline runs in two phases, gated by the `dq_phase` column in `dq_rule_mapping` (`pre_load` | `post_load`, default `pre_load`).

### 16.1 Pre-load DQ

**Handler:** `StreamingDQHandler(pipeline_id, get_conn, dq_phase='pre_load')` from `data_quality/src/dq_handlers/stream_handler.py`.

**Location in pipeline:** `streaming/dataflow/transforms/dq.py` — `RunDQFn` Beam `DoFn`.

Lifecycle:
- `setup()` — initialised once per Dataflow worker; deferred import so the package is resolved from the container classpath at worker startup.
- `process()` — calls `handler.process_event(event)` per element; yields the event unchanged (DQ is non-blocking).
- `finish_bundle()` — calls `handler.flush_to_db(instance_id=job_id)` to flush accumulated counts to `dq_run_log`; bounded latency rather than per-record DB writes.

`streaming_run_id` in `dq_run_log` is set to the Dataflow job ID. `streaming_pipeline_id` is set; `table_config_id` is NULL.

**Suitable for:** per-field format checks, null checks, value range checks, pattern matching — rules that can be evaluated against a single event record.

### 16.2 Post-load DQ

**Handler:** `StreamingPostLoadDQRunner` from `streaming/dataflow/utils/post_dq.py`.

**Execution:** background daemon thread started at Dataflow job startup. Runs every `POST_DQ_INTERVAL_SECONDS` (default 300 s). A final run is triggered on `stop()` at job drain.

Steps per interval:
1. Load rules with `dq_phase='post_load'`, `stored_procedure_name IS NOT NULL`, `job_type IN ('batch', 'both')`, `enabled = TRUE` for the pipeline.
2. For each rule: build `params_json = {project_id, database_name (=BQ dataset), table_name, ...rule config fields}`.
3. Execute: `CALL {dq_project}.{dq_dataset}.{sp_fn}('{params_json}', OUT result)` via BigQuery client.
4. Parse result JSON and write to `dq_run_log` with `streaming_pipeline_id` + Dataflow job ID as `streaming_run_id`.

`dq_project` and `dq_dataset` are read from env vars `DQ_PROJECT` / `DQ_DATASET` (defaults: BQ project / `"DataQuality"`).

**Suitable for:** uniqueness checks, aggregate thresholds, completeness ratios, cross-row constraints — any rule that requires the full written dataset in BigQuery.

### 16.3 Composite-key post-load rules

Uniqueness checks that span multiple columns do not need a `stored_procedure_name` per column. Use a single composite rule:

```
dq_rule_mapping row:
  streaming_pipeline_id = <uuid>
  dq_phase              = 'post_load'
  column_name           = NULL          -- composite; no single target column
  config                = {"columns": ["order_id", "customer_id"], "window_minutes": 60}
```

The constraint `chk_streaming_requires_column_name` is relaxed to allow `column_name=NULL` when `dq_phase='post_load'`. The SP receives the full `params_json` including the `columns` array from `config`.

### 16.4 Schema changes required

- **`dq_rule_mapping`**: `dq_phase TEXT NOT NULL DEFAULT 'pre_load' CHECK (dq_phase IN ('pre_load', 'post_load'))` column added between `config` and `auto_generated`.
- **`chk_streaming_requires_column_name`** constraint relaxed: `column_name=NULL` is allowed when `dq_phase='post_load'`.
- **Index:** `CREATE INDEX ix_dq_mapping_streaming_phase ON dq_rule_mapping (streaming_pipeline_id, dq_phase) WHERE streaming_pipeline_id IS NOT NULL`.

### 16.5 DQ scope table

| Phase | Handler | `streaming_pipeline_id` | `table_config_id` | `streaming_run_id` |
|-------|---------|------------------------|-------------------|--------------------|
| Pre-load (CF) | `StreamingDQHandler` (all rules) | set | NULL | CF instance ID |
| Pre-load (Dataflow) | `StreamingDQHandler(dq_phase='pre_load')` | set | NULL | Dataflow job ID |
| Post-load (Dataflow) | `StreamingPostLoadDQRunner` (BQ SPs) | set | NULL | Dataflow job ID |
| Batch | `BatchDQHandler` (BQ SPs) | NULL | set | NULL |
