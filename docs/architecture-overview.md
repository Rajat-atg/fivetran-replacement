# Architecture Overview

This document describes the architecture currently implemented in this repository as of April 25, 2026. It focuses on the design that now exists in code and schema, not the earlier proposal documents.

## Platform Summary

The platform is a control-plane-driven ingestion framework with two runtime families:

1. Streaming ingestion from AWS SQS into BigQuery and optional Pub/Sub.
2. Batch ingestion from relational databases into BigQuery using generated Airflow DAGs.

The repository is organized around a shared control plane and separate runtime planes:

1. Control plane UI: React frontend in `ui/frontend`.
2. Control plane API: FastAPI backend in `ui/backend/app`.
3. Metadata store: PostgreSQL schema in `db/schema/control_plane_data_plane.sql`.
4. Runtime executors:
   - Streaming: Cloud Function v2, and optionally Dataflow Flex Template.
   - Batch: Cloud Composer / Airflow, Dataflow Flex Template, and optional small-table extractor Cloud Function.
5. Governance and operations: DQ catalog and mappings, deployment history, run logs, contract drift logs, alert config, cost telemetry.

## High-Level Architecture

```text
Users
  |
  v
React UI -> FastAPI backend -> PostgreSQL control-plane DB
  |              |                    |
  |              |                    +-> environments, pipelines, deployments,
  |              |                        connectors, contracts, table configs,
  |              |                        DQ mappings, alerts, run logs
  |              |
  |              +-> manifest ingestion / platform config upserts
  |              +-> Terraform orchestration
  |              +-> validation APIs
  |              +-> DAG generation and Composer file deployment
  |
  +---------------------------------------------------------------+
                                                                  |
                                            +---------------------+----------------------+
                                            |                                            |
                                            v                                            v
                                  Streaming runtime                              Batch runtime
                              Cloud Scheduler -> CF v2                    Cloud Composer / Airflow
                              CF mode: validate + DQ + sinks             Dataflow JDBC flex template
                              Dataflow mode: CF relay -> Pub/Sub         or small extractor CF
                              -> Dataflow -> BigQuery + DQ               -> BigQuery staging/merge + DQ
```

## Main Components

### 1. Control Plane

The control plane is the operational entry point.

- `ui/frontend` provides environment-aware workflow for pipeline creation, dashboard views, alerts, DQ, and runtime operations.
- `ui/backend/app/main.py` exposes APIs for auth, environment management, connector validation, deployment, pipeline reads and updates, batch configuration, DAG generation, DQ mappings, alerts, metrics, cost, and control-plane manifest upload.
- `ui/backend/app/services/terraform_manager.py` packages runtime artifacts, writes runtime tfvars, executes Terraform, and reads outputs.
- `ui/backend/app/services/inserts.py` persists pipeline metadata, contracts, DQ mappings, and alert defaults.

The backend acts as both:

- the UI-facing application API, and
- the deployment/orchestration layer for runtime infrastructure and metadata persistence.

### 2. Shared Metadata Database

The PostgreSQL schema is the system of record for both pipeline families.

Shared control-plane tables:

- `environments`: project, region, and environment identity.
- `pipelines`: parent row for both streaming and batch pipelines.
- `deployments`: versioned desired/runtime deployment snapshots.
- `platform_config`: platform-wide settings such as shared service URLs, template paths, and OIDC defaults.
- `control_plane_runtime_config`: environment-scoped runtime settings used by batch, streaming, and alerting.
- `audit_log`, `login_info`, `rbac_permissions`, `okta_group_policy`: application governance.

Streaming tables:

- `streaming_connectors`: reusable connector definitions with `connector_type`, `connector_role`, `config`, and `credential_ref`.
- `streaming_pipelines`: streaming child row with runtime mode.
- `streaming_pipeline_connectors`: pipeline connector graph. This replaces source/sink-specific metadata.
- `streaming_pipeline_policy`: event identity and dedupe settings.
- `streaming_pipeline_schedule`: scheduler, polling, overlap, and relay slot settings.
- `streaming_pipeline_scaling_policy`: worker sizing and scaling thresholds.
- `streaming_pipeline_runtime`: deployed relay Pub/Sub and Dataflow references.
- `streaming_data_contracts`: active service contracts used for validation and schema governance.
- `streaming_event_log`: pipeline-level event outcome log.
- `streaming_destination_delivery_log`: per-destination delivery ledger used for idempotent fan-out.
- `streaming_instance_registry`: Cloud Function and Dataflow runtime instance/run tracking.
- `streaming_schema_change_log`: contract and BigQuery schema drift audit.

Batch tables:

- `batch_connectors`: reusable connector-agnostic batch source identities. Executable RDBMS, Google Sheets, and Google Drive settings live in source subtype tables.
- `batch_connection`: one pipeline-owned binding between a reusable source connector and one batch destination.
- `batch_destination`: BigQuery destination metadata.
- `batch_connection`: executable RDBMS connection metadata.
- `batch_jump_host` and `batch_jump_host_runtime_lease`: managed bastion catalog and runtime leases.
- `batch_job`: pipeline-owned batch child (`job_id = pipeline_id`).
- `batch_dag_group`: shared Airflow execution identity.
- `batch_dag_group_member`: table/job membership in a shared execution group.
- `batch_table_config`: one row per source table/load type.
- `batch_column_config`: column-level metadata and type mapping.
- `batch_run_log`, `batch_run_resource_log`, `batch_target_state`, `batch_schema_change_log`, `batch_type_map`: runtime state and governance.

Governance and operations:

- `dq_rule_catalog`, `dq_rule_mapping`, `dq_run_log`: shared DQ configuration and results.
- `pipeline_alert_config`: alert recipients, thresholds, and report schedules.

## Connector-Agnostic Design

Connector identity is normalized around:

- `connector_type`: adapter name, for example `aws_sqs`, `aws_sns`, `gcp_bigquery`, `gcp_pubsub`, `rdbms`, `google_sheets`, `google_drive`, `aws_s3`, `webhook_landing`.
- `connector_role`: `source` or `destination`.
- `config`: JSONB connector-specific values.
- `credential_ref`: external secret reference.

Runtime code should dispatch by `connector_type` and role, not by column names like `bq_*`, `pubsub_*`, `db_type`, or `sink_type`.
- `environments`
- `pipelines` — shared parent for all pipelines
- `deployments` — versioned deployment history
- `audit_log`
- `login_info`

Streaming control-plane tables:

- `streaming_connectors`
- `streaming_pipelines`
- `streaming_pipeline_policy`
- `streaming_pipeline_schedule`
- `streaming_pipeline_scaling_policy`
- `streaming_pipeline_sinks`
- `streaming_pipeline_runtime`
- `streaming_transforms`
- `streaming_data_contracts`
- `streaming_schema_change_log`

Streaming data-plane tables:

- `streaming_event_log`
- `streaming_instance_registry`

Batch control-plane tables:

- `batch_destination`
- `batch_jump_host`
- `batch_connection`
- `control_plane_runtime_config`
- `batch_job`
- `batch_table_config`
- `batch_column_config`
- `batch_schema_change_log`
- `batch_target_state`
- `batch_type_map`

Batch operational tables:

- `batch_run_log`
- `batch_run_resource_log`

Cross-cutting governance and operations tables:

- `dq_rule_catalog`
- `dq_rule_mapping`
- `dq_run_log`
- `pipeline_alert_config`
- `platform_config`
- `okta_group_policy`

### 3. Environment and Manifest Configuration

The platform now uses two related configuration layers:

- `platform_config` stores deployment-time shared references such as API URLs, service-account emails, bucket names, Dataflow template paths, and source-specific platform-managed AWS OIDC role ARNs.
- `control_plane_runtime_config` stores environment-scoped runtime settings such as Composer DAG bucket location or small-extractor URL.

The backend can also ingest a control-plane manifest via `POST /api/v1/control-plane/manifests`. Manifest data is merged into:

- local JSON files under `ui/backend/app/state/control_plane_manifests/`
- `platform_config`
- `control_plane_runtime_config`

This allows bootstrap outputs and environment-specific runtime references to be seeded without hardcoding them into services.

### 4. Infrastructure Management

Terraform under `terraform/` provisions the control-plane and streaming runtime infrastructure. The backend generates tfvars, runs apply/destroy, and then stores deployment metadata.

Major infrastructure areas:

- Cloud Run services for backend and frontend
- Cloud SQL
- Cloud Functions v2
- Cloud Scheduler
- Pub/Sub
- IAM and service accounts
- networking
- API Gateway when enabled

Batch execution also depends on Composer and Dataflow, but the control plane manages batch runtime behavior primarily through metadata and generated DAGs rather than one Terraform apply per table.

## Core Design Patterns

### Shared Parent Pipeline Model

`pipelines` is the parent table for both runtime types.

- `streaming_pipelines.pipeline_id = pipelines.pipeline_id`
- `batch_job.job_id = pipelines.pipeline_id`
- DAG sharing uses `(env_id, destination_region, connector_type,
  source_database_if_rdbms, schedule, load_type)` without changing pipeline
  ownership.

This gives the UI one shared list/detail model, shared lifecycle state, and shared deployment history.

### Deterministic IDs

The backend uses stable UUID-v5 generation for environments, jobs, connectors, and other persistent entities. Redeploys update the same logical pipeline records instead of creating disconnected duplicates.

### Versioned Deployments

`deployments` is modeled as a versioned history table.

- every deploy writes a spec snapshot,
- only one row is current per pipeline,
- rollback and destroy operate from recorded state rather than recomputing intent from scratch.

## End-to-End Runtime Flows

### Streaming Flow

1. User creates or validates the source connector and destination settings through the backend.
2. Backend persists pipeline metadata, sink rows, policy, schedule, contracts, DQ mappings, and alert config.
3. Backend packages the streaming runtime, writes Terraform variables, and runs Terraform.
4. Cloud Scheduler invokes the streaming Cloud Function, either through API Gateway or directly.
5. Cloud Function behavior depends on `runtime_mode`:
   - `cloud_function`: full runtime in the function. It polls SQS, validates contracts, runs pre-load DQ, writes enabled sinks, and records event and instance telemetry.
   - `dataflow`: relay mode. The function polls SQS and publishes raw payloads to a system-managed relay Pub/Sub topic. A dedicated Dataflow Flex Template job consumes from the relay subscription, validates contracts, runs pre-load and post-load DQ, writes BigQuery, and records telemetry.
6. Deployment outputs such as relay topic/subscription, Dataflow job ID, service account, and template path are stored in `streaming_pipeline_runtime`.

### Batch Flow

1. User creates a destination, jump-host configuration if needed, and a batch source connection.
2. Backend validates connectivity and persists `batch_connection`.
3. User discovers tables and columns. Backend persists `batch_job`, `batch_table_config`, and `batch_column_config`.
4. DAG generation reads active metadata from PostgreSQL and emits Composer-ready DAGs.
5. Composer runs table task chains using either:
   - Dataflow JDBC-to-BigQuery Flex Template for large tables, or
   - small extractor Cloud Function for small tables.
6. DAG tasks sync BigQuery schema, extract into staging, merge or truncate/load into targets, run DQ, and write operational telemetry back to PostgreSQL.

## Data Quality Architecture

DQ is centrally configured and runtime-specific in execution.

- `dq_rule_catalog` stores platform-managed rule types.
- `dq_rule_mapping` binds rules either to a streaming pipeline or to a batch table.
- `dq_run_log` stores each rule execution result.

Streaming DQ:

- `pre_load` rules execute as Python logic.
- In Dataflow mode, `post_load` rules execute via BigQuery stored procedures.
- In Cloud Function mode, the effective path is pre-load only.

Batch DQ:

- Runs after the load/merge path.
- Uses metadata-driven stored procedure execution and writes outcomes to `dq_run_log`.

## Alerting and Operations

Alert configuration is per pipeline via `pipeline_alert_config`.

Current alert model includes:

- `job_failure`
- `daily_summary`
- configurable future-facing thresholds such as `dq_failure_rate`, `no_events`, `lag_threshold`, and `cost_spike`

Operational visibility comes from:

- `streaming_event_log`
- `streaming_instance_registry`
- `streaming_schema_change_log`
- `batch_run_log`
- `batch_run_resource_log`
- `batch_schema_change_log`
- `dq_run_log`
- `deployments`

## Current Strengths

- Unified pipeline model across streaming and batch.
- Strong metadata-driven behavior with minimal per-pipeline code.
- Environment-aware runtime configuration through manifests plus DB-backed config.
- Explicit schema governance for both streaming contracts and batch source drift.
- Shared DQ and alerting model across runtime types.
- Cost and runtime telemetry captured in the control plane rather than scattered across services.

## Related Documents

- [streaming-pipeline-architecture.md](streaming-pipeline-architecture.md)
- [batch-pipeline-architecture.md](batch-pipeline-architecture.md)
- [ui-flow-draft.md](ui-flow-draft.md)
- [streaming-pipeline-architecture-v2.md](streaming-pipeline-architecture-v2.md)
- [batch-pipeline-architecture-v2.md](batch-pipeline-architecture-v2.md)
