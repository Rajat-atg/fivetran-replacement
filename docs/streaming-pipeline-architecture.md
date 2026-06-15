# Streaming Pipeline Architecture

This document describes the streaming architecture currently implemented in this repository as of April 25, 2026. It reflects the current control-plane schema, deployment model, runtime modes, contract-sync path, and telemetry model.

## Streaming Summary

The platform supports two streaming runtime modes stored in `streaming_pipelines.runtime_mode`.

### Cloud Function mode

```text
AWS SQS
  -> Cloud Function v2
  -> contract validation
  -> pre-load DQ
  -> enabled sinks
  -> PostgreSQL event + instance logs
```

### Dataflow mode

```text
AWS SQS
  -> Cloud Function v2 relay
  -> relay Pub/Sub topic + subscription
  -> Dataflow Flex Template streaming job
     -> contract validation
     -> pre-load DQ
     -> flattening
     -> BigQuery
     -> post-load DQ
     -> PostgreSQL logs
```

Dataflow is the default runtime mode for new pipelines. Cloud Function mode remains available as an alternate runtime.

## Main Streaming Components

### 1. Control-Plane Backend

The backend in `ui/backend/app/main.py` handles:

- source and connector validation
- source and destination creation
- deployment creation and rollback
- pipeline update and destroy
- scheduler pause and resume
- contract catalog reads
- pipeline contract reads
- contract sync
- alert configuration
- metrics and cost endpoints

The deployment path uses:

- `ui/backend/app/services/terraform_manager.py`
- `ui/backend/app/services/inserts.py`

### 2. Source and Sink Metadata

Streaming connectors are reusable rows in `streaming_connectors`.

Current connector types center on:

- AWS SQS source
- GCP Pub/Sub sink
- GCP BigQuery sink

For SQS sources, the connector config holds runtime tuning such as:

- `queue_url`
- `aws_region`
- `batch_size`
- `wait_time_seconds`
- `visibility_timeout`

Authentication supports:

- OIDC role assumption
- access-key fallback

The platform-managed fallback for `aws_oidc_role_arn` is stored in `platform_config.streaming-sqs-aws-oidc-role-arn`, with legacy fallback to `platform_config.aws_oidc_role_arn`.

### 3. Cloud Function Runtime

The deployed Cloud Function is always part of the streaming deployment.

Responsibilities in `cloud_function` mode:

- bootstrap runtime config
- read pipeline metadata from PostgreSQL
- create AWS SQS client
- poll SQS
- parse and identify service payloads
- validate against `streaming_data_contracts`
- run pre-load DQ
- write enabled sinks
- record per-event status in `streaming_event_log`
- record invocation/runtime telemetry in `streaming_instance_registry`

Responsibilities in `dataflow` mode:

- poll SQS
- publish raw payloads to the relay Pub/Sub topic
- delete successfully relayed messages from SQS
- record function-instance telemetry

In Dataflow mode, contract validation, BigQuery write, event logging, and post-load DQ move downstream into the Dataflow job.

### 4. Dataflow Runtime

The Dataflow implementation lives under `streaming/dataflow/`.

Key components:

- `pipeline.py` — Beam entrypoint
- `transforms/validate.py` — contract validation
- `transforms/dq.py` — pre-load DQ execution
- `transforms/flatten.py` — payload flattening
- `transforms/event_log.py` — streaming event-log writes
- `utils/contracts.py` — background contract cache refresh and schema sync
- `utils/post_dq.py` — post-load DQ runner
- `utils/db.py` — PostgreSQL connectivity helpers

The Dataflow job is deployed as a dedicated Flex Template job per pipeline.

### 5. Platform and Environment Configuration

Streaming runtime configuration is resolved from:

- `streaming_pipeline_runtime` for per-pipeline deployed references
- `platform_config` for platform-wide deployed references such as CF URLs, API Gateway URL, service accounts, template paths, and AWS OIDC role ARN
- control-plane manifests under `ui/backend/app/state/control_plane_manifests/`

This replaces earlier assumptions that runtime services would rely primarily on handwritten environment variables.

## Metadata Model

### Shared pipeline model

Streaming pipelines extend the shared `pipelines` parent:

- `pipelines` holds environment, name, lifecycle state, ownership, and timestamps
- `streaming_pipelines` adds streaming-specific linkage and runtime mode

### `streaming_pipeline_policy`

Stores event identity and dedupe configuration:

- `event_id_path`
- `dedupe_id_path`
- `event_time_path`
- `dedupe_window_seconds`
- `generate_event_id`
- `event_id_strategy`

### `streaming_pipeline_schedule`

Stores polling schedule and timing controls:

- `schedule_minutes`
- `scheduler_cron`
- phase timings
- overlap and pending-batch controls
- event-log retention settings

### `streaming_pipeline_scaling_policy`

Stores mode-related and threshold-related configuration:

- `enable_pubsub`
- `enable_dataflow`
- backlog, lag, error-rate, and throughput thresholds
- Dataflow worker machine type
- min and max workers

### `streaming_pipeline_sinks`

Stores enabled sinks in execution order.

Current sink types are:

- `pubsub`
- `bigquery_storage_write`

In practice, Dataflow mode is centered on BigQuery as the user sink, while relay Pub/Sub resources are system-managed and stored separately.

### `streaming_pipeline_runtime`

Stores deployed runtime references such as:

- sink Pub/Sub topic/subscription
- service account email
- KMS key reference
- last deployed timestamp
- Dataflow template path
- Dataflow job ID
- relay Pub/Sub topic
- relay Pub/Sub subscription

### `streaming_data_contracts`

One row per `(pipeline, service_name)`.

Important fields:

- service name
- service identifier field
- service identifier value
- JSON-schema contract
- version
- active flag

This is the core schema-governance mechanism for streaming.

### `streaming_schema_change_log`

Tracks contract-version drift and BigQuery schema sync events.

It is written by two paths:

- backend `POST /api/v1/streaming/contracts/sync`
- Dataflow contract-cache background polling

### `streaming_event_log`

This table is per event, not per invocation.

It stores:

- event ID and dedupe ID
- pipeline ID
- source message ID
- status
- payload hash and payload snapshot/reference
- per-sink status
- failure type and error
- resolved service name
- timestamps

This is one of the largest differences from the older architecture notes.

### `streaming_instance_registry`

Stores per-function or runtime-instance telemetry:

- instance ID
- runtime type
- status
- events processed and failures
- cost-related metrics
- start and end times
- triggered-by metadata
- error summary

## Streaming Runtime Flow

### Deployment Flow

1. User validates or creates streaming source and destination metadata.
2. Backend persists connector rows, pipeline rows, policy, schedule, scaling, sinks, contracts, DQ mappings, and alerts.
3. Backend writes runtime tfvars and packages the function source.
4. Terraform deploys the Cloud Function and scheduler, and for Dataflow mode also deploys relay Pub/Sub resources and launches the Dataflow job.
5. Backend stores runtime outputs in `streaming_pipeline_runtime` and deployment history in `deployments`.

### Cloud Function Mode Flow

1. Scheduler invokes the Cloud Function.
2. Function loads runtime config and contracts from PostgreSQL.
3. Function polls SQS in batches.
4. For each message, it identifies the service and resolves the matching contract.
5. Invalid payloads fail contract validation and are logged.
6. Valid payloads run pre-load DQ.
7. Successful payloads are written to enabled sinks.
8. Event rows and instance telemetry are updated in PostgreSQL.

### Dataflow Mode Flow

1. Scheduler invokes the Cloud Function in relay mode.
2. Function polls SQS and publishes raw payloads to relay Pub/Sub.
3. Dataflow reads from the relay subscription.
4. Dataflow validates contracts and routes failures accordingly.
5. Dataflow runs pre-load DQ, flattens payloads, and writes BigQuery.
6. Background post-load DQ runs through BigQuery stored procedures.
7. Event-log and DQ results are written back to PostgreSQL.

## Data Quality in Streaming

Streaming DQ is phase-aware.

`pre_load`

- Python-based rule execution
- used in Cloud Function mode
- also used in Dataflow mode before BigQuery write

`post_load`

- BigQuery stored-procedure execution
- used in Dataflow mode
- results logged into `dq_run_log`

Rule definitions come from `dq_rule_catalog`, and bindings come from `dq_rule_mapping`.

## Contracts and Schema Governance

The current contract-management model is partially implemented through:

- contract catalog endpoints
- per-pipeline contract read endpoint
- contract sync endpoint

The sync path is important because it is the main explicit route for propagating upstream schema changes into the platform without a full redeploy.

The schema-governance model is:

- contracts are versioned in PostgreSQL
- contract version changes can trigger BigQuery schema additions
- changes are recorded in `streaming_schema_change_log`
- Dataflow also maintains a background cache refresh fallback

## Observability, Alerts, and Cost

Streaming operational visibility comes from:

- `streaming_event_log`
- `streaming_instance_registry`
- `dq_run_log`
- `deployments`
- `pipeline_alert_config`

The backend also exposes pipeline metrics and cost endpoints so the UI can show runtime trends directly from control-plane state.

## Current Strengths

- Two runtime modes sharing one control-plane model.
- Explicit data-contract governance for multi-service queues.
- Contract drift logging and schema-sync support.
- Per-event telemetry rather than only per-invocation summaries.
- Shared alerting, DQ, deployment-history, and cost surfaces with the rest of the platform.

## Related Documents

- [architecture-overview.md](architecture-overview.md)
- [ui-flow-draft.md](ui-flow-draft.md)
- [streaming-pipeline-architecture-v2.md](streaming-pipeline-architecture-v2.md)
