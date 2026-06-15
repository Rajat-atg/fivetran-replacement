# Streaming Pipeline Architecture — Version 2

> This is the **second version** of the streaming pipeline architecture, reflecting design decisions made after the initial implementation. The original document is at [streaming-pipeline-architecture.md](streaming-pipeline-architecture.md). Do not modify the v1 document.

End-to-end technical reference for the streaming ingestion pipeline: AWS SQS → Service Identification → Data Contract Validation → Cloud Function → Pub/Sub + BigQuery.

---

## Overview

The streaming pipeline continuously polls an AWS SQS queue. Because **multiple upstream services** may publish to the same queue with different payload schemas, each message is first inspected to identify the originating service. The payload is then validated against a **data contract** — a schema agreement between the application team and the data team. Only conforming payloads are forwarded to Pub/Sub and BigQuery. Non-conforming payloads are discarded and logged.

```
AWS SQS Queue
      │
      │  boto3 SQS ReceiveMessage
      ▼
Cloud Function v2 (Python)
      │
      ├─► Service Identification
      │       reads: service identifier field or message attribute
      │       result: service_name
      │
      ├─► Data Contract Validation (per service)
      │       reads: streaming_data_contracts (from control-plane DB)
      │       PASS → continue
      │       FAIL → mark as failed in streaming_event_log → discard
      │
      ├──► Google Cloud Pub/Sub Topic
      │         (real-time consumers — validated payloads only)
      │
      └──► BigQuery Table
                (analytics / long-term storage — validated payloads only)
            │
            │  run outcome written to
            ▼
      Control-plane DB (PostgreSQL on Cloud SQL)
      (streaming_event_log, deployments, audit_log)
```

---

## v2 Design Decisions

### Multi-Service SQS Queue

A single SQS queue can receive messages from multiple upstream services (e.g. `order-service`, `payment-service`, `inventory-service`). Each service may have a different payload structure.

The Cloud Function handles this by:
1. Extracting a **service identifier** from each message. The identifier field is configurable per pipeline (e.g. `message.service_name`, `message_attribute["service"]`, or a top-level JSON key).
2. Looking up the data contract for that service.
3. Validating the payload against the contract before any further processing.

If a message cannot be identified (no matching service found), it is treated as a contract violation and discarded.

---

### Data Contracts

A **data contract** is a schema definition agreed between the application/UI team and the data team. It specifies:
- Which fields are expected in the payload
- The type of each field (string, integer, boolean, timestamp, object, array)
- Which fields are required vs. optional
- Any value-level constraints (e.g. enum values, non-null)

**Why contracts exist**: Different services send different message shapes to the same queue. Without contracts, a schema change by one service (e.g. renaming a field) silently corrupts downstream data. Contracts make the data team the explicit owner of what gets ingested — if the upstream changes its payload structure, the contract validation will fail until the data team reviews and updates the contract.

**Contract lifecycle**:

1. Data team creates a contract in the UI for each service expected to publish to the queue.
2. The contract is stored in `streaming_data_contracts` (control-plane DB).
3. The Cloud Function loads contracts at startup (or refreshes periodically) from the control-plane DB.
4. Each incoming payload is validated against the matching contract.
5. If the upstream service changes its payload and the contract no longer matches:
   - Payloads fail validation and are discarded.
   - Failed messages are counted in `streaming_event_log.messages_failed`.
6. Newly added fields in an updated contract are accepted but **not automatically included** in BigQuery ingestion — the data team must activate them explicitly.

---

## Deployment Phases

### Phase A — Bootstrap Control Plane (unchanged from v1)

One-time provisioning of VPC, Cloud SQL, Cloud Run services, and service accounts.

### Phase B — User Onboarding (UI Wizard — v2 additions)

User completes the streaming pipeline wizard:

1. **Google OAuth login**
2. **Source configuration** — AWS region, SQS queue URL, AWS credentials, GCP project
3. **Service configuration** *(new in v2)* — Define which services publish to this queue and which field/attribute identifies the service in each message
4. **Data contract configuration** *(new in v2)* — For each service, define the expected payload schema (fields, types, required/optional). Contracts can be defined as JSON Schema or via a field-by-field UI form.
5. **Sink validation** — Pub/Sub topic and BigQuery table
6. **Schedule + DQ rules** — Cron schedule, optional generic DQ rule selection
7. **Deploy** — Async deploy with polling

### Phase C — Backend Orchestration (unchanged from v1)

The backend handles the deploy request:
1. Seeds pipeline metadata into control-plane DB
2. Seeds data contracts into `streaming_data_contracts`
3. Generates `terraform.runtime.<deployment_id>.tfvars`
4. Zips and uploads Cloud Function source
5. Runs Terraform
6. Creates Cloud Scheduler job

### Phase D — Control Plane Shutdown (Optional, unchanged from v1)

---

## Cloud Function — v2 Processing Loop

**Runtime**: Python 3.11 | **Trigger**: HTTP via Cloud Scheduler

Per-invocation behaviour:

1. Authenticate to AWS SQS using credentials from Secret Manager
2. Load active data contracts from control-plane DB (cached; refreshed every N invocations or on cache miss)
3. Poll SQS (`ReceiveMessage`) in batches
4. For each message:
   a. Extract service identifier (from configured field/attribute)
   b. Look up matching data contract for that service
   c. Validate payload against contract schema
      - **PASS**: proceed to step 5
      - **FAIL**: increment `messages_failed` in `streaming_event_log`, delete message from SQS (discard), skip to next message
5. Apply optional transforms (`streaming_transforms`)
6. Publish validated message to Pub/Sub
7. Stream-insert validated message into BigQuery
8. Delete processed messages from SQS
9. Write per-batch metrics to `streaming_event_log` (including violation counts)

---

## Control-Plane Tables

### Tables inherited from v1 (unchanged)

- `environments`, `pipelines`, `deployments`, `audit_log`, `login_info`
- `streaming_connectors`, `streaming_pipelines`, `streaming_pipeline_policy`
- `streaming_pipeline_schedule`, `streaming_pipeline_scaling_policy`
- `streaming_pipeline_sinks`, `streaming_pipeline_runtime`, `streaming_transforms`

---

### `streaming_data_contracts` (new in v2)

One row per (pipeline, service_name). Stores the data contract for each service that publishes to the queue.

```sql
CREATE TABLE IF NOT EXISTS streaming_data_contracts (
  contract_id           UUID      PRIMARY KEY,
  pipeline_id           UUID      NOT NULL REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  service_name          TEXT      NOT NULL,           -- e.g. 'order-service', 'payment-service'
  service_identifier_field TEXT   NOT NULL,           -- message field used to identify this service
                                                      -- e.g. 'source_service' or 'event_type'
  service_identifier_value TEXT   NOT NULL,           -- expected value for this service
                                                      -- e.g. 'ORDER' or 'order-service'
  contract_schema       JSONB     NOT NULL,           -- JSON Schema definition of expected payload
  version               INT       NOT NULL DEFAULT 1, -- increments on each update
  is_active             BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at            TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at            TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by            TEXT      NOT NULL,
  UNIQUE (pipeline_id, service_name)
);
```

**Example `contract_schema` value (JSON Schema format):**
```json
{
  "type": "object",
  "required": ["order_id", "customer_id", "status", "created_at"],
  "properties": {
    "order_id":     { "type": "string" },
    "customer_id":  { "type": "integer" },
    "status":       { "type": "string", "enum": ["PENDING", "CONFIRMED", "SHIPPED", "CANCELLED"] },
    "amount":       { "type": "number" },
    "created_at":   { "type": "string", "format": "date-time" }
  },
  "additionalProperties": true
}
```

Setting `additionalProperties: true` means extra fields in the payload are tolerated (not rejected). Setting it to `false` strictly enforces the contract — any unknown field causes rejection.

---

### `streaming_event_log`

Per-invocation summary table — one row per Cloud Function execution. All failed/rejected messages, regardless of reason (data contract failure, DQ failure, delivery failure), are counted in `messages_failed`.

| Column | Purpose |
|---|---|
| `event_log_id` | PK |
| `pipeline_id` | FK |
| `invocation_ts` | Function invocation timestamp |
| `messages_received` | Count from SQS ReceiveMessage |
| `messages_published` | Count successfully sent to Pub/Sub |
| `messages_inserted` | Count successfully inserted to BigQuery |
| `messages_failed` | Count of all rejected/failed messages — covers data contract failures, DQ failures, and delivery failures |
| `error_summary` | High-level error description if any failures occurred |

---

### `streaming_failed_event_log` (new in v2)

Per-event failure detail table — one row per individual failed/rejected message. Stores the full raw event body so failures can be investigated and potentially replayed.

```sql
CREATE TABLE IF NOT EXISTS streaming_failed_event_log (
  failed_event_id   UUID      PRIMARY KEY,
  pipeline_id       UUID      NOT NULL REFERENCES streaming_pipelines (pipeline_id),
  event_log_id      UUID      NOT NULL REFERENCES streaming_event_log (event_log_id),
  failed_at         TIMESTAMP NOT NULL DEFAULT NOW(),
  failure_type      TEXT      NOT NULL,  -- 'CONTRACT' | 'DQ' | 'DELIVERY'
  failure_reason    TEXT      NOT NULL,  -- human-readable description, e.g. 'required field missing: order_id'
  service_name      TEXT,                -- identified service (NULL if identification itself failed)
  sqs_message_id    TEXT,               -- SQS message ID for traceability
  raw_event         JSONB                -- full message body; NULL if body could not be parsed
)
PARTITION BY DATE(failed_at);
```

**Deletion policy**: Partition expiration is set at the BigQuery table level. Default recommended retention is **30 days**; adjust per pipeline based on expected failure volume. Configure via:
```sql
ALTER TABLE streaming_failed_event_log
  SET OPTIONS (partition_expiration_days = 30);
```

> If payloads contain PII, set `raw_event = NULL` and store only `sqs_message_id` + `failure_reason`. This is a per-pipeline configuration decision.

---

## API Endpoints (v2 additions)

### Data Contract Management

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/v1/streaming/contracts?pipeline_id={id}` | List all contracts for a pipeline |
| `POST` | `/api/v1/streaming/contracts` | Create a new data contract |
| `PUT` | `/api/v1/streaming/contracts/{contract_id}` | Update contract schema (increments version) |
| `DELETE` | `/api/v1/streaming/contracts/{contract_id}` | Deactivate a contract (soft delete) |
| `GET` | `/api/v1/streaming/pipelines/{pipeline_id}/failed-events` | List recent entries from `streaming_failed_event_log` |

### Contract Validation

The contract validation logic runs inside the Cloud Function, not the API backend. The function loads contracts from the control-plane DB at startup and caches them. An endpoint is provided to force a cache refresh without redeploying:

| Method | Endpoint | Description |
|---|---|---|
| `POST` | `/api/v1/streaming/pipelines/{pipeline_id}/refresh-contracts` | Signals the function to reload contracts on next invocation |

---

## Service Accounts and IAM

| Service Account | Used By | Key Roles |
|---|---|---|
| `streaming-function-sa` | Cloud Function runtime | `pubsub.publisher`, `bigquery.dataEditor`, `secretmanager.secretAccessor`, `cloudsql.client` (for contract loading) |
| `terraform-deployer-sa` | Backend Terraform execution | `apigateway.admin`, `cloudfunctions.developer`, `cloudscheduler.admin`, `storage.admin`, `iam.serviceAccountUser` |
| `cloud-run-sa` | Backend + frontend Cloud Run | `cloudsql.client`, `secretmanager.secretAccessor` |

> v2 adds `cloudsql.client` to `streaming-function-sa` to allow the Cloud Function to read data contracts directly from the control-plane DB.

---

## Rollback and Destroy (unchanged from v1)

- `POST /api/v1/deployments/<deployment_id>/rollback` — Terraform destroy + optional secret deletion
- `POST /api/v1/pipelines/<pipeline_id>/destroy` — full pipeline teardown

When a pipeline is destroyed, all associated data contracts (`streaming_data_contracts`) are soft-deleted (set `is_active = FALSE`). Violation logs are retained for audit.

---

## Monitoring

| Signal | Source |
|---|---|
| Invocation count / error rate | Cloud Function metrics (Cloud Monitoring) |
| Message throughput | `streaming_event_log` |
| Failed/rejected message rate | `streaming_event_log.messages_failed` (covers contract failures, DQ failures, delivery failures) |
| Per-event failure detail | `streaming_failed_event_log` — full event body, failure type, reason, SQS message ID |
| Last run status | `streaming_pipeline_runtime.last_status` |
| Deployment history | `deployments` table |
| User actions | `audit_log` table |
| Cloud Function logs | Cloud Logging (`gcloud functions logs read`) |

**Recommended alert**: Create a Cloud Monitoring alert on `streaming_event_log.messages_failed > 0` sustained for N minutes. A spike in failures may indicate upstream contract changes, DQ rule regressions, or delivery infrastructure issues.

---

## Key Files

| File | Purpose |
|---|---|
| `streaming/src/` | Cloud Function source code |
| `streaming/src/contract_validator.py` | Contract loading and payload validation logic (new in v2) |
| `terraform/` | Terraform configuration for all pipeline resources |
| `ui/backend/app/main.py` | FastAPI routes including contract CRUD |
| `ui/backend/app/services/terraform_manager.py` | Terraform execution wrapper |
| `ui/backend/app/services/deployment_upserts.py` | DB write helpers for deployments and contracts |
| `ui/backend/schema/control_plane_data_plane.sql` | PostgreSQL schema (canonical DDL) |
| `scripts/bootstrap_streaming_control_plane.sh` | One-time control-plane bootstrap |
| `scripts/zip_streaming_source.sh` | Packages `streaming/src/` into a GCS-uploadable zip |
