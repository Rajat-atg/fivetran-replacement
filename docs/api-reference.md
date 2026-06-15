# API Reference

All endpoints are served by the FastAPI backend (`ui/backend/app/main.py`). Base URL in production is the Cloud Run service URL. Locally: `http://localhost:8000`.

Some sections still retain historical `[NEW]` labels from planning notes. The implemented table below is the source of truth for what exists today in `ui/backend/app/main.py`.

All authenticated endpoints require:
```

## Batch Execution Grouping and Schema Policy

`batch_job` remains owned by one pipeline. Shared Airflow identity is stored in
`batch_dag_group`, keyed by:

```text
(env_id, destination_region, connector_type,
 source_database_if_rdbms, schedule, load_type)
```

Pipeline connection requests may set
`mapping_config.schema_evolution_mode`. Defaults are RDBMS `FIXED`, Sheets
`AUTO_COLUMNS_ONLY`, and Drive `AUTO_OBJECTS_AND_COLUMNS`. Sheets rejects
`AUTO_OBJECTS_AND_COLUMNS`.

Execution region is always the selected destination's `target_region`.
`dataflow_region` in older contracts is a compatibility mirror, not an
independent selection in new flows.
Authorization: Bearer <jwt_token>
```

---

## Implemented Endpoints

This table is the authoritative route inventory for endpoints implemented in `ui/backend/app/main.py`.

For the batch pipeline frontend flow, the preferred save path is now:
- `POST /api/v1/batch/jobs`
- `POST /api/v1/batch/table-configs/columns`

The following endpoints remain implemented for compatibility and admin/internal use, but should be considered unused by the frontend going forward:
- `PUT /api/v1/batch/jobs/{job_id}/tables`
- `POST /api/v1/batch/jobs/{job_id}/finalize`
- `POST /api/v1/batch/table-configs/{table_config_id}/columns`

| Method | Endpoint | Status |
|---|---|:---:|
| `GET` | `/health` | ✅ |
| `POST` | `/api/v1/validate/source/sqs` | ✅ |
| `POST` | `/api/v1/validate/sinks` | ✅ |
| `POST` | `/api/v1/validate/batch/table-config` | ✅ |
| `POST` | `/api/v1/validate/source/db` | ✅ |
| `POST` | `/api/v1/deployments` | ✅ |
| `POST` | `/api/v1/storage/buckets/ensure` | ✅ |
| `GET` | `/api/v1/storage/buckets` | ✅ |
| `POST` | `/api/v1/schema/apply` | ✅ |
| `GET` | `/api/v1/deployments` | ✅ |
| `GET` | `/api/v1/deployments/stats` | ✅ |
| `GET` | `/api/v1/deployments/{deployment_id}` | ✅ |
| `POST` | `/api/v1/deployments/{deployment_id}/rollback` | ✅ |
| `POST` | `/api/v1/deployments/insert` | ✅ |
| `GET` | `/api/v1/batch/connector-types` | ✅ |
| `GET` | `/api/v1/batch/connectors` | ✅ |
| `POST` | `/api/v1/batch/sources/rdbms/connectors` | ✅ |
| `POST` | `/api/v1/batch/sources/google-sheets/connectors` | ✅ |
| `POST` | `/api/v1/batch/sources/google-drive/connectors` | ✅ |
| `GET` | `/api/v1/batch/connections` | ✅ |
| `PUT` | `/api/v1/batch/pipelines/{pipeline_id}/connection` | ✅ |
| `POST` | `/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/validate` | ✅ |
| `POST` | `/api/v1/batch/jump-hosts` | ✅ |
| `POST` | `/api/v1/batch/jump-hosts/bootstrap-managed-network` | ✅ |
| `POST` | `/api/v1/batch/jump-hosts/ensure-managed` | ✅ |
| `GET` | `/api/v1/batch/jump-hosts` | ✅ |
| `GET` | `/api/v1/batch/jump-hosts/options` | ✅ |
| `GET` | `/api/v1/batch/jump-hosts/{jump_host_id}` | ✅ |
| `POST` | `/api/v1/batch/jump-hosts/{jump_host_id}/validate` | ✅ |
| `POST` | `/api/v1/batch/jump-hosts/{jump_host_id}/repair` | ✅ |
| `POST` | `/api/v1/batch/jump-hosts/{jump_host_id}/provision` | ✅ |
| `POST` | `/api/v1/batch/destinations` | ✅ |
| `GET` | `/api/v1/batch/destinations` | ✅ |
| `GET` | `/api/v1/batch/destinations/{destination_id}` | ✅ |
| `POST` | `/api/v1/batch/destinations/{destination_id}/validate` | ✅ |
| `GET` | `/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables` | ✅ |
| `GET` | `/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables/{table}/columns` | ✅ |
| `GET` | `/api/v1/batch/table-configs/{table_config_id}/columns` | ✅ |
| `GET` | `/api/v1/batch/jobs/{job_id}` | ✅ |
| `POST` | `/api/v1/batch/jobs/{job_id}/finalize` | ✅ |
| `PUT` | `/api/v1/batch/jobs/{job_id}/tables` | ✅ |
| `POST` | `/api/v1/batch/jobs` | ✅ |
| `POST` | `/api/v1/batch/columns/parse-ddl` | ✅ |
| `PATCH` | `/api/v1/batch/jobs/{job_id}` | ✅ |
| `PATCH` | `/api/v1/batch/table-configs/{table_config_id}` | ✅ |
| `PATCH` | `/api/v1/batch/column-configs/{table_config_id}` | ✅ |
| `POST` | `/api/v1/batch/dags/generate` | ✅ |
| `POST` | `/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables/conflicts` | ✅ |
| `POST` | `/api/v1/batch/table-configs` | ✅ |
| `POST` | `/api/v1/batch/table-configs/columns` | ✅ |
| `POST` | `/api/v1/batch/table-configs/{table_config_id}/columns` | ✅ |
| `GET` | `/api/v1/pipelines` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}/runs` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}/runs/{run_id}` | ✅ |
| `PATCH` | `/api/v1/pipelines/{pipeline_id}` | ✅ |
| `POST` | `/api/v1/auth/signup` | ✅ |
| `POST` | `/api/v1/auth/login` | ✅ |
| `POST` | `/api/v1/auth/oauth/google` | ✅ |
| `GET` | `/api/v1/auth/okta/login` | ✅ |
| `GET` | `/api/v1/auth/okta/callback` | ✅ |
| `GET` | `/api/v1/users/{user_id}` | ✅ |
| `PATCH` | `/api/v1/users/{user_id}/password` | ✅ |
| `POST` | `/api/v1/cloudrun/stop` | ✅ |
| `PATCH` | `/api/v1/pipelines/{pipeline_id}/schedule` | ✅ |
| `POST` | `/api/v1/pipelines/{pipeline_id}/destroy` | ✅ |
| `POST` | `/api/v1/batch/bq/tables/ensure` | ✅ |
| `GET` | `/api/v1/batch/dags/{job_id}/files` | ✅ |
| `POST` | `/api/v1/batch/dq/bq-sps/deploy` | ✅ |
| `PUT` | `/api/v1/dq/mappings/{mapping_id}` | ✅ |
| `DELETE` | `/api/v1/dq/mappings/{mapping_id}` | ✅ |
| `GET` | `/api/v1/dq/rules` | ✅ |
| `POST` | `/api/v1/dq/mappings` | ✅ |
| `GET` | `/api/v1/dq/mappings` | ✅ |
| `GET` | `/api/v1/dq/mappings/{mapping_id}` | ✅ |
| `GET` | `/api/v1/dq/results` | ✅ |
| `GET` | `/api/v1/dq/runs` | ✅ |
| `POST` | `/api/v1/dq/runs` | ✅ |
| `POST` | `/api/v1/environments` | ✅ |
| `POST` | `/api/v1/environments/ensure-current` | ✅ |
| `POST` | `/api/v1/control-plane/manifests` | ✅ |
| `GET` | `/api/v1/environments` | ✅ |
| `GET` | `/api/v1/platform-config` | ✅ |
| `GET` | `/api/v1/platform-config/{config_key}` | ✅ |
| `POST` | `/api/v1/platform-config` | ✅ |
| `GET` | `/api/v1/dashboard/summary` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}/health` | ✅ |
| `GET` | `/api/v1/dashboard/activity` | ✅ |
| `GET` | `/api/v1/connectors` | ✅ |
| `GET` | `/api/v1/connectors/{connector_id}` | ✅ |
| `PUT` | `/api/v1/connectors/{connector_id}` | ✅ |
| `GET` | `/api/v1/streaming/contracts/catalog` | ✅ |
| `GET` | `/api/v1/streaming/contracts/catalog/{service_name}` | ✅ |
| `GET` | `/api/v1/streaming/pipelines/{pipeline_id}/contract` | ✅ |
| `GET` | `/api/v1/streaming/dashboard` | ✅ |
| `POST` | `/api/v1/streaming/connectors/validate` | ✅ |
| `POST` | `/api/v1/streaming/connectors/{connector_id}/validate` | ✅ |
| `POST` | `/api/v1/streaming/sources` | ✅ |
| `GET` | `/api/v1/streaming/sources` | ✅ |
| `POST` | `/api/v1/streaming/destinations` | ✅ |
| `GET` | `/api/v1/streaming/destinations` | ✅ |
| `POST` | `/api/v1/streaming/sinks` | ✅ |
| `POST` | `/api/v1/streaming/pipeline-sinks` | ✅ |
| `POST` | `/api/v1/streaming/pipelines/{pipeline_id}/dedupe-policy` | ✅ |
| `POST` | `/api/v1/rbac/permissions` | ✅ |
| `GET` | `/api/v1/rbac/capabilities` | ✅ |
| `GET` | `/api/v1/rbac/roles` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}/alerts` | ✅ |
| `PUT` | `/api/v1/pipelines/{pipeline_id}/alerts` | ✅ |
| `GET` | `/api/v1/batch/table-configs/{table_config_id}/cost-estimate` | ✅ |
| `GET` | `/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/erd` | ✅ |
| `POST` | `/api/v1/streaming/contracts/sync` | ✅ |
| `POST` | `/api/v1/pipelines/{pipeline_id}/runs` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}/metrics` | ✅ |
| `GET` | `/api/v1/pipelines/{pipeline_id}/cost` | ✅ |

---

## Planned / Not Yet Implemented Endpoints

These endpoints are retained here as roadmap items from earlier API planning. They are not currently implemented in `ui/backend/app/main.py`.

| Method | Endpoint | Status | Notes |
|---|---|:---:|---|
| `POST` | `/api/v1/pipelines/{pipeline_id}/trigger` | 🔲 | Planned manual pipeline trigger endpoint |
| `GET` | `/api/v1/streaming/contracts?pipeline_id=...` | 🔲 | Planned list/read endpoint for pipeline contract rows |
| `POST` | `/api/v1/streaming/contracts` | 🔲 | Planned create endpoint for streaming contracts |
| `PUT` | `/api/v1/streaming/contracts/{contract_id}` | 🔲 | Planned update endpoint for streaming contracts |

---

## Table of Contents

- [Auth & Users](#auth--users)
- [Pipelines](#pipelines-new)
- [Pipeline Config](#pipeline-config-new) — single PATCH updates any metadata field(s), no redeploy
- [Run Logs & Metrics](#run-logs--metrics-new) — per-run history and performance
- [Alerting & Notifications](#alerting--notifications-new)
- [Deployments](#deployments)
- [Validation](#validation)
- [Storage](#storage)
- [Batch — Connections](#batch--connections-new)
- [Batch — Destinations](#batch--destinations)
- [Batch — Jobs](#batch--jobs-new)
- [Batch — Tables & Columns](#batch--tables--columns-new) — includes `parse-ddl` and `bq/tables/ensure`
- [Batch — DAG Generation](#batch--dag-generation-new)
- [Batch — On-Demand Trigger](#batch--on-demand-trigger-new)
- [Data Quality](#data-quality-new) — rule catalog + column mappings + results
- [DQ Run Log](#dq-run-log-new) — per-job DQ execution log
- [Connectors](#connectors-new)
- [Streaming — Contracts](#streaming--contracts)
- [Streaming — Connectors & Wizard Flow](#streaming--connectors--wizard-flow)
- [Environments](#environments-new)
- [Control Plane Manifests](#control-plane-manifests)
- [Platform Config](#platform-config)
- [RBAC](#rbac)
- [UI Dashboard](#ui-dashboard-new)
- [Cost & Resource Metrics](#cost--resource-metrics-new)
- [Infrastructure](#infrastructure)

---

## Auth & Users

### `POST /api/v1/auth/signup`

**Brief:** Register a new user with email and password.

**Request**
```json
{
  "email": "user@example.com",
  "password": "s3cur3P@ssword",
  "display_name": "Jane Doe"
}
```

**Response** `200 OK`
```json
{
  "token": "<jwt>",
  "token_type": "bearer",
  "expires_in": 86400,
  "user": {
    "user_id": "uuid",
    "login_type": "email",
    "email": "user@example.com",
    "display_name": "Jane Doe",
    "avatar_url": null,
    "is_active": true,
    "last_login_at": null,
    "created_at": "2026-03-19T10:00:00Z",
    "updated_at": "2026-03-19T10:00:00Z"
  }
}
```

**Errors**
- `400` — email already registered, invalid email format, weak password
- `422` — validation error (missing fields)

---

### `POST /api/v1/auth/login`

**Brief:** Log in with email and password.

**Request**
```json
{
  "email": "user@example.com",
  "password": "s3cur3P@ssword"
}
```

**Response** `200 OK` — same as `/auth/signup`

**Errors**
- `401` — invalid credentials
- `404` — no account found for email

---

### `POST /api/v1/auth/oauth/google`

**Brief:** Sign up or log in via Google OAuth. The frontend exchanges the Google ID token for a JWT. Used for both first-time registration and subsequent logins.

**Request**
```json
{
  "email": "user@gmail.com",
  "oauth_id": "google-sub-123456",
  "display_name": "Jane Doe",
  "avatar_url": "https://lh3.googleusercontent.com/..."
}
```

**Response** `200 OK` — same as `/auth/signup`

**Errors**
- `400` — email already registered with a different auth provider (email/password)

---

### `GET /api/v1/auth/okta/login`

**Brief:** Initiate Okta OIDC authorization code flow. Returns the Okta authorization URL and a state token. The frontend redirects the browser to `authorization_url`.

**Query params**
- `redirect_uri` (optional) — override the default redirect URI configured in `OKTA_REDIRECT_URI`

**Response** `200 OK`
```json
{
  "authorization_url": "https://<okta-domain>/oauth2/v1/authorize?client_id=...&state=...&nonce=...&scope=openid+profile+email",
  "state": "<random-state-token>"
}
```

**Errors**
- `500` — Okta env vars (`OKTA_CLIENT_ID`, `OKTA_ISSUER`, `OKTA_REDIRECT_URI`) not configured

---

### `GET /api/v1/auth/okta/callback`

**Brief:** Exchange the Okta authorization code for a platform JWT. Called by the frontend after Okta redirects back with `?code=...&state=...`.

**Query params**
- `code` — authorization code from Okta
- `state` — state token returned by `/auth/okta/login` (CSRF validation)

**Response** `200 OK`
```json
{
  "token": "<platform-jwt>",
  "token_type": "bearer",
  "expires_in": 86400,
  "user": {
    "user_id": "uuid",
    "login_type": "okta",
    "email": "user@company.com",
    "okta_policy_id": "uuid",
    "display_name": "Jane Doe",
    "avatar_url": null
  }
}
```

**Errors**
- `400` — missing `code` or `state`, state mismatch
- `401` — Okta token exchange failed or ID token invalid
- `500` — Okta env vars not configured

---

### `GET /api/v1/users/{user_id}`

**Brief:** Get user profile. Requires authentication.

**Path params**
- `user_id` — UUID of the user

**Response** `200 OK`
```json
{
  "user_id": "uuid",
  "login_type": "google",
  "email": "user@example.com",
  "okta_policy_id": null,
  "display_name": "Jane Doe",
  "avatar_url": "https://...",
  "is_active": true,
  "last_login_at": "2026-03-19T09:00:00Z",
  "created_at": "2026-01-01T00:00:00Z",
  "updated_at": "2026-03-19T09:00:00Z"
}
```

**Errors**
- `401` — not authenticated
- `403` — requesting another user's profile
- `404` — user not found

---

### `PATCH /api/v1/users/{user_id}/password`

**Brief:** Change password for an email/password account. Requires authentication.

**Path params**
- `user_id` — UUID

**Request**
```json
{
  "new_password": "newS3cur3P@ss"
}
```

**Response** `200 OK`
```json
{ "success": true }
```

**Errors**
- `400` — weak password, or account uses Google auth (no password to change)
- `401` — not authenticated

---

## Pipelines [NEW]

### `GET /api/v1/pipelines` **[NEW]**

**Brief:** List all pipelines across streaming and batch. Returns from the shared `pipelines` table joined with type-specific child tables.

**Query params**
- `env_id` *(optional)* — filter by environment
- `pipeline_type` *(optional)* — `streaming` | `batch`
- `state` *(optional)* — `draft` | `active` | `paused` | `deleted`

**Response** `200 OK`
```json
{
  "pipelines": [
    {
      "pipeline_id": "uuid",
      "name": "orders-streaming",
      "pipeline_type": "streaming",
      "state": "active",
      "env_id": "uuid",
      "created_by": "user@example.com",
      "created_at": "2026-01-01T00:00:00Z",
      "last_run_at": "2026-03-19T08:00:00Z",
      "last_run_status": "SUCCESS",
      "schedule": "*/5 * * * *"
    }
  ],
  "total": 1
}
```

---

### `GET /api/v1/pipelines/{pipeline_id}` **[NEW]**

**Brief:** Get full pipeline detail including config, recent run log entries, and deployment history.

**Path params**
- `pipeline_id` — UUID

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "name": "orders-streaming",
  "pipeline_type": "streaming",
  "state": "active",
  "config": { },
  "run_log": [
    {
      "run_id": "uuid",
      "status": "SUCCESS",
      "started_at": "2026-03-19T08:00:00Z",
      "ended_at": "2026-03-19T08:01:30Z",
      "messages_processed": 1200
    }
  ],
  "deployments": [
    {
      "deployment_id": "uuid",
      "status": "SUCCEEDED",
      "config_version": 1,
      "triggered_by": "user@example.com",
      "created_at": "2026-01-01T00:00:00Z"
    }
  ]
}
```

**Errors**
- `404` — pipeline not found

---

### `POST /api/v1/pipelines/{pipeline_id}/trigger` [NEW]

**Brief:** Manually trigger a pipeline run immediately outside its regular schedule and return a `run_id` for tracking.

**Path params**
- `pipeline_id` — UUID of the pipeline (streaming or batch)

**Request**
```json
{
  "trigger_reason": "manual_test",
  "triggered_by": "user@example.com",
  "parameters": {
    "override_watermark": "202603230000",
    "force_full_load": false
  }
}
```

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "run_id": "uuid",
  "pipeline_type": "batch",
  "dag_id": "batch_incremental_daily_0200_001",
  "trigger_type": "manual",
  "triggered_by": "user@example.com",
  "triggered_at": "2026-03-23T14:45:00Z",
  "status": "queued",
  "airflow_dag_run_id": "manual__2026-03-23T14:45:00+00:00",
  "tracking_url": "https://composer-airflow-ui.com/dags/batch_incremental_daily_0200_001/runs/manual__2026-03-23T14:45:00+00:00"
}
```

**Errors**
- `404` — pipeline not found
- `409` — pipeline is currently paused or deleted
- `422` — pipeline has no associated scheduler job or DAG
- `500` — failed to trigger pipeline (Airflow API error)
- `503` — Cloud Composer environment unavailable

---

### `PATCH /api/v1/pipelines/{pipeline_id}/schedule` [NEW]

**Brief:** Pause or resume the Cloud Scheduler job for a pipeline.

**Path params**
- `pipeline_id` — UUID

**Request**
```json
{
  "paused": true
}
```

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "paused": true,
  "scheduler_job_name": "streaming-poller-job"
}
```

**Errors**
- `404` — pipeline not found
- `422` — pipeline has no associated scheduler job

---

### `PATCH /api/v1/pipelines/{pipeline_id}/runtime` [NEW]

**Brief:** Stop or restart a streaming pipeline runtime. `stop` pauses the Cloud Scheduler job and sets the runtime control flag so the streaming Cloud Function exits without publishing to the relay Pub/Sub topic. `restart` clears the stop flag and resumes the scheduler.

**Path params**
- `pipeline_id` — UUID

**Request**
```json
{
  "action": "stop",
  "triggered_by": "user@example.com"
}
```

Allowed `action` values:
- `stop`
- `restart`

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "action": "stop",
  "runtime_control_action": "stopped",
  "pipeline_state": "paused",
  "scheduler_paused": true,
  "scheduler_job_name": "streaming-poller-job",
  "function_name": "streaming-event-streaming-platform-fn-abc123",
  "runtime_mode": "dataflow",
  "dataflow_job_id": "2026-04-28_12_34_56-123456789"
}
```

**Operational notes**
- This endpoint controls the relay Cloud Function and scheduler, not the Dataflow job itself.
- For Dataflow mode, stopping the relay means the Dataflow job may continue running but receives no new messages from this pipeline relay topic.
- Existing in-flight Cloud Function invocations check the runtime control flag during the polling loop and shut down cleanly.

**Errors**
- `404` — streaming pipeline or scheduler job not found
- `409` — pipeline is deleted
- `422` — pipeline has no runtime metadata row or no associated scheduler job

---

### `POST /api/v1/pipelines/{pipeline_id}/destroy` [NEW]

**Brief:** Destroy all infrastructure for a pipeline and mark it as deleted. Runs `terraform destroy` scoped to the pipeline's last deployment tfvars.

**Path params**
- `pipeline_id` — UUID

**Request**
```json
{
  "delete_secrets": false
}
```

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "state": "deleted",
  "deployment_id": "uuid"
}
```

**Errors**
- `404` — pipeline not found
- `409` — pipeline already deleted or destroy in progress

---

## Deployments

### `POST /api/v1/deployments`

**Brief:** Create and trigger a new streaming pipeline deployment. Async — returns immediately with `PENDING` status. Background task runs Terraform.

**Request** (`DeploymentRequest`)
```json
{
  "deployment_id": "uuid",
  "project_id": "my-gcp-project",
  "region": "asia-south1",
  "location": "asia-south1",
  "aws_region": "us-east-1",
  "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/my-queue",
  "runtime_mode": "cloud_function",
  "pubsub_topic_name": "my-topic",
  "bq_project_id": "my-gcp-project",
  "bq_dataset_id": "analytics",
  "bq_table_id": "events",
  "scheduler_cron": "*/5 * * * *",
  "scheduler_timezone": "UTC",
  "scheduler_job_name": "streaming-poller-job",
  "contract_id": "uuid",
  "dedupe_policy": {
    "event_id_path": "$.event_id",
    "dedupe_id_path": ["$.order_id"],
    "event_time_path": "$.event_time",
    "dedupe_window_seconds": 3600,
    "generate_event_id": true,
    "event_id_strategy": "sha256"
  },
  "created_by": "user@example.com"
}
```

> The standard end-user UI flow should collect `aws_region`, `aws_sqs_queue_url`, and `runtime_mode`. Source auth should default to OIDC-based role assumption.
>
> `aws_oidc_role_arn` and `streaming_dataflow_flex_template_gcs_path` are intended to be platform-managed values resolved by the backend from `platform_config`.
>
> Sink constraints:
> - `runtime_mode=cloud_function` allows Pub/Sub and/or BigQuery sinks
> - `runtime_mode=dataflow` requires BigQuery and rejects Pub/Sub as a user sink
>
> `contract_id` links a previously selected contract to `pipelines.contract_id` and `streaming_pipelines.data_contract_id`. The standard UI flow should not create or update `streaming_data_contracts`.
>
> Static AWS access key fields remain available as a backward-compatible path but are not the preferred UI path.

**Response** `200 OK` (`DeploymentStatus`)
```json
{
  "deployment_id": "uuid",
  "status": "PENDING",
  "stage": "initialising",
  "details": {}
}
```

---

### `GET /api/v1/deployments`

**Brief:** List all deployment records.

**Query params**
- `project_id` *(optional)* — filter by GCP project

**Response** `200 OK`
```json
{
  "deployments": [
    {
      "deployment_id": "uuid",
      "status": "SUCCEEDED",
      "stage": "terraform_apply",
      "created_at": "2026-03-19T10:00:00Z"
    }
  ]
}
```

---

### `GET /api/v1/deployments/stats`

**Brief:** Retrieve aggregate deployment statistics for the summary dashboard widget. Returns counts grouped by status so the user can see the overall health of all deployments at a glance, without digging into individual pipeline details.

**Response** `200 OK`
```json
{
  "total": 45,
  "running": 2,
  "succeeded": 38,
  "failed": 5,
  "rolled_back": 3,
  "last_deployment_at": "2026-03-23T14:30:00Z",
  "success_rate": 84.4
}
```

**Errors**
- `500` — internal server error while querying deployment records

---

### `GET /api/v1/deployments/{deployment_id}`

**Brief:** Get current status of a specific deployment. Polled by the frontend every 3 seconds during active deploys.

**Path params**
- `deployment_id` — UUID or string ID

**Response** `200 OK` (`DeploymentStatus`)
```json
{
  "deployment_id": "uuid",
  "status": "RUNNING",
  "stage": "terraform_apply",
  "details": {
    "current_step": "Creating Cloud Function",
    "terraform_outputs": {}
  }
}
```

Status values: `PENDING` | `RUNNING` | `SUCCEEDED` | `FAILED` | `ROLLED_BACK`

---

### `POST /api/v1/deployments/{deployment_id}/redeploy`

**Brief:** Re-run a streaming deployment from its saved deployment request snapshot. Allowed for deployments in `FAILED` or `SUCCEEDED` status.

Redeploy uses the same `deployment_id` and saved `pipeline_id`, so Terraform selects the same pipeline-scoped workspace and reconciles the existing scheduler job, relay Pub/Sub topic/subscription, and Dataflow job resources instead of creating a separate pipeline copy.

**Path params**
- `deployment_id`

**Response** `200 OK` (`DeploymentStatus`)
```json
{
  "deployment_id": "uuid",
  "status": "RUNNING",
  "stage": "QUEUED",
  "details": {}
}
```

---

### `POST /api/v1/deployments/{deployment_id}/rollback`

**Brief:** Roll back a deployment by running `terraform destroy` scoped to its tfvars file.

**Path params**
- `deployment_id`

**Request** *(optional)*
```json
{
  "delete_secrets": false,
  "delete_sql_secret": false
}
```

**Response** `200 OK` (`DeploymentStatus`)
```json
{
  "deployment_id": "uuid",
  "status": "ROLLED_BACK",
  "stage": "terraform_destroy",
  "details": {}
}
```

---

### `POST /api/v1/deployments/insert`

**Brief:** Persist a completed deployment record with Terraform outputs. Called by the background task after `terraform apply` finishes.

**Request** (`DeploymentInsertRequest`)
```json
{
  "pipeline_id": "uuid",
  "config_version": 1,
  "desired_spec_snapshot": { },
  "status": "SUCCEEDED",
  "triggered_by": "user@example.com"
}
```

**Response** `200 OK`
```json
{ "deployment_id": "uuid", "status": "SUCCEEDED" }
```

---

## Validation

### `POST /api/v1/validate/source/sqs`

**Brief:** Validate AWS SQS connectivity and queue accessibility.

**Request** (`SourceValidationRequest`) — OIDC auth
```json
{
  "auth_method": "oidc",
  "aws_region": "us-east-1",
  "sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/my-queue",
  "aws_oidc_role_arn": "arn:aws:iam::123456789012:role/gcp-sqs-role"
}
```

**Request** (`SourceValidationRequest`) — access key auth
```json
{
  "auth_method": "access_key",
  "aws_region": "us-east-1",
  "sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/my-queue",
  "aws_access_key_id": "AKIA...",
  "aws_secret_access_key": "secret...",
  "gcp_project_id": "my-gcp-project"
}
```

> The intended UI path is OIDC auth. Access-key and Secret Manager based auth remain a backward-compatible path.

**Response** `200 OK`
```json
{
  "valid": true,
  "queue_arn": "arn:aws:sqs:us-east-1:123:my-queue",
  "message": "SQS queue reachable and IAM permissions confirmed"
}
```

**Errors**
- `400` — invalid credentials / queue not found / insufficient IAM permissions

---

### `POST /api/v1/validate/sinks`

**Brief:** Validate GCP sink accessibility (Pub/Sub topic and/or BigQuery table).

**Request** (`SinkValidationRequest`)
```json
{
  "pubsub": {
    "gcp_project_id": "my-gcp-project",
    "topic_id": "my-topic"
  },
  "bigquery": {
    "bq_project_id": "my-gcp-project",
    "dataset_id": "analytics",
    "table_id": "events",
    "location": "asia-south1"
  }
}
```

**Response** `200 OK`
```json
{
  "valid": true,
  "pubsub_ok": true,
  "bigquery_ok": true,
  "message": "All sinks reachable"
}
```

---

### `POST /api/v1/validate/source/db`

**Brief:** Validate a source database connection before saving it as a `batch_connection`. For **postgres** — opens a real psycopg2 connection and runs `SELECT version()`. For **mysql / mssql** — confirms TCP reachability (full auth requires the Dataflow JDBC driver at runtime).

Related UI help:
- [batch-connection-modes.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-connection-modes.md)
- [batch-jump-host-setup.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-jump-host-setup.md)

Requires authentication.

**Request** (`DbSourceValidationRequest`)

| Field | Type | Required | Description |
|---|---|---|---|
| `env_id` | UUID string | Yes | Environment this connection belongs to |
| `name` | string | Yes | Human-readable label, unique per environment |
| `db_type` | string | Yes | `mysql` \| `postgres` \| `mssql` |
| `jdbc_url` | string | Yes | Full JDBC connection string, e.g. `jdbc:mysql://host:3306/mydb` |
| `username` | string | No | Plaintext DB username |
| `secret_ref` | string | No | Secret Manager secret ID containing the password, e.g. `rds-prod-password` |
| `gcp_project_id` | string | No | GCP project for Secret Manager lookup — falls back to `BACKEND_GCP_PROJECT_ID` env var |
| `connection_mode` | string | No | `ssh_tunnel` or `direct`; defaults to `ssh_tunnel` |
| `jump_bastion_id` | UUID string | No | Optional advanced override for a pre-created catalog jump host; the standard UI does not send this field |
| `tunnel_target_host_override` | string | No | Override remote DB host reached through the SSH tunnel |
| `tunnel_target_port_override` | integer | No | Override remote DB port reached through the SSH tunnel |
| `tunnel_connect_timeout_sec` | integer | No | SSH connect timeout; defaults to `15` |
| `tunnel_keepalive_sec` | integer | No | SSH keepalive interval; defaults to `30` |

At least one of `username` / `secret_ref` should be provided.

```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "name": "prod-orders-rds",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "username": "pipeline_user",
  "secret_ref": "rds-prod-password",
  "connection_mode": "ssh_tunnel"
}
```

**Response** `200 OK`

```json
{
  "ok": true,
  "valid": true,
  "server_version": "8.0.33",
  "accessible_schemas": ["orders_db", "information_schema"]
}
```

> `server_version` and `accessible_schemas` are populated for `postgres` only. For `mysql` / `mssql` they are `null` / `[]` — only TCP reachability is confirmed.

For `ssh_tunnel`, the backend validates bastion reachability, SSH authentication, and DB connectivity through the tunnel. In the standard product flow, shared managed-bastion network defaults are bootstrapped by `scripts/bootstrap_streaming_control_plane.sh`, and the backend then creates or reuses one managed bastion per DB automatically; `jump_bastion_id` is only an advanced override.

**Errors**
- `400` — host unreachable, auth failure, invalid JDBC URL, or Secret Manager error
- `401` — missing or invalid JWT

---

### `POST /api/v1/validate/batch/table-config` [NEW]

**Brief:** Validate the column configuration for a batch table before saving.

**Request**
```json
{
  "load_type": "INCREMENTAL",
  "scd_type": "SCD1",
  "merge_key": "order_id",
  "incremental_column": null,
  "filter_condition": "updated_at >= CURRENT_TIMESTAMP - INTERVAL '7 days'",
  "columns": [
    {
      "column_name": "order_id",
      "target_data_type": "INT64",
      "is_primary_key": true,
      "is_incremental_col": false
    },
    {
      "column_name": "updated_at",
      "target_data_type": "STRING",
      "is_primary_key": false,
      "is_incremental_col": true
    }
  ]
}
```

For `load_type=INCREMENTAL`, `incremental_column` is optional when `filter_condition` is present. This supports filter-driven incremental windows such as `updated_at >= CURRENT_TIMESTAMP - INTERVAL '7 days'`.

The table filter builder may persist relative date predicates in `filter_condition`. Examples:
- `updated_at >= CURRENT_TIMESTAMP - INTERVAL '7 days'`
- `business_date >= CURRENT_DATE - INTERVAL '1 month'`
- `updated_at < CURRENT_TIMESTAMP - INTERVAL '24 hours'`

**Response** `200 OK`
```json
{
  "valid": true,
  "errors": []
}
```

**Error response** `200 OK` *(errors surfaced in body, not as HTTP error, so the form can display them inline)*
```json
{
  "valid": false,
  "errors": [
    { "field": "incremental_column", "message": "Column 'updated_at' not marked as is_incremental_col=true" },
    { "field": "merge_key", "message": "Column 'order_id' not found in columns list" }
  ]
}
```

---

## Storage

### `POST /api/v1/storage/buckets/ensure`

**Brief:** Create a GCS bucket if it does not already exist. Used to provision the Cloud Function source zip bucket before deployment.

**Request** (`EnsureBucketRequest`)
```json
{
  "project_id": "my-gcp-project",
  "location": "asia-south1",
  "bucket_name": "my-streaming-source-bucket",
  "prefix": "streaming-source"
}
```

> If `bucket_name` is omitted, one is generated from `prefix` + project suffix.

**Response** `200 OK`
```json
{
  "bucket_name": "my-streaming-source-bucket",
  "created": true,
  "location": "asia-south1"
}
```

---

### `GET /api/v1/storage/buckets`

**Brief:** List GCS buckets in a project (optionally filtered by prefix).

**Query params**
- `project_id` *(required)*
- `prefix` *(optional)*

**Response** `200 OK`
```json
{
  "buckets": ["my-streaming-source-bucket", "my-dataflow-temp"]
}
```

---

## Batch — Connections

Batch source definitions are reusable connectors. A `batch_connection` is a
pipeline-owned connector-to-destination binding and is created by the batch job
session flow or `PUT /api/v1/batch/pipelines/{pipeline_id}/connection`.

Generic catalog endpoints:

- `GET /api/v1/batch/connector-types`
- `GET /api/v1/batch/connectors?env_id={env_id}`
- `GET /api/v1/batch/connectors/{batch_connector_id}`
- `DELETE /api/v1/batch/connectors/{batch_connector_id}`
- `GET /api/v1/batch/connections?env_id={env_id}`

`GET /api/v1/batch/connectors/{batch_connector_id}` returns the generic
connector fields plus the fields from the connector's subtype. For example, an
RDBMS connector includes `db_type`, `jdbc_url`, username, and network/tunnel
settings; a Sheets connector includes `spreadsheet_id`; and a Drive connector
includes `folder_id`.

Source-specific creation endpoints:

- `POST /api/v1/batch/sources/rdbms/connectors`
- `POST /api/v1/batch/sources/google-sheets/connectors`
- `POST /api/v1/batch/sources/google-drive/connectors`

### `POST /api/v1/batch/sources/rdbms/connectors`

**Brief:** Create or update a reusable RDBMS connector in the control-plane DB.
Creation omits `batch_connector_id`. Updates must provide the existing
`batch_connector_id`, which is verified in the supplied environment. Names
remain unique within an environment, but names do not determine update
identity. Creating with an existing name, or renaming to another connector's
name, returns `409 Conflict`.

Related UI help:
- [batch-connection-modes.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-connection-modes.md)
- [batch-ui-ssh-direct-changes.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-ui-ssh-direct-changes.md)

**Request**
```json
{
  "batch_connector_id": "uuid-or-null-for-create",
  "env_id": "uuid",
  "name": "prod-orders-rds",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "username": "pipeline_user",
  "credential_ref": "projects/my-project/secrets/rds-creds/versions/latest",
  "connection_mode": "ssh_tunnel"
}
```

### Google Sheets and Drive connector identity

`POST /api/v1/batch/sources/google-sheets/connectors` creates or updates a
connector by matching within the environment on either connector `name` or the
normalized spreadsheet ID extracted from `spreadsheet_id`.

`POST /api/v1/batch/sources/google-drive/connectors` does the same using
connector `name` or the normalized folder ID extracted from `folder_id`.

Raw IDs and full Google URLs are accepted. If the supplied name and URL resolve
to two different existing connectors, the API returns `409 Conflict` rather
than merging them.

**Response** `200 OK`
```json
{
  "batch_connector_id": "uuid",
  "env_id": "uuid",
  "name": "prod-orders-rds",
  "batch_connector_type": "rdbms",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "credential_ref": "projects/my-project/secrets/rds-creds/versions/latest",
  "connection_mode": "ssh_tunnel",
  "jump_bastion_id": "uuid",
  "validation_status": "not_validated",
  "status": "active",
  "created_at": "2026-03-19T10:00:00Z",
  "updated_at": "2026-03-19T10:00:00Z"
}
```

Important rules:
- `connection_mode` defaults to `ssh_tunnel`.
- `direct` is supported but intended for approved exception cases.
- In the standard UI flow, the form sends only `connection_mode`.
- When `connection_mode=ssh_tunnel`, the backend creates or reuses one managed bastion per DB in the environment.
- Shared bastion network defaults such as `batch_jump_host_vpc_id`, `batch_jump_host_subnet_id`, and `batch_jump_host_security_group_id` are normally provisioned during bootstrap and synced into `platform_config` from the control-plane manifest.
- `jump_bastion_id` remains available only as an advanced override.

---

### `PUT /api/v1/batch/pipelines/{pipeline_id}/connection`

**Brief:** Bind one reusable source connector and one destination to a batch pipeline.

**Request**
```json
{
  "batch_connector_id": "uuid",
  "destination_id": "uuid",
  "mapping_config": {}
}
```

**Response** `200 OK`
```json
{
  "connection_id": "uuid",
  "pipeline_id": "uuid",
  "batch_connector_id": "uuid",
  "destination_id": "uuid",
  "status": "active",
  "mapping_config": {}
}
```

---

### `GET /api/v1/batch/connections`

**Brief:** List saved batch source connections for an environment. The response includes connectivity mode and bastion summary fields used by the UI.

**Query params**
- `env_id` *(required)* — UUID

**Response** `200 OK`
```json
{
  "connections": [
    {
      "connection_id": "uuid",
      "env_id": "uuid",
      "name": "orders-rds",
      "db_type": "postgres",
      "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
      "connection_mode": "ssh_tunnel",
      "jump_bastion_id": "uuid",
      "jump_host_summary": {
        "jump_host_id": "uuid",
        "name": "orders-bastion",
        "host": "13.10.10.10",
        "usage_connection_count": 4
      },
      "status": "active",
      "is_validated": true
    }
  ],
  "total": 1
}
```

---

### `POST /api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/validate`

**Brief:** Revalidate a saved batch source connection using its persisted mode-specific configuration.

**Response** `200 OK`
```json
{
  "connection_id": "uuid",
  "valid": true,
  "connection_mode": "ssh_tunnel",
  "server_version": "PostgreSQL 16.4"
}
```

For `ssh_tunnel`, failures distinguish bastion reachability, SSH auth, and DB reachability through the tunnel.

---

## Batch — Jump Hosts

Related UI help:
- [batch-jump-host-setup.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-jump-host-setup.md)
- [OIDC-user-setup-guide.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/OIDC-user-setup-guide.md)

These APIs remain available for operational and support workflows. The standard batch connection UI does not need to call them directly for `ssh_tunnel`; the backend manages bastion creation and reuse automatically during connection validation and save.

### `POST /api/v1/batch/jump-hosts`

**Brief:** Create a jump-host catalog row. The row can later be validated, repaired, or provisioned.

Intended for admin-only UI.

### `POST /api/v1/batch/jump-hosts/bootstrap-managed-network`

**Brief:** Create or reuse the shared AWS subnet and security group defaults used by managed batch bastions, and persist those defaults into `platform_config`.

**Status:** Supported admin API, but the recommended path is to run this setup through `scripts/bootstrap_streaming_control_plane.sh` so the values also land in the control-plane manifest.

**Request**
```json
{
  "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
  "network_region": "ap-south-1",
  "control_plane_role_arn": "arn:aws:iam::123456789012:role/extfr-batch-bastion-control-plane",
  "vpc_id": "vpc-0123456789abcdef0",
  "allowed_ssh_cidrs": ["10.0.0.0/24"],
  "min_available_ip_count": 16,
  "persist_as_defaults": true
}
```

**Response** `200 OK`
```json
{
  "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
  "network_provider": "aws",
  "network_region": "ap-south-1",
  "control_plane_role_arn": "arn:aws:iam::123456789012:role/extfr-batch-bastion-control-plane",
  "vpc_id": "vpc-0123456789abcdef0",
  "subnet_id": "subnet-0123456789abcdef0",
  "subnet_cidr": "10.0.10.0/27",
  "subnet_name": "extfr-batch-bastion-dev-public",
  "security_group_id": "sg-0123456789abcdef0",
  "security_group_name": "extfr-batch-bastion-dev-sg",
  "allowed_ssh_cidrs": ["10.0.0.0/24"],
  "available_ip_address_count": 27,
  "igw_id": "igw-0123456789abcdef0",
  "created_subnet": true,
  "created_security_group": true,
  "persisted_config_keys": [
    "batch_jump_host_control_plane_role_arn",
    "batch_jump_host_network_provider",
    "batch_jump_host_network_region",
    "batch_jump_host_security_group_id",
    "batch_jump_host_subnet_id",
    "batch_jump_host_vpc_id"
  ]
}
```

**Behavior notes**
- Validates that the subnet belongs to the supplied VPC.
- Ensures the subnet is public and has a default route to an internet gateway.
- Rejects subnets that do not have at least `min_available_ip_count` free IP addresses.
- Creates or reuses a bastion security group and adds SSH ingress for the supplied CIDRs.

### `POST /api/v1/batch/jump-hosts/ensure-managed`

**Brief:** Create or reuse the managed bastion catalog row for a DB connection and trigger provisioning when needed.

**Status:** Runtime backend flow. This is what the product uses after the shared network defaults already exist.

**Request**
```json
{
  "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
  "username": "dbadmin",
  "secret_ref": "batch-rds-db-password",
  "connection_mode": "ssh_tunnel"
}
```

**Behavior notes**
- Only valid for `connection_mode=ssh_tunnel`.
- Rejects requests that try to mix managed bastion flow with custom `jump_host` or `jump_user`.
- Resolves `batch_jump_host_*` defaults from runtime config, then `platform_config`, then environment variables.
- Expects shared network defaults such as `batch_jump_host_vpc_id`, `batch_jump_host_subnet_id`, and `batch_jump_host_security_group_id` to already exist, usually from bootstrap.
- Returns the standard jump-host response model.

### `GET /api/v1/batch/jump-hosts`

**Brief:** List jump hosts with usage information, including connection names and DB targets reached through them.

**Query params**
- `env_id` *(required)* — UUID
- `network_provider` *(optional)* — compatibility hint for recommendation
- `network_region` *(optional)* — compatibility hint for recommendation
- `network_account_id` *(optional)* — compatibility hint for recommendation

**Response** `200 OK`
```json
{
  "jump_hosts": [
    {
      "jump_host_id": "uuid",
      "name": "orders-bastion",
      "network_provider": "aws",
      "network_region": "ap-south-1",
      "network_account_id": "123456789012",
      "host": "13.10.10.10",
      "port": 22,
      "username": "ec2-user",
      "status": "active",
      "health_status": "healthy",
      "usage_connection_count": 2,
      "usage_connection_names": ["orders-rds", "inventory-rds"],
      "usage_databases": ["orders.internal/orders_db"],
      "compatible": true,
      "recommendation_reason": "active, healthy, lower usage (2 connections)",
      "recommended": true,
      "created_at": "2026-04-23T09:00:00Z",
      "updated_at": "2026-04-23T10:00:00Z",
      "created": false
    }
  ],
  "recommended_jump_host_id": "uuid",
  "total": 1
}
```

### `GET /api/v1/batch/jump-hosts/options`

**Brief:** Lightweight jump-host list for operational tooling. Includes usage hints, recommendation metadata, and the best bastion ID for preselection.

**Query params**
- `env_id` *(required)* — UUID
- `network_provider` *(optional)* — compatibility hint for recommendation
- `network_region` *(optional)* — compatibility hint for recommendation
- `network_account_id` *(optional)* — compatibility hint for recommendation

**Recommendation semantics**
- `recommended_jump_host_id` is the best current candidate in the returned list.
- Each item also carries:
  - `compatible`
  - `recommended`
  - `recommendation_reason`
- Current ranking favors:
  - `status=active`
  - `health_status=healthy`
  - lower `usage_connection_count`
  - compatibility matches when optional filters are supplied

This endpoint is not required by the standard source-connection form, because the backend now manages bastion creation and reuse automatically for `ssh_tunnel`.

### `GET /api/v1/batch/jump-hosts/{jump_host_id}`

**Brief:** Return a full jump-host record plus derived usage reporting.

### `POST /api/v1/batch/jump-hosts/{jump_host_id}/validate`

**Brief:** Validate SSH reachability for the jump host. Optionally validates DB reachability when a target is supplied.

Intended for admin-only UI.

### `POST /api/v1/batch/jump-hosts/{jump_host_id}/repair`

**Brief:** Execute explicit repair logic for jump-host networking, including route and security-group diagnostics.

Intended for admin-only UI.

### `POST /api/v1/batch/jump-hosts/{jump_host_id}/provision`

**Brief:** Execute explicit AWS-side jump-host provisioning logic using the configured OIDC-assumed AWS role.

Intended for admin-only UI.

This is the API admins use to create the EC2 instance for the bastion service. The saved jump-host `name` is treated as the logical name and is incorporated into the EC2 `Name` tag using:

- `extfr-batch-bastion-<env>-<logical-name>`
- `<env>` resolves to `dev`, `stage`, or `prod`
- required tags include `ManagedBy=ext-fr-event-streaming` and `ResourceType=batch-bastion`

Example jump-host detail response:
```json
{
  "jump_host_id": "uuid",
  "name": "orders-bastion",
  "network_provider": "aws",
  "network_region": "ap-south-1",
  "network_account_id": "123456789012",
  "host": "13.10.10.10",
  "port": 22,
  "username": "ec2-user",
  "status": "active",
  "health_status": "healthy",
  "usage_connection_count": 4,
  "usage_connection_names": ["orders-rds", "inventory-rds"],
  "usage_databases": ["orders.internal/orders_db", "inventory.internal/inventory_db"],
  "compatible": true,
  "recommendation_reason": "active, healthy, lower usage (4 connections)",
  "recommended": false
}
```

---

### `GET /api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables`

**Brief:** List all base tables in the source RDS schema. The response also marks which tables are already actively configured in any batch job. Pass `job_id` to additionally identify which ones are already selected in the current job.

**Path params**
- `connection_id` — UUID

**Query params**
- `job_id` *(optional)* — current batch job being edited; when provided, `selected_in_job=true` marks tables already in this job

**Response** `200 OK`
```json
{
  "connection_id": "uuid",
  "tables": [
    {
      "schema": "orders_db",
      "table_name": "orders",
      "row_count": 150000,
      "selected": true,
      "selected_in_job": false,
      "existing_job_id": "uuid",
      "existing_table_config_id": "uuid",
      "existing_schedule": "0 2 * * *",
      "existing_load_type": "INCREMENTAL"
    },
    {
      "schema": "orders_db",
      "table_name": "customers",
      "row_count": 20000,
      "selected": true,
      "selected_in_job": true,
      "existing_job_id": "uuid-current-job",
      "existing_table_config_id": "uuid",
      "existing_schedule": "0 6 * * *",
      "existing_load_type": "FULL_LOAD"
    }
  ]
}
```

---

### `POST /api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables/conflicts`

**Brief:** Check whether any of the selected tables are already actively configured in another batch job.

The table-list endpoint already returns selection and ownership metadata, so clients can usually skip this call.

**Path params**
- `batch_connector_id` — reusable RDBMS connector UUID

**Request**
```json
{
  "tables": [
    { "source_schema": "orders_db", "source_table": "orders" },
    { "source_schema": "orders_db", "source_table": "customers" }
  ]
}
```

**Response** `200 OK`
```json
{
  "conflicts": [
    {
      "source_schema": "orders_db",
      "source_table": "orders",
      "existing_job_id": "uuid",
      "existing_dag_id_prefix": "batch_incremental_daily_0200",
      "existing_schedule": "0 2 * * *"
    }
  ]
}
```

> Empty `conflicts` array means no conflicts detected.

---

### `GET /api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables/{table}/columns`

**Brief:** Discover columns for a specific source table. Queries `INFORMATION_SCHEMA.COLUMNS` on the RDS instance and maps types via `batch_type_map`.

**Path params**
- `connection_id` — UUID
- `table` — table name

**Query params**
- `schema` *(required)* — source schema/database name

**Response** `200 OK`
```json
{
  "connection_id": "uuid",
  "source_schema": "orders_db",
  "source_table": "orders",
  "columns": [
    {
      "column_name": "order_id",
      "source_type": "INT",
      "target_data_type": "INT64",
      "is_primary_key": true,
      "is_nullable": false,
      "source_cast_expr": null,
      "column_order": 1
    },
    {
      "column_name": "updated_at",
      "source_type": "DATETIME",
      "target_data_type": "STRING",
      "is_primary_key": false,
      "is_nullable": false,
      "source_cast_expr": "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')",
      "column_order": 5
    }
  ]
}
```

---

## Batch — Destinations

### `POST /api/v1/batch/destinations`

**Brief:** Create a reusable BigQuery destination for an environment.

BigQuery destinations store the project, dataset region, and default schema-mapping mode. They do not own a single target dataset. The frontend resolves per-source-schema target datasets during table selection and sends those values on each table entry in `POST /api/v1/batch/jobs`.

**Request**
```json
{
  "env_id": "uuid",
  "name": "prod-bigquery",
  "destination_type": "BigQuery",
  "target_project": "my-gcp-project",
  "target_region": "asia-south1",
  "use_source_schema_names": true,
  "target_config": {
    "use_source_schema_names": true
  },
  "created_by": "ui"
}
```

When `use_source_schema_names=true`, source schema `orders_db` maps to target dataset `orders_db` and staging dataset `orders_db_stg`. When it is `false`, the `/tables` UI collects a custom target dataset per source schema; staging is still derived as `<target_dataset>_stg`.

**Response**
```json
{
  "destination_id": "uuid",
  "env_id": "uuid",
  "name": "prod-bigquery",
  "destination_type": "BigQuery",
  "target_project": "my-gcp-project",
  "target_region": "asia-south1",
  "use_source_schema_names": true,
  "target_dataset": null,
  "target_staging_dataset": null,
  "target_config": {
    "use_source_schema_names": true
  },
  "is_validated": false,
  "status": "active",
  "created_at": "2026-04-27T10:00:00Z",
  "already_exists": false
}
```

### `GET /api/v1/batch/destinations`

**Brief:** List active destinations for an environment.

### `GET /api/v1/batch/destinations/{destination_id}`

**Brief:** Fetch one destination by id.

### `POST /api/v1/batch/destinations/{destination_id}/validate`

**Brief:** Validate BigQuery project access and mark the destination as usable.

---

## Batch — Jobs [NEW]

### `GET /api/v1/batch/jobs/{job_id}` **[NEW]**

**Brief:** Look up a batch job by its deterministic UUID-v5. Used to check whether a job group already exists before creating a new one.

**Path params**
- `job_id` — the pipeline UUID; shared execution identity is stored in
  `batch_dag_group`

**Response** `200 OK`
```json
{
  "exists": true,
  "job": {
    "job_id": "uuid",
    "connection_name": "prod-orders-rds",
    "derived_dag_id_prefix": "batch_prod_orders_rds_ab12cd34",
    "load_type": "INCREMENTAL",
    "schedule": "0 2 * * *",
    "service_account": "batch-sa@project.iam.gserviceaccount.com",
    "dataflow_region": "us-central1",
    "table_count": 32,
    "active": true
  }
}
```

**Response when not found**
```json
{ "exists": false, "job": null }
```

---

### `POST /api/v1/batch/jobs`

**Brief:** Accept multiple table entries, preserve pipeline-owned jobs, and
reconcile table configs into shared DAG groups keyed by environment,
destination region, connector type, RDBMS database, schedule, and load type.

This is the primary frontend save API for batch job/table selection. It replaces the older create-job, sync-tables, and finalize sequence.

This API only reconciles jobs and table assignments. It does not persist `batch_column_config` rows. Send columns separately through `POST /api/v1/batch/table-configs/columns`.

**Session sync request**
```json
{
  "tables": [
    {
      "env_id": "uuid",
      "connection_name": "prod-orders-rds",
      "source_schema": "public",
      "source_table": "orders",
      "load_type": "INCREMENTAL",
      "schedule": "0 14 * * *",
      "selected": true,
      "target_project": "proj",
      "target_dataset": "public",
      "target_table": "orders",
      "target_staging_dataset": "public_stg",
      "expected_data_size": "large"
    },
    {
      "env_id": "uuid",
      "connection_name": "prod-orders-rds",
      "source_schema": "billing",
      "source_table": "invoices",
      "load_type": "INCREMENTAL",
      "schedule": "0 14 * * *",
      "selected": true,
      "target_project": "proj",
      "target_dataset": "finance_raw",
      "target_table": "invoices",
      "target_staging_dataset": "finance_raw_stg"
    }
  ]
}
```

`target_dataset` is resolved per source schema. It is either the `source_schema` value or a custom schema-level dataset chosen on the `/tables` page. `target_staging_dataset` is derived as `<target_dataset>_stg`.

`expected_data_size` controls the batch extract route per table. Use `large` for the Dataflow Flex Template path, which is the default. Use `small` for the small-extractor Cloud Function path.

Top-level overrides for service account, buckets, templates, networking, worker
sizing, thresholds, and Composer deployment remain optional. Execution region
is derived from the destination and ignores legacy `dataflow_region` input.

Set `auto_downgrade_enabled: false` on the batch job/session to prevent Dataflow size checks from automatically changing `expected_data_size` from `large` to `small`. Manual table routing updates are still allowed.

Relevant config keys:
- `batch_service_account_email`
- `batch_dataflow_region`
- `batch_temp_bucket` or `dataflow_staging_bucket`
- `batch_dataflow_template_gcs_path`
- `batch_subnetwork`
- `batch_machine_type`
- `batch_num_workers`
- `batch_max_workers`
- `batch_small_table_threshold_bytes`
- `batch_size_history_window`
- `batch_size_downgrade_safety_factor`
- `composer_dags_bucket`

**Response** `200 OK`
```json
{
  "jobs": [
    {
      "job_id": "uuid",
      "connection_name": "prod-orders-rds",
      "load_type": "INCREMENTAL",
      "schedule": "0 14 * * *",
      "table_count": 1,
      "estimated_chunks": 1,
      "created": true
    }
  ],
  "table_assignments": [
    {
      "job_id": "uuid",
      "table_config_id": "uuid",
      "source_schema": "public",
      "source_table": "orders",
      "load_type": "INCREMENTAL",
      "schedule": "0 14 * * *",
      "selected": true,
      "action": "created"
    }
  ],
  "created_jobs": 1,
  "reused_jobs": 0,
  "archived_job_ids": [],
  "dags_regenerated": []
}
```

**Frontend usage**
1. Call this endpoint once with the full session state for selected and unselected tables.
2. Then call `POST /api/v1/batch/table-configs/columns` once with column selections for all saved `table_config_id`s.

---

### `PATCH /api/v1/batch/jobs/{job_id}`

**Brief:** Update configuration for an existing batch job. Supports two kinds of changes:

1. **Direct field updates** — machine type, worker counts, thresholds; written immediately with no DAG movement.
2. **Schedule/grouping migration** — schedule or load-type changes reconcile
   table membership into a new or existing `batch_dag_group`. Region changes
   are made by changing the destination.
3. **Table-level config updates** — per-table overrides (SCD type, merge key, filter condition, etc.).

After a successful DB commit the backend automatically:
- Regenerates and deploys Airflow DAG files for all affected jobs
- Pauses and archives any source jobs that now have zero active tables (no manual action required)

**Path params**
- `job_id` — UUID-v5 of the job to update

**Request** — all fields optional; include only what needs to change
```json
{
  "machine_type": "n2-standard-8",
  "num_workers": 4,
  "max_workers": 20,
  "small_table_threshold_bytes": 524288000,
  "auto_downgrade_enabled": false,

  "new_schedule": "0 4 * * *",
  "new_load_type": "FULL",

  "table_updates": [
    {
      "table_config_id": "uuid",
      "target_project": "my-gcp-project",
      "target_dataset": "curated",
      "target_table": "orders",
      "scd_type": "SCD2",
      "merge_key": "order_id",
      "incremental_column": "updated_at",
      "filter_condition": "status != 'deleted'",
      "expected_data_size": "small"
    }
  ],

  "gcp_project_id": "my-gcp-project",
  "composer_dags_bucket": "gs://us-central1-composer-env-bucket/dags"
}
```

> `gcp_project_id` and `composer_dags_bucket` are only needed if environment variables `GCP_PROJECT_ID` / `COMPOSER_DAGS_BUCKET` are not set server-side.

**Response** `200 OK`
```json
{
  "job_id": "uuid",
  "updated_fields": ["machine_type", "num_workers"],
  "migrated_job_id": "uuid-of-target-job-or-null",
  "tables_migrated": 12,
  "tables_skipped_no_change": 3,
  "tables_config_updated": 1,
  "archived_job_ids": ["uuid-of-emptied-source-job"],
  "dags_regenerated": ["batch_incremental_daily_0200", "batch_full_daily_0400"],
  "dags_deployed": true
}
```

> `new_service_account` is not accepted. Batch service accounts are deployment metadata and cannot be changed by the UI.

**Migration behaviour (when `new_schedule` / `new_load_type` etc. are provided)**

| Situation | Action |
|---|---|
| Table not in target job | Moved to target (`job_id` updated, stays active) |
| Table already in target, identical config | Source row deactivated; target row unchanged |
| Table already in target, different config | Target row updated; source row deactivated |
| Source job reaches 0 active tables | `batch_job.active = FALSE`, `pipelines.state = 'archived'`; Airflow DAGs paused |

**Errors**
- `404` — job not found
- `422` — unknown `scd_type` / `load_type` value, or a `table_config_id` not belonging to this job
- `500` — DAG regeneration/deploy failure (DB changes are still committed; `dags_deployed: false` in response)

---

### `PUT /api/v1/batch/jobs/{job_id}/tables`

**Brief:** Compatibility endpoint. Synchronizes selected source tables for one batch job and one connection.

This endpoint should be considered unused by the frontend going forward. Use `POST /api/v1/batch/jobs` instead.

The request body represents the desired final state:
- tables included in `tables[]` become active in this job
- tables currently active in this job but omitted from `tables[]` are deactivated
- tables already active in another job are moved automatically
- table metadata and column metadata are upserted in the same call
- affected DAGs are regenerated after commit

**Path params**
- `job_id` — target batch job

**Request**
```json
{
  "connection_id": "uuid",
  "tables": [
    {
      "source_schema": "orders_db",
      "source_table": "orders",
      "target_project": "my-gcp-project",
      "target_dataset": "analytics",
      "target_table": "orders",
      "target_staging_dataset": "work",
      "target_staging_table": "orders_stg",
      "load_type": "INCREMENTAL",
      "scd_type": "SCD1",
      "merge_key": "order_id",
      "incremental_column": "updated_at",
      "incremental_bq_aggr": "MAX(updated_at)",
      "incremental_default": "1970-01-01 00:00:00",
      "filter_condition": "status != 'deleted'",
      "columns": [
        {
          "column_name": "order_id",
          "target_data_type": "INT64",
          "is_primary_key": true,
          "is_nullable": false,
          "is_incremental_col": false,
          "is_partition_key": false,
          "is_active": true,
          "include": true,
          "source_cast_expr": null,
          "column_order": 1
        }
      ]
    }
  ],
  "gcp_project_id": "my-gcp-project",
  "composer_dags_bucket": "gs://us-central1-composer-env-bucket/dags"
}
```

**Response** `200 OK`
```json
{
  "job_id": "uuid",
  "added_tables": 1,
  "moved_tables": 1,
  "updated_tables": 3,
  "deactivated_tables": 2,
  "updated_columns": 18,
  "archived_job_ids": ["uuid-of-emptied-source-job"],
  "dags_regenerated": ["batch_incremental_daily_0200", "batch_full_daily_0400"],
  "dags_deployed": true
}
```

**Errors**
- `404` — job not found
- `422` — duplicate source table in request body

---

## Batch — Tables & Columns [NEW]

### `POST /api/v1/batch/columns/parse-ddl`

**Brief:** Parse a `CREATE TABLE` DDL statement and return column definitions in the same format as the RDS discovery endpoint. Used as a fallback when the RDS source is unreachable or lacks `INFORMATION_SCHEMA` access.

**Request**
```json
{
  "ddl": "CREATE TABLE orders (order_id INT NOT NULL PRIMARY KEY, customer_id INT, updated_at DATETIME NOT NULL)",
  "db_type": "mysql"
}
```

**Response** `200 OK`
```json
{
  "columns": [
    {
      "column_name": "order_id",
      "source_type": "INT",
      "target_data_type": "INT64",
      "is_primary_key": true,
      "is_nullable": false,
      "source_cast_expr": null,
      "column_order": 1
    },
    {
      "column_name": "updated_at",
      "source_type": "DATETIME",
      "target_data_type": "STRING",
      "is_primary_key": false,
      "is_nullable": false,
      "source_cast_expr": "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')",
      "column_order": 3
    }
  ]
}
```

**Errors**
- `422` — DDL parse error (malformed SQL, unsupported syntax)

---

### `POST /api/v1/batch/bq/tables/ensure` **[NEW]**

**Brief:** Create the destination and staging BigQuery tables for a batch pipeline if they do not already exist. Called after column config validation passes, before saving the final table config.

The `target_project` and `target_region` come from the selected destination. `target_dataset` and `target_staging_dataset` come from the per-schema mapping chosen on the `/tables` page. The staging table name defaults to `<target_table>_stg` if `target_staging_table` is not specified.

- **Destination table (SCD2)**: all source columns + `eff_from TIMESTAMP`, `eff_to TIMESTAMP`, `is_current BOOL`, `is_active BOOL`
- **Destination table (SCD1 / FULL_LOAD)**: source columns only
- **Staging table (all strategies)**: source columns only, no SCD2 metadata

**Request**
```json
{
  "target_project": "my-gcp-project",
  "target_region": "asia-south1",
  "target_dataset": "analytics",
  "target_table": "orders",
  "target_staging_dataset": "analytics_stg",
  "target_staging_table": "orders_stg",
  "load_type": "INCREMENTAL",
  "scd_type": "SCD1",
  "columns": [
    { "column_name": "order_id", "target_data_type": "INT64" },
    { "column_name": "updated_at", "target_data_type": "STRING" }
  ]
}
```

**Response** `200 OK`
```json
{
  "destination": {
    "created": true,
    "table_ref": "my-gcp-project.analytics.orders"
  },
  "staging": {
    "created": false,
    "table_ref": "my-gcp-project.work.orders_stg"
  }
}
```

**Errors**
- `403` — service account lacks `bigquery.tables.create` on the target dataset
- `500` — BigQuery dataset/table creation failed

---

The current frontend save flow is two calls:
- `POST /api/v1/batch/jobs` for job reconciliation, table assignment/moves, deactivation, counts, and DAG generation
- `POST /api/v1/batch/table-configs/columns` for bulk column reconciliation

### `POST /api/v1/batch/table-configs`

**Brief:** Compatibility endpoint for directly saving one or more `batch_table_config` rows. Not part of the preferred frontend save flow.

**Request**
```json
{
  "job_id": "uuid",
  "connection_id": "uuid",
  "tables": [
    {
      "source_schema": "orders_db",
      "source_table": "orders",
      "target_project": "my-gcp-project",
      "target_dataset": "analytics",
      "target_table": "orders",
      "target_staging_dataset": "work",
      "load_type": "INCREMENTAL",
      "scd_type": "SCD1",
      "merge_key": "order_id",
      "incremental_column": "updated_at",
      "incremental_bq_aggr": "FORMAT_DATETIME('%Y%m%d%H%M', MAX(updated_at))",
      "incremental_default": "197001010000",
      "filter_condition": "status != 'deleted'"
    }
  ]
}
```

**Response** `201 Created`
```json
{
  "saved_tables": 1,
  "tables": [
    {
      "table_config_id": "uuid",
      "source_table": "orders",
      "target_table": "my-gcp-project.analytics.orders"
    }
  ]
}
```

**Errors**
- `409` — one or more tables already have an active config in a different job (conflict not resolved)

---

### `POST /api/v1/batch/table-configs/columns`

**Brief:** Bulk-sync column config rows into `batch_column_config` for multiple tables in one request. For each `table_config_id`, columns present in the request are upserted. Any previously saved columns omitted for that table are deactivated by setting `is_active=false` and `include=false`.

This is the primary frontend column save API. Send all selected tables' columns in one request.

**Request**
```json
{
  "tables": [
    {
      "table_config_id": "uuid-1",
      "columns": [
        {
          "column_name": "order_id",
          "target_data_type": "INT64",
          "is_primary_key": true,
          "is_nullable": false,
          "is_incremental_col": false,
          "is_partition_key": false,
          "is_active": true,
          "include": true,
          "source_cast_expr": null,
          "column_order": 1
        },
        {
          "column_name": "updated_at",
          "target_data_type": "STRING",
          "is_primary_key": false,
          "is_nullable": false,
          "is_incremental_col": true,
          "is_partition_key": false,
          "is_active": true,
          "include": true,
          "source_cast_expr": "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')",
          "column_order": 2
        }
      ]
    },
    {
      "table_config_id": "uuid-2",
      "columns": [
        {
          "column_name": "customer_id",
          "target_data_type": "STRING",
          "is_primary_key": true,
          "is_nullable": false,
          "is_incremental_col": false,
          "is_partition_key": false,
          "is_active": true,
          "include": true,
          "source_cast_expr": null,
          "column_order": 1
        }
      ]
    }
  ]
}
```

**Response** `201 Created`
```json
{
  "tables": [
    {
      "table_config_id": "uuid-1",
      "saved_columns": 2
    },
    {
      "table_config_id": "uuid-2",
      "saved_columns": 1
    }
  ],
  "saved_tables": 2,
  "saved_columns": 3
}
```

### `POST /api/v1/batch/table-configs/{table_config_id}/columns`

**Brief:** Compatibility single-table variant of the bulk columns sync endpoint. Same behavior: provided columns are upserted, and previously saved columns omitted from the request are deactivated for that table.

This endpoint should be considered unused by the frontend going forward. Use `POST /api/v1/batch/table-configs/columns` instead.

---

### `GET /api/v1/batch/table-configs/{table_config_id}/columns`

**Brief:** Get the live source column list for a saved `table_config_id`. The backend resolves the associated `batch_connection`, connects to the source RDS database, queries `INFORMATION_SCHEMA.COLUMNS`, and maps source types to BigQuery types.

**Path param:** `table_config_id`

**Response** `200 OK`
```json
{
  "table_config_id": "uuid",
  "connection_id": "uuid",
  "source_schema": "public",
  "source_table": "orders",
  "columns": [
    {
      "column_name": "order_id",
      "source_type": "INTEGER",
      "bq_type": "INT64",
      "cast_expr": null,
      "is_primary_key": true,
      "is_nullable": false,
      "ordinal_position": 1
    }
  ]
}
```

**Errors**
- `404` — `table_config_id` not found, or the source table has no columns
- `501` — source DB type does not support live column discovery

---

### `POST /api/v1/batch/jobs/{job_id}/finalize` **[NEW]**

**Brief:** Compatibility endpoint. Recomputes `batch_job.table_count` from active `batch_table_config` rows, updates the job active/state flags, and returns the DAG ID prefix plus a chunk preview. Safe to retry.

This endpoint should be considered unused by the frontend going forward. `POST /api/v1/batch/jobs` already performs the finalize/count/archive work as part of the session sync.

**Path param:** `job_id`

**Request**
```json
{
  "added_table_count": 1
}
```

**Response** `200 OK`
```json
{
  "job_id": "uuid",
  "dag_id_prefix": "batch_incremental_daily_0200",
  "total_table_count": 33,
  "estimated_chunks": 1
}
```

---

### `PATCH /api/v1/batch/table-configs/{table_config_id}` **[NEW]**

**Brief:** Update individual fields on an existing active table config.  Only fields that are explicitly provided (non-null) are written — all others are left unchanged.  The DAG for the owning job is regenerated after the update.

**Path param:** `table_config_id`

**Request** — all fields optional, at least one required
```json
{
  "scd_type": "SCD2",
  "merge_key": "id",
  "incremental_column": "updated_at",
  "incremental_bq_aggr": null,
  "incremental_default": null,
  "filter_condition": "deleted = 0",
  "source_query_override": null,
  "expected_data_size": "large",
  "num_workers_override": 4,
  "machine_type_override": "n2-standard-8",
  "load_type": "INCREMENTAL",
  "target_project": "my-project",
  "target_dataset": "raw",
  "target_table": "orders",
  "target_staging_dataset": "raw_staging",
  "target_staging_table": "orders_stg",
  "gcp_project_id": "my-project",
  "composer_dags_bucket": "gs://my-bucket/dags"
}
```

**Response** `200 OK`
```json
{
  "table_config_id": "uuid",
  "job_id": "uuid",
  "updated_fields": ["scd_type", "merge_key", "filter_condition"],
  "dags_regenerated": ["batch_incremental_daily_0200_chunk_0"],
  "dags_deployed": true
}
```

**Errors**
- `404` — table config not found or inactive
- `422` — no updatable fields provided

---

### `PATCH /api/v1/batch/column-configs/{table_config_id}` **[NEW]**

**Brief:** Replace the full column list for a batch table config.  Each column is upserted (insert or update on `column_name` conflict).  Any previously-active columns whose names are absent from the request are deactivated (`is_active = FALSE, include = FALSE`).  Use this endpoint after a schema change is detected in the source table.

**Path param:** `table_config_id`

**Request**
```json
{
  "columns": [
    {
      "column_name": "id",
      "target_data_type": "INT64",
      "is_primary_key": true,
      "is_nullable": false,
      "is_incremental_col": false,
      "is_partition_key": false,
      "is_active": true,
      "include": true,
      "source_cast_expr": null,
      "column_order": 1
    },
    {
      "column_name": "updated_at",
      "target_data_type": "TIMESTAMP",
      "is_primary_key": false,
      "is_nullable": true,
      "is_incremental_col": true,
      "is_partition_key": true,
      "is_active": true,
      "include": true,
      "source_cast_expr": null,
      "column_order": 2
    }
  ],
  "gcp_project_id": "my-project",
  "composer_dags_bucket": "gs://my-bucket/dags"
}
```

**Response** `200 OK`
```json
{
  "table_config_id": "uuid",
  "job_id": "uuid",
  "upserted_columns": 2,
  "deactivated_columns": 1,
  "dags_regenerated": ["batch_incremental_daily_0200_chunk_0"],
  "dags_deployed": true
}
```

**Errors**
- `404` — table config not found or inactive

---

## Batch — DAG Generation

### `POST /api/v1/batch/dags/generate`

**Brief:** Trigger DAG file generation for a batch job. Runs `generate_dags.py` for the given job, writes chunk DAG files to `batch/dags/generated/`, and can deploy them to the Composer DAGs bucket in the same call.

**Request**
```json
{
  "job_id": "uuid",
  "deploy": true,
  "gcp_project_id": "my-gcp-project"
}
```

When `deploy=false`, the API only generates DAG files under `batch/dags/generated/` and does not upload them to Cloud Composer.

When `deploy=true`, the API generates the files and then uploads them to the Composer DAGs bucket. The bucket is resolved server-side from `platform_config.composer_dags_bucket` and falls back to `COMPOSER_DAGS_BUCKET` only if metadata is unavailable.

If `size_history_window` or `size_downgrade_safety_factor` are omitted, DAG generation resolves them from `platform_config.batch_size_history_window` and `platform_config.batch_size_downgrade_safety_factor`.

**Response** `200 OK`
```json
{
  "ok": true,
  "dag_ids": [
    "batch_incremental_daily_0200_001",
    "batch_incremental_daily_0200_002"
  ],
  "files_written": [
    "/repo/batch/dags/generated/batch_incremental_daily_0200_001.py",
    "/repo/batch/dags/generated/batch_incremental_daily_0200_002.py"
  ],
  "job_count": 1,
  "dry_run": false,
  "deployed": true,
  "errors": []
}
```

---

### `GET /api/v1/batch/dags/{job_id}/files`

**Brief:** List all generated DAG files for a specific batch job, including per-chunk metadata and whether each file has been deployed to the Composer bucket.

**Path params**
- `job_id` — UUID of the batch job

**Response** `200 OK`
```json
{
  "job_id": "a1b2c3d4-5678-90ab-cdef-1234567890ab",
  "dag_id_prefix": "batch_incremental_daily_0200",
  "files": [
    {
      "filename": "batch_incremental_daily_0200_001.py",
      "path": "batch/dags/generated/batch_incremental_daily_0200_001.py",
      "chunk": 1,
      "table_count": 50,
      "size_bytes": 15420,
      "created_at": "2026-03-23T10:00:00Z",
      "deployed": true,
      "deployed_at": "2026-03-23T10:05:00Z"
    },
    {
      "filename": "batch_incremental_daily_0200_002.py",
      "path": "batch/dags/generated/batch_incremental_daily_0200_002.py",
      "chunk": 2,
      "table_count": 30,
      "size_bytes": 9840,
      "created_at": "2026-03-23T10:00:00Z",
      "deployed": true,
      "deployed_at": "2026-03-23T10:05:00Z"
    }
  ],
  "total_files": 2,
  "total_tables": 80
}
```

**Errors**
- `404` — job not found
- `500` — error reading DAG files from filesystem

---

## Batch — On-Demand Trigger

Endpoints for triggering a one-time load for a single table outside its regular schedule.

**How it works**

1. The backend calls `generate_dags.py --ondemand-*` to produce a temporary, `schedule_interval=None` DAG file for the requested table.
2. The DAG file is uploaded to the Cloud Composer GCS DAGs bucket.
3. Airflow picks up the file and registers the DAG (polling until detected, up to 2 minutes).
4. A DAG run is triggered via the Airflow REST API.
5. The UI polls the status endpoint until the run reaches a terminal state.
6. On terminal state the temp DAG is automatically deleted from GCS and Airflow metadata — no manual cleanup required.

**Required backend env vars**

| Env var | Example |
|---------|---------|
| `composer_dags_bucket` platform config or `COMPOSER_DAGS_BUCKET` | `gs://my-composer-bucket/dags` |
| `composer_airflow_url` platform config or `COMPOSER_AIRFLOW_URL` | `https://<id>-dot-us-central1.composer.googleusercontent.com` |
| `CONTROL_PLANE_PG_URL` | `postgresql://user:pass@host:5432/control_plane` |
| `target_project` platform config or `BACKEND_GCP_PROJECT_ID` | `my-gcp-project` |

---

### `POST /api/v1/batch/table-configs/{table_config_id}/trigger`

**Brief:** Generate a temporary single-table Airflow DAG, upload it to the Composer GCS DAGs bucket, and trigger one run. Returns `dag_id` + `dag_run_id` so the UI can poll for completion.

**Path param:** `table_config_id`

**Request**
```json
{
  "load_type": "incremental",
  "triggered_by": "user@example.com"
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `load_type` | `string` | ✅ | `"full"` or `"incremental"`. `"FULL_LOAD"` and `"INCREMENTAL"` are also accepted. |
| `load_mode` | `string` | — | Backward-compatible alias for `load_type`. |
| `triggered_by` | `string` | — | Identity string recorded in `batch_run_log.triggered_by`. Defaults to the authenticated user's `sub`. |

**Response** `200 OK`
```json
{
  "ok": true,
  "dag_id": "temp_ondemand_app_db_orders_a3f1b2c4",
  "dag_run_id": "ondemand_a3f1b2c4_1711200300",
  "run_id": "a3f1b2c4",
  "gcs_uri": "gs://my-composer-bucket/dags/temp_ondemand_app_db_orders_a3f1b2c4.py"
}
```

**Errors**
- `400` — invalid `load_type` / `load_mode` value or `table_config_id` not found / inactive
- `422` — incremental trigger requested but the table has neither `incremental_column` nor `filter_condition`
- `500` — DAG generation failed, GCS upload failed, or Airflow API error

---

### `POST /api/v1/batch/pipelines/{pipeline_id}/trigger`

**Brief:** Trigger one-time loads for every active configured table on a batch connection. The backend generates a temporary single-table DAG per table and triggers each run.

**Request**
```json
{
  "load_type": "full",
  "triggered_by": "user@example.com"
}
```

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `load_type` | `string` | ✅ | `"full"` or `"incremental"`. `"FULL_LOAD"` and `"INCREMENTAL"` are also accepted. |
| `load_mode` | `string` | — | Backward-compatible alias for `load_type`. |
| `triggered_by` | `string` | — | Identity string recorded in audit metadata. |

**Response** `200 OK`
```json
{
  "ok": true,
  "connection_id": "uuid",
  "load_mode": "full",
  "triggered_count": 2,
  "triggered": [
    {
      "table_config_id": "uuid",
      "source_schema": "dbo",
      "source_table": "orders",
      "dag_id": "temp_ondemand_dbo_orders_a3f1b2c4",
      "dag_run_id": "ondemand_a3f1b2c4_1711200300",
      "run_id": "a3f1b2c4",
      "gcs_uri": "gs://my-composer-bucket/dags/temp_ondemand_dbo_orders_a3f1b2c4.py"
    }
  ]
}
```

**Errors**
- `404` — no active batch table configs exist for the connection
- `422` — incremental trigger requested and at least one table has neither `incremental_column` nor `filter_condition`
- `500` — DAG generation failed, GCS upload failed, or Airflow API error

---

### `GET /api/v1/batch/table-configs/{table_config_id}/trigger/{run_id}/status`

**Brief:** Poll the current state of an on-demand DAG run. On terminal state (`success` or `failed`) the temporary DAG is automatically deleted from GCS and Airflow metadata.

**Path params**
- `table_config_id` — UUID of the table config
- `run_id` — the 8-char `run_id` returned by the trigger endpoint

**Query params** *(all required)*
- `dag_id` — DAG ID returned by the trigger endpoint
- `dag_run_id` — DAG run ID returned by the trigger endpoint
- `gcs_uri` — GCS URI of the temp DAG file (used for cleanup)

**Response** `200 OK`
```json
{
  "ok": true,
  "state": "success",
  "dag_id": "temp_ondemand_app_db_orders_a3f1b2c4",
  "dag_run_id": "ondemand_a3f1b2c4_1711200300",
  "cleaned_up": true
}
```

| `state` value | Meaning |
|---------------|---------|
| `queued` | Airflow accepted the run; no task has started yet |
| `running` | At least one task is executing |
| `success` | All tasks completed successfully; DAG cleaned up |
| `failed` | One or more tasks failed; DAG cleaned up |

**Errors**
- `400` — `table_config_id` not found / inactive, or `run_id` does not match `dag_id` / `dag_run_id`
- `500` — Airflow API error or cleanup failure (cleanup errors are best-effort and do not affect the response state)

---

## Data Quality [NEW]

Data quality in this platform is split into two concerns:

- **Rule catalog** (`dq_rule`) — the set of rules provided by the framework. Seeded at schema init; not created by users. Each rule defines what configuration parameters it accepts (`config_schema`), and which pipeline types it applies to (`job_type`).
- **Rule mappings** (`dq_rule_mapping`) — user configuration: a specific catalog rule applied to a specific column of a specific pipeline or table, with any rule-specific config values.

### `GET /api/v1/dq/rules` **[NEW]**

**Brief:** List all active rules in the DQ rule catalog. Used by the wizard to populate the rule picker.

**Query params**
- `job_type` *(optional)* — filter by `streaming`, `batch`, or `both`

**Response** `200 OK`
```json
{
  "rules": [
    {
      "rule_id": "uuid",
      "rule_code": "not_null",
      "rule_name": "Not Null",
      "description": "Column must not contain NULL values",
      "job_type": "both",
      "config_schema": {},
      "rule_level": "row"
    },
    {
      "rule_id": "uuid",
      "rule_code": "range_check",
      "rule_name": "Range Check",
      "description": "Numeric value must fall within min/max bounds",
      "job_type": "both",
      "config_schema": { "min": "number", "max": "number" },
      "rule_level": "table"
    },
    {
      "rule_id": "uuid",
      "rule_code": "regex_match",
      "rule_name": "Regex Match",
      "description": "Column value must match the given regex pattern",
      "job_type": "both",
      "config_schema": { "pattern": "string" },
      "rule_level": "row"
    },
    {
      "rule_id": "uuid",
      "rule_code": "unique",
      "rule_name": "Unique",
      "description": "Column values must be unique across the dataset",
      "job_type": "both",
      "config_schema": {},
      "rule_level": "row"
    },
    {
      "rule_id": "uuid",
      "rule_code": "freshness",
      "rule_name": "Data Freshness",
      "description": "Timestamp column must be within the specified time window",
      "job_type": "batch",
      "config_schema": { "max_age_hours": "integer" },
      "rule_level": "row"
    }
  ]
}
```

---

### `POST /api/v1/dq/mappings` **[NEW]**

**Brief:** Create one or more DQ rule mappings — each linking a catalog rule to a specific pipeline column (streaming) or table column (batch).

Exactly one of the three targets must be set per mapping:
- `pipeline_id` — for streaming pipeline field rules
- `table_config_id` — for batch table column rules
- `dataset_id` — for dataset-level rules (e.g. `"my-project.analytics"`); these apply to all tables in the dataset and are shown automatically in the wizard when a new table's target dataset already has dataset-level rules configured

The `config` object must conform to the rule's `config_schema`. For rules with an empty schema (e.g. `not_null`, `unique`), `config` should be `{}`.

**Request**
```json
{
  "mappings": [
    {
      "table_config_id": "uuid",
      "rule_id": "uuid",
      "column_name": "amount",
      "config": { "min": 0, "max": 100000 }
    },
    {
      "table_config_id": "uuid",
      "rule_id": "uuid",
      "column_name": "order_id",
      "config": {}
    },
    {
      "dataset_id": "my-gcp-project.analytics",
      "rule_id": "uuid",
      "column_name": "updated_at",
      "config": {}
    }
  ]
}
```

**Response** `201 Created`
```json
{
  "saved": 2,
  "mappings": [
    {
      "mapping_id": "uuid",
      "rule_code": "range_check",
      "column_name": "amount",
      "config": { "min": 0, "max": 100000 },
      "enabled": true
    },
    {
      "mapping_id": "uuid",
      "rule_code": "not_null",
      "column_name": "order_id",
      "config": {},
      "enabled": true
    }
  ]
}
```

**Errors**
- `422` — `config` does not conform to the rule's `config_schema`
- `422` — both or neither of `pipeline_id` / `table_config_id` are set

---

### `GET /api/v1/dq/mappings` **[NEW]**

**Brief:** List DQ rule mappings for a pipeline, batch table, or BQ dataset. Used when loading the DQ rules editor from the dashboard or wizard.

When called with `table_config_id`, the response includes both the table-specific mappings and any dataset-level mappings that apply to the table's target BQ dataset (derived from `batch_table_config.target_dataset`). Dataset-level mappings are flagged as `inherited: true` so the UI can display them as read-only inherited rules.

**Query params** — supply exactly one:
- `pipeline_id`
- `table_config_id`
- `dataset_id` — list rules configured directly at the dataset level (e.g. `my-project.analytics`)

**Response** `200 OK`
```json
{
  "mappings": [
    {
      "mapping_id": "uuid",
      "rule_id": "uuid",
      "rule_code": "range_check",
      "rule_name": "Range Check",
      "column_name": "amount",
      "config": { "min": 0, "max": 100000 },
      "enabled": true,
      "inherited": false
    },
    {
      "mapping_id": "uuid",
      "rule_id": "uuid",
      "rule_code": "not_null",
      "rule_name": "Not Null",
      "column_name": "updated_at",
      "config": {},
      "enabled": true,
      "inherited": true,
      "inherited_from": "my-gcp-project.analytics"
    }
  ]
}
```

---

### `PUT /api/v1/dq/mappings/{mapping_id}` **[NEW]**

**Brief:** Update the config or enabled state of an existing DQ rule mapping. Used when editing DQ rules from the dashboard without re-running the wizard.

**Request**
```json
{
  "config": { "min": 0, "max": 200000 },
  "enabled": true
}
```

**Response** `200 OK`
```json
{
  "mapping_id": "uuid",
  "rule_code": "range_check",
  "column_name": "amount",
  "config": { "min": 0, "max": 200000 },
  "enabled": true
}
```

**Errors**
- `422` — `config` does not conform to the rule's `config_schema`

---

### `DELETE /api/v1/dq/mappings/{mapping_id}` **[NEW]**

**Brief:** Remove a DQ rule mapping.

**Response** `200 OK`
```json
{ "deleted": true, "mapping_id": "uuid" }
```

---

### `GET /api/v1/dq/results` [NEW]

**Brief:** Retrieve data quality rule execution results with pass/fail counts, queryable by pipeline or batch table. Used to power the DQ results panel in the dashboard so users can see which rules passed or failed and on how many rows.

**Query params**
- `pipeline_id` *(optional)* — filter by streaming pipeline UUID
- `table_config_id` *(optional)* — filter by batch table config UUID
- `start_date` *(optional)* — ISO 8601 date, e.g. `2026-03-01`
- `end_date` *(optional)* — ISO 8601 date, e.g. `2026-03-23`
- `rule_code` *(optional)* — filter by specific rule, e.g. `not_null`, `range_check`

> Must supply at least one of `pipeline_id` or `table_config_id`.

**Response** `200 OK`
```json
{
  "table_config_id": "uuid",
  "source_table": "orders",
  "target_table": "my-project.analytics.orders",
  "date_range": {
    "start": "2026-03-01",
    "end": "2026-03-23"
  },
  "summary": {
    "total_runs": 23,
    "total_rules_evaluated": 92,
    "passed": 88,
    "failed": 4,
    "pass_rate": 95.7
  },
  "results": [
    {
      "result_id": "uuid",
      "run_id": "uuid",
      "dag_run_id": "scheduled__2026-03-23T02:00:00+00:00",
      "rule_id": "uuid",
      "rule_code": "not_null",
      "rule_name": "Not Null",
      "column_name": "order_id",
      "status": "passed",
      "rows_checked": 15420,
      "rows_failed": 0,
      "executed_at": "2026-03-23T02:15:30Z"
    },
    {
      "result_id": "uuid",
      "run_id": "uuid",
      "dag_run_id": "scheduled__2026-03-23T02:00:00+00:00",
      "rule_id": "uuid",
      "rule_code": "range_check",
      "rule_name": "Range Check",
      "column_name": "amount",
      "config": { "min": 0, "max": 100000 },
      "status": "failed",
      "rows_checked": 15420,
      "rows_failed": 3,
      "failure_details": "3 rows exceeded max value: [120000, 150000, 180000]",
      "executed_at": "2026-03-23T02:15:35Z"
    }
  ],
  "total_results": 2
}
```

**Errors**
- `400` — invalid date format or conflicting query parameters
- `404` — pipeline or table config not found
- `422` — must provide at least one of `pipeline_id` or `table_config_id`

---

## Infrastructure

### `POST /api/v1/schema/apply`

**Brief:** Apply the PostgreSQL control-plane schema SQL against a running Cloud SQL instance. Used during bootstrap.

**Request** (`SchemaApplyRequest`)
```json
{
  "host": "127.0.0.1",
  "database": "pipeline_db",
  "user": "pipeline_user",
  "password": "s3cr3t"
}
```

**Response** `200 OK`
```json
{ "applied": true, "message": "Schema applied successfully" }
```

---

### `POST /api/v1/cloudrun/stop`

**Brief:** Stop a Cloud Run service (used for control-plane teardown in Phase D).

**Request** (`StopCloudRunRequest`)
```json
{
  "project_id": "my-gcp-project",
  "region": "asia-south1",
  "service_name": "streaming-orchestrator"
}
```

**Response** `200 OK`
```json
{ "stopped": true, "service_name": "streaming-orchestrator" }
```

---

### `GET /health`

**Brief:** Health check. Returns `200 OK` when the backend is running.

**Response** `200 OK`
```json
{ "status": "ok" }
```

---

## Pipeline Config [NEW]

A **single PATCH endpoint** handles all metadata-only updates to a pipeline. The backend inspects which fields are present in the request body and updates only the corresponding tables. Tables with no relevant fields are not touched. All updates execute in one transaction — if one table update fails, none are committed.

> **When is a redeploy needed?** Only when new GCP infrastructure is required (new Pub/Sub topic, new BQ table, new service account) or when the Cloud Function/DAG code version changes. Everything else goes through this endpoint.

**Field → table mapping:**

| Field(s) | Table updated | Side effect |
|---|---|---|
| `state` | `pipelines` | Cloud Scheduler API pause/resume |
| `sqs_queue_url`, `aws_region` | `streaming_connectors` (source connector config) | Picked up on next run |
| `sqs_batch_size`, `sqs_wait_time_seconds`, `sqs_visibility_timeout` | `streaming_connectors` (source connector config) | Picked up on next run; operational tuning intended for admin or advanced settings |
| `scheduler_cron`, `schedule_minutes`, `function_timeout_seconds`, `phase_a_seconds`, `phase_c_seconds`, `instance_check_interval_seconds`, `pending_batch_size` | `streaming_pipeline_schedule` | Cloud Scheduler job rescheduled if cron changes |
| `event_id_path`, `dedupe_id_path`, `event_time_path`, `dedupe_window_seconds`, `generate_event_id`, `event_id_strategy` | `streaming_pipeline_policy` | Upserted. Dataflow mode requires redeploy/restart so worker setup reloads policy |
| `runtime_mode` | `streaming_pipelines`, `streaming_pipeline_scaling_policy`, `streaming_pipeline_runtime` | Redeploy required when changing Cloud Function/Dataflow mode |
| `enable_pubsub`, `backlog_threshold`, `lag_seconds_threshold`, `error_rate_threshold`, `throughput_threshold_eps`, `evaluation_window_seconds`, `worker_machine_type`, `min_workers`, `max_workers` | `streaming_pipeline_scaling_policy` | Upserted. Worker sizing applies on next Dataflow redeploy |
| `dataflow_template_gcs_path` | `streaming_pipeline_runtime` | Upserted as pending runtime metadata; resolved resources are refreshed by redeploy |
| `sinks[].enabled`, `sinks[].order_index` | `streaming_pipeline_sinks` | None — picked up on next run |
| `sinks[].topic`, `sinks[].project_id`, `sinks[].dataset_id`, `sinks[].table_id` | `streaming_connectors` (sink connector config) | Picked up on next run |

### `PATCH /api/v1/pipelines/{pipeline_id}` **[NEW]**

**Brief:** Update any combination of pipeline metadata fields in one call. All fields are optional. Only fields present in the request body cause DB writes.

**Path params**
- `pipeline_id` — UUID

**Request** — include only the fields you want to change
```json
{
  "state": "paused",

  "sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
  "sqs_batch_size": 5,
  "sqs_wait_time_seconds": 10,
  "sqs_visibility_timeout": 180,

  "scheduler_cron": "*/15 * * * *",
  "function_timeout_seconds": 600,
  "instance_check_interval_seconds": 10,
  "pending_batch_size": 250,

  "runtime_mode": "dataflow",
  "dedupe_window_seconds": 7200,
  "event_id_strategy": "sha256",
  "worker_machine_type": "n1-standard-2",
  "min_workers": 1,
  "max_workers": 5,

  "contract_id": "uuid",

  "sinks": [
    { "sink_type": "pubsub", "enabled": false, "project_id": "my-gcp-project", "topic": "events-topic" },
    { "sink_type": "bigquery_storage_write", "enabled": true, "order_index": 0, "project_id": "my-gcp-project", "dataset_id": "raw", "table_id": "events" }
  ]
}
```

> Send only what needs to change. A request with just `{ "state": "paused" }` touches only the `pipelines` table.
>
> `contract_id` only links an existing active contract to the pipeline by updating `pipelines.contract_id` and `streaming_pipelines.data_contract_id`; this endpoint does not create or update `streaming_data_contracts`.
>
> In the standard streaming wizard, the UI should expose only `sqs_queue_url` and `aws_region`. The SQS polling fields above should be reserved for admin-only or advanced configuration.
>
> For pipelines already running in `runtime_mode=dataflow`, enabling a `pubsub` user sink is rejected. BigQuery remains the only supported user sink in Dataflow mode.

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "updated_tables": ["pipelines", "streaming_pipeline_schedule", "streaming_connectors"],
  "updated_at": "2026-03-24T10:00:00Z"
}
```
> `updated_tables` lists only the tables that were actually written to.

**Errors**
- `400` — illegal state transition (e.g. `active` → `deleted` directly)
- `404` — pipeline not found
- `422` — invalid field values (e.g. unknown `sink_type`, bad `event_id_strategy`, malformed cron)

---

## Run Logs & Metrics [NEW]

Per-run execution history sourced from `streaming_instance_registry` (streaming) and `batch_run_log` (batch). The UI Dashboard uses these to display recent runs, failure rates, and processing throughput.

Workers write run records via `POST /api/v1/pipelines/{pipeline_id}/runs` after each execution.

### `GET /api/v1/pipelines/{pipeline_id}/runs` **[NEW]**

**Brief:** List recent runs for a pipeline. Returns from `streaming_instance_registry` (streaming) or `batch_run_log` (batch), unified into a common run summary shape.

**Path params**
- `pipeline_id` — UUID

**Query params**
- `limit` *(optional, default 20)* — max results
- `status` *(optional)* — `success` | `failed` | `running`
- `since` *(optional)* — ISO 8601 datetime

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "pipeline_type": "streaming",
  "runs": [
    {
      "run_id": "cf-exec-abc123",
      "status": "success",
      "started_at": "2026-03-23T08:00:00Z",
      "ended_at": "2026-03-23T08:01:22Z",
      "duration_seconds": 82,
      "events_processed": 1240,
      "failures": 3,
      "triggered_by": "scheduler"
    },
    {
      "run_id": "cf-exec-xyz789",
      "status": "failed",
      "started_at": "2026-03-23T07:35:00Z",
      "ended_at": "2026-03-23T07:35:08Z",
      "duration_seconds": 8,
      "events_processed": 0,
      "failures": 0,
      "triggered_by": "scheduler",
      "error_summary": "SQS connection timeout"
    }
  ],
  "total": 2
}
```

---

### `GET /api/v1/pipelines/{pipeline_id}/runs/{run_id}` **[NEW]**

**Brief:** Get full detail for one run, including resource usage and per-sink status.

**Path params**
- `pipeline_id` — UUID
- `run_id` — `instance_id` from `streaming_instance_registry` or `run_log_id` from `batch_run_log`

**Response** `200 OK` (streaming example)
```json
{
  "run_id": "cf-exec-abc123",
  "pipeline_id": "uuid",
  "pipeline_type": "streaming",
  "runtime_type": "cloud_function",
  "status": "success",
  "started_at": "2026-03-23T08:00:00Z",
  "ended_at": "2026-03-23T08:01:22Z",
  "duration_seconds": 82,
  "events_processed": 1240,
  "failures": 3,
  "log_path": "gs://my-logs/cf-exec-abc123.log",
  "resource_usage": {
    "cpu_seconds": 41.0,
    "memory_gb_seconds": 10.66,
    "egress_bytes": 512000,
    "api_calls": { "sqs_receive_messages": 50, "pubsub_publish": 1240, "bq_storage_write_rows": 1237 },
    "estimated_cost_usd": 0.0023
  }
}
```

**Errors**
- `404` — pipeline or run not found

---

### `POST /api/v1/pipelines/{pipeline_id}/runs` **[NEW]**

**Brief:** **Internal endpoint** — called by the Cloud Function or Airflow DAG task at the end of each run to write the execution record. Not called by human users.

**Path params**
- `pipeline_id` — UUID

**Request**
```json
{
  "run_id": "cf-exec-abc123",
  "runtime_type": "cloud_function",
  "status": "success",
  "events_processed": 1240,
  "failures": 3,
  "log_path": "gs://my-logs/cf-exec-abc123.log",
  "started_at": "2026-03-23T08:00:00Z",
  "ended_at": "2026-03-23T08:01:22Z",
  "duration_seconds": 82,
  "triggered_by": "scheduler",
  "cpu_seconds": 41.0,
  "memory_gb_seconds": 10.66,
  "egress_bytes": 512000,
  "api_calls": { "sqs_receive_messages": 50, "pubsub_publish": 1240, "bq_storage_write_rows": 1237 },
  "estimated_cost_usd": 0.0023
}
```

**Response** `201 Created`
```json
{ "run_id": "cf-exec-abc123", "recorded": true }
```

---

### `GET /api/v1/pipelines/{pipeline_id}/metrics` **[NEW]**

**Brief:** Aggregate performance metrics for a pipeline over a date range. Used to power dashboard charts for throughput, success rate, avg duration, and cost trend.

**Path params**
- `pipeline_id` — UUID

**Query params**
- `period` *(optional, default `7d`)* — `1d` | `7d` | `30d`
- `granularity` *(optional, default `1h` for 1d, `1d` for 7d/30d)*

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "period": "7d",
  "summary": {
    "total_runs": 201,
    "successful_runs": 198,
    "failed_runs": 3,
    "success_rate": 98.5,
    "total_events_processed": 248000,
    "avg_duration_seconds": 79,
    "p95_duration_seconds": 112,
    "total_cost_usd": 0.48
  },
  "timeseries": [
    {
      "ts": "2026-03-17T00:00:00Z",
      "runs": 28,
      "events_processed": 34200,
      "success_rate": 100.0,
      "avg_duration_seconds": 76,
      "cost_usd": 0.065
    }
  ]
}
```

---

## Alerting & Notifications [NEW]

Each pipeline can have its own alert configuration. Alerts are evaluated by a background service that polls `streaming_instance_registry`, `dq_run_log`, and `batch_run_log` every 5 minutes.

**Supported alert types:**
| type | trigger |
|------|---------|
| `job_failure` | A run ends with `status = failed` |
| `dq_failure_rate` | DQ pass rate drops below threshold |
| `no_events` | `events_processed = 0` for N consecutive runs |
| `lag_threshold` | Processing lag exceeds threshold seconds |
| `cost_spike` | `estimated_cost_usd` for a single run exceeds threshold |

### `GET /api/v1/pipelines/{pipeline_id}/alerts` **[NEW]**

**Brief:** Retrieve the alert configuration for a pipeline.

**Path params**
- `pipeline_id` — UUID

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "alerts": [
    {
      "alert_id": "uuid",
      "alert_type": "job_failure",
      "enabled": true,
      "recipients": ["ops@example.com", "on-call@example.com"],
      "notification_groups": [
        { "name": "Data Platform Team", "emails": ["dp-team@example.com"] }
      ],
      "slack_webhook": "https://hooks.slack.com/services/...",
      "threshold": {},
      "created_by": "user@example.com",
      "updated_at": "2026-03-23T09:00:00Z"
    },
    {
      "alert_id": "uuid",
      "alert_type": "dq_failure_rate",
      "enabled": true,
      "recipients": ["data-quality@example.com"],
      "notification_groups": [],
      "slack_webhook": null,
      "threshold": { "failure_rate_pct": 10 },
      "created_by": "user@example.com",
      "updated_at": "2026-03-23T09:00:00Z"
    }
  ]
}
```

---

### `PUT /api/v1/pipelines/{pipeline_id}/alerts` **[NEW]**

**Brief:** Replace the full alert configuration for a pipeline. Idempotent — a full array of alert definitions is accepted, replacing any existing config.

**Path params**
- `pipeline_id` — UUID

**Request**
```json
{
  "alerts": [
    {
      "alert_type": "job_failure",
      "enabled": true,
      "recipients": ["ops@example.com"],
      "notification_groups": [
        { "name": "Data Platform Team", "emails": ["dp-team@example.com"] }
      ],
      "slack_webhook": "https://hooks.slack.com/services/...",
      "threshold": {}
    },
    {
      "alert_type": "cost_spike",
      "enabled": true,
      "recipients": ["billing@example.com"],
      "notification_groups": [],
      "slack_webhook": null,
      "threshold": { "cost_usd": 1.50 }
    }
  ]
}
```

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "saved": 2,
  "alert_ids": ["uuid", "uuid"]
}
```

**Errors**
- `422` — unknown `alert_type` or `threshold` keys don't match the alert type

---

## DQ Run Log [NEW]

Every DQ job execution (streaming Cloud Function run or batch DAG task) writes one record per run. This provides a historical view of DQ health per pipeline and per rule.

Schema: `dq_run_log` table — see schema notes below.

### `POST /api/v1/dq/runs` **[NEW]**

**Brief:** **Internal endpoint** — called by the Cloud Function or Airflow DQ task at the end of each run. Records the overall DQ outcome for one pipeline execution.

**Request**
```json
{
  "pipeline_id": "uuid",
  "run_id": "cf-exec-abc123",
  "dag_run_id": null,
  "rules_evaluated": 4,
  "rules_passed": 3,
  "rules_failed": 1,
  "rows_checked": 1240,
  "rows_failed": 7,
  "pass_rate_pct": 99.4,
  "status": "warning",
  "execution_ms": 340,
  "executed_at": "2026-03-23T08:01:10Z",
  "rule_results": [
    {
      "mapping_id": "uuid",
      "rule_code": "not_null",
      "column_name": "event_id",
      "status": "passed",
      "rows_checked": 1240,
      "rows_failed": 0
    },
    {
      "mapping_id": "uuid",
      "rule_code": "range_check",
      "column_name": "amount",
      "status": "failed",
      "rows_checked": 1240,
      "rows_failed": 7,
      "failure_sample": [120000, 145000]
    }
  ]
}
```
> `status`: `passed` (all rules pass) | `warning` (failures below alert threshold) | `failed` (failures exceed threshold)

**Response** `201 Created`
```json
{ "dq_run_id": "uuid", "recorded": true }
```

---

### `GET /api/v1/dq/runs` **[NEW]**

**Brief:** List DQ run history for a pipeline or batch table. Used by the dashboard DQ health panel.

**Query params** — supply exactly one:
- `pipeline_id` — streaming pipeline UUID
- `table_config_id` — batch table config UUID

**Additional query params:**
- `limit` *(optional, default 20)*
- `since` *(optional)* — ISO 8601 datetime
- `status` *(optional)* — `passed` | `warning` | `failed`

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "runs": [
    {
      "dq_run_id": "uuid",
      "run_id": "cf-exec-abc123",
      "status": "warning",
      "rules_evaluated": 4,
      "rules_passed": 3,
      "rules_failed": 1,
      "rows_checked": 1240,
      "rows_failed": 7,
      "pass_rate_pct": 99.4,
      "executed_at": "2026-03-23T08:01:10Z"
    }
  ],
  "total": 1
}
```

---

## Connectors [NEW]

Manage streaming connector definitions. Connectors are environment-scoped and reusable across pipelines.

### `GET /api/v1/connectors` **[NEW]**

**Brief:** List all connectors in an environment.

**Query params**
- `env_id` *(required)*
- `type` *(optional)* — e.g. `aws_sqs_source`, `gcp_pubsub_sink`, `gcp_bq_sink`
- `status` *(optional)* — `active` | `inactive`

**Response** `200 OK`
```json
{
  "connectors": [
    {
      "connector_id": "uuid",
      "name": "sqs-orders-queue",
      "type": "aws_sqs_source",
      "status": "active",
      "created_by": "user@example.com",
      "created_at": "2026-01-01T00:00:00Z",
      "updated_at": "2026-03-10T00:00:00Z"
    }
  ],
  "total": 1
}
```

---

### `GET /api/v1/connectors/{connector_id}` **[NEW]**

**Brief:** Get full connector detail including config (secrets redacted).

**Path params**
- `connector_id` — UUID

**Response** `200 OK`
```json
{
  "connector_id": "uuid",
  "env_id": "uuid",
  "name": "sqs-orders-queue",
  "type": "aws_sqs_source",
  "config": {
    "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789/orders",
    "aws_region": "us-east-1",
    "aws_access_key_secret_id": "projects/my-project/secrets/aws-key/versions/latest"
  },
  "secret_ref": "projects/my-project/secrets/aws-key/versions/latest",
  "payload_encryption_mode": null,
  "status": "active",
  "created_by": "user@example.com",
  "created_at": "2026-01-01T00:00:00Z",
  "updated_at": "2026-03-10T00:00:00Z"
}
```

**Errors**
- `404` — connector not found

---

### `PUT /api/v1/connectors/{connector_id}` **[NEW]**

**Brief:** Update a connector's config or status. This is a **metadata-only** update — no pipeline redeployment is triggered. The worker picks up the new config on its next run.

**Path params**
- `connector_id` — UUID

**Request**
```json
{
  "config": {
    "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789/orders-v2",
    "aws_region": "us-east-1"
  },
  "status": "active"
}
```

**Response** `200 OK`
```json
{
  "connector_id": "uuid",
  "name": "sqs-orders-queue",
  "status": "active",
  "updated_at": "2026-03-23T10:00:00Z"
}
```

**Errors**
- `404` — connector not found
- `409` — connector is referenced by an active pipeline and `status` is being set to `inactive`

---

## Environments [NEW]

Manage GCP project environments. Each environment maps to one GCP project and groups all pipelines and connectors within it.

### `GET /api/v1/environments` **[NEW]**

**Brief:** List all environments the authenticated user has access to.

**Response** `200 OK`
```json
{
  "environments": [
    {
      "env_id": "uuid",
      "name": "my-gcp-project",
      "gcp_project_id": "my-gcp-project",
      "region": "asia-south1",
      "default_network": "projects/my-gcp-project/global/networks/default",
      "pipeline_count": 5,
      "created_by": "user@example.com",
      "created_at": "2026-01-01T00:00:00Z"
    }
  ],
  "total": 1
}
```

---

### `POST /api/v1/environments` **[NEW]**

**Brief:** Register a new environment. Called once per GCP project before any pipelines are deployed.

**Request**
```json
{
  "gcp_project_id": "my-new-project",
  "region": "us-central1",
  "default_network": null
}
```

**Response** `201 Created`
```json
{
  "env_id": "uuid",
  "name": "my-new-project",
  "gcp_project_id": "my-new-project",
  "region": "us-central1"
}
```

**Errors**
- `409` — environment for this `gcp_project_id` already exists

---

### `POST /api/v1/environments/ensure-current`

**Brief:** Ensure the current backend environment metadata exists and refresh backend-owned config rows from the uploaded control-plane manifest, falling back to backend-visible Terraform outputs, tfvars, and env vars when a manifest value is missing.

**Request**

No request body.

**Response** `200 OK`
```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "name": "dev",
  "gcp_project_id": "my-gcp-project",
  "region": "asia-south1",
  "default_network": null,
  "pipeline_count": 0,
  "created_by": "user@example.com",
  "created_at": "2026-01-01T00:00:00Z"
}
```

**Notes**
- This is the current public API that refreshes backend-owned control-plane config values.
- It ensures the current `environments` row exists.
- It prefers the latest uploaded control-plane manifest for the current `env_id` + `gcp_project_id`.
- It also refreshes environment-scoped runtime values in `control_plane_runtime_config`, currently including:
  - `composer_dags_bucket`
  - `small_extractor_cf_url`
- It refreshes shared values in `platform_config` from the manifest, with Terraform/env fallback for any missing keys.

**Errors**
- `503` — database not configured
- `500` — failed to resolve or persist environment/config metadata

---

## Control Plane Manifests

### `POST /api/v1/control-plane/manifests`

**Brief:** Upload or merge the latest control-plane deployment manifest for an environment. Separate deployment jobs can call this repeatedly; the backend merges new keys into the persisted manifest file keyed by `env_id` and `gcp_project_id`.

**Request**
```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "gcp_project_id": "my-gcp-project",
  "env_name": "dev",
  "region": "asia-south1",
  "source": {
    "job_name": "deploy-backend",
    "build_id": "cb-123"
  },
  "terraform_entities": {
    "orchestrator_service": {
      "name": "orchestrator-dev",
      "url": "https://orchestrator-dev.run.app"
    }
  },
  "terraform_outputs": {
    "api_gateway_url": "https://gateway.example.com",
    "composer_dags_bucket": "gs://composer-dags-dev",
    "composer_environment_name": "composer-dev"
  },
  "platform_config": {
    "api_gateway_url": {
      "value": "https://gateway.example.com",
      "config_type": "url",
      "description": "API Gateway base URL"
    }
  },
  "control_plane_runtime_config": {
    "composer_dags_bucket": {
      "value": "gs://composer-dags-dev",
      "description": "Composer DAG bucket"
    }
  }
}
```

**Response** `201 Created`
```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "gcp_project_id": "my-gcp-project",
  "manifest_path": "/app/ui/backend/app/state/control_plane_manifests/my-gcp-project__a1b2c3d4-0000-0000-0000-000000000001.json",
  "updated_at": "2026-04-24T10:15:30Z",
  "platform_config_keys": ["api_gateway_url"],
  "control_plane_runtime_config_keys": ["composer_dags_bucket"]
}
```

**Notes**
- The backend stores the merged manifest as JSON under `ui/backend/app/state/control_plane_manifests/`.
- Unspecified keys from previous uploads are preserved, which lets separate jobs update different resource subsets safely.
- `terraform_outputs` is the backend-owned source used by `POST /api/v1/environments/ensure-current` when it refreshes derived `platform_config` and `control_plane_runtime_config` rows.
- Deployment jobs can upload a file directly with `curl --data-binary @control-plane-manifest.json -H 'Content-Type: application/json' ...`.

---

## Platform Config

### `GET /api/v1/platform-config`

**Brief:** List all rows from `platform_config`.

**Request**

No request body.

**Response** `200 OK`
```json
{
  "items": [
    {
      "config_key": "composer_dags_bucket",
      "config_value": "gs://my-composer-dags",
      "config_type": "resource_id",
      "description": "Cloud Composer DAGs GCS bucket prefix",
      "created_at": "2026-01-01T00:00:00Z",
      "updated_at": "2026-01-01T00:00:00Z"
    },
    {
      "config_key": "streaming_cf_url",
      "config_value": "https://streaming-example.run.app",
      "config_type": "url",
      "description": "Main streaming Cloud Function URL",
      "created_at": "2026-01-01T00:00:00Z",
      "updated_at": "2026-01-01T00:00:00Z"
    }
  ],
  "total": 2
}
```

**Errors**
- `503` — database not configured
- `500` — failed to query `platform_config`

### `GET /api/v1/platform-config/{config_key}`

**Brief:** Fetch one `platform_config` row by key.

**Path params**
- `config_key` — stable platform config key

**Request**

No request body.

**Response** `200 OK`
```json
{
  "config_key": "composer_dags_bucket",
  "config_value": "gs://my-composer-dags",
  "config_type": "resource_id",
  "description": "Cloud Composer DAGs GCS bucket prefix",
  "created_at": "2026-01-01T00:00:00Z",
  "updated_at": "2026-01-01T00:00:00Z"
}
```

**Errors**
- `404` — `platform_config` key not found
- `503` — database not configured
- `500` — failed to query `platform_config`

### `POST /api/v1/platform-config`

**Brief:** Insert or update one `platform_config` row.

**Request** (`PlatformConfigUpsertRequest`)
```json
{
  "config_key": "alerting_cf_url",
  "config_value": "https://example.run.app",
  "config_type": "url",
  "description": "Alerting Cloud Function URL"
}
```

Allowed `config_type` values are normalized server-side. The canonical values returned by the API are:
- `url`
- `resource_id`
- `email`
- `json`
- `string`
- `metadata`
- `uuid`

**Response** `201 Created` or `200 OK`
```json
{
  "config_key": "alerting_cf_url",
  "config_value": "https://example.run.app",
  "config_type": "url",
  "description": "Alerting Cloud Function URL",
  "created_at": "2026-01-01T00:00:00Z",
  "updated_at": "2026-01-01T00:00:00Z",
  "created": true
}
```

`created: true` means a new row was inserted. `created: false` means an existing key was updated in place.

**Errors**
- `503` — database not configured
- `500` — failed to insert or update `platform_config`

---

## RBAC

RBAC role/capability metadata is stored in `rbac_permissions`. Each row is `(role, capability, scopes)`, where `scopes` is reserved for future environment/resource scoping.

### `POST /api/v1/rbac/permissions`

**Brief:** Insert or update RBAC permissions. If the request body is omitted or `permissions` is empty, the API seeds from `ui/backend/app/config/rbac_permissions.json`.

**Request**
```json
{
  "permissions": [
    {
      "role": "developer",
      "capability": "pipeline.write",
      "scopes": []
    }
  ]
}
```

**Response** `200 OK`
```json
{
  "ok": true,
  "upserted": 1
}
```

---

### `GET /api/v1/rbac/capabilities`

**Brief:** Return all distinct capabilities from `rbac_permissions`.

**Response** `200 OK`
```json
{
  "capabilities": [
    "audit.read",
    "deployment.read",
    "pipeline.write"
  ]
}
```

---

### `GET /api/v1/rbac/roles`

**Brief:** Return each role and its capabilities.

**Response** `200 OK`
```json
{
  "roles": {
    "admin": ["pipeline.read", "pipeline.write"],
    "viewer": ["pipeline.read"]
  }
}
```

---

## UI Dashboard [NEW]

Endpoints that power the main dashboard views. They aggregate across pipelines, runs, DQ, and alerts so the UI does not need to make many individual calls.

### `GET /api/v1/dashboard/summary` **[NEW]**

**Brief:** High-level summary for the authenticated user's environments. Powers the landing page card grid: pipeline counts, recent failure counts, overall DQ health, and cost this week.

**Query params**
- `env_id` *(optional)* — scope to one environment

**Response** `200 OK`
```json
{
  "environments": 2,
  "pipelines": {
    "total": 12,
    "active": 10,
    "paused": 1,
    "failed_last_24h": 1
  },
  "runs_last_24h": {
    "total": 576,
    "successful": 571,
    "failed": 5,
    "success_rate": 99.1
  },
  "dq": {
    "rules_evaluated_last_24h": 2304,
    "pass_rate_pct": 98.7,
    "pipelines_with_failures": 2
  },
  "cost_this_week_usd": 3.42,
  "alerts_firing": 1
}
```

---

### `GET /api/v1/dashboard/activity` **[NEW]**

**Brief:** Recent activity feed across all pipelines: run completions, alert firings, config changes (from `audit_log`), and DQ failures. Used to power an activity timeline widget.

**Query params**
- `env_id` *(optional)*
- `limit` *(optional, default 50)*
- `since` *(optional)* — ISO 8601 datetime

**Response** `200 OK`
```json
{
  "activity": [
    {
      "ts": "2026-03-23T09:45:00Z",
      "type": "run_failed",
      "pipeline_id": "uuid",
      "pipeline_name": "orders-streaming",
      "detail": "SQS connection timeout after 30s"
    },
    {
      "ts": "2026-03-23T09:30:00Z",
      "type": "dq_warning",
      "pipeline_id": "uuid",
      "pipeline_name": "orders-streaming",
      "detail": "range_check on amount: 7 rows failed (pass rate 99.4%)"
    },
    {
      "ts": "2026-03-23T09:00:00Z",
      "type": "config_changed",
      "pipeline_id": "uuid",
      "pipeline_name": "customers-streaming",
      "detail": "schedule updated to */15 * * * * by user@example.com"
    }
  ],
  "total": 3
}
```

---

### `GET /api/v1/streaming/dashboard`

**Brief:** Streaming dashboard payload used by the Stream tab. Returns source connector cards, sink connector cards, and pipelines enriched with source/sink connector IDs so the UI can filter pipelines by selected source or sink.

**Query params**
- `env_id` — environment UUID

**Response** `200 OK`
```json
{
  "sources": [
    {
      "id": "source-uuid",
      "connector_id": "source-uuid",
      "name": "sqs-orders",
      "type": "aws_sqs_source",
      "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
      "aws_region": "us-east-1",
      "status": "Connected",
      "activePipelines": 2
    }
  ],
  "sinks": [
    {
      "id": "sink-uuid",
      "connector_id": "sink-uuid",
      "name": "bq-analytics.orders",
      "sink_type": "bigquery_storage_write",
      "destination": "my-project.analytics.orders",
      "status": "Connected",
      "activePipelines": 1
    }
  ],
  "pipelines": [
    {
      "pipeline_id": "pipeline-uuid",
      "name": "streaming-orders",
      "state": "active",
      "source_connector_id": "source-uuid",
      "source_name": "sqs-orders",
      "sink_connector_ids": ["sink-uuid"],
      "sink_count": 1,
      "last_run_status": "success"
    }
  ],
  "stats": {
    "total": 1,
    "sources": 1,
    "sinks": 1
  }
}
```

---

### `GET /api/v1/pipelines/{pipeline_id}/health` **[NEW]**

**Brief:** Single-pipeline health card for the pipeline detail page. Consolidates run success rate, last run status, DQ pass rate, active alerts, and last deployment info.

**Path params**
- `pipeline_id` — UUID

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "name": "orders-streaming",
  "state": "active",
  "last_run": {
    "run_id": "cf-exec-abc123",
    "status": "success",
    "started_at": "2026-03-23T08:00:00Z",
    "duration_seconds": 82,
    "events_processed": 1240
  },
  "run_stats_7d": {
    "total_runs": 201,
    "success_rate": 98.5,
    "avg_duration_seconds": 79
  },
  "dq_health_7d": {
    "pass_rate_pct": 99.4,
    "last_run_status": "warning"
  },
  "alerts_firing": 0,
  "last_deployed": {
    "deployment_id": "uuid",
    "config_version": 3,
    "triggered_by": "user@example.com",
    "deployed_at": "2026-03-01T14:00:00Z"
  }
}
```

**Errors**
- `404` — pipeline not found

---

## Cost & Resource Metrics [NEW]

Track per-run resource consumption and cost for streaming (Cloud Function) and batch (Dataflow) pipelines. Powers cost dashboards and the batch cost prediction model.

**Streaming**: the Cloud Function writes resource usage via `POST /api/v1/pipelines/{pipeline_id}/runs` (the `resource_usage` block). This populates `streaming_instance_registry`.

**Batch**: Airflow tasks query the Dataflow Monitoring API post-completion and write to `batch_run_resource_log`.

### `POST /api/v1/pipelines/{pipeline_id}/resource-usage` **[NEW]**

**Brief:** **Internal endpoint** — called by Airflow (batch only) to record post-run Dataflow resource metrics. Streaming workers use the `runs` endpoint instead.

**Path params**
- `pipeline_id` — UUID

**Request**
```json
{
  "run_log_id": "uuid",
  "dataflow_job_id": "2026-03-23_01_00_00-1234567890",
  "machine_type": "n2-standard-4",
  "num_workers": 4,
  "cpu_hours": 1.3,
  "memory_gb_hours": 20.8,
  "shuffle_bytes": 2147483648,
  "pd_hours": 0.65,
  "estimated_cost_usd": 0.38,
  "started_at": "2026-03-23T02:00:00Z",
  "ended_at": "2026-03-23T02:20:00Z"
}
```

**Response** `201 Created`
```json
{ "resource_log_id": "uuid", "recorded": true }
```

---

### `GET /api/v1/pipelines/{pipeline_id}/cost` **[NEW]**

**Brief:** Cost summary and trend for a pipeline. For batch jobs, also includes a cost prediction for the next run based on historical averages.

**Path params**
- `pipeline_id` — UUID

**Query params**
- `period` *(optional, default `30d`)* — `7d` | `30d` | `90d`

**Response** `200 OK` (batch example)
```json
{
  "pipeline_id": "uuid",
  "pipeline_type": "batch",
  "period": "30d",
  "actuals": {
    "total_cost_usd": 11.40,
    "total_runs": 30,
    "avg_cost_per_run_usd": 0.38,
    "max_cost_per_run_usd": 0.55,
    "total_cpu_hours": 39.0,
    "total_shuffle_gb": 60.0
  },
  "prediction": {
    "next_run_est_cost_usd": 0.39,
    "confidence": "high",
    "based_on_runs": 30,
    "model": "historical_avg",
    "note": "Estimate based on avg of last 30 runs (machine: n2-standard-4, workers: 4)"
  },
  "timeseries": [
    {
      "date": "2026-03-01",
      "cost_usd": 0.38,
      "cpu_hours": 1.3,
      "shuffle_gb": 2.0
    }
  ]
}
```

**Errors**
- `404` — pipeline not found

---

## Streaming — Contracts

Contract catalog lets engineers reuse event schema definitions across multiple streaming pipelines. Contracts are stored in `streaming_data_contracts` keyed by `service_name`; pipelines reference the selected contract via `pipelines.contract_id` and `streaming_pipelines.data_contract_id`.

### `GET /api/v1/streaming/contracts/catalog`

**Brief:** Return distinct service names and the latest contract version for each.

**Response** `200 OK`
```json
{
  "services": [
    {
      "service_name": "order-service",
      "contract_id": "uuid",
      "latest_version": 2,
      "updated_at": "2026-03-20T08:00:00Z"
    }
  ]
}
```

---

### `GET /api/v1/streaming/contracts/catalog/{service_name}`

**Brief:** Return the full contract schema for a specific service.

**Path params**
- `service_name` — service name string

**Response** `200 OK`
```json
{
  "contract_id": "uuid",
  "service_name": "order-service",
  "service_identifier_field": "source_service",
  "service_identifier_value": "order-service",
  "contract_schema": {
    "type": "object",
    "properties": {
      "order_id": { "type": "string" },
      "total_amount": { "type": "number" }
    }
  },
  "version": 2,
  "updated_at": "2026-03-20T08:00:00Z"
}
```

**Errors**
- `404` — service name not found in catalog

---

### `GET /api/v1/streaming/pipelines/{pipeline_id}/contract`

**Brief:** Return the active data contract for a pipeline.

**Path params**
- `pipeline_id` — UUID

**Response** `200 OK`
```json
{
  "contract_id": "uuid",
  "service_name": "order-service",
  "service_identifier_field": "source_service",
  "service_identifier_value": "order-service",
  "contract_schema": { "type": "object", "properties": {} },
  "version": 2,
  "updated_at": "2026-03-20T08:00:00Z"
}
```

If the pipeline exists but no active contract is linked, the endpoint returns:

```json
{}
```

**Errors**
- `404` — pipeline not found

---

## Streaming — Connectors & Wizard Flow

Recommended wizard sequence:
1. Source page validates with `POST /api/v1/streaming/connectors/validate`.
2. Source page saves the connector with `POST /api/v1/streaming/sources`.
3. Sink page validates with `POST /api/v1/validate/sinks`.
4. Sink page saves reusable sink connector details with `POST /api/v1/streaming/destinations`.
5. Contract page reads selectable contracts from `GET /api/v1/streaming/contracts/catalog`.
6. Review/deploy calls `POST /api/v1/deployments`.

`POST /api/v1/streaming/sinks` writes `streaming_pipeline_sinks` and requires an existing `pipeline_id`. Use it for editing an existing pipeline or for flows that create a draft pipeline before the sink page. If the pipeline is created only during Review/Deploy, save sinks with `/streaming/destinations` and include selected sink values in the deployment payload.

### `POST /api/v1/streaming/connectors/validate`

**Brief:** Validate a streaming connector before saving config. Does **not** write to the database.

Currently implemented source validation:
- `aws_sqs_source`

**Request** (access key auth)
```json
{
  "connector_type": "aws_sqs_source",
  "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue",
  "aws_region": "us-east-1",
  "auth_method": "access_key",
  "access_key_id": "AKIAIOSFODNN7EXAMPLE",
  "secret_access_key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
}
```

**Request** (OIDC auth)
```json
{
  "connector_type": "aws_sqs_source",
  "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue",
  "aws_region": "us-east-1",
  "auth_method": "oidc"
}
```

`aws_oidc_role_arn` is optional in the request. Resolution order is:
1. request body `aws_oidc_role_arn`
2. `platform_config.streaming-sqs-aws-oidc-role-arn`
3. legacy `platform_config.aws_oidc_role_arn`
4. runtime environment variable `STREAMING_SQS_AWS_OIDC_ROLE_ARN`
5. legacy runtime environment variable `AWS_OIDC_ROLE_ARN`

**Response** `200 OK`
```json
{
  "valid": true,
  "queue_arn": "arn:aws:sqs:us-east-1:123456789012:my-queue",
  "approx_messages": "0"
}
```

**Errors**
- `400` — invalid connector config or connectivity failure
- `500` — unexpected server-side validation failure

---

### `POST /api/v1/streaming/sources`

**Brief:** Save an AWS SQS source connector in `streaming_connectors`.

**Request**
```json
{
  "env_id": "uuid",
  "name": "orders-sqs-source",
  "source_type": "aws_sqs",
  "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
  "aws_region": "us-east-1",
  "auth_method": "oidc",
  "aws_oidc_role_arn": "arn:aws:iam::123456789012:role/streaming-reader",
  "created_by": "user@example.com",
  "is_validated": true
}
```

**Response** `201 Created` or `200 OK` if an equivalent connector already exists.
```json
{
  "connector_id": "uuid",
  "name": "orders-sqs-source",
  "source_type": "aws_sqs",
  "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
  "aws_region": "us-east-1",
  "auth_method": "oidc",
  "is_validated": true,
  "status": "active",
  "created_at": "2026-04-27T10:00:00Z",
  "already_exists": false
}
```

---

### `GET /api/v1/streaming/sources`

**Brief:** List active source connectors for an environment.

**Query params**
- `env_id` — environment UUID

---

### `POST /api/v1/streaming/destinations`

**Brief:** Save reusable sink connector details in `streaming_connectors`. Supports Pub/Sub and BigQuery targets.

**Request** (Pub/Sub)
```json
{
  "env_id": "uuid",
  "name": "orders-topic",
  "destination_type": "pubsub",
  "topic": "orders-events",
  "project_id": "my-gcp-project",
  "created_by": "user@example.com",
  "is_validated": true
}
```

**Request** (BigQuery)
```json
{
  "env_id": "uuid",
  "name": "orders-bq",
  "destination_type": "bigquery",
  "target_project": "my-gcp-project",
  "target_dataset": "analytics",
  "target_table": "orders_events",
  "created_by": "user@example.com",
  "is_validated": true
}
```

**Response** `201 Created` or `200 OK` if a matching connector already exists.
```json
{
  "connector_id": "uuid",
  "name": "orders-bq",
  "destination_type": "bigquery",
  "config": {
    "project_id": "my-gcp-project",
    "dataset_id": "analytics",
    "table_id": "orders_events"
  },
  "is_validated": true,
  "status": "active",
  "created_at": "2026-04-27T10:00:00Z",
  "already_exists": false
}
```

---

### `GET /api/v1/streaming/destinations`

**Brief:** List active sink connectors for an environment.

**Query params**
- `env_id` — environment UUID
- `type` *(optional)* — `pubsub` | `bigquery`

---

### `POST /api/v1/streaming/sinks`

Alias: `POST /api/v1/streaming/pipeline-sinks`

**Brief:** Save a sink connector and attach it to an existing streaming pipeline by inserting/updating `streaming_pipeline_sinks`.

**Request**
```json
{
  "pipeline_id": "uuid",
  "env_id": "uuid",
  "name": "orders-bq",
  "destination_type": "bigquery",
  "target_project": "my-gcp-project",
  "target_dataset": "analytics",
  "target_table": "orders_events",
  "enabled": true,
  "order_index": 0,
  "created_by": "user@example.com",
  "is_validated": true
}
```

**Response** `201 Created`
```json
{
  "pipeline_id": "uuid",
  "sink_id": "uuid",
  "sink_type": "bigquery_storage_write",
  "connector_id": "uuid",
  "name": "orders-bq",
  "destination_type": "bigquery",
  "config": {
    "project_id": "my-gcp-project",
    "dataset_id": "analytics",
    "table_id": "orders_events"
  },
  "enabled": true,
  "order_index": 0,
  "is_validated": true,
  "status": "active",
  "created_at": "2026-04-27T10:00:00Z",
  "already_exists": false
}
```

**Errors**
- `404` — streaming pipeline not found
- `422` — missing sink-specific required fields

---

### `POST /api/v1/streaming/pipelines/{pipeline_id}/dedupe-policy`

**Brief:** Insert or update dedupe/event identity configuration in `streaming_pipeline_policy`.

**Request**
```json
{
  "event_id_path": "$.event_id",
  "dedupe_id_path": ["$.order_id", "$.event_type"],
  "event_time_path": "$.event_time",
  "dedupe_window_seconds": 3600,
  "generate_event_id": true,
  "event_id_strategy": "sha256"
}
```

**Response** `200 OK`
```json
{
  "pipeline_id": "uuid",
  "event_id_path": "$.event_id",
  "dedupe_id_path": ["$.order_id", "$.event_type"],
  "event_time_path": "$.event_time",
  "dedupe_window_seconds": 3600,
  "generate_event_id": true,
  "event_id_strategy": "sha256",
  "updated_at": "2026-04-27T10:00:00Z"
}
```

---

## Batch — Cost Estimate

### `GET /api/v1/batch/table-configs/{table_config_id}/cost-estimate`

**Brief:** Return a rough Dataflow processing cost estimate based on source size stats populated by the table discovery refresh endpoint.

**Path params**
- `table_config_id` — UUID

**Response** `200 OK`
```json
{
  "table_config_id": "uuid",
  "source_row_count": 4500000,
  "source_estimated_bytes": 2147483648,
  "estimated_gb": 2.1475,
  "estimated_cost_usd": 0.148959,
  "cost_breakdown_usd": {
    "dataflow_processing": 0.023622,
    "dataflow_worker": 0.028,
    "cloud_nat_gateway_worker_runtime": 0.0007,
    "cloud_nat_data_processing": 0.096637,
    "cloud_nat_variable": 0.097337
  },
  "cloud_nat_monthly_baseline_usd": 3.65,
  "note": "Rough estimate. Includes Cloud NAT variable processing/runtime cost for the table run. Cloud NAT static IP baseline is shown separately because it is a shared monthly platform cost. Actual cost depends on compression, Dataflow autoscaling, NAT sharing, and network egress."
}
```

When size stats are not yet available:
```json
{
  "table_config_id": "uuid",
  "source_row_count": null,
  "source_estimated_bytes": null,
  "estimated_gb": null,
  "estimated_cost_usd": null,
  "note": "Size stats not yet available. Run a table discovery refresh to populate them."
}
```

**Cost model:** `$0.011/GB` Dataflow processing + `$0.056/worker-hour` at `n1-standard-1`; worker hours = `max(0.5, GB / 10)`. Cloud NAT adds `$0.0014/worker-hour` gateway runtime plus `$0.045/GB` processed. Static NAT IP baseline is returned separately as a shared monthly cost.

**Errors**
- `404` — table config not found

---

## Batch — ERD

### `GET /api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/erd`

**Brief:** Return entity-relationship diagram data: all tables with column metadata and FK relationships discovered live from the source DB.

**Path params**
- `connection_id` — UUID

**Query params**
- `source_schema` *(optional)* — source schema (defaults: `public` for PostgreSQL, `dbo` for MSSQL, database name for MySQL)

**Response** `200 OK`
```json
{
  "connection_id": "uuid",
  "tables": [
    {
      "name": "orders",
      "row_count": 4500000,
      "estimated_source_bytes": 2147483648,
      "columns": [
        { "name": "id", "source_type": "INTEGER", "bq_type": "INT64", "nullable": false, "primary_key": true },
        { "name": "customer_id", "source_type": "INTEGER", "bq_type": "INT64", "nullable": false, "primary_key": false }
      ]
    }
  ],
  "relationships": [
    {
      "source_table": "order_items",
      "source_column": "order_id",
      "target_table": "orders",
      "target_column": "id"
    }
  ]
}
```

Column metadata comes from `batch_column_config` rows already stored in the control plane. Tables without a saved column config will have an empty `columns` array.

**Errors**
- `404` — connection not found
- `500` — source DB unreachable
