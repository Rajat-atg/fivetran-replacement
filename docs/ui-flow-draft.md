# UI Flow Draft

This document defines the intended UI-driven flow for the application: authentication, dashboard, pipeline setup, data quality, alerts, and profile pages. It is written as a product and implementation draft so the UI, backend, and test-script behavior can align on the same page model and step model.

It covers:

- page-level sections across the app
- step names
- exact API per step
- payload shape per step
- saved checkpoint structure for resume
- gaps where the current backend does not yet support the intended UI directly

---

## Scope

This flow assumes:

- authentication is part of the overall app flow
- the UI saves wizard progress locally and/or in a checkpoint file
- the backend remains the source of truth once pipeline metadata is persisted

This document is split into:

- authenticated app entry flows
- global pages such as dashboard, DQ, alerts, and profile
- streaming configuration flow
- batch configuration flow

---

# 1. Authentication Flow

## Page goal

Handle user entry into the app and establish the authenticated session used by all later pages.

## Supported pages

- signup
- login
- okta login
- google oauth login

## APIs present

- `POST /api/v1/auth/signup`
- `POST /api/v1/auth/login`
- `POST /api/v1/auth/oauth/google`
- `GET /api/v1/users/{user_id}`
- `PATCH /api/v1/users/{user_id}/password`

## Okta note

Okta OIDC is implemented. The auth flow is:

1. UI calls `GET /api/v1/auth/okta/login` → receives `{authorization_url, state}` → redirects the browser to `authorization_url`
2. Okta redirects back to `GET /api/v1/auth/okta/callback?code=...&state=...` → backend exchanges code, upserts user with `login_type='okta'`, returns `{token, user}` — same shape as email/Google login

Required backend env vars: `OKTA_CLIENT_ID`, `OKTA_CLIENT_SECRET`, `OKTA_ISSUER`, `OKTA_REDIRECT_URI`.

## Step 1: Signup

### UI fields

- `email`
- `password`
- `display_name`

### API

`POST /api/v1/auth/signup`

### Payload

```json
{
  "email": "user@example.com",
  "password": "s3cur3P@ssword",
  "display_name": "Jane Doe"
}
```

### UI result

- store returned bearer token
- store `user.user_id`
- redirect to dashboard or environment selection

---

## Step 2: Login

### UI fields

- `email`
- `password`

### API

`POST /api/v1/auth/login`

### Payload

```json
{
  "email": "user@example.com",
  "password": "s3cur3P@ssword"
}
```

### UI result

- store returned bearer token
- store `user.user_id`
- redirect to dashboard

---

## Step 3: Google OAuth Login

### UI fields

- `email`
- `oauth_id`
- `display_name`
- `avatar_url`

### API

`POST /api/v1/auth/oauth/google`

### Payload

```json
{
  "email": "user@gmail.com",
  "oauth_id": "google-sub-123456",
  "display_name": "Jane Doe",
  "avatar_url": "https://lh3.googleusercontent.com/..."
}
```

### UI result

- store returned bearer token
- store `user.user_id`
- redirect to dashboard

---

## Step 4: Okta Login

### UI behavior

- user clicks `Sign in with Okta`
- UI redirects to Okta-hosted sign-in
- Okta redirects back through the backend callback
- UI receives or resumes an authenticated app session

### Documented backend path today

- callback redirect path in deployment docs:
  `/api/v1/auth/okta/callback`

### Contract status — implemented and documented

Both endpoints are implemented in the backend and documented in `api-reference.md` (entries 3a and 3b):

- `GET /api/v1/auth/okta/login` — returns `{ authorization_url, state }`. Frontend redirects browser to `authorization_url`.
- `GET /api/v1/auth/okta/callback?code=...&state=...` — validates CSRF state, exchanges code with Okta token endpoint, upserts the user with `login_type='okta'`, returns `{ token, user }` — same `AuthResponse` shape as email and Google login.

The `token` in the response is the platform JWT. The frontend stores it identically to other login types and includes it as `Authorization: Bearer <token>` on all subsequent API calls.

### UI result

- establish authenticated session
- load current user profile
- redirect to dashboard

---

## Saved checkpoint

```json
{
  "auth": {
    "current_step": "authenticated",
    "user_id": "uuid",
    "login_type": "email",
    "email": "user@example.com"
  }
}
```

---

# 1b. Environment Context (Global)

## Design principle

`env_id` is **never collected from the user per wizard step or form field**. It is a global UI context value — the currently selected environment. All pipeline creation, batch connections, and deployment requests use this ambient `env_id` automatically.

## Environment selector

A persistent environment selector (dropdown) is shown in the top navigation bar on every authenticated page. It:

1. Loads available environments on login via `GET /api/v1/environments`
2. Defaults to the first environment returned (or the last one the user selected, stored in `localStorage`)
3. Sets the active `env_id` in app state — all subsequent API calls include it where required
4. Creates a new environment if none exist via `POST /api/v1/environments`

## What env_id is used for

| Page / flow | How env_id is used |
|---|---|
| Dashboard | Filters `GET /api/v1/dashboard/activity?env_id=` |
| Pipeline list | Filters `GET /api/v1/pipelines?env_id=` (if supported) |
| Streaming wizard | Passed as `env_name` in the deployment request |
| Batch connection | Passed as `env_id` in batch connection create |
| Environments page | Create/list environments (`POST/GET /api/v1/environments`) |

The user never types or sees a raw UUID for `env_id` — they select an environment by name from the dropdown.

---

# 2. Dashboard

## Page goal

Give the user a landing page view of environments, pipeline health, recent activity, DQ health, alert state, and cost.

## APIs present in the reference

- `GET /api/v1/dashboard/summary`
- `GET /api/v1/dashboard/activity`
- `GET /api/v1/pipelines/{pipeline_id}/health`
- `GET /api/v1/pipelines`
- `GET /api/v1/pipelines/{pipeline_id}`
- `GET /api/v1/pipelines/{pipeline_id}/runs`
- `GET /api/v1/pipelines/{pipeline_id}/runs/{run_id}`
- `GET /api/v1/pipelines/{pipeline_id}/metrics`
- `GET /api/v1/pipelines/{pipeline_id}/cost`
- `GET /api/v1/environments`

## What this page can show

- top summary cards for total pipelines, active pipelines, recent failures, DQ pass rate, cost this week, and active alerts
- environment switcher from `GET /api/v1/environments`
- recent activity feed from `GET /api/v1/dashboard/activity`
- pipeline list with state, type, last run status, and last deployment info
- pipeline detail health card from `GET /api/v1/pipelines/{pipeline_id}/health`
- run history and pipeline metrics charts from runs and metrics endpoints
- cost trend and predicted cost from `GET /api/v1/pipelines/{pipeline_id}/cost`

## What can be added to the page

- dashboard cards by environment
- recent failed runs widget
- recent DQ warning widget
- top-cost pipelines widget
- pipeline health drawer on row click
- shortcuts to open DQ, alerts, batch review, or pipeline edit pages

## Important note

In `api-reference.md`, the endpoint catalog marks the dashboard endpoints as pending, but detailed request and response shapes are already defined. UI design can proceed against those shapes, but implementation status should be confirmed against backend code before wiring the real page.

---

# 3. Profile

## Page goal

Let the user view account information and manage password if the account uses email login.

## APIs present

- `GET /api/v1/users/{user_id}`
- `PATCH /api/v1/users/{user_id}/password`

## What this page can show

- display name
- email
- avatar
- login type
- account creation time
- last login time
- account active status

## What this page can do

- load user profile on page open
- allow password change for email/password users
- hide or disable password change for Google OAuth users

## Profile load payload usage

The page reads the standard user object returned by `GET /api/v1/users/{user_id}` and should use `login_type` to decide whether password editing is allowed.

## Password change payload

```json
{
  "new_password": "newS3cur3P@ss"
}
```

---

# 4. Data Quality Section

## Page goal

Provide a dedicated DQ area where users can browse rules, edit mappings, and inspect DQ results and DQ run history outside the wizard.

## APIs present in the reference

- `GET /api/v1/dq/rules`
- `POST /api/v1/dq/mappings`
- `GET /api/v1/dq/mappings`
- `PUT /api/v1/dq/mappings/{mapping_id}`
- `DELETE /api/v1/dq/mappings/{mapping_id}`
- `GET /api/v1/dq/results`
- `POST /api/v1/dq/runs`
- `GET /api/v1/dq/runs`

## Sub-pages

- DQ rules catalog
- DQ mapping editor
- DQ results viewer
- DQ run history

## What this section can show

- catalog of available DQ rules by `job_type`
- current mappings for a streaming pipeline, batch table, or dataset
- inherited dataset-level rules for batch tables
- pass/fail counts and failure details from `GET /api/v1/dq/results`
- DQ run timeline from `GET /api/v1/dq/runs`

## What this section can do

- add one or more mappings to a pipeline or table
- edit mapping config and enabled state
- remove mappings
- filter results by date range and rule code
- compare DQ health across streaming and batch assets

## Suggested page breakdown

- `DQ Catalog`: backed by `GET /api/v1/dq/rules`
- `DQ Config`: backed by `GET/POST/PUT/DELETE /api/v1/dq/mappings`
- `DQ Results`: backed by `GET /api/v1/dq/results`
- `DQ History`: backed by `GET /api/v1/dq/runs`

## Implementation status

All DQ endpoints listed above are implemented in `ui/backend/app/main.py`:

- `GET /api/v1/dq/rules` — returns rule catalog filtered by `job_type`
- `POST /api/v1/dq/mappings` — creates one or more rule mappings
- `GET /api/v1/dq/mappings` — lists mappings filtered by `streaming_pipeline_id` or `table_config_id`
- `PUT /api/v1/dq/mappings/{mapping_id}` — updates config or enabled flag
- `DELETE /api/v1/dq/mappings/{mapping_id}` — removes a mapping
- `GET /api/v1/dq/results` — lists `dq_run_log` rows (per-rule outcomes)
- `POST /api/v1/dq/runs` — queues an on-demand DQ run for a batch table
- `GET /api/v1/dq/runs` — aggregated run summaries grouped by `streaming_run_id` / `dag_run_id`

---

# 5. Alerts Section

## Page goal

Provide a dedicated place to view and edit alert policies per pipeline and eventually show currently firing alerts.

## APIs present in the reference

- `GET /api/v1/pipelines/{pipeline_id}/alerts`
- `PUT /api/v1/pipelines/{pipeline_id}/alerts`
- `GET /api/v1/dashboard/summary`
- `GET /api/v1/dashboard/activity`
- `GET /api/v1/pipelines/{pipeline_id}/health`

## What this section can show

- alert policies configured for a selected pipeline
- recipients and notification groups
- slack webhook presence
- threshold values for each alert type
- alert-firing counts from dashboard or pipeline health APIs once those are implemented

## Supported alert types from the reference

- `job_failure`
- `dq_failure_rate`
- `no_events`
- `lag_threshold`
- `cost_spike`

## What this section can do

- replace the full alert policy array for a pipeline
- enable or disable specific alert types
- configure recipients, notification groups, and slack webhook
- configure per-alert thresholds

## Primary save payload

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
    }
  ]
}
```

---

# 6. Streaming Flow

## Step 1: Source Credentials

### Goal

Collect the minimal source connection details needed from the user.

### UI fields

- `aws_region`
- `sqs_queue_url`

### Authentication model

The UI should not ask the user for raw AWS access keys for the streaming source connection.

The connection is expected to use OIDC-based role assumption. The user-facing flow only collects:

- `aws_region`
- `sqs_queue_url`

The OIDC role configuration is platform or connector metadata, not an end-user form field in the standard pipeline wizard.

### Admin-only runtime defaults

These should not be collected from the user in the first-step wizard form:

- `sqs_batch_size`
- `sqs_wait_time_seconds`
- `sqs_visibility_timeout`

They are pipeline runtime defaults and should be exposed only in an admin or advanced settings surface.

### API

No API call is required just to enter this step.

### Saved checkpoint

```json
{
  "streaming": {
    "current_step": "source_credentials",
    "source": {
      "aws_region": "eu-north-1",
      "sqs_queue_url": "https://sqs...."
    }
  }
}
```

### Current backend status

Supported as input fields, but not persisted as a draft by a dedicated endpoint.

### Approximation needed

Checkpoint only in UI/script until final deployment or later save step.

---

## Step 2: Validate Source Connection

### Goal

Validate SQS queue accessibility using OIDC-based auth.

### API

Primary UI path:

- `POST /api/v1/streaming/connectors/validate`

Legacy-compatible path:

- `POST /api/v1/validate/source/sqs`

### Payload

```json
{
  "auth_method": "oidc",
  "aws_region": "eu-north-1",
  "sqs_queue_url": "https://sqs.eu-north-1.amazonaws.com/123456789012/my-queue",
  "aws_oidc_role_arn": "arn:aws:iam::123456789012:role/gcp-sqs-role"
}
```

### Success output used by UI

- validation status
- normalized queue details if returned

### Saved checkpoint

```json
{
  "streaming": {
    "current_step": "contract_selection",
    "source_validation": {
      "validated": true,
      "validated_at": "2026-04-04T10:00:00Z"
    }
  }
}
```

### Current backend status

Both validation endpoints are implemented. `SourceValidationRequest` defaults `auth_method = "oidc"`. `ConnectorValidationRequest` (used by the primary UI path `/streaming/connectors/validate`) also defaults `auth_method = "oidc"` and supports `connector_type`, currently `aws_sqs_source`.

For OIDC validation, `aws_oidc_role_arn` resolves in this order:
1. request body
2. `platform_config.streaming-sqs-aws-oidc-role-arn`
3. legacy `platform_config.aws_oidc_role_arn`
4. runtime env var `STREAMING_SQS_AWS_OIDC_ROLE_ARN`
5. legacy runtime env var `AWS_OIDC_ROLE_ARN`

The legacy `/validate/source/sqs` endpoint should be treated as backward-compatible. The UI should prefer `/streaming/connectors/validate`.

---

## Step 3: Data Contract Selection

### Goal

Let the user pick the contract that defines the event schema used by the pipeline. Selecting the contract first allows the dedupe step (step 4) to present the contract's field list for field selection.

### APIs

- `GET /api/v1/streaming/contracts/catalog`
- `GET /api/v1/streaming/contracts/catalog/{service_name}`

### UI behavior

1. load catalog of service names
2. user selects a service
3. load its full contract/schema

### Saved checkpoint

```json
{
  “streaming”: {
    “current_step”: “dedupe_fields”,
    “contract”: {
      “service_name”: “orders-service”,
      “schema”: {
        “type”: “object”,
        “properties”: {}
      }
    }
  }
}
```

### Current backend status

Read APIs are implemented.

### Approximation needed

There is no dedicated “attach selected contract to draft pipeline” endpoint before deployment. Existing backend models support contract updates only through `PATCH /api/v1/pipelines/{pipeline_id}` after pipeline creation.

---

## Step 4: Deduping Configuration

### Goal

Let the user select one or more source/event fields for deduping and related event identity settings. Fields shown here can be driven by the contract schema selected in step 3.

### UI fields

- compulsory `event_id_path` -- select only one field.
- optional `dedupe_id_path` as a list of field paths
- optional `event_time_path`- one column
<!-- - optional `generate_event_id`
- optional `event_id_strategy` -->
- optional `dedupe_window_seconds` user have to give a number 

### API

No dedicated pre-deploy save endpoint today.

This config is currently expressible via:

- `PATCH /api/v1/pipelines/{pipeline_id}` after a pipeline exists

### Intended payload shape

```json
{
  “dedupe_id_path”: [“payload.order_id”, “payload.updated_at”],
  “event_id_path”: “payload.event_id”,
  “event_time_path”: “payload.event_time”,
  “generate_event_id”: false,
  “event_id_strategy”: “sha256”,
  “dedupe_window_seconds”: 7200
}
```

### Saved checkpoint

```json
{
  “streaming”: {
    “current_step”: “sink_credentials”,
    “dedupe”: {
      “dedupe_id_path”: [“payload.order_id”, “payload.updated_at”],
      “event_id_path”: “payload.event_id”,
      “event_time_path”: “payload.event_time”,
      “generate_event_id”: false,
      “event_id_strategy”: “sha256”,
      “dedupe_window_seconds”: 7200
    }
  }
}
```

### Current backend status

Backend supports these fields in pipeline update models, but there is no pre-deployment draft-save endpoint.

### Approximation needed

Store this only in checkpoint/UI state until final save or until a new draft endpoint exists.

---

## Step 5: Sink Credentials

### Goal

Collect sink details for one or more sinks.

### UI fields

For Pub/Sub:
- `gcp_project_id`
- `topic_id`

For BigQuery:
- `bq_project_id`
- `dataset_id`
- `table_id`
- `location`

### API

No API call required to enter the values.

### Saved checkpoint

```json
{
  “streaming”: {
    “current_step”: “validate_sink”,
    “sinks”: {
      “pubsub”: {
        “enabled”: true,
        “config”: {
          “gcp_project_id”: “atg-event-streaming-platform”,
          “topic_id”: “orders-topic”
        }
      },
      “bigquery”: {
        “enabled”: true,
        “config”: {
          “bq_project_id”: “atg-event-streaming-platform”,
          “dataset_id”: “stream_dataset”,
          “table_id”: “orders_events”,
          “location”: “asia-south1”
        }
      }
    }
  }
}
```

### Current backend status

Supported as final deployment inputs and pipeline-update inputs.

---

## Step 6: Validate Sink Connection

### Goal

Validate each selected sink independently.

### API

`POST /api/v1/validate/sinks`

### Payload examples

Pub/Sub only:

```json
{
  “pubsub”: {
    “gcp_project_id”: “atg-event-streaming-platform”,
    “topic_id”: “orders-topic”
  }
}
```

BigQuery only:

```json
{
  “bigquery”: {
    “bq_project_id”: “atg-event-streaming-platform”,
    “dataset_id”: “stream_dataset”,
    “table_id”: “orders_events”,
    “location”: “asia-south1”
  }
}
```

Both:

```json
{
  “pubsub”: {
    “gcp_project_id”: “atg-event-streaming-platform”,
    “topic_id”: “orders-topic”
  },
  “bigquery”: {
    “bq_project_id”: “atg-event-streaming-platform”,
    “dataset_id”: “stream_dataset”,
    “table_id”: “orders_events”,
    “location”: “asia-south1”
  }
}
```

### Saved checkpoint

```json
{
  “streaming”: {
    “current_step”: “field_dq”,
    “sink_validation”: {
      “pubsub”: { “validated”: true },
      “bigquery”: { “validated”: true }
    }
  }
}
```

### Current backend status

Implemented.

---

## Step 7: Field-Level DQ Mapping

### Goal

Allow the user to pick DQ checks per contract field.

### Intended APIs

- `GET /api/v1/dq/rules?job_type=streaming` — list available DQ rules (returns catalog filtered to streaming rules)
- `POST /api/v1/dq/mappings` — save DQ mappings for this streaming pipeline (use `streaming_pipeline_id` once the pipeline is created)

### Desired payload shape

```json
{
  "mappings": [
    {
      "pipeline_id": "<future pipeline id or draft id>",
      "rule_id": "uuid-null-check",
      "column_name": "order_id",
      "config": {}
    },
    {
      "pipeline_id": "<future pipeline id or draft id>",
      "rule_id": "uuid-regex-check",
      "column_name": "customer_email",
      "config": {
        "pattern": "^[^@]+@[^@]+\\.[^@]+$"
      }
    }
  ]
}
```

### Saved checkpoint

```json
{
  "streaming": {
    "current_step": "alerts",
    "dq": {
      "field_rules": [
        {
          "column_name": "order_id",
          "rule_id": "uuid-null-check",
          "config": {}
        }
      ]
    }
  }
}
```

### Current backend status

Both endpoints are implemented. The UI can wire them directly.

The `POST /api/v1/dq/mappings` request body uses `streaming_pipeline_id` (not `pipeline_id`). The pipeline must be created before mappings are saved — the UI should collect DQ selections during the wizard and submit them in a batch call immediately after the pipeline creation step returns a `pipeline_id`.

```json
{
  "mappings": [
    {
      "streaming_pipeline_id": "<pipeline_id from creation response>",
      "rule_id": "uuid-null-check",
      "column_name": "order_id",
      "config": {}
    }
  ]
}
```

---

## Step 8: Alerting Configuration

### Goal

Let the user optionally define pipeline alerts and recipients.

### Intended API

After pipeline exists:

- `PUT /api/v1/pipelines/{pipeline_id}/alerts`

### Intended payload shape

```json
{
  "job_failure": true,
  "dq_failure": true,
  "daily_summary": false,
  "notification_groups": [
    {
      "name": "ops-team",
      "emails": ["ops@example.com", "owner@example.com"]
    }
  ]
}
```

### Saved checkpoint

```json
{
  "streaming": {
    "current_step": "deploy",
    "alerts": {
      "job_failure": true,
      "dq_failure": true,
      "daily_summary": false,
      "notification_groups": [
        {
          "name": "ops-team",
          "emails": ["ops@example.com"]
        }
      ]
    }
  }
}
```

### Current backend status

Alert APIs exist for existing pipelines, not for draft/pre-deploy flows.

### Approximation needed

Save in checkpoint/UI state, then apply after pipeline creation if the alert API is available.

---

## Step 9: Start Deployment

### Goal

Create and deploy the streaming pipeline.

### APIs

- optional bucket pre-step:
  `POST /api/v1/storage/buckets/ensure`
- create deployment:
  `POST /api/v1/deployments`
- poll:
  `GET /api/v1/deployments/{deployment_id}`

### Current payload supported by backend

```json
{
  "deployment_id": "deploy-123",
  "project_id": "atg-event-streaming-platform",
  "region": "asia-south1",
  "location": "asia-south1",
  "aws_region": "eu-north-1",
  "aws_sqs_queue_url": "https://sqs....",
  "runtime_mode": "cloud_function",
  "pubsub_topic_name": "orders-topic",
  "bq_project_id": "atg-event-streaming-platform",
  "bq_dataset_id": "stream_dataset",
  "bq_table_id": "orders_events",
  "source_bucket_name": "my-bucket",
  "scheduler_cron": "*/5 * * * *",
  "scheduler_timezone": "UTC",
  "created_by": "ui"
}
```

### Deployment endpoint — current unified shape

`DeploymentRequest` accepts all wizard selections in a single request:

- `auth_method = "oidc"` (default) — no raw AWS keys needed in the standard UI flow
- `runtime_mode` — `dataflow` or `cloud_function`
- `contract` — `ContractConfig` (service_name, contract_schema, service_identifier_field, service_identifier_value)
- `dedupe_policy` — `DedupePolicy` (dedupe_id_path, event_id_path, event_time_path, etc.)
- `dq_mappings` — list of `DQMappingInput` (rule_id, column_name, config per rule)
- `alert_configs` — list of `AlertConfigInput`

All fields are optional. Omitting them falls back to platform defaults. The UI can collect wizard state across all steps and submit it atomically at the deploy step.

The UI should not ask for raw AWS keys. The AWS OIDC role ARN and the Dataflow Flex Template path are platform-managed values; the UI should not ask the user for either.

Sink rules by runtime mode:
- `runtime_mode=cloud_function`: Pub/Sub and/or BigQuery are allowed sinks
- `runtime_mode=dataflow`: BigQuery is the only allowed user sink; Pub/Sub user sinks are rejected

### Saved checkpoint

```json
{
  "streaming": {
    "current_step": "deploying",
    "deployment": {
      "deployment_id": "deploy-123",
      "status": "RUNNING"
    }
  }
}
```

On completion:

```json
{
  "streaming": {
    "current_step": "completed",
    "deployment": {
      "deployment_id": "deploy-123",
      "status": "SUCCEEDED"
    },
    "pipeline": {
      "pipeline_id": "uuid-if-known"
    }
  }
}
```

---

## Streaming Summary Of Missing/Approximate Backend Support

### Implemented and usable now

- source validation (OIDC and static key paths)
- sink validation (Pub/Sub and BigQuery)
- contract catalog read
- DQ rule catalog (`GET /api/v1/dq/rules?job_type=streaming`)
- DQ mapping CRUD (`POST/GET/PUT/DELETE /api/v1/dq/mappings`)
- bucket ensure/list
- deployment create/poll — accepts contract, dedupe, DQ mappings, and alert configs in a single request
- existing-pipeline alert APIs
- existing-pipeline metadata update APIs

### Missing or not aligned with intended UI

- no draft pipeline create/save endpoint before deployment — wizard state must be held client-side until the deploy step
- no pre-deploy contract attach endpoint — contract is applied at deploy time via `DeploymentRequest.contract` or post-create via `PATCH /api/v1/pipelines/{id}`
- no pre-deploy alert save endpoint — collect in wizard, apply via `PUT /api/v1/pipelines/{pipeline_id}/alerts` immediately after the deploy step returns `pipeline_id`

---

# 2. Batch Flow

## Step 1: Source Credentials

### Goal

Collect relational source connection details.

### UI fields

- `name` — friendly display name for the connection
- `db_type` — `postgres` | `mysql` | `mssql` (drives JDBC driver resolution)
- `jdbc_url` — JDBC connection string (host, port, database encoded)
- `username`
- `secret_ref` — Secret Manager resource path for the password

`env_id` is sourced from the global environment selector (see §1b) — the user never enters it.

`driver_class` and `driver_jar_gcs` are **not collected from the user**. They are resolved from the platform JDBC driver config at DAG generation time, keyed by `db_type`. See `JDBC_DRIVER_CONFIG` in `batch/dag_generator/generate_dags.py`.

### API

No API call required just to fill the form.

### Saved checkpoint

```json
{
  "batch": {
    "current_step": "validate_source",
    "connection": {
      "name": "orders-rds",
      "db_type": "postgres",
      "jdbc_url": "jdbc:postgresql://127.0.0.1:5434/app_db",
      "username": "dbadmin",
      "secret_ref": "batch-rds-db-password"
    }
  }
}
```

---

## Step 2: Validate Source Connection

### Goal

Validate DB connectivity before discovery.

### API

`POST /api/v1/validate/source/db`

### Payload

```json
{
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://127.0.0.1:5434/app_db",
  "username": "dbadmin",
  "secret_ref": "batch-rds-db-password"
}
```

### Saved checkpoint

```json
{
  "batch": {
    "current_step": "discover_tables",
    "source_validation": {
      "validated": true
    }
  }
}
```

### Current backend status

Implemented.

---

## Step 3: Discover Schemas And Tables

### Goal

Load schemas and tables from the source DB so the user can choose extraction scope.

### API sequence

1. `POST /api/v1/batch/connections`
2. `GET /api/v1/batch/connections/{connection_id}/tables`

### Create connection payload

```json
{
  "env_id": "uuid",
  "name": "orders-rds",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://127.0.0.1:5434/app_db",
  "driver_class": "org.postgresql.Driver",
  "driver_jar_gcs": "gs://.../postgresql.jar",
  "username": "dbadmin",
  "secret_ref": "batch-rds-db-password"
}
```

### State produced

- `connection_id`
- table inventory

### Saved checkpoint

```json
{
  "batch": {
    "current_step": "table_selection",
    "connection": {
      "connection_id": "uuid"
    },
    "discovery": {
      "tables": [
        {
          "schema": "public",
          "table_name": "orders",
          "row_count": 100000
        }
      ]
    }
  }
}
```

### Current backend status

Implemented.

---

## Step 4: Table Selection And Load Design

### Goal

Let the user choose which tables to extract and define load behavior for each.

### UI fields per selected table

- `source_schema`
- `source_table`
- `load_type`
- `scd_type` if incremental
- schedule for full load
- schedule for incremental load
- target BigQuery identifiers

### Important product requirement

You want the UI to support:

- full load and/or incremental for a table
- separate schedule per load type

### Current backend reality

The current batch job model is job-centric and assumes one job grouping with a single `load_type` and `schedule` per job:

- `POST /api/v1/batch/jobs`
- `BatchJobRequest.load_type`
- `BatchJobRequest.schedule`

### Current APIs involved

- optional conflict check:
  `POST /api/v1/batch/connections/{connection_id}/tables/conflicts`
- create job:
  `POST /api/v1/batch/jobs`

### Current job payload

```json
{
  "env_id": "uuid",
  "name": "orders-batch-job",
  "load_type": "INCREMENTAL",
  "schedule": "0 2 * * *",
  "service_account": "sa@project.iam.gserviceaccount.com",
  "dataflow_region": "asia-south1",
  "temp_bucket": "gs://.../temp",
  "dataflow_template_gcs_path": "gs://dataflow-templates-asia-south1/latest/flex/Jdbc_to_BigQuery_Flex",
  "machine_type": "n2-standard-4",
  "num_workers": 2,
  "max_workers": 10,
  "created_by": "ui"
}
```

### Approximation needed

The current backend cannot represent “one table with both full and incremental schedules” in a single direct UI abstraction. The nearest approximation is:

- create separate jobs for separate load/schedule combinations
- attach tables into the appropriate job

### Saved checkpoint

```json
{
  "batch": {
    "current_step": "column_config",
    "job_design": {
      "jobs": [
        {
          "job_id": "uuid",
          "load_type": "INCREMENTAL",
          "schedule": "0 2 * * *"
        }
      ],
      "selected_tables": [
        {
          "source_schema": "public",
          "source_table": "orders",
          "job_id": "uuid",
          "load_type": "INCREMENTAL",
          "scd_type": "SCD1"
        }
      ]
    }
  }
}
```

---

## Step 5: Column Config, Watermark, Filters, DQ

### Goal

For each selected table, show columns and collect table-level and column-level settings.

### API sequence

1. `GET /api/v1/batch/connections/{connection_id}/tables/{table}/columns`
2. optional `POST /api/v1/validate/batch/table-config` — validate load_type, watermark column, SCD2 config before saving
3. optional `POST /api/v1/batch/bq/tables/ensure`
4. `POST /api/v1/batch/table-configs`
5. `GET /api/v1/batch/table-configs/{table_config_id}/columns`
6. `PATCH /api/v1/batch/column-configs/{table_config_id}`
7. optional `POST /api/v1/batch/table-configs/{table_config_id}/refresh-schema` — diff live source schema vs stored columns, surfaces additions/removals/type changes, writes to `batch_schema_change_log`

### UI fields per column

- `is_primary_key`
- `is_nullable`
- `is_partition_key`
- column-level DQ checks

### UI fields per table

- `filter_condition`
- `incremental_column`
- `incremental_default`
- `incremental_bq_aggr`
- `merge_key`
- table-level DQ checks

### Table-config payload

```json
{
  "job_id": "uuid",
  "connection_id": "uuid",
  "tables": [
    {
      "source_schema": "public",
      "source_table": "orders",
      "bq_project": "atg-event-streaming-platform",
      "bq_dataset": "stream_dataset",
      "bq_table": "orders",
      "bq_staging_dataset": "stream_dataset_stg",
      "load_type": "INCREMENTAL",
      "scd_type": "SCD1",
      "merge_key": "order_id",
      "incremental_column": "updated_at",
      "incremental_bq_aggr": "",
      "incremental_default": "197001010000",
      "filter_condition": "status <> 'DELETED'"
    }
  ]
}
```

### Column refresh payload

```json
{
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
```

### DQ configuration

For column-level and table-level DQ checks, use the DQ mapping CRUD endpoints:

- `GET /api/v1/dq/rules?job_type=batch` — load available batch rules
- `POST /api/v1/dq/mappings` — save one or more rule mappings; use `table_config_id` (not `streaming_pipeline_id`) for batch tables

The pipeline/table must exist before DQ mappings are saved. Collect DQ selections during the wizard and submit them in a batch `POST /api/v1/dq/mappings` call after the table-config step completes and `table_config_id` is known.

```json
{
  "mappings": [
    {
      "table_config_id": "<table_config_id from creation response>",
      "rule_id": "uuid-null-check",
      "column_name": "order_id",
      "config": {}
    }
  ]
}
```

### Saved checkpoint

```json
{
  "batch": {
    "current_step": "alerts",
    "tables": [
      {
        "table_config_id": "uuid",
        "source_schema": "public",
        "source_table": "orders",
        "merge_key": "order_id",
        "incremental_column": "updated_at",
        "filter_condition": "status <> 'DELETED'",
        "columns": [
          {
            "column_name": "order_id",
            "is_primary_key": true,
            "is_nullable": false,
            "is_partition_key": false,
            "dq_rules": []
          }
        ],
        "table_dq_rules": []
      }
    ]
  }
}
```

---

## Step 6: Alerts

### Goal

Collect optional alert settings for the batch pipeline or per-table runs.

### Intended API

After pipeline exists:

- `PUT /api/v1/pipelines/{pipeline_id}/alerts`

### Current status

There is no pre-save batch alert flow before finalization in the wizard.

### Approximation needed

Store alert config in checkpoint/UI state and apply post-save if alert APIs are available.

---

## Step 7: Review And Save

### Goal

Persist the batch pipeline configuration and optionally generate/deploy DAGs.

### Current API sequence

1. `POST /api/v1/batch/jobs/{job_id}/finalize`
2. `POST /api/v1/batch/dags/generate`
3. optional `GET /api/v1/batch/dags/{job_id}/files`

### Finalize payload

```json
{
  "added_table_count": 1
}
```

### DAG generation payload

```json
{
  "job_id": "uuid",
  "deploy": true,
  "gcp_project_id": "atg-event-streaming-platform",
  "composer_dags_bucket": "gs://.../dags"
}
```

### Saved checkpoint

```json
{
  "batch": {
    "current_step": "completed",
    "jobs": [
      {
        "job_id": "uuid",
        "finalized": true,
        "dags_generated": true,
        "dags_deployed": true
      }
    ]
  }
}
```

### Current backend status

Implemented for current job-centric flow.

---

## Batch Summary Of Missing/Approximate Backend Support

### Implemented and usable now

- source DB validation
- connection create
- schema/table discovery
- source column discovery
- conflict check
- batch job create
- table-config save
- column refresh
- `POST /api/v1/validate/batch/table-config` — pre-save validation (load_type, watermark, SCD2)
- `POST /api/v1/batch/table-configs/{id}/refresh-schema` — live schema diff + `batch_schema_change_log` writes
- DQ rule catalog (`GET /api/v1/dq/rules?job_type=batch`) and DQ mapping CRUD (`POST/GET/PUT/DELETE /api/v1/dq/mappings`)
- finalize
- DAG generation/deploy
- trigger and trigger-status

### Missing or not aligned with intended UI

- no real batch frontend wizard exists today
- current backend groups jobs by one `load_type` and one `schedule`, which does not directly match “same table can have both full and incremental schedules” — workaround: create separate jobs per load type/schedule combination
- no draft-save API for partially configured batch wizards
- no pre-save alert configuration API in the batch wizard flow — collect in wizard, apply via `PUT /api/v1/pipelines/{pipeline_id}/alerts` after finalize

---

# 3. Proposed Shared Checkpoint File Shape

This is the recommended checkpoint structure for a UI-driven script or local wizard-state file.

```json
{
  "version": 1,
  "flow_type": "streaming",
  "current_step": "field_dq",
  "updated_at": "2026-04-04T10:00:00Z",
  "streaming": {
    "source": {},
    "source_validation": {},
    "dedupe": {},
    "sinks": {},
    "sink_validation": {},
    "contract": {},
    "dq": {},
    "alerts": {},
    "deployment": {}
  },
  "batch": {
    "connection": {},
    "source_validation": {},
    "discovery": {},
    "job_design": {},
    "tables": [],
    "alerts": {},
    "save": {}
  }
}
```

## Resume rule

- if a step has valid saved data but has not been validated, reopen that step
- if a step has been validated or completed, move to the next incomplete step
- if deployment/save is in progress, poll status before allowing edits

---

# 4. Recommended Backend Additions

Remaining items to match the intended UI cleanly:

1. Draft pipeline save for streaming and batch — wizard state is currently held client-side until deploy
2. Draft-scoped contract attachment — currently applied at deploy time via `DeploymentRequest.contract` or post-create via `PATCH /api/v1/pipelines/{id}`; a dedicated pre-deploy draft attach is not yet supported
3. ~~DQ rule catalog and DQ mapping CRUD~~ — **done**: `GET /api/v1/dq/rules`, `POST/GET/PUT/DELETE /api/v1/dq/mappings`
4. Draft-scoped alert config save — currently alerts are applied post-create only
5. ~~A unified “final submit” endpoint that consumes all wizard state~~ — **done**: `POST /api/v1/deployments` (`DeploymentRequest`) accepts contract, dedupe, DQ mappings, and alert configs atomically
6. For batch, a model that can represent one source table → multiple extraction modes/schedules

---

# 5. Immediate Script Implication

If the test/deployment script is meant to simulate the UI **now**, then:

- streaming can fully simulate source validation (OIDC), sink validation, contract selection, DQ mapping, and deployment — all in a single `POST /api/v1/deployments` call with contract/dedupe/dq/alerts fields populated
- streaming alert config can be submitted atomically at deploy time via `alert_configs` in `DeploymentRequest`, or post-create via `PUT /api/v1/pipelines/{id}/alerts`
- batch can simulate source validation, discovery, table selection, table-config create, validate (pre-save), column refresh, refresh-schema, DQ mapping, finalize, and DAG generation
- batch per-table alert config must be applied post-finalize via `PUT /api/v1/pipelines/{pipeline_id}/alerts`
- batch multi-schedule-per-table (e.g. same table with both full and incremental on different schedules) must still be approximated by creating separate jobs
