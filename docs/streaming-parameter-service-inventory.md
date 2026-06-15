# Streaming Parameter and Service Inventory

This file lists parameters, service names, and notable literal/default values currently used across:

- Bootstrap script (`scripts/bootstrap_streaming_control_plane.sh`)
- Frontend (`extraction/src/streaming/frontend/src/features/pipeline/pages/DeployPage.jsx`, `.../pipelineSlice.js`)
- Backend (`extraction/src/streaming/backend/app/main.py`, `.../models.py`, `.../services/*.py`)

## 1) Bootstrap Script: Constants and Defaults

### Core constants (script-level)

- `CONTROL_PLANE_WORKSPACE = "control-plane"`
- `PIPELINE_WORKSPACE = "pipeline"`
- `CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID = "sa-streaming-control-build"`
- `ORCHESTRATOR_VPC_CONNECTOR_NAME = "strm-orch-conn"`
- `ORCHESTRATOR_SERVICE_NAME = "streaming-orchestrator"` (default fallback)
- `FRONTEND_SERVICE_NAME = "streaming-ui"` (default fallback)
- `ORCHESTRATOR_USE_VPC_CONNECTOR = "true"`
- `CREATE_ORCHESTRATOR_VPC_CONNECTOR = "true"`

### Project-derived naming now used by script

- Control-plane service names default to project-scoped deterministic values:
  - orchestrator: `streaming-orchestrator-<project_prefix>`
  - frontend: `streaming-ui-<project_prefix>`
- `<project_prefix>` is a sanitized lowercase prefix of `project_id` (up to 20 chars).
- `<pipeline_prefix>` defaults to `<project_prefix>-pipeline` and is prompted/stored by bootstrap.
- These values are prompted and then written to tfvars:
  - `project_prefix`
  - `pipeline_prefix`
  - `orchestrator_service_name`
  - `frontend_service_name`
- Result: same project gets stable UI/backend Cloud Run service names across runs.

### Terraform values written by script (with current literals/defaults)

- `sql_user_password = "REPLACE_ME_SECURELY"` (placeholder in generated tfvars)
- `aws_sqs_queue_url = "https://sqs.<region>.amazonaws.com/<account>/<queue>"` (placeholder)
- `aws_region = "ap-south-1"`
- `function_name = "<pipeline_prefix>-event-streaming-platform-fn"`
- `source_bucket_name = ""`
- `source_object_name = "artifacts/code.zip"`
- `source_zip_path = "../export/code.zip"`
- `aws_access_key_token = ""`
- `aws_secret_key_token = ""`
- `aws_token_signing_key = ""`
- `deploy_control_plane = true|false` (depends on action)
- `deploy_pipeline = true|false` (depends on action)
- `orchestrator_enabled = true`
- `frontend_enabled = true`
- `allow_unauthenticated_orchestrator = false`
- `allow_unauthenticated_frontend = true`
- `scheduler_enabled = true`
- `scheduler_paused = true`
- `scheduler_job_name = "<pipeline_prefix>-event-streaming-platform-job"`
- `source_bucket_name = ""` (destroy files)
- `source_zip_path = ""` (destroy files)

### Cloud Run service operations in script

- Scale up: `gcloud run services update <service> --min-instances=1`
- Scale down: `gcloud run services update <service> --min-instances=0`
- Services targeted:
  - `streaming-orchestrator`
  - `streaming-ui`

## 2) Frontend: Deploy Payload and Defaults

### Redux source config defaults (`pipelineSlice.js`)

- `aws_access_key_id = ""`
- `aws_secret_access_key = ""`
- `region = ""`
- `queue_url = ""`
- `queue_name = ""`
- `account_id = ""`
- `use_queue_url = true`

### Redux sink config defaults (`pipelineSlice.js`)

- `gcp_project_id = ""`
- `topic_id = ""`
- `bq_project_id = ""`
- `dataset_id = ""`
- `table_id = ""`
- `location = ""`

### Deploy payload fields currently sent (`DeployPage.jsx`)

- `deployment_id = "deploy-" + timestamp base36`
- `project_id = sinkConfig.bq_project_id | sinkConfig.gcp_project_id`
- `region = sinkConfig.location || "europe-west1"`
- `location = sinkConfig.location || "europe-west1"`
- `aws_region = sourceConfig.region`
- `aws_sqs_queue_url = sourceConfig.queue_url`
- `aws_access_key_id = sourceConfig.aws_access_key_id`
- `aws_secret_access_key = sourceConfig.aws_secret_access_key`
- `pubsub_topic_name = sinkConfig.topic_id | null`
- `bq_dataset_id = sinkConfig.dataset_id | null`
- `bq_table_id = sinkConfig.table_id | null`
- `terraform_deployer_member = ""` (currently hardcoded empty)
- `aws_token_signing_key = ""` (currently hardcoded empty)
- `sql_user_password = ""` (currently hardcoded empty)
- `source_bucket_name = ""` (currently hardcoded empty)
- `created_by = localStorage.user_email || "admin"`

### Frontend deployment endpoint constant

- `API_ENDPOINTS.DEPLOYMENTS.DEPLOY = "/deployments"`

## 3) Backend: API Models and Defaults

### `SourceValidationRequest`

- `aws_region`
- `sqs_queue_url` / `sqs_queue_name`
- `aws_access_key_id` or `aws_access_key_secret_id`
- `aws_secret_access_key` or `aws_secret_access_key_secret_id`
- `gcp_project_id` (optional unless secret IDs are used)

### `DeploymentRequest` (main deploy API input)

- IDs/placement: `deployment_id`, `project_id`, `region`, `location`
- Prefixes: `project_prefix` (optional), `pipeline_prefix` (optional)
- Terraform member: `terraform_deployer_member`
- Runtime/function input field: `function_name` (if omitted, backend derives `<pipeline_prefix>-event-streaming-platform-fn`)
- Source artifact: `source_bucket_name`, `source_object_name = "artifacts/code.zip"`, `source_zip_path = "../export/code.zip"`
- AWS source: `aws_region`, `aws_sqs_queue_url`
- AWS auth: value or secret-id pair for access/secret keys
- Optional signing key: `aws_token_signing_key` / `aws_token_signing_key_secret_id`
- Sink: `pubsub_topic_name`, `bq_dataset_id`, `bq_table_id`
- SQL: `sql_user_password` / `sql_user_password_secret_id`, `sql_db_name = "pipeline_db"`, `sql_user_name = "pipeline_user"`
- Scheduler defaults: `scheduler_enabled=true`, `scheduler_paused=true`, `scheduler_cron="*/25 * * * *"`, `scheduler_timezone="Etc/UTC"`; if `scheduler_job_name` omitted, backend derives `<pipeline_prefix>-event-streaming-platform-job`
- Control-plane naming default: `orchestrator_service_name = "streaming-orchestrator"`
- Audit: `created_by`

### Other backend request models

- `SinkValidationRequest`:
  - `pubsub`: `gcp_project_id`, `topic_id`
  - `bigquery`: `bq_project_id`, `dataset_id`, `table_id`, `location`
- `EnsureBucketRequest`: `project_id`, `location`, `bucket_name`, `prefix = "streaming-source"`
- `SchemaApplyRequest`: `host`, `database = "pipeline_db"`, `user = "pipeline_user"`, `password`
- `StopCloudRunRequest`: `project_id`, `region`, `service_name`

## 4) Backend Environment Parameters

### DB connection

- Plain vars:
  - `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`
- Secret indirection vars:
  - `DB_HOST_SECRET_ID`, `DB_NAME_SECRET_ID`, `DB_USER_SECRET_ID`, `DB_PASSWORD_SECRET_ID`
- Secret project context:
  - `BACKEND_GCP_PROJECT_ID` or `GCP_PROJECT_ID`

### Feature toggles / gates

- `DB_SEED_ENABLED` (default now treated as `true`)
- `DEPLOYMENT_TEST_GATES_ENABLED` (default `true`)
- `DEPLOYMENT_TEST_COMMAND_POST_TERRAFORM` (optional override)
- `DEPLOYMENT_TEST_COMMAND_POST_DB_SEED` (optional override)

## 5) Service Names and Derived Names

### Explicit service names

- Cloud Run orchestrator service:
  - default fallback: `streaming-orchestrator`
  - project-derived default in bootstrap: `streaming-orchestrator-<project_prefix>`
- Cloud Run frontend service:
  - default fallback: `streaming-ui`
  - project-derived default in bootstrap: `streaming-ui-<project_prefix>`
- Scheduler job default (derived): `<pipeline_prefix>-event-streaming-platform-job`
- Function default (derived): `<pipeline_prefix>-event-streaming-platform-fn`

### Derived defaults used in backend

- SQL password secret (project-stable):
  - `<pipeline_prefix>-<project_id>-sql-user-password`
  - behavior: if secret exists, backend always reuses it (does not rotate on new pipeline deployments)
- AWS secret IDs (deployment-scoped when not explicitly provided):
  - `<pipeline_prefix>-<project_id>-<deployment_id>-aws-access-key-id`
  - `<pipeline_prefix>-<project_id>-<deployment_id>-aws-secret-access-key`
- Pipeline runtime names (if caller does not explicitly set them):
  - `function_name = <pipeline_prefix>-event-streaming-platform-fn`
  - `scheduler_job_name = <pipeline_prefix>-event-streaming-platform-job`
  - source bucket auto-create prefix: `<pipeline_prefix>-event-streaming-fn-codebase`

## 6) High-Risk Hardcoded/Placeholder Values To Review

- Frontend deploy payload currently sends empty strings for:
  - `terraform_deployer_member`
  - `aws_token_signing_key`
  - `sql_user_password`
  - `source_bucket_name`
- Frontend hardcoded location fallback:
  - `"europe-west1"`
- Bootstrap placeholder literals in generated tfvars:
  - `"REPLACE_ME_SECURELY"`
  - `"https://sqs.<region>.amazonaws.com/<account>/<queue>"`
