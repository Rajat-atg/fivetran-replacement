# Streaming Backend Orchestrator (FastAPI)

This service orchestrates pipeline deployment from the UI.

## APIs

**Infrastructure**
- `GET /health`
- `POST /api/v1/validate/source/sqs`
- `POST /api/v1/validate/sinks`
- `POST /api/v1/deployments`
- `GET /api/v1/deployments/{id}`
- `POST /api/v1/deployments/{id}/rollback`
- `POST /api/v1/storage/buckets/ensure`
- `GET /api/v1/storage/buckets`
- `POST /api/v1/schema/apply`
- `POST /api/v1/deployments/insert`
- `POST /api/v1/cloudrun/stop`

**Auth / login** — see [`docs/auth.md`](docs/auth.md) for full detail
- `POST /api/v1/auth/signup`
- `POST /api/v1/auth/login`
- `POST /api/v1/auth/oauth/google`
- `GET /api/v1/users/{user_id}`
- `PATCH /api/v1/users/{user_id}/password`

Deployment API behavior:
- `POST /api/v1/deployments` is asynchronous and returns immediately with queued/running status.
- Poll `GET /api/v1/deployments/{id}` for live stage/status updates until terminal state:
  - success: `status=SUCCEEDED`, `stage=COMPLETED`
  - failure: `status=FAILED`
- On deployment failure, backend runs guarded auto-rollback only when safety checks pass:
  - first deployment for the project, or
  - isolated pipeline workspace named as deployment id
- If safety checks fail, deployment is marked failed and manual rollback can be invoked via:
  - `POST /api/v1/deployments/{id}/rollback`

## Responsibilities

- Validate source (AWS SQS) and sink (Pub/Sub, BigQuery) inputs.
- Write runtime tfvars for deployment.
- Package Cloud Function source.
- Execute Terraform for pipeline resources.
- Apply DB schema from backend API (instead of Terraform `local-exec`).
  - Schema SQL location: `ui/backend/schema/control_plane_data_plane.sql`
- Seed/update control-plane PostgreSQL records.
- Run post-deploy IAM/resource checks.
- Resolve deployment defaults from config:
  - `ui/backend/app/config/deployment_defaults.json`

Terraform execution in backend uses workspace `pipeline` and sets:
- `deploy_control_plane=false`
- `deploy_pipeline=true`

## Local run

```bash
cd ui/backend
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8080
```

### Local DB connectivity mode (public Cloud SQL IP)

When backend runs locally and Cloud SQL is only reachable over public IP, enable:

```bash
export USE_PUBLIC_SQL_IP=true
```

Equivalent toggle:

```bash
export RUN_MODE=local
```

Behavior:
- backend uses Cloud SQL public IP for schema/seed connection during deployment flow.
- default behavior (no toggle) remains private IP mode.

Note:
- Terraform currently sets `ipv4_enabled = false` in `terraform/sql.tf`.
- if pipeline Terraform is applied with that setting, public IP may be removed and local public-IP mode will fail.

## Testing

See `ui/backend/TESTING.md` for:

- full test inventory
- manual invocation commands
- automatic in-code test gates after Terraform apply and DB seed

## Secrets

- For backend DB connection, you can provide either plain env vars (`DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD`) or secret refs (`DB_HOST_SECRET_ID`, `DB_NAME_SECRET_ID`, `DB_USER_SECRET_ID`, `DB_PASSWORD_SECRET_ID`) with `BACKEND_GCP_PROJECT_ID`/`GCP_PROJECT_ID`.
- Deployment APIs accept sensitive values directly or as Secret Manager secret ids:
  - `aws_access_key_id` or `aws_access_key_secret_id`
  - `aws_secret_access_key` or `aws_secret_access_key_secret_id`
- SQL password is generated/reused by backend per project+pipelined prefix and persisted in Secret Manager.
- If plain AWS values are provided during deployment, backend upserts them into Secret Manager and passes only secret ids to Terraform/Cloud Function runtime.
- Deployment naming supports optional prefixes:
  - `project_prefix` (project-scoped)
  - `pipeline_prefix` (pipeline-scoped; defaults to `<project_prefix>-pipeline`)
- If names are not provided, backend derives:
  - `function_name = <pipeline_prefix>-event-streaming-platform-fn`
  - `scheduler_job_name = <pipeline_prefix>-event-streaming-platform-job`
- Secret id defaults use pipeline prefix:
  - SQL password (project-stable): `<pipeline_prefix>-<project_id>-sql-user-password`
  - AWS secrets (deployment-scoped): `<pipeline_prefix>-<project_id>-<deployment_id>-aws-access-key-id` and `...-aws-secret-access-key`

## Deployment Defaults Config

`POST /api/v1/deployments` no longer needs these to be supplied by UI payload:
- SQL password/name/user
- scheduler flags/cron/timezone/name
- orchestrator service name
- source object path/zip path
- terraform deployer member
- function name

Backend derives them using:
- project/pipeline/deployment identifiers
- `deployment_defaults.json` templates
- env var named by `terraform_deployer_member_env_var` (default: `TERRAFORM_DEPLOYER_MEMBER`)
