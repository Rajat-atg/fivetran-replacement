# Streaming Deployment Framework

Internal framework for deploying an AWS SQS -> GCP streaming pipeline in two phases:

1. Control plane bootstrap (Cloud Run backend + UI).
2. Pipeline deployment from the UI (Cloud Function, scheduler, SQL resources, IAM, etc.).

## Directory Layout

- `backend/`: FastAPI orchestrator service.
- `frontend/`: internal UI.
- `src/`: Cloud Function source code.
- `terraform/`: Terraform templates (control plane + pipeline resources).
- `export/`: packaged artifacts.
- `scripts/bootstrap_streaming_control_plane.sh`: operator entry script.

## Bootstrap Script (Primary Entry Point)

Run from repo root:

```bash
./scripts/bootstrap_streaming_control_plane.sh
```

Portability notes:
- Run with `bash` (not `sh`).
- On Windows, run from Git Bash/WSL (recommended) or another Bash environment.
- Script now performs preflight checks for required base shell tools (`awk`, `sed`, `grep`, `sort`, `comm`, `tr`, `mktemp`) and exits early with actionable errors if missing.
- Python discovery supports `python3`, `python`, and `py`.

### What the script does

- Verifies required tools (`terraform`, `gcloud`).
- Optionally auto-installs missing tools (after prompt):
  - macOS: `brew`
  - Linux: `apt-get` (fully supported), `yum/dnf` (partial for `gcloud`)
  - Windows: `winget` / `choco` / `scoop`
- Creates Python venv at `extraction/src/streaming/.venv`.
- Installs dependencies from:
  - `extraction/src/streaming/backend/requirements.txt`
  - `extraction/src/streaming/requirements.txt`
  - `extraction/src/streaming/src/requirements.txt`
- Authenticates with deployer SA:
  - `gcloud auth activate-service-account ... --key-file=...`
  - exports `GOOGLE_APPLICATION_CREDENTIALS` to same key JSON.
- Generates tfvars for control-plane actions.
- Optionally builds backend/frontend container images with Cloud Build and pushes to Artifact Registry.
- Applies Terraform for selected action.
- Selects Terraform workspace `control-plane` for bootstrap operations.

### Deployment Isolation

- Phase A (bootstrap): `deploy_control_plane=true`, `deploy_pipeline=false`, workspace `control-plane`.
- Phase B (pipeline from backend): `deploy_control_plane=false`, `deploy_pipeline=true`, workspace `pipeline`.
- This prevents Cloud SQL/function resources from being created during control-plane bootstrap.

### Script Menu

- `1` Create/Update control plane
  - Creates/updates backend + frontend Cloud Run services.
  - Ensures shared VPC/subnet and VPC connector alignment.
- `2` Scale up existing Cloud Run services only
  - Non-destructive scale-up: updates Cloud Run services to `min instances = 1`.
- `3` Scale down existing Cloud Run services only
  - Non-destructive scale-down: updates Cloud Run services to `min instances = 0`.
- `4` Destroy control-plane Terraform-managed resources
  - Destroys control-plane Terraform-managed resources (explicit confirmation).
  - Then prompts whether to also delete Artifact Registry repo/images for backend/frontend.
- `5` Destroy ALL resources (pipeline + control-plane workspaces)
  - Runs full destroy across both Terraform workspaces.
  - Also deletes Artifact Registry repo/images automatically.
  - Use only when you intentionally want complete teardown.

## Prompts and Defaults

Common defaults in script prompts:

- `region`: `asia-south1`
- `location`: same as region
- `vpc_name`: `pipeline-vpc`
- `subnet_name`: `pipeline-subnet`
- `subnet_cidr`: `10.10.0.0/24`

Important prompt updates:

- `terraform_deployer_member` is now auto-derived as:
  - `serviceAccount:<terraform_deployer_sa_email>`
- Source bucket prompt was removed from bootstrap flow.
  - Bucket can be handled at deployment time from UI/backend.

## Cloud Build Notes

If image build is enabled in bootstrap:

- Required APIs are enabled (`artifactregistry`, `cloudbuild`, `run`).
- A custom Cloud Build SA is prepared by Terraform.
- If an SA with the configured account id already exists, bootstrap validates its project roles against the strict required set.
- On role mismatch, bootstrap switches to a new SA account id instead of reusing the existing SA.
- Builds run with explicit build config and `CLOUD_LOGGING_ONLY` logging.
- Image tag prompt defaults to `auto`:
  - backend/frontend tags are derived from source-content hash
  - if the tag already exists in Artifact Registry, build is skipped for that component
- Cloud Build Docker step pulls `:latest` and uses `--cache-from ...:latest` to speed up rebuilds when there are partial changes.
- Frontend build automatically sets `VITE_API_BASE_URL` from the deployed backend Cloud Run URL when available.
  - On first-time deploy (no backend URL yet), frontend build falls back to Dockerfile default `VITE_API_BASE_URL`.

If build fails with IAM errors, validate:

- Active account is correct SA.
- SA has required Cloud Build / Artifact Registry permissions.
- Project billing is enabled.

## Backend APIs (current)

- `GET /health`
- `POST /api/v1/validate/source/sqs`
- `POST /api/v1/validate/sinks`
- `POST /api/v1/deployments`
- `GET /api/v1/deployments`
- `GET /api/v1/deployments/{id}`
- `POST /api/v1/deployments/{id}/rollback`
- `POST /api/v1/storage/buckets/ensure`
- `GET /api/v1/storage/buckets`
- `POST /api/v1/schema/apply`
- `POST /api/v1/deployments/insert`
- `POST /api/v1/cloudrun/stop`

Deployment workflow:
- Call `POST /api/v1/deployments` to enqueue deployment.
- Poll `GET /api/v1/deployments/{id}` for in-memory execution status/stage until completion.

## Local Development

### Backend

```bash
cd extraction/src/streaming/backend
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export USE_PUBLIC_SQL_IP=true   # local backend uses Cloud SQL public IP for deploy-time schema/seed
uvicorn app.main:app --reload --port 8080
```

Notes:
- `USE_PUBLIC_SQL_IP=true` is intended for local backend runs.
- Equivalent toggle: `RUN_MODE=local`.
- Terraform currently has `ipv4_enabled = false` for Cloud SQL in `terraform/sql.tf`; applying pipeline Terraform with that setting may remove public IP.

### Frontend (Vite)

```bash
cd extraction/src/streaming/frontend
npm install
npm run dev
```

## Run Containers Locally

Run from repo root:

### 1) Build backend image

```bash
docker build -f extraction/src/streaming/backend/Dockerfile -t streaming-backend:local .
```

### 2) Run backend container

```bash
docker run --rm --name streaming-backend-local -p 8081:8080 streaming-backend:local
```
Since it uses Google OAuth for Sign in, use this updated command if above fails:
```bash
docker run --rm --name streaming-backend-local -p 8081:8080 \
  -e GCP_PROJECT_ID=atg-event-streaming-platform \
  -e GOOGLE_APPLICATION_CREDENTIALS=/tmp/key.json \
  -v /path/to/key/in/your/local.json:/tmp/key.json:ro \
  streaming-backend:local
```

Backend health check:

```bash
curl http://localhost:8081/health
```

### 3) Build frontend image (pointing to local backend)

```bash
docker build \
  -f extraction/src/streaming/frontend/Dockerfile \
  -t streaming-frontend:local \
  --build-arg VITE_API_BASE_URL=http://localhost:8081/api/v1 \
  .
```

### 4) Run frontend container

```bash
docker run --rm --name streaming-frontend-local -p 8080:8080 streaming-frontend:local
```

Open UI at:

```text
http://localhost:8080
```

## Run Terraform Workspaces Manually

Use this when you need direct Terraform control outside the bootstrap script.

```bash
cd terraform
terraform init
```

### Control-plane workspace

```bash
terraform workspace select control-plane || terraform workspace new control-plane
terraform plan -var-file terraform.control-plane.auto.tfvars
terraform apply -var-file terraform.control-plane.auto.tfvars
```

Destroy control-plane:

```bash
terraform destroy -var-file terraform.destroy.auto.tfvars
```

### Pipeline workspace

```bash
terraform workspace select pipeline || terraform workspace new pipeline
terraform plan -var-file terraform.tfvars
terraform apply -var-file terraform.tfvars
```

Destroy pipeline:

```bash
terraform destroy -var-file terraform.destroy.full.auto.tfvars
```

## Troubleshooting

### `zsh: command not found: rg`

`rg` (ripgrep) is optional. Use portable alternatives:

```bash
grep -R "pattern" <path>
find <path> -type f
```

On macOS, install ripgrep with:

```bash
brew install ripgrep
```

### Terraform targeting warnings

The script currently uses targeted applies for bootstrap sequencing. If Terraform reports moved resources excluded by targeting, rerun without stale targets or include required dependent targets.

### Recreate venv if dependency issues occur

```bash
rm -rf extraction/src/streaming/.venv
./scripts/bootstrap_streaming_control_plane.sh
```
