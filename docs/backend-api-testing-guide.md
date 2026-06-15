# Backend API — Local Testing & Development Guide

Test any backend API endpoint in minutes without a Cloud Run deployment. The backend is a FastAPI app — run it locally with `uvicorn`, hit it with `curl` or the built-in Swagger UI.

---

## 1. Run the backend locally

### Option A — Python directly (fastest for iteration)

```bash
cd ui/backend

# Install dependencies (once)
pip install -r requirements.txt

# Set required environment variables
export DB_HOST="YOUR_CLOUD_SQL_PUBLIC_IP_OR_localhost"
export DB_NAME="YOUR_DB_NAME"
export DB_USER="YOUR_DB_USER"
export DB_PASSWORD="YOUR_DB_PASSWORD"
export GCP_PROJECT_ID="YOUR_GCP_PROJECT_ID"
export BACKEND_GCP_PROJECT_ID="YOUR_GCP_PROJECT_ID"
export GOOGLE_APPLICATION_CREDENTIALS="$HOME/.config/gcloud/application_default_credentials.json"

# Start the server (auto-reloads on file save)
uvicorn app.main:app --host 0.0.0.0 --port 8080 --reload
```

### Option B — Docker (matches production image exactly)

```bash
# From repo root
docker build -f ui/backend/Dockerfile -t streaming-backend:local .
docker run --rm -p 8080:8080 \
  -e DB_HOST=host.docker.internal \
  -e DB_NAME=YOUR_DB_NAME \
  -e DB_USER=YOUR_DB_USER \
  -e DB_PASSWORD=YOUR_DB_PASSWORD \
  -e GCP_PROJECT_ID=YOUR_GCP_PROJECT_ID \
  -e BACKEND_GCP_PROJECT_ID=YOUR_GCP_PROJECT_ID \
  -e GOOGLE_APPLICATION_CREDENTIALS=/gcp/key.json \
  -v "$HOME/.config/gcloud/application_default_credentials.json:/gcp/key.json:ro" \
  streaming-backend:local
```

> See [docker-local-deployment.md](docker-local-deployment.md) for full Docker details.

---

## 2. Explore APIs via Swagger UI

Once the server is running, open:

```
http://localhost:8080/docs
```

FastAPI generates a full interactive UI from the code automatically. Every endpoint, its request schema, and response schema are listed and executable from the browser.

`http://localhost:8080/redoc` is an alternative read-only view.

---

## 3. Authentication

Most write endpoints require a JWT token. Get one first.

### Sign up (first time)

```bash
curl -s -X POST http://localhost:8080/api/v1/auth/signup \
  -H "Content-Type: application/json" \
  -d '{"email": "dev@example.com", "password": "testpass123", "display_name": "Dev User"}' \
  | jq .
```

### Log in

```bash
TOKEN=$(curl -s -X POST http://localhost:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email": "dev@example.com", "password": "testpass123"}' \
  | jq -r .token)

echo "Token: $TOKEN"
```

### Use the token

Pass it as a Bearer header on any authenticated request:

```bash
curl -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v1/deployments
```

---

## 4. All endpoints — quick reference

### Health check

```bash
curl http://localhost:8080/health
# → {"status": "ok"}
```

---

### Validate SQS source

Checks that the configured auth method can reach the specified SQS queue.

```bash
curl -s -X POST http://localhost:8080/api/v1/validate/source/sqs \
  -H "Content-Type: application/json" \
  -d '{
    "auth_method": "oidc",
    "aws_region": "ap-south-1",
    "sqs_queue_url": "https://sqs.ap-south-1.amazonaws.com/123456789/my-queue",
    "aws_oidc_role_arn": "arn:aws:iam::123456789012:role/gcp-sqs-role"
  }' | jq .
```

> The intended UI path is OIDC auth. For the legacy access-key path, set `auth_method` to `access_key` and supply either plaintext keys or Secret Manager refs.

---

### Validate sinks (Pub/Sub + BigQuery)

```bash
curl -s -X POST http://localhost:8080/api/v1/validate/sinks \
  -H "Content-Type: application/json" \
  -d '{
    "pubsub": {
      "gcp_project_id": "my-gcp-project",
      "topic_id": "my-topic"
    },
    "bigquery": {
      "bq_project_id": "my-gcp-project",
      "dataset_id": "raw",
      "table_id": "events"
    }
  }' | jq .
```

---

### Ensure GCS source bucket exists

```bash
curl -s -X POST http://localhost:8080/api/v1/storage/buckets/ensure \
  -H "Content-Type: application/json" \
  -d '{
    "project_id": "my-gcp-project",
    "location": "asia-south1",
    "prefix": "streaming-source"
  }' | jq .
```

### List GCS buckets

```bash
curl -s "http://localhost:8080/api/v1/storage/buckets?project_id=my-gcp-project&prefix=streaming" | jq .
```

---

### Apply control-plane DB schema

Applies `ui/backend/schema/control_plane_data_plane.sql` to a PostgreSQL instance. Idempotent.

```bash
curl -s -X POST http://localhost:8080/api/v1/schema/apply \
  -H "Content-Type: application/json" \
  -d '{
    "host": "YOUR_DB_HOST",
    "database": "YOUR_DB_NAME",
    "user": "YOUR_DB_USER",
    "password": "YOUR_DB_PASSWORD"
  }' | jq .
```

---

### Create a deployment (trigger Terraform)

This starts a background thread that runs `terraform apply`. Returns immediately with a `deployment_id` to poll.

```bash
curl -s -X POST http://localhost:8080/api/v1/deployments \
  -H "Content-Type: application/json" \
  -d '{
    "deployment_id": "test-deploy-001",
    "project_id": "my-gcp-project",
    "region": "asia-south1",
    "location": "asia-south1",
    "aws_region": "ap-south-1",
    "aws_sqs_queue_url": "https://sqs.ap-south-1.amazonaws.com/123456789/my-queue",
    "aws_access_key_id": "AKIAIOSFODNN7EXAMPLE",
    "aws_secret_access_key": "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
    "created_by": "dev@example.com"
  }' | jq .
```

> This example reflects the current deployment contract. The intended end-user UI flow is OIDC-first and should not collect raw AWS keys directly in the streaming source step.

---

### Poll deployment status

```bash
# Single deployment
curl -s http://localhost:8080/api/v1/deployments/test-deploy-001 | jq .

# All deployments
curl -s http://localhost:8080/api/v1/deployments | jq .

# Stats summary
curl -s http://localhost:8080/api/v1/deployments/stats | jq .
```

---

### Insert a deployment record manually (without Terraform)

Useful for seeding test state.

```bash
curl -s -X POST http://localhost:8080/api/v1/deployments/insert \
  -H "Content-Type: application/json" \
  -d '{
    "pipeline_id": "a0000000-0000-0000-0000-000000000001",
    "config_version": 1,
    "desired_spec_snapshot": {"project_id": "my-project", "region": "asia-south1"},
    "status": "SUCCEEDED",
    "triggered_by": "dev@example.com"
  }' | jq .
```

---

### Rollback a deployment

```bash
curl -s -X POST http://localhost:8080/api/v1/deployments/test-deploy-001/rollback \
  -H "Content-Type: application/json" \
  -d '{"delete_secrets": false, "delete_sql_secret": false}' | jq .
```

---

### Stop Cloud Run service (scale to zero)

```bash
curl -s -X POST http://localhost:8080/api/v1/cloudrun/stop \
  -H "Content-Type: application/json" \
  -d '{
    "project_id": "my-gcp-project",
    "region": "asia-south1",
    "service_name": "streaming-orchestrator"
  }' | jq .
```

---

### Auth — Google OAuth login

```bash
curl -s -X POST http://localhost:8080/api/v1/auth/oauth/google \
  -H "Content-Type: application/json" \
  -d '{
    "email": "user@gmail.com",
    "oauth_id": "google-sub-id-from-id-token",
    "display_name": "Test User"
  }' | jq .
```

### Get user profile

```bash
curl -s -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/api/v1/users/YOUR_USER_ID | jq .
```

### Change password

```bash
curl -s -X PATCH \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  http://localhost:8080/api/v1/users/YOUR_USER_ID/password \
  -d '{"new_password": "newpassword123"}' | jq .
```

---

---

### Validate DB source (batch pipelines)

Requires an auth token. Tests connectivity to a MySQL/PostgreSQL/MSSQL database before registering a batch connection.

```bash
curl -s -X POST http://localhost:8080/api/v1/validate/source/db \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "env_id": "YOUR_ENV_UUID",
    "db_type": "mysql",
    "jdbc_url": "jdbc:mysql://your-rds-host:3306/mydb",
    "username": "admin",
    "secret_ref": "projects/my-gcp-project/secrets/rds-password/versions/latest"
  }' | jq .
```

> Use `secret_ref` (Secret Manager path) instead of a plain password. `db_name` can override the database parsed from the JDBC URL.

---

### Batch connections

#### Create a batch DB connection

```bash
curl -s -X POST http://localhost:8080/api/v1/batch/connections \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "env_id": "YOUR_ENV_UUID",
    "name": "rds-prod",
    "db_type": "mysql",
    "jdbc_url": "jdbc:mysql://your-rds-host:3306/mydb",
    "driver_class": "com.mysql.cj.jdbc.Driver",
    "driver_jar_gcs": "gs://my-bucket/drivers/mysql-connector.jar",
    "username": "admin",
    "secret_ref": "projects/my-gcp-project/secrets/rds-password/versions/latest"
  }' | jq .
# → 201 with connection_id
```

> Returns 409 if a connection with the same name already exists in the environment.

---

### Batch jobs

#### Create a batch job

```bash
curl -s -X POST http://localhost:8080/api/v1/batch/jobs \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "env_id": "YOUR_ENV_UUID",
    "name": "daily-full-load",
    "load_type": "FULL_LOAD",
    "schedule": "0 2 * * *",
    "service_account": "dataflow-sa@my-gcp-project.iam.gserviceaccount.com",
    "dataflow_region": "us-central1",
    "temp_bucket": "gs://my-bucket/temp",
    "dataflow_template_gcs_path": "gs://my-bucket/templates/jdbc-to-bigquery",
    "machine_type": "n2-standard-4",
    "num_workers": 2,
    "max_workers": 10,
    "created_by": "dev@example.com"
  }' | jq .
# → 201 with job_id; idempotent — returns existing record if grouping key matches
```

> `load_type` must be `FULL_LOAD` or `INCREMENTAL`.

---

### Parse DDL

Parses a `CREATE TABLE` DDL statement and returns column definitions (same shape as RDS discovery).

```bash
curl -s -X POST http://localhost:8080/api/v1/batch/columns/parse-ddl \
  -H "Content-Type: application/json" \
  -d '{
    "ddl": "CREATE TABLE orders (id INT PRIMARY KEY, name VARCHAR(255), created_at DATETIME)",
    "db_type": "mysql"
  }' | jq .
```

> `db_type` accepts `mysql`, `postgres`, `postgresql`, or `mssql`.

---

### Generate batch DAGs

Generates Airflow DAG files from the control-plane DB config and writes them to GCS.

```bash
# Regenerate all active batch jobs
curl -s -X POST http://localhost:8080/api/v1/batch/dags/generate \
  -H "Content-Type: application/json" \
  -d '{"dry_run": false}' | jq .

# Regenerate DAGs for a single job only
curl -s -X POST http://localhost:8080/api/v1/batch/dags/generate \
  -H "Content-Type: application/json" \
  -d '{"job_id": "YOUR_JOB_UUID", "dry_run": false}' | jq .

# Dry run — returns what would be generated without writing to GCS
curl -s -X POST http://localhost:8080/api/v1/batch/dags/generate \
  -H "Content-Type: application/json" \
  -d '{"dry_run": true}' | jq .
```

---

### Pipelines

#### List all pipelines (streaming + batch)

```bash
# All pipelines
curl -s http://localhost:8080/api/v1/pipelines | jq .

# Filter by environment
curl -s "http://localhost:8080/api/v1/pipelines?env_id=YOUR_ENV_UUID" | jq .
```

#### Get pipeline detail (config + run log + deployment history)

```bash
curl -s http://localhost:8080/api/v1/pipelines/YOUR_PIPELINE_UUID | jq .
```

#### List recent runs for a pipeline

```bash
curl -s http://localhost:8080/api/v1/pipelines/YOUR_PIPELINE_UUID/runs | jq .

# Limit results
curl -s "http://localhost:8080/api/v1/pipelines/YOUR_PIPELINE_UUID/runs?limit=10" | jq .
```

#### Pause / resume pipeline schedule (Cloud Scheduler)

```bash
# Pause
curl -s -X PATCH http://localhost:8080/api/v1/pipelines/YOUR_PIPELINE_UUID/schedule \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"paused": true}' | jq .

# Resume
curl -s -X PATCH http://localhost:8080/api/v1/pipelines/YOUR_PIPELINE_UUID/schedule \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"paused": false}' | jq .
```

> Resolves the Cloud Scheduler job from the DB — the pipeline must have a SUCCEEDED deployment.

#### Destroy a pipeline

Runs `terraform destroy` for the pipeline's last SUCCEEDED deployment and marks it as deleted. **Irreversible.**

```bash
curl -s -X POST http://localhost:8080/api/v1/pipelines/YOUR_PIPELINE_UUID/destroy | jq .
```

---

## 5. Adding a new API endpoint

All endpoints live in `ui/backend/app/main.py`. Request/response models live in `ui/backend/app/models.py`. Business logic belongs in `ui/backend/app/services/`.

### Step-by-step

**1. Define the request/response model** in `models.py`:

```python
class MyNewRequest(BaseModel):
    project_id: str
    some_param: str
    optional_param: str | None = None

class MyNewResponse(BaseModel):
    ok: bool
    result: str
```

**2. Add the service function** in an appropriate file under `app/services/` (or inline in `main.py` if trivial):

```python
# app/services/my_service.py
def do_my_thing(project_id: str, some_param: str) -> str:
    # your logic here
    return f"done: {some_param}"
```

**3. Register the route** in `main.py`:

```python
from app.models import MyNewRequest, MyNewResponse
from app.services.my_service import do_my_thing

@app.post("/api/v1/my-resource", response_model=MyNewResponse)
def my_endpoint(req: MyNewRequest) -> MyNewResponse:
    try:
        result = do_my_thing(req.project_id, req.some_param)
        return MyNewResponse(ok=True, result=result)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
```

**4. Test immediately** — with `--reload`, uvicorn picks up changes automatically:

```bash
curl -s -X POST http://localhost:8080/api/v1/my-resource \
  -H "Content-Type: application/json" \
  -d '{"project_id": "test", "some_param": "hello"}' | jq .
```

**5. Check Swagger** — the new endpoint appears at `http://localhost:8080/docs` automatically.

### Conventions to follow

| Concern | Convention |
|---|---|
| Route prefix | Always `/api/v1/` |
| Request body | Pydantic `BaseModel` defined in `models.py` |
| Error responses | Raise `HTTPException(status_code=..., detail=...)` |
| GCP calls | Use `GOOGLE_APPLICATION_CREDENTIALS` / ADC — never hardcode keys |
| DB connections | Call `get_db_connection()` / `release_db_connection(conn)` from `main.py` |
| Background work | Use `threading.Thread(target=..., daemon=True).start()` + status polling pattern (see `create_deployment`) |

---

## 6. Useful environment variable combinations

| Scenario | Variables needed |
|---|---|
| No DB (health / storage / validate only) | `GCP_PROJECT_ID`, `GOOGLE_APPLICATION_CREDENTIALS` |
| With DB (auth / deployments) | Add `DB_HOST`, `DB_NAME`, `DB_USER`, `DB_PASSWORD` |
| Terraform-triggering endpoints | Add `TERRAFORM_ROOT` (default: `/app/terraform`) |
| Local PostgreSQL | `DB_HOST=localhost` (or `host.docker.internal` in Docker) |
