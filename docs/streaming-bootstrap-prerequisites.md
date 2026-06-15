# Streaming Bootstrap Prerequisites

## Purpose
Use this checklist before running:

```bash
./scripts/bootstrap_streaming_control_plane.sh
```

## 1) Local machine prerequisites

- `bash` (run script with Bash, not `sh`)
- `gcloud` CLI
- `terraform`
- `python3` (with venv support)
- `jq`
- `awk`, `sed`, `grep`, `sort`, `comm`, `tr`, `mktemp`
- Docker (only if you build images locally; script can also use Cloud Build)

Quick checks:

```bash
gcloud --version
terraform -version
python3 --version
jq --version
```

## 2) GCP project prerequisites

- Billing enabled on target project.
- You can run:

```bash
gcloud config set project <PROJECT_ID>
gcloud auth list
```

## 3) Required APIs (project-level)

Enable these once (Terraform also enables them, but pre-enabling avoids first-run delays/failures):

- `run.googleapis.com`
- `artifactregistry.googleapis.com`
- `cloudbuild.googleapis.com`
- `vpcaccess.googleapis.com`
- `compute.googleapis.com`
- `logging.googleapis.com`
- `servicenetworking.googleapis.com`
- `cloudfunctions.googleapis.com`
- `secretmanager.googleapis.com`
- `sqladmin.googleapis.com`
- `pubsub.googleapis.com`
- `bigquery.googleapis.com`
- `cloudscheduler.googleapis.com`

Command:

```bash
gcloud services enable \
  run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com \
  vpcaccess.googleapis.com compute.googleapis.com logging.googleapis.com \
  servicenetworking.googleapis.com cloudfunctions.googleapis.com \
  secretmanager.googleapis.com sqladmin.googleapis.com pubsub.googleapis.com \
  bigquery.googleapis.com cloudscheduler.googleapis.com \
  --project <PROJECT_ID>
```

## 4) Terraform deployer service account prerequisites

Use one deployer SA for bootstrap and Terraform operations (example: `terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com`).

Project roles required (from current permission matrix):

- `roles/serviceusage.serviceUsageAdmin`
- `roles/apigateway.admin`
- `roles/compute.networkAdmin`
- `roles/vpcaccess.admin`
- `roles/run.admin`
- `roles/secretmanager.admin`
- `roles/iam.serviceAccountAdmin`
- `roles/resourcemanager.projectIamAdmin`
- `roles/artifactregistry.admin`
- `roles/storage.admin`
- `roles/cloudbuild.builds.editor`
- `roles/cloudfunctions.developer`
- `roles/cloudsql.admin`
- `roles/cloudscheduler.admin`

`roles/apigateway.admin` is required whenever the deployment path manages API Gateway resources.

Optional but recommended for current pipeline sink IAM flows:

- `roles/pubsub.admin`
- `roles/bigquery.admin`

Set SA for script/login:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/terraform-deployer-key.json
gcloud auth activate-service-account terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com \
  --key-file="$GOOGLE_APPLICATION_CREDENTIALS"
```

## 5) OAuth prerequisites for frontend login

If frontend uses Google Sign-In, configure OAuth client before using Cloud Run UI.

In Google Cloud Console:

1. Go to `APIs & Services` -> `Credentials`.
2. Open the OAuth 2.0 Client used by frontend.
3. Add frontend URL to **Authorized JavaScript origins**:
   - local: `http://localhost:8080` (or your local frontend port)
   - Cloud Run UI URL: `https://ui-<pipeline-prefix>-<suffix>-<hash>.a.run.app` (or stable URL you deploy)
4. Add redirect URI(s) if your login flow requires them.
5. Save.

Important:
- Every new UI hostname (if service name rotates) must be added, or login/CORS can fail.

## 6) Backend CORS prerequisites

- Ensure frontend URL is present in:
  - `extraction/src/streaming/backend/app/config/allowed_origins.json`
- Bootstrap updates this file during flow, but verify for manual/redeploy scenarios.

## 7) Pub/Sub and BigQuery sink prerequisites

If deploying pipeline with existing sinks:

- Pub/Sub topic exists and is in expected project.
- BigQuery dataset/table exists and is in expected project.
- Deployer/orchestrator principal has permissions to manage IAM bindings on those resources.

Useful checks:

```bash
gcloud pubsub topics describe <TOPIC_ID> --project <PROJECT_ID>
bq ls --project_id <PROJECT_ID> <DATASET_ID>
```

## 8) Secret Manager prerequisites

Required capabilities for deployer/orchestrator path:

- create secret
- add secret version
- access secret version
- (optional) delete secret during rollback/destroy

Minimum role for runtime reads:

- `roles/secretmanager.secretAccessor`

## 9) Cloud SQL and network prerequisites

- If using private IP mode (default in Cloud Run path):
  - VPC/subnet and service networking must be correctly configured.
  - Orchestrator must have VPC connector + `vpcaccess.user`.
- If deploying from local backend against Cloud SQL public IP:
  - enable public IP on SQL instance
  - whitelist source/network as needed
  - use `USE_PUBLIC_SQL_IP=true` in backend local env.

## 10) Pre-run validation commands

```bash
gcloud config get-value project
gcloud auth list
gcloud iam service-accounts describe terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com --project <PROJECT_ID>
gcloud services list --enabled --project <PROJECT_ID> | rg -E "run|cloudbuild|artifactregistry|secretmanager|sqladmin|cloudfunctions|pubsub|bigquery|cloudscheduler"
```

## 11) After bootstrap (first run) quick checks

- Cloud Run services exist (`orchestrator-*`, `ui-*`)
- UI can call backend (`/health`, validation APIs)
- Orchestrator env contains:
  - `GCP_PROJECT_ID`
  - `BACKEND_GCP_PROJECT_ID`
  - `TERRAFORM_ROOT`
  - `TERRAFORM_DEPLOYER_MEMBER`
  - `DB_*_SECRET_ID`

Example:

```bash
gcloud run services describe orchestrator-<pipeline-prefix> \
  --region <REGION> --project <PROJECT_ID> --format='yaml(spec.template.spec.containers[0].env)'
```

- BQ DQ stored procedures deployed:
  ```bash
  bq ls --routines <PROJECT_ID>:DataQuality
  ```
  Expected: `SpColumnValuesNullCheck`, `SpTableUniqueCheck`

- Streaming CF has correct auth method set:
  ```bash
  gcloud functions describe <CF_NAME> --region <REGION> \
    --format="value(serviceConfig.environmentVariables)"
  ```
  Expected: `AWS_AUTH_METHOD=oidc` (or `access_key` if using static keys)

## 12) Common failure signatures and likely missing prerequisites

- `403 iam.serviceaccounts.actAs`:
  - wrong deployer principal or missing `roles/iam.serviceAccountUser` grant path.
- `403 on pubsub topic IAM`:
  - missing pubsub admin/iam permissions for deployer principal.
- `403 on bigquery dataset IAM`:
  - missing dataset/project-level BigQuery admin/update permission.
- `403 secretmanager.versions.access`:
  - runtime SA missing `roles/secretmanager.secretAccessor`.
- `CORS / preflight 403`:
  - backend unauth/auth mismatch or frontend URL missing in allowed origins/OAuth origins.

---

## 13) AWS/GCP OIDC Workload Identity Federation (required when `aws_auth_method = "oidc"`)

The streaming Cloud Function uses OIDC federation to assume an AWS IAM role without static credentials.

### AWS side (one-time per environment):

1. **Create an OIDC Identity Provider** in your AWS IAM console:
   - Provider type: `OpenID Connect`
   - Provider URL: `https://accounts.google.com`
   - Audience: `https://sts.amazonaws.com`

2. **Create an IAM role** with the following trust policy (replace `<CF_SERVICE_ACCOUNT_UNIQUE_ID>` with the numeric unique ID of the streaming CF's service account):
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": { "Federated": "accounts.google.com" },
       "Action": "sts:AssumeRoleWithWebIdentity",
       "Condition": {
         "StringEquals": {
           "accounts.google.com:sub": "<CF_SERVICE_ACCOUNT_UNIQUE_ID>"
         }
       }
     }]
   }
   ```

3. **Attach an inline policy** to the role:
   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Action": ["sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"],
       "Resource": "arn:aws:sqs:<REGION>:<ACCOUNT_ID>:<QUEUE_NAME>"
     }]
   }
   ```

4. Note the role ARN — this goes into `aws_oidc_role_arn` in your tfvars file.

### GCP side:

- The streaming CF runs as a dedicated service account.
- Its **numeric unique ID** (not email) is used in the AWS trust condition above.
- To find it: `gcloud iam service-accounts describe <CF_SA_EMAIL> --format="value(uniqueId)"`
- No additional GCP setup is required — the metadata server is available inside all GCP runtimes.

---

## 14) BigQuery DQ Dataset

The bootstrap automatically deploys two BigQuery stored procedures (`SpColumnValuesNullCheck`, `SpTableUniqueCheck`) used by batch data quality rules.

- The dataset name defaults to `DataQuality` and is configurable via `dq_bq_dataset` in `terraform.control-plane.auto.tfvars`.
- The dataset must either exist before bootstrap OR the script will create it automatically via `render_sp_templates.py`.

**Post-deploy verification:**
```bash
bq ls --routines <PROJECT_ID>:DataQuality
```
Expected output includes `SpColumnValuesNullCheck` and `SpTableUniqueCheck`.

---

## 15) Okta Environment Variables

If Okta SSO is enabled for the control plane UI, set the following environment variables on the Cloud Run backend service before first login:

| Variable | Description |
|----------|-------------|
| `OKTA_CLIENT_ID` | From the Okta application settings |
| `OKTA_CLIENT_SECRET` | From the Okta application settings |
| `OKTA_ISSUER` | e.g. `https://<your-okta-domain>/oauth2/default` |
| `OKTA_REDIRECT_URI` | Must exactly match a registered redirect URI in the Okta app, e.g. `https://<control-plane-url>/api/v1/auth/okta/callback` |

**Note:** The `okta_group_policy` table exists in the schema for future RBAC support but is not yet enforced. All authenticated Okta users currently have full access.

---

## 16) Terraform tfvars example (key additions)

```hcl
# BigQuery DQ stored procedures dataset
dq_bq_dataset = "DataQuality"

# AWS authentication method: 'oidc' (recommended) or 'access_key'
aws_auth_method   = "oidc"
aws_oidc_role_arn = "arn:aws:iam::123456789012:role/streaming-cf-oidc-role"

# Only required when aws_auth_method = "access_key":
# aws_access_key_secret_id = "your-secret-id-for-access-key"
# aws_secret_key_secret_id = "your-secret-id-for-secret-key"
```
