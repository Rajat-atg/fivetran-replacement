# Bootstrap Script Runbook

## Regional Batch Runtimes

Batch execution region is derived from `batch_destination.target_region`.
Configure Terraform `batch_runtime_regions` for every destination region.
Non-primary regions also require `batch_runtime_vpc_connector_ids`.
Option 1 prompts for these values and preserves them on subsequent runs.
It can deploy the Google Workspace extractor in every configured runtime
region; the small-table extractor is also extended to those regions when its
deployment is enabled.

Register Terraform's regional URL-map outputs in
`control_plane_runtime_config` as:

```text
small_extractor_cf_url.<region>
workspace_extractor_url.<region>
```

The bootstrap script performs this registration in both the generated control
plane manifest and the control-plane database metadata refresh.

Regenerate DAGs after changing destination regions or deployed runtime regions.

Script: `scripts/bootstrap_streaming_control_plane.sh`

This document explains what the bootstrap script does, what is required before running it, and how to use each menu option.

## Purpose

The script is the interactive operations entry point for the GCP control plane and shared runtime infrastructure. It wraps local prerequisites, Google authentication, Terraform workspaces, Cloud Build, Cloud Run, Cloud SQL schema setup, API Gateway, alerting, Composer, managed bastion defaults, and Dataflow template publishing.

It does not create streaming or batch pipeline metadata by itself. Pipeline metadata is created by the backend APIs/UI after the control plane exists.

## Local Prerequisites

Install or make available:

- Bash
- `gcloud`
- `terraform`
- `python3` with venv support
- `jq`
- common shell tools: `awk`, `sed`, `grep`, `sort`, `comm`, `tr`, `mktemp`
- Docker only when using local image builds; the script can use Cloud Build instead

Quick checks:

```bash
gcloud --version
terraform -version
python3 --version
jq --version
```

## GCP Prerequisites

The target project must have billing enabled.

Recommended APIs:

```bash
gcloud services enable \
  run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com \
  vpcaccess.googleapis.com compute.googleapis.com logging.googleapis.com \
  servicenetworking.googleapis.com cloudfunctions.googleapis.com \
  secretmanager.googleapis.com sqladmin.googleapis.com pubsub.googleapis.com \
  bigquery.googleapis.com cloudscheduler.googleapis.com apigateway.googleapis.com \
  composer.googleapis.com dataflow.googleapis.com \
  --project <PROJECT_ID>
```

The script can also enable required APIs through option 12.

## Deployer Identity

Use a deployer service account for bootstrap/Terraform operations when possible.

Common required roles:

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
- `roles/pubsub.admin`
- `roles/bigquery.admin`

The script loads the current permission matrix from `ui/backend/app/config/permission_matrix.json` and validates roles for control-plane deployment.

Authenticate with either:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/deployer-key.json
gcloud auth activate-service-account terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com \
  --key-file="$GOOGLE_APPLICATION_CREDENTIALS"
```

or an already authenticated `gcloud` account.

## What Runs Before Every Option

`main()` always runs:

1. `ensure_base_shell_tools`: checks basic shell utilities.
2. `ensure_required_commands`: checks required CLIs and gives install guidance.
3. `load_permission_matrix_roles`: loads deployer role requirements.
4. `setup_python_venv`: creates/reuses `ui/backend/.venv` and installs backend dependencies used by helper scripts.
5. `ensure_gcloud_auth`: prompts for service account key, existing account, or existing `GOOGLE_APPLICATION_CREDENTIALS`.
6. Displays the menu.
7. Runs the selected option.
8. Refreshes the control-plane manifest from deployed resources when possible.

## Terraform Workspaces

The script uses these workspace names:

- `control-plane`: Cloud Run, Cloud SQL, APIs, service accounts, networking, Composer, shared functions, templates.
- `pipeline`: pipeline-scoped resources for older/targeted operations.
- `alerting`: alerting Cloud Function resources.

Primary tfvars files:

- `terraform/terraform.control-plane.auto.tfvars`
- `terraform/terraform.alerting.auto.tfvars`

Cloud SQL password is not written to tfvars. Terraform creates/stores it in Secret Manager and helper functions retrieve it when needed.

## Menu Options

### 1. Create/Update Control Plane

Use when creating a new environment or reconciling the core control-plane infrastructure.

What it can do:

- prompt for project, region, naming prefixes, network, Cloud Run, Cloud SQL, Artifact Registry, and Cloud Build settings;
- build backend/frontend images through Cloud Build;
- provision or reuse VPC, subnet, VPC connector, Cloud SQL, secrets, backend Cloud Run, frontend Cloud Run;
- optionally create or reuse Cloud Composer;
- optionally deploy the batch small-table extractor Cloud Function;
- publish shared batch and streaming Dataflow Flex Templates;
- create shared Dataflow worker service accounts;
- write/update `terraform.control-plane.auto.tfvars`;
- update backend CORS config with the frontend URL;
- record control-plane deployment metadata.

It does not automatically initialize or seed the metadata DB. Use option 7 for schema application.

### 2. Scale Up Existing Control-Plane Cloud Run Services

Non-destructive. Sets backend/frontend Cloud Run minimum instances above zero so services stay warm. It does not run Terraform.

### 3. Scale Down Existing Control-Plane Cloud Run Services

Non-destructive. Sets backend/frontend Cloud Run minimum instances to zero to reduce idle cost. It does not run Terraform.

### 4. Destroy Control-Plane Terraform-Managed Resources

Destroys resources tracked in the control-plane workspace. Pipeline workspace resources are left intact.

The script imports existing Cloud Run services when needed, asks for confirmation, destroys in phases, and can mark control-plane deployment records as destroyed.

### 5. Destroy All Resources

Destroys pipeline workspace resources first, then control-plane workspace resources. This can remove Cloud SQL, secrets, services, functions, and networking resources.

Requires explicit typed confirmation.

### 6. Rebuild Images and Redeploy Existing Cloud Run Services

Use after backend/frontend code changes.

The script asks whether to rebuild:

- backend only;
- frontend only;
- both.

It runs Cloud Build for the selected image(s), updates tfvars with the new image URI(s), and applies only the selected Cloud Run service targets.

### 7. Initialize DB Schema on Cloud SQL

Applies `db/schema/control_plane_data_plane.sql` to the configured Cloud SQL database. The file is the canonical fresh-install schema and is not an in-place migration for an existing database.

The script:

- loads project/SQL defaults;
- retrieves the SQL password from Terraform/Secret Manager;
- enables public IP temporarily when needed;
- runs schema DDL through Cloud SQL Auth Proxy or public IP path;
- disables public IP afterward when it enabled it.

Use this after option 1 only when creating a fresh control-plane DB. For an existing database, run the schema drift check and apply a reviewed migration instead.

### 8. View and Delete All Project Resources

Interactive cleanup utility. It lists resource categories and lets you choose items to delete.

Categories include:

- Cloud Run
- Scheduler
- Dataflow jobs
- Pub/Sub topics/subscriptions
- Cloud Functions Gen1/Gen2
- VPC connectors
- Cloud SQL
- Secret Manager
- service accounts
- stale IAM bindings
- Artifact Registry
- GCS buckets
- networking
- alerting SMTP secrets
- Composer
- API Gateway

The deployer service account is protected from deletion.

### 9. Deploy / Redeploy Alerting Cloud Function

Packages and deploys the alerting Gen2 Cloud Function through the `alerting` Terraform workspace.

Use for:

- first alerting deployment;
- alerting code updates;
- SMTP secret rotation;
- daily summary/failure notification deployment.

SMTP credentials are stored in Secret Manager. The script can reuse existing secrets or create/update them interactively.

### 10. Redeploy Shared Streaming Cloud Function + API Gateway

Packages `streaming/src`, deploys the shared streaming Cloud Function, and updates the API Gateway `/streaming/poll` route.

It does not target pipeline-specific schedulers or pipeline metadata.

### 11. Create / Update Cloud Composer Environment

Creates or reuses a Composer environment and DAG bucket. It patches existing tfvars while preserving other settings.

Use when enabling batch orchestration or changing Composer environment settings.

### 12. Enable / Disable Required Google APIs Only

API-only preflight utility. It does not create Terraform resources.

Use before first deployment or to clean up APIs after shutting down dependent services.

### SMTP prerequisites

Before the alerting CF can send email, Secret Manager secrets for the SMTP relay must exist. The script's `setup_alerting_smtp_secrets` helper automates this. You select one of two supported options during setup:

| Option | Use case | Host | Notes |
|---|---|---|---|
| **A — Gmail App Password** | Testing / dev | `smtp.gmail.com` | Requires 2FA. Generate an App Password at myaccount.google.com/apppasswords (Mail → Other) |
| **B — Google Workspace SMTP Relay** | Production / client | `smtp-relay.gmail.com` | Requires Workspace admin to enable SMTP relay in Admin Console → Gmail → Routing |

The three secrets are created with the label `component=alerting-smtp` so they can be identified and deleted independently via option 8, category 12, without affecting other project secrets.

---

## 11) Option 10 flow: Redeploy shared streaming Cloud Function + API Gateway

Function: `redeploy_streaming_functions`

1. Load defaults from `terraform.control-plane.auto.tfvars`.
2. Prompt for project, backend region/location, API Gateway region, shared streaming function name, and source bucket/object.
3. Zip `streaming/src` through `scripts/zip_streaming_source.sh`.
4. Update control-plane tfvars for the shared streaming function and API Gateway route.
5. Import existing shared function/service accounts when present.
6. Preserve any alerting or small-extractor Cloud Functions already owned by the control-plane Terraform state so the targeted gateway apply cannot plan their destruction.
7. Run a targeted Terraform apply for the streaming CF source object, runtime/build IAM, Cloud Function, API Gateway service account/IAM, API config, and Gateway.

Use this option when the shared streaming Cloud Function must be fully redeployed and the API Gateway must point at it. It does not target pipeline schedulers or pipeline-specific Terraform resources, and it does not run Terraform destroy.

---

## 12) Files the script reads/writes frequently

| File | Operation | Description |
|---|---|---|
| `terraform/terraform.control-plane.auto.tfvars` | Read + Write | Primary config for control-plane workspace. Does **not** contain `sql_user_password` — password is Terraform-managed. |
| `terraform/terraform.alerting.auto.tfvars` | Write | Config for alerting workspace |
| `terraform/terraform.destroy.auto.tfvars` | Write | Temporary vars used during option 4 destroy |
| `terraform/terraform.destroy.full.auto.tfvars` | Write | Temporary vars used during option 5 destroy |
| `terraform/*.secrets.auto.tfvars` | Read (optional) | Gitignored file for sensitive overrides (e.g. manual `sql_user_password`). See `terraform.control-plane.secrets.auto.tfvars.example`. |
| `ui/backend/app/config/allowed_origins.json` | Write | CORS origins written after control-plane deploy |
| `ui/backend/app/config/permission_matrix.json` | Read | IAM role lists for deployer validation |

---

## 13) Terraform workspace summary

| Workspace | State file | Key resources owned |
|---|---|---|
| `control-plane` | `terraform.tfstate.d/control-plane/` | VPC, subnet, Cloud SQL (with auto-generated password in Secret Manager), service accounts, Cloud Run services (orchestrator + frontend), VPC connector, GCS source bucket, Artifact Registry, optional Cloud Composer environment, optional batch small-table extractor Cloud Function |
| `pipeline` | `terraform.tfstate.d/pipeline/` | Streaming Cloud Function, Cloud Scheduler for polling, pipeline-specific SAs |
| `alerting` | `terraform.tfstate.d/alerting/` | Alerting Cloud Function, daily Scheduler job, alerting runtime SA |

---

## 14) SQL password management

The Cloud SQL user password is **auto-generated by Terraform** using a `random_password` resource in `sql.tf`. It is:

- Generated on the first `terraform apply` when `sql_user_password` variable is blank (the default).
- Persisted in Terraform state — **not regenerated** on subsequent applies unless `sql_instance_name` or `sql_user_name` changes.
- Stored in Secret Manager automatically by Terraform.
- **Never written to any tfvars file.**

### Retrieving the password

The script exposes a `get_sql_password()` helper that resolves the password from three sources in order:

1. `terraform output -raw sql_user_password` — reads from local Terraform state (fastest, available immediately after apply).
2. `gcloud secrets versions access latest --secret=<prefix>-<project>-sql-user-password` — reads from Secret Manager (works without local state).
3. `$SQL_USER_PASSWORD` global — legacy/manual fallback if set by the caller.

This function is used by all internal flows that need the password (destroy pre-flight, DB schema init, deployment record insertion).

To retrieve the password manually after a deployment:

```bash
ls ui/backend/app/state/control_plane_manifests
```

## AWS OIDC for Streaming Sources

For `aws_sqs` or `aws_sns` through SQS with `auth_method = "oidc"`, create an AWS IAM OIDC provider and role that allows the streaming runtime service account to call:

- `sqs:ReceiveMessage`
- `sqs:DeleteMessage`
- `sqs:GetQueueAttributes`

The role ARN can be stored in connector `config.aws_oidc_role_arn` or platform config fallback.

## Common Failures

- `403 iam.serviceaccounts.actAs`: deployer identity is missing service account impersonation/actAs permission.
- `403 pubsub`: deployer/runtime principal lacks Pub/Sub permissions.
- `403 bigquery`: deployer/runtime principal lacks BigQuery permissions.
- `403 secretmanager.versions.access`: runtime service account lacks `roles/secretmanager.secretAccessor`.
- Cloud Run CORS/login failures: frontend URL missing from backend allowed origins or OAuth JavaScript origins.
- VPC connector failures: subnet CIDR collision or insufficient IAM on the connector.
- Cloud SQL connection failures: private networking, connector, or temporary public IP/proxy path is not available.
