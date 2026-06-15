# Clean Rebuild From Scratch Plan

## Scope

This runbook describes how to delete and recreate the GCP platform environment
from scratch using `scripts/bootstrap_streaming_control_plane.sh`.

Scope is limited to Terraform-managed GCP platform resources:

- Control plane Cloud Run services, UI, backend, Cloud SQL, secrets, service
  accounts, networking, VPC connector, Artifact Registry, source buckets, API
  Gateway, Cloud Functions, Scheduler jobs, optional Composer, optional small
  extractor, and optional alerting.
- Existing AWS source systems are preserved. Do not delete AWS SQS queues, RDS
  instances, VPCs, subnets, security groups, or source-side data resources as
  part of this plan.
- AWS work is limited to verifying or updating IAM OIDC trust and SQS
  permissions after GCP service accounts are recreated.

Current repo defaults in `terraform/terraform.control-plane.auto.tfvars` point
to:

- GCP project: `atg-event-streaming-platform`
- Region/location: `asia-south1`
- Control-plane environment: `dev`
- Project prefix: `atg-eve-str`
- Pipeline prefix: `atg-eve-str-pipe`
- Bootstrap script: `scripts/bootstrap_streaming_control_plane.sh`

## Pre-Destroy Checklist

Confirm that you are using the intended GCP project and account:

```bash
gcloud config get-value project
gcloud auth list
```

Export and activate the Terraform deployer service account:

```bash
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/terraform-deployer-key.json
gcloud auth activate-service-account --key-file="$GOOGLE_APPLICATION_CREDENTIALS"
gcloud config set project atg-event-streaming-platform
```

Preserve values that are not automatically recoverable from a destroyed
environment:

- Okta issuer and frontend SPA client ID.
- SMTP host, user, and password if alerting will be recreated.
- AWS SQS queue URL, AWS region, AWS account ID, and queue name.
- Existing AWS OIDC role ARN, if you plan to reuse the role.
- Batch bastion AWS role ARNs, subnet IDs, and security group IDs if batch SSH
  tunnel mode is used.

Important guardrails:

- Do not manually delete the Terraform deployer service account.
- Prefer bootstrap destroy options over ad-hoc deletes.
- Review every resource before deleting leftovers with Option 8.

## Destroy Existing GCP Platform

Run the bootstrap script from the repository root:

```bash
bash ./scripts/bootstrap_streaming_control_plane.sh
```

When prompted for authentication, use the Terraform deployer service account
key.

Select **Option 5: Destroy ALL resources**.

Option 5 destroys the `pipeline` workspace first, then the `control-plane`
workspace. It removes Terraform-managed platform resources including Cloud SQL,
Cloud Run services, Cloud Functions, Cloud Scheduler jobs, service accounts,
secrets, VPC connector, optional Composer, optional small extractor, optional
alerting, and related infrastructure.

When prompted, type:

```text
DESTROY_ALL
```

After Option 5 completes, use **Option 8: View and delete all project
resources** only if there are leftovers.

Recommended categories to inspect:

- Cloud Run services
- Cloud Scheduler jobs
- Cloud Functions
- VPC connectors
- Cloud SQL instances
- Secret Manager secrets
- Artifact Registry repositories
- Cloud Storage buckets
- Networking resources

Safety notes for Option 8:

- The default VPC should not be deleted.
- The Terraform deployer service account should be preserved.
- Do not delete unrelated project resources.
- Alerting SMTP secrets are handled separately by the script's alerting SMTP
  category.

Verify the project is clean:

```bash
gcloud run services list --region asia-south1 --project atg-event-streaming-platform
gcloud functions list --regions asia-south1 --project atg-event-streaming-platform
gcloud scheduler jobs list --location asia-south1 --project atg-event-streaming-platform
gcloud sql instances list --project atg-event-streaming-platform
```

## Prerequisites Before Option 1

Confirm local tooling:

```bash
gcloud --version
terraform -version
python3 --version
jq --version
```

Required local tools and shell utilities:

- `bash`
- `gcloud`
- `terraform`
- `python3` with venv support
- `jq`
- `awk`, `sed`, `grep`, `sort`, `comm`, `tr`, `mktemp`
- Docker only if building images locally; the bootstrap script can use Cloud
  Build instead.

Confirm GCP billing is enabled for the target project.

Enable required APIs before the first recreate:

```bash
gcloud services enable \
  run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com \
  vpcaccess.googleapis.com compute.googleapis.com logging.googleapis.com \
  servicenetworking.googleapis.com cloudfunctions.googleapis.com \
  secretmanager.googleapis.com sqladmin.googleapis.com pubsub.googleapis.com \
  bigquery.googleapis.com cloudscheduler.googleapis.com apigateway.googleapis.com \
  --project atg-event-streaming-platform
```

Confirm the Terraform deployer service account exists:

```bash
gcloud iam service-accounts describe \
  terraform-deployer@atg-event-streaming-platform.iam.gserviceaccount.com \
  --project atg-event-streaming-platform
```

Confirm the Terraform deployer service account has the required practical roles:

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
- Recommended for sink and IAM flows: `roles/pubsub.admin`,
  `roles/bigquery.admin`

Prepare the values that Option 1 may prompt for:

- Okta frontend issuer.
- Okta frontend SPA client ID.
- Whether to deploy Composer.
- Whether to deploy the small extractor.
- Whether to deploy alerting.
- SMTP host, user, and password, or existing SMTP Secret Manager secret IDs if
  alerting is enabled.
- Whether to build backend/frontend images through Cloud Build.

## Recreate With Option 1

Run the bootstrap script from the repository root:

```bash
bash ./scripts/bootstrap_streaming_control_plane.sh
```

Authenticate with the Terraform deployer service account.

Select **Option 1: Create/Update control plane**.

Use the current defaults unless you intentionally want a different environment:

- Project: `atg-event-streaming-platform`
- Region/location: `asia-south1`
- Project prefix: `atg-eve-str`
- Pipeline prefix: `atg-eve-str-pipe`
- SQL instance: `atg-eve-str-pg-control-plane-db`
- SQL database: `atg_eve_str_db`
- SQL user: `atg_eve_str_user`
- Backend service: `orchestrator-atg-eve-str-pipe`
- Frontend service: `ui-atg-eve-str-pipe`
- API Gateway region: `asia-northeast1`

Let Terraform regenerate the Cloud SQL password.

Do not set `sql_user_password` in tfvars. The bootstrap and Terraform flow
generates it, stores it in Terraform state, and writes it to Secret Manager.

Allow the script to complete the full control-plane flow:

- Create or reuse networking and VPC connector resources.
- Create Cloud SQL and Secret Manager resources.
- Build and deploy backend and frontend Cloud Run services.
- Deploy shared streaming Cloud Function and API Gateway if enabled.
- Deploy Composer and small extractor if selected.
- Apply the control-plane database schema.
- Record deployment metadata.
- Deploy alerting if selected.

## AWS Steps After Option 1

Do not delete AWS SQS or RDS resources for this GCP-only rebuild.

After Option 1 completes, fetch the recreated GCP service account numeric IDs:

```bash
gcloud iam service-accounts describe \
  streaming-exec-sa@atg-event-streaming-platform.iam.gserviceaccount.com \
  --format='value(uniqueId)'

gcloud iam service-accounts describe \
  control-plane-api-sa@atg-event-streaming-platform.iam.gserviceaccount.com \
  --format='value(uniqueId)'
```

In AWS IAM, verify or update the OIDC provider:

- Provider URL: `https://accounts.google.com`
- Audience for the SQS OIDC flow:
  `streaming-exec-sa@atg-event-streaming-platform.iam.gserviceaccount.com`

Verify or update the AWS IAM role trust policy so it trusts the current GCP
service account unique IDs:

- `streaming-exec-sa` for runtime SQS polling.
- `control-plane-api-sa` for backend connector validation.

Verify the role has SQS permissions on the preserved queue:

- `sqs:ReceiveMessage`
- `sqs:DeleteMessage`
- `sqs:GetQueueAttributes`
- `sqs:GetQueueUrl`

The SQS resource ARN should match:

```text
arn:aws:sqs:<region>:<account-id>:<queue-name>
```

Record the AWS role ARN for connector setup. The platform fallback config key
for streaming SQS is:

```text
streaming-sqs-aws-oidc-role-arn
```

If batch SSH tunnel mode will be used later, separately verify the batch bastion
AWS role, subnet, security group, RDS security group ingress, and RDS
reachability. This is not required merely to complete Option 1 unless you are
enabling batch bastion defaults during the rebuild.

## Post-Recreate Validation

Check Cloud Run services:

```bash
gcloud run services list --region asia-south1 --project atg-event-streaming-platform
```

Check backend health using the orchestrator URL printed by bootstrap:

```bash
curl https://<orchestrator-url>/health
```

Open the frontend URL printed by bootstrap and verify login.

Update the Okta frontend app after the new UI URL is known:

- Authorized JavaScript origin: `https://<new-ui-url>`
- Redirect URI: `https://<new-ui-url>/callback`
- Sign-out URI: `https://<new-ui-url>/login`

Verify that the database schema and platform configuration were initialized
through the bootstrap/backend flow.

Create or validate the SQS connector:

- Select OIDC auth.
- Enter AWS region and SQS queue URL.
- Enter the AWS role ARN.
- Run the connector test before saving or deploying a pipeline.

If alerting was enabled, verify SMTP secrets and alerting Cloud Function
deployment.

## Assumptions

- "Delete everything" means Terraform-managed GCP platform resources only.
- AWS source resources are preserved.
- The Terraform deployer service account key is available locally.
- Existing repo tfvars are acceptable defaults unless changed during bootstrap
  prompts.
- Any new Cloud Run UI hostname must be added back to Okta after recreation.
