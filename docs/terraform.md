# Terraform Stack Documentation

This document explains the Terraform stack under `terraform`.

Related guide:
- `docs/cloud-function-source.md` for source code zip structure, multi-file layout, and dependency management for Cloud Function.

## Scope

This stack provisions the core infrastructure for the streaming extraction pipeline on GCP:
- API enablement
- VPC network and subnet
- Private Service Access peering (for Cloud SQL private IP)
- Cloud SQL PostgreSQL instance + database + user
- Cloud Function v2 (source from GCS object)
- Runtime service account and IAM bindings
- Upload of function source zip to an existing GCS bucket

This stack expects some resources to already exist and be passed as inputs (Pub/Sub topic, BigQuery dataset, and Secret Manager secrets).

## File Map

- `versions.tf`: Terraform provider version constraints.
- `providers.tf`: `google` and `google-beta` provider configuration.
- `main.tf`: Enables required GCP APIs.
- `network.tf`: VPC, subnet, and Service Networking connection.
- `sql.tf`: Cloud SQL instance, DB, and DB user.
- `../backend/schema/control_plane_data_plane.sql`: Control plane and data plane PostgreSQL DDL.
  - Includes `COMMENT ON TABLE` and `COMMENT ON COLUMN` metadata for schema documentation in-database.
- `buckets.tf`: Reads existing source bucket and uploads zip artifact.
- `iam.tf`: Runtime service account and IAM grants.
- `function.tf`: Cloud Function v2 configuration and environment wiring.
- `variables.tf`: All input variables.
- `outputs.tf`: Useful post-deploy outputs.
- `terraform.tvars.example`: Example values.

## Resource-by-Resource

### `main.tf`

- `local.required_apis`
  - List of services required by this stack:
    - `cloudfunctions.googleapis.com`
    - `run.googleapis.com`
    - `artifactregistry.googleapis.com`
    - `cloudbuild.googleapis.com`
    - `secretmanager.googleapis.com`
    - `sqladmin.googleapis.com`
    - `servicenetworking.googleapis.com`
    - `vpcaccess.googleapis.com`
    - `compute.googleapis.com`
    - `pubsub.googleapis.com`
    - `bigquery.googleapis.com`
    - `logging.googleapis.com`

- `google_project_service.apis`
  - Enables each required API in the project.
  - `disable_on_destroy = false` means APIs stay enabled even after `terraform destroy`.

### `network.tf`

- `google_compute_network.vpc`
  - Creates custom-mode VPC (`auto_create_subnetworks = false`).

- `google_compute_subnetwork.subnet`
  - Creates regional subnet for workloads.

- `google_compute_global_address.private_service_range`
  - Reserves an internal CIDR block for Private Service Access (`purpose = "VPC_PEERING"`).

- `google_service_networking_connection.private_vpc_connection`
  - Creates Service Networking peering to `servicenetworking.googleapis.com`.
  - Required for Cloud SQL private IP.
  - `deletion_policy = "ABANDON"` avoids destroy failures when producer services still use this connection.

### `sql.tf`

- `google_sql_database_instance.pg`
  - Creates PostgreSQL 15 instance.
  - Uses private networking only:
    - `ipv4_enabled = false`
    - `private_network = google_compute_network.vpc.self_link`
  - `deletion_protection = false` so destroy is allowed.
  - Depends on Service Networking connection to avoid `SERVICE_NETWORKING_NOT_ENABLED`.

- `google_sql_database.db`
  - Creates application database inside the SQL instance.

- `google_sql_user.user`
  - Creates DB user with `sql_user_password`.

- Schema/table DDL is applied by backend API after Terraform apply (not by Terraform local-exec).

### `buckets.tf`

- `data.google_storage_bucket.fn_source`
  - Reads metadata for an existing bucket (`source_bucket_name`).
  - Terraform does not create or manage bucket lifecycle.

- `google_storage_bucket_object.fn_source_zip`
  - Uploads local zip file (`source_zip_path`) to the existing bucket as object (`source_object_name`).
  - This object is used by Cloud Function build source.

### `iam.tf`

- `google_service_account.fn_runtime`
  - Runtime identity used by the Cloud Function.

- `google_service_account.fn_build`
  - Build identity used by Cloud Functions v2 build pipeline.

- `google_service_account_iam_member.deployer_act_as_runtime_sa`
  - Grants `roles/iam.serviceAccountUser` on the runtime SA to `terraform_deployer_member`.
  - Required so the Terraform caller can set `service_account_email` on Cloud Function.

- `google_service_account_iam_member.deployer_act_as_build_sa`
  - Grants `roles/iam.serviceAccountUser` on the build SA to `terraform_deployer_member`.
  - Required so the Terraform caller can set `build_config.service_account`.

- Secret access grants:
  - `google_secret_manager_secret_iam_member.aws_access_key_accessor`
  - `google_secret_manager_secret_iam_member.aws_secret_key_accessor`
  - Grants `roles/secretmanager.secretAccessor` to runtime SA on provided secrets.

- Project/dataset/topic grants to runtime SA:
  - `google_project_iam_member.fn_cloudsql_client` (`roles/cloudsql.client`)
  - `google_pubsub_topic_iam_member.fn_pubsub_publisher` (`roles/pubsub.publisher`)
  - `google_bigquery_dataset_iam_member.fn_bq_data_editor` (`roles/bigquery.dataEditor`)
  - `google_project_iam_member.fn_bq_job_user` (`roles/bigquery.jobUser`)
  - `google_project_iam_member.fn_vpcaccess_user` (`roles/vpcaccess.user`)

- Project grants to build SA:
  - `google_project_iam_member.fn_build_cloudbuild_builder` (`roles/cloudbuild.builds.builder`)
  - `google_project_iam_member.fn_build_artifactregistry_writer` (`roles/artifactregistry.writer`)
  - `google_project_iam_member.fn_build_log_writer` (`roles/logging.logWriter`)
  - `google_project_iam_member.fn_build_storage_object_viewer` (`roles/storage.objectViewer`)

### `function.tf`

- `google_cloudfunctions2_function.fn` (provider `google-beta`)
  - Deploys Cloud Function v2.

Build configuration:
- Runtime from `var.runtime`.
- Entry point from `var.function_entry_point`.
- Build service account: `google_service_account.fn_build.email`.
- Source from:
  - bucket: `data.google_storage_bucket.fn_source.name`
  - object: `google_storage_bucket_object.fn_source_zip.name`

Service configuration:
- Runs as `google_service_account.fn_runtime.email`.
- Direct VPC attachment:
  - `network = google_compute_network.vpc.id`
  - `subnetwork = google_compute_subnetwork.subnet.id`
- Egress policy: `VPC_EGRESS_ALL_TRAFFIC`.
- Environment variables include:
  - AWS metadata and secret IDs
  - PostgreSQL connection values (`PG_HOST` is `google_sql_database_instance.pg.private_ip_address`)
  - Pub/Sub topic and BigQuery dataset references
- Memory: `512M`
- Timeout: `60s`
- Max instances: `3`

### `outputs.tf`

- `cloudsql_private_ip`
  - Private IP of SQL instance.

- `runtime_service_account`
  - Email of runtime service account.

## Variables (`variables.tf`)

### Required inputs (no default)

- `project_id` (`string`): GCP project ID.
- `region` (`string`): Region for regional resources.
- `location` (`string`): Location for Cloud Function.
- `sql_user_password` (`string`, sensitive): PostgreSQL user password.
- `source_bucket_name` (`string`): Existing GCS bucket for function artifact.
- `source_zip_path` (`string`): Local path to zip to upload.
- `pubsub_topic_name` (`string`): Existing Pub/Sub topic path/name.
- `bq_dataset_id` (`string`): Existing BigQuery dataset ID.
- `aws_access_key_secret_id` (`string`): Secret Manager secret ID for AWS access key.
- `aws_secret_key_secret_id` (`string`): Secret Manager secret ID for AWS secret key.
- `aws_sqs_queue_url` (`string`): Source SQS queue URL.
- `terraform_deployer_member` (`string`): IAM member that runs Terraform and deploys function.

### Optional inputs (defaults present)

- `vpc_name` (`string`, default: `pipeline-vpc`)
- `subnet_name` (`string`, default: `pipeline-subnet`)
- `subnet_cidr` (`string`, default: `10.10.0.0/24`)
- `service_networking_range_name` (`string`, default: `google-managed-services-range`)
- `service_networking_prefix_length` (`number`, default: `16`)
- `sql_instance_name` (`string`, default: `pipeline-pg`)
- `sql_db_name` (`string`, default: `pipeline_db`)
- `sql_user_name` (`string`, default: `pipeline_user`)
- `sql_tier` (`string`, default: `db-custom-1-3840`)
- `function_name` (`string`, default: `sqs-poller-fn`)
- `function_entry_point` (`string`, default: `main`)
- `function_source_file` (`string`, default: `main.py`)
- `runtime` (`string`, default: `python312`)
- `source_object_name` (`string`, default: `artifacts/code.zip`)
- `aws_region` (`string`, default: `ap-south-1`)
- `invoker_members` (`list(string)`, default: `[]`)

Note: `invoker_members` is currently declared but not used by any resource in this stack.

## Dependency Flow

High-level order:
1. Enable APIs (`google_project_service.apis`).
2. Create VPC/subnet.
3. Create Service Networking private range + connection.
4. Create Cloud SQL private instance.
5. Create runtime/build service accounts and IAM grants.
6. Upload function zip object to existing bucket.
7. Deploy Cloud Function referencing uploaded object and SQL private IP.

## Authentication and Permissions

Terraform uses ADC from `GOOGLE_APPLICATION_CREDENTIALS` (service account key) or `gcloud auth application-default login`.

Minimum practical requirements for deployer SA include permissions to:
- Enable services (`serviceusage.services.enable`)
- Manage networks/subnets/addresses/peering
- Create/manage Cloud SQL
- Create/manage Cloud Functions v2 and Cloud Run dependencies
- Manage project/dataset/topic IAM bindings used in this stack
- Read bucket metadata and upload object in source bucket

For source bucket access:
- Needs `storage.buckets.get` (for `data.google_storage_bucket`)
- Needs object write (`storage.objects.create`) for zip upload

## Deploy Runbook

```bash
cd terraform
cp terraform.tvars.example terraform.tfvars
# edit terraform.tfvars
terraform init
terraform plan -var-file=terraform.tfvars
terraform apply -var-file=terraform.tfvars
```

If project is new, enable foundational APIs once before Terraform:
```bash
gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com
```

## Destroy Runbook

```bash
cd terraform
terraform plan -destroy -var-file=terraform.tfvars
terraform destroy -var-file=terraform.tfvars
```

Destroy caveats:
- APIs remain enabled (`disable_on_destroy = false`).
- Service Networking connection uses `deletion_policy = "ABANDON"`; Terraform intentionally does not force-remove shared peering on destroy.
- If resources are manually deleted outside Terraform, clean state with `terraform state rm <address>` before retrying destroy.

## Operational Notes

- `source_zip_path` is resolved relative to Terraform working directory.
- Changing source zip content and re-running `terraform apply` updates the object and redeploys function source.
- Secrets are passed by secret ID and fetched at runtime by function code (Terraform does not read secret values).
- Schema migration is handled by backend API/service (`schema_manager.py`) after Terraform apply.
