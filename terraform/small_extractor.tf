# =============================================================================
# Small-table extractor Cloud Function (batch pipeline)
#
# Deployed in the control-plane workspace alongside Cloud Composer.
# Invoked per-table by the Airflow DAG via call_small_extractor_cf in
# dag_util.py.  The CF reads its own config from the control-plane DB,
# extracts from the source RDBMS, and writes a staging table in BigQuery.
#
# Gate:   deploy_control_plane = true  AND  deploy_small_extractor = true
#
# Source: batch/src/small_extractor/
#         Zip and upload to GCS before running terraform apply:
#           cd batch/src/small_extractor
#           zip -r ../../../<source_bucket>/.../small_extractor.zip .
#         Or point small_extractor_source_zip_path at the local zip.
#
# Modes:
#   deploy_small_extractor = true   → creates CF, SA, IAM, uploads ZIP
#   deploy_small_extractor = false  → no resources created; set the Airflow
#                                     Variable small_extractor_cf_url manually
# =============================================================================

locals {
  _source_bucket_name              = trimspace(var.source_bucket_name)
  _deploy_small_extractor          = var.deploy_control_plane && var.deploy_small_extractor
  _deploy_small_extractor_source   = local._deploy_small_extractor && local._source_bucket_name != ""
  _small_extractor_source_dir      = "${path.module}/../batch/src/small_extractor"
  _small_extractor_source_zip_path = trimspace(var.small_extractor_source_zip_path)
  _small_extractor_generated_zip_path = (
    local._small_extractor_source_zip_path != ""
    ? local._small_extractor_source_zip_path
    : "/tmp/small-extractor-src.zip"
  )
  _small_extractor_use_existing_zip = (
    local._small_extractor_source_zip_path != ""
    ? fileexists(local._small_extractor_source_zip_path)
    : false
  )
  _small_extractor_effective_zip_path = (
    local._small_extractor_use_existing_zip
    ? local._small_extractor_source_zip_path
    : local._small_extractor_generated_zip_path
  )

  # Resolved direct backend CF URL — populated after the CF is created; "" when
  # not deployed. DAG runtime calls must use platform_config.api_gateway_url
  # with /extraction/run instead of this direct URL.
  small_extractor_cf_url = (
    local._deploy_small_extractor
    ? try(google_cloudfunctions2_function.small_extractor[0].service_config[0].uri, "")
    : ""
  )
}

data "archive_file" "small_extractor_source" {
  count = local._deploy_small_extractor_source && !local._small_extractor_use_existing_zip ? 1 : 0

  type        = "zip"
  source_dir  = local._small_extractor_source_dir
  output_path = local._small_extractor_generated_zip_path
}

# ---------------------------------------------------------------------------
# Runtime service account
# ---------------------------------------------------------------------------
resource "google_service_account" "small_extractor_runtime" {
  count = local._deploy_small_extractor ? 1 : 0

  project      = var.project_id
  account_id   = "sa-batch-small-ext"
  display_name = "Runtime SA — batch small-table extractor CF"
}

# Cloud SQL client — needed to connect to the control-plane DB
resource "google_project_iam_member" "small_extractor_sql_client" {
  count = local._deploy_small_extractor ? 1 : 0

  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.small_extractor_runtime[0].email}"
}

# Secret Manager accessor — source-DB credentials are stored in Secret Manager
resource "google_project_iam_member" "small_extractor_secret_accessor" {
  count = local._deploy_small_extractor ? 1 : 0

  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.small_extractor_runtime[0].email}"
}

# BigQuery data editor — writes to BQ staging tables
resource "google_project_iam_member" "small_extractor_bq_data_editor" {
  count = local._deploy_small_extractor ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.small_extractor_runtime[0].email}"
}

# BigQuery job user — required to submit BQ load jobs
resource "google_project_iam_member" "small_extractor_bq_job_user" {
  count = local._deploy_small_extractor ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.small_extractor_runtime[0].email}"
}

# VPC Access user — required for the Gen2 function to attach to the shared
# Serverless VPC Access connector used for private control-plane/source access.
resource "google_project_iam_member" "small_extractor_vpcaccess_user" {
  count = local._deploy_small_extractor && var.orchestrator_use_vpc_connector ? 1 : 0

  project = var.project_id
  role    = "roles/vpcaccess.user"
  member  = "serviceAccount:${google_service_account.small_extractor_runtime[0].email}"
}

# Allow the Terraform deployer to attach this SA to the Cloud Function
resource "google_service_account_iam_member" "small_extractor_deployer_act_as" {
  count = local._deploy_small_extractor ? 1 : 0

  service_account_id = google_service_account.small_extractor_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# ---------------------------------------------------------------------------
# Cloud Function Gen2
# ---------------------------------------------------------------------------
resource "google_cloudfunctions2_function" "small_extractor" {
  count = local._deploy_small_extractor_source ? 1 : 0

  provider = google-beta

  name     = var.small_extractor_function_name
  location = var.location

  build_config {
    # python311 matches the runtime used in batch/src/small_extractor/main.py
    runtime     = "python311"
    entry_point = "extract_small_table"
    # Reuse the shared Cloud Build SA created by the control-plane workspace
    service_account = "projects/${var.project_id}/serviceAccounts/${var.cloud_build_custom_sa_account_id}@${var.project_id}.iam.gserviceaccount.com"
    source {
      storage_source {
        bucket     = var.source_bucket_name
        object     = google_storage_bucket_object.small_extractor_source[0].name
        generation = google_storage_bucket_object.small_extractor_source[0].generation
      }
    }
  }

  service_config {
    service_account_email = google_service_account.small_extractor_runtime[0].email

    timeout_seconds  = var.small_extractor_timeout_seconds
    available_memory = var.small_extractor_memory
    # Multiple Airflow tasks may invoke the CF concurrently (one per table).
    # Set max_instance_count high enough to handle the largest chunk size.
    max_instance_count = var.small_extractor_max_instances

    # Route only private-range traffic through VPC so the CF can reach the
    # Cloud SQL private IP.  Reuses the VPC connector created for the
    # orchestrator Cloud Run service.
    vpc_connector                 = local.orchestrator_connector_id
    vpc_connector_egress_settings = "PRIVATE_RANGES_ONLY"

    environment_variables = {
      # Fallback connection string used when pg_conn_str is not in the POST body.
      # Composer workers pass it explicitly, so this is a safety net.
      CONTROL_PLANE_PG_URL = "postgresql://${var.sql_user_name}:${local._sql_user_password}@${local.sql_private_ip}:5432/${var.sql_db_name}"
    }
  }

  depends_on = [
    google_project_service.apis,
    google_storage_bucket_object.small_extractor_source,
    google_service_account.small_extractor_runtime,
    google_service_account_iam_member.small_extractor_deployer_act_as,
    google_project_iam_member.small_extractor_sql_client,
    google_project_iam_member.small_extractor_secret_accessor,
    google_project_iam_member.small_extractor_bq_data_editor,
    google_project_iam_member.small_extractor_bq_job_user,
    google_project_iam_member.small_extractor_vpcaccess_user,
  ]
}

# ---------------------------------------------------------------------------
# Invoker binding
# When the API Gateway is NOT deployed, allow unauthenticated invocation so
# Composer DAGs can call the CF directly via the VPC connector.
# When the gateway IS deployed, invocation is restricted to the gateway SA
# (see api_gateway.tf: gateway_invoker_small_extractor).
# ---------------------------------------------------------------------------
resource "google_cloud_run_v2_service_iam_member" "small_extractor_invoker" {
  count = local._deploy_small_extractor && !var.deploy_api_gateway ? 1 : 0

  project  = var.project_id
  location = var.location
  name     = google_cloudfunctions2_function.small_extractor[0].name
  role     = "roles/run.invoker"
  member   = "allUsers"
}
