# ---------------------------------------------------------------------------
# Alerting Cloud Function — runs in its own Terraform workspace ("alerting").
#
# Prereqs (created by the control-plane workspace):
#   • GCS source bucket         (var.source_bucket_name)
#   • VPC connector             (var.orchestrator_vpc_connector_name)
#   • Cloud SQL instance        (var.sql_instance_name)
#
# Trigger: deploy_alerting = true in terraform.alerting.auto.tfvars
# ---------------------------------------------------------------------------

# Look up the shared VPC connector only when alerting is running outside the
# control-plane path. During a control-plane apply, reuse the connector that is
# managed/resolved in control_plane.tf so planning does not require it to
# already exist.
data "google_vpc_access_connector" "alerting" {
  count = (
    var.deploy_alerting
    && !(
      var.deploy_control_plane
      && var.orchestrator_enabled
      && var.orchestrator_use_vpc_connector
    )
  ) ? 1 : 0
  project = var.project_id
  region  = var.region
  name    = var.orchestrator_vpc_connector_name
}

locals {
  alerting_connector_id = var.deploy_alerting ? coalesce(
    try(local.orchestrator_connector_id, null),
    try(data.google_vpc_access_connector.alerting[0].id, null),
  ) : null
}

# Upload zipped source to GCS.
resource "google_storage_bucket_object" "alerting_source" {
  count  = var.deploy_alerting ? 1 : 0
  name   = var.alerting_source_object_name
  bucket = var.source_bucket_name
  source = var.alerting_source_zip_path
}

# Runtime service account for the alerting CF.
resource "google_service_account" "alerting_fn_runtime" {
  count        = var.deploy_alerting ? 1 : 0
  project      = var.project_id
  account_id   = "sa-alerting-fn-rt"
  display_name = "Alerting CF Runtime SA"
}

resource "google_project_iam_member" "alerting_secret_accessor" {
  count   = var.deploy_alerting ? 1 : 0
  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.alerting_fn_runtime[0].email}"
}

resource "google_project_iam_member" "alerting_sql_client" {
  count   = var.deploy_alerting ? 1 : 0
  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.alerting_fn_runtime[0].email}"
}

# Allow the Terraform deployer to act as the alerting runtime SA when creating
# the Cloud Function (Gen2 requires iam.serviceaccounts.actAs on the runtime SA).
resource "google_service_account_iam_member" "alerting_deployer_act_as" {
  count              = var.deploy_alerting ? 1 : 0
  service_account_id = google_service_account.alerting_fn_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# Alerting Cloud Function (gen2).
resource "google_cloudfunctions2_function" "alerting_fn" {
  count    = var.deploy_alerting ? 1 : 0
  provider = google-beta

  name     = var.alerting_function_name
  location = var.location

  build_config {
    runtime         = "python312"
    entry_point     = "main"
    service_account = "projects/${var.project_id}/serviceAccounts/${var.cloud_build_custom_sa_account_id}@${var.project_id}.iam.gserviceaccount.com"
    source {
      storage_source {
        bucket = var.source_bucket_name
        object = google_storage_bucket_object.alerting_source[0].name
      }
    }
  }

  service_config {
    service_account_email = google_service_account.alerting_fn_runtime[0].email
    timeout_seconds       = 300
    available_memory      = "256Mi"
    max_instance_count    = 3

    vpc_connector                 = local.alerting_connector_id
    vpc_connector_egress_settings = "PRIVATE_RANGES_ONLY"

    environment_variables = {
      GCP_PROJECT_ID          = local.effective_gcp_project_id
      PG_HOST                 = local.sql_private_ip
      PG_DB                   = var.sql_db_name
      PG_USER                 = var.sql_user_name
      PG_PASSWORD_SECRET_ID   = trimspace(var.sql_user_password_secret_id) != "" ? var.sql_user_password_secret_id : local.orchestrator_db_password_secret_id
      SMTP_HOST_SECRET_ID     = var.alerting_smtp_host_secret_id
      SMTP_USER_SECRET_ID     = var.alerting_smtp_user_secret_id
      SMTP_PASSWORD_SECRET_ID = var.alerting_smtp_password_secret_id
      ALERT_FROM_EMAIL        = var.alerting_from_email
    }
  }

  depends_on = [
    google_storage_bucket_object.alerting_source,
    google_service_account.alerting_fn_runtime,
    google_service_account_iam_member.alerting_deployer_act_as,
  ]
}

# When the API Gateway is NOT deployed, allow unauthenticated invocation so
# Composer DAGs / streaming CFs can POST directly.
# When the gateway IS deployed, invocation is restricted to the gateway SA
# (see api_gateway.tf: gateway_invoker_alerting).
resource "google_cloud_run_v2_service_iam_member" "alerting_fn_invoker" {
  count    = var.deploy_alerting && !var.deploy_api_gateway ? 1 : 0
  project  = var.project_id
  location = var.location
  name     = google_cloudfunctions2_function.alerting_fn[0].name
  role     = "roles/run.invoker"
  member   = "allUsers"
}

locals {
  # When the gateway is active, route the scheduler through it; otherwise hit
  # the CF directly.  The gateway local is defined in api_gateway.tf.
  _alerting_scheduler_uri = (
    trimspace(var.alerting_scheduler_target_uri) != ""
    ? trimspace(var.alerting_scheduler_target_uri)
    : (
      var.deploy_alerting && var.deploy_api_gateway
      ? "https://${google_api_gateway_gateway.platform[0].default_hostname}/alerts"
      : (var.deploy_alerting ? try(google_cloudfunctions2_function.alerting_fn[0].service_config[0].uri, "") : "")
    )
  )
}

# Cloud Scheduler — daily summary at 9 AM UTC.
resource "google_cloud_scheduler_job" "alerting_daily_summary" {
  count     = var.deploy_alerting && var.alerting_scheduler_enabled ? 1 : 0
  project   = var.project_id
  region    = var.region
  name      = "${var.alerting_function_name}-daily-summary"
  schedule  = var.alerting_scheduler_cron
  time_zone = "UTC"

  http_target {
    http_method = "POST"
    uri         = local._alerting_scheduler_uri

    body    = base64encode(jsonencode({ alert_type = "daily_summary" }))
    headers = { "Content-Type" = "application/json" }

    oidc_token {
      service_account_email = google_service_account.alerting_fn_runtime[0].email
    }
  }

  depends_on = [google_cloudfunctions2_function.alerting_fn]
}

output "alerting_cf_url" {
  value       = var.deploy_alerting ? try(google_cloudfunctions2_function.alerting_fn[0].service_config[0].uri, "") : ""
  description = "HTTP URL of the alerting CF. Set as ALERTING_CF_URL in streaming CFs and Composer DAGs."
}
