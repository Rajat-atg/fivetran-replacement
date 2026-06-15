resource "google_service_account" "scheduler_invoker" {
  count = var.deploy_control_plane ? 1 : 0

  account_id   = local.fn_scheduler_account_id
  display_name = "Scheduler invoker for ${var.function_name}"
  project      = var.project_id
}

data "google_project" "current" {
  project_id = var.project_id
}

locals {
  scheduler_target_uri = (
    !var.deploy_pipeline
    ? null
    : (
      var.streaming_scheduler_target_uri != ""
      ? var.streaming_scheduler_target_uri
      : (
        var.deploy_api_gateway
        ? "https://${google_api_gateway_gateway.platform[0].default_hostname}/streaming/poll"
        : (
          var.use_shared_streaming_function
          ? (var.shared_streaming_cf_url != "" ? var.shared_streaming_cf_url : local.function_http_url)
          : google_cloudfunctions2_function.fn[0].service_config[0].uri
        )
      )
    )
  )
}

# Cloud Scheduler service agent must be able to mint OIDC tokens as the
# scheduler invoker SA used by http_target.oidc_token.
resource "google_service_account_iam_member" "scheduler_service_agent_token_creator" {
  count = var.deploy_pipeline && var.scheduler_enabled ? 1 : 0

  service_account_id = local.scheduler_invoker_name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${data.google_project.current.number}@gcp-sa-cloudscheduler.iam.gserviceaccount.com"
}

resource "google_cloud_run_v2_service_iam_member" "scheduler_invoker_run" {
  count = var.deploy_pipeline && var.scheduler_enabled && !var.deploy_api_gateway ? 1 : 0

  project  = var.project_id
  location = var.location
  name     = local.deploy_streaming_function ? google_cloudfunctions2_function.fn[0].name : var.function_name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${local.scheduler_invoker_email}"
}

resource "google_cloud_scheduler_job" "function_trigger" {
  count = var.deploy_pipeline && var.scheduler_enabled ? 1 : 0

  name             = var.scheduler_job_name
  description      = "Invokes ${var.function_name} on schedule"
  schedule         = var.scheduler_cron
  time_zone        = var.scheduler_timezone
  attempt_deadline = "320s"
  paused           = var.scheduler_paused

  http_target {
    http_method = "POST"
    uri         = local.scheduler_target_uri
    body = base64encode(jsonencode({
      trigger     = "cloud-scheduler"
      pipeline_id = var.pipeline_id
    }))

    oidc_token {
      service_account_email = local.scheduler_invoker_email
      audience              = local.scheduler_target_uri
    }

    headers = {
      "Content-Type" = "application/json"
    }
  }

  depends_on = [
    google_service_account_iam_member.deployer_act_as_scheduler_invoker_sa,
    google_service_account_iam_member.scheduler_service_agent_token_creator,
    google_cloud_run_v2_service_iam_member.scheduler_invoker_run,
  ]
}
