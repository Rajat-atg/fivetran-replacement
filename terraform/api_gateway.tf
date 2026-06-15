# =============================================================================
# GCP Cloud API Gateway — single entry point for all Cloud Function invocations
#
# Routes:
#   POST /streaming/poll  → streaming CF
#   POST /alerts          → alerting CF
#   POST /extraction/run  → small-extractor CF
#
# Gate: deploy_api_gateway = true and at least one backend CF enabled
#
# After deploying, the bootstrap script reads `api_gateway_url` output and
# upserts it into `platform_config` so runtime callers (streaming CF,
# Airflow DAGs) use the gateway URL without hardcoded env vars.
# =============================================================================

locals {
  _api_gateway_region = var.api_gateway_region != "" ? var.api_gateway_region : var.region

  # Count/for_each gates must be fully known during planning. Backend URLs may
  # come from Cloud Functions created in the same apply, so decide gateway shape
  # from static deployment flags and explicit URL inputs instead.
  _include_streaming_gateway_path = local.deploy_streaming_function || var.api_gateway_streaming_cf_url != ""
  _include_alerting_gateway_path = (
    var.deploy_alerting || var.api_gateway_alerting_cf_url != ""
  )
  _include_small_extractor_gateway_path = (
    local._deploy_small_extractor || var.api_gateway_small_extractor_cf_url != ""
  )

  _deploy_gateway = (
    var.deploy_api_gateway &&
    (
      local._include_streaming_gateway_path ||
      local._include_small_extractor_gateway_path ||
      local._include_alerting_gateway_path
    )
  )

  # Resolved CF URLs for the OpenAPI spec — populated from the CF resources
  # when all three are deployed; empty strings otherwise (gateway not active).
  _streaming_cf_url = (
    var.api_gateway_streaming_cf_url != ""
    ? var.api_gateway_streaming_cf_url
    : (local.deploy_streaming_function
      ? coalesce(
        try(google_cloudfunctions2_function.fn[0].service_config[0].uri, null),
        local.function_http_url,
      )
    : "")
  )
  _alerting_cf_url_gw = (
    var.api_gateway_alerting_cf_url != ""
    ? var.api_gateway_alerting_cf_url
    : (var.deploy_alerting
      ? coalesce(
        try(google_cloudfunctions2_function.alerting_fn[0].service_config[0].uri, null),
        "https://${var.location}-${var.project_id}.cloudfunctions.net/${var.alerting_function_name}",
      )
    : "")
  )
  _small_extractor_cf_url_gw = (
    var.api_gateway_small_extractor_cf_url != ""
    ? var.api_gateway_small_extractor_cf_url
    : (local._deploy_small_extractor
      ? coalesce(
        try(google_cloudfunctions2_function.small_extractor[0].service_config[0].uri, null),
        "https://${var.location}-${var.project_id}.cloudfunctions.net/${var.small_extractor_function_name}",
      )
    : "")
  )
}

# ---------------------------------------------------------------------------
# Dedicated service account that the API Gateway uses to call backend CFs
# ---------------------------------------------------------------------------
resource "google_service_account" "api_gateway_sa" {
  count = local._deploy_gateway ? 1 : 0

  project      = var.project_id
  account_id   = "${var.pipeline_prefix}-apigw-sa"
  display_name = "API Gateway backend invoker SA"
}

resource "google_service_account_iam_member" "deployer_act_as_api_gateway_sa" {
  count = local._deploy_gateway ? 1 : 0

  service_account_id = google_service_account.api_gateway_sa[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

resource "google_service_account_iam_member" "orchestrator_act_as_api_gateway_sa" {
  count = local._deploy_gateway && var.orchestrator_enabled ? 1 : 0

  service_account_id = google_service_account.api_gateway_sa[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

# Allow the gateway SA to invoke each CF (Cloud Run service)
resource "google_cloud_run_v2_service_iam_member" "gateway_invoker_streaming" {
  count = local._deploy_gateway && local._include_streaming_gateway_path ? 1 : 0

  project  = var.project_id
  location = var.location
  name     = local.deploy_streaming_function ? google_cloudfunctions2_function.fn[0].name : var.function_name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.api_gateway_sa[0].email}"
}

resource "google_cloud_run_v2_service_iam_member" "gateway_invoker_alerting" {
  count = local._deploy_gateway && local._include_alerting_gateway_path ? 1 : 0

  project  = var.project_id
  location = var.location
  name     = var.deploy_alerting ? google_cloudfunctions2_function.alerting_fn[0].name : var.alerting_function_name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.api_gateway_sa[0].email}"
}

resource "google_cloud_run_v2_service_iam_member" "gateway_invoker_small_extractor" {
  count = local._deploy_gateway && local._include_small_extractor_gateway_path ? 1 : 0

  project  = var.project_id
  location = var.location
  name     = local._deploy_small_extractor ? google_cloudfunctions2_function.small_extractor[0].name : var.small_extractor_function_name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.api_gateway_sa[0].email}"
}

# ---------------------------------------------------------------------------
# API Gateway resources
# ---------------------------------------------------------------------------
resource "google_api_gateway_api" "platform" {
  count    = local._deploy_gateway ? 1 : 0
  provider = google-beta

  project = var.project_id
  api_id  = "${var.pipeline_prefix}-platform-gateway"
}

resource "google_api_gateway_api_config" "platform" {
  count    = local._deploy_gateway ? 1 : 0
  provider = google-beta

  project              = var.project_id
  api                  = google_api_gateway_api.platform[0].api_id
  api_config_id_prefix = "${var.pipeline_prefix}-config-"

  gateway_config {
    backend_config {
      google_service_account = google_service_account.api_gateway_sa[0].email
    }
  }

  openapi_documents {
    document {
      path = "spec.yaml"
      contents = base64encode(templatefile("${path.module}/api_gateway_spec.yaml.tmpl", {
        gateway_title                = "${var.pipeline_prefix} Platform Gateway"
        gateway_hostname             = "${var.pipeline_prefix}-platform-gw-${var.project_id}.${local._api_gateway_region}.gateway.dev"
        include_streaming_path       = local._include_streaming_gateway_path
        include_alerting_path        = local._include_alerting_gateway_path
        include_small_extractor_path = local._include_small_extractor_gateway_path
        streaming_cf_url             = local._streaming_cf_url
        alerting_cf_url              = local._alerting_cf_url_gw
        small_extractor_cf_url       = local._small_extractor_cf_url_gw
      }))
    }
  }

  lifecycle {
    create_before_destroy = true
  }

  depends_on = [
    google_api_gateway_api.platform,
    google_service_account.api_gateway_sa,
    google_service_account_iam_member.deployer_act_as_api_gateway_sa,
    google_service_account_iam_member.orchestrator_act_as_api_gateway_sa,
  ]
}

resource "google_api_gateway_gateway" "platform" {
  count    = local._deploy_gateway ? 1 : 0
  provider = google-beta

  project    = var.project_id
  region     = local._api_gateway_region
  api_config = google_api_gateway_api_config.platform[0].id
  gateway_id = "${var.pipeline_prefix}-platform-gw"

  depends_on = [google_api_gateway_api_config.platform]
}

# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------
output "api_gateway_url" {
  value       = local._deploy_gateway ? "https://${google_api_gateway_gateway.platform[0].default_hostname}" : ""
  description = "API Gateway base URL. After deployment, the bootstrap script upserts this into platform_config.api_gateway_url so runtime callers use the gateway without hardcoded env vars."
}
