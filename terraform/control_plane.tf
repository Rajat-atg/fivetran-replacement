resource "google_service_account" "orchestrator_runtime" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  account_id   = local.orchestrator_runtime_account_id
  display_name = "Runtime SA for ${var.orchestrator_service_name}"
}

resource "google_service_account" "frontend_runtime" {
  count = var.deploy_control_plane && var.frontend_enabled ? 1 : 0

  account_id   = local.frontend_runtime_account_id
  display_name = "Runtime SA for ${var.frontend_service_name}"
}

resource "google_vpc_access_connector" "orchestrator" {
  count = var.deploy_control_plane && var.orchestrator_enabled && var.orchestrator_use_vpc_connector && var.create_orchestrator_vpc_connector ? 1 : 0

  name          = var.orchestrator_vpc_connector_name
  region        = var.region
  network       = local.active_vpc_name
  ip_cidr_range = var.orchestrator_vpc_connector_cidr
  min_instances = var.orchestrator_vpc_connector_min_instances
  max_instances = var.orchestrator_vpc_connector_max_instances

  depends_on = [google_compute_subnetwork.subnet]
}

data "google_vpc_access_connector" "orchestrator_existing" {
  count = var.deploy_control_plane && var.orchestrator_enabled && var.orchestrator_use_vpc_connector && !var.create_orchestrator_vpc_connector ? 1 : 0

  project = var.project_id
  region  = var.region
  name    = var.orchestrator_vpc_connector_name
}

locals {
  control_plane_secret_prefix = trimspace(var.pipeline_prefix) != "" ? lower(var.pipeline_prefix) : "streaming"
  control_plane_env_name      = lower(trimspace(var.control_plane_env_name))
  control_plane_env_id        = uuidv5("dns", "environment:${var.project_id}:${local.control_plane_env_name}")
  orchestrator_connector_id = var.deploy_control_plane && var.orchestrator_enabled && var.orchestrator_use_vpc_connector ? coalesce(
    try(google_vpc_access_connector.orchestrator[0].id, null),
    try(data.google_vpc_access_connector.orchestrator_existing[0].id, null),
  ) : null
  orchestrator_db_host_secret_id     = trimspace(var.orchestrator_db_host_secret_id) != "" ? var.orchestrator_db_host_secret_id : "${local.control_plane_secret_prefix}-${var.project_id}-db-host"
  orchestrator_db_name_secret_id     = trimspace(var.orchestrator_db_name_secret_id) != "" ? var.orchestrator_db_name_secret_id : "${local.control_plane_secret_prefix}-${var.project_id}-db-name"
  orchestrator_db_user_secret_id     = trimspace(var.orchestrator_db_user_secret_id) != "" ? var.orchestrator_db_user_secret_id : "${local.control_plane_secret_prefix}-${var.project_id}-db-user"
  orchestrator_db_password_secret_id = trimspace(var.orchestrator_db_password_secret_id) != "" ? var.orchestrator_db_password_secret_id : "${local.control_plane_secret_prefix}-${var.project_id}-sql-user-password"
  orchestrator_jwt_secret_id         = "${local.control_plane_secret_prefix}-${var.project_id}-jwt-secret"
}

resource "google_cloud_run_v2_service" "orchestrator" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  name                = var.orchestrator_service_name
  location            = var.region
  deletion_protection = false

  template {
    service_account = google_service_account.orchestrator_runtime[0].email

    containers {
      image = var.orchestrator_image

      ports {
        container_port = 8080
      }

      resources {
        limits = {
          cpu    = var.orchestrator_cpu
          memory = var.orchestrator_memory
        }
      }

      env {
        name  = "TERRAFORM_ROOT"
        value = "/app/terraform"
      }

      env {
        name  = "GCP_PROJECT_ID"
        value = var.project_id
      }

      env {
        name  = "BACKEND_GCP_PROJECT_ID"
        value = var.project_id
      }

      env {
        name  = "CONTROL_PLANE_ENV_NAME"
        value = local.control_plane_env_name
      }

      env {
        name  = "CONTROL_PLANE_ENV_ID"
        value = local.control_plane_env_id
      }

      env {
        name  = "BATCH_DATAFLOW_TEMPLATE_GCS_PATH"
        value = var.batch_dataflow_template_gcs_path
      }

      env {
        name  = "WORKSPACE_EXTRACTOR_URL"
        value = var.workspace_extractor_url
      }

      env {
        name  = "WORKSPACE_CREDENTIAL_REF"
        value = var.workspace_credential_ref
      }

      env {
        name  = "WORKSPACE_SERVICE_ACCOUNTS"
        value = var.workspace_service_accounts
      }

      env {
        name  = "COMPOSER_ENVIRONMENT_NAME"
        value = local.composer_environment_name_resolved != null ? local.composer_environment_name_resolved : ""
      }

      env {
        name  = "COMPOSER_DAGS_BUCKET"
        value = local.composer_dags_gcs_prefix != null ? local.composer_dags_gcs_prefix : ""
      }

      env {
        name  = "TERRAFORM_DEPLOYER_MEMBER"
        value = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
      }

      env {
        name  = "DB_HOST_SECRET_ID"
        value = local.orchestrator_db_host_secret_id
      }

      env {
        name  = "DB_NAME_SECRET_ID"
        value = local.orchestrator_db_name_secret_id
      }

      env {
        name  = "DB_USER_SECRET_ID"
        value = local.orchestrator_db_user_secret_id
      }

      env {
        name  = "DB_PASSWORD_SECRET_ID"
        value = local.orchestrator_db_password_secret_id
      }

      env {
        name  = "JWT_SECRET_SECRET_ID"
        value = local.orchestrator_jwt_secret_id
      }
    }

    dynamic "vpc_access" {
      for_each = var.orchestrator_use_vpc_connector ? [1] : []
      content {
        connector = local.orchestrator_connector_id
        egress    = "PRIVATE_RANGES_ONLY"
      }
    }
  }

  ingress = var.orchestrator_ingress

  depends_on = [
    google_service_account_iam_member.deployer_act_as_orchestrator_runtime_sa,
    google_project_iam_member.orchestrator_vpcaccess_user,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "orchestrator_unauth" {
  count = var.deploy_control_plane && var.orchestrator_enabled && var.allow_unauthenticated_orchestrator ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.orchestrator[0].name
  role     = "roles/run.invoker"
  member   = "allUsers"
}

resource "google_cloud_run_v2_service" "frontend" {
  count = var.deploy_control_plane && var.frontend_enabled ? 1 : 0

  name                = var.frontend_service_name
  location            = var.region
  deletion_protection = false

  template {
    service_account = google_service_account.frontend_runtime[0].email

    containers {
      image = var.frontend_image

      ports {
        container_port = 8080
      }

      env {
        name  = "BACKEND_UPSTREAM_URL"
        value = var.orchestrator_enabled ? google_cloud_run_v2_service.orchestrator[0].uri : ""
      }
    }
  }

  ingress = "INGRESS_TRAFFIC_ALL"

  depends_on = [google_service_account_iam_member.deployer_act_as_frontend_runtime_sa]
}

resource "google_cloud_run_v2_service_iam_member" "frontend_unauth" {
  count = var.deploy_control_plane && var.frontend_enabled && var.allow_unauthenticated_frontend ? 1 : 0

  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.frontend[0].name
  role     = "roles/run.invoker"
  member   = "allUsers"
}
