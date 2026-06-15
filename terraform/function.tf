locals {
  effective_gcp_project_id = var.gcp_project_id != null ? var.gcp_project_id : var.project_id
  effective_pubsub_project = var.pubsub_project_id != "" ? var.pubsub_project_id : local.effective_gcp_project_id
  effective_bq_project     = var.bq_project_id != "" ? var.bq_project_id : local.effective_gcp_project_id
  function_http_url        = "https://${var.location}-${var.project_id}.cloudfunctions.net/${var.function_name}"
  deploy_streaming_function = var.deploy_streaming_function && (
    var.deploy_control_plane || (var.deploy_pipeline && !var.use_shared_streaming_function)
  )
}

resource "google_cloudfunctions2_function" "fn" {
  count = local.deploy_streaming_function ? 1 : 0

  provider = google-beta

  name     = var.function_name
  location = var.location

  build_config {
    runtime         = var.runtime
    entry_point     = var.function_entry_point
    service_account = "projects/${var.project_id}/serviceAccounts/${local.fn_build_email}"
    environment_variables = {
      GOOGLE_FUNCTION_SOURCE = var.function_source_file
    }

    source {
      storage_source {
        bucket     = var.source_bucket_name
        object     = google_storage_bucket_object.fn_source_zip[0].name
        generation = google_storage_bucket_object.fn_source_zip[0].generation
      }
    }
  }

  service_config {
    service_account_email = local.fn_runtime_email

    # Direct VPC attachment (NO connector)
    direct_vpc_network_interface {
      network    = local.active_vpc_id
      subnetwork = local.active_subnet_id
    }

    # Route egress via VPC as configured per environment.
    direct_vpc_egress = var.function_direct_vpc_egress

    environment_variables = merge({
      AWS_AUTH_METHOD           = var.aws_auth_method
      AWS_OIDC_ROLE_ARN         = var.aws_oidc_role_arn
      CF_ALLOCATED_VCPUS        = tostring(var.cf_allocated_vcpus)
      CF_MEMORY_MB              = tostring(var.cf_memory_mb)
      CF_CPU_PRICE_PER_VCPU_SEC = tostring(var.cf_cpu_price_per_vcpu_sec)
      CF_MEM_PRICE_PER_GB_SEC   = tostring(var.cf_mem_price_per_gb_sec)

      PG_HOST               = local.sql_private_ip
      PG_DB                 = var.sql_db_name
      PG_PORT               = var.sql_instance_port
      PG_USER               = var.sql_user_name
      PG_PASSWORD_SECRET_ID = trimspace(var.sql_user_password_secret_id) != "" ? var.sql_user_password_secret_id : local.orchestrator_db_password_secret_id

      GCP_PROJECT_ID = local.effective_gcp_project_id
      }, (var.deploy_pipeline && !var.use_shared_streaming_function && var.pipeline_id != null) ? {
      PIPELINE_ID = var.pipeline_id
    } : {})

    available_memory   = "512M"
    timeout_seconds    = var.function_timeout_seconds
    max_instance_count = 3
  }

  depends_on = [
    google_project_service.apis,
    google_service_account_iam_member.deployer_act_as_runtime_sa,
    google_service_account_iam_member.deployer_act_as_build_sa,
    google_project_iam_member.fn_build_cloudbuild_builder,
    google_project_iam_member.fn_build_artifactregistry_writer,
    google_project_iam_member.fn_build_log_writer,
    google_project_iam_member.fn_build_storage_object_viewer,
    google_storage_bucket_object.fn_source_zip,
    google_service_account_iam_member.orchestrator_act_as_runtime_sa,
    google_service_account_iam_member.orchestrator_act_as_build_sa,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "function_invoker_members" {
  for_each = local.deploy_streaming_function && !var.deploy_api_gateway ? toset(var.invoker_members) : toset([])

  project  = var.project_id
  location = var.location
  name     = google_cloudfunctions2_function.fn[0].name
  role     = "roles/run.invoker"
  member   = each.value
}
