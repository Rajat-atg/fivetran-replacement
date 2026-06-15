locals {
  batch_runtime_regions = setunion(var.batch_runtime_regions, toset([var.location]))
  additional_small_extractor_regions = (
    local._deploy_small_extractor_source
    ? setsubtract(local.batch_runtime_regions, toset([var.location]))
    : toset([])
  )
  deploy_workspace_extractor = (
    var.deploy_control_plane
    && var.deploy_workspace_extractor
    && trimspace(var.source_bucket_name) != ""
  )
}

resource "google_cloudfunctions2_function" "small_extractor_regional" {
  for_each = local.additional_small_extractor_regions
  provider = google-beta

  name     = substr("${var.small_extractor_function_name}-${replace(each.key, "-", "")}", 0, 63)
  location = each.key

  build_config {
    runtime         = "python311"
    entry_point     = "extract_small_table"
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
    service_account_email         = google_service_account.small_extractor_runtime[0].email
    timeout_seconds               = var.small_extractor_timeout_seconds
    available_memory              = var.small_extractor_memory
    max_instance_count            = var.small_extractor_max_instances
    vpc_connector                 = lookup(var.batch_runtime_vpc_connector_ids, each.key, null)
    vpc_connector_egress_settings = "PRIVATE_RANGES_ONLY"
    environment_variables = {
      CONTROL_PLANE_PG_URL = "postgresql://${var.sql_user_name}:${local._sql_user_password}@${local.sql_private_ip}:5432/${var.sql_db_name}"
    }
  }

  lifecycle {
    precondition {
      condition     = contains(keys(var.batch_runtime_vpc_connector_ids), each.key)
      error_message = "batch_runtime_vpc_connector_ids must contain a region-local connector for every additional batch runtime region."
    }
  }
}

resource "google_cloud_run_v2_service_iam_member" "small_extractor_regional_composer" {
  for_each = google_cloudfunctions2_function.small_extractor_regional

  project  = var.project_id
  location = each.value.location
  name     = each.value.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

data "archive_file" "workspace_extractor_source" {
  count       = local.deploy_workspace_extractor ? 1 : 0
  type        = "zip"
  output_path = "/tmp/workspace-extractor-src.zip"

  source {
    content  = file("${path.module}/../batch/src/google_workspace_extractor/main.py")
    filename = "main.py"
  }
  source {
    content  = file("${path.module}/../batch/src/google_workspace_extractor/requirements.txt")
    filename = "requirements.txt"
  }
  source {
    content  = file("${path.module}/../batch/__init__.py")
    filename = "batch/__init__.py"
  }
  source {
    content  = file("${path.module}/../batch/schema_evolution.py")
    filename = "batch/schema_evolution.py"
  }
}

resource "google_storage_bucket_object" "workspace_extractor_source" {
  count  = local.deploy_workspace_extractor ? 1 : 0
  name   = "cloud-functions/workspace-extractor.zip"
  bucket = var.source_bucket_name
  source = data.archive_file.workspace_extractor_source[0].output_path
}

resource "google_service_account" "workspace_extractor_runtime" {
  count        = local.deploy_workspace_extractor ? 1 : 0
  project      = var.project_id
  account_id   = "sa-batch-workspace"
  display_name = "Runtime SA - regional batch Workspace extractor"
}

resource "google_service_account_iam_member" "workspace_extractor_deployer_act_as" {
  count              = local.deploy_workspace_extractor ? 1 : 0
  service_account_id = google_service_account.workspace_extractor_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

resource "google_project_iam_member" "workspace_extractor_roles" {
  for_each = local.deploy_workspace_extractor ? toset([
    "roles/cloudsql.client",
    "roles/secretmanager.secretAccessor",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
  ]) : toset([])

  project = var.project_id
  role    = each.key
  member  = "serviceAccount:${google_service_account.workspace_extractor_runtime[0].email}"
}

resource "google_cloudfunctions2_function" "workspace_extractor" {
  for_each = local.deploy_workspace_extractor ? local.batch_runtime_regions : toset([])
  provider = google-beta

  name     = substr("${var.workspace_extractor_function_name}-${replace(each.key, "-", "")}", 0, 63)
  location = each.key

  build_config {
    runtime         = "python311"
    entry_point     = "sheets_extractor"
    service_account = "projects/${var.project_id}/serviceAccounts/${var.cloud_build_custom_sa_account_id}@${var.project_id}.iam.gserviceaccount.com"
    source {
      storage_source {
        bucket     = var.source_bucket_name
        object     = google_storage_bucket_object.workspace_extractor_source[0].name
        generation = google_storage_bucket_object.workspace_extractor_source[0].generation
      }
    }
  }

  service_config {
    service_account_email = google_service_account.workspace_extractor_runtime[0].email
    timeout_seconds       = var.workspace_extractor_timeout_seconds
    available_memory      = var.workspace_extractor_memory
    max_instance_count    = 20
    vpc_connector = (
      each.key == var.location
      ? local.orchestrator_connector_id
      : lookup(var.batch_runtime_vpc_connector_ids, each.key, null)
    )
    vpc_connector_egress_settings = "PRIVATE_RANGES_ONLY"
    environment_variables = {
      CONTROL_PLANE_PG_URL = "postgresql://${var.sql_user_name}:${local._sql_user_password}@${local.sql_private_ip}:5432/${var.sql_db_name}"
    }
  }

  lifecycle {
    precondition {
      condition = (
        each.key == var.location
        || contains(keys(var.batch_runtime_vpc_connector_ids), each.key)
      )
      error_message = "batch_runtime_vpc_connector_ids must contain a region-local connector for every non-primary Workspace runtime region."
    }
  }

  depends_on = [
    google_project_iam_member.workspace_extractor_roles,
    google_service_account_iam_member.workspace_extractor_deployer_act_as,
  ]
}

resource "google_cloud_run_v2_service_iam_member" "workspace_extractor_composer" {
  for_each = google_cloudfunctions2_function.workspace_extractor

  project  = var.project_id
  location = each.value.location
  name     = each.value.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}
