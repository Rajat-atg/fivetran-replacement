# =============================================================================
# Cloud Composer (Airflow) for the batch pipeline
#
# Two modes, controlled by variables:
#
#   Create a new environment
#     deploy_composer                  = true
#     existing_composer_environment_name = ""   (default — leave blank)
#
#   Use an existing environment
#     deploy_composer                  = false  (default — no new resource)
#     existing_composer_environment_name = "<name-of-your-env>"
#     existing_composer_location         = "<region>"   (defaults to var.region)
#
# In both cases the output "composer_dags_bucket" is populated with the
# gs://…/dags prefix that generate_dags.py --deploy uses.
# =============================================================================

locals {
  # Location for Composer — allows an existing env in a different region
  composer_location_resolved = (
    trimspace(var.existing_composer_location) != ""
    ? var.existing_composer_location
    : var.region
  )

  # True when we are looking up an existing environment
  _use_existing_composer = (
    var.deploy_control_plane
    && trimspace(var.existing_composer_environment_name) != ""
  )

  # True when we are creating a new environment
  _create_composer = (
    var.deploy_control_plane
    && var.deploy_composer
    && trimspace(var.existing_composer_environment_name) == ""
  )

  # Resolved DAGs GCS prefix — populated from whichever path was taken
  composer_dags_gcs_prefix = local._create_composer ? (
    google_composer_environment.batch[0].config[0].dag_gcs_prefix
    ) : local._use_existing_composer ? (
    data.google_composer_environment.existing[0].config[0].dag_gcs_prefix
  ) : null

  # Composer 2 Airflow web server URL used by the backend REST API trigger path.
  composer_airflow_uri = local._create_composer ? (
    google_composer_environment.batch[0].config[0].airflow_uri
    ) : local._use_existing_composer ? (
    data.google_composer_environment.existing[0].config[0].airflow_uri
  ) : null

  # Resolved environment name
  composer_environment_name_resolved = local._create_composer ? (
    google_composer_environment.batch[0].name
    ) : local._use_existing_composer ? (
    data.google_composer_environment.existing[0].name
  ) : null

  composer_env_variables = {
    CONTROL_PLANE_PG_URL = "postgresql://${var.sql_user_name}:${local._sql_user_password}@${coalesce(local.sql_private_ip, "")}:5432/${var.sql_db_name}"
    BATCH_REPO_ROOT      = "/home/airflow/gcs/dags"
  }
}

# ---------------------------------------------------------------------------
# Service account for the new Composer environment
# ---------------------------------------------------------------------------
resource "google_service_account" "composer_runtime" {
  count = local._create_composer ? 1 : 0

  project      = var.project_id
  account_id   = "sa-batch-composer"
  display_name = "Runtime SA for batch Cloud Composer environment"
}

# Composer requires its SA to have roles/composer.worker at the project level
resource "google_project_iam_member" "composer_worker" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/composer.worker"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# Cloud SQL client so Airflow workers can reach the control-plane DB
resource "google_project_iam_member" "composer_sql_client" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# Secret Manager accessor so workers can read DB credential secrets
resource "google_project_iam_member" "composer_secret_accessor" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# Batch DAGs use batch_job.service_account for all BigQuery callables and as
# the Dataflow launch/worker identity. When that value is sa-batch-composer,
# the Composer runtime SA needs these project roles in addition to Composer,
# Cloud SQL, and Secret Manager access.
resource "google_project_iam_member" "composer_bq_data_editor" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.dataEditor"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

resource "google_project_iam_member" "composer_bq_job_user" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

resource "google_project_iam_member" "composer_dataflow_developer" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/dataflow.developer"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

resource "google_project_iam_member" "composer_dataflow_worker" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/dataflow.worker"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

resource "google_project_iam_member" "composer_storage_object_admin" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/storage.objectAdmin"
  member  = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# Composer v2 requires its GCP-managed Service Agent to have the
# ServiceAgentV2Ext role so it can manage IAM on the Composer SA.
# The service agent email is deterministic: service-{project_number}@cloudcomposer-accounts.iam.gserviceaccount.com
resource "google_project_iam_member" "composer_service_agent_v2_ext" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  role    = "roles/composer.ServiceAgentV2Ext"
  member  = "serviceAccount:service-${data.google_project.current.number}@cloudcomposer-accounts.iam.gserviceaccount.com"
}

# Allow the Terraform deployer to attach this SA to the Composer environment
resource "google_service_account_iam_member" "composer_deployer_act_as" {
  count = local._create_composer ? 1 : 0

  service_account_id = google_service_account.composer_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# Airflow tasks create BigQuery clients by impersonating batch_job.service_account.
# When that service account is the Composer runtime SA itself, the runtime SA still
# needs Token Creator on the target SA to call iamcredentials.generateAccessToken.
resource "google_service_account_iam_member" "composer_runtime_token_creator_self" {
  count = local._create_composer ? 1 : 0

  service_account_id = google_service_account.composer_runtime[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# ---------------------------------------------------------------------------
# New Cloud Composer 2 environment
# ---------------------------------------------------------------------------
resource "google_composer_environment" "batch" {
  count = local._create_composer ? 1 : 0

  project = var.project_id
  name    = var.composer_environment_name
  region  = local.composer_location_resolved

  config {
    software_config {
      image_version = var.composer_image_version

      airflow_config_overrides = {
        # Pause newly imported DAGs by default so they don't run before
        # connections and variables are configured
        "core-dags_are_paused_at_creation" = "True"
      }

      # These env vars are available to all Airflow tasks as fallbacks
      # when the Airflow Variable of the same name is not set
      # Keep the env var map consistently non-sensitive. The provider currently
      # trips over sensitivity changes during apply when CONTROL_PLANE_PG_URL
      # includes a secret-derived password.
      env_variables = local.composer_env_variables

      pypi_packages = {
        "psycopg2-binary"             = ""
        "google-cloud-bigquery"       = ""
        "google-cloud-secret-manager" = ""
      }
    }

    node_config {
      network         = local.active_vpc_id
      subnetwork      = local.active_subnet_id
      service_account = google_service_account.composer_runtime[0].email
    }

    workloads_config {
      scheduler {
        cpu       = var.composer_scheduler_cpu
        memory_gb = var.composer_scheduler_memory_gb
        count     = 1
      }
      web_server {
        cpu       = var.composer_web_server_cpu
        memory_gb = var.composer_web_server_memory_gb
      }
      worker {
        cpu       = var.composer_worker_cpu
        memory_gb = var.composer_worker_memory_gb
        min_count = var.composer_worker_min_count
        max_count = var.composer_worker_max_count
      }
    }

    environment_size = var.composer_environment_size
  }

  depends_on = [
    google_project_iam_member.composer_worker,
    google_project_iam_member.composer_sql_client,
    google_project_iam_member.composer_secret_accessor,
    google_project_iam_member.composer_bq_data_editor,
    google_project_iam_member.composer_bq_job_user,
    google_project_iam_member.composer_dataflow_developer,
    google_project_iam_member.composer_dataflow_worker,
    google_project_iam_member.composer_storage_object_admin,
    google_project_iam_member.composer_service_agent_v2_ext,
    google_service_account_iam_member.composer_deployer_act_as,
    google_service_account_iam_member.composer_runtime_token_creator_self,
    google_project_service.apis,
  ]
}

# ---------------------------------------------------------------------------
# Look up an existing Composer environment (use-existing path)
# ---------------------------------------------------------------------------
data "google_composer_environment" "existing" {
  count = local._use_existing_composer ? 1 : 0

  project = var.project_id
  region  = local.composer_location_resolved
  name    = var.existing_composer_environment_name
}
