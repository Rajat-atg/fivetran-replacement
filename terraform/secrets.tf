# ---------------------------------------------------------------------------
# Secret Manager — populate DB credentials so the orchestrator backend can
# read them at runtime via the *_SECRET_ID env vars set in control_plane.tf.
#
# All four secrets are created/updated in the control-plane workspace at the
# same time as the DB instance, ensuring the stored values stay in sync with
# what Terraform provisioned.
# ---------------------------------------------------------------------------

resource "google_secret_manager_secret" "db_host" {
  count     = var.deploy_control_plane ? 1 : 0
  secret_id = local.orchestrator_db_host_secret_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "db_host" {
  count       = var.deploy_control_plane ? 1 : 0
  secret      = google_secret_manager_secret.db_host[0].id
  secret_data = google_sql_database_instance.pg[0].private_ip_address
}

resource "google_secret_manager_secret" "db_name" {
  count     = var.deploy_control_plane ? 1 : 0
  secret_id = local.orchestrator_db_name_secret_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "db_name" {
  count       = var.deploy_control_plane ? 1 : 0
  secret      = google_secret_manager_secret.db_name[0].id
  secret_data = var.sql_db_name
}

resource "google_secret_manager_secret" "db_user" {
  count     = var.deploy_control_plane ? 1 : 0
  secret_id = local.orchestrator_db_user_secret_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "db_user" {
  count       = var.deploy_control_plane ? 1 : 0
  secret      = google_secret_manager_secret.db_user[0].id
  secret_data = var.sql_user_name
}

resource "google_secret_manager_secret" "db_password" {
  count     = var.deploy_control_plane ? 1 : 0
  secret_id = local.orchestrator_db_password_secret_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "db_password" {
  count       = var.deploy_control_plane ? 1 : 0
  secret      = google_secret_manager_secret.db_password[0].id
  secret_data = local._sql_user_password
}

resource "google_secret_manager_secret" "jwt_secret" {
  count     = var.deploy_control_plane ? 1 : 0
  secret_id = local.orchestrator_jwt_secret_id

  replication {
    auto {}
  }

  depends_on = [google_project_service.apis]
}

resource "google_secret_manager_secret_version" "jwt_secret" {
  count       = var.deploy_control_plane ? 1 : 0
  secret      = google_secret_manager_secret.jwt_secret[0].id
  secret_data = local._jwt_secret
}
