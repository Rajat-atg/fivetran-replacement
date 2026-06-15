# ---------------------------------------------------------------------------
# Auto-generated SQL password
#
# When var.sql_user_password is left blank (the default), Terraform generates
# a strong random password and stores it in Secret Manager.  The value is
# never written to any tfvars file — retrieve it from Secret Manager or from
# the terraform output "sql_user_password" after apply.
#
# To bring your own password: set sql_user_password in a gitignored secrets
# tfvars file (see terraform.control-plane.secrets.auto.tfvars.example).
# ---------------------------------------------------------------------------

resource "random_password" "sql_user_password" {
  count = var.deploy_control_plane && var.sql_user_password == "" ? 1 : 0

  length           = 32
  special          = true
  override_special = "!#$%&*-_=+?" # chars safe in PostgreSQL DSN strings
  min_upper        = 2
  min_lower        = 2
  min_numeric      = 2
  min_special      = 2

  # Regenerate only when the DB instance or user changes — not on every apply.
  keepers = {
    instance = var.sql_instance_name
    user     = var.sql_user_name
  }
}

resource "random_password" "jwt_secret" {
  count = var.deploy_control_plane && var.jwt_secret == "" ? 1 : 0

  length      = 64
  special     = false # hex-safe chars only — avoids shell/env escaping issues
  min_upper   = 4
  min_lower   = 4
  min_numeric = 4

  keepers = {
    service = "orchestrator"
  }
}

locals {
  # Use the provided password when set, otherwise use the generated one.
  # Always mark sensitive so nonsensitive() in composer.tf works regardless of
  # which branch is taken (random_password may have count=0, returning a plain "").
  _sql_user_password = sensitive(
    var.sql_user_password != ""
    ? var.sql_user_password
    : try(random_password.sql_user_password[0].result, "")
  )

  _jwt_secret = (
    var.jwt_secret != ""
    ? var.jwt_secret
    : try(random_password.jwt_secret[0].result, "")
  )
}

# ---------------------------------------------------------------------------
# Shared PostgreSQL instance — created once per project during control-plane
# deployment and reused by all pipeline workspaces.
# ---------------------------------------------------------------------------

resource "google_sql_database_instance" "pg" {
  count = var.deploy_control_plane ? 1 : 0

  name                = var.sql_instance_name
  region              = var.region
  database_version    = "POSTGRES_15"
  deletion_protection = false

  settings {
    tier = var.sql_tier

    ip_configuration {
      ipv4_enabled    = var.sql_enable_public_ip
      private_network = local.active_vpc_self_link
    }
  }

  depends_on = [
    google_project_service.apis,
    google_service_networking_connection.private_vpc_connection[0]
  ]
}

resource "google_sql_database" "db" {
  count = var.deploy_control_plane ? 1 : 0

  name     = var.sql_db_name
  instance = google_sql_database_instance.pg[0].name
}

resource "google_sql_user" "user" {
  count = var.deploy_control_plane ? 1 : 0

  name     = var.sql_user_name
  instance = google_sql_database_instance.pg[0].name
  password = local._sql_user_password

  depends_on = [google_sql_database.db[0]]
}

# ---------------------------------------------------------------------------
# Data source — pipeline workspaces reference the existing shared instance
# without creating a new one.
# ---------------------------------------------------------------------------

data "google_sql_database_instance" "pg_existing" {
  count = (var.deploy_pipeline || var.deploy_alerting) && !var.deploy_control_plane ? 1 : 0
  name  = var.sql_instance_name
}

# ---------------------------------------------------------------------------
# Unified locals — use these throughout the module regardless of workspace.
# ---------------------------------------------------------------------------

locals {
  sql_private_ip = try(
    google_sql_database_instance.pg[0].private_ip_address,
    data.google_sql_database_instance.pg_existing[0].private_ip_address,
    null
  )
  sql_instance_name_resolved = try(
    google_sql_database_instance.pg[0].name,
    data.google_sql_database_instance.pg_existing[0].name,
    var.sql_instance_name
  )
}
