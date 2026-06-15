# ---------------------------------------------------------------------------
# JDBC driver JARs — uploaded to source_bucket_name/batch/drivers/
# ---------------------------------------------------------------------------
# Dataflow workers need the JDBC driver JAR at runtime to connect to the
# source RDS database.  Download the JAR locally first, then set the
# corresponding *_driver_jar_local_path variable in your tfvars file.
# Terraform uploads the file to GCS on the next apply.
#
# PostgreSQL: https://jdbc.postgresql.org/download/
# MySQL:      https://dev.mysql.com/downloads/connector/j/ (Platform Independent)
# SQL Server: https://learn.microsoft.com/en-us/sql/connect/jdbc/download-microsoft-jdbc-driver-for-sql-server
#
# After apply, copy the output value (e.g. postgres_jdbc_driver_gcs_uri) into:
#   - tests/api/test_config.yaml → batch.connection.driver_jar_gcs
#   - Any batch_connection API call body → driver_jar_gcs field
# ---------------------------------------------------------------------------

resource "google_storage_bucket_object" "postgres_jdbc_driver" {
  count = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && var.postgres_driver_jar_local_path != ""
  ) ? 1 : 0

  bucket = var.source_bucket_name
  name   = "${var.batch_jdbc_drivers_prefix}/${basename(var.postgres_driver_jar_local_path)}"
  source = var.postgres_driver_jar_local_path
}

resource "google_storage_bucket_object" "mysql_jdbc_driver" {
  count = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && var.mysql_driver_jar_local_path != ""
  ) ? 1 : 0

  bucket = var.source_bucket_name
  name   = "${var.batch_jdbc_drivers_prefix}/${basename(var.mysql_driver_jar_local_path)}"
  source = var.mysql_driver_jar_local_path
}

resource "google_storage_bucket_object" "mssql_jdbc_driver" {
  count = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && var.mssql_driver_jar_local_path != ""
  ) ? 1 : 0

  bucket = var.source_bucket_name
  name   = "${var.batch_jdbc_drivers_prefix}/${basename(var.mssql_driver_jar_local_path)}"
  source = var.mssql_driver_jar_local_path
}

# ---------------------------------------------------------------------------

# ---------------------------------------------------------------------------
# Auto-download from Maven Central (download_jdbc_drivers = true)
# ---------------------------------------------------------------------------
# Downloads the three JDBC driver JARs via curl and uploads them straight to
# GCS using gsutil — no local file staging required.
# Re-runs automatically when any driver version variable changes.
# ---------------------------------------------------------------------------

resource "null_resource" "download_and_upload_jdbc_drivers" {
  count = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && var.download_jdbc_drivers
  ) ? 1 : 0

  triggers = {
    postgres_version = var.postgres_driver_version
    mysql_version    = var.mysql_driver_version
    mssql_version    = var.mssql_driver_version
    bucket           = var.source_bucket_name
    prefix           = var.batch_jdbc_drivers_prefix
  }

  provisioner "local-exec" {
    command = <<-EOT
      set -e
      TMP=$(mktemp -d)
      trap "rm -rf $TMP" EXIT

      echo "==> Downloading JDBC drivers to $TMP"

      PG_JAR="postgresql-${var.postgres_driver_version}.jar"
      echo "  PostgreSQL: $PG_JAR"
      curl -fsSL -o "$TMP/$PG_JAR" \
        "https://repo1.maven.org/maven2/org/postgresql/postgresql/${var.postgres_driver_version}/$PG_JAR"
      gsutil -q cp "$TMP/$PG_JAR" "gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/$PG_JAR"

      MY_JAR="mysql-connector-j-${var.mysql_driver_version}.jar"
      echo "  MySQL:      $MY_JAR"
      curl -fsSL -o "$TMP/$MY_JAR" \
        "https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/${var.mysql_driver_version}/$MY_JAR"
      gsutil -q cp "$TMP/$MY_JAR" "gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/$MY_JAR"

      MS_JAR="mssql-jdbc-${var.mssql_driver_version}.jar"
      echo "  SQL Server: $MS_JAR"
      curl -fsSL -o "$TMP/$MS_JAR" \
        "https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/${var.mssql_driver_version}/$MS_JAR"
      gsutil -q cp "$TMP/$MS_JAR" "gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/$MS_JAR"

      echo "==> JDBC drivers uploaded to gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/"
    EOT
  }
}

# ---------------------------------------------------------------------------

resource "google_storage_bucket_object" "fn_source_zip" {
  count = local.deploy_streaming_function && var.source_bucket_name != "" && var.source_zip_path != "" ? 1 : 0

  name   = var.source_object_name
  bucket = var.source_bucket_name
  source = var.source_zip_path
}

# Upload the small-table extractor source zip.
# If small_extractor_source_zip_path points to a missing file, Terraform
# zips batch/src/small_extractor into that path first and uploads the result.
resource "google_storage_bucket_object" "small_extractor_source" {
  count = (
    var.deploy_control_plane
    && var.deploy_small_extractor
    && trimspace(var.source_bucket_name) != ""
  ) ? 1 : 0

  name   = var.small_extractor_source_object_name
  bucket = var.source_bucket_name
  source = local._small_extractor_effective_zip_path

  depends_on = [
    data.archive_file.small_extractor_source,
  ]
}
