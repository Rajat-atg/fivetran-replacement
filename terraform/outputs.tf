output "cloudsql_private_ip" {
  value = local.sql_private_ip
}

output "cloudsql_instance_name" {
  value = local.sql_instance_name_resolved
}

output "runtime_service_account" {
  value = (var.deploy_pipeline || local.deploy_streaming_function) ? local.fn_runtime_email : null
}

output "function_http_url" {
  value = local.deploy_streaming_function ? try(google_cloudfunctions2_function.fn[0].service_config[0].uri, local.function_http_url) : (var.shared_streaming_cf_url != "" ? var.shared_streaming_cf_url : null)
}

output "scheduler_job_name" {
  value = var.deploy_pipeline && var.scheduler_enabled ? google_cloud_scheduler_job.function_trigger[0].name : null
}

output "scheduler_target_uri" {
  value       = var.deploy_pipeline && var.scheduler_enabled ? local.scheduler_target_uri : null
  description = "HTTP target URI configured on the per-pipeline Cloud Scheduler job."
}

output "orchestrator_service_name" {
  value = var.orchestrator_service_name
}

output "orchestrator_url" {
  value = var.deploy_control_plane && var.orchestrator_enabled ? google_cloud_run_v2_service.orchestrator[0].uri : null
}

output "frontend_url" {
  value = var.deploy_control_plane && var.frontend_enabled ? google_cloud_run_v2_service.frontend[0].uri : null
}

output "orchestrator_runtime_sa_email" {
  value = var.deploy_control_plane && var.orchestrator_enabled ? google_service_account.orchestrator_runtime[0].email : null
}

output "frontend_runtime_sa_email" {
  value = var.deploy_control_plane && var.frontend_enabled ? google_service_account.frontend_runtime[0].email : null
}

output "cloud_build_custom_sa_email" {
  value = var.deploy_control_plane ? google_service_account.cloud_build_custom[0].email : null
}

output "composer_dags_bucket" {
  description = "GCS DAGs bucket prefix for the Composer environment (gs://…/dags). Set this as gcp.composer_dags_bucket in batch/dag_generator/dag_config.json before running generate_dags.py --deploy."
  value       = local.composer_dags_gcs_prefix
}

output "composer_airflow_url" {
  description = "Airflow web server URL for the Composer environment. Used by the backend to trigger and poll DAG runs through the Airflow REST API."
  value       = local.composer_airflow_uri
}

output "composer_environment_name" {
  description = "Resolved name of the Cloud Composer environment (new or existing)."
  value       = local.composer_environment_name_resolved
}

output "sql_user_password" {
  description = "The Cloud SQL user password. Auto-generated when sql_user_password variable is blank. Store this in your secrets manager — it is not recoverable from Terraform state in plain text after the first apply."
  value       = local._sql_user_password
  sensitive   = true
}

output "jwt_secret" {
  description = "The JWT signing secret. Auto-generated when jwt_secret variable is blank. Stored in Secret Manager — retrieve with: terraform output -raw jwt_secret"
  value       = local._jwt_secret
  sensitive   = true
}

output "batch_dataflow_sa_email" {
  description = "Email of the Dataflow batch worker SA. Paste into tests/api/test_config.yaml → batch.job.service_account and into any POST /api/v1/batch/jobs request body."
  value       = var.deploy_control_plane ? google_service_account.batch_dataflow_worker[0].email : null
}

output "streaming_cf_runtime_sa_email" {
  description = "Email of the shared streaming CF runtime SA (sa-streaming-cf-rt). Used by all streaming Cloud Functions. Populated into platform_config by the bootstrap script."
  value       = var.deploy_control_plane ? google_service_account.fn_runtime[0].email : null
}

output "streaming_dataflow_sa_email" {
  description = "Email of the shared streaming Dataflow relay worker SA. Used by all per-pipeline Dataflow streaming jobs. Populate streaming_pipeline_runtime.dataflow_worker_sa in the bootstrap script."
  value       = var.deploy_control_plane ? google_service_account.streaming_dataflow_worker[0].email : null
}

output "relay_pubsub_topic" {
  description = "Fully-qualified name of the intermediate Pub/Sub relay topic for this pipeline (projects/…/topics/relay-<fn>). Written to streaming_pipeline_runtime.pubsub_topic."
  value       = var.deploy_pipeline && var.enable_dataflow_mode ? google_pubsub_topic.relay_topic[0].id : null
}

output "relay_pubsub_subscription" {
  description = "Fully-qualified name of the relay Pub/Sub subscription consumed by the Dataflow job (projects/…/subscriptions/relay-sub-<fn>). Written to streaming_pipeline_runtime.pubsub_subscription."
  value       = var.deploy_pipeline && var.enable_dataflow_mode ? google_pubsub_subscription.relay_subscription[0].id : null
}

output "dataflow_job_id" {
  description = "ID of the Dataflow Flex Template streaming job for this pipeline. Written to streaming_pipeline_runtime by the bootstrap script."
  value       = var.deploy_pipeline && var.enable_dataflow_mode ? google_dataflow_flex_template_job.streaming_job[0].job_id : null
}

output "dataflow_job_name" {
  description = "Name of the Dataflow Flex Template streaming job for this pipeline."
  value       = var.deploy_pipeline && var.enable_dataflow_mode ? google_dataflow_flex_template_job.streaming_job[0].name : null
}

# GCS URIs for the JDBC drivers — resolved for whichever upload method was used.
# Use these values for batch.connection.driver_jar_gcs in test_config.yaml.
locals {
  _pg_jar_name = (
    var.postgres_driver_jar_local_path != ""
    ? basename(var.postgres_driver_jar_local_path)
    : "postgresql-${var.postgres_driver_version}.jar"
  )
  _my_jar_name = (
    var.mysql_driver_jar_local_path != ""
    ? basename(var.mysql_driver_jar_local_path)
    : "mysql-connector-j-${var.mysql_driver_version}.jar"
  )
  _ms_jar_name = (
    var.mssql_driver_jar_local_path != ""
    ? basename(var.mssql_driver_jar_local_path)
    : "mssql-jdbc-${var.mssql_driver_version}.jar"
  )
  _drivers_uploaded = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && (var.download_jdbc_drivers || var.postgres_driver_jar_local_path != "")
  )
}

output "postgres_jdbc_driver_gcs_uri" {
  description = "GCS URI of the PostgreSQL JDBC driver JAR. Use as driver_jar_gcs in batch connection config."
  value       = local._drivers_uploaded ? "gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/${local._pg_jar_name}" : null
}

output "mysql_jdbc_driver_gcs_uri" {
  description = "GCS URI of the MySQL Connector/J JAR."
  value = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && (var.download_jdbc_drivers || var.mysql_driver_jar_local_path != "")
  ) ? "gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/${local._my_jar_name}" : null
}

output "mssql_jdbc_driver_gcs_uri" {
  description = "GCS URI of the Microsoft JDBC Driver for SQL Server JAR."
  value = (
    var.deploy_control_plane
    && var.source_bucket_name != ""
    && (var.download_jdbc_drivers || var.mssql_driver_jar_local_path != "")
  ) ? "gs://${var.source_bucket_name}/${var.batch_jdbc_drivers_prefix}/${local._ms_jar_name}" : null
}

output "small_extractor_cf_url" {
  description = "HTTPS URL of the small-table extractor Cloud Function. Set as Airflow Variable 'small_extractor_cf_url' when deploy_small_extractor=false or when using an existing Composer environment."
  value       = local.small_extractor_cf_url
}

output "batch_small_extractor_urls_by_region" {
  description = "Regional small-table extractor URLs keyed by destination region."
  value = merge(
    local._deploy_small_extractor ? { (var.location) = local.small_extractor_cf_url } : {},
    { for region, fn in google_cloudfunctions2_function.small_extractor_regional : region => fn.service_config[0].uri }
  )
}

output "batch_workspace_extractor_urls_by_region" {
  description = "Regional Google Workspace extractor URLs keyed by destination region."
  value       = { for region, fn in google_cloudfunctions2_function.workspace_extractor : region => fn.service_config[0].uri }
}
