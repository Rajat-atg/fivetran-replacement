# ---------------------------------------------------------------------------
# Streaming pipeline — Dataflow mode resources
# ---------------------------------------------------------------------------
# Provisioned only when deploy_pipeline=true AND enable_dataflow_mode=true.
#
# Per-pipeline resources:
#   - Intermediate Pub/Sub relay topic (CF relay publishes here)
#   - Pub/Sub pull subscription (Dataflow reads from here)
#   - IAM: CF runtime SA → pubsub.publisher on relay topic
#   - IAM: streaming Dataflow SA → pubsub.subscriber on relay subscription
#   - Dataflow Flex Template streaming job
#
# The shared SA (sa-streaming-df-relay) is created in iam.tf and reused here.
# ---------------------------------------------------------------------------

locals {
  streaming_pipeline_resource_name = (
    var.use_shared_streaming_function && var.pipeline_id != null
    ? "pipeline-${substr(replace(var.pipeline_id, "-", ""), 0, 32)}"
    : var.function_name
  )
  relay_topic_name        = "relay-${local.streaming_pipeline_resource_name}"
  relay_subscription_name = "relay-sub-${local.streaming_pipeline_resource_name}"
}

# Intermediate relay topic — CF relay publishes SQS events here.
resource "google_pubsub_topic" "relay_topic" {
  count = var.deploy_pipeline && var.enable_dataflow_mode ? 1 : 0

  name    = local.relay_topic_name
  project = var.project_id

  message_retention_duration = "86400s" # 24 hours
}

# Pull subscription — Dataflow job reads from here.
resource "google_pubsub_subscription" "relay_subscription" {
  count = var.deploy_pipeline && var.enable_dataflow_mode ? 1 : 0

  name    = local.relay_subscription_name
  topic   = google_pubsub_topic.relay_topic[0].id
  project = var.project_id

  ack_deadline_seconds = 60

  expiration_policy {
    ttl = "" # never expire
  }

}

# CF relay SA → pubsub.publisher on the relay topic.
resource "google_pubsub_topic_iam_member" "fn_relay_publisher" {
  count = var.deploy_pipeline && var.enable_dataflow_mode ? 1 : 0

  project = var.project_id
  topic   = google_pubsub_topic.relay_topic[0].name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${local.fn_runtime_email}"
}

# CF relay connectivity check calls get_topic(), which requires pubsub.topics.get.
resource "google_pubsub_topic_iam_member" "fn_relay_viewer" {
  count = var.deploy_pipeline && var.enable_dataflow_mode ? 1 : 0

  project = var.project_id
  topic   = google_pubsub_topic.relay_topic[0].name
  role    = "roles/pubsub.viewer"
  member  = "serviceAccount:${local.fn_runtime_email}"
}

# Streaming Dataflow SA → pubsub.subscriber on the relay subscription.
resource "google_pubsub_subscription_iam_member" "streaming_df_subscriber" {
  count = var.deploy_pipeline && var.enable_dataflow_mode ? 1 : 0

  project      = var.project_id
  subscription = google_pubsub_subscription.relay_subscription[0].name
  role         = "roles/pubsub.subscriber"
  member       = "serviceAccount:${local.streaming_dataflow_worker_email}"

  depends_on = [google_service_account.streaming_dataflow_worker]
}

# Dataflow Flex Template streaming job.
resource "google_dataflow_flex_template_job" "streaming_job" {
  count = var.deploy_pipeline && var.enable_dataflow_mode ? 1 : 0

  provider                = google-beta
  name                    = "streaming-${local.streaming_pipeline_resource_name}"
  project                 = var.project_id
  region                  = var.location
  container_spec_gcs_path = var.dataflow_flex_template_gcs_path

  on_delete = "drain"

  service_account_email = local.streaming_dataflow_worker_email
  subnetwork            = "regions/${var.location}/subnetworks/${var.subnet_name}"
  temp_location         = "gs://${var.source_bucket_name}/dataflow-temp/${local.streaming_pipeline_resource_name}"
  staging_location      = "gs://${var.source_bucket_name}/dataflow-staging/${local.streaming_pipeline_resource_name}"
  machine_type          = var.worker_machine_type
  num_workers           = var.min_workers
  max_workers           = var.max_workers

  parameters = {
    pipeline_id           = var.pipeline_id
    subscription          = google_pubsub_subscription.relay_subscription[0].id
    bq_dataset            = var.bq_dataset_id
    bq_table              = var.bq_table_id
    project_id            = var.project_id
    pg_host               = local.sql_private_ip
    pg_db                 = var.sql_db_name
    pg_user               = var.sql_user_name
    pg_password_secret_id = trimspace(var.sql_user_password_secret_id) != "" ? var.sql_user_password_secret_id : local.orchestrator_db_password_secret_id
    dq_project            = var.project_id
    dq_dataset            = var.dq_bq_dataset
  }

  depends_on = [
    google_pubsub_subscription.relay_subscription,
    google_pubsub_subscription_iam_member.streaming_df_subscriber,
    google_pubsub_topic_iam_member.fn_relay_viewer,
    google_service_account_iam_member.deployer_act_as_streaming_dataflow_worker,
    google_service_account_iam_member.orchestrator_act_as_existing_streaming_dataflow_worker,
  ]
}
