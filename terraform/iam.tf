# ---------------------------------------------------------------------------
# Shared streaming CF service accounts — created once at control-plane
# deployment and reused by every streaming pipeline.
#
# Per-pipeline scoped grants (Pub/Sub publisher, BQ dataset editor) still run
# per-pipeline (count = var.deploy_pipeline) and accumulate on these shared SAs.
# ---------------------------------------------------------------------------

# Shared runtime SA for all streaming Cloud Functions.
resource "google_service_account" "fn_runtime" {
  count = var.deploy_control_plane ? 1 : 0

  account_id   = local.fn_runtime_account_id
  display_name = "Shared Streaming CF Runtime SA (${var.project_prefix})"
  project      = var.project_id
}

# Shared build SA for all streaming Cloud Function builds.
resource "google_service_account" "fn_build" {
  count = var.deploy_control_plane ? 1 : 0

  account_id   = local.fn_build_account_id
  display_name = "Shared Streaming CF Build SA (${var.project_prefix})"
  project      = var.project_id
}

# Allow Terraform deployer to attach the shared runtime SA to any CF.
resource "google_service_account_iam_member" "deployer_act_as_runtime_sa" {
  count = var.deploy_control_plane ? 1 : 0

  service_account_id = google_service_account.fn_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# Allow Terraform deployer to set the shared build SA on any CF.
resource "google_service_account_iam_member" "deployer_act_as_build_sa" {
  count = var.deploy_control_plane ? 1 : 0

  service_account_id = google_service_account.fn_build[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# Project-level grants on the shared runtime SA — applied once at control-plane
# deployment. Per-pipeline scoped grants (topic, dataset) are still per-pipeline.
resource "google_project_iam_member" "fn_cloudsql_client" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${local.fn_runtime_email}"
}

resource "google_project_iam_member" "fn_secret_accessor" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${local.fn_runtime_email}"
}

# Pub/Sub publisher on existing topic
resource "google_pubsub_topic_iam_member" "fn_pubsub_publisher" {
  count = var.deploy_pipeline && var.pubsub_topic_name != "" ? 1 : 0

  project = local.effective_pubsub_project
  topic   = var.pubsub_topic_name
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${local.fn_runtime_email}"
}

# Runtime validation uses get_topic(), which requires read permission on the topic.
resource "google_pubsub_topic_iam_member" "fn_pubsub_viewer" {
  count = var.deploy_pipeline && var.pubsub_topic_name != "" ? 1 : 0

  project = local.effective_pubsub_project
  topic   = var.pubsub_topic_name
  role    = "roles/pubsub.viewer"
  member  = "serviceAccount:${local.fn_runtime_email}"
}

# Project-level fallback so scheduler SA can invoke function-backed Cloud Run
# even when per-service IAM propagation lags.
resource "google_project_iam_member" "scheduler_invoker_run_invoker" {
  count = var.deploy_pipeline && var.scheduler_enabled ? 1 : 0

  project = var.project_id
  role    = "roles/run.invoker"
  member  = "serviceAccount:${local.scheduler_invoker_email}"
}

# BigQuery dataset writer (existing dataset)
resource "google_bigquery_dataset_iam_member" "fn_bq_data_editor" {
  count = var.deploy_pipeline && var.bq_dataset_id != "" ? 1 : 0

  dataset_id = var.bq_dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${local.fn_runtime_email}"
}

# BigQuery job user at project (shared SA — granted once at control-plane)
resource "google_project_iam_member" "fn_bq_job_user" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.fn_runtime[0].email}"
}

# Allow shared runtime SA to use VPC connector
resource "google_project_iam_member" "fn_vpcaccess_user" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/vpcaccess.user"
  member  = "serviceAccount:${google_service_account.fn_runtime[0].email}"
}

# Build SA permissions — granted once at control-plane deployment.
resource "google_project_iam_member" "fn_build_cloudbuild_builder" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/cloudbuild.builds.builder"
  member  = "serviceAccount:${google_service_account.fn_build[0].email}"
}

resource "google_project_iam_member" "fn_build_artifactregistry_writer" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/artifactregistry.writer"
  member  = "serviceAccount:${google_service_account.fn_build[0].email}"
}

resource "google_project_iam_member" "fn_build_log_writer" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.fn_build[0].email}"
}

resource "google_project_iam_member" "fn_build_storage_object_viewer" {
  count = var.deploy_control_plane ? 1 : 0

  project = var.project_id
  role    = "roles/storage.objectViewer"
  member  = "serviceAccount:${google_service_account.fn_build[0].email}"
}

# NOTE: The Google-managed bucket "gcf-v2-sources-{project_number}-{region}" only
# exists after the first Cloud Function v2 is built in this project+region, so
# a bucket-scoped IAM grant would fail with 404 on every first-time deploy.
# The project-level "fn_build_storage_object_viewer" grant above already includes
# roles/storage.objectViewer across all project buckets, covering gcf-v2-sources-*.

data "google_service_account" "existing_orchestrator_runtime" {
  count = var.deploy_pipeline && (var.grant_orchestrator_act_as_on_function_sas || var.enable_dataflow_mode) && !var.deploy_control_plane && var.orchestrator_runtime_sa_email_override == "" ? 1 : 0

  account_id = local.orchestrator_runtime_account_id
  project    = var.project_id
}

data "google_service_account" "existing_orchestrator_runtime_legacy" {
  # Google service-account data sources fail the plan when the account is not
  # found, so legacy names cannot be probed as optional fallbacks. Set
  # orchestrator_runtime_sa_email_override in pipeline-only runs that still use
  # a legacy orchestrator runtime service account.
  count = 0

  account_id = "sa-${var.orchestrator_service_name}-rt"
  project    = var.project_id
}

data "google_service_account" "existing_fn_runtime" {
  count = var.deploy_pipeline && !var.deploy_control_plane ? 1 : 0

  account_id = local.fn_runtime_account_id
  project    = var.project_id
}

data "google_service_account" "existing_fn_build" {
  count = var.deploy_pipeline && !var.deploy_control_plane ? 1 : 0

  account_id = local.fn_build_account_id
  project    = var.project_id
}

data "google_service_account" "existing_scheduler_invoker" {
  count = var.deploy_pipeline && !var.deploy_control_plane && var.scheduler_enabled ? 1 : 0

  account_id = local.fn_scheduler_account_id
  project    = var.project_id
}

data "google_service_account" "existing_streaming_dataflow_worker" {
  count = var.deploy_pipeline && !var.deploy_control_plane ? 1 : 0

  account_id = local.streaming_dataflow_sa_account_id_resolved
  project    = var.project_id
}

locals {
  cp_orchestrator_sa_suffix = substr(md5(var.orchestrator_service_name), 0, 10)
  cp_frontend_sa_suffix     = substr(md5(var.frontend_service_name), 0, 10)

  # Shared streaming CF SAs — fixed names, one set per project.
  # Override via variables if the defaults conflict with existing resources.
  fn_runtime_account_id = (
    var.streaming_cf_runtime_sa_account_id != ""
    ? var.streaming_cf_runtime_sa_account_id
    : "sa-streaming-cf-rt"
  )
  fn_build_account_id = (
    var.streaming_cf_build_sa_account_id != ""
    ? var.streaming_cf_build_sa_account_id
    : "sa-streaming-cf-bd"
  )
  fn_scheduler_account_id = (
    var.streaming_cf_scheduler_sa_account_id != ""
    ? var.streaming_cf_scheduler_sa_account_id
    : "sa-streaming-cf-sc"
  )
  orchestrator_runtime_account_id = "sa-cp-${local.cp_orchestrator_sa_suffix}-or"
  frontend_runtime_account_id     = "sa-cp-${local.cp_frontend_sa_suffix}-ui"

  orchestrator_project_roles = [
    "roles/serviceusage.serviceUsageAdmin",
    "roles/apigateway.admin",
    "roles/compute.networkAdmin",
    "roles/cloudsql.admin",
    "roles/cloudfunctions.developer",
    "roles/run.admin",
    "roles/cloudscheduler.admin",
    "roles/iam.serviceAccountAdmin",
    "roles/resourcemanager.projectIamAdmin",
    "roles/storage.admin",
    "roles/artifactregistry.admin",
    "roles/secretmanager.admin",
    "roles/pubsub.admin",
    "roles/bigquery.admin",
    "roles/dataflow.admin",
  ]

  control_plane_sink_validation_project_roles = [
    "roles/pubsub.viewer",
    "roles/bigquery.metadataViewer",
  ]

  cloud_build_custom_project_roles = [
    "roles/cloudbuild.builds.builder",
    "roles/artifactregistry.writer",
    "roles/logging.logWriter",
    "roles/storage.admin",
  ]

  orchestrator_runtime_email = var.deploy_pipeline && (var.grant_orchestrator_act_as_on_function_sas || var.enable_dataflow_mode) ? try(coalesce(
    var.orchestrator_runtime_sa_email_override != "" ? var.orchestrator_runtime_sa_email_override : null,
    try(google_service_account.orchestrator_runtime[0].email, null),
    try(data.google_service_account.existing_orchestrator_runtime[0].email, null),
    try(data.google_service_account.existing_orchestrator_runtime_legacy[0].email, null),
  ), null) : null
}

resource "google_project_iam_member" "orchestrator_required_roles" {
  for_each = var.deploy_control_plane && var.orchestrator_enabled ? toset(local.orchestrator_project_roles) : []

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

resource "google_project_iam_member" "orchestrator_sink_validation_roles" {
  for_each = var.deploy_control_plane && var.orchestrator_enabled ? toset(local.control_plane_sink_validation_project_roles) : []

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

resource "google_project_iam_member" "frontend_sink_validation_roles" {
  for_each = var.deploy_control_plane && var.frontend_enabled ? toset(local.control_plane_sink_validation_project_roles) : []

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.frontend_runtime[0].email}"
}

resource "google_service_account" "cloud_build_custom" {
  count = var.deploy_control_plane ? 1 : 0

  account_id   = var.cloud_build_custom_sa_account_id
  display_name = "Custom Cloud Build SA for streaming bootstrap image builds"
}

resource "google_project_iam_member" "cloud_build_custom_required_roles" {
  for_each = var.deploy_control_plane ? toset(local.cloud_build_custom_project_roles) : []

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.cloud_build_custom[0].email}"
}

resource "google_service_account_iam_member" "deployer_act_as_cloud_build_custom_sa" {
  count = var.deploy_control_plane ? 1 : 0

  service_account_id = google_service_account.cloud_build_custom[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

resource "google_project_iam_member" "orchestrator_cloudsql_client" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

resource "google_project_iam_member" "orchestrator_secret_accessor" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  project = var.project_id
  role    = "roles/secretmanager.secretAccessor"
  member  = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

resource "google_project_iam_member" "orchestrator_vpcaccess_user" {
  count = var.deploy_control_plane && var.orchestrator_enabled && var.orchestrator_use_vpc_connector ? 1 : 0

  project = var.project_id
  role    = "roles/vpcaccess.user"
  member  = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

resource "google_service_account_iam_member" "deployer_act_as_orchestrator_runtime_sa" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  service_account_id = google_service_account.orchestrator_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

resource "google_service_account_iam_member" "deployer_act_as_frontend_runtime_sa" {
  count = var.deploy_control_plane && var.frontend_enabled ? 1 : 0

  service_account_id = google_service_account.frontend_runtime[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

resource "google_service_account_iam_member" "orchestrator_act_as_runtime_sa" {
  count = var.deploy_pipeline && var.grant_orchestrator_act_as_on_function_sas && local.orchestrator_runtime_email != null ? 1 : 0

  service_account_id = local.fn_runtime_name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${local.orchestrator_runtime_email}"
}

resource "google_service_account_iam_member" "orchestrator_act_as_build_sa" {
  count = var.deploy_pipeline && var.grant_orchestrator_act_as_on_function_sas && local.orchestrator_runtime_email != null ? 1 : 0

  service_account_id = local.fn_build_name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${local.orchestrator_runtime_email}"
}

resource "google_service_account_iam_member" "deployer_act_as_scheduler_invoker_sa" {
  count = var.deploy_pipeline && var.scheduler_enabled ? 1 : 0

  service_account_id = local.scheduler_invoker_name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# ---------------------------------------------------------------------------
# Batch pipeline — Dataflow worker service account
# ---------------------------------------------------------------------------
# Dataflow workers impersonate this SA when running JDBC batch jobs.
# It is intentionally separate from the streaming fn_runtime SA so batch and
# streaming pipelines can be granted, rotated, and audited independently.
#
# Permissions granted:
#   dataflow.worker       — standard Dataflow worker role (reads job spec, writes metrics)
#   dataflow.viewer       — read job metrics after completion for resource logging
#   bigquery.jobUser      — submit BQ load/query jobs
#   bigquery.dataEditor   — write rows to destination + staging tables
#   storage.objectAdmin   — read/write Dataflow temp files and the JDBC driver JAR
#   secretmanager.secretAccessor — read the batch source credential secret_ref at runtime
#   artifactregistry.reader — pull Flex Template/container artifacts when stored in Artifact Registry
#   logging.logWriter      — write worker/runtime logs
# ---------------------------------------------------------------------------

locals {
  batch_dataflow_sa_account_id_resolved = (
    var.batch_dataflow_sa_account_id != ""
    ? var.batch_dataflow_sa_account_id
    : "sa-batch-df-${substr(md5(var.project_prefix), 0, 8)}-wk"
  )

  batch_dataflow_project_roles = [
    "roles/dataflow.worker",
    "roles/dataflow.viewer",
    "roles/bigquery.jobUser",
    "roles/bigquery.dataEditor",
    "roles/storage.objectAdmin",
    "roles/secretmanager.secretAccessor",
    "roles/artifactregistry.reader",
    "roles/logging.logWriter",
  ]
}

resource "google_service_account" "batch_dataflow_worker" {
  count = var.deploy_control_plane ? 1 : 0

  account_id   = local.batch_dataflow_sa_account_id_resolved
  display_name = "Dataflow worker SA for batch JDBC pipelines (${var.project_prefix})"
  project      = var.project_id
}

resource "google_project_iam_member" "batch_dataflow_worker_roles" {
  for_each = var.deploy_control_plane ? toset(local.batch_dataflow_project_roles) : []

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.batch_dataflow_worker[0].email}"
}

resource "google_artifact_registry_repository_iam_member" "batch_dataflow_worker_template_image_reader" {
  count = var.deploy_control_plane && trimspace(var.batch_dataflow_artifact_registry_repo_name) != "" ? 1 : 0

  project    = var.project_id
  location   = var.region
  repository = var.batch_dataflow_artifact_registry_repo_name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.batch_dataflow_worker[0].email}"

  depends_on = [google_project_service.apis]
}

# Allow the Terraform deployer to attach this SA to Dataflow jobs it launches.
resource "google_service_account_iam_member" "deployer_act_as_batch_dataflow_worker" {
  count = var.deploy_control_plane ? 1 : 0

  service_account_id = google_service_account.batch_dataflow_worker[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# Allow the orchestrator (backend) to impersonate the Dataflow SA when
# submitting Dataflow jobs via the batch pipeline API.
resource "google_service_account_iam_member" "orchestrator_act_as_batch_dataflow_worker" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  service_account_id = google_service_account.batch_dataflow_worker[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}

# Allow Airflow tasks running as the Composer runtime SA to launch Flex Template
# jobs with the dedicated batch Dataflow worker service account.
resource "google_service_account_iam_member" "composer_act_as_batch_dataflow_worker" {
  count = var.deploy_control_plane && local._create_composer ? 1 : 0

  service_account_id = google_service_account.batch_dataflow_worker[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# DataflowStartFlexTemplateOperator uses impersonation_chain with the batch
# worker SA, so Composer also needs Token Creator on that target identity.
resource "google_service_account_iam_member" "composer_token_creator_batch_dataflow_worker" {
  count = var.deploy_control_plane && local._create_composer ? 1 : 0

  service_account_id = google_service_account.batch_dataflow_worker[0].name
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:${google_service_account.composer_runtime[0].email}"
}

# ---------------------------------------------------------------------------
# Streaming pipeline — Dataflow relay worker service account
# ---------------------------------------------------------------------------
# Shared SA reused by all streaming Dataflow jobs. Created once at control-plane
# deployment. Per-pipeline Terraform grants this SA subscriber access on the
# intermediate Pub/Sub relay topic it provisions.
#
# Permissions granted:
#   dataflow.worker               — standard Dataflow worker role
#   pubsub.subscriber             — read from intermediate relay topic
#   pubsub.viewer                 — inspect topic/subscription metadata
#   bigquery.dataEditor           — write rows to user BQ sink
#   bigquery.jobUser              — submit BQ load/query jobs
#   cloudsql.client               — read pipeline + contract config from Postgres
#   secretmanager.secretAccessor  — read DB password and other secrets at runtime
#   compute.networkUser           — attach workers to the configured subnet
#   storage.objectAdmin           — read/write Dataflow temp and staging objects
#   artifactregistry.reader       — pull the streaming Flex Template image
# ---------------------------------------------------------------------------

locals {
  streaming_dataflow_sa_account_id_resolved = (
    var.streaming_dataflow_sa_account_id != ""
    ? var.streaming_dataflow_sa_account_id
    : "sa-streaming-df-relay"
  )

  streaming_dataflow_project_roles = [
    "roles/dataflow.worker",
    "roles/pubsub.subscriber",
    "roles/pubsub.viewer",
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/cloudsql.client",
    "roles/secretmanager.secretAccessor",
    "roles/compute.networkUser",
    "roles/storage.objectAdmin",
    "roles/artifactregistry.reader",
  ]

  fn_runtime_email = (
    var.deploy_control_plane
    ? google_service_account.fn_runtime[0].email
    : try(data.google_service_account.existing_fn_runtime[0].email, "")
  )
  fn_runtime_name = (
    var.deploy_control_plane
    ? google_service_account.fn_runtime[0].name
    : try(data.google_service_account.existing_fn_runtime[0].name, "")
  )
  fn_build_email = (
    var.deploy_control_plane
    ? google_service_account.fn_build[0].email
    : try(data.google_service_account.existing_fn_build[0].email, "")
  )
  fn_build_name = (
    var.deploy_control_plane
    ? google_service_account.fn_build[0].name
    : try(data.google_service_account.existing_fn_build[0].name, "")
  )
  scheduler_invoker_email = (
    var.deploy_control_plane
    ? google_service_account.scheduler_invoker[0].email
    : try(data.google_service_account.existing_scheduler_invoker[0].email, "")
  )
  scheduler_invoker_name = (
    var.deploy_control_plane
    ? google_service_account.scheduler_invoker[0].name
    : try(data.google_service_account.existing_scheduler_invoker[0].name, "")
  )
  streaming_dataflow_worker_email = (
    var.deploy_control_plane
    ? google_service_account.streaming_dataflow_worker[0].email
    : try(data.google_service_account.existing_streaming_dataflow_worker[0].email, "")
  )
  streaming_dataflow_worker_name = (
    var.deploy_control_plane
    ? google_service_account.streaming_dataflow_worker[0].name
    : try(data.google_service_account.existing_streaming_dataflow_worker[0].name, "")
  )
}

resource "google_service_account" "streaming_dataflow_worker" {
  count = var.deploy_control_plane ? 1 : 0

  account_id   = local.streaming_dataflow_sa_account_id_resolved
  display_name = "Streaming Dataflow Relay Worker (${var.project_prefix})"
  project      = var.project_id
}

resource "google_project_iam_member" "streaming_dataflow_worker_roles" {
  for_each = var.deploy_control_plane ? toset(local.streaming_dataflow_project_roles) : []

  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.streaming_dataflow_worker[0].email}"
}

resource "google_artifact_registry_repository_iam_member" "streaming_dataflow_worker_template_image_reader" {
  count = var.deploy_control_plane && trimspace(var.streaming_dataflow_artifact_registry_repo_name) != "" ? 1 : 0

  project    = var.project_id
  location   = var.region
  repository = var.streaming_dataflow_artifact_registry_repo_name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.streaming_dataflow_worker[0].email}"

  depends_on = [google_project_service.apis]
}

# Allow the Terraform deployer to attach this SA to Dataflow jobs it launches.
resource "google_service_account_iam_member" "deployer_act_as_streaming_dataflow_worker" {
  count = var.deploy_control_plane ? 1 : 0

  service_account_id = google_service_account.streaming_dataflow_worker[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = var.terraform_deployer_member
}

# Pipeline-only Dataflow applies are launched by the Cloud Run orchestrator, so
# that runtime SA must be allowed to attach the shared Dataflow worker SA.
resource "google_service_account_iam_member" "orchestrator_act_as_existing_streaming_dataflow_worker" {
  count = var.deploy_pipeline && var.enable_dataflow_mode && !var.deploy_control_plane ? 1 : 0

  service_account_id = local.streaming_dataflow_worker_name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${local.orchestrator_runtime_email}"
}

# Allow the orchestrator (backend) to impersonate this SA when launching
# per-pipeline Dataflow streaming jobs.
resource "google_service_account_iam_member" "orchestrator_act_as_streaming_dataflow_worker" {
  count = var.deploy_control_plane && var.orchestrator_enabled ? 1 : 0

  service_account_id = google_service_account.streaming_dataflow_worker[0].name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.orchestrator_runtime[0].email}"
}
