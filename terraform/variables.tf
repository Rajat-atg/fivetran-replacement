variable "project_id" {
  type = string
}

variable "project_prefix" {
  type        = string
  default     = ""
  description = "Project-scoped prefix for naming conventions."
}

variable "pipeline_prefix" {
  type        = string
  default     = ""
  description = "Pipeline-scoped prefix used for runtime resource naming."
}

variable "region" {
  type = string
}

variable "location" {
  type = string
} # for some resources; usually same as region

variable "api_gateway_region" {
  type        = string
  default     = ""
  description = "Region for API Gateway gateways. Leave empty to use var.region. API Gateway supports a smaller region set than Cloud Functions/Cloud Run."
}

variable "api_gateway_streaming_cf_url" {
  type        = string
  default     = ""
  description = "Existing streaming Cloud Function URL to expose through API Gateway. Leave empty until the function is deployed."
}

variable "shared_streaming_cf_url" {
  type        = string
  default     = ""
  description = "Existing shared streaming Cloud Function URL used by per-pipeline schedulers when use_shared_streaming_function=true and API Gateway is disabled."
}

variable "streaming_scheduler_target_uri" {
  type        = string
  default     = ""
  description = "Explicit URI for per-pipeline Cloud Scheduler jobs. Set to API Gateway /streaming/poll or the shared streaming Cloud Function URL."
}

variable "api_gateway_alerting_cf_url" {
  type        = string
  default     = ""
  description = "Existing alerting Cloud Function URL to expose through API Gateway. Leave empty until the function is deployed."
}

variable "api_gateway_small_extractor_cf_url" {
  type        = string
  default     = ""
  description = "Existing small extractor Cloud Function URL to expose through API Gateway. Leave empty to use the Terraform-managed small extractor URL when deployed."
}

variable "gcp_project_id" {
  type        = string
  default     = null
  description = "Project id passed to runtime as env var. Defaults to project_id when null."
}

variable "pipeline_id" {
  type        = string
  default     = null
  description = "Pipeline id passed to per-pipeline resources and Cloud Scheduler payload."
}

# Networking
variable "vpc_name" {
  type    = string
  default = "pipeline-vpc"
}

variable "subnet_name" {
  type    = string
  default = "pipeline-subnet"
}

variable "subnet_cidr" {
  type    = string
  default = "10.10.0.0/24"
}

variable "create_shared_network_resources" {
  type        = bool
  default     = true
  description = "Create shared VPC/subnet in this stack. Set false to reuse an existing VPC/subnet."
}

variable "service_networking_range_name" {
  type    = string
  default = "google-managed-services-range"
}

variable "service_networking_prefix_length" {
  type    = number
  default = 16
}

# Cloud SQL
variable "sql_instance_name" {
  type        = string
  default     = ""
  description = "Name of the shared Cloud SQL PostgreSQL instance. Derived from project_prefix by the bootstrap script (e.g. <project_prefix>-shared-pg). Set once per project in terraform.control-plane.auto.tfvars and reused across all pipeline deployments."
}

variable "sql_instance_port" {
  type        = number
  default     = 5432
  description = "Port for the shared Cloud SQL PostgreSQL instance. Default 5432."
}


variable "sql_db_name" {
  type        = string
  default     = ""
  description = "Name of the database inside the shared Cloud SQL instance. Derived from project_prefix by the bootstrap script (e.g. <project_prefix>_db)."
}

variable "sql_user_name" {
  type        = string
  default     = ""
  description = "Name of the shared database user. Derived from project_prefix by the bootstrap script (e.g. <project_prefix>_user)."
}

variable "sql_user_password" {
  type        = string
  sensitive   = true
  default     = ""
  description = "Password for the shared DB user. Leave blank (default) to auto-generate a strong random password on first deployment. The generated password is stored in Secret Manager and exposed via the terraform output 'sql_user_password'. Only set this when you need a specific value (e.g., restoring an existing DB)."
}

variable "jwt_secret" {
  type        = string
  sensitive   = true
  default     = ""
  description = "JWT signing secret stored in Secret Manager during control-plane deployment and injected into the orchestrator at runtime via JWT_SECRET_SECRET_ID."
}

variable "sql_tier" {
  type    = string
  default = "db-custom-1-3840"
}

variable "sql_enable_public_ip" {
  description = "Enable public IP on the Cloud SQL instance. Required for Cloud SQL Auth Proxy from a local machine (no VPC access). Safe because the proxy enforces IAM auth."
  type        = bool
  default     = false
}

# Cloud Function
variable "function_name" {
  type    = string
  default = "sqs-poller-fn"
}

variable "deploy_streaming_function" {
  type        = bool
  default     = true
  description = "Deploy the streaming Cloud Function in this stack. Control-plane deployments create the shared function; legacy pipeline deployments can still create a per-pipeline function."
}

variable "use_shared_streaming_function" {
  type        = bool
  default     = false
  description = "When true, a pipeline deployment creates only scheduler/per-pipeline resources and invokes the shared streaming Cloud Function instead of creating its own function."
}

variable "function_entry_point" {
  type    = string
  default = "main"
} # change to your handler

variable "function_source_file" {
  type    = string
  default = "main.py"
} # file inside zip that contains entry point

variable "runtime" {
  type    = string
  default = "python312"
} # or nodejs20 etc.

variable "source_bucket_name" {
  type    = string
  default = ""
} # bucket for zipped source; required when deploy_control_plane=true && deploy_small_extractor=true

# ---------------------------------------------------------------------------
# Batch — Dataflow worker service account
# ---------------------------------------------------------------------------

variable "batch_dataflow_sa_account_id" {
  type        = string
  default     = ""
  description = "account_id for the Dataflow batch worker SA. Leave blank to auto-derive from project_prefix (sa-batch-df-<hash>-wk). Must be 6-30 chars if set manually."
}

variable "streaming_dataflow_sa_account_id" {
  type        = string
  default     = ""
  description = "account_id for the shared streaming Dataflow relay worker SA. Leave blank to use the default 'sa-streaming-df-relay'. Must be 6-30 chars if set manually."
}

variable "streaming_cf_runtime_sa_account_id" {
  type        = string
  default     = ""
  description = "account_id for the shared streaming CF runtime SA. Leave blank to use the default 'sa-streaming-cf-rt'. Must be 6-30 chars if set manually."
}

variable "streaming_cf_build_sa_account_id" {
  type        = string
  default     = ""
  description = "account_id for the shared streaming CF build SA. Leave blank to use the default 'sa-streaming-cf-bd'. Must be 6-30 chars if set manually."
}

variable "streaming_cf_scheduler_sa_account_id" {
  type        = string
  default     = ""
  description = "account_id for the shared streaming CF scheduler invoker SA. Leave blank to use the default 'sa-streaming-cf-sc'. Must be 6-30 chars if set manually."
}

# ---------------------------------------------------------------------------
# Streaming — Dataflow mode
# ---------------------------------------------------------------------------

variable "enable_dataflow_mode" {
  type        = bool
  default     = false
  description = "When true, deploy the intermediate Pub/Sub relay topic, subscription, and Dataflow Flex Template streaming job for this pipeline. Requires runtime_mode=dataflow and a BQ-only sink."
}

variable "dataflow_flex_template_gcs_path" {
  type        = string
  default     = ""
  description = "GCS path to the Dataflow Flex Template spec (metadata.json), e.g. gs://my-bucket/dataflow-templates/streaming/metadata.json. Required when enable_dataflow_mode=true."
}

variable "cf_allocated_vcpus" {
  type        = number
  default     = 1
  description = "Cloud Function v2 allocated vCPUs exposed to the runtime for cost metering."
}

variable "cf_memory_mb" {
  type        = number
  default     = 512
  description = "Cloud Function v2 allocated memory in MB exposed to the runtime for cost metering."
}

variable "cf_cpu_price_per_vcpu_sec" {
  type        = number
  default     = 0.000018
  description = "Cloud Function v2 CPU price per vCPU-second exposed to the runtime for cost metering."
}

variable "cf_mem_price_per_gb_sec" {
  type        = number
  default     = 0.000002
  description = "Cloud Function v2 memory price per GB-second exposed to the runtime for cost metering."
}

variable "worker_machine_type" {
  type        = string
  default     = "n1-standard-2"
  description = "Machine type for Dataflow streaming workers. Stored in streaming_pipeline_scaling_policy.worker_machine_type."
}

variable "min_workers" {
  type        = number
  default     = 1
  description = "Minimum number of Dataflow workers for horizontal autoscaling. Stored in streaming_pipeline_scaling_policy.min_workers."
}

variable "max_workers" {
  type        = number
  default     = 5
  description = "Maximum number of Dataflow workers for horizontal autoscaling. Stored in streaming_pipeline_scaling_policy.max_workers."
}

# ---------------------------------------------------------------------------
# Batch — JDBC driver JARs
# ---------------------------------------------------------------------------

variable "batch_jdbc_drivers_prefix" {
  type        = string
  default     = "batch/drivers"
  description = "GCS object prefix inside source_bucket_name where JDBC driver JARs are stored."
}

variable "postgres_driver_jar_local_path" {
  type        = string
  default     = ""
  description = "Local path to the PostgreSQL JDBC driver JAR. Terraform uploads it to source_bucket_name/batch/drivers/ when set. Download from https://jdbc.postgresql.org/download/"
}

variable "mysql_driver_jar_local_path" {
  type        = string
  default     = ""
  description = "Local path to the MySQL Connector/J JAR. Terraform uploads it to source_bucket_name/batch/drivers/ when set. Download from https://dev.mysql.com/downloads/connector/j/"
}

variable "mssql_driver_jar_local_path" {
  type        = string
  default     = ""
  description = "Local path to the Microsoft JDBC Driver for SQL Server JAR. Terraform uploads it to source_bucket_name/batch/drivers/ when set. Download from https://learn.microsoft.com/en-us/sql/connect/jdbc/download-microsoft-jdbc-driver-for-sql-server"
}

# Auto-download from Maven Central (alternative to the local-path approach above).
# Set download_jdbc_drivers = true and provide the driver versions.
# Terraform runs curl + gsutil cp during apply — no manual download needed.
# Requires: curl and gsutil available on the machine running terraform apply.

variable "download_jdbc_drivers" {
  type        = bool
  default     = false
  description = "When true, Terraform downloads JDBC driver JARs from Maven Central and uploads them to GCS during apply. Requires curl and gsutil on the machine running terraform. Mutually exclusive with the *_driver_jar_local_path approach."
}

variable "postgres_driver_version" {
  type        = string
  default     = "42.7.3"
  description = "PostgreSQL JDBC driver version to download from Maven Central. See https://jdbc.postgresql.org/download/"
}

variable "mysql_driver_version" {
  type        = string
  default     = "8.2.0"
  description = "MySQL Connector/J version to download from Maven Central. See https://mvnrepository.com/artifact/com.mysql/mysql-connector-j"
}

variable "mssql_driver_version" {
  type        = string
  default     = "12.6.1.jre11"
  description = "Microsoft JDBC Driver version to download from Maven Central (include the .jreXX suffix). See https://mvnrepository.com/artifact/com.microsoft.sqlserver/mssql-jdbc"
}

# ---------------------------------------------------------------------------

variable "source_object_name" {
  type    = string
  default = "artifacts/code.zip"
} # object path to zip (managed by Terraform)

variable "source_zip_path" {
  type    = string
  default = ""
} # local path to zip file to upload

# Existing sink resources (do NOT create)
variable "pubsub_topic_name" {
  type    = string
  default = ""
} # e.g. "projects/<pid>/topics/<topic>"

variable "bq_dataset_id" {
  type    = string
  default = ""
} # dataset id only (not full path), e.g. "events_ds"

variable "bq_project_id" {
  type    = string
  default = ""
}

variable "pubsub_project_id" {
  type    = string
  default = ""
}

# Sink table id (used by runtime code)
variable "bq_table_id" {
  type    = string
  default = ""
}

variable "sql_user_password_secret_id" {
  type        = string
  default     = ""
  description = "Secret Manager secret id containing SQL user password."
}

variable "aws_access_key_token" {
  type        = string
  default     = ""
  sensitive   = true
  description = "JWT/JWE token carrying aws_access_key_id for prototype flow."
}

variable "aws_secret_key_token" {
  type        = string
  default     = ""
  sensitive   = true
  description = "JWT/JWE token carrying aws_secret_access_key for prototype flow."
}

variable "aws_token_signing_key" {
  type        = string
  default     = ""
  sensitive   = true
  description = "Shared signing/decryption key for JWT/JWE prototype."
}

variable "aws_access_key_secret_id" {
  type        = string
  default     = ""
  description = "Secret Manager secret id containing AWS access key id."
}

variable "aws_secret_key_secret_id" {
  type        = string
  default     = ""
  description = "Secret Manager secret id containing AWS secret access key."
}

variable "aws_region" {
  type    = string
  default = "ap-south-1"
}

variable "aws_sqs_queue_url" {
  type = string
}

variable "dq_bq_dataset" {
  type        = string
  default     = "DataQuality"
  description = "BigQuery dataset name where DQ stored procedures are deployed."
}

variable "aws_auth_method" {
  type        = string
  default     = "oidc"
  description = "AWS auth method for streaming CF. 'oidc' or 'access_key'."
}

variable "aws_oidc_role_arn" {
  type        = string
  default     = ""
  description = "AWS IAM role ARN for OIDC federation (required when aws_auth_method = 'oidc')."
}

# Scheduler + self-chaining
variable "scheduler_enabled" {
  type    = bool
  default = true
}

variable "scheduler_paused" {
  type    = bool
  default = true
}

variable "scheduler_cron" {
  type    = string
  default = "*/25 * * * *"
}

variable "scheduler_timezone" {
  type    = string
  default = "Etc/UTC"
}

variable "scheduler_job_name" {
  type    = string
  default = "streaming-poller-job"
}

variable "function_timeout_seconds" {
  type    = number
  default = 1800
}

variable "function_direct_vpc_egress" {
  type        = string
  default     = "VPC_EGRESS_PRIVATE_RANGES_ONLY"
  description = "Cloud Functions Gen2 direct VPC egress mode."

  validation {
    condition = contains(
      ["VPC_EGRESS_PRIVATE_RANGES_ONLY", "VPC_EGRESS_ALL_TRAFFIC"],
      var.function_direct_vpc_egress
    )
    error_message = "function_direct_vpc_egress must be VPC_EGRESS_PRIVATE_RANGES_ONLY or VPC_EGRESS_ALL_TRAFFIC."
  }
}

variable "sqs_batch_size" {
  type    = number
  default = 10
}

variable "sqs_wait_time_seconds" {
  type    = number
  default = 5
}

variable "sqs_visibility_timeout" {
  type    = number
  default = 120
}

variable "instance_check_interval_seconds" {
  type    = number
  default = 5
}

variable "pending_batch_size" {
  type    = number
  default = 100
}

# Optional: restrict who can invoke the function (for manual testing)
variable "invoker_members" {
  type        = list(string)
  default     = []
  description = "IAM members allowed to invoke function (e.g. [\"user:you@company.com\"]). If empty, no binding created."
}

variable "terraform_deployer_member" {
  type        = string
  description = "IAM member running Terraform and deploying the function (e.g. serviceAccount:terraform-deployer@<project>.iam.gserviceaccount.com)."
}

# Control-plane UI/API (Cloud Run)
variable "deploy_control_plane" {
  type    = bool
  default = false
}

variable "deploy_pipeline" {
  type    = bool
  default = true
}

variable "orchestrator_enabled" {
  type    = bool
  default = true
}

variable "frontend_enabled" {
  type    = bool
  default = true
}

variable "orchestrator_service_name" {
  type    = string
  default = "streaming-orchestrator"
}

variable "control_plane_env_name" {
  type        = string
  default     = "dev"
  description = "Logical control-plane environment name used to derive the backend CONTROL_PLANE_ENV_ID."
}

variable "orchestrator_runtime_sa_email_override" {
  type        = string
  default     = ""
  description = "Optional override for existing orchestrator runtime SA email in pipeline-only runs. When set, Terraform skips data lookup for sa-<orchestrator_service_name>-rt."
}

variable "grant_orchestrator_act_as_on_function_sas" {
  type        = bool
  default     = false
  description = "Grant orchestrator runtime SA roles/iam.serviceAccountUser on function runtime/build SAs. Enable only when backend orchestrator needs to impersonate these SAs."
}

variable "frontend_service_name" {
  type    = string
  default = "streaming-ui"
}

variable "orchestrator_image" {
  type    = string
  default = ""
}

variable "orchestrator_cpu" {
  type        = string
  default     = "1"
  description = "CPU limit for orchestrator Cloud Run container."
}

variable "orchestrator_memory" {
  type        = string
  default     = "1Gi"
  description = "Memory limit for orchestrator Cloud Run container."
}

variable "frontend_image" {
  type    = string
  default = ""
}

variable "orchestrator_db_host_secret_id" {
  type        = string
  default     = ""
  description = "Optional Secret Manager secret id for DB_HOST used by orchestrator."
}

variable "orchestrator_db_name_secret_id" {
  type        = string
  default     = ""
  description = "Optional Secret Manager secret id for DB_NAME used by orchestrator."
}

variable "orchestrator_db_user_secret_id" {
  type        = string
  default     = ""
  description = "Optional Secret Manager secret id for DB_USER used by orchestrator."
}

variable "orchestrator_db_password_secret_id" {
  type        = string
  default     = ""
  description = "Optional Secret Manager secret id for DB_PASSWORD used by orchestrator."
}

variable "workspace_extractor_url" {
  type        = string
  default     = ""
  description = "Backend-only Google Workspace extractor URL."
}

variable "batch_runtime_regions" {
  type        = set(string)
  default     = []
  description = "Destination regions where batch extraction runtimes must be deployed. The primary var.location region is included automatically."
}

variable "batch_runtime_vpc_connector_ids" {
  type        = map(string)
  default     = {}
  description = "Region-to-VPC-connector resource ID map for non-primary batch runtime regions. Connectors must be created in the same region as each function."
}

variable "deploy_workspace_extractor" {
  type        = bool
  default     = false
  description = "Deploy the Google Workspace extractor in every enabled batch runtime region."
}

variable "workspace_extractor_function_name" {
  type        = string
  default     = "batch-workspace-extractor"
  description = "Base function name for regional Google Workspace extractors."
}

variable "workspace_extractor_memory" {
  type    = string
  default = "2Gi"
}

variable "workspace_extractor_timeout_seconds" {
  type    = number
  default = 540
}

variable "workspace_credential_ref" {
  type        = string
  default     = ""
  description = "Secret Manager reference used by reusable Google Workspace batch connectors."
}

variable "workspace_service_accounts" {
  type        = string
  default     = ""
  description = "Comma-separated service accounts that require access to configured Workspace sources."
}

variable "allow_unauthenticated_orchestrator" {
  type    = bool
  default = true
}

variable "allow_unauthenticated_frontend" {
  type    = bool
  default = true
}

variable "orchestrator_ingress" {
  type        = string
  default     = "INGRESS_TRAFFIC_ALL"
  description = "Ingress setting for orchestrator Cloud Run service."

  validation {
    condition = contains([
      "INGRESS_TRAFFIC_ALL",
      "INGRESS_TRAFFIC_INTERNAL_ONLY",
      "INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER",
    ], var.orchestrator_ingress)
    error_message = "orchestrator_ingress must be one of INGRESS_TRAFFIC_ALL, INGRESS_TRAFFIC_INTERNAL_ONLY, INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER."
  }
}

variable "orchestrator_use_vpc_connector" {
  type        = bool
  default     = true
  description = "Attach backend Cloud Run service to shared VPC via Serverless VPC Access."
}

variable "create_orchestrator_vpc_connector" {
  type        = bool
  default     = true
  description = "Create connector in this stack. Set false to reuse an existing connector by name."
}

variable "orchestrator_vpc_connector_name" {
  type    = string
  default = "strm-orch-conn"

  validation {
    condition     = can(regex("^[a-z][-a-z0-9]{0,23}[a-z0-9]$", var.orchestrator_vpc_connector_name))
    error_message = "orchestrator_vpc_connector_name must match ^[a-z][-a-z0-9]{0,23}[a-z0-9]$ (2-25 chars, lowercase letters/numbers/hyphens)."
  }
}

variable "orchestrator_vpc_connector_cidr" {
  type    = string
  default = "10.8.0.0/28"
}

variable "orchestrator_vpc_connector_min_instances" {
  type    = number
  default = 2
}

variable "orchestrator_vpc_connector_max_instances" {
  type    = number
  default = 3
}

variable "cloud_build_custom_sa_account_id" {
  type        = string
  default     = "sa-streaming-control-build"
  description = "User-managed service account used by Cloud Build in bootstrap flow."
}

# ---------------------------------------------------------------------------
# Cloud Composer (Airflow) — batch pipeline
# ---------------------------------------------------------------------------

variable "deploy_composer" {
  type        = bool
  default     = false
  description = "Create a new Cloud Composer 2 environment for the batch pipeline. Set false to use an existing environment (supply existing_composer_environment_name)."
}

variable "composer_environment_name" {
  type        = string
  default     = "batch-airflow"
  description = "Name of the Cloud Composer environment to create. Ignored when deploy_composer=false."
}

variable "composer_image_version" {
  type        = string
  default     = "composer-2.16.9-airflow-2.9.3"
  description = "Cloud Composer image version. Must be a valid composer-X.Y.Z-airflow-A.B.C string."
}

variable "composer_environment_size" {
  type        = string
  default     = "ENVIRONMENT_SIZE_SMALL"
  description = "Composer 2 environment size: ENVIRONMENT_SIZE_SMALL | ENVIRONMENT_SIZE_MEDIUM | ENVIRONMENT_SIZE_LARGE."

  validation {
    condition = contains([
      "ENVIRONMENT_SIZE_SMALL",
      "ENVIRONMENT_SIZE_MEDIUM",
      "ENVIRONMENT_SIZE_LARGE",
    ], var.composer_environment_size)
    error_message = "composer_environment_size must be ENVIRONMENT_SIZE_SMALL, ENVIRONMENT_SIZE_MEDIUM, or ENVIRONMENT_SIZE_LARGE."
  }
}

variable "composer_scheduler_cpu" {
  type        = number
  default     = 0.5
  description = "vCPU allocated to the Composer scheduler."
}

variable "composer_scheduler_memory_gb" {
  type        = number
  default     = 1.875
  description = "Memory (GB) allocated to the Composer scheduler."
}

variable "composer_worker_cpu" {
  type        = number
  default     = 0.5
  description = "vCPU allocated to each Composer worker."
}

variable "composer_worker_memory_gb" {
  type        = number
  default     = 1.875
  description = "Memory (GB) allocated to each Composer worker."
}

variable "composer_web_server_cpu" {
  type        = number
  default     = 0.5
  description = "vCPU allocated to the Composer web server."
}

variable "composer_web_server_memory_gb" {
  type        = number
  default     = 1.875
  description = "Memory (GB) allocated to the Composer web server."
}

variable "composer_worker_min_count" {
  type        = number
  default     = 1
  description = "Minimum number of Composer workers."
}

variable "composer_worker_max_count" {
  type        = number
  default     = 3
  description = "Maximum number of Composer workers."
}

variable "existing_composer_environment_name" {
  type        = string
  default     = ""
  description = "Name of an existing Cloud Composer environment to use instead of creating one. When non-empty, deploy_composer is ignored and the environment's DAGs bucket is read via a data source."
}

variable "existing_composer_location" {
  type        = string
  default     = ""
  description = "Region of the existing Composer environment. Defaults to var.region when empty."
}

# ---------------------------------------------------------------------------
# Small-table extractor Cloud Function (batch pipeline)
# ---------------------------------------------------------------------------

variable "deploy_small_extractor" {
  type        = bool
  default     = false
  description = "Deploy the small-table extractor Cloud Function. Requires deploy_control_plane=true. Set false to skip deployment and configure the Airflow Variable small_extractor_cf_url manually."
}

variable "small_extractor_function_name" {
  type        = string
  default     = "batch-small-extractor"
  description = "Name of the small-table extractor Cloud Function."
}

variable "small_extractor_source_zip_path" {
  type        = string
  default     = ""
  description = "Optional local path to the zipped small_extractor source. If empty, or if the path does not exist yet, Terraform zips batch/src/small_extractor to that path automatically before upload."
}

variable "small_extractor_source_object_name" {
  type        = string
  default     = "artifacts/small_extractor.zip"
  description = "GCS object path for the small extractor source zip within source_bucket_name."
}

variable "small_extractor_timeout_seconds" {
  type        = number
  default     = 540
  description = "HTTP timeout for the small extractor CF in seconds. Cloud Functions Gen2 max is 3600. Default 540 (9 min) covers most small-table extracts."
}

variable "small_extractor_memory" {
  type        = string
  default     = "1Gi"
  description = "Memory allocation for the small extractor CF. Needs headroom for pandas DataFrames."
}

variable "small_extractor_max_instances" {
  type        = number
  default     = 10
  description = "Max concurrent CF instances. Set to the maximum number of small tables that may run in parallel across all DAGs."
}

variable "batch_dataflow_template_gcs_path" {
  type        = string
  default     = ""
  description = "Optional shared GCS path to the batch Dataflow Flex Template spec. When set, bootstrap passes it into the orchestrator as BATCH_DATAFLOW_TEMPLATE_GCS_PATH."
}

variable "batch_dataflow_artifact_registry_repo_name" {
  type        = string
  default     = ""
  description = "Optional Artifact Registry Docker repository name that stores the batch Dataflow Flex Template image. When set, Terraform grants the batch Dataflow worker SA repository-scoped read access so workers can pull the template image."
}

variable "streaming_dataflow_artifact_registry_repo_name" {
  type        = string
  default     = ""
  description = "Optional Artifact Registry Docker repository name that stores the streaming Dataflow Flex Template image. When set, Terraform grants the streaming Dataflow worker SA repository-scoped read access so workers can pull the template image."
}

# ---------------------------------------------------------------------------
# Alerting Cloud Function
# ---------------------------------------------------------------------------

variable "deploy_alerting" {
  type        = bool
  default     = false
  description = "Activate the alerting workspace — deploys the alerting CF and daily scheduler."
}

variable "deploy_api_gateway" {
  type        = bool
  default     = false
  description = "Deploy the GCP Cloud API Gateway in front of the enabled CF backends. At least one of deploy_pipeline, deploy_alerting, or deploy_small_extractor must be true. After deployment the bootstrap script upserts api_gateway_url into platform_config."
}

variable "alerting_enabled" {
  type        = bool
  default     = false
  description = "Deprecated alias for deploy_alerting. Prefer deploy_alerting."
}

variable "alerting_function_name" {
  type        = string
  default     = "streaming-alerting-fn"
  description = "Name of the alerting Cloud Function."
}

variable "alerting_source_zip_path" {
  type        = string
  default     = ""
  description = "Local path to the zipped alerting function source to upload to GCS."
}

variable "alerting_source_object_name" {
  type        = string
  default     = "artifacts/alerting.zip"
  description = "GCS object path for the alerting function zip."
}

variable "alerting_scheduler_enabled" {
  type        = bool
  default     = true
  description = "Whether to create the daily-summary Cloud Scheduler job for the alerting function."
}

variable "alerting_scheduler_target_uri" {
  type        = string
  default     = ""
  description = "Optional explicit scheduler target URI. When set, the scheduler uses this instead of resolving the alerting function URL during the same apply."
}

variable "alerting_scheduler_cron" {
  type        = string
  default     = "0 9 * * *"
  description = "Cron schedule for the daily summary alert (default: 9 AM UTC)."
}

variable "alerting_from_email" {
  type        = string
  default     = ""
  description = "From address used for outbound alert emails."
}

variable "alerting_smtp_host_secret_id" {
  type        = string
  default     = ""
  description = "Secret Manager secret ID containing the SMTP relay hostname."
}

variable "alerting_smtp_user_secret_id" {
  type        = string
  default     = ""
  description = "Secret Manager secret ID containing the SMTP auth username."
}

variable "alerting_smtp_password_secret_id" {
  type        = string
  default     = ""
  description = "Secret Manager secret ID containing the SMTP auth password."
}
