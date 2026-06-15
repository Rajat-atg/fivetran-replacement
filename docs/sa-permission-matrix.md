# Service Account Permission Matrix (Strict Set)

This matrix defines the required IAM roles for service accounts used by the streaming tool.

Principle:
- grant only roles required for current behavior,
- avoid broad roles like `roles/editor`,
- validate bindings post-deployment.

## 1) Service Accounts

- `sa-terraform-deployer@<project>.iam.gserviceaccount.com` (pre-created, used by Phase A CLI bootstrap)
- `sa-<function_name>-runtime@<project>.iam.gserviceaccount.com`
- `sa-<function_name>-build@<project>.iam.gserviceaccount.com`
- `sa-<function_name>-scheduler@<project>.iam.gserviceaccount.com`
- `sa-<orchestrator_service_name>-runtime@<project>.iam.gserviceaccount.com`
- `sa-batch-composer@<project>.iam.gserviceaccount.com`
- `sa-batch-df-<project_prefix_hash8>-wk@<project>.iam.gserviceaccount.com`

## 2) Strict Role Matrix

### A. Terraform Deployer SA (pre-created)
Project roles:
- `roles/serviceusage.serviceUsageAdmin`
- `roles/apigateway.admin`
- `roles/compute.networkAdmin`
- `roles/cloudsql.admin`
- `roles/cloudfunctions.developer`
- `roles/run.admin`
- `roles/cloudscheduler.admin`
- `roles/iam.serviceAccountAdmin`
- `roles/resourcemanager.projectIamAdmin`
- `roles/storage.admin`
- `roles/artifactregistry.admin`

Required because Terraform creates and updates API Gateway resources in `terraform/api_gateway.tf`.

Service account-level bindings:
- `roles/iam.serviceAccountUser` on:
  - function runtime SA
  - function build SA

### B. Cloud Function Runtime SA

Shared SA — account ID `sa-streaming-cf-rt` (or `var.streaming_cf_runtime_sa_account_id` if overridden). Created once at control-plane deployment. All streaming CF pipelines run as this SA.

Project roles (granted once at control-plane deployment):
- `roles/cloudsql.client`
- `roles/secretmanager.secretAccessor`
- `roles/bigquery.jobUser`
- `roles/vpcaccess.user`

Per-pipeline scoped roles (accumulate on the shared SA as pipelines are deployed):
- Pub/Sub topic: `roles/pubsub.publisher` (user sink topic, if Pub/Sub sink enabled)
- Pub/Sub topic: `roles/pubsub.viewer` (topic validation)
- Pub/Sub topic: `roles/pubsub.publisher` on intermediate relay topic (Dataflow mode only)
- Pub/Sub topic: `roles/pubsub.viewer` on intermediate relay topic (Dataflow mode connectivity check)
- BigQuery dataset: `roles/bigquery.dataEditor` (if BQ sink enabled)

### C. Cloud Function Build SA

Shared SA — account ID `sa-streaming-cf-bd` (or `var.streaming_cf_build_sa_account_id` if overridden). Created once at control-plane deployment.

Project roles (granted once at control-plane deployment):
- `roles/cloudbuild.builds.builder`
- `roles/artifactregistry.writer`
- `roles/logging.logWriter`
- `roles/storage.objectViewer`

### D. Scheduler Invoker SA

Shared SA — account ID `sa-streaming-cf-sc` (or `var.streaming_cf_scheduler_sa_account_id` if overridden). Created once at control-plane deployment.

Resource role (per-pipeline, applied at pipeline deployment):
- Cloud Function service (Cloud Run underlying service): `roles/run.invoker`

### E. Orchestrator (Backend Cloud Run) Runtime SA
Project roles:
- `roles/serviceusage.serviceUsageAdmin`
- `roles/compute.networkAdmin`
- `roles/cloudsql.admin`
- `roles/cloudfunctions.developer`
- `roles/run.admin`
- `roles/cloudscheduler.admin`
- `roles/iam.serviceAccountAdmin`
- `roles/resourcemanager.projectIamAdmin`
- `roles/storage.admin`
- `roles/artifactregistry.admin`
- `roles/cloudsql.client`
- `roles/dataflow.admin` (submit and drain Dataflow streaming jobs)
- `roles/vpcaccess.user` (when VPC connector enabled)

Service account-level bindings:
- `roles/iam.serviceAccountUser` on:
  - function runtime SA
  - function build SA
  - streaming Dataflow worker SA (`sa-streaming-df-relay`)
  - batch Dataflow worker SA (`sa-batch-df-<project_prefix_hash8>-wk`)

### F. Batch Composer Runtime SA

Shared SA — account ID `sa-batch-composer`. Created when the control-plane deployment provisions Cloud Composer.

Project roles:
- `roles/composer.worker`
- `roles/cloudsql.client`
- `roles/secretmanager.secretAccessor`
- `roles/bigquery.dataEditor`
- `roles/bigquery.jobUser`
- `roles/dataflow.developer`
- `roles/dataflow.worker`
- `roles/storage.objectAdmin`

Service account-level bindings:
- `roles/iam.serviceAccountUser` on this SA for the Terraform deployer.
- `roles/iam.serviceAccountTokenCreator` on this SA for itself. Required because generated batch DAG helpers create impersonated credentials for BigQuery schema sync and validation.
- `roles/iam.serviceAccountUser` on the batch Dataflow worker SA. Required for Composer to launch Dataflow jobs with the worker SA.
- `roles/iam.serviceAccountTokenCreator` on the batch Dataflow worker SA. Required when DAGs/operators or utility calls impersonate the batch Dataflow worker identity.

### G. Batch Dataflow Worker SA

Shared SA — created once at control-plane deployment. Account ID defaults to `sa-batch-df-<project_prefix_hash8>-wk`.

Project roles:
- `roles/dataflow.worker`
- `roles/bigquery.jobUser`
- `roles/bigquery.dataEditor`
- `roles/storage.objectAdmin`
- `roles/secretmanager.secretAccessor`
- `roles/artifactregistry.reader`
- `roles/logging.logWriter`

Service account-level bindings:
- `roles/iam.serviceAccountUser` on this SA for the Terraform deployer.
- `roles/iam.serviceAccountUser` on this SA for the orchestrator backend.
- `roles/iam.serviceAccountUser` on this SA for the Composer runtime SA.
- `roles/iam.serviceAccountTokenCreator` on this SA for the Composer runtime SA.

Repository-scoped binding:
- `roles/artifactregistry.reader` on the Artifact Registry Docker repository that stores the batch Dataflow Flex Template image.

Network-scoped binding:
- `roles/compute.networkUser` on the Dataflow worker subnet when using a dedicated or Shared VPC subnet.

### H. Streaming Dataflow Relay Worker SA

Shared SA — created once at control-plane deployment. Reused by all streaming pipelines running in Dataflow mode. Account ID: `sa-streaming-df-relay` (or `var.streaming_dataflow_sa_account_id` if overridden).

Project roles:
- `roles/dataflow.worker` — standard Dataflow worker role (reads job spec, writes metrics)
- `roles/pubsub.subscriber` — read messages from intermediate relay topic
- `roles/pubsub.viewer` — inspect topic and subscription metadata
- `roles/bigquery.dataEditor` — write rows to user BQ sink table
- `roles/bigquery.jobUser` — submit BQ load and query jobs
- `roles/cloudsql.client` — read pipeline and contract config from PostgreSQL at runtime
- `roles/secretmanager.secretAccessor` — read DB password and other secrets at runtime
- `roles/compute.networkUser` — attach workers to the configured subnet
- `roles/storage.objectAdmin` — read/write Dataflow temp and staging objects
- `roles/artifactregistry.reader` — pull the streaming Flex Template image

Service account-level bindings (granted by Terraform deployer):
- `roles/iam.serviceAccountUser` on this SA (deployer can attach it to Dataflow jobs)

Repository-scoped binding:
- `roles/artifactregistry.reader` on the Artifact Registry Docker repository that stores the streaming Dataflow Flex Template image, for example `repo-atgevestrpipe`

Per-pipeline scoped binding (provisioned by `terraform/streaming_dataflow.tf`):
- `roles/pubsub.subscriber` on `relay-sub-{function_name}` subscription

## 3) Backend Validation Source of Truth

Machine-readable matrix file used by backend checks:
- `extraction/src/streaming/backend/app/config/permission_matrix.json`

## 4) Post-Deploy Checks to Run

Backend endpoint:
- `POST /api/v1/post-deploy/checks`

Checks included now:
1. IAM bindings against strict permission matrix
   - project-level role bindings
   - function service `roles/run.invoker` binding for scheduler SA
   - service-account-user bindings for orchestrator SA
   - optional topic/dataset role bindings
2. Scheduler existence/state
3. Cloud SQL instance presence

Recommended additions:
- Cloud Function revision health/status check
- Cloud Run orchestrator service status check
- VPC connector state check
- DB connectivity check from orchestrator runtime
