#!/usr/bin/env python3
"""Generate the manual client deployment runbook as a Word document.

The runbook intentionally replaces the bootstrap shell flow with explicit
operator steps. Keep this file as the maintainable source for the generated
docs/client-deployment-runbook.docx artifact.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable

from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.table import WD_TABLE_ALIGNMENT, WD_CELL_VERTICAL_ALIGNMENT
from docx.enum.text import WD_BREAK
from docx.shared import Inches, Pt


ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "client-deployment-runbook.docx"
PERMISSION_MATRIX = ROOT / "ui" / "backend" / "app" / "config" / "permission_matrix.json"
RBAC_PERMISSIONS = ROOT / "ui" / "backend" / "app" / "config" / "rbac_permissions.json"


def load_json(path: Path):
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def setup_document() -> Document:
    doc = Document()
    section = doc.sections[0]
    section.top_margin = Inches(0.65)
    section.bottom_margin = Inches(0.65)
    section.left_margin = Inches(0.65)
    section.right_margin = Inches(0.65)

    styles = doc.styles
    styles["Normal"].font.name = "Aptos"
    styles["Normal"].font.size = Pt(9.5)
    styles["Heading 1"].font.name = "Aptos Display"
    styles["Heading 1"].font.size = Pt(18)
    styles["Heading 2"].font.name = "Aptos Display"
    styles["Heading 2"].font.size = Pt(14)
    styles["Heading 3"].font.name = "Aptos"
    styles["Heading 3"].font.size = Pt(11)
    styles["List Bullet"].font.size = Pt(9.5)
    styles["List Number"].font.size = Pt(9.5)

    code = styles.add_style("CodeBlock", 1)
    code.font.name = "Courier New"
    code.font.size = Pt(8)
    code.paragraph_format.space_before = Pt(3)
    code.paragraph_format.space_after = Pt(6)
    code.paragraph_format.left_indent = Inches(0.18)

    return doc


def add_title(doc: Document) -> None:
    title = doc.add_paragraph()
    title.style = doc.styles["Title"]
    title.add_run("Manual Client Deployment Runbook").bold = True
    doc.add_paragraph(
        "Framework deployment guide for client environments. This document is the manual replacement for the bootstrap flow: "
        "operators should follow the steps below directly and should not execute the bootstrap menu options."
    )
    doc.add_paragraph("Generated from repository sources by docs/generate_client_deployment_runbook.py.")


def h1(doc: Document, text: str) -> None:
    doc.add_heading(text, level=1)


def h2(doc: Document, text: str) -> None:
    doc.add_heading(text, level=2)


def h3(doc: Document, text: str) -> None:
    doc.add_heading(text, level=3)


def p(doc: Document, text: str = "") -> None:
    doc.add_paragraph(text)


def bullets(doc: Document, items: Iterable[str]) -> None:
    for item in items:
        doc.add_paragraph(item, style="List Bullet")


def numbers(doc: Document, items: Iterable[str]) -> None:
    for item in items:
        doc.add_paragraph(item, style="List Number")


def code(doc: Document, text: str) -> None:
    paragraph = doc.add_paragraph(style="CodeBlock")
    paragraph.add_run(text.rstrip())


def table(doc: Document, headers: list[str], rows: Iterable[Iterable[str]]) -> None:
    rows = list(rows)
    tbl = doc.add_table(rows=1, cols=len(headers))
    tbl.alignment = WD_TABLE_ALIGNMENT.CENTER
    tbl.style = "Table Grid"
    for idx, header in enumerate(headers):
        cell = tbl.rows[0].cells[idx]
        cell.text = header
        cell.paragraphs[0].runs[0].bold = True
        cell.vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.TOP
    for row in rows:
        cells = tbl.add_row().cells
        for idx, value in enumerate(row):
            cells[idx].text = str(value)
            cells[idx].vertical_alignment = WD_CELL_VERTICAL_ALIGNMENT.TOP
    doc.add_paragraph()


def comma(values: Iterable[str]) -> str:
    return ", ".join(str(v) for v in values if str(v).strip())


def source_files_section(doc: Document) -> None:
    h1(doc, "Source of Truth")
    bullets(
        doc,
        [
            "Pre-deployment checklist: docs/deployment-checklist.md",
            "OIDC setup: docs/OIDC-user-setup-guide.md and docs/ui-guides/OIDC-user-setup-guide.md",
            "Batch bastion troubleshooting: docs/ui-guides/batch-bastion-rds-connectivity-runbook.md",
            "GCP/Terraform prerequisites: docs/streaming-bootstrap-prerequisites.md and docs/terraform.md",
            "Database schema: db/schema/control_plane_data_plane.sql",
            "Permissions: ui/backend/app/config/permission_matrix.json",
            "Application RBAC: ui/backend/app/config/rbac_permissions.json",
            "Legacy shell automation was used only as an implementation reference while writing this manual runbook.",
        ],
    )


def pre_deployment_section(doc: Document) -> None:
    h1(doc, "1. Pre-Deployment")
    h2(doc, "1.1 Collect Required Inputs")
    table(
        doc,
        ["Input", "Description", "Example / Format"],
        [
            ["PROJECT_ID", "Target GCP project ID", "my-client-project"],
            ["REGION", "Primary regional resource location", "asia-south1"],
            ["LOCATION", "Cloud Functions location; normally same as REGION", "asia-south1"],
            ["PROJECT_PREFIX", "Short client/project prefix used in resource names", "client-proj"],
            ["PIPELINE_PREFIX", "Pipeline/framework prefix used in resource names", "client-proj-pipe"],
            ["CONTROL_PLANE_ENV_NAME", "Environment name", "dev, stg, or prod"],
            ["CONTROL_PLANE_ENV_ID", "Stable UUID for this environment", "Generate once and reuse"],
            ["SOURCE_BUCKET", "GCS bucket for function zips, templates, and JDBC jars", "gs://client-source-artifacts"],
            ["DQ_DATASET", "BigQuery dataset for DQ routines", "DataQuality"],
            ["AWS_ACCOUNT_ID", "AWS account containing SQS/RDS/bastion resources", "123456789012"],
            ["AWS_REGION", "AWS region for SQS/RDS/bastion resources", "ap-south-1"],
            ["OKTA_ISSUER", "Okta authorization server issuer", "https://<okta-domain>/oauth2/default"],
            ["OKTA_CLIENT_ID", "Okta SPA client ID used by frontend", "0oa..."],
        ],
    )

    h2(doc, "1.2 Verify Local Tooling")
    p(doc, "Install or make available these tools before starting: gcloud, terraform, python3, jq, gsutil, curl, AWS CLI, and Docker or Cloud Build access.")
    code(
        doc,
        """gcloud --version
terraform -version
python3 --version
jq --version
aws --version
gsutil version""",
    )

    h2(doc, "1.3 Authenticate to GCP")
    code(
        doc,
        """export GOOGLE_APPLICATION_CREDENTIALS=/path/to/terraform-deployer-key.json
gcloud auth activate-service-account terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com \\
  --key-file="$GOOGLE_APPLICATION_CREDENTIALS"
gcloud config set project <PROJECT_ID>
gcloud auth list
gcloud config get-value project""",
    )

    h2(doc, "1.4 Enable Required GCP APIs")
    code(
        doc,
        """gcloud services enable \\
  run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com \\
  vpcaccess.googleapis.com compute.googleapis.com logging.googleapis.com \\
  servicenetworking.googleapis.com cloudfunctions.googleapis.com \\
  secretmanager.googleapis.com sqladmin.googleapis.com pubsub.googleapis.com \\
  bigquery.googleapis.com cloudscheduler.googleapis.com composer.googleapis.com \\
  apigateway.googleapis.com dataflow.googleapis.com \\
  --project <PROJECT_ID>""",
    )

    h2(doc, "1.5 Okta Pre-Deployment Setup")
    numbers(
        doc,
        [
            "Create an Okta OIDC Single-Page Application for the frontend.",
            "Enable Authorization Code with PKCE.",
            "Set sign-in redirect URI to https://<frontend-url>/callback.",
            "Set sign-out redirect URI to https://<frontend-url>/login.",
            "Set trusted origin/CORS origin to https://<frontend-url>.",
            "Record the Okta issuer and SPA client ID; these become platform_config.okta_issuer and platform_config.okta_client_id.",
            "Create a second Okta OIDC API Services application for machine-to-machine use when needed by Airflow or service integrations.",
            "Create or confirm Okta groups for platform roles: admin, developer, operator, viewer, and auditor.",
        ],
    )

    h2(doc, "1.6 SMTP and Alerting Pre-Deployment Setup")
    p(doc, "If alerting is enabled, create or identify these Secret Manager secret IDs before deploying alerting.")
    code(
        doc,
        """echo -n "smtp.example.com" | gcloud secrets versions add <PREFIX>-smtp-host --data-file=-
echo -n "587" | gcloud secrets versions add <PREFIX>-smtp-port --data-file=-
echo -n "alerts@example.com" | gcloud secrets versions add <PREFIX>-smtp-user --data-file=-
echo -n "<password>" | gcloud secrets versions add <PREFIX>-smtp-password --data-file=-""",
    )

    h2(doc, "1.7 AWS OIDC Pre-Deployment Setup")
    numbers(
        doc,
        [
            "Get the AWS account ID with aws sts get-caller-identity --query Account --output text.",
            "After the control-plane backend service account exists, get its numeric unique ID using gcloud iam service-accounts describe <CONTROL_PLANE_API_SA_EMAIL> --format='value(uniqueId)'.",
            "Create an AWS IAM OIDC identity provider for https://accounts.google.com.",
            "Add the exact platform token audience to the provider audience list. Streaming default: ext-fr-event-streaming:streaming-sqs:<PROJECT_ID>. Batch RDS default: ext-fr-event-streaming:batch-rds:<PROJECT_ID>.",
            "Create AWS IAM roles for streaming SQS and batch RDS/bastion federation.",
            "Record role ARNs for platform_config.streaming-sqs-aws-oidc-role-arn and platform_config.batch-rds-aws-oidc-role-arn.",
        ],
    )
    code(
        doc,
        """{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {
      "Federated": "arn:aws:iam::<AWS_ACCOUNT_ID>:oidc-provider/accounts.google.com"
    },
    "Action": "sts:AssumeRoleWithWebIdentity",
    "Condition": {
      "StringEquals": {
        "accounts.google.com:sub": "<GCP_SERVICE_ACCOUNT_UNIQUE_ID>",
        "accounts.google.com:aud": "<GCP_SERVICE_ACCOUNT_UNIQUE_ID>",
        "accounts.google.com:oaud": "ext-fr-event-streaming:batch-rds:<PROJECT_ID>"
      }
    }
  }]
}""",
    )

    h2(doc, "1.8 Batch Bastion and RDS Pre-Deployment Setup")
    bullets(
        doc,
        [
            "Confirm the bastion and RDS instance are in the same VPC, or that VPC peering/Transit Gateway routes exist.",
            "Create or identify the bastion subnet and security group.",
            "Allow SSH only from approved admin/VPN/static NAT CIDRs.",
            "Allow inbound DB traffic on the RDS security group from the bastion security group.",
            "Use required bastion tags: ManagedBy=ext-fr-event-streaming, ResourceType=batch-bastion, Env, EnvId, JumpHostId, LogicalName.",
            "Create an AWS OIDC role for read-only validation and an optional role for provisioning/repair.",
        ],
    )
    code(
        doc,
        """aws rds describe-db-instances \\
  --db-instance-identifier <DB_INSTANCE_ID> \\
  --region <AWS_REGION> \\
  --query 'DBInstances[0].{Endpoint:Endpoint.Address,VpcId:DBSubnetGroup.VpcId,SecurityGroups:VpcSecurityGroups[*].VpcSecurityGroupId}' \\
  --output table

aws ec2 authorize-security-group-ingress \\
  --region <AWS_REGION> \\
  --group-id <RDS_SECURITY_GROUP_ID> \\
  --protocol tcp \\
  --port 5432 \\
  --source-group <BASTION_SECURITY_GROUP_ID>""",
    )


def permissions_section(doc: Document, permission_matrix: dict, rbac: list[dict]) -> None:
    h1(doc, "2. Permission Matrix")
    h2(doc, "2.1 Terraform Deployer Project Roles")
    table(
        doc,
        ["Principal", "Required project roles"],
        [["terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com", "\n".join(permission_matrix["bootstrap"]["deployer_project_roles"])]],
    )

    h2(doc, "2.2 Deployer Act-As Targets")
    table(
        doc,
        ["Grant", "Target service account templates"],
        [["roles/iam.serviceAccountUser", "\n".join(permission_matrix["bootstrap"]["deployer_act_as_service_accounts"])]],
    )

    h2(doc, "2.3 Cloud Build Custom Service Account")
    table(
        doc,
        ["Principal", "Required roles"],
        [
            [
                "{cloud_build_custom_sa_account_id}@{project_id}.iam.gserviceaccount.com",
                "\n".join(permission_matrix["bootstrap"]["cloud_build_custom_project_roles"]),
            ]
        ],
    )

    h2(doc, "2.4 Runtime Service Accounts")
    rows = []
    for name, payload in permission_matrix.get("service_accounts", {}).items():
        rows.append(
            [
                name,
                payload.get("email_template", ""),
                comma(payload.get("project_roles", [])),
                payload.get("note", ""),
            ]
        )
    table(doc, ["Service account", "Email template", "Project roles", "Notes"], rows)

    h2(doc, "2.5 AWS Batch Bastion Actions")
    batch_aws = permission_matrix.get("batch_aws_connectivity", {})
    rows = []
    for key, payload in batch_aws.items():
        if isinstance(payload, dict) and payload.get("aws_actions"):
            rows.append([key, "\n".join(payload["aws_actions"])])
    table(doc, ["Role/policy", "AWS actions"], rows)

    h2(doc, "2.6 Application RBAC")
    table(
        doc,
        ["Role", "Capabilities"],
        [[entry["role"], "\n".join(entry["capabilities"])] for entry in rbac],
    )


def manual_deployment_section(doc: Document) -> None:
    h1(doc, "3. Manual Deployment")
    h2(doc, "3.1 Prepare Terraform Variables")
    p(doc, "Create terraform/terraform.control-plane.auto.tfvars manually. Keep this file secure if it contains sensitive values.")
    code(
        doc,
        """project_id = "<PROJECT_ID>"
gcp_project_id = "<PROJECT_ID>"
region = "<REGION>"
location = "<LOCATION>"
project_prefix = "<PROJECT_PREFIX>"
pipeline_prefix = "<PIPELINE_PREFIX>"
control_plane_env_name = "<CONTROL_PLANE_ENV_NAME>"
vpc_name = "vpc-<PIPELINE_PREFIX>"
subnet_name = "subnet-<PIPELINE_PREFIX>"
subnet_cidr = "10.10.0.0/24"
source_bucket_name = "<SOURCE_BUCKET_NAME_WITHOUT_GS_PREFIX>"
orchestrator_service_name = "orchestrator-<PIPELINE_PREFIX>"
frontend_service_name = "ui-<PIPELINE_PREFIX>"
terraform_deployer_member = "serviceAccount:terraform-deployer@<PROJECT_ID>.iam.gserviceaccount.com"
deploy_control_plane = true
deploy_pipeline = false
deploy_alerting = false
deploy_api_gateway = false""",
    )

    h2(doc, "3.2 Initialize Terraform Workspace")
    code(
        doc,
        """cd terraform
terraform init
terraform workspace select control-plane || terraform workspace new control-plane
terraform plan -var-file=terraform.control-plane.auto.tfvars""",
    )

    h2(doc, "3.3 Import Existing Resources When Present")
    p(doc, "If a client environment already has these resources, import them before apply to avoid duplicate-resource failures.")
    table(
        doc,
        ["Resource type", "Example import command"],
        [
            ["Service account", "terraform import google_service_account.orchestrator_runtime[0] projects/<PROJECT_ID>/serviceAccounts/<SA_EMAIL>"],
            ["Cloud Run service", "terraform import google_cloud_run_v2_service.orchestrator[0] projects/<PROJECT_ID>/locations/<REGION>/services/<SERVICE_NAME>"],
            ["Cloud SQL instance", "terraform import google_sql_database_instance.pg[0] <PROJECT_ID>/<SQL_INSTANCE_NAME>"],
            ["VPC", "terraform import google_compute_network.vpc[0] projects/<PROJECT_ID>/global/networks/<VPC_NAME>"],
            ["Subnet", "terraform import google_compute_subnetwork.subnet[0] projects/<PROJECT_ID>/regions/<REGION>/subnetworks/<SUBNET_NAME>"],
        ],
    )

    h2(doc, "3.4 Apply Core Control Plane")
    code(
        doc,
        """terraform apply -var-file=terraform.control-plane.auto.tfvars \\
  -target=google_project_service.apis \\
  -target=google_compute_network.vpc \\
  -target=google_compute_subnetwork.subnet \\
  -target=google_compute_global_address.private_service_range \\
  -target=google_service_networking_connection.private_vpc_connection \\
  -target=google_sql_database_instance.pg \\
  -target=google_sql_database.db \\
  -target=google_sql_user.user \\
  -target=google_secret_manager_secret.db_host \\
  -target=google_secret_manager_secret_version.db_host \\
  -target=google_secret_manager_secret.db_name \\
  -target=google_secret_manager_secret_version.db_name \\
  -target=google_secret_manager_secret.db_user \\
  -target=google_secret_manager_secret_version.db_user \\
  -target=google_secret_manager_secret.db_password \\
  -target=google_secret_manager_secret_version.db_password \\
  -target=google_service_account.orchestrator_runtime \\
  -target=google_service_account.frontend_runtime \\
  -target=google_vpc_access_connector.orchestrator \\
  -target=google_cloud_run_v2_service.orchestrator \\
  -target=google_cloud_run_v2_service.frontend \\
  -target=google_cloud_run_v2_service_iam_member.orchestrator_unauth \\
  -target=google_cloud_run_v2_service_iam_member.frontend_unauth \\
  -target=google_project_iam_member.orchestrator_required_roles \\
  -target=google_service_account.batch_dataflow_worker \\
  -target=google_project_iam_member.batch_dataflow_worker_roles \\
  -target=google_service_account.streaming_dataflow_worker \\
  -target=google_project_iam_member.streaming_dataflow_worker_roles""",
    )

    h2(doc, "3.5 Build and Deploy Backend and Frontend Images")
    code(
        doc,
        """gcloud artifacts repositories create <ARTIFACT_REPO> \\
  --repository-format=docker \\
  --location=<REGION> \\
  --project=<PROJECT_ID> || true

gcloud builds submit . \\
  --project=<PROJECT_ID> \\
  --tag=<REGION>-docker.pkg.dev/<PROJECT_ID>/<ARTIFACT_REPO>/streaming-backend:<IMAGE_TAG> \\
  --file=ui/backend/Dockerfile

gcloud builds submit ui/frontend \\
  --project=<PROJECT_ID> \\
  --tag=<REGION>-docker.pkg.dev/<PROJECT_ID>/<ARTIFACT_REPO>/streaming-ui:<IMAGE_TAG>""",
    )
    p(doc, "Update the Terraform variables orchestrator_image and frontend_image, then re-apply the Cloud Run service resources if needed.")

    h2(doc, "3.6 Optional Components")
    table(
        doc,
        ["Component", "Manual deployment action"],
        [
            ["Batch Dataflow network", "Create dedicated VPC/subnet, firewall, Cloud Router, Cloud NAT, static NAT IP, and subnet IAM for the batch Dataflow worker SA."],
            ["Small extractor", "Package batch/src/small_extractor, upload the zip to GCS, apply small_extractor Terraform targets, and record small_extractor_cf_url."],
            ["Composer", "Apply Composer Terraform targets, including Composer self Token Creator and Composer-to-batch-Dataflow Service Account User / Token Creator bindings. Record composer_env_name, composer_dags_bucket, and composer_airflow_url."],
            ["API Gateway", "Deploy streaming/optional backend functions, create gateway SA, grant invoker, create API/config/gateway, and record api_gateway_url."],
            ["Alerting", "Package alerting source, create SMTP secrets, deploy alerting function and scheduler, and record alerting_cf_url plus SMTP config keys."],
            ["Streaming Dataflow template", "Build/publish the Flex Template metadata JSON to GCS and record streaming_dataflow_flex_template_gcs_path."],
            ["Batch Dataflow template", "Build/publish the batch Flex Template metadata JSON to GCS and record batch_dataflow_template_gcs_path."],
        ],
    )

    h2(doc, "3.7 Composer IAM Bindings")
    p(
        doc,
        "Composer batch DAGs use impersonated Google credentials for BigQuery utility calls and Dataflow Flex Template launches. Apply these Terraform targets when deploying or repairing Composer.",
    )
    code(
        doc,
        """terraform apply -var-file=terraform.control-plane.auto.tfvars \\
  -target=google_service_account.composer_runtime \\
  -target=google_project_iam_member.composer_worker \\
  -target=google_project_iam_member.composer_sql_client \\
  -target=google_project_iam_member.composer_secret_accessor \\
  -target=google_project_iam_member.composer_bq_data_editor \\
  -target=google_project_iam_member.composer_bq_job_user \\
  -target=google_project_iam_member.composer_dataflow_developer \\
  -target=google_project_iam_member.composer_dataflow_worker \\
  -target=google_project_iam_member.composer_storage_object_admin \\
  -target=google_project_iam_member.composer_service_agent_v2_ext \\
  -target=google_service_account_iam_member.composer_deployer_act_as \\
  -target=google_service_account_iam_member.composer_runtime_token_creator_self \\
  -target=google_service_account_iam_member.composer_act_as_batch_dataflow_worker \\
  -target=google_service_account_iam_member.composer_token_creator_batch_dataflow_worker \\
  -target=google_composer_environment.batch""",
    )
    p(doc, "Manual fallback IAM bindings if Terraform state is unavailable:")
    code(
        doc,
        """gcloud iam service-accounts add-iam-policy-binding <COMPOSER_SA_EMAIL> \\
  --project=<PROJECT_ID> \\
  --member="serviceAccount:<COMPOSER_SA_EMAIL>" \\
  --role="roles/iam.serviceAccountTokenCreator"

gcloud iam service-accounts add-iam-policy-binding <BATCH_DATAFLOW_SA_EMAIL> \\
  --project=<PROJECT_ID> \\
  --member="serviceAccount:<COMPOSER_SA_EMAIL>" \\
  --role="roles/iam.serviceAccountUser"

gcloud iam service-accounts add-iam-policy-binding <BATCH_DATAFLOW_SA_EMAIL> \\
  --project=<PROJECT_ID> \\
  --member="serviceAccount:<COMPOSER_SA_EMAIL>" \\
  --role="roles/iam.serviceAccountTokenCreator" """,
    )
    p(doc, "After creating or recreating Composer, upload the shared DAG runtime files before running generated batch DAGs:")
    code(
        doc,
        """gcloud storage cp batch/utilities/dag_util.py gs://<COMPOSER_BUCKET>/dags/dag_util.py \\
  --project=<PROJECT_ID>

gcloud storage cp data_quality/src/dq_handlers/*.py gs://<COMPOSER_BUCKET>/dags/dq_handlers/ \\
  --project=<PROJECT_ID>""",
    )

    h2(doc, "3.8 Stage JDBC Drivers and Stored Procedures")
    code(
        doc,
        """gsutil cp postgresql-42.7.3.jar gs://<SOURCE_BUCKET_NAME>/batch/drivers/postgresql-42.7.3.jar
gsutil cp mysql-connector-j-8.0.33.jar gs://<SOURCE_BUCKET_NAME>/batch/drivers/mysql-connector-java-8.0.33.jar
gsutil cp mssql-jdbc-12.4.2.jre11.jar gs://<SOURCE_BUCKET_NAME>/batch/drivers/mssql-jdbc-12.4.2.jre11.jar

python3 scripts/render_sp_templates.py \\
  --project-id <PROJECT_ID> \\
  --dq-dataset <DQ_DATASET>""",
    )


PLATFORM_CONFIG_KEYS = [
    ("control_plane_env_id", "string", "Stable environment UUID", "<CONTROL_PLANE_ENV_ID>"),
    ("control_plane_env_name", "string", "Environment name", "<CONTROL_PLANE_ENV_NAME>"),
    ("target_project", "resource_id", "Default BigQuery target project ID", "<PROJECT_ID>"),
    ("control_plane_api_sa_email", "email", "Backend/orchestrator Cloud Run service account", "<ORCHESTRATOR_RUNTIME_SA_EMAIL>"),
    ("streaming_exec_sa_email", "email", "Shared streaming Cloud Function runtime service account", "<STREAMING_CF_RUNTIME_SA_EMAIL>"),
    ("streaming_cf_runtime_sa_email", "email", "Shared streaming Cloud Function runtime service account", "<STREAMING_CF_RUNTIME_SA_EMAIL>"),
    ("streaming_dataflow_sa_email", "email", "Streaming Dataflow relay worker service account", "<STREAMING_DATAFLOW_SA_EMAIL>"),
    ("cf_source_bucket", "resource_id", "GCS bucket for source zips and JDBC jars", "gs://<SOURCE_BUCKET_NAME>"),
    ("dataflow_staging_bucket", "resource_id", "GCS staging bucket", "gs://<SOURCE_BUCKET_NAME>"),
    ("bq_dq_dataset", "resource_id", "BigQuery dataset for DQ stored procedures", "<DQ_DATASET>"),
    ("streaming_cf_url", "url", "Main streaming Cloud Function URL", "<STREAMING_CF_URL>"),
    ("small_extractor_cf_url", "url", "Small-table extractor Cloud Function URL", "<SMALL_EXTRACTOR_CF_URL>"),
    ("alerting_cf_url", "url", "Alerting Cloud Function URL", "<ALERTING_CF_URL>"),
    ("api_gateway_url", "url", "API Gateway base URL", "<API_GATEWAY_URL>"),
    ("api_gateway_region", "string", "API Gateway region", "<API_GATEWAY_REGION>"),
    ("composer_env_name", "resource_id", "Cloud Composer environment name", "<COMPOSER_ENV_NAME>"),
    ("composer_dags_bucket", "resource_id", "Cloud Composer DAGs GCS prefix", "gs://<COMPOSER_BUCKET>/dags"),
    ("composer_airflow_url", "url", "Cloud Composer Airflow web server URL", "<COMPOSER_AIRFLOW_URL>"),
    ("batch_service_account_email", "email", "Batch Dataflow worker service account", "<BATCH_DATAFLOW_SA_EMAIL>"),
    ("batch_dataflow_region", "string", "Default batch Dataflow region", "<REGION>"),
    ("batch_dataflow_template_gcs_path", "resource_id", "Batch Flex Template metadata path", "gs://<SOURCE_BUCKET_NAME>/dataflow-templates/batch/metadata.json"),
    ("streaming_dataflow_flex_template_gcs_path", "resource_id", "Streaming Flex Template metadata path", "gs://<SOURCE_BUCKET_NAME>/dataflow-templates/streaming/metadata.json"),
    ("batch_subnetwork", "resource_id", "Batch Dataflow worker subnetwork", "regions/<REGION>/subnetworks/<BATCH_DATAFLOW_SUBNET_NAME>"),
    ("batch_temp_bucket", "resource_id", "GCS temp bucket for batch jobs", "gs://<SOURCE_BUCKET_NAME>"),
    ("batch_machine_type", "string", "Default batch worker machine type", "n2-standard-4"),
    ("batch_num_workers", "string", "Default initial batch worker count", "2"),
    ("batch_max_workers", "string", "Default max batch worker count", "10"),
    ("batch_small_table_threshold_bytes", "string", "Small-table threshold", "1073741824"),
    ("streaming-sqs-aws-oidc-role-arn", "resource_id", "AWS IAM role ARN for streaming SQS OIDC", "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<STREAMING_SQS_ROLE>"),
    ("streaming-sqs-aws-oidc-audience", "string", "Google ID token audience for streaming SQS OIDC", "ext-fr-event-streaming:streaming-sqs:<PROJECT_ID>"),
    ("batch-rds-aws-oidc-role-arn", "resource_id", "AWS IAM role ARN for batch RDS/bastion OIDC", "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<BATCH_RDS_ROLE>"),
    ("batch-rds-aws-oidc-audience", "string", "Google ID token audience for batch RDS OIDC", "ext-fr-event-streaming:batch-rds:<PROJECT_ID>"),
    ("batch_jump_host_network_region", "resource_id", "Managed batch bastion AWS region", "<AWS_REGION>"),
    ("batch_jump_host_control_plane_role_arn", "resource_id", "Managed batch bastion control-plane AWS role ARN", "arn:aws:iam::<AWS_ACCOUNT_ID>:role/<BATCH_BASTION_ROLE>"),
    ("batch_jump_host_vpc_id", "resource_id", "Managed batch bastion AWS VPC ID", "<VPC_ID>"),
    ("batch_jump_host_subnet_id", "resource_id", "Managed batch bastion subnet ID", "<SUBNET_ID>"),
    ("batch_jump_host_subnet_cidr", "string", "Managed batch bastion subnet CIDR", "<SUBNET_CIDR>"),
    ("batch_jump_host_subnet_name", "string", "Managed batch bastion subnet name", "extfr-batch-bastion-<ENV>-public"),
    ("batch_jump_host_security_group_id", "resource_id", "Managed batch bastion security group ID", "<SECURITY_GROUP_ID>"),
    ("batch_jump_host_security_group_name", "string", "Managed batch bastion security group name", "extfr-batch-bastion-<ENV>-sg"),
    ("batch_jump_host_allowed_ssh_cidrs", "string", "Allowed SSH CIDRs for bastion security group", "<CIDR_1>,<CIDR_2>"),
    ("okta_issuer", "url", "Okta issuer used by frontend SPA", "<OKTA_ISSUER>"),
    ("okta_client_id", "string", "Okta SPA client ID used by frontend", "<OKTA_CLIENT_ID>"),
    ("alerting_from_email", "email", "Sender address for alerting function", "<ALERTS_FROM_EMAIL>"),
    ("alerting_smtp_host_secret_id", "resource_id", "Secret ID containing SMTP host", "<SMTP_HOST_SECRET_ID>"),
    ("alerting_smtp_user_secret_id", "resource_id", "Secret ID containing SMTP user", "<SMTP_USER_SECRET_ID>"),
    ("alerting_smtp_password_secret_id", "resource_id", "Secret ID containing SMTP password", "<SMTP_PASSWORD_SECRET_ID>"),
]


def metadata_section(doc: Document, rbac: list[dict]) -> None:
    h1(doc, "4. Metadata Seeding")
    h2(doc, "4.1 Connect to Cloud SQL")
    code(
        doc,
        """gcloud sql instances describe <SQL_INSTANCE_NAME> --project <PROJECT_ID>
cloud-sql-proxy <PROJECT_ID>:<REGION>:<SQL_INSTANCE_NAME> --port 5432

psql "host=127.0.0.1 port=5432 dbname=<SQL_DB_NAME> user=<SQL_USER_NAME> password=<SQL_PASSWORD>" """,
    )

    h2(doc, "4.2 Apply Base Schema")
    code(doc, "psql \"$CONTROL_PLANE_DATABASE_URL\" -f db/schema/control_plane_data_plane.sql")

    h2(doc, "4.3 Seed Environment")
    code(
        doc,
        """INSERT INTO environments (
  env_id, name, gcp_project_id, region, default_network, created_at, created_by
) VALUES (
  '<CONTROL_PLANE_ENV_ID>'::uuid,
  '<CONTROL_PLANE_ENV_NAME>',
  '<PROJECT_ID>',
  '<REGION>',
  '<VPC_NAME>',
  NOW(),
  'manual-runbook'
)
ON CONFLICT (env_id) DO UPDATE SET
  name = EXCLUDED.name,
  gcp_project_id = EXCLUDED.gcp_project_id,
  region = EXCLUDED.region,
  default_network = EXCLUDED.default_network;""",
    )

    h2(doc, "4.4 Seed Platform Config")
    table(doc, ["config_key", "config_type", "description", "value source"], PLATFORM_CONFIG_KEYS)
    code(
        doc,
        """INSERT INTO platform_config (
  env_id, config_key, config_value, config_type, description, created_at, updated_at
) VALUES
  ('<CONTROL_PLANE_ENV_ID>', 'control_plane_env_id', '<CONTROL_PLANE_ENV_ID>', 'string', 'Stable environment UUID', NOW(), NOW()),
  ('<CONTROL_PLANE_ENV_ID>', 'target_project', '<PROJECT_ID>', 'resource_id', 'Default BigQuery target project ID', NOW(), NOW()),
  ('<CONTROL_PLANE_ENV_ID>', 'control_plane_api_sa_email', '<ORCHESTRATOR_RUNTIME_SA_EMAIL>', 'email', 'Backend/orchestrator Cloud Run service account', NOW(), NOW()),
  ('<CONTROL_PLANE_ENV_ID>', 'composer_dags_bucket', 'gs://<COMPOSER_BUCKET>/dags', 'resource_id', 'Cloud Composer DAGs GCS prefix', NOW(), NOW())
ON CONFLICT (config_key) DO UPDATE SET
  env_id = EXCLUDED.env_id,
  config_value = EXCLUDED.config_value,
  config_type = EXCLUDED.config_type,
  description = EXCLUDED.description,
  updated_at = NOW();""",
    )
    p(doc, "Repeat the VALUES tuple for every required platform_config key listed in the table above. Optional component keys should be populated when that component is deployed.")

    h2(doc, "4.5 Seed Control Plane Runtime Config")
    table(
        doc,
        ["config_key", "description", "value source"],
        [
            ["composer_dags_bucket", "Composer DAGs GCS prefix for this environment", "gs://<COMPOSER_BUCKET>/dags"],
            ["composer_airflow_url", "Composer Airflow URL for this environment", "<COMPOSER_AIRFLOW_URL>"],
            ["small_extractor_cf_url", "Small extractor URL for this environment", "<SMALL_EXTRACTOR_CF_URL>"],
        ],
    )
    code(
        doc,
        """INSERT INTO control_plane_runtime_config (
  env_id, config_key, config_value, description, created_at, updated_at, created_by
) VALUES
  ('<CONTROL_PLANE_ENV_ID>', 'composer_dags_bucket', 'gs://<COMPOSER_BUCKET>/dags', 'Composer DAGs GCS prefix for this environment', NOW(), NOW(), 'manual-runbook'),
  ('<CONTROL_PLANE_ENV_ID>', 'composer_airflow_url', '<COMPOSER_AIRFLOW_URL>', 'Composer Airflow URL for this environment', NOW(), NOW(), 'manual-runbook'),
  ('<CONTROL_PLANE_ENV_ID>', 'small_extractor_cf_url', '<SMALL_EXTRACTOR_CF_URL>', 'Small extractor URL for this environment', NOW(), NOW(), 'manual-runbook')
ON CONFLICT (env_id, config_key) DO UPDATE SET
  config_value = EXCLUDED.config_value,
  description = EXCLUDED.description,
  updated_at = NOW();""",
    )

    h2(doc, "4.6 Seed Okta Group Policies")
    code(
        doc,
        """INSERT INTO okta_group_policy (env_id, okta_group_name, role, created_at, created_by)
VALUES
  ('<CONTROL_PLANE_ENV_ID>', 'data-platform-admins', 'admin', NOW(), 'manual-runbook'),
  ('<CONTROL_PLANE_ENV_ID>', 'data-platform-developers', 'developer', NOW(), 'manual-runbook'),
  ('<CONTROL_PLANE_ENV_ID>', 'data-platform-operators', 'operator', NOW(), 'manual-runbook'),
  ('<CONTROL_PLANE_ENV_ID>', 'data-platform-viewers', 'viewer', NOW(), 'manual-runbook'),
  ('<CONTROL_PLANE_ENV_ID>', 'data-platform-auditors', 'auditor', NOW(), 'manual-runbook')
ON CONFLICT (env_id, okta_group_name) DO UPDATE SET
  role = EXCLUDED.role;""",
    )

    h2(doc, "4.7 Seed RBAC Permissions")
    p(doc, "The role/capability map comes from ui/backend/app/config/rbac_permissions.json. Use this template if the backend has not already loaded those rows.")
    rows = []
    for role_entry in rbac:
        for capability in role_entry["capabilities"]:
            rows.append((role_entry["role"], capability))
    table(doc, ["role", "capability"], rows)
    code(
        doc,
        """INSERT INTO rbac_permissions (role, capability, scopes, created_at, updated_at, created_by)
VALUES
  ('admin', 'pipeline.read', '[]'::jsonb, NOW(), NOW(), 'manual-runbook')
ON CONFLICT (role, capability) DO UPDATE SET
  scopes = EXCLUDED.scopes,
  updated_at = NOW();""",
    )
    p(doc, "Expand the VALUES list using the role/capability table above.")

    h2(doc, "4.8 Optional Initial Local Admin")
    p(doc, "Use this only when the client explicitly allows local/password bootstrap access. Skip this step for Okta-only deployments.")
    code(
        doc,
        """INSERT INTO login_info (
  user_id, login_type, email, password_hash, oauth_id, display_name,
  is_active, created_at, updated_at
) VALUES (
  gen_random_uuid(), 'password', '<ADMIN_EMAIL>', '<BCRYPT_PASSWORD_HASH>',
  NULL, 'Initial Admin', TRUE, NOW(), NOW()
)
ON CONFLICT (email) DO UPDATE SET
  password_hash = EXCLUDED.password_hash,
  is_active = TRUE,
  updated_at = NOW();""",
    )

    h2(doc, "4.9 Verification Queries")
    code(
        doc,
        """SELECT * FROM environments WHERE env_id = '<CONTROL_PLANE_ENV_ID>';
SELECT config_key, config_value, config_type FROM platform_config ORDER BY config_key;
SELECT config_key, config_value FROM control_plane_runtime_config WHERE env_id = '<CONTROL_PLANE_ENV_ID>' ORDER BY config_key;
SELECT okta_group_name, role FROM okta_group_policy WHERE env_id = '<CONTROL_PLANE_ENV_ID>' ORDER BY role;
SELECT role, capability FROM rbac_permissions ORDER BY role, capability;""",
    )

    h2(doc, "4.10 API Upsert Alternative")
    code(
        doc,
        """curl -X POST https://<ORCHESTRATOR_URL>/api/v1/platform-config/bulk \\
  -H "Authorization: Bearer <TOKEN>" \\
  -H "Content-Type: application/json" \\
  -d '{
    "items": [
      {
        "config_key": "target_project",
        "config_value": "<PROJECT_ID>",
        "config_type": "resource_id",
        "description": "Default BigQuery target project ID"
      }
    ]
  }'""",
    )


def post_deployment_section(doc: Document) -> None:
    h1(doc, "5. Post-Deployment Validation")
    h2(doc, "5.1 GCP Service Validation")
    code(
        doc,
        """gcloud run services list --region <REGION> --project <PROJECT_ID>
gcloud functions list --regions <REGION> --project <PROJECT_ID>
gcloud scheduler jobs list --location <REGION> --project <PROJECT_ID>
terraform output -json""",
    )
    h2(doc, "5.2 Health Checks")
    code(
        doc,
        """curl https://<ORCHESTRATOR_URL>/health
curl https://<FRONTEND_URL>
curl https://<API_GATEWAY_URL>/health""",
    )
    h2(doc, "5.3 Composer and Dataflow")
    code(
        doc,
        """gcloud composer environments describe <COMPOSER_ENV_NAME> \\
  --location <REGION> \\
  --project <PROJECT_ID> \\
  --format='value(config.dagGcsPrefix)'

gsutil ls gs://<SOURCE_BUCKET_NAME>/dataflow-templates/
bq ls --routines <PROJECT_ID>:<DQ_DATASET>""",
    )
    h2(doc, "5.4 Batch Bastion Connectivity")
    code(
        doc,
        """gcloud secrets versions access latest \\
  --project <PROJECT_ID> \\
  --secret <PRIVATE_KEY_SECRET_REF> > /tmp/batch-bastion-key.pem
chmod 600 /tmp/batch-bastion-key.pem

ssh -i /tmp/batch-bastion-key.pem <BASTION_USERNAME>@<BASTION_HOST>
getent hosts <RDS_ENDPOINT>
timeout 10 bash -c 'echo > /dev/tcp/<RDS_ENDPOINT>/5432' && echo "RDS port open" || echo "RDS port blocked" """,
    )


def troubleshooting_section(doc: Document) -> None:
    h1(doc, "6. Troubleshooting")
    table(
        doc,
        ["Symptom", "Likely cause", "Action"],
        [
            ["403 iam.serviceaccounts.actAs", "Missing Service Account User grant", "Grant roles/iam.serviceAccountUser on the target runtime/build service account."],
            ["Cloud Run cannot reach Cloud SQL", "Missing VPC connector or vpcaccess.user", "Verify connector, private IP, and roles/vpcaccess.user on runtime SA."],
            ["InvalidIdentityToken in AWS", "OIDC provider audience mismatch", "Add exact token aud value to AWS IAM OIDC provider and trust policy oaud."],
            ["STS AccessDenied with matching sub", "Google claim mapping mismatch", "Set accounts.google.com:aud to token azp and accounts.google.com:oaud to token aud."],
            ["Batch DB validation timeout at 127.0.0.1", "Bastion reaches SSH but not RDS", "Check RDS SG inbound from bastion SG, VPC, routes, and NACLs."],
            ["Missing Dataflow template path", "platform_config not seeded", "Insert batch_dataflow_template_gcs_path or streaming_dataflow_flex_template_gcs_path."],
            ["DAG deploy cannot find Composer bucket", "Runtime config missing", "Insert composer_dags_bucket in platform_config and control_plane_runtime_config."],
            ["CORS/preflight failure", "Frontend URL not allowed", "Add frontend URL to backend allowed origins and Okta trusted origins."],
        ],
    )


def cleanup_section(doc: Document) -> None:
    h1(doc, "7. Cleanup")
    p(doc, "Use cleanup only when the client has approved destructive changes. Prefer Terraform destroy by workspace so state remains consistent.")
    code(
        doc,
        """cd terraform
terraform workspace select alerting
terraform destroy -var-file=terraform.alerting.tfvars

terraform workspace select pipeline
terraform destroy -var-file=terraform.runtime.<DEPLOYMENT_ID>.tfvars

terraform workspace select control-plane
terraform destroy -var-file=terraform.control-plane.auto.tfvars""",
    )


def main() -> None:
    permission_matrix = load_json(PERMISSION_MATRIX)
    rbac = load_json(RBAC_PERMISSIONS)

    doc = setup_document()
    add_title(doc)
    source_files_section(doc)
    pre_deployment_section(doc)
    permissions_section(doc, permission_matrix, rbac)
    manual_deployment_section(doc)
    metadata_section(doc, rbac)
    post_deployment_section(doc)
    troubleshooting_section(doc)
    cleanup_section(doc)

    doc.add_section(WD_SECTION.CONTINUOUS)
    doc.add_paragraph().add_run().add_break(WD_BREAK.PAGE)
    h1(doc, "Appendix A. Platform Config Key Checklist")
    table(doc, ["config_key", "config_type", "description", "value source"], PLATFORM_CONFIG_KEYS)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    doc.save(OUT)
    print(f"Wrote {OUT}")


if __name__ == "__main__":
    main()
