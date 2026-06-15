# Batch RDS Source Setup Guide

This guide covers the supported public-bastion setup for AWS RDS PostgreSQL batch sources.

```text
Dataflow private worker VM
  -> GCP subnet batch-dataflow-subnet
  -> GCP Cloud NAT static IP
  -> AWS public bastion TCP/22
  -> AWS private RDS PostgreSQL TCP/5432
```

The important idea is simple: Dataflow does not connect directly to private RDS. Dataflow SSHs to the public bastion, and the bastion connects privately to RDS.

## Bootstrap Path

Use the bootstrap script first:

```bash
bash ./scripts/bootstrap_streaming_control_plane.sh
```

Choose **Option 1**. In the Option 1 feature selection, keep **Create/update dedicated batch Dataflow subnet, router, and Cloud NAT** enabled.

Option 1 now has a separate **Batch Dataflow deployment resources** section. It prompts for the Dataflow VPC, subnet CIDR, Cloud Router, Cloud NAT, NAT IP, and worker firewall rule, then creates or reuses them. After Terraform creates the batch Dataflow worker service account, the script also grants that service account `roles/compute.networkUser` on the Dataflow subnet.

The commands below remain useful for manual repair, verification, or one-off environments.

## 1. Fixed Values For This Project

```bash
export GCP_PROJECT_ID="atg-event-streaming-platform"
export GCP_REGION="asia-south1"
export GCP_NETWORK="batch-dataflow-vpc"
export DATAFLOW_SUBNET="batch-dataflow-subnet"
export DATAFLOW_SUBNET_CIDR="10.80.0.0/20"
export DATAFLOW_SA="sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com"
export COMPOSER_SA="sa-batch-composer@atg-event-streaming-platform.iam.gserviceaccount.com"
export GCP_ROUTER="batch-nat-router"
export GCP_NAT="batch-dataflow-nat"
export GCP_NAT_IP_NAME="batch-dataflow-nat-ip"
export TEMPLATE_GCS="gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json"
export TEMPLATE_IMAGE="asia-south1-docker.pkg.dev/atg-event-streaming-platform/repo-atgevestrpipe/batch-dataflow-template:h-aeeb88bbdd04"
export DATAFLOW_TEMP_BUCKET="gs://atg-event-streaming-source-code"
```

Fill these AWS/source values before running AWS commands:

```bash
export AWS_REGION="ap-south-1"
export BASTION_SG_ID="<bastion-security-group-id>"
export RDS_SG_ID="<rds-security-group-id>"
export BASTION_HOST="<bastion-public-dns-or-ip>"
export BASTION_USER="ec2-user"
export RDS_ENDPOINT="<rds-endpoint>"
export RDS_DATABASE="<database>"
export DB_USER="<db-user>"
export DB_PASSWORD="<db-password>"
```

## 2. Create The Dataflow VPC And Subnet

What: create a dedicated VPC/subnet for Dataflow workers.

Why: Cloud NAT attaches to the subnet. Dataflow workers should have private IPs and exit through the NAT static IP.

Create the VPC if it does not exist:

```bash
gcloud compute networks create "$GCP_NETWORK" \
  --project "$GCP_PROJECT_ID" \
  --subnet-mode custom
```

Create the subnet:

```bash
gcloud compute networks subnets create "$DATAFLOW_SUBNET" \
  --project "$GCP_PROJECT_ID" \
  --network "$GCP_NETWORK" \
  --region "$GCP_REGION" \
  --range "$DATAFLOW_SUBNET_CIDR" \
  --enable-private-ip-google-access
```

If the subnet already exists, make sure Private Google Access is enabled:

```bash
gcloud compute networks subnets update "$DATAFLOW_SUBNET" \
  --project "$GCP_PROJECT_ID" \
  --region "$GCP_REGION" \
  --enable-private-ip-google-access
```

Allow Dataflow workers to talk to each other:

```bash
gcloud compute firewall-rules create batch-dataflow-workers-internal \
  --project "$GCP_PROJECT_ID" \
  --network "$GCP_NETWORK" \
  --action allow \
  --direction ingress \
  --target-tags dataflow \
  --source-tags dataflow \
  --rules tcp:12345-12346
```

Verify:

```bash
gcloud compute networks subnets describe "$DATAFLOW_SUBNET" \
  --project "$GCP_PROJECT_ID" \
  --region "$GCP_REGION" \
  --format="yaml(name,network,ipCidrRange,privateIpGoogleAccess)"
```

## 3. Create Cloud NAT For The Dataflow Subnet

What: create or reuse a static regional IP, then attach Cloud NAT to `batch-dataflow-subnet`.

Why: AWS bastion security group needs one stable `/32` source IP for SSH.

Reserve the NAT IP if it does not exist:

```bash
gcloud compute addresses create "$GCP_NAT_IP_NAME" \
  --project "$GCP_PROJECT_ID" \
  --region "$GCP_REGION"
```

If it already exists, reuse it. Get the IP:

```bash
gcloud compute addresses describe "$GCP_NAT_IP_NAME" \
  --project "$GCP_PROJECT_ID" \
  --region "$GCP_REGION" \
  --format="value(address)"
```

Create the router on the Dataflow VPC:

```bash
gcloud compute routers create "$GCP_ROUTER" \
  --project "$GCP_PROJECT_ID" \
  --region "$GCP_REGION" \
  --network "$GCP_NETWORK"
```

If an old router exists on the wrong VPC, delete its NATs, delete the router, then recreate it with the command above.

Create NAT for the primary range of the Dataflow subnet:

```bash
gcloud compute routers nats create "$GCP_NAT" \
  --project "$GCP_PROJECT_ID" \
  --router "$GCP_ROUTER" \
  --region "$GCP_REGION" \
  --nat-external-ip-pool "$GCP_NAT_IP_NAME" \
  --nat-custom-subnet-ip-ranges "$DATAFLOW_SUBNET"
```

Do not use `batch-dataflow-subnet:PRIMARY`; that is treated as a secondary range name.

Verify:

```bash
gcloud compute routers nats describe "$GCP_NAT" \
  --project "$GCP_PROJECT_ID" \
  --router "$GCP_ROUTER" \
  --region "$GCP_REGION"
```

Expected:

```text
sourceSubnetworkIpRangesToNat: LIST_OF_SUBNETWORKS
subnetworks:
- .../subnetworks/batch-dataflow-subnet
  sourceIpRangesToNat:
  - PRIMARY_IP_RANGE
```

## 4. Grant GCP IAM

What: give the worker SA the runtime permissions and allow Composer to launch jobs with that worker SA.

Why: Composer submits the Dataflow job. Dataflow workers run as `DATAFLOW_SA`.

Project roles for the worker:

```bash
for role in \
  roles/dataflow.worker \
  roles/bigquery.jobUser \
  roles/bigquery.dataEditor \
  roles/storage.objectAdmin \
  roles/secretmanager.secretAccessor \
  roles/artifactregistry.reader \
  roles/logging.logWriter
do
  gcloud projects add-iam-policy-binding "$GCP_PROJECT_ID" \
    --member "serviceAccount:${DATAFLOW_SA}" \
    --role "$role"
done
```

Subnet usage:

```bash
gcloud compute networks subnets add-iam-policy-binding "$DATAFLOW_SUBNET" \
  --project "$GCP_PROJECT_ID" \
  --region "$GCP_REGION" \
  --member "serviceAccount:${DATAFLOW_SA}" \
  --role roles/compute.networkUser
```

Composer act-as:

```bash
gcloud iam service-accounts add-iam-policy-binding "$DATAFLOW_SA" \
  --project "$GCP_PROJECT_ID" \
  --member "serviceAccount:${COMPOSER_SA}" \
  --role roles/iam.serviceAccountUser
```

Token Creator is required because generated DAGs and `dag_util.py` use impersonated credentials for BigQuery schema sync/validation helpers and Dataflow metrics calls; Dataflow operators may also use `impersonation_chain`:

```bash
gcloud iam service-accounts add-iam-policy-binding "$DATAFLOW_SA" \
  --project "$GCP_PROJECT_ID" \
  --member "serviceAccount:${COMPOSER_SA}" \
  --role roles/iam.serviceAccountTokenCreator
```

Composer self-impersonation is also required when a generated DAG sets the batch job service account to the Composer runtime service account:

```bash
gcloud iam service-accounts add-iam-policy-binding "$COMPOSER_SA" \
  --project "$GCP_PROJECT_ID" \
  --member "serviceAccount:${COMPOSER_SA}" \
  --role roles/iam.serviceAccountTokenCreator
```

After recreating Composer, restore the shared runtime files to the new DAGs bucket before running generated DAGs:

```bash
gcloud storage cp batch/utilities/dag_util.py "${COMPOSER_DAGS_BUCKET}/dag_util.py" \
  --project "$GCP_PROJECT_ID"

gcloud storage cp data_quality/src/dq_handlers/*.py "${COMPOSER_DAGS_BUCKET}/dq_handlers/" \
  --project "$GCP_PROJECT_ID"
```

## 5. Configure AWS Security Groups

What: allow SSH from the GCP NAT IP to the bastion, and allow PostgreSQL from the bastion to RDS.

Why: Dataflow reaches only the bastion. RDS should trust only the bastion security group.

Get the NAT IP:

```bash
export GCP_NAT_IP="$(
  gcloud compute addresses describe "$GCP_NAT_IP_NAME" \
    --project "$GCP_PROJECT_ID" \
    --region "$GCP_REGION" \
    --format="value(address)"
)"
export GCP_NAT_CIDR="${GCP_NAT_IP}/32"
echo "$GCP_NAT_CIDR"
```

Allow SSH to bastion:

```bash
aws ec2 authorize-security-group-ingress \
  --region "$AWS_REGION" \
  --group-id "$BASTION_SG_ID" \
  --protocol tcp \
  --port 22 \
  --cidr "$GCP_NAT_CIDR"
```

Allow PostgreSQL from bastion SG to RDS SG:

```bash
aws ec2 authorize-security-group-ingress \
  --region "$AWS_REGION" \
  --group-id "$RDS_SG_ID" \
  --protocol tcp \
  --port 5432 \
  --source-group "$BASTION_SG_ID"
```

## 6. Confirm Bastion Can Reach RDS

What: test from the bastion to RDS.

Why: if the bastion cannot reach RDS, Dataflow cannot reach RDS through the tunnel.

```bash
ssh -i /path/to/bastion-key.pem "${BASTION_USER}@${BASTION_HOST}"
```

Run on the bastion:

```bash
getent hosts "$RDS_ENDPOINT"
nc -vz "$RDS_ENDPOINT" 5432
```

Expected:

```text
succeeded
```

## 7. Store Secrets In GCP

What: put DB credentials and the bastion private key in Secret Manager.

Why: Dataflow reads secrets at runtime; DAGs should pass secret references only.

DB credentials:

```bash
export DB_SECRET_ID="batch-rds-db-password"

printf '{"username":"%s","password":"%s"}' "$DB_USER" "$DB_PASSWORD" \
  | gcloud secrets create "$DB_SECRET_ID" \
      --project "$GCP_PROJECT_ID" \
      --replication-policy automatic \
      --data-file=- \
  || printf '{"username":"%s","password":"%s"}' "$DB_USER" "$DB_PASSWORD" \
      | gcloud secrets versions add "$DB_SECRET_ID" \
          --project "$GCP_PROJECT_ID" \
          --data-file=-

export DB_SECRET_REF="projects/${GCP_PROJECT_ID}/secrets/${DB_SECRET_ID}/versions/latest"
echo "$DB_SECRET_REF"
```

Bastion key:

```bash
export BASTION_KEY_SECRET_ID="batch-rds-bastion-private-key"
export BASTION_KEY_FILE="/path/to/bastion-key.pem"

gcloud secrets create "$BASTION_KEY_SECRET_ID" \
  --project "$GCP_PROJECT_ID" \
  --replication-policy automatic \
  --data-file "$BASTION_KEY_FILE" \
  || gcloud secrets versions add "$BASTION_KEY_SECRET_ID" \
      --project "$GCP_PROJECT_ID" \
      --data-file "$BASTION_KEY_FILE"

export BASTION_KEY_SECRET_REF="projects/${GCP_PROJECT_ID}/secrets/${BASTION_KEY_SECRET_ID}/versions/latest"
echo "$BASTION_KEY_SECRET_REF"
```

## 8. Republish The Batch Flex Template

What: rebuild and push the Dataflow Flex Template container image, then rebuild the template spec so it points to that image and declares all SSH tunnel parameters.

Why: Dataflow can only launch image tags that already exist in Artifact Registry, and rejects launch parameters that are not declared in the template metadata.

Build and push the image first:

```bash
: "${GCP_PROJECT_ID:?Set GCP_PROJECT_ID from section 1 first}"
: "${TEMPLATE_IMAGE:?Set TEMPLATE_IMAGE from section 1 first}"
: "${TEMPLATE_GCS:?Set TEMPLATE_GCS from section 1 first}"

cat >/tmp/batch-dataflow-cloudbuild.yaml <<'EOF'
steps:
  - name: gcr.io/cloud-builders/docker
    args:
      - build
      - -f
      - batch/dataflow/Dockerfile
      - -t
      - ${_TEMPLATE_IMAGE}
      - .
images:
  - ${_TEMPLATE_IMAGE}
options:
  logging: CLOUD_LOGGING_ONLY
EOF

gcloud builds submit . \
  --project "$GCP_PROJECT_ID" \
  --config /tmp/batch-dataflow-cloudbuild.yaml \
  --substitutions "_TEMPLATE_IMAGE=${TEMPLATE_IMAGE}"
```

If Cloud Build fails, check the command log for the submitted substitutions. This must not be empty:

```text
substitutions:
  _TEMPLATE_IMAGE: asia-south1-docker.pkg.dev/...
```

If the log shows `_TEMPLATE_IMAGE` as an empty string, rerun the exports in section 1 in the same terminal session before submitting the build.

Verify the image tag exists:

```bash
gcloud artifacts docker images list \
  "asia-south1-docker.pkg.dev/${GCP_PROJECT_ID}/repo-atgevestrpipe/batch-dataflow-template" \
  --project "$GCP_PROJECT_ID" \
  --include-tags \
  --filter "tags:h-aeeb88bbdd04"
```

Publish the Flex Template spec:

```bash
: "${GCP_PROJECT_ID:?Set GCP_PROJECT_ID from section 1 first}"
: "${TEMPLATE_IMAGE:?Set TEMPLATE_IMAGE from section 1 first}"
: "${TEMPLATE_GCS:?Set TEMPLATE_GCS from section 1 first}"

gcloud dataflow flex-template build "$TEMPLATE_GCS" \
  --project "$GCP_PROJECT_ID" \
  --sdk-language PYTHON \
  --image "$TEMPLATE_IMAGE" \
  --metadata-file batch/dataflow/metadata.json
```

Verify the spec contains a top-level image:

```bash
gsutil cat "$TEMPLATE_GCS" | python3 -m json.tool | head -40
```

Expected near the top:

```json
"image": "asia-south1-docker.pkg.dev/atg-event-streaming-platform/repo-atgevestrpipe/batch-dataflow-template:h-aeeb88bbdd04"
```

## 9. Update Platform And Job Metadata

What: set default platform config for future jobs and update the existing job.

Why: generated DAGs read `batch_job.subnetwork`, `service_account`, `dataflow_region`, and template path from metadata.

Replace placeholders before running:

```sql
UPDATE platform_config
SET config_value = 'sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com',
    config_type = 'email',
    updated_at = NOW()
WHERE config_key = 'batch_service_account_email';

UPDATE platform_config
SET config_value = 'asia-south1',
    config_type = 'string',
    updated_at = NOW()
WHERE config_key = 'batch_dataflow_region';

UPDATE platform_config
SET config_value = 'gs://atg-event-streaming-source-code',
    config_type = 'resource_id',
    updated_at = NOW()
WHERE config_key = 'batch_temp_bucket';

UPDATE platform_config
SET config_value = 'gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json',
    config_type = 'resource_id',
    updated_at = NOW()
WHERE config_key = 'batch_dataflow_template_gcs_path';

UPDATE platform_config
SET config_value = 'regions/asia-south1/subnetworks/batch-dataflow-subnet',
    config_type = 'resource_id',
    updated_at = NOW()
WHERE config_key = 'batch_subnetwork';
```

For the existing job:

```sql
UPDATE batch_job
SET service_account = 'sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com',
    dataflow_region = 'asia-south1',
    temp_bucket = 'gs://atg-event-streaming-source-code',
    dataflow_template_gcs_path = 'gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json',
    subnetwork = 'regions/asia-south1/subnetworks/batch-dataflow-subnet',
    updated_at = NOW()
WHERE job_id = 'a3a1c832-ccf8-51bc-8ec0-00ca9cbd0ad0'::uuid;
```

If your existing `batch_job` table does not have `updated_at`, omit that line or apply the schema migration first.

## 10. Update Batch Connection Metadata

What: point the JDBC URL at the real RDS endpoint and configure SSH tunnel metadata.

Why: the template opens a local tunnel internally. Do not put `localhost` in the JDBC URL.

```sql
UPDATE batch_connection
SET jdbc_url = 'jdbc:postgresql://<rds-endpoint>:5432/<database>',
    secret_ref = 'projects/atg-event-streaming-platform/secrets/batch-rds-db-password/versions/latest',
    connection_mode = 'ssh_tunnel',
    jump_host = '<bastion-public-dns-or-ip>',
    jump_port = 22,
    jump_user = 'ec2-user',
    jump_private_key_secret_ref = 'projects/atg-event-streaming-platform/secrets/batch-rds-bastion-private-key/versions/latest',
    updated_at = NOW()
WHERE connection_id = '<connection-id>'::uuid;
```

Correct JDBC URL:

```text
jdbc:postgresql://mydb.xxxxxx.ap-south-1.rds.amazonaws.com:5432/app_db
```

Wrong JDBC URL:

```text
jdbc:postgresql://localhost:5432/app_db
```

## 11. Regenerate And Redeploy DAGs

What: regenerate the DAG after metadata changes.

Why: the DAG file contains the Dataflow launch body. Airflow will not see metadata changes until the DAG is regenerated.

Payload:

```json
{
  "job_id": "a3a1c832-ccf8-51bc-8ec0-00ca9cbd0ad0",
  "deploy": true
}
```

After deploy, inspect the DAG file in the Composer bucket. It should include:

```json
"subnetwork": "regions/asia-south1/subnetworks/batch-dataflow-subnet",
"ipConfiguration": "WORKER_IP_PRIVATE"
```

It should not include:

```json
"network": "default"
```

It should also not include `impersonation_chain` on the Dataflow operator.

## 12. Run And Debug

If Dataflow launch fails before a job is created, check Airflow logs from `LoggedDataflowStartFlexTemplateOperator`. It logs the sanitized launch body and the Dataflow API error.

Common launch errors:

```text
JobName invalid
```

Regenerate with the latest DAG generator. Dataflow job names must use lowercase letters, digits, and hyphens only.

```text
Docker image not specified in the template file
```

Republish the Flex Template with `gcloud dataflow flex-template build`; do not upload `batch/dataflow/metadata.json` directly to GCS.

```text
exec: "/opt/google/dataflow/python_template_launcher": stat /opt/google/dataflow/python_template_launcher: no such file or directory
```

Rebuild and republish the batch template image from the latest `batch/dataflow/Dockerfile`. Python Flex Template images must include the Google Dataflow launcher binary at `/opt/google/dataflow/python_template_launcher`; a plain Apache Beam SDK image is not enough.

```text
Unrecognized parameter
```

Republish the Flex Template after updating `batch/dataflow/metadata.json`.

```text
subnetwork resource cannot be found
```

Create the GCP subnet or correct `batch_job.subnetwork`.

If a Dataflow job starts but fails inside the worker, check Dataflow logs:

```bash
gcloud logging read \
  'resource.type="dataflow_step"' \
  --project "$GCP_PROJECT_ID" \
  --limit 50 \
  --format="value(timestamp,severity,textPayload)"
```

Common runtime errors:

- SSH timeout: check NAT IP in bastion SG.
- SSH authentication failed: check `jump_user` and bastion private key secret.
- DB timeout after SSH connects: check RDS SG allows `5432` from bastion SG.
- Secret access denied: check `roles/secretmanager.secretAccessor` on `DATAFLOW_SA`.

## Final Checklist

- `batch-dataflow-subnet` exists in `asia-south1`.
- Private Google Access is enabled on the subnet.
- Cloud NAT `batch-dataflow-nat` covers `batch-dataflow-subnet`.
- NAT IP `batch-dataflow-nat-ip` is allowed in AWS bastion SG on TCP `22`.
- RDS SG allows TCP `5432` from bastion SG.
- Bastion can reach RDS.
- DB credentials and bastion key are in Secret Manager.
- Dataflow worker SA has project roles and subnet `compute.networkUser`.
- Composer SA has `iam.serviceAccountUser` on the Dataflow worker SA.
- Flex Template spec in GCS has top-level `image` and SSH tunnel parameters.
- `batch_job.subnetwork` is `regions/asia-south1/subnetworks/batch-dataflow-subnet`.
- DAG is regenerated and a new DAG run is triggered.
