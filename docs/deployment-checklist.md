# Deployment Checklist

This document covers the manual steps required before and after running the
bootstrap script (`scripts/bootstrap_streaming_control_plane.sh`, option 1).

---

## Pre-deployment (before option 1 / `start_control_plane`)

These steps must be completed before the bootstrap script is run because
it expects the secrets and Okta applications to exist.

### 1. Okta — UI application (OIDC)

1. In Okta Admin Console → Applications → Create App Integration → OIDC → Single-Page Application.
2. Configure:
   - Grant type: Authorization Code with PKCE
   - Sign-in redirect URIs: `https://<frontend-url>/callback`
   - Sign-out redirect URIs: `https://<frontend-url>/login`
   - Trusted origin / CORS origin: `https://<frontend-url>`
3. Note the **Client ID** from this SPA app. This is the value to enter when bootstrap option 1 or option 6 prompts:
   ```
   Okta client ID for frontend SPA
   ```
   The frontend only uses the Client ID. Do not put a Client Secret in the React frontend build.
4. Note the **Okta issuer**, usually:
   ```
   https://<your-okta-domain>/oauth2/default
   ```
   For example:
   ```
   https://integrator-5846226.okta.com/oauth2/default
   ```
   This is the value to enter when bootstrap prompts:
   ```
   Okta issuer for frontend
   ```
5. If backend Okta token validation or backend callback endpoints are enabled, also create/store backend Okta secrets in GCP Secret Manager (one secret per value, before Terraform apply):
   ```
   <prefix>-okta-client-id
   <prefix>-okta-client-secret
   <prefix>-okta-issuer           # e.g. https://your-org.okta.com/oauth2/default
   <prefix>-okta-audience         # e.g. api://default
   ```

### 2. Okta — M2M application (service-to-service)

1. Create a second Okta Application → OIDC → API Services (machine-to-machine).
2. Assign the `DataIngestion` scope (or create one) to the application.
3. Note **Client ID** and **Client Secret** for Airflow and Cloud Function config.

### 3. Okta — Define groups

Define the Okta groups that will map to platform roles.  Common pattern:

| Okta Group | Suggested role |
|---|---|
| `data-platform-admins` | admin |
| `data-platform-operators` | operator |
| `data-platform-viewers` | viewer |

These group names will be entered into the `okta_group_policy` table via the
Admin UI after deployment (see Post-deployment step 4).

### 4. SMTP credentials

If email alerting is required, store SMTP credentials in Secret Manager before
the bootstrap script is run:

```bash
echo -n "smtp.example.com" | gcloud secrets versions add <prefix>-smtp-host  --data-file=-
echo -n "587"              | gcloud secrets versions add <prefix>-smtp-port  --data-file=-
echo -n "alerts@example.com" | gcloud secrets versions add <prefix>-smtp-user --data-file=-
echo -n "<password>"       | gcloud secrets versions add <prefix>-smtp-password --data-file=-
```

---

## Post-deployment (after Terraform has created GCP service accounts)

### 5. AWS OIDC Identity Provider & IAM Role for SQS

Two GCP service accounts need SQS access:
- **`streaming-exec-sa`** — runtime SQS polling (Cloud Functions + Dataflow)
- **`control-plane-api-sa`** — connector validation endpoint (FastAPI backend)

**Step 1 — Get numeric IDs for both SAs:**

```bash
# Runtime SA
gcloud iam service-accounts describe streaming-exec-sa@<project>.iam.gserviceaccount.com \
  --format='value(uniqueId)'

# Backend SA
gcloud iam service-accounts describe control-plane-api-sa@<project>.iam.gserviceaccount.com \
  --format='value(uniqueId)'
```

**Step 2 — In AWS IAM: create an OIDC Identity Provider:**
- Provider URL: `https://accounts.google.com`
- Audience: `streaming-exec-sa@<project>.iam.gserviceaccount.com`

**Step 3 — Create an IAM Role with the following trust policy:**

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Principal": {
      "Federated": "arn:aws:iam::<aws-account-id>:oidc-provider/accounts.google.com"
    },
    "Action": "sts:AssumeRoleWithWebIdentity",
    "Condition": {
      "StringEquals": {
        "accounts.google.com:aud": "streaming-exec-sa@<project>.iam.gserviceaccount.com"
      },
      "StringLike": {
        "accounts.google.com:sub": [
          "<STREAMING_EXEC_SA_UNIQUE_ID>",
          "<CONTROL_PLANE_API_SA_UNIQUE_ID>"
        ]
      }
    }
  }]
}
```

**Step 4 — Attach SQS permissions to the role:**
- `sqs:ReceiveMessage`
- `sqs:DeleteMessage`
- `sqs:GetQueueAttributes`
- `sqs:GetQueueUrl`

**Step 5 — Record the Role ARN.**  Engineers enter this as `aws_oidc_role_arn`
in the connector UI when configuring OIDC auth.
The platform-managed fallback key for streaming SQS is `streaming-sqs-aws-oidc-role-arn`.

---

### 6. BQ Stored Procedures (also automated in bootstrap)

The bootstrap script deploys SPs automatically.  To deploy or redeploy manually:

```bash
python3 scripts/render_sp_templates.py \
  --project-id <bq-project> \
  --dq-dataset DataQuality
```

---

### 7. Okta Group-to-Role Mapping

After the platform is running, log in as an admin and map Okta groups to roles:

1. Open Admin → Okta Group Policies.
2. Add one policy per group per environment, e.g.:
   - Group `data-platform-admins` → role `admin` for `prod`
   - Group `data-platform-operators` → role `operator` for `prod`

---

## Per-pipeline setup (each new streaming pipeline)

| Step | Who | Action |
|---|---|---|
| Create SQS queue | AWS team | Note the queue URL and AWS region |
| Verify IAM role covers queue | Infra | Confirm the OIDC role created in step 5 has permissions on the new queue |
| Register source DB connection | Engineer (UI) | Batch → Connections → New. Enter hostname, port, db_name, username, **password**. The backend stores the password in Secret Manager automatically. |
| Register connector + validate | Engineer (UI) | Streaming → Connectors → New. Enter SQS URL, select `oidc` auth, enter Role ARN. Click **Test Connection** before saving. |
| Select contract | Engineer (UI) | In pipeline setup, pick a `service_name` from the contract catalog or enter a new contract schema. |
| Configure delivery policy | Engineer (UI) | Set `event_id_path`, `dedupe_id_path` (multi-select from contract fields), `event_time_path`. |
| Enable DQ rules | Engineer (UI) | DQ → Mappings → Add rule. PK and NOT NULL columns show auto-DQ indicators; confirm at finalize. |

---

## Batch bastion deployment checklist

Use this when enabling backend-managed AWS EC2 bastions for batch `ssh_tunnel` source connections.

What we are trying to achieve:
- create a standard EC2 bastion that the control plane can provision and validate
- ensure the control-plane AWS role can manage only batch bastion instances, not arbitrary EC2 instances
- standardize the instance name and tags so bastions are easy to identify and IAM conditions can target them safely
- let users choose only `connection_mode`, while the backend creates or reuses one bastion per DB automatically

| Step | Who | Action |
|---|---|---|
| Configure managed bastion defaults | Infra | Set server-side defaults for `batch_jump_host_network_region`, `batch_jump_host_subnet_id`, `batch_jump_host_security_group_id`, and the bastion control-plane role ARN |
| Confirm instance naming inputs | Infra | The backend derives a logical name from DB name, and provisions `extfr-batch-bastion-<env>-<logical-name>` where `<env>` is `dev`, `stage`, or `prod` |
| Confirm required EC2 tags | Infra | Ensure the provisioned instance will carry `ManagedBy=ext-fr-event-streaming`, `ResourceType=batch-bastion`, `Env`, `EnvId`, `JumpHostId`, and `LogicalName` |
| Create AWS OIDC role(s) for bastion control plane | Infra | Create one read-only validation role and, if admins will repair/provision bastions from the API, one optional repair/provision role; both roles trust the backend runtime service account |
| Apply IAM policy conditions on tags | Infra | On the optional repair/provision role, allow mutating EC2 actions only for instances tagged `ManagedBy=ext-fr-event-streaming` and `ResourceType=batch-bastion`; require the same tags on `RunInstances` |
| Confirm bastion and RDS VPC path | Infra | Verify the bastion and RDS are in the same VPC, or that VPC peering/Transit Gateway routes exist. Confirm subnet NACLs allow DB traffic and return traffic. |
| Allow RDS access from bastion SG | Infra | On the RDS security group, allow inbound DB port traffic, for example `5432/tcp` for Postgres, from the bastion security group. Do not rely on an unrelated SG rule. |
| Verify tunnel manually | Infra | SSH to the bastion, resolve the RDS endpoint, test `/dev/tcp/<rds-endpoint>/<db-port>`, then test a local SSH tunnel plus `psql` before blaming the API. |
| Use ssh tunnel mode in the product | Engineer (UI) | On the connection form, select `connection_mode=ssh_tunnel` and save or validate the connection |
| Let the backend create or reuse the bastion | Backend | Create the jump-host catalog row, generate and store the SSH key, provision the EC2 instance if needed, and attach it to the connection |

Detailed validation and troubleshooting steps are in:
- [Batch Bastion RDS Connectivity Runbook](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-bastion-rds-connectivity-runbook.md)

### AWS IAM JSON for batch bastion roles

Use the same OIDC trust policy on both roles. Replace placeholders before creating the roles.
For Google-issued tokens, AWS maps `accounts.google.com:aud` to token `azp` when `azp` exists, and maps `accounts.google.com:oaud` to token `aud`.
For batch RDS bastion provisioning, token `azp` is normally the control-plane API service account numeric unique ID, and token `aud` defaults to `ext-fr-event-streaming:batch-rds:<gcp-project-id>`.

Shared trust policy for both roles:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::<aws-account-id>:oidc-provider/accounts.google.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "accounts.google.com:sub": "<CONTROL_PLANE_API_SA_UNIQUE_ID>",
          "accounts.google.com:aud": "<CONTROL_PLANE_API_SA_UNIQUE_ID>",
          "accounts.google.com:oaud": "ext-fr-event-streaming:batch-rds:<gcp-project-id>"
        }
      }
    }
  ]
}
```

Read-only validation role permission policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DescribeForValidation",
      "Effect": "Allow",
      "Action": [
        "ec2:DescribeInstances",
        "ec2:DescribeSubnets",
        "ec2:DescribeRouteTables",
        "ec2:DescribeSecurityGroups",
        "ec2:DescribeInternetGateways",
        "ec2:DescribeVpcs",
        "ec2:DescribeNetworkAcls",
        "rds:DescribeDBInstances"
      ],
      "Resource": "*"
    }
  ]
}
```

Optional repair or provision role permission policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "DescribeForValidationAndProvisioning",
      "Effect": "Allow",
      "Action": [
        "ec2:DescribeImages",
        "ec2:DescribeInstances",
        "ec2:DescribeSubnets",
        "ec2:DescribeRouteTables",
        "ec2:DescribeSecurityGroups",
        "ec2:DescribeInternetGateways",
        "ec2:DescribeVpcs",
        "ec2:DescribeNetworkAcls",
        "rds:DescribeDBInstances"
      ],
      "Resource": "*"
    },
    {
      "Sid": "RunInstancesOnlyWithRequiredBatchBastionTags",
      "Effect": "Allow",
      "Action": "ec2:RunInstances",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT_ID:instance/*",
      "Condition": {
        "StringEquals": {
          "aws:RequestTag/ManagedBy": "ext-fr-event-streaming",
          "aws:RequestTag/ResourceType": "batch-bastion"
        },
        "ForAllValues:StringEquals": {
          "aws:TagKeys": [
            "Name",
            "ManagedBy",
            "ResourceType",
            "Env",
            "EnvId",
            "JumpHostId",
            "LogicalName"
          ]
        }
      }
    },
    {
      "Sid": "RunInstancesWithConfiguredNetworkResources",
      "Effect": "Allow",
      "Action": "ec2:RunInstances",
      "Resource": [
        "arn:aws:ec2:REGION::image/*",
        "arn:aws:ec2:REGION:ACCOUNT_ID:subnet/*",
        "arn:aws:ec2:REGION:ACCOUNT_ID:security-group/*",
        "arn:aws:ec2:REGION:ACCOUNT_ID:network-interface/*",
        "arn:aws:ec2:REGION:ACCOUNT_ID:volume/*"
      ]
    },
    {
      "Sid": "AllowTagOnCreateForBatchBastionInstances",
      "Effect": "Allow",
      "Action": "ec2:CreateTags",
      "Resource": "arn:aws:ec2:REGION:ACCOUNT_ID:instance/*",
      "Condition": {
        "StringEquals": {
          "ec2:CreateAction": "RunInstances",
          "aws:RequestTag/ManagedBy": "ext-fr-event-streaming",
          "aws:RequestTag/ResourceType": "batch-bastion"
        },
        "ForAllValues:StringEquals": {
          "aws:TagKeys": [
            "Name",
            "ManagedBy",
            "ResourceType",
            "Env",
            "EnvId",
            "JumpHostId",
            "LogicalName"
          ]
        }
      }
    },
    {
      "Sid": "RepairVpcNetworking",
      "Effect": "Allow",
      "Action": [
        "ec2:CreateInternetGateway",
        "ec2:AttachInternetGateway",
        "ec2:CreateRoute",
        "ec2:ReplaceRoute"
      ],
      "Resource": "*"
    },
    {
      "Sid": "ManageOnlyTaggedBatchBastionInstances",
      "Effect": "Allow",
      "Action": [
        "ec2:StartInstances",
        "ec2:StopInstances",
        "ec2:CreateTags"
      ],
      "Resource": "arn:aws:ec2:REGION:ACCOUNT_ID:instance/*",
      "Condition": {
        "StringEquals": {
          "ec2:ResourceTag/ManagedBy": "ext-fr-event-streaming",
          "ec2:ResourceTag/ResourceType": "batch-bastion"
        }
      }
    }
  ]
}
```
