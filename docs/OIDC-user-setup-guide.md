# OIDC Authentication — Setup Guide

Canonical UI-linked copy: [docs/ui-guides/OIDC-user-setup-guide.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/OIDC-user-setup-guide.md)

Instead of pasting AWS access keys, OIDC lets the system authenticate to your AWS account automatically using a secure token exchange. Follow the steps below to get it working.

---

## What You'll Need
- Access to the **AWS Console** with permission to create IAM roles and policies
- Access to the **Google Cloud Console** (just to look up one number)
- Your **SQS Queue URL** and **region**
- Verify if IAM Identiy Center is set up for the AWS account.
- The token audience expected by the platform. For batch RDS bastion provisioning, the backend default is:
  `ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>`

---

## Step 1 — Get Your GCP Service Account ID

The system uses a GCP Service Account (SA) to identify itself to AWS. You need its unique numeric ID.

1. Go to [console.cloud.google.com](https://console.cloud.google.com)
2. In the left menu, go to **IAM & Admin → Service Accounts**
3. Find the service account used by this platform (ask your admin if unsure which one)
4. Click on it — the **Unique ID** is listed on the details page. It's a **21-digit number**

> Copy this number. You'll use it twice in the steps below.

For batch bastion provisioning, use the control-plane API/orchestrator service account. You can get its email from the control-plane database:

```sql
SELECT config_value
FROM platform_config
WHERE config_key = 'control_plane_api_sa_email';
```

Then get the numeric unique ID:

```bash
gcloud iam service-accounts describe \
  <CONTROL_PLANE_API_SA_EMAIL> \
  --format='value(uniqueId)'
```

Also note the GCP project ID:

```bash
gcloud config get-value project
```

The default batch RDS OIDC audience is:

```text
ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>
```

Check whether your deployment overrides it:

```sql
SELECT config_key, config_value
FROM platform_config
WHERE config_key IN (
  'batch-rds-aws-oidc-audience',
  'batch_rds_aws_oidc_audience',
  'aws_oidc_audience'
);
```

---

## Step 2 — Add Google as a Trusted Identity Provider in AWS

This tells AWS to accept tokens issued by Google.

1. Go to **AWS Console → IAM → Identity Providers → Add Provider**
2. Choose **OpenID Connect**
3. Fill in:
   - **Provider URL:** `https://accounts.google.com`
   - **Audience:** use the platform token audience. For batch RDS bastion provisioning, use `ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>`, for example `ext-fr-event-streaming:batch-rds:atg-event-streaming-platform`.
4. Click on **Add Provider**

If `platform_config.batch-rds-aws-oidc-audience`, `BATCH_RDS_AWS_OIDC_AUDIENCE`, or `AWS_OIDC_AUDIENCE` is set, use that exact value instead. The AWS IAM OIDC provider audience list must contain the exact `aud` claim minted by the backend.

For Google-issued tokens used here, also add the control-plane backend service account unique ID to the AWS provider audience/client ID list. The token can include `azp`, and AWS maps Google `azp` to `accounts.google.com:aud`.

---

## Step 3 — Create an IAM Role

This is the role the system will temporarily assume to access your SQS queue.

1. Go to **AWS Console → IAM → Roles → Create Role**
2. Select **Web Identity** as the trusted entity
3. Choose `accounts.google.com` as the provider and use the same audience from Step 2
4. Click **Next** (skip adding permissions for now)
5. Give the role a name (e.g. `sqs-oidc-role`) and click **Create Role**
6. Open the role you just created and click **Edit trust policy**
7. Replace the trust policy with this:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::<YOUR_AWS_ACCOUNT_ID>:oidc-provider/accounts.google.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "accounts.google.com:sub": "<21-DIGIT-SA-ID>",
          "accounts.google.com:aud": "<21-DIGIT-SA-ID>",
          "accounts.google.com:oaud": "ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>"
        }
      }
    }
  ]
}
```

Replace `<YOUR_AWS_ACCOUNT_ID>`, `<21-DIGIT-SA-ID>`, and `<GCP_PROJECT_ID>` with your actual values. For batch bastion provisioning, `<21-DIGIT-SA-ID>` should be the control-plane API/orchestrator service account unique ID. If more than one backend runtime identity may assume the role, `accounts.google.com:sub` can be an array of allowed unique IDs.

AWS maps Google token claims specially:
- `accounts.google.com:sub` maps to token `sub`.
- `accounts.google.com:aud` maps to token `azp` when `azp` exists.
- `accounts.google.com:oaud` maps to token `aud`.

For a backend token with:

```text
token_sub = 104230838207127492126
token_azp = 104230838207127492126
token_aud = ext-fr-event-streaming:batch-rds:atg-event-streaming-platform
```

use:

```json
"accounts.google.com:sub": "104230838207127492126",
"accounts.google.com:aud": "104230838207127492126",
"accounts.google.com:oaud": "ext-fr-event-streaming:batch-rds:atg-event-streaming-platform"
```

If more than one backend runtime identity may assume the role, `accounts.google.com:sub` and `accounts.google.com:aud` can be arrays of allowed unique IDs.

8. Save the policy
9. **Copy the Role ARN** from the top of the role page — you'll need it shortly

---

## Step 4 — Attach SQS Permissions to the Role

1. Inside the role, click **Add Permissions → Attach Policies → Create Policy**
2. Switch to the **JSON** tab and paste:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "sqs:ReceiveMessage",
        "sqs:DeleteMessage",
        "sqs:GetQueueAttributes"
      ],
      "Resource": "arn:aws:sqs:<REGION>:<YOUR_AWS_ACCOUNT_ID>:<QUEUE_NAME>"
    }
  ]
}
```

Replace the `Resource` value with your actual queue's ARN (find it in **SQS → your queue → Details**).

3. Name it (e.g. `sqs-oidc-policy`) and click **Create Policy**
4. Go back to your role → **Add Permissions → Attach Policies**, search for the policy you just created and attach it

---

## Batch Bastion EC2 Permissions

For batch bastion provisioning, the role also needs EC2 permissions for network inspection, `RunInstances`, and tag-on-create. The `CreateTags` permission used during `RunInstances` must use request-tag conditions, not only resource-tag conditions, because the instance is not yet an already-tagged resource.

`RunInstances` authorizes the final EC2 instance plus dependent resources such as the AMI, subnet, security group, network interface, and EBS volume. Keep required-tag conditions on the `instance/*` resource, and allow `RunInstances` separately for the configured dependent resources.

Minimum `RunInstances` statements:

```json
[
  {
    "Sid": "RunInstancesOnlyWithRequiredBatchBastionTags",
    "Effect": "Allow",
    "Action": "ec2:RunInstances",
    "Resource": "arn:aws:ec2:<AWS_REGION>:<YOUR_AWS_ACCOUNT_ID>:instance/*",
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
      "arn:aws:ec2:<AWS_REGION>::image/*",
      "arn:aws:ec2:<AWS_REGION>:<YOUR_AWS_ACCOUNT_ID>:subnet/*",
      "arn:aws:ec2:<AWS_REGION>:<YOUR_AWS_ACCOUNT_ID>:security-group/*",
      "arn:aws:ec2:<AWS_REGION>:<YOUR_AWS_ACCOUNT_ID>:network-interface/*",
      "arn:aws:ec2:<AWS_REGION>:<YOUR_AWS_ACCOUNT_ID>:volume/*"
    ]
  }
]
```

Minimum tag-on-create statement:

```json
{
  "Sid": "AllowTagOnCreateForBatchBastionInstances",
  "Effect": "Allow",
  "Action": "ec2:CreateTags",
  "Resource": "arn:aws:ec2:<AWS_REGION>:<YOUR_AWS_ACCOUNT_ID>:instance/*",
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
}
```

---

## Step 5 — Fill In the UI and Save

Back in this form:

- **Queue URL** — paste your full SQS queue URL (format: `https://sqs.<region>.amazonaws.com/<account-id>/<queue-name>`)
- **AWS Region** — the region your queue is in (e.g. `eu-north-1`)
- **Leave all key fields blank** — they are not used with OIDC
- Pass the **Role ARN** from Step 3 to your platform admin to configure, or enter it in the Role ARN field if visible

Click **Save**. If everything is set up correctly, the connection will authenticate automatically on the first run.

---

## Something Not Working?

| Problem | Fix |
|---|---|
| `InvalidIdentityToken` / `Incorrect token audience` | The AWS IAM OIDC provider audience list does not include the token `aud`; compare it with the backend `requested_audience` in the provisioning error |
| `AccessDenied` from STS | The `sub` value in the trust policy does not include the GCP service account unique ID used by the backend runtime, or `accounts.google.com:aud` does not match token `azp` |
| `AccessDenied` from SQS | The queue ARN in the permissions policy is incorrect |
| `UnauthorizedOperation` on `ec2:CreateTags` during `RunInstances` | Add the tag-on-create `ec2:CreateTags` statement shown above |
| Connection fails on save | Make sure Queue URL and Region are filled in and key fields are empty |
