# OIDC Authentication — Setup Guide

Instead of pasting AWS access keys, OIDC lets the platform authenticate to your AWS account using a secure token exchange.

## What You'll Need
- AWS console access to create IAM roles and policies
- GCP console access to look up the runtime service account email and unique ID
- The AWS resource ARN you want the platform to access
- The token audience expected by the platform. For batch RDS bastion provisioning, the backend default is:
  `ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>`

## Step 1 — Get the Required Values

### AWS account ID

```bash
aws sts get-caller-identity --query Account --output text
```

### GCP project ID

Use the GCP project where the control-plane backend is running:

```bash
gcloud config get-value project
```

### Control-plane backend service account email

Use `platform_config.control_plane_api_sa_email`, the control-plane manifest, or Cloud Run service details.

From the control-plane database:

```sql
SELECT config_value
FROM platform_config
WHERE config_key = 'control_plane_api_sa_email';
```

From the manifest, look for:

```text
platform_config.control_plane_api_sa_email.value
```

### Control-plane backend service account unique ID

```bash
gcloud iam service-accounts describe \
  <CONTROL_PLANE_API_SA_EMAIL> \
  --format='value(uniqueId)'
```

Example:

```bash
gcloud iam service-accounts describe \
  sa-cp-61236ed656-or@atg-event-streaming-platform.iam.gserviceaccount.com \
  --format='value(uniqueId)'
```

This numeric value is used for `accounts.google.com:sub` and, when Google includes `azp`, for `accounts.google.com:aud`.

### Batch RDS OIDC audience

Default:

```text
ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>
```

Example:

```text
ext-fr-event-streaming:batch-rds:atg-event-streaming-platform
```

To check whether your deployment overrides it:

```sql
SELECT config_key, config_value
FROM platform_config
WHERE config_key IN (
  'batch-rds-aws-oidc-audience',
  'batch_rds_aws_oidc_audience',
  'aws_oidc_audience'
);
```

If one of these rows exists, use that exact value as the batch RDS OIDC audience.

## Step 2 — Add Google as an AWS OIDC Provider
1. Open `AWS IAM -> Identity Providers -> Add provider`.
2. Choose `OpenID Connect`.
3. Use provider URL `https://accounts.google.com`.
4. Use the platform token audience as the AWS provider audience.

For batch RDS bastion provisioning, use:

```text
ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>
```

Example:

```text
ext-fr-event-streaming:batch-rds:atg-event-streaming-platform
```

If `platform_config.batch-rds-aws-oidc-audience`, `BATCH_RDS_AWS_OIDC_AUDIENCE`, or `AWS_OIDC_AUDIENCE` is set, use that exact value instead. The AWS IAM OIDC provider audience list must contain the exact `aud` claim minted by the backend.

For Google-issued tokens used here, also add the control-plane backend service account unique ID to the AWS provider audience/client ID list. The token can include `azp`, and AWS maps Google `azp` to `accounts.google.com:aud`.

## Step 3 — Create an IAM Role
1. Open `AWS IAM -> Roles -> Create role`.
2. Choose `Web identity`.
3. Select `accounts.google.com` and the same audience from Step 2.
4. Create the role, then replace the trust policy with the appropriate policy below.

### Batch RDS bastion trust policy

Use this for `batch_jump_host_control_plane_role_arn` or `batch-rds-aws-oidc-role-arn`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::<AWS_ACCOUNT_ID>:oidc-provider/accounts.google.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "accounts.google.com:sub": "<GCP_SERVICE_ACCOUNT_UNIQUE_ID>",
          "accounts.google.com:aud": "<GCP_SERVICE_ACCOUNT_UNIQUE_ID>",
          "accounts.google.com:oaud": "ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>"
        }
      }
    }
  ]
}
```

Use the backend runtime service account unique ID for `accounts.google.com:sub`. For batch bastion provisioning, this is the control-plane API/orchestrator service account unique ID.

AWS maps Google token claims specially:
- `accounts.google.com:sub` maps to token `sub`.
- `accounts.google.com:aud` maps to token `azp` when `azp` exists.
- `accounts.google.com:oaud` maps to token `aud`.

For the captured token below:

```text
token_sub = 104230838207127492126
token_azp = 104230838207127492126
token_aud = ext-fr-event-streaming:batch-rds:atg-event-streaming-platform
```

the role trust conditions should be:

```json
"accounts.google.com:sub": "104230838207127492126",
"accounts.google.com:aud": "104230838207127492126",
"accounts.google.com:oaud": "ext-fr-event-streaming:batch-rds:atg-event-streaming-platform"
```

If more than one backend runtime identity may assume the role, `sub` and `aud` can be arrays:

```json
"accounts.google.com:sub": ["<CONTROL_PLANE_API_SA_UNIQUE_ID>", "<OTHER_ALLOWED_SA_UNIQUE_ID>"],
"accounts.google.com:aud": ["<CONTROL_PLANE_API_SA_UNIQUE_ID>", "<OTHER_ALLOWED_SA_UNIQUE_ID>"]
```

## Step 4 — Attach Least-Privilege Permissions
- For streaming SQS access, attach only the queue actions needed.
- For batch bastion validation/provisioning, use the action lists documented in:
  - [batch-jump-host-setup.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-jump-host-setup.md)
  - [permission_matrix.json](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/ui/backend/app/config/permission_matrix.json)

For batch bastion provisioning, the role needs EC2 permissions for network inspection, `RunInstances`, and tag-on-create. The `CreateTags` permission used during `RunInstances` must use request-tag conditions, not only resource-tag conditions, because the instance is not yet an already-tagged resource.

`RunInstances` authorizes the final EC2 instance plus dependent resources such as the AMI, subnet, security group, network interface, and EBS volume. Keep required-tag conditions on the `instance/*` resource, and allow `RunInstances` separately for the configured dependent resources.

Minimum `RunInstances` statements:

```json
[
  {
    "Sid": "RunInstancesOnlyWithRequiredBatchBastionTags",
    "Effect": "Allow",
    "Action": "ec2:RunInstances",
    "Resource": "arn:aws:ec2:<AWS_REGION>:<AWS_ACCOUNT_ID>:instance/*",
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
      "arn:aws:ec2:<AWS_REGION>:<AWS_ACCOUNT_ID>:subnet/*",
      "arn:aws:ec2:<AWS_REGION>:<AWS_ACCOUNT_ID>:security-group/*",
      "arn:aws:ec2:<AWS_REGION>:<AWS_ACCOUNT_ID>:network-interface/*",
      "arn:aws:ec2:<AWS_REGION>:<AWS_ACCOUNT_ID>:volume/*"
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
  "Resource": "arn:aws:ec2:<AWS_REGION>:<AWS_ACCOUNT_ID>:instance/*",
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

## Common Errors
- `InvalidIdentityToken` / `Incorrect token audience`: the AWS IAM OIDC provider audience list does not include the token `aud` value. Confirm the provider audience list includes the backend `requested_audience` shown in the provisioning error.
- `AccessDenied` from STS with matching `sub`: trust policy audience conditions may not match Google's AWS claim mapping. Set `accounts.google.com:aud` to token `azp` and `accounts.google.com:oaud` to token `aud`.
- `AccessDenied` from STS: trust policy `sub` does not include the GCP service account unique ID used by the backend runtime.
- `AccessDenied` from AWS service: the attached policy does not allow the requested resource/action.
- `UnauthorizedOperation` on `ec2:CreateTags` during `RunInstances`: add the tag-on-create `ec2:CreateTags` statement shown above.
