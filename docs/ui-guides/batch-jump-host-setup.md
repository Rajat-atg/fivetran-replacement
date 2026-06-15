# Batch Jump Host Setup

This guide is for creating a jump host used by batch source connections in `ssh_tunnel` mode.

For the full admin runbook, use:
- [Batch Bastion Admin Guide](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-bastion-admin-guide.md)

For RDS connectivity and tunnel validation, use:
- [Batch Bastion RDS Connectivity Runbook](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-bastion-rds-connectivity-runbook.md)

In the standard product flow, users do not select a bastion explicitly. They select `ssh_tunnel`, and the backend creates or reuses one managed bastion per DB per environment.

## Admin Provisioning API
- We already have an admin-side provisioning API: `POST /api/v1/batch/jump-hosts/{jump_host_id}/provision`.
- `POST /api/v1/batch/jump-hosts` creates or updates the catalog record only.
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/provision` is the step that creates the EC2 instance in AWS.

## Managed Bastion Defaults Required By The Backend

For backend-managed `ssh_tunnel` mode, the platform must provide bastion provisioning defaults server-side. The backend resolves these from environment runtime config first, then platform config, then environment variables.

Required:
- `batch_jump_host_network_region`
- `batch_jump_host_subnet_id`
- `batch_jump_host_security_group_id`
- `batch_jump_host_control_plane_role_arn` or shared `batch-rds-aws-oidc-role-arn`

Optional:
- `batch_jump_host_network_provider` default `aws`
- `batch_jump_host_network_account_id`
- `batch_jump_host_username` default `ec2-user`
- `batch_jump_host_instance_type` default `t3.small`
- `batch_jump_host_vpc_id`

## Instance Naming Standard
- EC2 instance `Name` tag format: `extfr-batch-bastion-<env>-<logical-name>`
- `<env>` must be one of `dev`, `stage`, or `prod`
- `<logical-name>` is derived by the backend from the source DB name for managed bastions
- Example: `extfr-batch-bastion-prod-orders-access`

## Required EC2 Tags
- `Name=extfr-batch-bastion-<env>-<logical-name>`
- `ManagedBy=ext-fr-event-streaming`
- `ResourceType=batch-bastion`
- `Env=<dev|stage|prod>`
- `EnvId=<control-plane env UUID>`
- `JumpHostId=<batch_jump_host.jump_host_id>`
- `LogicalName=<backend-derived logical name>`

These tags are intended to make the instance easy to identify operationally and to support IAM restrictions that only allow the control-plane role to manage EC2 instances created for the batch bastion service.

## Recommended Starting Size
- `t3.small` for low or moderate validation and extraction concurrency
- `t3.medium` for heavier sustained extraction concurrency
- Do not use `t3.micro` for production batch access

## Network Expectations
- Place the jump host in a subnet with a working route to an Internet Gateway when inbound SSH is required.
- Allow `22/tcp` only from approved platform egress addresses.
- Allow outbound access from the jump host to the source DB host and port.
- Keep DB security groups restricted to the jump host or its security group.

## Authentication
- Use PEM private-key authentication.
- Store the private key in Secret Manager and reference it from the jump host record or batch connection.
- Do not store private keys directly in `batch_connection`.

## AWS OIDC Role Profiles

### Read-only validation role
- `ec2:DescribeInstances`
- `ec2:DescribeSubnets`
- `ec2:DescribeRouteTables`
- `ec2:DescribeSecurityGroups`
- `ec2:DescribeInternetGateways`
- `ec2:DescribeVpcs`
- `ec2:DescribeNetworkAcls`
- `rds:DescribeDBInstances`

### Optional repair or provision role
- Everything in the read-only role plus
- `ec2:RunInstances`
- `ec2:StartInstances`
- `ec2:StopInstances`
- `ec2:CreateSecurityGroup`
- `ec2:AuthorizeSecurityGroupIngress`
- `ec2:AuthorizeSecurityGroupEgress`
- `ec2:RevokeSecurityGroupIngress`
- `ec2:RevokeSecurityGroupEgress`
- `ec2:CreateRoute`
- `ec2:ReplaceRoute`
- `ec2:CreateTags`
- `ec2:AssociateRouteTable`
- `ec2:CreateSubnet`
- `ec2:CreateInternetGateway`
- `ec2:AttachInternetGateway`

### Example policy shape for the repair/provision role

What this policy is trying to achieve:
- allow the control plane to inspect AWS networking broadly enough to validate reachability
- allow it to create new EC2 bastion instances only when the request includes the required batch-bastion tags
- allow it to manage only EC2 instances that already carry those batch-bastion tags
- avoid granting broad mutating access to unrelated EC2 instances in the account

Example:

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

## Which GCP Service Account Assumes These Roles
- The AWS OIDC trust policy for these roles should trust the control-plane backend runtime service account.
- Use the backend service account numeric `uniqueId` in the AWS trust policy `accounts.google.com:sub` condition.
- For Google-issued tokens with `azp`, AWS maps `accounts.google.com:aud` to token `azp` and `accounts.google.com:oaud` to token `aud`.
- For batch RDS bastion provisioning, set `accounts.google.com:aud` to the backend service account numeric `uniqueId` and `accounts.google.com:oaud` to `ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>` unless you configured a custom batch RDS OIDC audience.
- The read-only validation role and the optional repair/provision role are both intended to be assumed by that same backend service account.
- If you use separate AWS roles for validation vs repair/provision, both roles should trust the same backend service account unless you have explicitly split those actions across different runtimes.

## Why `RunInstances` is split across two statements
- `ec2:RunInstances` authorizes more than the final EC2 instance. AWS also authorizes the AMI, subnet, security group, network interface, and EBS volume resources used by the launch.
- `aws:RequestTag/*` conditions apply to the new instance tag request, not to those dependent resources.
- Keep the required-tag condition on the `instance/*` resource, and allow `RunInstances` separately for the configured dependent EC2 resources.

## What Batch Runtime Service Accounts Need
- The batch Dataflow worker service account and the small extractor service account do not assume these AWS roles for normal `ssh_tunnel` extraction.
- At runtime they use the resolved jump host DNS/IP, SSH username, and SSH private key from Secret Manager to open the tunnel directly.
- Those runtime service accounts therefore need Secret Manager access to the SSH private key and DB credential secrets, plus network reachability to the jump host on `22/tcp`.
- They only need to assume AWS roles if you deliberately add AWS API calls into those runtimes in the future.

## Validation Checklist
- Bastion DNS or IP resolves.
- SSH user and private key are valid.
- The bastion can reach the source DB host and port.
- Any default route to the Internet Gateway is active, not `blackhole`.

## Troubleshooting
- SSH timeout: check bastion SG, subnet route table, NACLs, and IGW route state.
- Tunnel opens but DB connect fails: check DB SG rules and the target host override.
- Validation succeeds locally but fails in production: verify the runtime can access the same Secret Manager secret and assume the AWS OIDC role.
