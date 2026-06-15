# Super Admin Capabilities

This document defines the minimum super-admin surface needed for platform-managed streaming and batch runtimes.

## Purpose

Super-admin controls are for values that are shared across pipelines, deployment environments, or cloud accounts and should not be entered repeatedly by standard pipeline users.

## Recommended Super Admin Capabilities

- Manage `platform_config` keys that represent deployment outputs or shared runtime defaults.
- Set shared AWS federation settings for streaming and batch sources, especially:
  - `streaming-sqs-aws-oidc-role-arn`
  - `batch-rds-aws-oidc-role-arn`
  - any future account-level AWS federation metadata
- Set shared GCP runtime defaults for streaming and batch execution, such as:
  - Dataflow template paths
  - staging bucket references
  - shared service account emails
  - API base URLs
- Manage environment-scoped runtime defaults in `control_plane_runtime_config` where the value is not pipeline-specific.
- View deployment-owned resources and runtime metadata for all environments.
- Override advanced operational defaults that are unsafe or too low-level for normal users.

## Streaming-Specific Ownership

Super admins should own values that are created outside the normal pipeline wizard or are reused by many pipelines:

- shared AWS OIDC role ARNs by source type
- streaming Dataflow Flex Template GCS path
- shared Dataflow worker service account
- shared Cloud Function runtime metering defaults when exposed through deployment config

## Resolution Rules

For streaming AWS auth, runtime resolution should follow this order:

1. `streaming_connectors.config`
2. `platform_config`
3. environment variables

Applied today:

- `aws_oidc_role_arn`: connector config -> `platform_config.streaming-sqs-aws-oidc-role-arn` -> legacy `platform_config.aws_oidc_role_arn` -> env var
- `auth_method`: connector config -> env var

## Non-Goals

Standard pipeline users should not directly manage:

- shared service accounts
- shared OIDC trust configuration
- deployment output URLs
- shared Dataflow template locations
- low-level Cloud Function cost-metering constants
