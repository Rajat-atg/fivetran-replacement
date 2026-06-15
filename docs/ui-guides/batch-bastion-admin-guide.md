# Batch Bastion Admin Guide

This guide is for administrators who need to create, bootstrap, validate, provision, or troubleshoot bastion hosts used by batch source connections in `ssh_tunnel` mode.

Use this guide for:
- initial shared bastion network setup for an environment
- creating ad hoc bastion catalog entries from the admin UI or API
- understanding which AWS role is required and what it is used for
- choosing safe SSH ingress rules
- validating that Cloud Run, Cloud Functions, or Cloud Composer can actually reach the bastion

For step-by-step RDS connectivity checks, use:
- [Batch Bastion RDS Connectivity Runbook](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-bastion-rds-connectivity-runbook.md)

## What the system does

The product uses two separate concepts:

1. Shared bastion network defaults
- one shared subnet
- one shared bastion security group
- optional shared VPC ID and region
- stored as `batch_jump_host_*` defaults

2. Per-DB managed bastion instances
- one bastion record and EC2 instance per DB target per environment
- created or reused automatically by the backend for managed `ssh_tunnel` connections

The shared network defaults should normally be created once per environment and then reused by all managed bastions in that environment.

## Recommended admin process

1. Bootstrap the shared bastion network defaults
- Run bootstrap shell option `13` in `scripts/bootstrap_streaming_control_plane.sh`
- This creates or reuses:
  - bastion subnet
  - bastion security group
- It validates subnet IP capacity and writes the resolved defaults into:
  - `terraform.control-plane.auto.tfvars`
  - the control-plane manifest

2. Let the product create managed bastions automatically
- When a user validates or saves a batch source connection with `connection_mode=ssh_tunnel`
- The backend creates or reuses a managed bastion for that DB

3. Use admin APIs or admin UI only for exceptions
- create a custom jump-host catalog row
- provision a specific EC2 bastion manually
- repair networking
- validate an existing bastion

## Bootstrap shell option

Use:
- `scripts/bootstrap_streaming_control_plane.sh`
- menu option `13) Create / update shared managed bastion network defaults`

This option:
- prompts for AWS bastion network settings
- creates or reuses the shared subnet and security group
- validates that the subnet has enough free IPs
- updates the manifest and tfvars

## Required shared defaults

Required for managed bastion provisioning:
- `batch_jump_host_network_region`
- `batch_jump_host_subnet_id`
- `batch_jump_host_security_group_id`
- `batch_jump_host_control_plane_role_arn` or shared `batch-rds-aws-oidc-role-arn`

Optional:
- `batch_jump_host_vpc_id`
- `batch_jump_host_network_provider`
- `batch_jump_host_network_account_id`
- `batch_jump_host_username`
- `batch_jump_host_instance_type`
- `batch_jump_host_subnet_cidr`
- `batch_jump_host_subnet_name`
- `batch_jump_host_security_group_name`
- `batch_jump_host_allowed_ssh_cidrs`

	## AWS role requirement

Important:
- The bastion EC2 instance does not need an instance profile role for this product flow.
- The AWS role ARN used here is for the bootstrap/backend process to call AWS APIs such as:
  - `DescribeInstances`
  - `RunInstances`
  - `CreateSubnet`
  - `CreateSecurityGroup`
  - `CreateRoute`

Role resolution order for bastion bootstrap:
1. `batch_jump_host_control_plane_role_arn`
2. shared `batch-rds-aws-oidc-role-arn`
3. legacy shared `aws_oidc_role_arn`
4. `BATCH_RDS_AWS_OIDC_ROLE_ARN`
5. legacy `AWS_OIDC_ROLE_ARN`
6. `batch-rds-aws-oidc-role-arn` from manifest `platform_config`
7. legacy `aws_oidc_role_arn` from manifest `platform_config`

	If a bastion-specific role is not required, reusing shared `batch-rds-aws-oidc-role-arn` is acceptable as long as it has the needed EC2 permissions.

	The role trust policy should follow the Google OIDC mapping used by AWS:
	- `accounts.google.com:sub` = control-plane API/orchestrator service account numeric unique ID
	- `accounts.google.com:aud` = token `azp`, which is normally the same service account numeric unique ID
	- `accounts.google.com:oaud` = token `aud`, which defaults to `ext-fr-event-streaming:batch-rds:<GCP_PROJECT_ID>` for batch RDS bastion provisioning

	The AWS IAM OIDC provider `accounts.google.com` audience/client ID list must include the batch RDS OIDC audience and the control-plane service account unique ID.

## SSH ingress rule: what to use

Field:
- `Allowed SSH CIDRs for bastion SG`

This controls who can reach the bastion on:
- protocol `TCP`
- port `22`

### For dev or temporary testing

You may use:
- `0.0.0.0/0`

This matches the current behavior in:
- [setup_rds_source.sh](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/scripts/setup_rds_source.sh)

This is acceptable only for temporary dev/test usage.

### For the correct long-term setup

Do not leave SSH open to the entire internet.

Instead, allow only the stable egress IPs of the runtime that actually opens the SSH tunnel:
- Cloud Run via static Cloud NAT IPs
- Cloud Functions via static Cloud NAT IPs
- Cloud Composer via static Cloud NAT IPs
- approved admin workstation or VPN CIDRs

Examples:
- single admin workstation:
  - `49.37.122.18/32`
- two NAT egress IPs:
  - `34.120.11.22/32,34.120.11.23/32`

## Network design expectations

The bastion subnet should:
- be in the target AWS VPC
- have a valid route to an Internet Gateway when inbound SSH is required
- have enough free IPs for current and future bastion instances

The bastion security group should:
- allow inbound `22/tcp` only from approved CIDRs
- allow outbound access to the source DB host and port

The database security group should:
- allow inbound DB traffic only from the bastion security group or bastion private IP scope
- not expose the DB to the internet
- for Postgres RDS, include inbound `5432/tcp` from the actual bastion security group attached to the EC2 instance

## Instance naming and tags

Managed bastion instance name format:
- `extfr-batch-bastion-<env>-<logical-name>`

	Required tags:
- `Name`
- `ManagedBy=ext-fr-event-streaming`
- `ResourceType=batch-bastion`
- `Env`
- `EnvId`
- `JumpHostId`
	- `LogicalName`

	During `RunInstances`, these tags are sent in `TagSpecifications`. IAM permissions for `ec2:CreateTags` during instance creation must therefore use `aws:RequestTag/*` plus `ec2:CreateAction=RunInstances`; `ec2:ResourceTag/*` works only after the instance already exists.

## Admin APIs

Admin-side bastion APIs:
- `POST /api/v1/batch/jump-hosts`
- `GET /api/v1/batch/jump-hosts`
- `GET /api/v1/batch/jump-hosts/options`
- `GET /api/v1/batch/jump-hosts/{jump_host_id}`
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/validate`
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/repair`
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/provision`

Runtime managed flow:
- `POST /api/v1/batch/jump-hosts/ensure-managed`

Bootstrap/admin-only shared-network helper:
- `POST /api/v1/batch/jump-hosts/bootstrap-managed-network`

Recommended usage:
- Prefer shell bootstrap option `13` for shared subnet/SG creation
- Prefer runtime managed flow for normal per-DB bastion creation
- Use explicit admin APIs only for support or exception workflows

## When admins should create a bastion manually

Use manual admin creation when:
- a team needs a shared named bastion outside the standard per-DB managed flow
- a support engineer needs to repair or reprovision a specific jump host
- you want to pin a connection to a specific bastion for an operational reason

Do not use manual creation when:
- the normal managed `ssh_tunnel` flow is sufficient
- you only need a standard per-DB managed bastion

## Validation checklist

Before marking a bastion ready:
- subnet exists in the expected VPC
- subnet has a public route if inbound SSH is required
- subnet still has enough available IP addresses
- security group allows only approved SSH CIDRs
- bastion instance is reachable on `22/tcp`
- bastion and RDS are in the same VPC, or have explicit peering/Transit Gateway routing
- SSH user and private key are correct
- bastion resolves the RDS endpoint to the expected private IP
- bastion can reach the DB host and DB port
- DB security group allows traffic from the bastion path

## Troubleshooting

### `Missing managed bastion configuration for ssh_tunnel mode`

Meaning:
- shared `batch_jump_host_*` defaults are missing

Fix:
- run bootstrap option `13`
- or set the required defaults in manifest/platform config

### SSH timeout

Check:
- bastion SG ingress
- subnet route table
- NACLs
- Internet Gateway route
- whether the source runtime egress IP is actually allowlisted

### Bastion provisions but DB validation fails

Check:
- DB security group rules
- target DB host and port
- `tunnel_target_host_override` if used

If the API error mentions `127.0.0.1:<port>`, that address is the local end of the SSH tunnel inside the backend runtime. It is expected. A timeout there usually means the tunnel opened but the DB connection through the bastion did not complete.

If a local SSH tunnel prints:

```text
channel <n>: open failed: connect failed: Connection timed out
```

then the laptop reached the bastion, but the bastion could not reach the DB endpoint and port. Confirm the RDS security group allows inbound DB traffic from the actual bastion security group.

### Works locally but not from runtime

Usually means:
- runtime egress IPs are different from your laptop IP
- bastion SG only allows your workstation, not Cloud Run/Functions/Composer egress

Fix:
- move runtime egress through static Cloud NAT IPs
- allowlist those NAT IPs in the bastion SG

## Admin defaults for now

Temporary testing default:
- `Allowed SSH CIDRs for bastion SG = 0.0.0.0/0`

Production recommendation:
- replace `0.0.0.0/0` with static NAT egress IPs or approved admin/VPN CIDRs as soon as possible

## Related docs

- [Batch Jump Host Setup](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-jump-host-setup.md)
- [Batch Bastion RDS Connectivity Runbook](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-bastion-rds-connectivity-runbook.md)
- [API Reference](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/api-reference.md)
- [UI Flow Draft](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-flow-draft.md)
