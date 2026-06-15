# Batch UI Changes for SSH and Direct Modes

This document is for the frontend implementation of batch source connectivity mode selection.

The standard UI change is intentionally narrow:
- add `connection_mode`

Do not expose bastion identifiers, bastion pickers, or custom SSH host fields in the source connection form.

## Form Changes

### New field on the source connection form
- `connection_mode`

### Defaults
- Default `connection_mode` to `ssh_tunnel`.
- `direct` is allowed, but should be shown as an exception path rather than the primary path.

### UI rules
- When `connection_mode=ssh_tunnel`, do not ask the user to pick or create a bastion explicitly.
- When `connection_mode=ssh_tunnel`, the backend will create or reuse one managed bastion per DB within the environment.
- When `connection_mode=direct`, no bastion is used.

## Bastion Management Behavior

For the standard user flow:
- users do not see `jump_bastion_id`
- users do not see jump-host infrastructure details
- users do not manually create a bastion from the source connection form

Backend behavior for `ssh_tunnel`:
- derive a stable managed bastion name from the source DB name
- create the bastion catalog row if one does not exist yet
- reuse the existing bastion if that DB already has one in the same environment
- provision the EC2 instance if it has not already been provisioned
- attach the resulting bastion to the saved batch connection

This means one DB maps to one bastion host per environment.

## APIs Required by the Connection Form

### 1. Validate the unsaved connection form

`POST /api/v1/validate/source/db`

When `connection_mode=ssh_tunnel`, send:
- `connection_mode`

The backend handles managed bastion creation or reuse automatically.

Example request for SSH mode:

```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "username": "pipeline_user",
  "secret_ref": "rds-prod-password",
  "connection_mode": "ssh_tunnel"
}
```

Example request for direct mode:

```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "username": "pipeline_user",
  "secret_ref": "rds-prod-password",
  "connection_mode": "direct"
}
```

Validation UX expectations:
- show SSH/bastion failures separately from DB auth failures
- do not ask the user for bastion selection when the failure is in bastion provisioning or bastion reachability

### 2. Save the batch connection

`POST /api/v1/batch/connections`

Example request for SSH mode:

```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "name": "prod-orders-rds",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "username": "pipeline_user",
  "secret_ref": "projects/my-project/secrets/rds-creds/versions/latest",
  "connection_mode": "ssh_tunnel"
}
```

Example request for direct mode:

```json
{
  "env_id": "a1b2c3d4-0000-0000-0000-000000000001",
  "name": "prod-orders-rds",
  "db_type": "postgres",
  "jdbc_url": "jdbc:postgresql://orders.internal:5432/orders_db",
  "username": "pipeline_user",
  "secret_ref": "projects/my-project/secrets/rds-creds/versions/latest",
  "connection_mode": "direct"
}
```

### 3. Revalidate an existing saved connection

`POST /api/v1/batch/connections/{connection_id}/validate`

The UI does not need bastion inputs for this endpoint. The backend uses the saved connection mode and managed bastion metadata.

## Advanced / Operational Bastion APIs

These APIs still exist for support and operational workflows, but they are not part of the normal end-user source-connection flow:
- `POST /api/v1/batch/jump-hosts`
- `GET /api/v1/batch/jump-hosts`
- `GET /api/v1/batch/jump-hosts/{jump_host_id}`
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/validate`
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/repair`
- `POST /api/v1/batch/jump-hosts/{jump_host_id}/provision`

The frontend does not need to surface these in the standard batch connection wizard.

## Help Links

- Connection modes: [batch-connection-modes.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-connection-modes.md)
- Jump host setup: [batch-jump-host-setup.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/ui-guides/batch-jump-host-setup.md)
