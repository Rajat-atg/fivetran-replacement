# Batch Connection Modes

The batch source UI supports two connectivity modes.

## `ssh_tunnel` — default
- Use when the source database is private.
- The backend, small extractor, and Dataflow workers connect to the source DB through a jump host.
- The standard UI does not ask the user to select a bastion.
- The backend creates or reuses one managed bastion per DB per environment.
- Validation checks bastion reachability, SSH authentication, and DB connectivity through the tunnel.

## `direct` — exception only
- Use only when the source DB is intentionally reachable from the platform runtime.
- Validation tests direct DB connectivity from the runtime without a jump host.
- This is simpler but should be used only for approved public or privately routed endpoints.

## Managed Bastion Rules
- For `ssh_tunnel`, the backend derives a stable bastion identity from the source DB name.
- If a managed bastion already exists for that DB in the environment, it is reused.
- If not, the backend creates and provisions it automatically.
- This gives one DB one bastion host per environment.

## Runtime Behavior
- Backend validation opens one tunnel per request.
- The small extractor opens one tunnel per invocation.
- Dataflow opens and reuses one tunnel per worker process.
