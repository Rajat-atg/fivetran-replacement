# Repository Session Context

Read this file at the start of every new coding session. It is the fast path to
the repository's architecture, sources of truth, and safe development workflow.

## Session Start Checklist

Before changing code:

1. Run `pwd`, `git branch --show-current`, and `git status --short`.
2. Preserve all existing uncommitted changes. Never reset, replace, or reformat
   unrelated user work.
3. Read the files directly involved in the request and their nearby tests.
4. Search with `rg` before assuming where behavior is implemented.
5. Check the relevant current documentation, but verify it against code. Some
   older docs still contain obsolete `extraction/src/...` paths; live code is
   under root-level `ui/`, `streaming/`, `batch/`, and `terraform/`.
6. Identify generated files, deployment state, credentials, and local runtime
   state before editing. Prefer changing the source that produces them.

## Project Purpose

This repository is a metadata-driven ingestion platform that replaces managed
connectors with:

- a React/Vite and FastAPI control plane;
- PostgreSQL control-plane and data-plane metadata;
- AWS SQS to GCP streaming ingestion through Cloud Functions and Dataflow;
- RDBMS, Google Sheets, and Google Drive batch ingestion through
  connector-specific generated Composer DAGs, regional extractors, and
  Dataflow where applicable;
- shared data quality, alerting, deployment history, RBAC, and telemetry;
- Terraform-managed GCP infrastructure.

## Current Repository Map

| Area | Primary locations |
|---|---|
| FastAPI backend | `ui/backend/app/`, tests in `ui/backend/tests/` |
| React frontend | `ui/frontend/src/`, entry/build files in `ui/frontend/` |
| Database schema | `db/schema/control_plane_data_plane.sql` |
| Schema teardown | `db/schema/drop_all_tables.sql` |
| Streaming runtime | `streaming/src/`, `streaming/dataflow/` |
| Batch runtime | `batch/src/`, `batch/dataflow/`, `batch/utilities/` |
| Shared batch schema evolution | `batch/schema_evolution.py` |
| DAG generator | `batch/dag_generator/generate_dags.py` |
| Generated DAGs | `batch/dags/generated/` |
| Infrastructure | root `terraform/` |
| Operator bootstrap | `scripts/bootstrap_streaming_control_plane.sh` |
| API/integration flows | `tests/api/` and root `Makefile` |
| Alerting | `alerting/` |
| Architecture/runbooks | `docs/` |

Useful entry points:

- `ui/backend/app/main.py`: API routes and high-level orchestration.
- `ui/backend/app/models.py`: request and response contracts.
- `ui/backend/app/services/inserts.py`: control-plane metadata writes.
- `ui/backend/app/services/terraform_manager.py`: Terraform execution.
- `ui/backend/app/services/schema_manager.py`: applies the root DB schema.
- `batch/configs/application_properties.json`: legacy batch runtime config.
- `docs/batch-connector-api-overhaul-dag-generation-and-schema-evolution.md`:
  implementation record and current boundary for the batch overhaul.
- `terraform/variables.tf`: infrastructure input contract.

## Architecture Invariants

- Keep metadata connector-agnostic. Connector-specific values belong in JSON
  configuration or credential references rather than new source-specific
  columns.
- Streaming processes an event once, applies identity/deduplication and DQ once,
  then fans out to destinations.
- In Dataflow mode, relay functions publish to internal Pub/Sub; Dataflow owns
  destination delivery and per-destination idempotency.
- `streaming_destination_delivery_log` is the per-destination idempotency
  record. Do not replace it with a single event-level sent flag.
- `batch_connectors` owns reusable, connector-agnostic source identity.
  Connector-specific reusable settings belong in `batch_rdbms_connector`,
  `batch_google_sheets_connector`, or `batch_google_drive_connector`.
- `batch_connection` is a pipeline-owned source-to-destination binding. It
  references `batch_connector_id`; do not put reusable RDBMS credentials or
  other connector identity back on this table.
- `batch_job.job_id = pipelines.pipeline_id`. A job remains pipeline-owned and
  is not the shared Airflow grouping record.
- `batch_dag_group` owns shared Airflow execution identity.
  `batch_dag_group_member` links pipeline-owned table configs/jobs to it.
- The exact DAG grouping key is `(env_id, destination_region, connector_type,
  source_database_if_rdbms, schedule, load_type)`. Do not add connector name or
  pipeline ID. RDBMS grouping requires the source database parsed from JDBC.
- `batch_destination.target_region` owns the batch execution region for
  Dataflow and regional Cloud Functions. `batch_job.dataflow_region` is only a
  compatibility mirror; new API/UI flows must not select it independently.
- RDBMS, Google Sheets, and Google Drive are executable batch connectors. AWS
  S3 and webhook landing are metadata-only and must not generate DAGs.
- Schema-evolution policy is stored in
  `batch_connection.mapping_config.schema_evolution_mode`. Defaults are RDBMS
  `FIXED`, Sheets `AUTO_COLUMNS_ONLY`, and Drive
  `AUTO_OBJECTS_AND_COLUMNS`. Sheets must reject
  `AUTO_OBJECTS_AND_COLUMNS`.
- Schema drift is non-destructive: never automatically remove target columns,
  change configured target types, or delete removed-object configuration.
- Use `batch/schema_evolution.py` as the single source for normalization,
  policy validation, collision detection, decision matrices, and drift
  summaries. API, DAG, Workspace runtime, and tests must import it rather than
  maintain local variants.
- Regional runtime URLs are environment-scoped
  `control_plane_runtime_config` entries:
  `small_extractor_cf_url.<region>` and
  `workspace_extractor_url.<region>`.
- Managed RDBMS bastion reuse is keyed by connector ID, not hostname.
- Terraform uses separate `control-plane` and `pipeline` workspaces. Confirm the
  intended workspace and deploy flags before changing deployment behavior.

## Batch DAG Execution

Generated DAGs reconcile shared groups and dispatch connector-specific object
chains. The intended common topology is:

```text
discover source inventory
  -> build decision matrix
  -> apply evolution policy
  -> emit aggregated schema-drift alert
  -> process objects
  -> reconcile DAG-group membership
```

The per-object chain is target lock, target/staging schema sync, connector
extraction to staging, FULL_LOAD/SCD1/SCD2 target operation, DQ, lock release,
and telemetry. RDBMS retains managed-bastion and small-extractor/Dataflow
routing. Sheets processes only the configured tab. Drive processes one
file/worksheet work item at a time.

Current implementation boundary: connector grouping, persistence, dispatch,
policy primitives, audit storage, and the per-object chain exist. Generated
DAGs do not yet implement live discovery/policy tasks, dynamic mapping of newly
discovered objects, or same-run FULL_LOAD bootstrap. Do not describe automatic
same-run RDBMS-table or Drive-object onboarding as production-ready until that
remaining work and its tests are complete.

Schema drift is recorded in `batch_source_change_audit`. Aggregated
`schema_drift` alerts are best-effort and do not fail ingestion.

## Regional Batch Runtime

- Terraform inputs are `batch_runtime_regions`,
  `batch_runtime_vpc_connector_ids`, and `deploy_workspace_extractor`.
- `var.location` is included as the primary runtime region. Every additional
  region needs a region-local Serverless VPC Access connector.
- The bootstrap script prompts for and preserves these values, deploys regional
  runtimes, and writes URL-map outputs into manifests and
  `control_plane_runtime_config`.
- DAG generation must fail clearly if a Workspace DAG group has no runtime URL
  registered for its destination region.

## Sources of Truth and Generated State

- The canonical SQL schema is `db/schema/control_plane_data_plane.sql`. Do not
  use old references to `ui/backend/schema/`.
- When schema objects change, also assess `db/schema/drop_all_tables.sql`, seed
  SQL, backend models/inserts, DAG queries, and tests.
- `batch/dags/generated/*.py` and its copied `dag_util.py` are generated output.
  Change the generator or `batch/utilities/dag_util.py`, then regenerate when
  the task requires updated artifacts. Do not hand-edit generated DAGs.
- `streaming/export/*.zip`, frontend `dist/`, `__pycache__`, Terraform state,
  and `.terraform/` are generated or local artifacts. Do not edit or commit
  them unless the task explicitly requires rebuilding or state work.
- `ui/backend/app/state/control_plane_manifests/*.json` is backend-managed local
  deployment state. Treat it as runtime data, not a general configuration
  source; only edit it for an explicit state-repair or manifest task.
- Terraform `.tfvars`, `.env` files, state files, service-account keys, and
  `encryption_key.txt` may contain secrets. Never quote their values in chat,
  docs, tests, or commits.

## Development Commands

Run the narrowest checks that cover the change, then broaden when shared
contracts or orchestration are affected.

Backend:

```bash
python3 -m pytest ui/backend/tests -q
python3 -m py_compile ui/backend/app/main.py ui/backend/app/models.py
```

Focused streaming metadata/backend checks:

```bash
python3 -m pytest \
  ui/backend/tests/test_models.py \
  ui/backend/tests/test_streaming_contract_inserts.py \
  ui/backend/tests/test_shared_streaming_tfvars.py -q
```

Batch:

```bash
PYTHONPATH=. python3 -m pytest \
  batch/tests/test_scripts \
  batch/tests/test_schema_evolution.py -q
python3 batch/dag_generator/generate_dags.py --dry-run
```

Frontend:

```bash
cd ui/frontend
npm run lint
npm run build
```

Terraform and shell:

```bash
terraform -chdir=terraform fmt -check -recursive
terraform -chdir=terraform validate
bash -n scripts/bootstrap_streaming_control_plane.sh
```

Repository integration entry points:

```bash
make help
make api-test ARGS="..."
make batch-dags-generate ARGS="..."
make full-pipeline-flow ARGS="..."
```

The `make` integration flows can open tunnels and access live cloud resources.
Inspect their scripts and configuration before running them.

## Documentation Guide

Start with:

- `docs/architecture-overview-v2.md` for intended platform behavior. It also
  marks proposed APIs that may not be implemented.
- `docs/streaming-pipeline-architecture-v2.md`
- `docs/batch-pipeline-architecture-v2.md`
- `docs/batch-connector-api-overhaul-dag-generation-and-schema-evolution.md`
- `docs/api-reference.md`
- `docs/local-dev-setup.md`
- `docs/bootstrap-streaming-control-plane.md`
- `ui/backend/TESTING.md`
- `batch/dag_generator/README.md`

Documentation can describe planned behavior or stale paths. Confirm routes in
`ui/backend/app/main.py`, models in `ui/backend/app/models.py`, schema in
`db/schema/control_plane_data_plane.sql`, and deployment resources in
`terraform/` before implementing against a document.

## Change Discipline

- Keep changes scoped to the requested behavior and existing project patterns.
- Add or update focused tests for behavior changes and regressions.
- Do not add secrets or realistic credentials to fixtures and examples.
- Avoid lazy imports unless resolving a real cycle or optional dependency.
- Do not silently change API, metadata, or Terraform contracts; trace consumers
  across backend, frontend, SQL, runtime code, and tests.
- Report checks actually run and any checks skipped due to dependencies, cloud
  access, credentials, or runtime cost.
