# Batch Connector API, DAG Generation, and Schema Evolution Overhaul

## Purpose

This document explains the batch connector and API overhaul implemented across
the database schema, FastAPI backend, batch runtimes, React frontend, Terraform,
tests, and architecture documentation.

It answers four questions for every area:

- **Why** the change was required.
- **What** behavior or contract changed.
- **How** the new implementation works.
- **Where** the implementation lives.

The central architectural change is:

```text
Before:
batch_connection = reusable source credentials + source settings
                 + selected destination + pipeline usage

After:
batch_connectors          = reusable source identity
source subtype table      = reusable source-specific settings
batch_connection          = one pipeline's source-to-destination binding
batch_table_config        = one pipeline's source-object-to-target mapping
batch_connection_runtime  = compatibility/runtime projection of the above
```

This separates configuration that can be reused from configuration that belongs
to one pipeline.

## Current Execution Model

This section is authoritative for the DAG-generation and schema-evolution
extension. Earlier sections remain as implementation history.

### Ownership and grouping

- `pipelines` owns lifecycle and identity.
- `batch_job.job_id = pipelines.pipeline_id`; it owns one pipeline's batch
  defaults and does not represent a shared Airflow DAG.
- `batch_connection` owns one pipeline's connector-to-destination binding.
- `batch_table_config` owns one source object mapping for that pipeline.
- `batch_dag_group` owns shared Airflow execution identity.
- `batch_dag_group_member` links each table config and owning job to its current
  execution group.

The exact shared grouping key is:

```text
(env_id, destination_region, connector_type,
 source_database_if_rdbms, schedule, load_type)
```

Connector name and pipeline ID are deliberately absent. Matching table configs
from different pipelines can share a DAG while retaining their original
`job_id`. RDBMS database identity is parsed from the JDBC URL and is mandatory.

### Destination-owned execution region

`batch_destination.target_region` controls Dataflow and regional Cloud Function
placement. New API/UI flows do not accept an independent execution-region
choice. `batch_job.dataflow_region` remains a compatibility mirror populated
from the destination.

Runtime URLs use environment runtime keys:

```text
small_extractor_cf_url.<region>
workspace_extractor_url.<region>
```

Terraform accepts `batch_runtime_regions` and requires
`batch_runtime_vpc_connector_ids` for non-primary regions. Generation rejects a
Workspace group when no destination-region runtime is registered.

### Schema-evolution policy

The policy is stored in `batch_connection.mapping_config`:

| Connector | Default | Supported modes |
|---|---|---|
| RDBMS | `FIXED` | all three |
| Google Sheets | `AUTO_COLUMNS_ONLY` | `FIXED`, `AUTO_COLUMNS_ONLY` |
| Google Drive | `AUTO_OBJECTS_AND_COLUMNS` | all three |

`AUTO_OBJECTS_AND_COLUMNS` is invalid for Sheets because one configured tab is
the source object; unrelated tabs are not auto-onboarded.

`batch/schema_evolution.py` is the shared, dependency-free implementation for:

- column, table, and dataset normalization
- connector default and policy validation
- normalization collision detection
- object/column decision matrices
- warning/critical drift summaries

The backend, Sheets client, Workspace extractor, DAG code, and tests import this
source instead of defining local normalization or policy rules.

Policy outcomes are non-destructive:

| Drift | Broad mode | Columns-only | Fixed |
|---|---|---|---|
| New RDBMS table or Drive file/worksheet | create pipeline-owned FULL_LOAD config | audit and ignore | audit and ignore |
| New column | active and included | active and included | audit and ignore |
| Removed column/object | retain target/config | same | same |
| Type change | retain configured target type | same | same |

Every decision is written to `batch_source_change_audit`. Existing target
columns are never automatically removed or type-altered.

### Generated DAG topology

The target group topology is:

```text
start
  -> discover_source_inventory
  -> build_decision_matrix
  -> apply_evolution_policy
  -> emit_schema_drift_alert
  -> object processing
  -> reconcile_dag_group_membership
  -> end
```

The implemented per-object chain is:

```text
target lock
  -> target/staging schema sync
  -> connector extraction to staging
  -> FULL_LOAD/SCD1/SCD2 target operation
  -> DQ
  -> all-done lock release
  -> routing/resource telemetry
```

RDBMS uses the existing small-extractor or JDBC Dataflow path and managed
bastion lifecycle. Sheets uses its configured-tab extractor. Drive now exposes
`extract_drive_object`, which processes one file/worksheet from
`batch_table_config.source_config` and writes staging rather than loading the
entire folder directly to final targets.

Current implementation boundary: group persistence, connector dispatch, policy
primitives, audit storage, and the complete per-object chain are implemented.
The generated DAG does not yet emit the first four live-discovery/policy tasks,
dynamic task mapping for newly discovered objects, or same-run FULL_LOAD
bootstrap. Until those tasks are implemented and tested, additive columns can
be applied through the shared manual refresh service, but brand-new RDBMS
tables and Drive objects require metadata reconciliation and DAG regeneration
before execution. This branch must not be described as production-ready for
automatic same-run object onboarding.

### Drift alerts

`schema_drift` is a supported `pipeline_alert_config.alert_type`. One pipeline
run can send an aggregated best-effort alert:

- warning for additive or ignored non-destructive drift
- critical for type drift, normalization collisions, removed objects, or
  removed required/key/incremental/partition columns

Alert delivery failures do not fail ingestion.

### Deployment and migration

1. Apply the canonical schema to create `batch_dag_group`,
   `batch_dag_group_member`, and `batch_source_change_audit`.
2. Backfill or resave pipeline bindings so `mapping_config` contains the
   connector default `schema_evolution_mode`.
3. Configure destination regions and region-local VPC connectors.
4. Deploy regional small and Workspace extractor functions.
5. Register Terraform URL-map outputs as environment runtime keys.
6. Regenerate DAGs. Generation reconciles group/member rows deterministically.
7. Compile generated DAGs before Composer deployment.

Executable connectors are RDBMS, Google Sheets, and Google Drive. S3 and
webhook landing remain metadata-only and must not generate DAGs.

---

## 1. Reusable Connector Identity

### Why

The old model treated `batch_connection` as an RDS connection record. It stored
JDBC details, credentials, validation state, bastion settings, and a destination
on the same row. That design made an RDS source difficult to reuse because its
identity was tied to one destination-oriented connection record.

It also did not scale cleanly to Google Sheets, Google Drive, S3, or other batch
sources. Adding source-specific columns to `batch_connection` would have created
a wide table in which most fields were null and ownership was unclear.

### What

`batch_connectors` is now the reusable parent record for every batch source.
It contains only connector-agnostic fields:

- `batch_connector_id`
- `env_id`
- `name`
- `batch_connector_type`
- `credential_ref`
- `validation_status`
- lifecycle and audit fields

Connector-specific configuration moved into one-to-one subtype tables:

- `batch_rdbms_connector`
- `batch_google_sheets_connector`
- `batch_google_drive_connector`

### How

Each subtype row uses `batch_connector_id` as both its primary key and foreign
key to `batch_connectors`. Deleting the parent cascades to its subtype row.

The parent identifies what the source is. The subtype describes how to access
that source. For example:

```text
batch_connectors
  id = C1
  type = rdbms
  name = orders-production
  credential_ref = projects/.../secrets/orders/versions/latest

batch_rdbms_connector
  batch_connector_id = C1
  jdbc_url = jdbc:postgresql://...
  db_type = postgres
  jump_bastion_id = ...
```

The same `C1` connector can be selected by more than one pipeline.

### Where

- Schema definitions:
  `db/schema/control_plane_data_plane.sql`
- API contracts:
  `ui/backend/app/models.py`
- Connector catalog and source creation APIs:
  `ui/backend/app/main.py`
- Seed examples:
  `batch/dag_generator/samples/seed_batch_test_data.sql`

---

## 2. Pipeline-Owned Source-to-Destination Binding

### Why

A reusable source and a reusable destination do not by themselves describe a
pipeline. The platform needs a durable row stating which source and destination
are used by a particular batch pipeline.

The old design placed `destination_id` on the source connection. That implied
that a source had one destination globally and prevented clean source reuse.

### What

`batch_connection` now represents a pipeline binding:

```text
pipeline_id + batch_connector_id + destination_id + mapping_config
```

`pipeline_id` is unique, which enforces the agreed invariant:

> One batch pipeline has exactly one source connector and one destination.

`mapping_config` stores binding-wide options that describe how one pipeline
uses its selected connector and destination. It is intentionally JSON because
these options can vary by source adapter while still belonging to the binding,
not to the reusable connector.

Current examples are:

```json
{
  "use_source_schema_names": true
}
```

and for a Google Drive pipeline:

```json
{
  "use_source_schema_names": false,
  "parent_bq_dataset": "drive_landing"
}
```

The current keys mean:

- `use_source_schema_names`: a pipeline-level preference indicating whether
  source schema names should be used when deriving BigQuery target datasets.
  The frontend currently sends this option during confirmation.
- `parent_bq_dataset`: a Google Drive binding-wide default used by Drive
  discovery and extraction when organizing files beneath a parent BigQuery
  dataset.

`mapping_config` should contain a value only when all of the following are
true:

1. It applies to one pipeline's use of a source and destination.
2. It is not intrinsic to the reusable source.
3. It is broader than one table, sheet, file, or column mapping.

The following values must not be stored in `mapping_config`:

- credentials or secret material,
- JDBC URLs, database types, network, tunnel, or bastion settings,
- spreadsheet IDs or Drive folder IDs,
- individual source schema/table, sheet, range, or file selections,
- target table names, column mappings, load strategies, or incremental fields.

Reusable source values belong in `batch_connectors` and its subtype tables.
Per-source-object extraction and target mappings belong in
`batch_table_config` and `batch_column_config`.

### How

The backend validates that:

1. The pipeline exists and has `pipeline_type='batch'`.
2. The connector exists.
3. The destination exists.
4. All three belong to the same environment.
5. The connector and destination are active.

It then performs an upsert on `pipeline_id`. Rebinding a pipeline updates the
source, destination, and mapping without creating a second active binding.

The batch job session flow uses the same model. Once a `batch_job`/pipeline is
created or reused, it upserts the corresponding `batch_connection` row before
creating table configuration.

### Where

- Binding table and uniqueness:
  `db/schema/control_plane_data_plane.sql`
- Request and response models:
  `BatchPipelineConnectionRequest` and
  `BatchPipelineConnectionResponse` in `ui/backend/app/models.py`
- Binding APIs:
  `PUT`, `GET`, and `DELETE` on
  `/api/v1/batch/pipelines/{pipeline_id}/connection` in
  `ui/backend/app/main.py`
- Job-session binding creation:
  `_upsert_batch_jobs_session` in `ui/backend/app/main.py`
- Confirmation payload:
  `ui/frontend/src/features/batch/pages/BatchConfirmPage.jsx`

---

## 3. Runtime Compatibility View

### Why

The DAG generator, small-table extractor, Google Workspace extractor, jump-host
logic, dashboard, schema refresh, and credential resolver previously read RDBMS
fields directly from `batch_connection`.

After normalization, those fields live across four tables. Rewriting every
runtime query to repeat the same joins would increase duplication and make it
easy for different runtimes to resolve connectors differently.

### What

The schema now defines `batch_connection_runtime`, a view that projects the
normalized model into a runtime-friendly row.

The view contains:

- pipeline binding identifiers
- connector identity and type
- destination identifier
- RDBMS fields when the connector is RDBMS
- spreadsheet or folder identity for Workspace sources
- the shared credential reference
- computed validation state
- selected mapping values

### How

The view joins:

```text
batch_connection
  -> batch_connectors
  -> batch_rdbms_connector
  -> batch_google_sheets_connector
  -> batch_google_drive_connector
```

Subtype joins are left joins because only one subtype applies to a connector.
`is_validated` is derived from
`batch_connectors.validation_status = 'valid'`.

This lets existing runtime code continue asking for fields such as `jdbc_url`,
`secret_ref`, `jump_bastion_id`, `spreadsheet_id`, or `folder_id` from one
relation while the durable schema remains normalized.

### Where

- View definition:
  `db/schema/control_plane_data_plane.sql`
- Runtime consumers:
  - `batch/dag_generator/generate_dags.py`
  - `batch/src/small_extractor/main.py`
  - `batch/src/google_workspace_extractor/main.py`
  - `batch/utilities/dag_util.py`
  - `ui/backend/app/services/batch_jump_hosts.py`
  - several queries in `ui/backend/app/main.py`

---

## 4. Source-Prefixed API Design

### Why

The previous `/batch/connections/...` namespace combined several meanings:

- create a reusable source
- validate an RDS source
- discover RDS tables
- manage Google Sheets
- manage Google Drive
- attach a destination
- trigger a pipeline

That became ambiguous once `batch_connection` stopped meaning “RDS source.”
The API path must make it clear whether an operation is:

- generic connector catalog behavior,
- source-adapter-specific behavior, or
- pipeline behavior.

### What

The new API families are:

```text
Generic connector catalog:
  /api/v1/batch/connector-types
  /api/v1/batch/connectors
  /api/v1/batch/connectors/{batch_connector_id}

RDBMS source behavior:
  /api/v1/batch/sources/rdbms/connectors/...

Google Sheets source behavior:
  /api/v1/batch/sources/google-sheets/...

Google Drive source behavior:
  /api/v1/batch/sources/google-drive/...

Pipeline binding and execution:
  /api/v1/batch/pipelines/{pipeline_id}/connection
  /api/v1/batch/pipelines/{pipeline_id}/trigger
```

`GET /api/v1/batch/connections` remains a generic list of pipeline bindings,
not a list of RDBMS credential records.

### How

Discovery operations use `batch_connector_id`, because table, column, sheet,
file, and ERD discovery concerns the reusable source.

Execution and saved table configuration use `pipeline_id` or `connection_id`,
because they concern a specific source-to-destination binding.

The connector type catalog includes capabilities and an `enabled` flag. This
allows the frontend to render available connector choices from backend
capabilities instead of maintaining a separate hardcoded product list.

### Where

- Route implementations:
  `ui/backend/app/main.py`
- Frontend endpoint constants:
  `ui/frontend/src/utils/constants.js`
- Frontend API wrappers:
  `ui/frontend/src/services/batchApi.js`
- Published route documentation:
  `docs/api-reference.md`

---

## 5. Connector Lifecycle and Validation

### Why

Validation belongs to a reusable source, not to one pipeline binding. If the
same source is reused, its validation state should be reused as well.

Deleting a source that is still referenced by an active pipeline would break
that pipeline, so connector deletion also requires lifecycle protection.

### What

The connector parent has:

- `validation_status`: `not_validated`, `valid`, or `invalid`
- `status`: `active` or `inactive`

Connector deletion is a soft delete. It is rejected with HTTP 409 while an
active `batch_connection` references the connector.

RDBMS validation now updates the parent connector validation state.
Google Sheets creation attempts discovery and records `valid` or `invalid`.
Google Drive creation normalizes the folder ID and records the connector as
valid after input validation.

### How

For RDBMS:

1. Load parent and RDBMS subtype fields.
2. Resolve the credential secret.
3. Resolve managed or custom bastion configuration.
4. Open and validate the database connection.
5. Set `batch_connectors.validation_status='valid'`.
6. Write an audit event against `batch_connectors`.

For connector deletion:

1. Confirm the connector exists.
2. Check for active pipeline bindings.
3. If none exist, mark it inactive and reset validation.
4. Preserve the row for auditability.

### Where

- Validation and delete routes:
  `ui/backend/app/main.py`
- Validation status constraints:
  `db/schema/control_plane_data_plane.sql`
- Validation UI:
  `ui/frontend/src/features/batch/pages/BatchConnectionsPage.jsx`
- Request validation tests:
  `ui/backend/tests/test_models.py`

---

## 6. Source-Specific Configuration

### Why

RDBMS, Google Sheets, and Google Drive have fundamentally different access
models. Treating a spreadsheet ID as a JDBC URL or placing Drive folder fields
on an RDBMS-shaped record made the contract misleading.

### What

Each source now has a source-specific request and response model.

RDBMS includes:

- database type and JDBC URL
- username and credential reference
- JDBC driver resolution
- direct or SSH tunnel mode
- cloud/network metadata
- managed bastion or custom jump-host settings

Google Sheets includes:

- spreadsheet ID
- optional credential reference

Google Drive includes:

- folder ID
- optional credential reference

### How

Source create APIs insert two rows in one transaction:

1. A parent row in `batch_connectors`.
2. A source subtype row with the same `batch_connector_id`.

RDBMS passwords can be accepted once, written to Secret Manager, and replaced
with a credential reference before metadata is saved.

Google spreadsheet and folder URLs are normalized into stable IDs so the
database stores source identity rather than whichever URL form the user pasted.

### Where

- Models:
  `ui/backend/app/models.py`
- Creation endpoints and ID parsing:
  `ui/backend/app/main.py`
- Source form payload construction:
  `ui/frontend/src/features/batch/pages/BatchSourcePage.jsx`
- Dispatch by connector type:
  `ui/frontend/src/services/batchApi.js`

---

## 7. Table Configuration Across Different Source Types

### Why

RDBMS sources identify an object with schema and table. Google Sheets and Drive
need ranges, header offsets, sheet/file identity, and other adapter-specific
values. Requiring `source_schema` for every source made non-RDBMS sources fit an
RDBMS-only model.

### What

`batch_table_config` now:

- allows `source_schema` to be null,
- keeps `source_table` required as the logical source object name,
- adds generic `source_config JSONB`,
- adds `cell_range`,
- adds `header_row_offset`,
- adds `named_range`.

### How

Common pipeline behavior remains relational: schedule, load type, target
project/dataset/table, staging settings, incremental settings, and DQ ownership
remain normal columns.

Source-adapter details that vary or are expected to evolve can live in
`source_config`, while commonly queried Sheets fields have dedicated columns.

### Where

- Schema:
  `db/schema/control_plane_data_plane.sql`
- Sheets table configuration routes:
  `ui/backend/app/main.py`
- Architecture ownership explanation:
  `docs/batch-pipeline-architecture.md`

---

## 8. Google Workspace Security and Runtime Configuration

### Why

The frontend previously contained a concrete Cloud Function URL and a concrete
service-account identity. It also called the Workspace extractor directly.

That created several problems:

- deployment-specific infrastructure leaked into browser code,
- the browser would need to participate in service-to-service authentication,
- changing environments required rebuilding frontend constants,
- secret and endpoint ownership was unclear.

### What

Workspace extractor calls now go through the backend. Runtime values are
resolved from environment-scoped control-plane configuration with environment
variables as fallback:

- `workspace_extractor_url` / `WORKSPACE_EXTRACTOR_URL`
- `workspace_credential_ref` / `WORKSPACE_CREDENTIAL_REF`
- `workspace_service_accounts` / `WORKSPACE_SERVICE_ACCOUNTS`

### How

The backend obtains a Google identity token for the configured extractor URL
and calls the extractor as an authenticated service.

The frontend only calls authenticated backend routes. It no longer knows the
Cloud Function URL or attempts to create an identity token.

Terraform passes the fallback values to the orchestrator Cloud Run service.

### Where

- Backend runtime resolution and authenticated call:
  `ui/backend/app/main.py`
- Backend-only frontend service:
  `ui/frontend/src/services/googleSheetsApi.js`
- Removed source endpoint metadata:
  `ui/frontend/src/features/batch/constants/dbTypeConstants.js`
- Generic service-account UI copy:
  `ui/frontend/src/features/batch/components/GoogleSheetsConnectionForm.jsx`
- Terraform environment variables:
  `terraform/control_plane.tf`
- Terraform input variables:
  `terraform/variables.tf`

---

## 9. Google Drive File Registry Ownership

### Why

The old Drive registry was tied to `connection_id` and stored BigQuery target
dataset/table values. That mixed reusable file discovery with one pipeline's
destination mapping.

A Drive folder can be reused by multiple pipelines. The files discovered in the
folder belong to the connector; target mappings belong to a pipeline.

### What

`drive_file_registry` now references
`batch_google_drive_connector(batch_connector_id)`.

It stores reusable source facts:

- Drive file identity and URL
- file name and type
- parent type
- sheet name for workbook tabs
- header offset
- inclusion flag
- observed row/byte counts
- discovery and extraction timestamps

BigQuery target dataset/table columns were removed from the canonical registry.

### How

The extractor resolves `batch_connector_id` from
`batch_connection_runtime` before upserting discovered files.

Uniqueness is:

```text
batch_connector_id + drive_file_id + COALESCE(sheet_name, '')
```

Drive APIs still accept a pipeline `connection_id` when pipeline context is
needed. They join that binding to the connector-owned registry.

The file update API only permits changing `include`. It explicitly rejects
target mapping changes because those belong to pipeline/table configuration.

### Where

- Registry schema:
  `db/schema/control_plane_data_plane.sql`
- Registry writes and extraction filtering:
  `batch/src/google_workspace_extractor/main.py`
- Registry list/update and extraction routes:
  `ui/backend/app/main.py`
- Response fields made nullable during transition:
  `GoogleDriveFileRegistryItem` in `ui/backend/app/models.py`

---

## 10. Frontend State and Workflow

### Why

The frontend previously used `connection_id` to mean both a reusable source and
a pipeline binding. After the schema split, that ambiguity could cause source
discovery to receive a binding ID or pipeline operations to receive a connector
ID.

### What

The frontend now stores `batch_connector_id` as the source identity. A temporary
`connection_id` alias is retained in Redux hydration for components that have
not yet been fully renamed.

The confirmation step sends:

```json
{
  "batch_connector_id": "...",
  "destination_id": "...",
  "mapping_config": {
    "use_source_schema_names": true
  }
}
```

It no longer resends JDBC credentials and tunnel configuration when creating
jobs. Those values already belong to the reusable connector.

### How

The source page:

1. Builds a source-specific payload.
2. Calls the matching source API.
3. Receives `batch_connector_id`.
4. Validates RDBMS when the form validation step succeeded.
5. Stores the connector ID in Redux and local storage.

The table page uses the connector ID for source discovery.

The connector management page calls generic connector APIs, displays
`batch_connector_type`, uses `validation_status`, and soft-deletes connectors.

The existing-pipeline selector normalizes the nested connector returned by
`GET /batch/connections` so older display components can still read fields such
as `name`, `db_type`, and `is_validated`.

### Where

- Redux hydration and local storage:
  `ui/frontend/src/features/batch/batchPipelineSlice.js`
- Source creation:
  `ui/frontend/src/features/batch/pages/BatchSourcePage.jsx`
- Connector type selection:
  `ui/frontend/src/features/batch/pages/BatchConnectorListPage.jsx`
- Connector management:
  `ui/frontend/src/features/batch/pages/BatchConnectionsPage.jsx`
- Existing binding selection:
  `ui/frontend/src/features/batch/pages/BatchConnectionSelectPage.jsx`
- Table discovery:
  `ui/frontend/src/features/batch/pages/BatchTablesPage.jsx`
- Job confirmation payload:
  `ui/frontend/src/features/batch/pages/BatchConfirmPage.jsx`
- API adaptation:
  `ui/frontend/src/services/batchApi.js`
- Endpoint constants:
  `ui/frontend/src/utils/constants.js`

---

## 11. Batch Runtime Query Changes

### Why

Generated DAGs and extractors still require a fully resolved runtime connection:
credentials, JDBC URL, bastion information, destination, and source-specific
identity. Those values are no longer stored on one physical table.

### What

Runtime readers changed their joins from `batch_connection` to
`batch_connection_runtime`.

### How

The runtime behavior is intentionally preserved. The query source changes, but
the selected field shape remains mostly the same. This minimizes changes in DAG
task construction, extraction, credential lookup, and jump-host lifecycle.

### Where

- `batch/dag_generator/generate_dags.py`
  - `_fetch_table_configs`
  - `_fetch_single_table_config`
- `batch/src/small_extractor/main.py`
  - `_fetch_config`
- `batch/utilities/dag_util.py`
  - `resolve_batch_connection_credentials`
- `batch/src/google_workspace_extractor/main.py`
  - `_fetch_config`
  - `_fetch_drive_connection`
  - Drive registry operations
- `ui/backend/app/services/batch_jump_hosts.py`
  - `get_jump_host_usage`
- `ui/backend/app/main.py`
  - managed bastion lookup
  - runtime connection resolution
  - dashboard queries
  - schema refresh
  - trigger audit context
  - Workspace connection resolution

---

## 12. Schema Drift and Fresh-Install Policy

### Why

The requested `CREATE OR REPLACE TABLE` form does not exist in PostgreSQL.
Applying a new full table definition over an existing table also would not
perform a safe structural migration.

The repository therefore needs to distinguish:

- the canonical schema for a fresh database, and
- migration work required for an existing Cloud SQL database.

### What

`db/schema/control_plane_data_plane.sql` remains the canonical fresh-install
schema. It uses complete `CREATE TABLE` definitions and does not use `ALTER`
statements for this redesign.

A new read-only drift tool compares the canonical schema to an actual target
database.

### How

`scripts/check_control_plane_schema_drift.sh`:

1. Accepts one target PostgreSQL DSN.
2. Creates an isolated temporary local PostgreSQL cluster.
3. Applies the canonical schema to an empty expected database.
4. Uses `pg_dump --schema-only` for the expected and target databases.
5. Removes version-specific dump headers.
6. Runs a unified diff.
7. Returns zero when schemas match and nonzero when drift exists.
8. Stops and removes the temporary database through an exit trap.

It does not execute DDL against the target database.

### Where

- Canonical schema:
  `db/schema/control_plane_data_plane.sql`
- Drift tool:
  `scripts/check_control_plane_schema_drift.sh`
- Deployment warning:
  `docs/bootstrap-streaming-control-plane.md`
- Architecture policy:
  `docs/batch-pipeline-architecture.md`

---

## 13. File-by-File Change Ledger

This section lists every file changed by the overhaul and summarizes its exact
responsibility.

### Database

#### `db/schema/control_plane_data_plane.sql`

**Why:** Normalize reusable source configuration away from pipeline bindings.

**What:** Replaces the former generic JSON connector shape and RDS-shaped
`batch_connection` with a connector parent, source subtype tables, pipeline
binding, runtime view, source-flexible table config, and connector-owned Drive
registry.

**How:** Uses foreign keys, one-to-one subtype primary keys, constrained status
values, a unique `pipeline_id`, connector indexes, and a runtime join view.
The `mapping_config` column is documented with concrete binding-wide examples
and explicit ownership boundaries so it does not become an unstructured
replacement for connector subtype or table-configuration columns.

**Where:** Batch metadata section around `batch_connectors`,
`batch_rdbms_connector`, `batch_google_sheets_connector`,
`batch_google_drive_connector`, `batch_connection`,
`batch_connection_runtime`, `batch_table_config`, and
`drive_file_registry`; comments near the schema documentation block were also
rewritten.

#### `db/schema/drop_all_tables.sql`

**Why:** A clean teardown must understand all new dependencies.

**What:** Adds drops for the runtime view, Drive registry, and three subtype
tables.

**How:** Drops dependent objects before the connector parent.

**Where:** Batch teardown block before `batch_connectors`.

#### `batch/dag_generator/samples/seed_batch_test_data.sql`

**Why:** Seed rows must match the new canonical schema.

**What:** Replaces the old RDBMS-shaped `batch_connection` rows with one
reusable RDBMS connector, one reusable BigQuery destination, and one
source-to-destination binding for each sample pipeline.

**How:** Creates the connector parent and RDBMS subtype first, creates the
destination, then creates four pipeline-owned `batch_connection` rows after
the pipeline parents exist. Every table config references the binding owned by
its own job, while all four bindings reuse the same connector and destination.

**Where:** Sections 2 and 3 before the batch job and table configuration rows.

### Backend Contracts and APIs

#### `ui/backend/app/models.py`

**Why:** API validation must express the new domain boundaries.

**What:** Adds typed connector summaries, source-specific create contracts, and
pipeline binding contracts. Table/column discovery responses now identify a
`batch_connector_id`. Drive target fields are nullable because target ownership
moved out of the registry. A duplicate quick-request model was removed.

**How:** Uses `Literal` types for connector, database, validation, and lifecycle
values; uses a model validator to prevent selecting both a catalog bastion and
custom jump-host fields.

**Where:** Batch connection model section, discovery response models, and
Google Workspace model section.

#### `ui/backend/app/main.py`

**Why:** This file owns API routing and orchestration and therefore carries the
largest part of the behavioral change.

**What:** Adds connector catalog CRUD, subtype-aware connector detail reads,
source-specific creation and discovery, pipeline binding CRUD, connector
validation, pipeline trigger naming, Workspace runtime configuration, and
normalized runtime queries. RDBMS updates are keyed by explicit
`batch_connector_id`; Sheets and Drive reuse connectors by environment plus
name or normalized source URL identity.

**How:** Parent/subtype writes are transactional; pipeline bindings are upserted
by `pipeline_id`; connector/destination environment ownership is validated;
source discovery resolves credentials by connector ID; generic detail reads
join the correct subtype table; RDBMS updates preserve the existing credential
reference when no replacement is supplied; Sheets and Drive reject ambiguous
name/URL matches; runtime operations read the view; old route decorators were
removed from legacy connection functions.

**Where:** Main affected areas:

- managed jump-host and saved runtime helpers near the early batch helpers,
- connector APIs near `_BATCH_CONNECTOR_TYPES`,
- binding APIs near `list_batch_connections`,
- RDBMS validation/discovery/ERD routes,
- batch job session upsert,
- pipeline trigger route,
- Google Workspace helper and source route sections,
- Drive registry and extraction sections.

The old implementations remain as private `_legacy_*` functions in this change
set, but their public route decorators were removed. They are not part of the
new API surface.

#### `ui/backend/app/services/batch_jump_hosts.py`

**Why:** Bastion usage depends on RDBMS subtype fields that no longer exist on
the physical binding table.

**What:** Reads `batch_connection_runtime`.

**How:** Preserves the existing aggregation of active connection names,
database hosts, and database names while sourcing resolved fields from the view.

**Where:** `get_jump_host_usage`.

#### `ui/backend/tests/test_models.py`

**Why:** New contracts introduce validation rules that should be guarded.

**What:** Adds tests for mutually exclusive jump-host selection, default empty
mapping configuration, and reusable Google Drive folder input.

**How:** Instantiates Pydantic models and asserts accepted/defaulted/rejected
behavior.

**Where:** New tests after the existing deployment model tests.

### Batch Runtime

#### `batch/dag_generator/generate_dags.py`

**Why:** Generated DAGs need resolved connector fields after normalization.
Connector names alone are not a complete source grouping identity: every source
type must remain distinct, and an RDBMS grouping must identify the database
selected by its JDBC URL.

**What:** Two metadata queries now join `batch_connection_runtime`. Scheduled
DAG grouping includes `batch_connector_type`; RDBMS grouping additionally
includes the parsed source database.

**How:** The scheduled generator groups table rows by:

```text
(
  batch_connector_type,
  connection_name,
  source_database when batch_connector_type = rdbms,
  effective_load_type,
  effective_schedule
)
```

The source identity is also included in the generated DAG prefix. This prevents
same-named connectors of different source types from sharing a DAG group and
prevents RDBMS tables from different source databases from being grouped
together. A missing database in an RDBMS JDBC URL is treated as invalid
grouping metadata instead of silently collapsing to an empty key.

**Where:** `_fetch_table_configs` and `_fetch_single_table_config`.

#### `ui/backend/app/services/utils.py` and `ui/backend/app/main.py`

**Why:** The backend creates/reuses the `batch_job` before the DAG generator
runs, so connector-aware grouping must be part of the deterministic job
identity as well as the later generator grouping.

**What:** Batch job UUID-v5 generation now includes `batch_connector_type` for
all sources and the parsed JDBC source database for RDBMS sources. Pipeline
names and derived DAG prefixes use the same source grouping identity.

**How:** `_upsert_batch_jobs_session` loads the connector type and RDBMS JDBC
URL with the selected connector. For RDBMS, it parses and requires the database
component. It passes both fields through `_ensure_batch_job_exists` to
`generate_batch_job_id`. The persisted `batch_job.connection_name` remains the
human-readable connector name; the extra fields affect deterministic grouping
without changing that display contract.

**Where:** `_upsert_batch_jobs_session`, `_batch_source_grouping_name`,
`_ensure_batch_job_exists`, and `generate_batch_job_id`.

#### `batch/src/small_extractor/main.py`

**Why:** Small-table extraction still needs JDBC and tunnel fields.

**What:** Changes the connection join to the runtime view.

**How:** Leaves extraction behavior unchanged while resolving normalized
metadata.

**Where:** `_fetch_config`.

#### `batch/utilities/dag_util.py`

**Why:** Generated DAG tasks need connector credentials.

**What:** Resolves username and secret reference through the runtime view.

**How:** Keeps the existing table-config-based credential lookup contract.

**Where:** `resolve_batch_connection_credentials`.

#### `batch/src/google_workspace_extractor/main.py`

**Why:** Workspace extraction must resolve normalized connector metadata, and
Drive registry ownership moved from pipeline binding to connector.

**What:** Uses the runtime view, resolves Drive connector IDs before registry
upsert, removes target mappings from registry writes, joins registry rows
through the connector, and stops building registry target overrides.

**How:** The pipeline `connection_id` is translated to `batch_connector_id`;
file uniqueness and inclusion are connector-scoped; target behavior comes from
pipeline/table configuration.

**Where:** `_fetch_config`, `_fetch_drive_connection`,
`_upsert_drive_file_registry`, and `_handle_extract_drive`.

### Frontend

#### `ui/frontend/src/utils/constants.js`

**Why:** Route constants must reflect generic, source-specific, and pipeline
ownership.

**What:** Adds connector catalog, source create/validate/discovery, Sheets, and
pipeline-binding constants. Changes trigger routing to pipeline scope.

**How:** Replaces ambiguous connection routes with functions accepting the
correct connector or pipeline identifier.

**Where:** `API_ENDPOINTS.BATCH`.

#### `ui/frontend/src/services/batchApi.js`

**Why:** UI pages need one integration layer for the new API families.

**What:** Dispatches source creation by connector type; adds connector catalog,
delete, validation, and binding functions; normalizes nested binding responses;
redirects old helper names to connector behavior.

**How:** `saveConnection` chooses the RDBMS, Sheets, or Drive endpoint.
`getBatchConnections` flattens connector display fields while preserving the
binding response.

**Where:** Public batch API function section and connection listing helpers.

The management page requests connector detail before editing an RDBMS
connector. This is necessary because the generic connector list intentionally
returns summaries, while the detail endpoint returns subtype fields such as
`jdbc_url` and tunnel settings.

`checkConflicts` invokes the source-prefixed RDBMS conflict endpoint. One
transitional behavior remains: `patchConnectionDestination` resolves locally
because destination ownership moved to the pipeline binding created during
confirmation.

#### `ui/frontend/src/services/googleSheetsApi.js`

**Why:** Browser code must not call the deployment-specific extractor directly.

**What:** Removes the hardcoded Cloud Function URL and direct Axios client.

**How:** Uses the shared authenticated backend Axios instance for discovery,
column inference, validation, and table triggering.

**Where:** Entire Google Sheets service module.

#### `ui/frontend/src/features/batch/batchPipelineSlice.js`

**Why:** Redux must distinguish connector identity from pipeline binding.

**What:** Hydrates `batch_connector_id`, supports nested connector responses,
reads the new local-storage key, and clears both old and new keys on reset.

**How:** Uses a connector-ID fallback chain to remain compatible with partially
migrated component state.

**Where:** `hydrateSavedConnectionState`, initial connection state, and reset
reducers.

#### `ui/frontend/src/features/batch/pages/BatchConnectorListPage.jsx`

**Why:** Available connectors and capabilities should come from the backend.

**What:** Replaces the hardcoded connector list with
`GET /batch/connector-types`.

**How:** Maintains only presentation metadata locally, then merges it with the
backend's enabled/type/name response.

**Where:** Connector list constants, component state, and initial effect.

#### `ui/frontend/src/features/batch/pages/BatchSourcePage.jsx`

**Why:** Source creation payloads must match source-specific contracts.

**What:** Builds separate RDBMS, Sheets, and Drive payloads; stores the returned
connector ID; invokes RDBMS connector validation.

**How:** Normalizes database type casing, translates `secret_ref` to
`credential_ref`, removes obsolete persisted validation flags, and writes
`batch_connector_id` to state/local storage.

**Where:** Source save handler.

#### `ui/frontend/src/features/batch/pages/BatchConnectionsPage.jsx`

**Why:** This page manages reusable sources, not pipeline bindings.

**What:** Lists generic connectors, validates RDBMS connectors, deletes
connectors, and displays connector type/validation status.

**How:** Changes row identity and action keys from `connection_id` to
`batch_connector_id`.

**Where:** API imports, load/validate/delete handlers, filters, columns, and
table row key.

#### `ui/frontend/src/features/batch/pages/BatchConnectionSelectPage.jsx`

**Why:** Selecting an existing pipeline binding still needs to retain the
underlying reusable connector for source discovery.

**What:** Stores `batch_connector_id` rather than the binding's `connection_id`.

**How:** Relies on `getBatchConnections` response normalization and Redux
hydration to retain destination/binding context.

**Where:** Existing connection selection handler.

#### `ui/frontend/src/features/batch/pages/BatchTablesPage.jsx`

**Why:** RDBMS table discovery is a source connector operation.

**What:** Prefers `batch_connector_id` when loading tables.

**How:** Keeps fallback support for the temporary `connection_id` alias and
local storage.

**Where:** `activeConnectionId` resolution.

#### `ui/frontend/src/features/batch/pages/BatchConfirmPage.jsx`

**Why:** Job creation should reference saved metadata instead of retransmitting
credentials.

**What:** Replaces the large JDBC/tunnel source payload with connector,
destination, and mapping identifiers. Removes a hardcoded GCP project fallback.

**How:** The backend resolves the reusable source and creates the pipeline
binding atomically during the batch job session.

**Where:** `buildSourceConnectionPayload` and DAG generation payload.

#### `ui/frontend/src/features/batch/components/GoogleSheetsConnectionForm.jsx`

**Why:** A concrete service-account email is deployment-specific.

**What:** Replaces it with generic guidance.

**How:** The actual account list is now runtime configuration managed by the
backend/infrastructure.

**Where:** Google Sheets access information panel.

#### `ui/frontend/src/features/batch/constants/dbTypeConstants.js`

**Why:** Source definitions should not expose infrastructure URLs to the
browser.

**What:** Removes hardcoded Workspace `apiEndpoint` values.

**How:** All Workspace calls now pass through backend APIs.

**Where:** Google Sheets and Google Drive entries in `DB_TYPES`.

### Infrastructure

#### `terraform/control_plane.tf`

**Why:** The backend needs deploy-time fallback values for Workspace services.

**What:** Adds three environment variables to the orchestrator Cloud Run
container.

**How:** Maps Terraform inputs to `WORKSPACE_EXTRACTOR_URL`,
`WORKSPACE_CREDENTIAL_REF`, and `WORKSPACE_SERVICE_ACCOUNTS`.

**Where:** Orchestrator container environment block.

#### `terraform/variables.tf`

**Why:** Workspace runtime settings need declared infrastructure inputs.

**What:** Adds three optional string variables with empty defaults.

**How:** Empty defaults allow runtime-config-based deployments while preserving
environment-variable fallback support.

**Where:** Control-plane/orchestrator variable section.

### Documentation and Operations

#### `docs/batch-pipeline-architecture.md`

**Why:** The old document described `batch_connection` as the RDBMS source and
other source types as generic JSON scaffolding.

**What:** Rewrites metadata ownership, executable source types, API boundaries,
runtime resolution, and schema policy.

**How:** Documents the connector/subtype/binding/table-config model and the
connector-ID versus pipeline-ID distinction.

**Where:** Entire document.

#### `docs/architecture-overview.md`

**Why:** The platform overview must reflect reusable source identity and
pipeline binding.

**What:** Updates the batch metadata summary and executable adapter statement.

**How:** Names connector subtype ownership and pipeline-specific mappings.

**Where:** Batch tables and batch execution sections.

#### `docs/api-reference.md`

**Why:** Consumers need the new public routes and identifier semantics.

**What:** Updates endpoint inventory and detailed sections for connector
creation, binding, validation, discovery, conflict checks, triggering, and ERD.

**How:** Replaces old connection-prefixed examples with source- or
pipeline-prefixed routes.

**Where:** Implemented endpoint table and Batch Connections/Trigger/ERD
sections.

#### `docs/bootstrap-streaming-control-plane.md`

**Why:** Applying the canonical schema to an existing database is not a safe
idempotent migration.

**What:** Renames the schema option and limits it to fresh databases.

**How:** Directs existing installations to drift analysis and a reviewed
migration.

**Where:** Option 7 documentation.

#### `scripts/check_control_plane_schema_drift.sh`

**Why:** Operators need a repeatable schema comparison without mutating Cloud
SQL.

**What:** Adds an executable schema-only drift checker.

**How:** Materializes expected schema locally, dumps expected and actual
definitions, normalizes dump headers, and diffs them.

**Where:** New script in `scripts/`.

---

## 14. End-to-End Flows

### RDBMS Pipeline

```text
1. POST /batch/sources/rdbms/connectors
   -> batch_connectors
   -> batch_rdbms_connector

2. POST /batch/sources/rdbms/connectors/{id}/validate
   -> validates secret/network/bastion/JDBC
   -> connector validation_status = valid

3. GET /batch/sources/rdbms/connectors/{id}/tables
   -> discovers source tables

4. GET /batch/sources/rdbms/connectors/{id}/tables/{table}/columns
   -> discovers and maps source columns

5. Confirm batch job session
   -> creates/reuses pipelines + batch_job
   -> upserts batch_connection binding
   -> creates batch_table_config and batch_column_config

6. Generate DAG
   -> reads batch_connection_runtime
   -> resolves destination, JDBC, credentials, and bastion
```

### Google Sheets Pipeline

```text
1. Validate spreadsheet through backend.
2. Create reusable Sheets connector.
3. Discover tabs and columns using batch_connector_id.
4. Bind connector and destination to a pipeline.
5. Store sheet/range/header/target configuration in batch_table_config.
6. Trigger extraction through the backend/runtime.
```

### Google Drive Pipeline

```text
1. Create reusable Drive folder connector.
2. Bind it to a pipeline and destination.
3. Discover folder using pipeline connection context.
4. Store discovered reusable file identities by batch_connector_id.
5. Store target mapping in pipeline/table configuration.
6. Extract through the backend-authenticated Workspace extractor.
```

---

## 15. Compatibility and Intentional Breaking Changes

This overhaul is intentionally a breaking metadata and API change.

- The old RDBMS create endpoint is no longer registered.
- Old `/batch/connections/{id}/...` source-specific routes were replaced.
- `batch_connection` no longer contains JDBC, credential, validation, or
  bastion columns.
- Discovery response identity changed from `connection_id` to
  `batch_connector_id`.
- Pipeline trigger identity changed from connection scope to pipeline scope.
- Workspace infrastructure endpoints were removed from browser code.

The runtime view is a code-level compatibility layer for internal queries, not
a promise that old API payloads or old database writes will continue to work.

Some private `_legacy_*` functions remain in `ui/backend/app/main.py` without
route decorators. They document the former flow and are unreachable through the
new API surface. They should not be used as implementation examples for new
work.

---

## 16. Verification Performed

The implementation was checked with:

- Python compilation for backend, DAG generator, extractors, and utilities.
- `ui/backend/tests/test_models.py`: 10 tests passed.
- Frontend Vite production build: passed.
- Terraform formatting check: passed.
- Shell syntax check for the drift script: passed.
- Canonical schema application to an empty temporary PostgreSQL database:
  passed.
- Presence checks for:
  - `batch_connectors`
  - `batch_rdbms_connector`
  - `batch_google_sheets_connector`
  - `batch_google_drive_connector`
  - `batch_connection`
  - `batch_table_config`
  - `batch_connection_runtime`
- Constraint check confirming the unique index on
  `batch_connection.pipeline_id`.

The live Cloud SQL database was not modified.

The full backend test collection was not runnable in the local environment
because the installed Google dependency set raises:

```text
ModuleNotFoundError: No module named 'google.api_core.client_options';
'google.api_core' is not a package
```

That dependency issue is separate from the connector schema/API implementation.

---

## 17. Operational Consequences

Before deploying this change:

1. Treat `db/schema/control_plane_data_plane.sql` as a fresh-install schema.
2. Run `scripts/check_control_plane_schema_drift.sh` against the target
   database.
3. Review the resulting diff.
4. Prepare an explicit data migration or rebuild plan for existing connector,
   connection, table configuration, and Drive registry rows.
5. Deploy backend and frontend together because the API change is breaking.
6. Configure Workspace runtime values through control-plane runtime config or
   Terraform variables.
7. Regenerate/redeploy batch DAGs so runtime queries use
   `batch_connection_runtime`.

The main migration decision is how existing RDS-shaped `batch_connection` rows
will be split into:

```text
batch_connectors
+ batch_rdbms_connector
+ pipeline-owned batch_connection
```

That transformation requires knowledge of which existing pipeline owns each
connection and destination. It should not be inferred by blindly reapplying the
canonical schema.
