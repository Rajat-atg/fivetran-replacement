# Batch Pipeline Architecture

## Goals

- Support multiple executable batch source adapters without adding source-specific fields to pipeline bindings.
- Reuse a source connector across multiple batch pipelines.
- Bind exactly one reusable source connector and one destination to each batch pipeline.
- Keep credentials in Secret Manager references.
- Generate and operate batch jobs from control-plane metadata.

## Shared DAG Execution

`batch_job` remains the pipeline-owned 1:1 extension of `pipelines`.
`batch_dag_group` is the shared Airflow execution identity and is keyed by:

```text
(env_id, destination_region, connector_type,
 source_database_if_rdbms, schedule, load_type)
```

`batch_dag_group_member` preserves table and job ownership while allowing
matching pipelines to run in one DAG. Destination region controls Dataflow,
small-extractor, and Workspace runtime placement.

Schema policy is stored in `batch_connection.mapping_config`. Defaults are
`FIXED` for RDBMS, `AUTO_COLUMNS_ONLY` for Sheets, and
`AUTO_OBJECTS_AND_COLUMNS` for Drive. Decisions are non-destructive and audited
in `batch_source_change_audit`.

See
`docs/batch-connector-api-overhaul-dag-generation-and-schema-evolution.md` for
connector-specific task diagrams, runtime keys, alerts, and migration steps.

## Metadata Ownership

`batch_connectors` stores reusable, connector-agnostic source identity:

- environment and display name
- `batch_connector_type`
- credential reference
- validation and lifecycle status
- audit metadata

Source-specific settings live in one-to-one subtype tables:

- `batch_rdbms_connector`: JDBC, driver, network, tunnel, and bastion settings
- `batch_google_sheets_connector`: spreadsheet identity
- `batch_google_drive_connector`: folder identity

`batch_connection` is not a source credential record. It is the pipeline-owned
binding between:

```text
batch pipeline -> reusable batch connector -> batch destination
```

`pipeline_id` is unique in `batch_connection`, enforcing exactly one source and
one destination per batch pipeline. Pipeline-specific mapping options belong in
`mapping_config`; reusable credentials and source settings do not.

`batch_table_config` references the pipeline binding and stores source-object,
load, schedule, and BigQuery target configuration. RDBMS tables use
`source_schema` and `source_table`; Sheets and Drive use `source_table` plus
`source_config` and adapter-specific range/file metadata.

## Executable Sources

### RDBMS

PostgreSQL, MySQL, and SQL Server use JDBC metadata, optional managed bastions,
Dataflow extraction, and the small-table extractor.

### Google Sheets

The backend owns validation and Sheets API access. A reusable connector identifies
the spreadsheet. Sheet tabs, ranges, headers, and target mappings are
pipeline/table configuration.

### Google Drive

A reusable connector identifies the Drive folder. `drive_file_registry` stores
reusable discovered-file identity and extraction observations. Inclusion and
target mappings used by a pipeline are applied through pipeline/table
configuration.

## API Boundaries

Generic APIs:

`FULL_LOAD`
```text
GET /api/v1/batch/connector-types
GET /api/v1/batch/connectors
GET /api/v1/batch/connectors/{batch_connector_id}
DELETE /api/v1/batch/connectors/{batch_connector_id}
GET /api/v1/batch/connections
GET /api/v1/batch/dashboard
```

Source-specific APIs use an explicit source prefix:

```text
/api/v1/batch/sources/rdbms/...
/api/v1/batch/sources/google-sheets/...
/api/v1/batch/sources/google-drive/...
```

Pipeline binding APIs:

```text
PUT /api/v1/batch/pipelines/{pipeline_id}/connection
GET /api/v1/batch/pipelines/{pipeline_id}/connection
DELETE /api/v1/batch/pipelines/{pipeline_id}/connection
```

Source discovery operates on `batch_connector_id`. Pipeline execution and table
configuration operate on `connection_id` or `pipeline_id`.

## Runtime Resolution

`batch_connection_runtime` joins the pipeline binding, reusable connector,
source subtype, and destination-facing metadata. DAG generation and extractors
read this view so source credentials remain separate from pipeline ownership.

Runtime flow:

1. Create or select a reusable source connector.
2. Validate and discover source objects.
3. Create or reuse the batch pipeline.
4. Bind the connector and destination to the pipeline.
5. Save table configurations.
6. Generate and deploy DAGs.
7. Execute extraction, load/merge, DQ, telemetry, and alerting.

## Schema Management

`db/schema/control_plane_data_plane.sql` is the fresh-install source of truth and
uses complete PostgreSQL `CREATE TABLE` definitions. PostgreSQL does not support
`CREATE OR REPLACE TABLE`.

The canonical schema is not an in-place migration mechanism. Existing Cloud SQL
changes require a separately reviewed migration or controlled rebuild. Use
`scripts/check_control_plane_schema_drift.sh` to compare a target schema with a
temporary database materialized from the canonical SQL; the script is read-only
against the target.
