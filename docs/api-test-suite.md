# API Test Suite

This repo has two terminal entry points for the batch/API workflow:

- `make batch-dags-deploy` opens the Cloud SQL tunnel, starts the local backend, and generates plus deploys DAGs for the seeded batch jobs.
- `make api-test` opens the Cloud SQL and RDS tunnels, starts the local backend, and runs the full API suite.
- `make full-pipeline-flow` opens both tunnels, starts the local backend, runs the streaming deployment flow, runs batch DAG generation/deploy, and then runs the selected API groups.

The underlying runners are [`tests/api/run_batch_dag_test_local.sh`](../tests/api/run_batch_dag_test_local.sh), [`tests/api/test_batch_dag_flow.py`](../tests/api/test_batch_dag_flow.py), [`tests/api/run_with_tunnels.sh`](../tests/api/run_with_tunnels.sh), and [`tests/api/run_tests.py`](../tests/api/run_tests.py).

For one-command end-to-end testing across both runtime modes, use [`tests/api/run_full_pipeline_flow.sh`](../tests/api/run_full_pipeline_flow.sh).

## One-time setup

Install the local backend and runner dependencies:

```bash
pip install -r ui/backend/requirements.txt
pip install requests pyyaml
```

Make sure these prerequisites are already satisfied:

- `gcloud auth application-default login`
- GCP IAP access to `sql-bastion`
- AWS CLI access and the RDS bastion key if you will run `make api-test`
- [`tests/api/test_config.yaml`](../tests/api/test_config.yaml) filled in for the groups you want to run

Use [`scripts/populate_test_config.py`](../scripts/populate_test_config.py) after deployment if you want to auto-fill most of [`tests/api/test_config.yaml`](../tests/api/test_config.yaml):

```bash
python scripts/populate_test_config.py
python scripts/populate_test_config.py --dry-run
python scripts/populate_test_config.py --no-backend
```

For RDS provisioning and bastion details, see [rds-source-setup.md](rds-source-setup.md). For the broader batch validation strategy, see [batch-pipeline-testing.md](batch-pipeline-testing.md).

## Deploy DAGs with one command

From the repo root:

```bash
make batch-dags-deploy
```

What it does:

1. Opens the Cloud SQL IAP tunnel on `localhost:5433`
2. Starts the FastAPI backend locally on `localhost:8080`
3. Runs the batch DAG flow script against the seeded metadata
4. Cleans up the backend and tunnel on exit

Common variants:

```bash
make batch-dags-generate
make batch-dags-deploy ARGS="--dry-run"
make batch-dags-deploy ARGS="--jobs c0000000-0000-0000-0000-000000000002"
make batch-dags-deploy ARGS="--trigger d0000000-0000-0000-0000-000000000004"
```

Notes:

- `make batch-dags-generate` is shorthand for `--generate-only`
- Composer deployment only happens when `batch.dag.composer_bucket` is set in [`tests/api/test_config.yaml`](../tests/api/test_config.yaml)
- The seeded UUIDs come from [`batch/dag_generator/samples/seed_batch_test_data.sql`](../batch/dag_generator/samples/seed_batch_test_data.sql)

## Test APIs with one command

From the repo root:

```bash
make api-test
```

What it does:

1. Opens the Cloud SQL IAP tunnel on `localhost:5433`
2. Opens the RDS SSH tunnel on `localhost:5434`
3. Starts the FastAPI backend locally on `localhost:8080`
4. Runs the full API suite against the local backend, using [`tests/api/test_config.yaml`](../tests/api/test_config.yaml) for test data and credentials
5. Cleans up the backend and both tunnels on exit

Common variants:

```bash
make api-test ARGS="--dry-run"
make api-test ARGS="--groups auth,storage,validate"
make api-test ARGS="--groups batch_conn,batch_jobs,batch_tables,batch_dags,batch_trigger"
make api-test ARGS="--stop-on-fail --verbose"
```

`ARGS="..."` is passed straight through to [`tests/api/run_tests.py`](../tests/api/run_tests.py).

## Deploy Streaming And Batch In One Run

From the repo root:

```bash
make full-pipeline-flow
```

What it does:

1. Opens the Cloud SQL IAP tunnel on `localhost:5433`
2. Opens the RDS SSH tunnel on `localhost:5434`
3. Starts the FastAPI backend locally on `localhost:8080`
4. Runs the streaming flow in UI order:
   source credentials
   -> validate source
   -> dedupe selection
   -> sink credentials
   -> validate sinks
   -> contract selection
   -> DQ selection
   -> alert configuration
   -> deployment
   -> deployment polling
   -> post-deploy pipeline patch, DQ save, alerts save
5. Runs the batch flow in UI order:
   source credentials
   -> validate source DB
   -> create connection
   -> discover schemas and tables
   -> select tables and load design
   -> configure columns, watermark, filters, and DQ
   -> capture alerts
   -> finalize and generate DAGs
   -> apply alerts where supported
6. Optionally runs the selected API groups through [`tests/api/run_tests.py`](../tests/api/run_tests.py)
7. Cleans up the backend and both tunnels on exit

Common variants:

```bash
make full-pipeline-flow ARGS="--skip-api"
make full-pipeline-flow ARGS="--skip-streaming --api-groups batch_conn,batch_jobs,batch_tables,batch_dags,batch_trigger"
make full-pipeline-flow ARGS="--skip-batch --api-groups auth,infra,storage,validate,deployments,pipelines,run_logs"
make full-pipeline-flow ARGS="--dry-run"
make full-pipeline-flow ARGS="--reset-state"
```

Resume behavior:

- The wrapper saves progress in [`tests/api/.run_full_pipeline_flow_state.json`](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/tests/api/.run_full_pipeline_flow_state.json) by default.
- On the next run, any step already marked done is skipped and the script resumes from the first incomplete step.
- Checkpointed steps are:
  `streaming.source_credentials`
  `streaming.validate_source`
  `streaming.dedupe`
  `streaming.sink_credentials`
  `streaming.validate_sinks`
  `streaming.contract`
  `streaming.dq_capture`
  `streaming.alerts_capture`
  `streaming.deploy`
  `streaming.deploy_poll`
  `streaming.postdeploy_patch`
  `streaming.postdeploy_dq`
  `streaming.postdeploy_alerts`
  `batch.source_credentials`
  `batch.validate_source`
  `batch.connection`
  `batch.discover_tables`
  `batch.table_selection`
  `batch.table_configuration`
  `batch.dq`
  `batch.alerts_capture`
  `batch.review_save`
  `batch.apply_alerts`
  `api.suite`
- Use `--reset-state` when you want a fresh run from the beginning.
- Use `--state-file /path/to/file.json` if you want separate checkpoint files for different runs.

Useful environment overrides:

```bash
export STREAMING_DEPLOYMENT_ID="streaming-deploy-manual-001"
export STREAMING_SQS_QUEUE_URL="https://sqs.eu-north-1.amazonaws.com/123456789012/my-queue"
export STREAMING_AWS_ACCESS_KEY_ID="..."
export STREAMING_AWS_SECRET_ACCESS_KEY="..."
export BATCH_DAG_ARGS="--trigger d0000000-0000-0000-0000-000000000004"
export API_TEST_ARGS="--stop-on-fail --verbose"
make full-pipeline-flow
```

## `ui_flow` config format

[`tests/api/run_full_pipeline_flow.sh`](../tests/api/run_full_pipeline_flow.sh) reads base credentials and connection settings from the existing `aws`, `streaming`, `batch`, and `gcp` sections, then reads UI-step-specific choices from `ui_flow`.

Use the sample block already added to [`tests/api/test_config.yaml`](../tests/api/test_config.yaml) as the starting point.

### Streaming keys

- `ui_flow.streaming.dedupe_id_path`
- `ui_flow.streaming.event_id_path`
- `ui_flow.streaming.event_time_path`
- `ui_flow.streaming.generate_event_id`
- `ui_flow.streaming.event_id_strategy`
- `ui_flow.streaming.dedupe_window_seconds`
- `ui_flow.streaming.contract_service_name`
- `ui_flow.streaming.dq_mappings`
- `ui_flow.streaming.alerts`

### Batch keys

- `ui_flow.batch.tables`
- `ui_flow.batch.alerts`

### Streaming example

```yaml
ui_flow:
  streaming:
    dedupe_id_path:
      - "payload.order_id"
      - "payload.updated_at"
    event_id_path: "payload.event_id"
    event_time_path: "payload.event_time"
    generate_event_id: false
    event_id_strategy: "sha256"
    dedupe_window_seconds: 7200
    contract_service_name: "orders-service"
    dq_mappings:
      - rule_id: "REPLACE_WITH_NOT_NULL_RULE_UUID"
        column_name: "order_id"
        config: {}
    alerts:
      alerts:
        - alert_type: "job_failure"
          enabled: true
          recipients:
            - "ops@example.com"
          notification_groups: []
          slack_webhook: ""
          threshold: {}
```

### Batch example

```yaml
ui_flow:
  batch:
    tables:
      - source_schema: "public"
        source_table: "orders"
        load_type: "INCREMENTAL"
        scd_type: "SCD1"
        schedule: "0 2 * * *"
        job_name: "ui-flow-orders-incremental"
        bq_project: "atg-event-streaming-platform"
        bq_dataset: "stream_dataset"
        bq_table: "orders"
        bq_staging_dataset: "user_events"
        merge_key: "order_id"
        incremental_column: "updated_at"
        incremental_default: "197001010000"
        incremental_bq_aggr: ""
        filter_condition: "status <> 'DELETED'"
        primary_keys:
          - "order_id"
        not_null_columns:
          - "order_id"
          - "updated_at"
        partition_keys:
          - "updated_at"
        dq_mappings:
          - rule_id: "REPLACE_WITH_NOT_NULL_RULE_UUID"
            column_name: "order_id"
            config: {}
    alerts:
      alerts:
        - alert_type: "job_failure"
          enabled: true
          recipients:
            - "batch-ops@example.com"
          notification_groups: []
          slack_webhook: ""
          threshold: {}
```

### Notes on config behavior

- If `ui_flow.batch.tables` is empty, the script falls back to the first discovered source table plus defaults from `batch.job` and `batch.table_config`.
- Streaming DQ mappings are captured during the wizard flow and applied after deployment, once a real `pipeline_id` exists.
- Batch DQ mappings are attached per selected table after `table_config_id` values exist.
- Alert payloads are stored in wizard order and applied only when a compatible pipeline-level alerts API is available for the saved asset.

## Tunnel layout

| Port | Purpose |
|---|---|
| `5432` | Reserved for any local Postgres instance |
| `5433` | Cloud SQL control-plane DB via GCP IAP |
| `5434` | Source RDS via AWS EC2 bastion |

## Test groups

Tests always run `auth` first (to capture a JWT token), then proceed in the order below. Each group is independent, so you can run any subset — `auth` is prepended automatically.

| Group | Endpoints covered | Status | Requires |
|---|---|---|---|
| `auth` | Signup, login, Google OAuth, get user, change password | ✅ implemented | — |
| `infra` | `GET /health`, `POST /schema/apply`, `POST /cloudrun/stop` | ✅ implemented | DB password (optional for schema/apply) |
| `storage` | Ensure GCS bucket, list buckets | ✅ implemented | GCP project |
| `validate` | SQS, sinks, source DB | ✅ implemented | AWS keys (SQS optional), RDS tunnel (source DB optional) |
| `deployments` | Insert record, list, stats, get, rollback | ✅ implemented | — |
| `batch_conn` | Create connection, list tables, discover columns, check conflicts | ✅ implemented | RDS JDBC URL + credentials, RDS tunnel |
| `batch_jobs` | Create job, get job, patch job, sync table list | ✅ implemented | `batch.env_id`, service account, temp bucket |
| `batch_tables` | Parse DDL, BQ ensure, table-configs, save columns, patch config, refresh columns, finalize | ✅ implemented | `job_id`, `connection_id` |
| `batch_dags` | Generate DAGs, deploy to Composer, list files | ✅ implemented | `job_id`; Composer bucket (deploy optional) |
| `batch_trigger` | On-demand trigger, poll status | ✅ implemented | `table_config_id` |
| `dq` | DQ rules, mappings CRUD, results | ⏳ not yet implemented | `table_config_id` |
| `pipelines` | List, get, patch, pause/resume schedule, destroy | ✅ implemented | `pipeline_id` (auto-picked or set in config) |
| `run_logs` | List runs, get run, create run, metrics | ⚠️ partial (list implemented, others not yet) | `pipeline_id` |
| `alerting` | Get alerts, update alerts | ⏳ not yet implemented | `pipeline_id` |
| `dq_runs` | Create DQ run, list DQ runs | ⏳ not yet implemented | — |
| `connectors` | List, get, update | ⏳ not yet implemented | — |
| `environments` | List, create | ⏳ not yet implemented | — |
| `dashboard` | Summary, activity, pipeline health | ⏳ not yet implemented | — |
| `costs` | Resource usage, cost estimate | ⏳ not yet implemented | `pipeline_id` |

Groups marked ⏳ are tested but will show **SKIP** until the endpoints are implemented (they return 404/501).

## Results and exit codes

| Result | Meaning |
|---|---|
| PASS | Response status matched expected |
| SKIP | Not run because config was blank, a prerequisite state value was missing, or the endpoint returned 404/500/501 for a `not_implemented` test |
| FAIL | Unexpected HTTP status or response — details printed inline including full request and response body |
| ERROR | Backend unreachable, timeout, or request-level failure |

The runner exits `0` when everything is `PASS` or `SKIP`, and `1` if anything is `FAIL` or `ERROR`.
