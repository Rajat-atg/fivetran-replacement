-- =============================================================================
-- Control-plane schema — run once on a fresh environment.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- Shared: environments
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS environments (
  env_id         UUID      PRIMARY KEY,
  name           TEXT      NOT NULL,
  gcp_project_id TEXT      NOT NULL,
  region         TEXT      NOT NULL,
  default_network TEXT,
  created_at     TIMESTAMP NOT NULL,
  created_by     TEXT      NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_environments_project_name
  ON environments (gcp_project_id, name);

-- ---------------------------------------------------------------------------
-- Shared: pipelines parent
-- All pipeline types (streaming, batch) have exactly one row here.
-- pipeline_id is shared as the PK of the type-specific child table.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS pipelines (
  pipeline_id   UUID      PRIMARY KEY,
  env_id        UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name          TEXT      NOT NULL,
  pipeline_type TEXT      NOT NULL CHECK (pipeline_type IN ('streaming', 'batch')),
  contract_id   UUID,
  state         TEXT      NOT NULL DEFAULT 'draft',  -- draft | active | paused | deleted
  created_at    TIMESTAMP NOT NULL,
  updated_at    TIMESTAMP NOT NULL,
  created_by    TEXT      NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_pipelines_env_name ON pipelines (env_id, name);

-- ---------------------------------------------------------------------------
-- Streaming: connectors
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS streaming_connectors (
  connector_id            UUID      PRIMARY KEY,
  env_id                  UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name                    TEXT      NOT NULL,
  type                    TEXT      NOT NULL,
  config                  JSONB     NOT NULL,
  secret_ref              TEXT,
  payload_encryption_mode TEXT,
  payload_decrypt_key_ref TEXT,
  payload_encrypt_key_ref TEXT,
  status                  TEXT      NOT NULL,
  created_at              TIMESTAMP NOT NULL,
  updated_at              TIMESTAMP NOT NULL,
  created_by              TEXT      NOT NULL,
  is_validated            BOOL      NOT NULL DEFAULT FALSE
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_streaming_connectors_env_name
  ON streaming_connectors (env_id, name);

-- ---------------------------------------------------------------------------
-- Streaming: pipelines child
-- env_id, name, state, created_at, updated_at, created_by live in pipelines.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS streaming_pipelines (
  pipeline_id         UUID NOT NULL PRIMARY KEY
                        REFERENCES pipelines (pipeline_id) ON DELETE CASCADE,
  source_connector_id UUID NOT NULL REFERENCES streaming_connectors (connector_id),
  data_contract_id    UUID,
  runtime_mode            TEXT NOT NULL DEFAULT 'cloud_function' CHECK (runtime_mode IN ('dataflow', 'cloud_function'))  -- 'dataflow' | 'cloud_function'
);


-- ---------------------------------------------------------------------------
-- Streaming: policy, schedule, scaling, sinks, runtime, transforms
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS streaming_pipeline_policy (
  pipeline_id            UUID PRIMARY KEY
                           REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  event_id_path          TEXT[] NOT NULL, -- e.g. ARRAY['event_source.name', 'event_config.pk', 'id']
  event_time_path        TEXT NOT NULL,   -- e.g. 'event_metadata.event_time' or '$.event_metadata.event_time'
  dedupe_window_seconds  INT  NOT NULL,
  generate_event_id      BOOL NOT NULL,
  event_id_strategy      TEXT NOT NULL   -- e.g. 'sha256'
);

CREATE TABLE IF NOT EXISTS streaming_pipeline_schedule (
  pipeline_id                  UUID      PRIMARY KEY
                                 REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  schedule_minutes             INT       NOT NULL,
  phase_a_seconds              INT       NOT NULL,
  function_timeout_seconds     INT       NOT NULL,
  phase_c_seconds              INT       NOT NULL,
  overlap_grace_seconds        INT,
  event_log_retention_days     INT       NOT NULL,
  event_log_archive_enabled    BOOL      NOT NULL,
  event_log_archive_table      TEXT,
  scheduler_cron               TEXT,     -- raw cron expression, e.g. "*/25 * * * *"
  -- Execution tuning (read by Cloud Function at startup; no redeploy needed)
  instance_check_interval_seconds INT    NOT NULL DEFAULT 5,
  pending_batch_size           INT       NOT NULL DEFAULT 100,
  updated_at                   TIMESTAMP NOT NULL,
  updated_by                   TEXT      NOT NULL
);

CREATE TABLE IF NOT EXISTS streaming_pipeline_scaling_policy (
  pipeline_id               UUID             PRIMARY KEY
                              REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  enable_pubsub             BOOL             NOT NULL,
  enable_dataflow           BOOL             NOT NULL,
  backlog_threshold         INT,
  lag_seconds_threshold     INT,
  error_rate_threshold      DOUBLE PRECISION,
  throughput_threshold_eps  INT,
  evaluation_window_seconds INT              NOT NULL,
  -- Dataflow worker sizing (used when enable_dataflow = true)
  worker_machine_type       TEXT             NOT NULL DEFAULT 'n1-standard-2',
  min_workers               INT              NOT NULL DEFAULT 1,
  max_workers               INT              NOT NULL DEFAULT 5,
  updated_at                TIMESTAMP        NOT NULL,
  updated_by                TEXT             NOT NULL
);

CREATE TABLE IF NOT EXISTS streaming_pipeline_sinks (
  sink_id     UUID NOT NULL PRIMARY KEY,
  pipeline_id UUID NOT NULL REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  connector_id UUID NOT NULL REFERENCES streaming_connectors (connector_id),
  sink_type   TEXT NOT NULL,
  transformations JSONB NOT NULL DEFAULT '{}'::jsonb,
  enabled     BOOL NOT NULL,
  is_validated BOOL NOT NULL DEFAULT FALSE,
  order_index INT
);

CREATE INDEX IF NOT EXISTS ix_streaming_pipeline_sinks_pipeline_id
  ON streaming_pipeline_sinks (pipeline_id);

CREATE UNIQUE INDEX IF NOT EXISTS ux_streaming_pipeline_sinks_pipeline_sink_type
  ON streaming_pipeline_sinks (pipeline_id, sink_type);

CREATE TABLE IF NOT EXISTS streaming_pipeline_runtime (
  pipeline_id                 UUID PRIMARY KEY
                                REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  -- Intermediate relay Pub/Sub resources for Dataflow mode (system-deployed, not user-configured).
  -- User-configured sink topics live in streaming_pipeline_sinks via gcp_pubsub_sink connectors.
  pubsub_topic                TEXT,
  pubsub_subscription         TEXT,
  pubsub_exactly_once_enabled BOOL,
  dataflow_template_gcs_path  TEXT,
  dataflow_job_id             TEXT,
  dataflow_job_name           TEXT,
  dataflow_region             TEXT,
  dataflow_job_state          TEXT,
  dataflow_control_action     TEXT,
  dataflow_control_updated_at TIMESTAMP,
  worker_machine_type         TEXT,
  min_workers                 INT,
  max_workers                 INT,
  dataflow_subnetwork         TEXT,
  dataflow_temp_location      TEXT,
  dataflow_staging_location   TEXT,
  service_account_email       TEXT NOT NULL,
  dlq_topic                   TEXT,
  kms_key                     TEXT,
  last_deployed_at            TIMESTAMP
);

CREATE TABLE IF NOT EXISTS streaming_transforms (
  transform_id UUID      PRIMARY KEY,
  name         TEXT      NOT NULL,
  type         TEXT      NOT NULL,
  config       JSONB     NOT NULL,
  created_at   TIMESTAMP NOT NULL,
  created_by   TEXT      NOT NULL
);

-- Control-plane infrastructure deployments
-- One row per bootstrap run. Used by the bootstrap script to drive
-- destroy / re-deploy decisions without relying on tfvars alone.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS cp_deployments (
  id                       BIGSERIAL    PRIMARY KEY,
  deployed_at              TIMESTAMPTZ  NOT NULL DEFAULT now(),
  destroyed_at             TIMESTAMPTZ,
  status                   TEXT         NOT NULL DEFAULT 'active',  -- 'active' | 'destroyed'
  project_id               TEXT         NOT NULL,
  region                   TEXT         NOT NULL,
  project_prefix           TEXT,
  pipeline_prefix          TEXT,
  vpc_name                 TEXT,
  subnet_name              TEXT,
  sql_instance_name        TEXT,
  sql_db_name              TEXT,
  sql_user_name            TEXT,
  orchestrator_service     TEXT,
  frontend_service         TEXT,
  connector_name           TEXT,
  deployed_by              TEXT
);

CREATE INDEX IF NOT EXISTS ix_cp_deployments_status ON cp_deployments (status, deployed_at DESC);

-- ---------------------------------------------------------------------------
-- Shared: deployments
-- pipeline_id FKs to the shared pipelines parent — covers both streaming and batch.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS deployments (
  deployment_id        TEXT      PRIMARY KEY,
  pipeline_id          UUID      REFERENCES pipelines (pipeline_id) ON DELETE CASCADE,
  config_version       INT       NOT NULL,
  desired_spec_snapshot JSONB    NOT NULL,
  status               TEXT      NOT NULL,
  error_message        TEXT,
  started_at           TIMESTAMP NOT NULL,
  ended_at             TIMESTAMP,
  triggered_by         TEXT      NOT NULL,
  -- SCD2 columns: track which deployment is currently active for a pipeline
  effective_from       TIMESTAMP,              -- set when this deployment succeeds (status=SUCCEEDED)
  effective_to         TIMESTAMP,              -- set when superseded by a newer successful deployment; NULL = still current
  is_current           BOOLEAN   NOT NULL DEFAULT FALSE  -- TRUE for exactly one row per pipeline_id at any time
);

CREATE INDEX IF NOT EXISTS ix_deployments_pipeline_id      ON deployments (pipeline_id);
CREATE INDEX IF NOT EXISTS ix_deployments_pipeline_current ON deployments (pipeline_id, is_current);
CREATE INDEX IF NOT EXISTS ix_deployments_pipeline_history ON deployments (pipeline_id, effective_from DESC NULLS LAST);

-- =============================================================================
-- Okta RBAC: maps Okta group names → roles per environment
-- =============================================================================
CREATE TABLE IF NOT EXISTS okta_group_policy (
  policy_id       UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  env_id          UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  okta_group_name TEXT      NOT NULL,
  role            TEXT      NOT NULL CHECK (role IN ('admin', 'developer', 'operator', 'viewer', 'auditor', 'editor')),
  created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by      TEXT      NOT NULL,
  UNIQUE (env_id, okta_group_name)
);
COMMENT ON TABLE okta_group_policy IS 'Maps Okta group names (from JWT groups claim) to platform roles per environment.';

-- ---------------------------------------------------------------------------
-- Shared: audit log
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS audit_log (
  audit_id      UUID      PRIMARY KEY,
  env_id        UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  deployment_id TEXT      REFERENCES deployments (deployment_id) ON DELETE SET NULL,
  entity_type   TEXT      NOT NULL,
  entity_id     UUID,
  entity_key    TEXT,
  action        TEXT      NOT NULL,
  diff          JSONB,
  created_at    TIMESTAMP NOT NULL,
  created_by    TEXT      NOT NULL,
  CONSTRAINT chk_audit_log_entity_identifier CHECK (
    entity_id IS NOT NULL OR entity_key IS NOT NULL
  )
);

CREATE INDEX IF NOT EXISTS ix_audit_log_env_entity_id
  ON audit_log (env_id, entity_type, entity_id)
  WHERE entity_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_audit_log_env_entity_key
  ON audit_log (env_id, entity_type, entity_key)
  WHERE entity_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS ix_audit_log_env_created_at
  ON audit_log (env_id, created_at DESC);

CREATE INDEX IF NOT EXISTS ix_audit_log_deployment_id ON audit_log (deployment_id);

-- ---------------------------------------------------------------------------
-- Shared: user login / authentication
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS login_info (
  user_id       UUID      PRIMARY KEY,
  login_type    TEXT      NOT NULL CHECK (login_type IN ('password', 'google_oauth', 'okta')),
  email         TEXT      NOT NULL,
  password_hash TEXT,
  oauth_id      TEXT,
  okta_policy_id UUID REFERENCES okta_group_policy (policy_id),
  display_name  TEXT,
  avatar_url    TEXT,
  is_active     BOOLEAN   NOT NULL DEFAULT TRUE,
  last_login_at TIMESTAMP,
  created_at    TIMESTAMP NOT NULL,
  updated_at    TIMESTAMP NOT NULL,

  CONSTRAINT chk_login_type_fields CHECK (
    (login_type = 'password'     AND password_hash IS NOT NULL AND oauth_id IS NULL) OR
    (login_type = 'google_oauth' AND oauth_id      IS NOT NULL AND password_hash IS NULL) OR  
    (login_type = 'okta' AND oauth_id      IS NOT NULL AND password_hash IS NULL)

  )
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_login_info_email    ON login_info (email);
CREATE UNIQUE INDEX IF NOT EXISTS ux_login_info_oauth_id ON login_info (oauth_id) WHERE oauth_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Streaming: data-plane tables
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS streaming_event_log (
  event_id          TEXT      NOT NULL,
  pipeline_id       UUID      NOT NULL
                      REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  source_message_id TEXT,
  status            TEXT      NOT NULL,
  payload_hash      TEXT,
  payload_ref       TEXT,
  payload           TEXT,
  event_time        TIMESTAMP,
  sink_status_pubsub TEXT,
  sink_status_bq    TEXT,
  dlq_status        TEXT,
  last_error        TEXT,
  failure_type      TEXT,     -- CONTRACT | DQ | DELIVERY | PARSE
  dq_failures       TEXT[]    NOT NULL DEFAULT '{}',
  service_name      TEXT,     -- service identified from payload identifier field
  created_at        TIMESTAMP NOT NULL,
  updated_at        TIMESTAMP NOT NULL,
  PRIMARY KEY (event_id, pipeline_id)
);

CREATE INDEX IF NOT EXISTS ix_streaming_event_log_pipeline_status
  ON streaming_event_log (pipeline_id, status);

CREATE INDEX IF NOT EXISTS ix_streaming_event_log_sent_event_window
  ON streaming_event_log (pipeline_id, event_id, event_time)
  WHERE status = 'sent';

CREATE INDEX IF NOT EXISTS ix_streaming_event_log_created_at
  ON streaming_event_log (created_at);

-- Fast failure dashboard queries: count by failure type per pipeline
CREATE INDEX IF NOT EXISTS ix_streaming_event_log_failures
  ON streaming_event_log (pipeline_id, failure_type)
  WHERE status = 'failed';

CREATE TABLE IF NOT EXISTS streaming_instance_registry (
  instance_id        TEXT             PRIMARY KEY,
  pipeline_id        UUID             NOT NULL
                       REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  runtime_type       TEXT             NOT NULL,
  status             TEXT             NOT NULL,
  events_processed   INT,
  failures           INT,
  log_path           TEXT,
  cpu_seconds        DOUBLE PRECISION,
  memory_gb_seconds  DOUBLE PRECISION,
  egress_bytes       BIGINT,
  api_calls          JSONB,
  estimated_cost_usd DOUBLE PRECISION,
  started_at         TIMESTAMP        NOT NULL,
  ended_at           TIMESTAMP,
  duration_seconds   INT,
  triggered_by       TEXT,
  error_summary      TEXT
);

CREATE INDEX IF NOT EXISTS ix_streaming_instance_registry_pipeline_status
  ON streaming_instance_registry (pipeline_id, status);

-- ---------------------------------------------------------------------------
-- Streaming: data contracts  (one row per service_name)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS streaming_data_contracts (
  contract_id              UUID      PRIMARY KEY,
  service_name             TEXT      NOT NULL,   -- e.g. 'order-service', 'payment-service'
  service_identifier_field TEXT      NOT NULL,   -- payload field used to identify the service
  service_identifier_value TEXT      NOT NULL,   -- expected value in that field for this service
  contract_schema          JSONB     NOT NULL,   -- JSON Schema definition of expected payload
  version                  INT       NOT NULL DEFAULT 1,
  is_active                BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at               TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at               TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by               TEXT      NOT NULL,
  UNIQUE (service_name)
);

CREATE INDEX IF NOT EXISTS ix_streaming_data_contracts_active_service
  ON streaming_data_contracts (service_name, is_active);

COMMENT ON TABLE streaming_data_contracts IS
  'One row per service_name. Stores the JSON Schema contract for each '
  'upstream service that publishes to the shared SQS queue. The Cloud Function loads '
  'active contracts at startup and validates every incoming payload against the '
  'matching contract before forwarding to Pub/Sub / BigQuery.';

COMMENT ON COLUMN streaming_data_contracts.service_identifier_field IS
  'Payload field (dot-notation path) used to identify the originating service, '
  'e.g. ''source_service'' or ''event_type''.';
COMMENT ON COLUMN streaming_data_contracts.service_identifier_value IS
  'Expected value in service_identifier_field that maps this message to this service, '
  'e.g. ''ORDER'' or ''order-service''.';
COMMENT ON COLUMN streaming_data_contracts.contract_schema IS
  'JSON Schema (draft-07) defining the expected payload structure: required fields, '
  'types, optional fields, and value constraints.';
COMMENT ON COLUMN streaming_data_contracts.version IS
  'Increments on each contract update. Used for audit and cache invalidation.';
COMMENT ON COLUMN streaming_data_contracts.is_active IS
  'FALSE after the pipeline is destroyed or the contract is explicitly retired. '
  'Inactive contracts are not loaded by the Cloud Function.';

-- =============================================================================
-- Batch pipeline tables  (batch_ prefix)
-- =============================================================================

CREATE TABLE IF NOT EXISTS batch_destination (
  destination_id  UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  env_id          UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name            TEXT      NOT NULL,
  destination_type TEXT     NOT NULL DEFAULT 'BigQuery',
  target_project  TEXT,
  target_region   TEXT      NOT NULL DEFAULT 'asia-south1',
  use_source_schema_names BOOL NOT NULL DEFAULT TRUE,
  target_dataset  TEXT,
  target_staging_dataset TEXT,
  target_config   JSONB     NOT NULL DEFAULT '{}'::jsonb,
  is_validated    BOOL      NOT NULL DEFAULT FALSE,
  status          TEXT      NOT NULL DEFAULT 'active',
  created_at      TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at      TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by      TEXT      NOT NULL,
  CONSTRAINT batch_destination_env_type_target_key
    UNIQUE (env_id, name)
);

CREATE TABLE IF NOT EXISTS batch_connectors (
  batch_connector_id   UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  env_id               UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name                 TEXT      NOT NULL,
  batch_connector_type TEXT      NOT NULL
    CHECK (batch_connector_type IN ('rdbms', 'google_sheets', 'google_drive', 'aws_s3', 'webhook_landing')),
  credential_ref       TEXT,
  validation_status    TEXT      NOT NULL DEFAULT 'not_validated'
    CHECK (validation_status IN ('not_validated', 'valid', 'invalid')),
  status               TEXT      NOT NULL DEFAULT 'active'
    CHECK (status IN ('active', 'inactive')),
  created_at           TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at           TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by           TEXT      NOT NULL,
  UNIQUE (env_id, name)
);

CREATE INDEX IF NOT EXISTS ix_batch_connectors_env_type_status
  ON batch_connectors (env_id, batch_connector_type, status);

-- ---------------------------------------------------------------------------
-- Batch: reusable jump / bastion hosts for source DB access
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_jump_host (
  jump_host_id              UUID      PRIMARY KEY,
  env_id                    UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  name                      TEXT      NOT NULL,
  network_provider          TEXT      NOT NULL DEFAULT 'aws',
  network_region            TEXT      NOT NULL,
  network_account_id        TEXT,
  control_plane_auth_mode   TEXT      NOT NULL DEFAULT 'oidc_role',
  control_plane_role_arn    TEXT,
  host                      TEXT,
  port                      INT       NOT NULL DEFAULT 22,
  username                  TEXT      NOT NULL DEFAULT 'ec2-user',
  private_key_secret_ref    TEXT,
  instance_id               TEXT,
  instance_type             TEXT,
  vpc_id                    TEXT,
  subnet_id                 TEXT,
  security_group_id         TEXT,
  status                    TEXT      NOT NULL DEFAULT 'active',
  health_status             TEXT      NOT NULL DEFAULT 'unknown',
  notes                     TEXT,
  created_at                TIMESTAMP NOT NULL,
  updated_at                TIMESTAMP NOT NULL,
  created_by                TEXT      NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_jump_host_env_name
  ON batch_jump_host (env_id, name);

CREATE TABLE IF NOT EXISTS batch_jump_host_runtime_lease (
  lease_id        UUID      PRIMARY KEY,
  jump_host_id    UUID      NOT NULL REFERENCES batch_jump_host (jump_host_id) ON DELETE CASCADE,
  dag_id          TEXT      NOT NULL,
  dag_run_id      TEXT      NOT NULL,
  acquired_at     TIMESTAMP NOT NULL,
  heartbeat_at    TIMESTAMP NOT NULL,
  expires_at      TIMESTAMP NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_jump_host_runtime_lease_run
  ON batch_jump_host_runtime_lease (jump_host_id, dag_id, dag_run_id);

CREATE INDEX IF NOT EXISTS ix_batch_jump_host_runtime_lease_active
  ON batch_jump_host_runtime_lease (jump_host_id, expires_at);

-- ---------------------------------------------------------------------------
-- Batch: reusable source connector subtype details
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_rdbms_connector (
  batch_connector_id          UUID      PRIMARY KEY
    REFERENCES batch_connectors (batch_connector_id) ON DELETE CASCADE,
  db_type                     TEXT      NOT NULL CHECK (db_type IN ('mysql', 'postgres', 'mssql')),
  jdbc_url                    TEXT      NOT NULL,
  driver_class                TEXT      NOT NULL,   -- e.g. com.mysql.cj.jdbc.Driver
  driver_jar_gcs              TEXT      NOT NULL,   -- gs://bucket/jars/mysql-connector-j-8.jar
  username                    TEXT,                 -- plaintext only for dev; prefer secret_ref
  kms_key_ref                 TEXT,
  connection_mode             TEXT      NOT NULL DEFAULT 'ssh_tunnel',
  network_provider            TEXT,
  network_region              TEXT,
  network_account_id          TEXT,
  control_plane_auth_mode     TEXT      NOT NULL DEFAULT 'oidc_role',
  control_plane_role_arn      TEXT,
  jump_bastion_id             UUID      REFERENCES batch_jump_host (jump_host_id) ON DELETE SET NULL,
  jump_host                   TEXT,
  jump_port                   INT       NOT NULL DEFAULT 22,
  jump_user                   TEXT,
  jump_private_key_secret_ref TEXT,
  tunnel_target_host_override TEXT,
  tunnel_target_port_override INT,
  tunnel_connect_timeout_sec  INT       NOT NULL DEFAULT 15,
  tunnel_keepalive_sec        INT       NOT NULL DEFAULT 30
);

CREATE TABLE IF NOT EXISTS batch_google_sheets_connector (
  batch_connector_id UUID PRIMARY KEY
    REFERENCES batch_connectors (batch_connector_id) ON DELETE CASCADE,
  spreadsheet_id     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS batch_google_drive_connector (
  batch_connector_id UUID PRIMARY KEY
    REFERENCES batch_connectors (batch_connector_id) ON DELETE CASCADE,
  folder_id          TEXT NOT NULL
);

-- ---------------------------------------------------------------------------
-- Batch: one source-to-destination binding per pipeline
--
-- mapping_config contains options that apply to this pipeline's use of the
-- selected connector and destination. It must not contain reusable source
-- credentials/settings (those belong in batch_connectors and its subtype
-- tables) or per-table source/target mappings (those belong in
-- batch_table_config).
--
-- Example RDBMS/Sheets binding:
-- {
--   "use_source_schema_names": true,
--   "schema_evolution_mode": "FIXED"
-- }
--
-- Example Google Drive binding:
-- {
--   "use_source_schema_names": false,
--   "parent_bq_dataset": "drive_landing",
--   "schema_evolution_mode": "AUTO_OBJECTS_AND_COLUMNS"
-- }
--
-- parent_bq_dataset is a binding-wide default used by the Drive extraction
-- flow. Individual source objects can still override their target dataset and
-- table through batch_table_config.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_connection (
  connection_id      UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  pipeline_id        UUID      NOT NULL UNIQUE REFERENCES pipelines (pipeline_id) ON DELETE CASCADE,
  batch_connector_id UUID      NOT NULL REFERENCES batch_connectors (batch_connector_id),
  destination_id     UUID      NOT NULL REFERENCES batch_destination (destination_id),
  mapping_config     JSONB     NOT NULL DEFAULT '{}'::jsonb,
  status             TEXT      NOT NULL DEFAULT 'active'
    CHECK (status IN ('active', 'inactive')),
  created_at         TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at         TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by         TEXT      NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_batch_connection_destination_id
  ON batch_connection (destination_id);

CREATE INDEX IF NOT EXISTS ix_batch_connection_connector_id
  ON batch_connection (batch_connector_id);

CREATE OR REPLACE VIEW batch_connection_runtime AS
SELECT
  bc.connection_id,
  bc.pipeline_id,
  c.env_id,
  c.name,
  c.batch_connector_id,
  c.batch_connector_type,
  bc.destination_id,
  r.db_type,
  r.jdbc_url,
  r.driver_class,
  r.driver_jar_gcs,
  r.username,
  c.credential_ref AS secret_ref,
  r.kms_key_ref,
  r.connection_mode,
  r.network_provider,
  r.network_region,
  r.network_account_id,
  r.control_plane_auth_mode,
  r.control_plane_role_arn,
  r.jump_bastion_id,
  r.jump_host,
  r.jump_port,
  r.jump_user,
  r.jump_private_key_secret_ref,
  r.tunnel_target_host_override,
  r.tunnel_target_port_override,
  r.tunnel_connect_timeout_sec,
  r.tunnel_keepalive_sec,
  s.spreadsheet_id,
  d.folder_id,
  bc.mapping_config,
  bc.mapping_config ->> 'parent_bq_dataset' AS parent_bq_dataset,
  bc.status,
  (c.validation_status = 'valid') AS is_validated,
  bc.created_at,
  bc.updated_at,
  bc.created_by
FROM batch_connection bc
JOIN batch_connectors c
  ON c.batch_connector_id = bc.batch_connector_id
LEFT JOIN batch_rdbms_connector r
  ON r.batch_connector_id = c.batch_connector_id
LEFT JOIN batch_google_sheets_connector s
  ON s.batch_connector_id = c.batch_connector_id
LEFT JOIN batch_google_drive_connector d
  ON d.batch_connector_id = c.batch_connector_id;

-- ---------------------------------------------------------------------------
-- control_plane_runtime_config: env-scoped shared runtime settings.
-- Stores deployed service endpoints, bucket URIs, and other mutable runtime
-- values so batch, streaming, alerting, and DQ flows can resolve them from the
-- control plane instead of from service-specific env vars or Airflow vars.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS control_plane_runtime_config (
  env_id         UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  config_key     TEXT      NOT NULL,
  config_value   TEXT      NOT NULL,
  description    TEXT,
  created_at     TIMESTAMP NOT NULL,
  updated_at     TIMESTAMP NOT NULL,
  created_by     TEXT      NOT NULL,
  PRIMARY KEY (env_id, config_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_control_plane_runtime_config_env_key
  ON control_plane_runtime_config (env_id, config_key);

-- ---------------------------------------------------------------------------
-- batch_job: batch-specific pipeline child.
-- job_id = pipeline_id (same UUID, 1:1 with pipelines parent).
-- Auto-derived by the backend using UUID-v5; never created directly by users.
-- env_id is denormalised here to support the grouping-key unique index.
-- created_at / updated_at / created_by are also stored here for direct batch
-- job metadata updates and operational queries.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_job (
  job_id                     UUID    PRIMARY KEY
                               REFERENCES pipelines (pipeline_id) ON DELETE CASCADE,
  env_id                     UUID    NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  connection_name            TEXT    NOT NULL,
  -- load_type and schedule are nullable here: they serve as job-level defaults for any
  -- table that does not specify its own schedule/load_type.  The DAG generator groups
  -- tables by (effective_load_type, effective_schedule) and produces one DAG per group.
  load_type                  TEXT,                 -- FULL_LOAD | INCREMENTAL | NULL (per-table)
  schedule                   TEXT,                 -- default cron; per-table schedule overrides
  service_account            TEXT    NOT NULL,
  dataflow_region            TEXT    NOT NULL DEFAULT 'us-central1',
  temp_bucket                TEXT    NOT NULL,
  subnetwork                 TEXT,
  machine_type               TEXT    NOT NULL DEFAULT 'n2-standard-4',
  num_workers                INT     NOT NULL DEFAULT 2,
  max_workers                INT     NOT NULL DEFAULT 10,
  dataflow_template_gcs_path TEXT    NOT NULL,
  derived_dag_id_prefix      TEXT,                 -- base prefix; DAGs append _{load}_{sched}
  table_count                INT     NOT NULL DEFAULT 0,
  -- Routing threshold: tables with expected_data_size='small' use the Cloud
  -- Function extract path instead of Dataflow.  1 GiB default.
  small_table_threshold_bytes BIGINT NOT NULL DEFAULT 1073741824,
  auto_downgrade_enabled  BOOLEAN NOT NULL DEFAULT TRUE,
  active                     BOOLEAN NOT NULL DEFAULT TRUE,
  created_at                 TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at                 TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by                 TEXT
);

-- batch_job remains owned by one pipeline. Shared Airflow execution identity is
-- represented separately by batch_dag_group.

CREATE TABLE IF NOT EXISTS batch_dag_group (
  dag_group_id           UUID      PRIMARY KEY,
  env_id                 UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  destination_region     TEXT      NOT NULL,
  batch_connector_type   TEXT      NOT NULL
    CHECK (batch_connector_type IN ('rdbms', 'google_sheets', 'google_drive')),
  source_database        TEXT,
  schedule               TEXT      NOT NULL,
  load_type              TEXT      NOT NULL CHECK (load_type IN ('FULL_LOAD', 'INCREMENTAL')),
  derived_dag_id         TEXT      NOT NULL UNIQUE,
  active                 BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at             TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at             TIMESTAMP NOT NULL DEFAULT NOW(),
  CONSTRAINT chk_batch_dag_group_source_database
    CHECK (
      (batch_connector_type = 'rdbms' AND NULLIF(btrim(source_database), '') IS NOT NULL)
      OR
      (batch_connector_type <> 'rdbms' AND source_database IS NULL)
    )
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_dag_group_grouping_key
  ON batch_dag_group (
    env_id,
    destination_region,
    batch_connector_type,
    COALESCE(source_database, ''),
    schedule,
    load_type
  );

-- ---------------------------------------------------------------------------
-- batch_table_config: one row per source table + load_type.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_table_config (
  table_config_id         UUID    PRIMARY KEY,
  job_id                  UUID    NOT NULL REFERENCES batch_job (job_id) ON DELETE CASCADE,
  connection_id           UUID    NOT NULL REFERENCES batch_connection (connection_id),
  -- Source
  source_schema           TEXT,
  source_table            TEXT    NOT NULL,
  source_query_override   TEXT,
  source_config           JSONB   NOT NULL DEFAULT '{}'::jsonb,
  cell_range              TEXT,
  header_row_offset       INT     NOT NULL DEFAULT 0,
  named_range             TEXT,
  -- Target (BigQuery)
  target_project              TEXT    NOT NULL,
  target_dataset              TEXT    NOT NULL,
  target_table                TEXT    NOT NULL,
  target_staging_dataset      TEXT    NOT NULL DEFAULT 'work',
  target_staging_table        TEXT,           -- auto: <dataset>_<table>_stg when NULL
  -- Load strategy
  load_type               TEXT    NOT NULL,         -- FULL_LOAD | INCREMENTAL
  scd_type                TEXT,           -- SCD1 | SCD2 | NULL (NULL valid for FULL_LOAD)
  merge_key               TEXT,                     -- comma-separated PK columns
  -- Incremental watermark (INCREMENTAL only)
  incremental_column      TEXT,
  incremental_bq_aggr     TEXT,                     -- BQ aggregation expr for watermark
  incremental_default     TEXT,                     -- fallback when BQ target is empty
  -- SCD2 flag column names (SCD2 only) — store the column *names* used in the BQ target
  scd2_effective_from_col TEXT,
  scd2_effective_to_col   TEXT,
  scd2_is_current_col     TEXT,   -- BOOL: TRUE = latest version of this entity
  scd2_is_active_col      TEXT,   -- BOOL: FALSE = source record was deleted
  -- Filter (v2): arbitrary WHERE clause fragment applied to every run.
  -- May be used without incremental_column for configurable relative windows,
  -- e.g. "updated_at >= CURRENT_TIMESTAMP - INTERVAL '7 days'".
  filter_condition        TEXT,                     -- e.g. "status != 'deleted'"
  -- Dataflow overrides (fall back to batch_job defaults when NULL)
  num_workers_override    INT,
  machine_type_override   TEXT,
  -- Per-table schedule: overrides the job-level schedule default when set.
  -- DAG generator groups tables by (load_type, COALESCE(schedule, job.schedule))
  -- and emits one DAG per unique combination within a job.
  schedule                TEXT,     -- cron expression (NULL = inherit from batch_job.schedule)
  -- Routing: Cloud Function (small) vs Dataflow (large)
  expected_data_size      TEXT      NOT NULL DEFAULT 'large'
                            CHECK (expected_data_size IN ('small', 'large')),
  last_extracted_bytes    BIGINT,   -- bytes written to BQ staging on last successful run
  source_row_count        BIGINT,   -- live row count from source at last discovery
  source_estimated_bytes  BIGINT,   -- total on-disk bytes from source at last discovery
  active                  BOOLEAN   NOT NULL DEFAULT TRUE,
  created_at              TIMESTAMP NOT NULL,
  updated_at              TIMESTAMP NOT NULL,
  created_by              TEXT      NOT NULL,
  CONSTRAINT chk_batch_table_config_target_nonblank
    CHECK (
      btrim(target_project) <> ''
      AND btrim(target_dataset) <> ''
      AND btrim(target_table) <> ''
      AND btrim(target_staging_dataset) <> ''
    )
);

CREATE TABLE IF NOT EXISTS batch_dag_group_member (
  dag_group_id    UUID      NOT NULL REFERENCES batch_dag_group (dag_group_id) ON DELETE CASCADE,
  table_config_id UUID      NOT NULL REFERENCES batch_table_config (table_config_id) ON DELETE CASCADE,
  job_id          UUID      NOT NULL REFERENCES batch_job (job_id) ON DELETE CASCADE,
  joined_at       TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at      TIMESTAMP NOT NULL DEFAULT NOW(),
  PRIMARY KEY (dag_group_id, table_config_id),
  UNIQUE (table_config_id)
);

CREATE INDEX IF NOT EXISTS ix_batch_dag_group_member_job_id
  ON batch_dag_group_member (job_id);

CREATE TABLE IF NOT EXISTS drive_file_registry (
  file_registry_id  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
  batch_connector_id UUID       NOT NULL
    REFERENCES batch_google_drive_connector (batch_connector_id) ON DELETE CASCADE,
  drive_file_id     TEXT        NOT NULL,
  drive_file_url    TEXT,
  file_name         TEXT        NOT NULL,
  file_type         TEXT        NOT NULL,
  drive_parent_type TEXT        NOT NULL,
  sheet_name        TEXT,
  header_row_offset INT         NOT NULL DEFAULT 0,
  include           BOOL        NOT NULL DEFAULT TRUE,
  first_seen_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_extracted_at TIMESTAMPTZ,
  last_row_count    INT,
  last_bytes_written BIGINT,
  status            TEXT        NOT NULL DEFAULT 'active',
  created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_drive_file_registry_connector_file_sheet
  ON drive_file_registry (batch_connector_id, drive_file_id, COALESCE(sheet_name, ''));

-- Per-job uniqueness
-- Existing environments must drop the legacy 3-column index before this 4-column
-- definition can take effect:
-- DROP INDEX IF EXISTS ux_batch_table_config_job_src;
CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_table_config_job_src
  ON batch_table_config (job_id, source_schema, source_table, load_type);

-- Global uniqueness: one source table + load_type can only be actively configured
-- in ONE batch job at a time.
-- Existing environments must drop the legacy 3-column partial index first:
-- DROP INDEX IF EXISTS ux_batch_table_config_global_src;
CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_table_config_global_src
  ON batch_table_config (connection_id, source_schema, source_table, load_type)
  WHERE active = TRUE;

-- ---------------------------------------------------------------------------
-- batch_column_config: column-level metadata per source table.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_column_config (
  column_config_id   UUID      PRIMARY KEY,
  table_config_id    UUID      NOT NULL
                       REFERENCES batch_table_config (table_config_id) ON DELETE CASCADE,
  column_name        TEXT      NOT NULL,
  target_data_type   TEXT      NOT NULL,  -- STRING | INT64 | FLOAT64 | NUMERIC | BIGNUMERIC | BOOL | TIMESTAMP | DATE | DATETIME | BYTES
  is_primary_key     BOOLEAN   NOT NULL DEFAULT FALSE,
  is_nullable        BOOLEAN   NOT NULL DEFAULT TRUE,
  is_incremental_col BOOLEAN   NOT NULL DEFAULT FALSE,
  is_partition_key   BOOLEAN   NOT NULL DEFAULT FALSE,  -- [v2] BQ partition column
  is_active          BOOLEAN   NOT NULL DEFAULT TRUE,   -- [v2] FALSE = column deleted from source; skipped in SELECT + schema_sync
  include            BOOLEAN   NOT NULL DEFAULT TRUE,
  source_cast_expr   TEXT,               -- e.g. "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"
  column_order       INT       NOT NULL,
  created_at         TIMESTAMP NOT NULL,
  updated_at         TIMESTAMP NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_column_config_table_col
  ON batch_column_config (table_config_id, column_name);

-- ---------------------------------------------------------------------------
-- batch_schema_change_log: records every schema drift event detected during
-- the schema_sync task.  One row per column-level change per DAG run.  [v2]
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_schema_change_log (
  change_id         UUID      PRIMARY KEY,
  table_config_id   UUID      REFERENCES batch_table_config (table_config_id) ON DELETE CASCADE,
  dag_run_id        TEXT,
  column_name       TEXT      NOT NULL,
  change_type       TEXT      NOT NULL,  -- 'added' | 'removed' | 'type_changed'
  old_bq_type       TEXT,
  new_bq_type       TEXT,
  detected_at       TIMESTAMP NOT NULL DEFAULT NOW(),
  acknowledged_at   TIMESTAMP,
  acknowledged_by   TEXT
);

CREATE INDEX IF NOT EXISTS ix_batch_schema_change_log_table
  ON batch_schema_change_log (table_config_id, detected_at DESC);

-- ---------------------------------------------------------------------------
-- streaming_schema_change_log: records every schema drift event detected for
-- streaming pipelines.  Written by the Dataflow job (Plan A background poll)
-- and by the backend contracts-sync endpoint (Plan B GitHub Action trigger).
-- One row per column-level change per contract version change.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS streaming_schema_change_log (
  change_id        UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  pipeline_id      UUID      NOT NULL
                     REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  service_name     TEXT      NOT NULL,
  contract_id      UUID      REFERENCES streaming_data_contracts (contract_id),
  old_version      INT,
  new_version      INT,
  column_name      TEXT      NOT NULL,
  change_type      TEXT      NOT NULL,  -- 'added' | 'removed' | 'type_changed'
  old_schema_type  TEXT,
  new_schema_type  TEXT,
  bq_alter_applied BOOLEAN   NOT NULL DEFAULT FALSE,
  detected_at      TIMESTAMP NOT NULL DEFAULT NOW(),
  acknowledged_at  TIMESTAMP,
  acknowledged_by  TEXT
);

CREATE INDEX IF NOT EXISTS ix_streaming_schema_change_log_pipeline
  ON streaming_schema_change_log (pipeline_id, detected_at DESC);

-- ---------------------------------------------------------------------------
-- batch_run_log: per-task execution audit (written by Airflow tasks).
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_run_log (
  run_log_id        UUID      PRIMARY KEY,
  table_config_id   UUID      REFERENCES batch_table_config (table_config_id) ON DELETE SET NULL,
  dag_id            TEXT      NOT NULL,
  task_id           TEXT      NOT NULL,
  dag_run_id        TEXT      NOT NULL,
  start_time        TIMESTAMP,
  end_time          TIMESTAMP,
  duration_seconds  INT,
  status            TEXT,     -- success | failed | skipped
  rows_extracted    BIGINT,
  rows_upserted     BIGINT,
  bytes_loaded      BIGINT,   -- measured bytes written to BQ staging / loaded by this task
  watermark_used    TEXT,
  error_message     TEXT,
  triggered_by      TEXT,     -- [v2] 'schedule' | 'manual_full' | 'manual_incremental'
  filter_applied    TEXT,     -- [v2] snapshot of filter_condition used in this run
  temp_dag_id       TEXT,     -- [v2] name of temp on-demand DAG (manual runs only)
  created_at        TIMESTAMP NOT NULL
);

CREATE INDEX IF NOT EXISTS ix_batch_run_log_table_config ON batch_run_log (table_config_id);
CREATE INDEX IF NOT EXISTS ix_batch_run_log_dag_run      ON batch_run_log (dag_id, dag_run_id);

-- ---------------------------------------------------------------------------
-- batch_target_state: current operational state per BigQuery target table.
-- Stores write-lock ownership and one-time bootstrap readiness in-place.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_target_state (
  target_state_id           UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  target_project                TEXT      NOT NULL,
  target_dataset                TEXT      NOT NULL,
  target_table                  TEXT      NOT NULL,
  target_key                TEXT      NOT NULL,
  target_staging_dataset        TEXT,
  target_staging_table          TEXT,
  active_lock               BOOLEAN   NOT NULL DEFAULT FALSE,
  active_table_config_id    UUID      REFERENCES batch_table_config (table_config_id) ON DELETE SET NULL,
  active_load_type          TEXT,
  active_dag_id             TEXT,
  active_dag_run_id         TEXT,
  active_task_id            TEXT,
  lock_acquired_at          TIMESTAMP,
  lock_heartbeat_at         TIMESTAMP,
  bootstrap_required        BOOLEAN   NOT NULL DEFAULT FALSE,
  bootstrap_table_config_id UUID      REFERENCES batch_table_config (table_config_id) ON DELETE SET NULL,
  bootstrap_status          TEXT      NOT NULL DEFAULT 'not_required'
                            CHECK (bootstrap_status IN ('not_required', 'pending', 'succeeded', 'failed')),
  bootstrap_satisfied_at    TIMESTAMP,
  last_error                TEXT,
  updated_at                TIMESTAMP NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_target_state_target
  ON batch_target_state (target_project, target_dataset, target_table);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_target_state_target_key
  ON batch_target_state (target_key);

-- ---------------------------------------------------------------------------
-- batch_type_map: source DB type → BigQuery type lookup.
-- Seeded by batch/dag_generator/samples/seed_batch_test_data.sql;
-- editable via admin UI for edge cases.
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS batch_type_map (
  type_map_id      SERIAL PRIMARY KEY,
  source_db_type   TEXT   NOT NULL,  -- mysql | postgres | mssql
  source_data_type TEXT   NOT NULL,
  bq_data_type     TEXT   NOT NULL,
  bq_staging_data_type TEXT,
  snowflake_data_type TEXT,
  redshift_data_type  TEXT,
  notes            TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_batch_type_map
  ON batch_type_map (source_db_type, source_data_type);

-- =============================================================================
-- Comments
-- =============================================================================

COMMENT ON TABLE environments IS 'Separate dev/stage/prod and map to cloud projects.';
COMMENT ON COLUMN environments.gcp_project_id IS 'Target GCP project.';
COMMENT ON COLUMN environments.default_network IS 'Default VPC or subnet reference.';

COMMENT ON TABLE pipelines IS 'Shared parent for all pipeline types. Holds lifecycle state, name, and ownership. Type-specific children (streaming_pipelines, batch_job) extend this with their own fields using the same UUID as their PK.';
COMMENT ON COLUMN pipelines.pipeline_type IS 'streaming | batch.';
COMMENT ON COLUMN pipelines.state IS 'draft | active | paused | deleted.';

COMMENT ON TABLE streaming_connectors IS 'Reusable source/sink connector definitions for streaming pipelines.';
COMMENT ON COLUMN streaming_connectors.type IS 'e.g. aws_sqs_source, gcp_pubsub_sink, gcp_bq_sink.';
COMMENT ON COLUMN streaming_connectors.config IS
  'Source-type-specific config JSON. For aws_sqs_source, the full set of supported keys is:
   {
     "queue_url":            "https://sqs.<region>.amazonaws.com/<acct>/<queue>",
     "aws_region":           "eu-north-1",
     "batch_size":           10,      -- SQS MaxNumberOfMessages (1-10); default 10
     "wait_time_seconds":    5,       -- SQS WaitTimeSeconds for long polling; default 5
     "visibility_timeout":   120      -- SQS VisibilityTimeout in seconds; default 120
   }
   For gcp_pubsub_sink: {"topic": "<name>", "project_id": "<project>"}
   For gcp_bq_sink:     {"project_id": "…", "dataset_id": "…", "table_id": "…"}
   Connector-specific tuning params (batch_size, timeouts) live here, not in
   streaming_pipeline_schedule, so they stay relevant if the source type changes.';
COMMENT ON COLUMN streaming_connectors.payload_encryption_mode IS 'none | app_encrypted | kms_encrypted.';

COMMENT ON TABLE streaming_pipelines IS 'Streaming-specific extension. Joined with pipelines for name, state, env, ownership.';
COMMENT ON COLUMN streaming_pipelines.pipeline_id IS 'PK and FK to pipelines.pipeline_id (1:1).';

COMMENT ON TABLE streaming_pipeline_policy IS 'Exactly-once, dedupe, and event identity configuration.';
COMMENT ON COLUMN streaming_pipeline_policy.event_id_path IS 'JSON paths that form the composite event identity and dedupe key. Example: ARRAY[''event_source.name'', ''event_config.pk'', ''id''].';
COMMENT ON COLUMN streaming_pipeline_policy.event_time_path IS 'JSON path used to extract event time for dedupe-window checks. Example: ''event_metadata.event_time'' or ''$.event_metadata.event_time''.';
COMMENT ON COLUMN streaming_pipeline_policy.dedupe_window_seconds IS 'Event-time lookback window for event_id checks against streaming_event_log rows where status = ''sent''.';
COMMENT ON COLUMN streaming_pipeline_policy.event_id_strategy IS 'e.g. sha256(payload+keys), uuid_v7.';

COMMENT ON TABLE streaming_pipeline_schedule IS 'Scheduling, phase timing, and event_log retention policy.';
COMMENT ON COLUMN streaming_pipeline_schedule.scheduler_cron IS 'Raw Cloud Scheduler cron expression, e.g. "*/25 * * * *". schedule_minutes is derived from this when present; either field can be used to set up the schedule.';
COMMENT ON COLUMN streaming_pipeline_schedule.schedule_minutes IS 'Polling interval in minutes, derived from scheduler_cron or supplied directly.';
COMMENT ON COLUMN streaming_pipeline_schedule.phase_a_seconds IS 'Duration for Phase A overlap checks and drain.';
COMMENT ON COLUMN streaming_pipeline_schedule.phase_c_seconds IS 'Duration for Phase C safe shutdown.';
COMMENT ON COLUMN streaming_pipeline_schedule.instance_check_interval_seconds IS 'How often the Cloud Function checks for competing instances (Phase A interval).';
COMMENT ON COLUMN streaming_pipeline_schedule.pending_batch_size IS 'Max pending events fetched per batch from streaming_event_log.';

COMMENT ON TABLE streaming_pipeline_scaling_policy IS 'Thresholds to enable Pub/Sub or Dataflow routing at higher volume.';

COMMENT ON TABLE streaming_pipeline_sinks IS 'One or more sinks per pipeline (e.g. pubsub + bigquery).';
COMMENT ON COLUMN streaming_pipeline_sinks.sink_type IS 'pubsub | bigquery_storage_write.';
COMMENT ON COLUMN streaming_pipeline_sinks.transformations IS 'JSON object of sink-local transformations, e.g. {"apply_flattening": true, "field_mappings": {"target_col": "$.payload.path"}}.';

COMMENT ON TABLE streaming_pipeline_runtime IS 'Resolved runtime resources bound after deployment.';
COMMENT ON COLUMN streaming_pipeline_runtime.pubsub_topic IS 'Canonical system-managed relay Pub/Sub topic for Dataflow mode; user Pub/Sub sinks live in streaming_pipeline_sinks.';
COMMENT ON COLUMN streaming_pipeline_runtime.pubsub_subscription IS 'Canonical system-managed relay Pub/Sub subscription consumed by the Dataflow job.';
COMMENT ON COLUMN streaming_pipeline_runtime.dataflow_job_id IS 'Running Dataflow job id.';
COMMENT ON COLUMN streaming_pipeline_runtime.service_account_email IS 'Runtime identity.';

COMMENT ON TABLE streaming_transforms IS 'Optional transformation definitions (pass_through, udf, beam_transform).';

COMMENT ON TABLE deployments IS 'SCD2 deployment history. Each successful deploy creates a new current version; previous version gets effective_to stamped and is_current=FALSE. Covers both streaming and batch pipelines.';
COMMENT ON COLUMN deployments.config_version IS 'Incremental version counter per pipeline.';
COMMENT ON COLUMN deployments.desired_spec_snapshot IS
$$Universal pipeline deployment spec — shape varies by pipeline_type.

Streaming example:
{
  "stage": "COMPLETED",
  "pipeline_type": "streaming",
  "pipeline_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "pipeline_name": "default-pipeline",
  "infra": {
    "project_id": "my-gcp-project",
    "region": "us-central1",
    "location": "us-central1",
    "vpc_name": "streaming-vpc",
    "subnet_name": "streaming-subnet",
    "cloudsql_instance_name": "my-gcp-project:us-central1:streaming-sql",
    "cloudsql_private_ip": "10.0.0.5"
  },
  "scheduler": {
    "scheduler_job_name": "my-proj-event-streaming-platform-scheduler",
    "scheduler_url": "projects/my-gcp-project/locations/us-central1/jobs/my-proj-event-streaming-platform-scheduler",
    "scheduler_cron": "*/5 * * * *",
    "scheduler_timezone": "UTC",
    "scheduler_enabled": true,
    "scheduler_paused": false
  },
  "streaming": {
    "function_name": "my-proj-event-streaming-platform-fn",
    "orchestrator_service_name": "my-proj-orchestrator",
    "orchestrator_url": "https://my-proj-orchestrator-abc123-uc.a.run.app"
  },
  "batch": null
}

Batch example:
{
  "stage": "COMPLETED",
  "pipeline_type": "batch",
  "pipeline_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "pipeline_name": "orders-batch-daily",
  "infra": {
    "project_id": "my-gcp-project",
    "region": "us-central1",
    "dataflow_region": "us-central1"
  },
  "scheduler": null,
  "streaming": null,
  "batch": {
    "dag_id": "batch_incremental_daily_0200",
    "dag_id_prefix": "batch_incremental_daily_0200",
    "load_type": "INCREMENTAL",
    "schedule": "0 2 * * *",
    "dataflow_region": "us-central1",
    "tables": [
      {"source_schema": "orders_db", "source_table": "orders"},
      {"source_schema": "orders_db", "source_table": "customers"}
    ]
  }
}

Keys always present: stage, pipeline_type, pipeline_id, pipeline_name, infra.
Mutually exclusive sections: streaming XOR batch is non-null depending on pipeline_type.
scheduler is null when scheduler_enabled=false or for batch pipelines.
$$;
COMMENT ON COLUMN deployments.status IS 'running | succeeded | failed | rolled_back.';
COMMENT ON COLUMN deployments.effective_from IS 'Timestamp when this deployment became the active version (set on SUCCEEDED). NULL for failed/in-progress deployments.';
COMMENT ON COLUMN deployments.effective_to IS 'Timestamp when this version was superseded by a newer successful deployment. NULL = still the current version.';
COMMENT ON COLUMN deployments.is_current IS 'TRUE for exactly one row per pipeline_id — the most recent successfully deployed spec. Used by scheduler_manager and rollback logic.';

COMMENT ON TABLE audit_log IS 'Config change and operational action log. Shared by all pipeline types.';
COMMENT ON COLUMN audit_log.entity_type IS 'e.g. pipelines, streaming_connectors, batch_table_config.';
COMMENT ON COLUMN audit_log.entity_key IS 'Text identifier for audited entities that are not UUID-backed.';
COMMENT ON COLUMN audit_log.action IS 'create | update | delete | deploy | pause.';

COMMENT ON TABLE batch_connectors IS 'Reusable connector-agnostic batch source identities. Type-specific settings live in one-to-one subtype tables.';
COMMENT ON COLUMN batch_connectors.batch_connector_type IS 'rdbms | google_sheets | google_drive | aws_s3 | webhook_landing.';
COMMENT ON COLUMN batch_connectors.credential_ref IS 'Secret Manager reference shared by all pipeline bindings that reuse this source.';

COMMENT ON TABLE batch_rdbms_connector IS 'Reusable RDBMS-specific connection and network settings.';
COMMENT ON TABLE batch_google_sheets_connector IS 'Reusable Google Sheets source settings.';
COMMENT ON TABLE batch_google_drive_connector IS 'Reusable Google Drive source settings.';
COMMENT ON TABLE batch_connection IS 'Exactly one reusable source connector to destination binding for one batch pipeline.';
COMMENT ON COLUMN batch_connection.pipeline_id IS 'Unique owning batch pipeline; a pipeline has exactly one source and one destination.';
COMMENT ON COLUMN batch_connection.mapping_config IS $$
Binding-wide JSON options describing how this pipeline uses its selected source
connector and destination. This is not a credential/configuration store and is
not the location for individual table, sheet, file, column, or target-table
mappings.

Reusable source identity, credentials, JDBC/network settings, spreadsheet ID,
and Drive folder ID belong in batch_connectors and the source subtype tables.
Per-source-object extraction and target settings belong in batch_table_config.

Recognized examples:
  {"use_source_schema_names": true, "schema_evolution_mode": "FIXED"}
  {"use_source_schema_names": false, "parent_bq_dataset": "drive_landing",
   "schema_evolution_mode": "AUTO_OBJECTS_AND_COLUMNS"}

use_source_schema_names is a pipeline preference for deriving target datasets
from source schemas. parent_bq_dataset is a Google Drive binding-wide default
consumed by the Drive discovery/extraction flow. schema_evolution_mode controls
whether drift is only audited (FIXED), new columns are included
(AUTO_COLUMNS_ONLY), or new source objects and columns are included
(AUTO_OBJECTS_AND_COLUMNS). Defaults are FIXED for RDBMS, AUTO_COLUMNS_ONLY for
Google Sheets, and AUTO_OBJECTS_AND_COLUMNS for Google Drive. Google Sheets
does not support AUTO_OBJECTS_AND_COLUMNS because one configured tab is one
source object. New keys should only be added when they apply to the whole
connector-to-destination binding.
$$;
COMMENT ON TABLE batch_destination IS 'Reusable target destinations for batch pipelines. BigQuery destinations store project/region and schema-mapping preference; per-source-schema target and staging datasets live in batch_table_config.';
COMMENT ON COLUMN batch_destination.target_region IS 'BigQuery dataset location/region used when creating per-schema target and staging datasets.';
COMMENT ON COLUMN batch_destination.use_source_schema_names IS 'TRUE = default target dataset per table to its source_schema and staging dataset to <source_schema>_stg. FALSE = UI collects per-source-schema target dataset names.';
COMMENT ON COLUMN batch_destination.is_validated IS 'TRUE once the destination target has been confirmed accessible. Reset to FALSE on target metadata update.';

COMMENT ON COLUMN streaming_connectors.is_validated IS 'TRUE once the connector has been successfully tested via POST .../validate. Reset to FALSE when config is changed.';

COMMENT ON TABLE batch_job IS 'Pipeline-owned batch configuration extension. job_id = pipelines.pipeline_id (1:1); shared Airflow execution grouping belongs to batch_dag_group.';
COMMENT ON COLUMN batch_job.job_id IS 'PK and FK to pipelines.pipeline_id. This identity remains stable when table configurations move between shared DAG groups.';
COMMENT ON COLUMN batch_job.connection_name IS 'Legacy display/default connector name retained for compatibility; authoritative connector identity is batch_connection.batch_connector_id.';
COMMENT ON COLUMN batch_job.env_id IS 'Denormalised from pipelines for operational queries and DAG-group reconciliation.';
COMMENT ON COLUMN batch_job.derived_dag_id_prefix IS 'Airflow DAG ID prefix, e.g. batch_incremental_daily_0200.';
COMMENT ON COLUMN batch_job.active IS 'Whether this job is included in the next DAG generation run.';
COMMENT ON COLUMN batch_job.small_table_threshold_bytes IS 'Byte threshold below which a table uses the Cloud Function extract path instead of Dataflow. Per-table expected_data_size overrides routing; this value is the cutoff for auto-upgrade/downgrade decisions. Default 1 GiB.';
COMMENT ON COLUMN batch_job.auto_downgrade_enabled IS 'When TRUE, successful Dataflow size checks may flip expected_data_size from large to small after enough below-threshold observations. Set FALSE to keep manually configured large/Dataflow tables from auto-downgrading.';
COMMENT ON TABLE batch_dag_group IS 'Shared Airflow execution group keyed by (env_id, destination_region, connector_type, source_database for RDBMS, schedule, load_type). It does not own pipelines.';
COMMENT ON TABLE batch_dag_group_member IS 'Links each pipeline-owned table configuration to exactly one current shared DAG group. job_id preserves pipeline ownership and supports reconciliation.';
COMMENT ON TABLE control_plane_runtime_config IS 'Environment-scoped shared runtime metadata such as service URLs, bucket URIs, and deployment outputs. Intended for batch, streaming, alerting, and DQ runtimes.';
COMMENT ON COLUMN control_plane_runtime_config.config_key IS 'Stable runtime setting key, e.g. composer_dags_bucket, scheduler_job_name, or alert_webhook_url. Cloud Function calls from DAGs use platform_config.api_gateway_url, not direct CF URLs.';
COMMENT ON COLUMN batch_connection.destination_id IS 'Required reusable destination selected for this pipeline-owned source-to-destination binding.';

COMMENT ON TABLE batch_table_config IS 'One row per source table and load_type in the batch pipeline. Allows the same source table to have distinct FULL_LOAD and INCREMENTAL configs.';
COMMENT ON COLUMN batch_table_config.scd_type IS 'SCD1 = upsert/overwrite. SCD2 = history-preserving (INCREMENTAL only). NULL for FULL_LOAD.';
COMMENT ON COLUMN batch_table_config.merge_key IS 'Comma-separated PK column names used in the BigQuery MERGE statement.';
COMMENT ON COLUMN batch_table_config.incremental_bq_aggr IS 'BQ expression to compute watermark, e.g. FORMAT_DATETIME(''%Y%m%d%H%M'',MAX(updated_at)).';
COMMENT ON COLUMN batch_table_config.incremental_default IS 'Fallback watermark when the BQ target table is empty.';
COMMENT ON COLUMN batch_table_config.scd2_is_current_col IS 'Column name in BQ target for is_current flag. TRUE = latest version of this entity.';
COMMENT ON COLUMN batch_table_config.scd2_is_active_col IS 'Column name in BQ target for is_active flag. FALSE = source record was soft-deleted.';
COMMENT ON COLUMN batch_table_config.expected_data_size IS 'Routing hint: small = use Cloud Function extract; large = use Dataflow. Auto-updated when actual extracted bytes crosses the job-level threshold.';
COMMENT ON COLUMN batch_table_config.last_extracted_bytes IS 'Bytes written to BQ staging on the most recent successful extract. Used for auto-upgrade/downgrade routing decisions.';

COMMENT ON COLUMN batch_table_config.filter_condition IS '[v2] Optional WHERE clause fragment injected into every extract query. Validated at save time (no subqueries, no semicolons).';

COMMENT ON TABLE batch_column_config IS 'Column-level metadata used to build SELECT lists and BQ MERGE schema JSON.';
COMMENT ON COLUMN batch_column_config.target_data_type IS 'Configured destination data type used for schema sync and target writes.';
COMMENT ON COLUMN batch_column_config.source_cast_expr IS 'Source-side cast expression, e.g. DATE_FORMAT(%s,''%%Y-%%m-%%d %%H:%%i:%%s'').';
COMMENT ON COLUMN batch_column_config.is_incremental_col IS 'Marks the watermark column for incremental loads.';
COMMENT ON COLUMN batch_column_config.is_partition_key IS '[v2] TRUE = this column is the BQ partition key. Shown in UI column metadata panel.';
COMMENT ON COLUMN batch_column_config.is_active IS '[v2] FALSE = column was removed from the source table. Excluded from SELECT and schema_sync; column is never dropped from BQ.';

COMMENT ON TABLE batch_schema_change_log IS '[v2] Audit log of schema drift events detected during the schema_sync task. One row per column change per DAG run.';
COMMENT ON COLUMN batch_schema_change_log.change_type IS '''added'' | ''removed'' | ''type_changed''.';

COMMENT ON TABLE batch_run_log IS 'Per-task execution audit written by Airflow tasks via dag_util.log_run_to_postgres().';
COMMENT ON COLUMN batch_run_log.watermark_used IS 'Watermark value passed to the Dataflow extract query.';
COMMENT ON COLUMN batch_run_log.bytes_loaded IS 'Measured bytes loaded or written by the task, typically the BQ staging-table size captured by size_check or the small-extractor CF.';
COMMENT ON COLUMN batch_run_log.triggered_by IS '[v2] How the run was initiated: ''schedule'' | ''manual_full'' | ''manual_incremental''.';
COMMENT ON COLUMN batch_run_log.filter_applied IS '[v2] Snapshot of filter_condition injected into the extract query for this run.';
COMMENT ON COLUMN batch_run_log.temp_dag_id IS '[v2] Name of the temporary on-demand DAG that was created and deleted for manual runs.';

COMMENT ON TABLE batch_target_state IS 'Latest-state operational metadata for each BigQuery batch target. Used for target-level write locking and bootstrap readiness. Not a run-history table.';
COMMENT ON COLUMN batch_target_state.target_state_id IS 'Stable surrogate key for this target-state row.';
COMMENT ON COLUMN batch_target_state.target_project IS 'BigQuery project of the final target table protected by this state row.';
COMMENT ON COLUMN batch_target_state.target_dataset IS 'BigQuery dataset of the final target table protected by this state row.';
COMMENT ON COLUMN batch_target_state.target_table IS 'BigQuery target table name protected by this state row.';
COMMENT ON COLUMN batch_target_state.target_key IS 'Deterministic identifier derived from the target table identity as project.dataset.table.';
COMMENT ON COLUMN batch_target_state.target_staging_dataset IS 'Most recently observed staging dataset used when loading this target.';
COMMENT ON COLUMN batch_target_state.target_staging_table IS 'Most recently observed staging table used when loading this target.';
COMMENT ON COLUMN batch_target_state.active_lock IS 'TRUE when a batch run currently owns the target table for write operations.';
COMMENT ON COLUMN batch_target_state.active_table_config_id IS 'batch_table_config row that currently holds the target write lock.';
COMMENT ON COLUMN batch_target_state.active_load_type IS 'Load mode of the current lock holder: FULL_LOAD or INCREMENTAL.';
COMMENT ON COLUMN batch_target_state.active_dag_id IS 'Airflow DAG id of the run that currently holds the target write lock.';
COMMENT ON COLUMN batch_target_state.active_dag_run_id IS 'Airflow dag_run_id of the run that currently holds the target write lock.';
COMMENT ON COLUMN batch_target_state.active_task_id IS 'Airflow task id that most recently acquired the target write lock.';
COMMENT ON COLUMN batch_target_state.lock_acquired_at IS 'Timestamp when the current target write lock was acquired.';
COMMENT ON COLUMN batch_target_state.lock_heartbeat_at IS 'Last timestamp when the active lock holder refreshed this row while owning the lock.';
COMMENT ON COLUMN batch_target_state.bootstrap_required IS 'TRUE when this target requires a one-time FULL_LOAD bootstrap before incremental runs may proceed.';
COMMENT ON COLUMN batch_target_state.bootstrap_table_config_id IS 'batch_table_config row responsible for satisfying the one-time bootstrap requirement.';
COMMENT ON COLUMN batch_target_state.bootstrap_status IS 'Current bootstrap readiness state: not_required, pending, succeeded, or failed.';
COMMENT ON COLUMN batch_target_state.bootstrap_satisfied_at IS 'Timestamp when the one-time bootstrap was last marked successful.';
COMMENT ON COLUMN batch_target_state.last_error IS 'Latest guard or bootstrap error message recorded for operator visibility.';
COMMENT ON COLUMN batch_target_state.updated_at IS 'Timestamp of the most recent state update for this target.';

COMMENT ON TABLE batch_type_map IS 'Source DB type → BigQuery type mapping. Seeded at init; editable via admin UI.';
COMMENT ON COLUMN batch_type_map.source_db_type IS 'mysql | postgres | mssql.';
COMMENT ON COLUMN batch_type_map.bq_data_type IS 'Final BigQuery target type.';
COMMENT ON COLUMN batch_type_map.bq_staging_data_type IS 'BigQuery staging type. Timestamp/date-like fields stay STRING in staging and are cast into target types on target writes.';
COMMENT ON COLUMN batch_type_map.snowflake_data_type IS 'Optional warehouse mapping for Snowflake target type.';
COMMENT ON COLUMN batch_type_map.redshift_data_type IS 'Optional warehouse mapping for Redshift target type.';
COMMENT ON COLUMN batch_type_map.notes IS 'Describes special handling, e.g. the cast expression hint for date types.';

-- =============================================================================
-- Data Quality (DQ) framework tables  [v3 redesign]
-- =============================================================================
-- Design rules:
--   • dq_rule_catalog  — platform-managed catalog of rule types (seeded at init).
--   • dq_rule_mapping  — user-defined bindings of a rule to a scope.
--   • dq_run_log       — one record per rule execution (SP call or Python fn call).
--
-- Scope: exactly one of (streaming_pipeline_id, table_config_id) must be set.
--   • streaming_pipeline_id — rule applies to a streaming pipeline's events.
--   • table_config_id       — rule applies to a specific batch source table.
--
-- Dataset-level scope removed in v3. All rules are pipeline- or table-scoped.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- dq_rule_catalog — platform-managed catalog of available rule types.
-- ---------------------------------------------------------------------------

CREATE TABLE dq_rule_catalog (
  rule_id                UUID      PRIMARY KEY,
  rule_name              TEXT      NOT NULL,   -- human label, e.g. "Not Null", "Range Check"
  rule_level             TEXT      NOT NULL    -- 'column' | 'table'
                           CHECK (rule_level IN ('column', 'table')),
  description            TEXT,
  rule_fn_name           TEXT,                 -- Python method name in DQRules class (streaming dispatch)
  stored_procedure_name  TEXT,                 -- BQ SP function name only, e.g. 'SpColumnValuesNullCheck'
                                               -- (no dataset prefix — resolved at runtime as {dq_dataset}.{name})
  config_schema          JSONB,                -- JSON Schema for rule config; used by UI to render config form
  job_type               TEXT      NOT NULL DEFAULT 'both'
                           CHECK (job_type IN ('streaming', 'batch', 'both')),
  created_at             TIMESTAMP NOT NULL,
  created_by             TEXT      NOT NULL,
  CONSTRAINT chk_rule_fn_or_sp CHECK (
    rule_fn_name IS NOT NULL OR stored_procedure_name IS NOT NULL
  )
);

CREATE UNIQUE INDEX ux_dq_rule_catalog_name ON dq_rule_catalog (rule_name);

-- ---------------------------------------------------------------------------
-- dq_rule_mapping — user-defined rule-to-scope bindings.
-- ---------------------------------------------------------------------------

CREATE TABLE dq_rule_mapping (
  mapping_id              UUID      PRIMARY KEY,
  rule_id                 UUID      NOT NULL REFERENCES dq_rule_catalog (rule_id) ON DELETE CASCADE,

  -- Scope: exactly one must be set
  streaming_pipeline_id   UUID      REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  table_config_id         UUID      REFERENCES batch_table_config  (table_config_id) ON DELETE CASCADE,

  -- Column targeting
  -- streaming: column_name (field path from contract schema) — REQUIRED for streaming rules
  -- batch:     column_config_id (FK to batch_column_config)  — REQUIRED for batch rules
  column_name             TEXT,
  column_config_id        UUID      REFERENCES batch_column_config (column_config_id) ON DELETE CASCADE,

  -- Rule configuration — whole JSON, passed as-is to Python fn or BQ SP.
  -- For composite-key post-load rules (e.g. uniqueness on multiple columns),
  -- column_name is NULL and the column set is declared here as {"columns": [...]}
  config                  JSONB     NOT NULL DEFAULT '{}',

  -- Execution phase for streaming pipelines:
  --   pre_load  — per-record Python DQ (StreamingDQHandler) before BQ write
  --   post_load — full-table BQ SP DQ (StreamingPostLoadDQRunner) after BQ write
  -- CF mode always uses pre_load. Batch rules always use post_load (SP execution).
  dq_phase                TEXT      NOT NULL DEFAULT 'pre_load'
                            CHECK (dq_phase IN ('pre_load', 'post_load')),

  -- Set TRUE when created automatically by PK/not-null auto-DQ logic (non-deletable in UI)
  auto_generated          BOOLEAN   NOT NULL DEFAULT FALSE,
  enabled                 BOOLEAN   NOT NULL DEFAULT TRUE,

  created_at              TIMESTAMP NOT NULL,
  created_by              TEXT      NOT NULL,
  updated_at              TIMESTAMP NOT NULL,
  updated_by              TEXT      NOT NULL,

  -- Exactly one scope: streaming_pipeline_id XOR table_config_id
  CONSTRAINT chk_dq_mapping_scope CHECK (
    (streaming_pipeline_id IS NOT NULL)::int + (table_config_id IS NOT NULL)::int = 1
  ),
  -- Streaming pre_load rules must target a specific contract field (column_name required).
  -- Post_load rules may be table-level or single-column; composite-key rules
  -- store {"columns": [...]} in config instead and leave column_name NULL.
  CONSTRAINT chk_streaming_requires_column_name CHECK (
    streaming_pipeline_id IS NULL
    OR dq_phase = 'post_load'
    OR column_name IS NOT NULL
  ),
  -- Batch rules always target a specific batch_column_config entry
  CONSTRAINT chk_batch_requires_column_config CHECK (
    table_config_id IS NULL OR column_config_id IS NOT NULL
  ),
  -- column_config_id is only valid in batch context
  CONSTRAINT chk_column_config_batch_only CHECK (
    column_config_id IS NULL OR table_config_id IS NOT NULL
  )
);

CREATE INDEX ix_dq_mapping_table_config
  ON dq_rule_mapping (table_config_id)
  WHERE table_config_id IS NOT NULL;

CREATE INDEX ix_dq_mapping_streaming_pipeline
  ON dq_rule_mapping (streaming_pipeline_id)
  WHERE streaming_pipeline_id IS NOT NULL;

CREATE INDEX ix_dq_mapping_streaming_phase
  ON dq_rule_mapping (streaming_pipeline_id, dq_phase)
  WHERE streaming_pipeline_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- Seed data — built-in rule types
-- ---------------------------------------------------------------------------

-- =============================================================================
-- DQ run log  (written by Python handler after each SP call / rule function call)
-- =============================================================================
-- One record per rule execution. Multiple records per pipeline run are expected.
-- Logging is done entirely by Python (BatchDQHandler / StreamingDQHandler) — BQ SPs
-- do not write here; they return results via OUT parameters instead.
-- =============================================================================

CREATE TABLE dq_run_log (
  dq_run_id             UUID      PRIMARY KEY,
  dq_rule_mapping_id    UUID      NOT NULL REFERENCES dq_rule_mapping (mapping_id) ON DELETE CASCADE,

  -- Denormalized scope for fast dashboard queries (derived from dq_rule_mapping)
  streaming_pipeline_id UUID      REFERENCES streaming_pipelines (pipeline_id) ON DELETE CASCADE,
  table_config_id       UUID      REFERENCES batch_table_config  (table_config_id) ON DELETE CASCADE,

  -- Run correlation (mutually exclusive — exactly one populated per row)
  streaming_run_id      TEXT,     -- CF instance_id (CF mode) OR Dataflow job ID (Dataflow streaming)
  dag_run_id            TEXT,     -- Airflow dag_run_id (batch only)

  -- Outcome
  rows_checked          BIGINT,
  rows_failed           BIGINT,
  pass_rate_pct         DOUBLE PRECISION,
  status                TEXT      NOT NULL   -- SUCCESS | FAILURE | ERROR
                          CHECK (status IN ('SUCCESS', 'FAILURE', 'ERROR')),
  status_message        TEXT,
  execution_ms          INT,
  view_name             TEXT,                -- BQ view created by SP for failed rows (batch only)
  executed_at           TIMESTAMP NOT NULL,

  -- dq_rule_mapping_id is already NOT NULL above
  -- Exactly one scope: streaming_pipeline_id XOR table_config_id
  CONSTRAINT chk_dq_run_log_scope CHECK (
    (streaming_pipeline_id IS NOT NULL)::int + (table_config_id IS NOT NULL)::int = 1
  ),
  -- For streaming runs, streaming_run_id must be populated
  CONSTRAINT chk_streaming_run_required CHECK (
    streaming_pipeline_id IS NULL OR streaming_run_id IS NOT NULL
  ),
  -- For batch runs, dag_run_id must be populated
  CONSTRAINT chk_batch_dag_run_required CHECK (
    table_config_id IS NULL OR dag_run_id IS NOT NULL
  )
);

CREATE INDEX ix_dq_run_log_mapping     ON dq_run_log (dq_rule_mapping_id);
CREATE INDEX ix_dq_run_log_pipeline    ON dq_run_log (streaming_pipeline_id) WHERE streaming_pipeline_id IS NOT NULL;
CREATE INDEX ix_dq_run_log_table       ON dq_run_log (table_config_id)       WHERE table_config_id IS NOT NULL;
CREATE INDEX ix_dq_run_log_executed_at ON dq_run_log (executed_at);

COMMENT ON TABLE dq_rule_catalog IS 'Platform-managed catalog of DQ rule types. Seeded at init; extended via admin UI.';
COMMENT ON COLUMN dq_rule_catalog.rule_fn_name IS 'Python method name in DQRules class used for streaming dispatch.';
COMMENT ON COLUMN dq_rule_catalog.stored_procedure_name IS 'BQ SP function name only (no dataset prefix). Resolved at runtime as {dq_dataset}.{stored_procedure_name}.';
COMMENT ON COLUMN dq_rule_catalog.config_schema IS 'JSON Schema for rule config; used by the UI to render the config form.';

COMMENT ON TABLE dq_rule_mapping IS 'User-defined DQ rule bindings. Exactly one of (streaming_pipeline_id, table_config_id) must be set.';
COMMENT ON COLUMN dq_rule_mapping.streaming_pipeline_id IS 'Scope: rule applies to events in this streaming pipeline.';
COMMENT ON COLUMN dq_rule_mapping.table_config_id IS 'Scope: rule applies to this specific batch source table.';
COMMENT ON COLUMN dq_rule_mapping.column_name IS 'Contract schema field path (streaming). Required when streaming_pipeline_id is set.';
COMMENT ON COLUMN dq_rule_mapping.column_config_id IS 'FK to batch_column_config (batch). Required when table_config_id is set.';
COMMENT ON COLUMN dq_rule_mapping.auto_generated IS 'TRUE = created automatically by PK/not-null auto-DQ logic; shown as non-deletable in UI.';

COMMENT ON TABLE dq_run_log IS 'One row per DQ rule execution (one SP call or Python fn call). Written by Python handler — not by BQ SPs.';
COMMENT ON COLUMN dq_run_log.streaming_run_id IS 'CF instance_id (CF streaming mode) or Dataflow job ID (Dataflow streaming mode). NULL for batch.';
COMMENT ON COLUMN dq_run_log.dag_run_id IS 'Airflow dag_run_id. NULL for streaming.';
COMMENT ON COLUMN dq_run_log.status IS 'SUCCESS = all rows pass; FAILURE = rule violations found; ERROR = infrastructure/runtime error.';
COMMENT ON COLUMN streaming_event_log.event_time IS 'Timestamp extracted from streaming_pipeline_policy.event_time_path; used by Dataflow dedupe window checks.';
COMMENT ON COLUMN streaming_event_log.dq_failures IS 'Pre-load DQ rule names that failed for this event. DQ failures do not change sent status; last_error may be DQ.';
-- =============================================================================
-- Pipeline alert configuration
-- =============================================================================

CREATE TABLE IF NOT EXISTS pipeline_alert_config (
  alert_id           UUID      PRIMARY KEY,
  pipeline_id        UUID      NOT NULL REFERENCES pipelines (pipeline_id) ON DELETE CASCADE,
  -- job_failure: auto-created at deploy; daily_summary: opt-in only.
  -- dq_failure_rate | no_events | lag_threshold | cost_spike: future opt-in.
  alert_type         TEXT      NOT NULL
                       CHECK (alert_type IN ('job_failure','daily_summary','dq_failure_rate','no_events','lag_threshold','cost_spike','schema_drift')),
  enabled            BOOL      NOT NULL DEFAULT TRUE,
  recipients         JSONB     NOT NULL DEFAULT '[]',   -- ["email1@example.com", ...]
  notification_groups JSONB    NOT NULL DEFAULT '[]',   -- [{"name": "Ops", "emails": [...]}]
  slack_webhook      TEXT,
  threshold          JSONB     NOT NULL DEFAULT '{}',   -- type-specific: {failure_rate_pct: 10} | {cost_usd: 1.5} | ...
  -- Only used when alert_type = 'daily_summary': cron for the report scheduler job.
  report_cron        TEXT,
  created_by         TEXT      NOT NULL,
  updated_at         TIMESTAMP NOT NULL,

  CONSTRAINT ux_pipeline_alert_type UNIQUE (pipeline_id, alert_type)
);

CREATE INDEX IF NOT EXISTS ix_pipeline_alert_config_pipeline_id ON pipeline_alert_config (pipeline_id);

COMMENT ON TABLE pipeline_alert_config IS 'Per-pipeline alert rules evaluated by the background alert_evaluator service every 5 minutes.';
COMMENT ON COLUMN pipeline_alert_config.alert_type IS 'job_failure | daily_summary | dq_failure_rate | no_events | lag_threshold | cost_spike | schema_drift.';
COMMENT ON COLUMN pipeline_alert_config.report_cron IS 'Cloud Scheduler cron for daily_summary alerts only. NULL for all other alert types.';
COMMENT ON COLUMN pipeline_alert_config.recipients IS 'Direct email recipients for this alert.';
COMMENT ON COLUMN pipeline_alert_config.notification_groups IS 'Named groups of email addresses, shown as expandable in the UI.';
COMMENT ON COLUMN pipeline_alert_config.threshold IS 'Type-specific thresholds: {failure_rate_pct} for dq_failure_rate, {cost_usd} for cost_spike, {lag_seconds} for lag_threshold, {consecutive_empty_runs} for no_events.';

CREATE TABLE IF NOT EXISTS batch_source_change_audit (
  audit_id           UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
  pipeline_id        UUID        NOT NULL REFERENCES pipelines (pipeline_id) ON DELETE CASCADE,
  dag_group_id       UUID        REFERENCES batch_dag_group (dag_group_id) ON DELETE SET NULL,
  table_config_id    UUID        REFERENCES batch_table_config (table_config_id) ON DELETE SET NULL,
  dag_run_id         TEXT,
  connector_type     TEXT        NOT NULL,
  source_object_id   TEXT,
  source_object_name TEXT        NOT NULL,
  column_name        TEXT,
  change_type        TEXT        NOT NULL,
  policy_mode        TEXT        NOT NULL,
  action             TEXT        NOT NULL,
  severity           TEXT        NOT NULL CHECK (severity IN ('warning', 'critical')),
  old_value          JSONB,
  new_value          JSONB,
  details            JSONB       NOT NULL DEFAULT '{}'::jsonb,
  detected_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  applied_at         TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS ix_batch_source_change_audit_pipeline_run
  ON batch_source_change_audit (pipeline_id, dag_run_id, detected_at);

-- =============================================================================
-- Batch run resource log  (written by Airflow post-run)
-- Equivalent of streaming_instance_registry for batch jobs.
-- =============================================================================

CREATE TABLE IF NOT EXISTS batch_run_resource_log (
  resource_log_id   UUID             PRIMARY KEY,
  pipeline_id       UUID             NOT NULL REFERENCES batch_job (job_id) ON DELETE CASCADE,
  run_log_id        UUID             REFERENCES batch_run_log (run_log_id) ON DELETE SET NULL,
  dataflow_job_id   TEXT,
  machine_type      TEXT,            -- e.g. n2-standard-4
  num_workers       INT,
  rows_extracted    BIGINT,
  bytes_loaded      BIGINT,
  -- Resource consumption from Dataflow Monitoring API metrics
  cpu_hours         DOUBLE PRECISION,   -- TotalVcpuTime (vcpu-hr)
  memory_gb_hours   DOUBLE PRECISION,   -- TotalMemoryUsage (GB-hr)
  shuffle_bytes     BIGINT,             -- TotalShuffleDataProcessed
  pd_hours          DOUBLE PRECISION,   -- TotalPdUsage (GB-hr, for PD cost estimate)
  -- Cost estimate: derived by backend from GCP pricing constants
  estimated_cost_usd DOUBLE PRECISION,
  started_at        TIMESTAMP        NOT NULL,
  ended_at          TIMESTAMP,
  duration_seconds  INT
);

CREATE INDEX IF NOT EXISTS ix_batch_run_resource_log_pipeline_id  ON batch_run_resource_log (pipeline_id);
CREATE INDEX IF NOT EXISTS ix_batch_run_resource_log_started_at   ON batch_run_resource_log (started_at);

COMMENT ON TABLE batch_run_resource_log IS 'Post-run batch resource and volume metrics written by Airflow tasks. Dataflow rows include Monitoring API metrics; small-extractor rows record volume with no Dataflow job ID.';
COMMENT ON COLUMN batch_run_resource_log.cpu_hours IS 'TotalVcpuTime metric from Dataflow Monitoring API (vcpu-hours).';
COMMENT ON COLUMN batch_run_resource_log.memory_gb_hours IS 'TotalMemoryUsage metric (GB-hours).';
COMMENT ON COLUMN batch_run_resource_log.shuffle_bytes IS 'TotalShuffleDataProcessed metric — drives shuffle cost component.';
COMMENT ON COLUMN batch_run_resource_log.estimated_cost_usd IS 'Derived: (cpu_hours × $0.056) + (memory_gb_hours × $0.003750) + (shuffle_bytes/1e9 × $0.011). Constants updated in application config when GCP pricing changes.';

-- =============================================================================
-- Platform configuration: deployment-time resource references
-- =============================================================================

CREATE TABLE IF NOT EXISTS platform_config (
  env_id        UUID      NOT NULL REFERENCES environments (env_id) ON DELETE CASCADE,
  config_key    TEXT      PRIMARY KEY,
  config_value  TEXT,
  config_type   TEXT      NOT NULL DEFAULT 'string'
                  CHECK (config_type IN ('string', 'url', 'resource_id', 'email', 'json')),
  description   TEXT,
  created_at    TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at    TIMESTAMP NOT NULL DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_platform_config_key
  ON platform_config (config_key);

COMMENT ON TABLE platform_config IS 'Deployment-time resource references populated by the bootstrap script from Terraform outputs. Single source of truth for CF URLs, SA emails, bucket names, and the API Gateway URL.';
COMMENT ON COLUMN platform_config.config_key IS 'Stable key names: alerting_cf_url, small_extractor_cf_url, streaming_cf_url, api_gateway_url, control_plane_api_url, composer_env_name, composer_dags_bucket, composer_airflow_url, dataflow_staging_bucket, cf_source_bucket, streaming_exec_sa_email, control_plane_api_sa_email, target_project, bq_dq_dataset, streaming-sqs-aws-oidc-role-arn, batch-rds-aws-oidc-role-arn, aws_oidc_role_arn, streaming_dataflow_flex_template_gcs_path, streaming_contract_failure_refresh_seconds.';
COMMENT ON COLUMN platform_config.config_type IS 'url | resource_id | email | json | string — informational; used by UI to render links.';

CREATE TABLE IF NOT EXISTS rbac_permissions (
  permission_id UUID      PRIMARY KEY DEFAULT gen_random_uuid(),
  role          TEXT      NOT NULL,
  capability    TEXT      NOT NULL,
  scopes        JSONB     NOT NULL DEFAULT '[]'::jsonb,
  created_at    TIMESTAMP NOT NULL DEFAULT NOW(),
  updated_at    TIMESTAMP NOT NULL DEFAULT NOW(),
  created_by    TEXT      NOT NULL DEFAULT 'system',
  UNIQUE (role, capability)
);

CREATE INDEX IF NOT EXISTS ix_rbac_permissions_capability
  ON rbac_permissions (capability);

COMMENT ON TABLE rbac_permissions IS 'Role-to-capability metadata used by the API and UI. scopes is reserved for future environment/resource scoping.';

-- =============================================================================
-- Runtime access grants
--
-- This block runs at the end of every schema apply (via /api/v1/schema/apply or
-- bootstrap).  When the schema is applied by the application DB user (the normal
-- path), all tables are owned by that user and the GRANTs below are no-ops.
--
-- If a table was created by a different role (e.g. postgres during a manual
-- migration), the GRANT will silently skip that table (EXCEPTION handler) and
-- you must repair ownership by connecting as postgres and running:
--
--   GRANT SELECT, INSERT, UPDATE, DELETE
--     ON ALL TABLES   IN SCHEMA public TO <sql_user_name>;
--   GRANT USAGE, SELECT
--     ON ALL SEQUENCES IN SCHEMA public TO <sql_user_name>;
--
-- =============================================================================
DO $$
DECLARE
  _tbl  TEXT;
  _seq  TEXT;
  _u    TEXT := current_user;
BEGIN
  FOR _tbl IN
    SELECT tablename FROM pg_tables
    WHERE  schemaname = 'public'
  LOOP
    BEGIN
      EXECUTE format(
        'GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE %I TO %I',
        _tbl, _u
      );
    EXCEPTION WHEN insufficient_privilege THEN
      RAISE NOTICE
        'schema_apply: skipped GRANT on table % (not owned by %)', _tbl, _u;
    END;
  END LOOP;

  FOR _seq IN
    SELECT sequence_name FROM information_schema.sequences
    WHERE  sequence_schema = 'public'
  LOOP
    BEGIN
      EXECUTE format(
        'GRANT USAGE, SELECT ON SEQUENCE %I TO %I',
        _seq, _u
      );
    EXCEPTION WHEN insufficient_privilege THEN
      RAISE NOTICE
        'schema_apply: skipped GRANT on sequence % (not owned by %)', _seq, _u;
    END;
  END LOOP;
END;
$$;
