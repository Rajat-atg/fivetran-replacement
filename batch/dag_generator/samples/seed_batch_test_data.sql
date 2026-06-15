-- =============================================================================
-- Batch pipeline test seed data
-- Covers:
--   • FULL_LOAD:             3 tables across 2 schedules (@daily + 0 1 * * *)
--   • INCREMENTAL + SCD1:   3 tables across 2 schedules (0 2 * * * + 0 6 * * *)
--   • INCREMENTAL + SCD2:   3 tables across 2 schedules (0 2 * * * + 0 6 * * *)
--   • 3 DB types:           MySQL, PostgreSQL, MSSQL
--   • Mixed routing:        expected_data_size = 'small' (CF path) and 'large' (Dataflow)
--   • Parallel load test:   Jobs 1 + 4 run FULL_LOAD on overlapping but distinct tables
--
-- UUID key:
--   env  : a000...0001
--   conns: b000...0001 (MySQL)   b000...0002 (PostgreSQL)   b000...0003 (MSSQL)
--   jobs : c000...0001  FULL_LOAD / @daily
--          c000...0002  INCREMENTAL / 0 2 * * *
--          c000...0003  INCREMENTAL / 0 6 * * *
--          c000...0004  FULL_LOAD / 0 1 * * *  (parallel full-load test)
--   tbls : d000...0001 – d000...0011
--   cols : e000...0001 – e000...nnnn
--
-- Source-of-truth note:
--   The table set and real source columns in this file are aligned to
--   batch/tests/source_data/rds_postgres_source_seed.sql, which seeds the
--   AWS RDS test instance used by the framework.
--
--   Two metadata entries below are intentionally synthetic for DAG-generator
--   coverage and do not exist as physical source columns/filters in RDS:
--     1. products.legacy_sku  -> inactive column metadata used to verify the
--        generator excludes removed columns from extract SQL.
--     2. orders.filter_condition -> optional WHERE-clause coverage for the
--        generator and runtime config path.
--
--   Compatibility note:
--   The current batch_job schema requires connection_name as a NOT NULL
--   grouping field. This seed still keeps mixed-connection tables under a
--   single job to exercise DAG-generator grouping across connection/load/schedule
--   combinations, so the job-level connection_name values below are synthetic.
--   The generator derives per-group connection names from batch_table_config ->
--   batch_connection, not from batch_job.connection_name.
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 0. Shared seed catalogs
-- Keep test/demo seed inserts out of control_plane_data_plane.sql so schema
-- apply remains pure DDL.
-- ---------------------------------------------------------------------------

INSERT INTO batch_type_map (
  source_db_type,
  source_data_type,
  bq_data_type,
  bq_staging_data_type,
  snowflake_data_type,
  redshift_data_type,
  notes
)
VALUES
  -- MySQL
  ('mysql', 'VARCHAR',    'STRING',    'STRING',  NULL, NULL, NULL),
  ('mysql', 'CHAR',       'STRING',    'STRING',  NULL, NULL, NULL),
  ('mysql', 'TEXT',       'STRING',    'STRING',  NULL, NULL, NULL),
  ('mysql', 'MEDIUMTEXT', 'STRING',    'STRING',  NULL, NULL, NULL),
  ('mysql', 'LONGTEXT',   'STRING',    'STRING',  NULL, NULL, NULL),
  ('mysql', 'TINYINT',    'INT64',     'INT64',   NULL, NULL, 'TINYINT(1) used for BOOL in MySQL'),
  ('mysql', 'SMALLINT',   'INT64',     'INT64',   NULL, NULL, NULL),
  ('mysql', 'INT',        'INT64',     'INT64',   NULL, NULL, NULL),
  ('mysql', 'MEDIUMINT',  'INT64',     'INT64',   NULL, NULL, NULL),
  ('mysql', 'BIGINT',     'INT64',     'INT64',   NULL, NULL, NULL),
  ('mysql', 'DECIMAL',    'NUMERIC',   'NUMERIC', NULL, NULL, NULL),
  ('mysql', 'NUMERIC',    'NUMERIC',   'NUMERIC', NULL, NULL, NULL),
  ('mysql', 'FLOAT',      'FLOAT64',   'FLOAT64', NULL, NULL, NULL),
  ('mysql', 'DOUBLE',     'FLOAT64',   'FLOAT64', NULL, NULL, NULL),
  ('mysql', 'DATE',       'DATE',      'STRING',  NULL, NULL, 'Staging uses STRING; cast via DATE_FORMAT(%s,''%%Y-%%m-%%d'')'),
  ('mysql', 'DATETIME',   'DATETIME',  'STRING',  NULL, NULL, 'Staging uses STRING; cast via DATE_FORMAT(%s,''%%Y-%%m-%%d %%H:%%i:%%s'')'),
  ('mysql', 'TIMESTAMP',  'TIMESTAMP', 'STRING',  NULL, NULL, 'Staging uses STRING; cast via DATE_FORMAT(%s,''%%Y-%%m-%%d %%H:%%i:%%s'')'),
  ('mysql', 'BOOLEAN',    'BOOL',      'BOOL',    NULL, NULL, NULL),
  ('mysql', 'JSON',       'STRING',    'STRING',  NULL, NULL, 'Stored as JSON text'),
  ('mysql', 'BLOB',       'BYTES',     'BYTES',   NULL, NULL, NULL),
  -- PostgreSQL
  ('postgres', 'VARCHAR',           'STRING',    'STRING',  NULL, NULL, NULL),
  ('postgres', 'CHARACTER VARYING', 'STRING',    'STRING',  NULL, NULL, NULL),
  ('postgres', 'CHAR',              'STRING',    'STRING',  NULL, NULL, NULL),
  ('postgres', 'TEXT',              'STRING',    'STRING',  NULL, NULL, NULL),
  ('postgres', 'SMALLINT',          'INT64',     'INT64',   NULL, NULL, NULL),
  ('postgres', 'INTEGER',           'INT64',     'INT64',   NULL, NULL, NULL),
  ('postgres', 'BIGINT',            'INT64',     'INT64',   NULL, NULL, NULL),
  ('postgres', 'NUMERIC',           'NUMERIC',   'NUMERIC', NULL, NULL, NULL),
  ('postgres', 'DECIMAL',           'NUMERIC',   'NUMERIC', NULL, NULL, NULL),
  ('postgres', 'REAL',              'FLOAT64',   'FLOAT64', NULL, NULL, NULL),
  ('postgres', 'DOUBLE PRECISION',  'FLOAT64',   'FLOAT64', NULL, NULL, NULL),
  ('postgres', 'DATE',              'DATE',      'STRING',  NULL, NULL, 'Staging uses STRING; cast via TO_CHAR(%s,''YYYY-MM-DD'')'),
  ('postgres', 'TIMESTAMP',         'DATETIME',  'STRING',  NULL, NULL, 'RDS PostgreSQL timestamp without time zone; staging uses STRING; cast via TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')'),
  ('postgres', 'TIMESTAMP WITHOUT TIME ZONE', 'DATETIME', 'STRING', NULL, NULL, 'RDS PostgreSQL timestamp without time zone; staging uses STRING; cast via TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')'),
  ('postgres', 'TIMESTAMPTZ',       'TIMESTAMP', 'STRING',  NULL, NULL, 'Staging uses STRING; cast via TO_CHAR(%s AT TIME ZONE ''UTC'',''YYYY-MM-DD HH24:MI:SS'')'),
  ('postgres', 'BOOLEAN',           'BOOL',      'BOOL',    NULL, NULL, NULL),
  ('postgres', 'JSON',              'STRING',    'STRING',  NULL, NULL, NULL),
  ('postgres', 'JSONB',             'STRING',    'STRING',  NULL, NULL, NULL),
  ('postgres', 'BYTEA',             'BYTES',     'BYTES',   NULL, NULL, NULL),
  ('postgres', 'UUID',              'STRING',    'STRING',  NULL, NULL, NULL),
  -- MSSQL
  ('mssql', 'VARCHAR',          'STRING',    'STRING',  NULL, NULL, NULL),
  ('mssql', 'NVARCHAR',         'STRING',    'STRING',  NULL, NULL, NULL),
  ('mssql', 'CHAR',             'STRING',    'STRING',  NULL, NULL, NULL),
  ('mssql', 'NCHAR',            'STRING',    'STRING',  NULL, NULL, NULL),
  ('mssql', 'TEXT',             'STRING',    'STRING',  NULL, NULL, NULL),
  ('mssql', 'NTEXT',            'STRING',    'STRING',  NULL, NULL, NULL),
  ('mssql', 'TINYINT',          'INT64',     'INT64',   NULL, NULL, NULL),
  ('mssql', 'SMALLINT',         'INT64',     'INT64',   NULL, NULL, NULL),
  ('mssql', 'INT',              'INT64',     'INT64',   NULL, NULL, NULL),
  ('mssql', 'BIGINT',           'INT64',     'INT64',   NULL, NULL, NULL),
  ('mssql', 'DECIMAL',          'NUMERIC',   'NUMERIC', NULL, NULL, NULL),
  ('mssql', 'NUMERIC',          'NUMERIC',   'NUMERIC', NULL, NULL, NULL),
  ('mssql', 'FLOAT',            'FLOAT64',   'FLOAT64', NULL, NULL, NULL),
  ('mssql', 'REAL',             'FLOAT64',   'FLOAT64', NULL, NULL, NULL),
  ('mssql', 'DATE',             'DATE',      'STRING',  NULL, NULL, 'Staging uses STRING; cast via CONVERT(varchar,col,23)'),
  ('mssql', 'DATETIME',         'DATETIME',  'STRING',  NULL, NULL, 'Staging uses STRING; cast via CONVERT(varchar,col,120)'),
  ('mssql', 'DATETIME2',        'DATETIME',  'STRING',  NULL, NULL, 'Staging uses STRING; cast via CONVERT(varchar,col,120)'),
  ('mssql', 'SMALLDATETIME',    'DATETIME',  'STRING',  NULL, NULL, 'Staging uses STRING; cast via CONVERT(varchar,col,120)'),
  ('mssql', 'DATETIMEOFFSET',   'TIMESTAMP', 'STRING',  NULL, NULL, 'Staging uses STRING; cast via CONVERT(varchar,col,127)'),
  ('mssql', 'BIT',              'BOOL',      'BOOL',    NULL, NULL, NULL),
  ('mssql', 'VARBINARY',        'BYTES',     'BYTES',   NULL, NULL, NULL),
  ('mssql', 'UNIQUEIDENTIFIER', 'STRING',    'STRING',  NULL, NULL, NULL)
ON CONFLICT (source_db_type, source_data_type) DO UPDATE SET
  bq_data_type = EXCLUDED.bq_data_type,
  bq_staging_data_type = EXCLUDED.bq_staging_data_type,
  snowflake_data_type = EXCLUDED.snowflake_data_type,
  redshift_data_type = EXCLUDED.redshift_data_type,
  notes = EXCLUDED.notes;

INSERT INTO dq_rule_catalog
  (rule_id, rule_name, rule_level, description, rule_fn_name, stored_procedure_name, config_schema, job_type, created_at, created_by)
VALUES
  (
    '00000000-0000-0000-0000-000000000001',
    'Not Null', 'column',
    'Fails if the target column contains any NULL values.',
    'not_null', 'SpColumnValuesNullCheck',
    '{"type": "object", "properties": {}, "additionalProperties": false}'::jsonb,
    'both', NOW(), 'system'
  ),
  (
    '00000000-0000-0000-0000-000000000002',
    'Range Check', 'column',
    'Fails if the target column value falls outside [min, max].',
    'range_check', NULL,
    '{"type": "object", "properties": {"min": {"type": "number"}, "max": {"type": "number"}}, "required": ["min", "max"]}'::jsonb,
    'streaming', NOW(), 'system'
  ),
  (
    '00000000-0000-0000-0000-000000000003',
    'Regex Match', 'column',
    'Fails if the target column value does not match the given regex pattern.',
    'regex_check', NULL,
    '{"type": "object", "properties": {"pattern": {"type": "string"}}, "required": ["pattern"]}'::jsonb,
    'streaming', NOW(), 'system'
  ),
  (
    '00000000-0000-0000-0000-000000000004',
    'Uniqueness', 'column',
    'Fails if the target column contains duplicate values within the loaded batch.',
    NULL, 'SpTableUniqueCheck',
    '{"type": "object", "properties": {}, "additionalProperties": false}'::jsonb,
    'batch', NOW(), 'system'
  ),
  (
    '00000000-0000-0000-0000-000000000006',
    'Custom SQL', 'table',
    'Runs a user-supplied SQL expression that must return zero failing rows.',
    'custom_sql', NULL,
    '{"type": "object", "properties": {"sql": {"type": "string"}}, "required": ["sql"]}'::jsonb,
    'both', NOW(), 'system'
  )
ON CONFLICT (rule_name) DO UPDATE SET
  rule_level            = EXCLUDED.rule_level,
  rule_fn_name          = EXCLUDED.rule_fn_name,
  stored_procedure_name = EXCLUDED.stored_procedure_name,
  job_type              = EXCLUDED.job_type;

INSERT INTO rbac_permissions (role, capability, scopes, created_by)
VALUES
  ('admin', 'pipeline.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'pipeline.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'pipeline.execute', '[]'::jsonb, 'seed_script'),
  ('admin', 'batch.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'batch.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'batch.execute', '[]'::jsonb, 'seed_script'),
  ('admin', 'dq.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'dq.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'dq.execute', '[]'::jsonb, 'seed_script'),
  ('admin', 'alerts.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'alerts.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'deployment.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'deployment.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'platform.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'platform.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'env.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'env.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'storage.read', '[]'::jsonb, 'seed_script'),
  ('admin', 'storage.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'schema.write', '[]'::jsonb, 'seed_script'),
  ('admin', 'validation.execute', '[]'::jsonb, 'seed_script'),
  ('admin', 'audit.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'pipeline.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'pipeline.write', '[]'::jsonb, 'seed_script'),
  ('developer', 'pipeline.execute', '[]'::jsonb, 'seed_script'),
  ('developer', 'batch.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'batch.write', '[]'::jsonb, 'seed_script'),
  ('developer', 'batch.execute', '[]'::jsonb, 'seed_script'),
  ('developer', 'dq.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'dq.write', '[]'::jsonb, 'seed_script'),
  ('developer', 'dq.execute', '[]'::jsonb, 'seed_script'),
  ('developer', 'alerts.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'alerts.write', '[]'::jsonb, 'seed_script'),
  ('developer', 'deployment.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'env.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'env.write', '[]'::jsonb, 'seed_script'),
  ('developer', 'storage.read', '[]'::jsonb, 'seed_script'),
  ('developer', 'validation.execute', '[]'::jsonb, 'seed_script'),
  ('developer', 'audit.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'pipeline.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'pipeline.execute', '[]'::jsonb, 'seed_script'),
  ('operator', 'batch.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'batch.execute', '[]'::jsonb, 'seed_script'),
  ('operator', 'dq.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'dq.execute', '[]'::jsonb, 'seed_script'),
  ('operator', 'alerts.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'deployment.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'env.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'storage.read', '[]'::jsonb, 'seed_script'),
  ('operator', 'validation.execute', '[]'::jsonb, 'seed_script'),
  ('viewer', 'pipeline.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'batch.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'dq.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'alerts.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'deployment.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'platform.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'env.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'storage.read', '[]'::jsonb, 'seed_script'),
  ('viewer', 'audit.read', '[]'::jsonb, 'seed_script'),
  ('auditor', 'pipeline.read', '[]'::jsonb, 'seed_script'),
  ('auditor', 'batch.read', '[]'::jsonb, 'seed_script'),
  ('auditor', 'dq.read', '[]'::jsonb, 'seed_script'),
  ('auditor', 'deployment.read', '[]'::jsonb, 'seed_script'),
  ('auditor', 'audit.read', '[]'::jsonb, 'seed_script')
ON CONFLICT (role, capability) DO UPDATE SET
  scopes = EXCLUDED.scopes,
  updated_at = NOW();

-- ---------------------------------------------------------------------------
-- 1. Environment
-- ---------------------------------------------------------------------------
INSERT INTO environments (env_id, name, gcp_project_id, region, created_at, created_by)
VALUES (
  'a0000000-0000-0000-0000-000000000001',
  'dev',
  'my-gcp-project-dev',
  'us-central1',
  NOW(),
  'seed_script'
);

-- ---------------------------------------------------------------------------
-- 2. Reusable source connector and destination
-- ---------------------------------------------------------------------------
-- The original sources were MySQL, PostgreSQL, and MSSQL. In the test
-- environment all tables live in one PostgreSQL RDS instance, with schemas
-- app_db, public, and dbo mirroring the original source layout. The physical
-- source is therefore represented by one reusable connector.
-- RDS endpoint: batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com
-- ---------------------------------------------------------------------------

INSERT INTO batch_connectors (
  batch_connector_id, env_id, name, batch_connector_type,
  credential_ref, validation_status, status,
  created_at, updated_at, created_by
) VALUES (
  'a0000000-0000-0000-2222-000000000001',
  'a0000000-0000-0000-0000-000000000001',
  'pg-rds-batch-source-dev',
  'rdbms',
  'batch-rds-db-password',
  'valid',
  'active',
  NOW(), NOW(), 'seed_script'
);

INSERT INTO batch_rdbms_connector (
  batch_connector_id, db_type, jdbc_url, driver_class, driver_jar_gcs,
  username, connection_mode, network_provider, network_region,
  control_plane_auth_mode, jump_bastion_id
) VALUES (
  'a0000000-0000-0000-2222-000000000001',
  'postgres',
  'jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db',
  'org.postgresql.Driver',
  'gs://atg-event-streaming-source-code/batch/drivers/postgresql-42.7.3.jar',
  'batch_user',
  'ssh_tunnel',
  'aws',
  'ap-south-1',
  'oidc_role',
  NULL
);

INSERT INTO batch_destination (
  destination_id, env_id, name, destination_type,
  target_project, target_region, use_source_schema_names,
  target_dataset, target_staging_dataset, target_config,
  is_validated, status, created_at, updated_at, created_by
) VALUES (
  'a0000000-0000-0000-3333-000000000001',
  'a0000000-0000-0000-0000-000000000001',
  'batch-bigquery-dev',
  'BigQuery',
  'my-gcp-project-dev',
  'asia-south1',
  FALSE,
  'raw',
  'work',
  '{}'::jsonb,
  TRUE,
  'active',
  NOW(), NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 2b. Shared batch runtime config
-- ---------------------------------------------------------------------------
INSERT INTO control_plane_runtime_config (
  env_id, config_key, config_value, description, created_at, updated_at, created_by
) VALUES
(
  'a0000000-0000-0000-0000-000000000001',
  'composer_dags_bucket',
  'gs://asia-south1-batch-airflow-9a39db3a-bucket/dags',
  'Cloud Composer DAGs bucket for batch DAG deployment',
  NOW(), NOW(), 'seed_script'
),
(
  'a0000000-0000-0000-0000-000000000001',
  'small_extractor_cf_url',
  '',
  'HTTPS URL for the deployed small-table extractor Cloud Function',
  NOW(), NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 3. Pipelines parent rows  (one per batch_job)
-- ---------------------------------------------------------------------------

INSERT INTO pipelines (pipeline_id, env_id, name, pipeline_type, state, created_at, updated_at, created_by) VALUES
  ('c0000000-0000-0000-0000-000000000001', 'a0000000-0000-0000-0000-000000000001',
   'batch_full_daily',            'batch', 'active', NOW(), NOW(), 'seed_script'),
  ('c0000000-0000-0000-0000-000000000002', 'a0000000-0000-0000-0000-000000000001',
   'batch_incremental_daily_0200','batch', 'active', NOW(), NOW(), 'seed_script'),
  ('c0000000-0000-0000-0000-000000000003', 'a0000000-0000-0000-0000-000000000001',
   'batch_incremental_daily_0600','batch', 'active', NOW(), NOW(), 'seed_script'),
  ('c0000000-0000-0000-0000-000000000004', 'a0000000-0000-0000-0000-000000000001',
   'batch_full_nightly_0100',     'batch', 'active', NOW(), NOW(), 'seed_script');

-- Each pipeline owns one binding while reusing the physical source and target.
INSERT INTO batch_connection (
  connection_id, pipeline_id, batch_connector_id, destination_id,
  mapping_config, status, created_at, updated_at, created_by
) VALUES
  ('b0000000-0000-0000-0000-000000000001',
   'c0000000-0000-0000-0000-000000000001',
   'a0000000-0000-0000-2222-000000000001',
   'a0000000-0000-0000-3333-000000000001',
   '{"use_source_schema_names": false}'::jsonb,
   'active', NOW(), NOW(), 'seed_script'),
  ('b0000000-0000-0000-0000-000000000002',
   'c0000000-0000-0000-0000-000000000002',
   'a0000000-0000-0000-2222-000000000001',
   'a0000000-0000-0000-3333-000000000001',
   '{"use_source_schema_names": false}'::jsonb,
   'active', NOW(), NOW(), 'seed_script'),
  ('b0000000-0000-0000-0000-000000000003',
   'c0000000-0000-0000-0000-000000000003',
   'a0000000-0000-0000-2222-000000000001',
   'a0000000-0000-0000-3333-000000000001',
   '{"use_source_schema_names": false}'::jsonb,
   'active', NOW(), NOW(), 'seed_script'),
  ('b0000000-0000-0000-0000-000000000004',
   'c0000000-0000-0000-0000-000000000004',
   'a0000000-0000-0000-2222-000000000001',
   'a0000000-0000-0000-3333-000000000001',
   '{"use_source_schema_names": false}'::jsonb,
   'active', NOW(), NOW(), 'seed_script');

-- ---------------------------------------------------------------------------
-- 4. Batch jobs
-- ---------------------------------------------------------------------------

-- Job 1: FULL_LOAD / @daily  (3 tables: customers MySQL small, products PG large, inventory MSSQL small)
INSERT INTO batch_job (
  job_id, env_id, connection_name, load_type, schedule,
  service_account, dataflow_region,
  temp_bucket, machine_type, num_workers, max_workers,
  dataflow_template_gcs_path, derived_dag_id_prefix,
  small_table_threshold_bytes, table_count, active
) VALUES (
  'c0000000-0000-0000-0000-000000000001',
  'a0000000-0000-0000-0000-000000000001',
  'seed-mixed-full-daily',
  'FULL_LOAD', '@daily',
  COALESCE(
    (SELECT config_value FROM platform_config WHERE config_key = 'batch_service_account_email'),
    'sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com'
  ),
  'asia-south1',
  'gs://asia-south1-batch-airflow-9a39db3a-bucket/temp', 'n2-standard-4', 2, 10,
  'gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json',
  'batch_full_load_daily',
  1073741824, 3, TRUE
);

-- Job 2: INCREMENTAL / 0 2 * * *  (3 tables: orders MySQL SCD1 small, transactions MySQL SCD2 large, audit_events PG SCD1 small)
INSERT INTO batch_job (
  job_id, env_id, connection_name, load_type, schedule,
  service_account, dataflow_region,
  temp_bucket, machine_type, num_workers, max_workers,
  dataflow_template_gcs_path, derived_dag_id_prefix,
  small_table_threshold_bytes, table_count, active
) VALUES (
  'c0000000-0000-0000-0000-000000000002',
  'a0000000-0000-0000-0000-000000000001',
  'seed-mixed-incremental-0200',
  'INCREMENTAL', '0 2 * * *',
  COALESCE(
    (SELECT config_value FROM platform_config WHERE config_key = 'batch_service_account_email'),
    'sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com'
  ),
  'asia-south1',
  'gs://asia-south1-batch-airflow-9a39db3a-bucket/temp', 'n2-standard-4', 2, 10,
  'gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json',
  'batch_incremental_daily_0200',
  1073741824, 3, TRUE
);

-- Job 3: INCREMENTAL / 0 6 * * *  (3 tables: user_sessions MySQL SCD1 small, employee_history PG SCD2 large, contract_history MSSQL SCD2 large)
INSERT INTO batch_job (
  job_id, env_id, connection_name, load_type, schedule,
  service_account, dataflow_region,
  temp_bucket, machine_type, num_workers, max_workers,
  dataflow_template_gcs_path, derived_dag_id_prefix,
  small_table_threshold_bytes, table_count, active
) VALUES (
  'c0000000-0000-0000-0000-000000000003',
  'a0000000-0000-0000-0000-000000000001',
  'seed-mixed-incremental-0600',
  'INCREMENTAL', '0 6 * * *',
  COALESCE(
    (SELECT config_value FROM platform_config WHERE config_key = 'batch_service_account_email'),
    'sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com'
  ),
  'asia-south1',
  'gs://asia-south1-batch-airflow-9a39db3a-bucket/temp', 'n2-standard-4', 2, 10,
  'gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json',
  'batch_incremental_daily_0600',
  1073741824, 3, TRUE
);

-- Job 4: FULL_LOAD / 0 1 * * *  (2 tables: reference_data PG small, config_settings MSSQL small — parallel full-load test)
INSERT INTO batch_job (
  job_id, env_id, connection_name, load_type, schedule,
  service_account, dataflow_region,
  temp_bucket, machine_type, num_workers, max_workers,
  dataflow_template_gcs_path, derived_dag_id_prefix,
  small_table_threshold_bytes, table_count, active
) VALUES (
  'c0000000-0000-0000-0000-000000000004',
  'a0000000-0000-0000-0000-000000000001',
  'seed-mixed-full-0100',
  'FULL_LOAD', '0 1 * * *',
  COALESCE(
    (SELECT config_value FROM platform_config WHERE config_key = 'batch_service_account_email'),
    'sa-batch-df-edf4e962-wk@atg-event-streaming-platform.iam.gserviceaccount.com'
  ),
  'asia-south1',
  'gs://asia-south1-batch-airflow-9a39db3a-bucket/temp', 'n2-standard-2', 1, 4,
  'gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json',
  'batch_full_load_nightly_0100',
  1073741824, 2, TRUE
);

-- ---------------------------------------------------------------------------
-- 5. Table configs
-- ---------------------------------------------------------------------------

-- ══════════════════════════════════════════════════════════════════════════
-- Job 1 — FULL_LOAD / @daily
-- ══════════════════════════════════════════════════════════════════════════

-- d...0001  customers  MySQL  FULL_LOAD  small → CF path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000001',
  'c0000000-0000-0000-0000-000000000001',
  'b0000000-0000-0000-0000-000000000001',
  'app_db', 'customers',
  'my-gcp-project-dev', 'raw', 'customers',
  'work', 'raw_customers_stg',
  'FULL_LOAD', NULL, NULL,
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0002  products  PostgreSQL  FULL_LOAD  large → Dataflow path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000002',
  'c0000000-0000-0000-0000-000000000001',
  'b0000000-0000-0000-0000-000000000001',
  'public', 'products',
  'my-gcp-project-dev', 'raw', 'products',
  'work', 'raw_products_stg',
  'FULL_LOAD', NULL, NULL,
  'large',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0003  inventory  MSSQL  FULL_LOAD  small → CF path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000003',
  'c0000000-0000-0000-0000-000000000001',
  'b0000000-0000-0000-0000-000000000001',
  'dbo', 'inventory',
  'my-gcp-project-dev', 'raw', 'inventory',
  'work', 'raw_inventory_stg',
  'FULL_LOAD', NULL, NULL,
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- ══════════════════════════════════════════════════════════════════════════
-- Job 2 — INCREMENTAL / 0 2 * * *
-- ══════════════════════════════════════════════════════════════════════════

-- d...0004  orders  MySQL  INCREMENTAL SCD1  small → CF path
--           filter_condition is an intentional metadata-only test case for
--           WHERE-clause injection; it is not derived from the RDS source DDL
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  incremental_column, incremental_bq_aggr, incremental_default,
  filter_condition,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000004',
  'c0000000-0000-0000-0000-000000000002',
  'b0000000-0000-0000-0000-000000000002',
  'app_db', 'orders',
  'my-gcp-project-dev', 'raw', 'orders',
  'work', 'raw_orders_stg',
  'INCREMENTAL', 'SCD1', 'order_id',
  'updated_at',
  'FORMAT_DATETIME(''%Y-%m-%d %H:%M:%S'', MAX(updated_at))',
  '1970-01-01 00:00:00',
  'status != ''deleted''',
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0005  transactions  MySQL  INCREMENTAL SCD2  large → Dataflow path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  incremental_column, incremental_bq_aggr, incremental_default,
  scd2_effective_from_col, scd2_effective_to_col,
  scd2_is_current_col, scd2_is_active_col,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000005',
  'c0000000-0000-0000-0000-000000000002',
  'b0000000-0000-0000-0000-000000000002',
  'app_db', 'transactions',
  'my-gcp-project-dev', 'raw', 'transactions',
  'work', 'raw_transactions_stg',
  'INCREMENTAL', 'SCD2', 'txn_id',
  'updated_at',
  'FORMAT_DATETIME(''%Y-%m-%d %H:%M:%S'', MAX(updated_at))',
  '1970-01-01 00:00:00',
  'effective_from', 'effective_to',
  'is_current', 'is_active',
  'large',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0006  audit_events  PostgreSQL  INCREMENTAL SCD1  small → CF path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  incremental_column, incremental_bq_aggr, incremental_default,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000006',
  'c0000000-0000-0000-0000-000000000002',
  'b0000000-0000-0000-0000-000000000002',
  'public', 'audit_events',
  'my-gcp-project-dev', 'raw', 'audit_events',
  'work', 'raw_audit_events_stg',
  'INCREMENTAL', 'SCD1', 'event_id',
  'event_time',
  'FORMAT_DATETIME(''%Y-%m-%d %H:%M:%S'', MAX(event_time))',
  '1970-01-01 00:00:00',
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- ══════════════════════════════════════════════════════════════════════════
-- Job 3 — INCREMENTAL / 0 6 * * *
-- ══════════════════════════════════════════════════════════════════════════

-- d...0007  user_sessions  MySQL  INCREMENTAL SCD1  small → CF path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  incremental_column, incremental_bq_aggr, incremental_default,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000007',
  'c0000000-0000-0000-0000-000000000003',
  'b0000000-0000-0000-0000-000000000003',
  'app_db', 'user_sessions',
  'my-gcp-project-dev', 'raw', 'user_sessions',
  'work', 'raw_user_sessions_stg',
  'INCREMENTAL', 'SCD1', 'session_id',
  'last_active_at',
  'FORMAT_DATETIME(''%Y-%m-%d %H:%M:%S'', MAX(last_active_at))',
  '1970-01-01 00:00:00',
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0008  employee_history  PostgreSQL  INCREMENTAL SCD2  large → Dataflow path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  incremental_column, incremental_bq_aggr, incremental_default,
  scd2_effective_from_col, scd2_effective_to_col,
  scd2_is_current_col, scd2_is_active_col,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000008',
  'c0000000-0000-0000-0000-000000000003',
  'b0000000-0000-0000-0000-000000000003',
  'public', 'employee_history',
  'my-gcp-project-dev', 'hr', 'employee_history',
  'work', 'hr_employee_history_stg',
  'INCREMENTAL', 'SCD2', 'employee_id',
  'updated_at',
  'FORMAT_DATETIME(''%Y-%m-%d %H:%M:%S'', MAX(updated_at))',
  '1970-01-01 00:00:00',
  'effective_from', 'effective_to',
  'is_current', 'is_active',
  'large',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0009  contract_history  MSSQL  INCREMENTAL SCD2  large → Dataflow path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  incremental_column, incremental_bq_aggr, incremental_default,
  scd2_effective_from_col, scd2_effective_to_col,
  scd2_is_current_col, scd2_is_active_col,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000009',
  'c0000000-0000-0000-0000-000000000003',
  'b0000000-0000-0000-0000-000000000003',
  'dbo', 'contract_history',
  'my-gcp-project-dev', 'hr', 'contract_history',
  'work', 'hr_contract_history_stg',
  'INCREMENTAL', 'SCD2', 'contract_id',
  'modified_date',
  'FORMAT_DATETIME(''%Y-%m-%d %H:%M:%S'', MAX(modified_date))',
  '1970-01-01 00:00:00',
  'effective_from', 'effective_to',
  'is_current', 'is_active',
  'large',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- ══════════════════════════════════════════════════════════════════════════
-- Job 4 — FULL_LOAD / 0 1 * * *  (parallel full-load test, all small / CF)
-- ══════════════════════════════════════════════════════════════════════════

-- d...0010  reference_data  PostgreSQL  FULL_LOAD  small → CF path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000010',
  'c0000000-0000-0000-0000-000000000004',
  'b0000000-0000-0000-0000-000000000004',
  'public', 'reference_data',
  'my-gcp-project-dev', 'raw', 'reference_data',
  'work', 'raw_reference_data_stg',
  'FULL_LOAD', NULL, NULL,
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- d...0011  config_settings  MSSQL  FULL_LOAD  small → CF path
INSERT INTO batch_table_config (
  table_config_id, job_id, connection_id,
  source_schema, source_table,
  target_project, target_dataset, target_table,
  target_staging_dataset, target_staging_table,
  load_type, scd_type, merge_key,
  expected_data_size,
  active, created_at, updated_at, created_by
) VALUES (
  'd0000000-0000-0000-0000-000000000011',
  'c0000000-0000-0000-0000-000000000004',
  'b0000000-0000-0000-0000-000000000004',
  'dbo', 'config_settings',
  'my-gcp-project-dev', 'raw', 'config_settings',
  'work', 'raw_config_settings_stg',
  'FULL_LOAD', NULL, NULL,
  'small',
  TRUE, NOW(), NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 6. Column configs
-- ---------------------------------------------------------------------------

-- ── customers  (d...0001, PostgreSQL FULL_LOAD small  — originally MySQL)
--    created_at is the partition key
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000001', 'd0000000-0000-0000-0000-000000000001',
   'customer_id', 'INT64',  TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000002', 'd0000000-0000-0000-0000-000000000001',
   'name',        'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000003', 'd0000000-0000-0000-0000-000000000001',
   'email',       'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000004', 'd0000000-0000-0000-0000-000000000001',
   'country',     'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000005', 'd0000000-0000-0000-0000-000000000001',
   'created_at',  'STRING', FALSE, FALSE, FALSE, TRUE,  TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 5, NOW(), NOW());

-- ── products  (d...0002, PostgreSQL FULL_LOAD large)
--    legacy_sku is an intentional inactive metadata row for generator tests.
--    It does not exist in the current RDS source table and must stay excluded
--    from schema sync and extract SQL.
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000011', 'd0000000-0000-0000-0000-000000000002',
   'product_id',  'INT64',   TRUE,  FALSE, FALSE, FALSE, TRUE,  TRUE,  NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000012', 'd0000000-0000-0000-0000-000000000002',
   'name',        'STRING',  FALSE, FALSE, FALSE, FALSE, TRUE,  TRUE,  NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000013', 'd0000000-0000-0000-0000-000000000002',
   'price',       'NUMERIC', FALSE, FALSE, FALSE, FALSE, TRUE,  TRUE,  NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000014', 'd0000000-0000-0000-0000-000000000002',
   'category',    'STRING',  FALSE, TRUE,  FALSE, FALSE, TRUE,  TRUE,  NULL, 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000015', 'd0000000-0000-0000-0000-000000000002',
   'created_at',  'STRING',  FALSE, FALSE, FALSE, FALSE, TRUE,  TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 5, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000016', 'd0000000-0000-0000-0000-000000000002',
   'legacy_sku',  'STRING',  FALSE, TRUE,  FALSE, FALSE, FALSE, FALSE, NULL, 6, NOW(), NOW());

-- ── inventory  (d...0003, PostgreSQL FULL_LOAD small  — originally MSSQL)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000021', 'd0000000-0000-0000-0000-000000000003',
   'sku',          'STRING', TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000022', 'd0000000-0000-0000-0000-000000000003',
   'warehouse_id', 'INT64',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000023', 'd0000000-0000-0000-0000-000000000003',
   'qty_on_hand',  'INT64',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000024', 'd0000000-0000-0000-0000-000000000003',
   'updated_at',   'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 4, NOW(), NOW());

-- ── orders  (d...0004, PostgreSQL INCREMENTAL SCD1 small  — originally MySQL, has filter_condition)
--    order_date is the partition key
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000031', 'd0000000-0000-0000-0000-000000000004',
   'order_id',     'INT64',   TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000032', 'd0000000-0000-0000-0000-000000000004',
   'customer_id',  'INT64',   FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000033', 'd0000000-0000-0000-0000-000000000004',
   'status',       'STRING',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000034', 'd0000000-0000-0000-0000-000000000004',
   'total_amount', 'NUMERIC', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000035', 'd0000000-0000-0000-0000-000000000004',
   'order_date',   'STRING',  FALSE, FALSE, FALSE, TRUE,  TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD'')', 5, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000036', 'd0000000-0000-0000-0000-000000000004',
   'updated_at',   'STRING',  FALSE, FALSE, TRUE,  FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 6, NOW(), NOW());

-- ── transactions  (d...0005, PostgreSQL INCREMENTAL SCD2 large  — originally MySQL)
-- SCD2 book-keeping cols (effective_from/to, is_current, is_active) are NOT
-- extracted from source — the merge function adds them.
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000041', 'd0000000-0000-0000-0000-000000000005',
   'txn_id',       'INT64',   TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000042', 'd0000000-0000-0000-0000-000000000005',
   'order_id',     'INT64',   FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000043', 'd0000000-0000-0000-0000-000000000005',
   'amount',       'NUMERIC', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000044', 'd0000000-0000-0000-0000-000000000005',
   'status',       'STRING',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000045', 'd0000000-0000-0000-0000-000000000005',
   'txn_date',     'STRING',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD'')', 5, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000046', 'd0000000-0000-0000-0000-000000000005',
   'updated_at',   'STRING',  FALSE, FALSE, TRUE,  FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 6, NOW(), NOW());

-- ── audit_events  (d...0006, PostgreSQL INCREMENTAL SCD1 small)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000051', 'd0000000-0000-0000-0000-000000000006',
   'event_id',    'INT64',  TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000052', 'd0000000-0000-0000-0000-000000000006',
   'user_id',     'INT64',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000053', 'd0000000-0000-0000-0000-000000000006',
   'action',      'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000054', 'd0000000-0000-0000-0000-000000000006',
   'entity_type', 'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000055', 'd0000000-0000-0000-0000-000000000006',
   'event_time',  'STRING', FALSE, FALSE, TRUE,  FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 5, NOW(), NOW());

-- ── user_sessions  (d...0007, PostgreSQL INCREMENTAL SCD1 small  — originally MySQL)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000061', 'd0000000-0000-0000-0000-000000000007',
   'session_id',     'STRING', TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000062', 'd0000000-0000-0000-0000-000000000007',
   'user_id',        'INT64',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000063', 'd0000000-0000-0000-0000-000000000007',
   'ip_address',     'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000064', 'd0000000-0000-0000-0000-000000000007',
   'last_active_at', 'STRING', FALSE, FALSE, TRUE,  FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 4, NOW(), NOW());

-- ── employee_history  (d...0008, PostgreSQL INCREMENTAL SCD2 large)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000071', 'd0000000-0000-0000-0000-000000000008',
   'employee_id',  'INT64',  TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000072', 'd0000000-0000-0000-0000-000000000008',
   'full_name',    'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000073', 'd0000000-0000-0000-0000-000000000008',
   'department',   'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000074', 'd0000000-0000-0000-0000-000000000008',
   'job_title',    'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000075', 'd0000000-0000-0000-0000-000000000008',
   'updated_at',   'STRING', FALSE, FALSE, TRUE,  FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 5, NOW(), NOW());

-- ── contract_history  (d...0009, PostgreSQL INCREMENTAL SCD2 large  — originally MSSQL)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000081', 'd0000000-0000-0000-0000-000000000009',
   'contract_id',   'INT64',  TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000082', 'd0000000-0000-0000-0000-000000000009',
   'employee_id',   'INT64',  FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000083', 'd0000000-0000-0000-0000-000000000009',
   'contract_type', 'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000084', 'd0000000-0000-0000-0000-000000000009',
   'start_date',    'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD'')', 4, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000085', 'd0000000-0000-0000-0000-000000000009',
   'modified_date', 'STRING', FALSE, FALSE, TRUE,  FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 5, NOW(), NOW());

-- ── reference_data  (d...0010, PostgreSQL FULL_LOAD small)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000091', 'd0000000-0000-0000-0000-000000000010',
   'code',        'STRING', TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000092', 'd0000000-0000-0000-0000-000000000010',
   'description', 'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000093', 'd0000000-0000-0000-0000-000000000010',
   'category',    'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000094', 'd0000000-0000-0000-0000-000000000010',
   'active',      'BOOL',   FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 4, NOW(), NOW());

-- ── config_settings  (d...0011, PostgreSQL FULL_LOAD small  — originally MSSQL)
INSERT INTO batch_column_config
  (column_config_id, table_config_id, column_name, target_data_type,
   is_primary_key, is_nullable, is_incremental_col, is_partition_key, is_active, include,
   source_cast_expr, column_order, created_at, updated_at)
VALUES
  ('e0000000-0000-0000-0000-000000000101', 'd0000000-0000-0000-0000-000000000011',
   'setting_key',   'STRING', TRUE,  FALSE, FALSE, FALSE, TRUE, TRUE, NULL, 1, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000102', 'd0000000-0000-0000-0000-000000000011',
   'setting_value', 'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 2, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000103', 'd0000000-0000-0000-0000-000000000011',
   'description',   'STRING', FALSE, TRUE,  FALSE, FALSE, TRUE, TRUE, NULL, 3, NOW(), NOW()),
  ('e0000000-0000-0000-0000-000000000104', 'd0000000-0000-0000-0000-000000000011',
   'updated_at',    'STRING', FALSE, FALSE, FALSE, FALSE, TRUE, TRUE,
   'TO_CHAR(%s,''YYYY-MM-DD HH24:MI:SS'')', 4, NOW(), NOW());

-- =============================================================================
-- Streaming pipeline test seed data
-- Covers:
--   • Shared AWS SQS source queue in eu-north-1
--   • One Cloud Function mode pipeline
--   • One Dataflow mode pipeline
--   • Source/sink connectors, policy, schedule, scaling, runtime,
--     contracts, DQ mappings, deployment history, and alert config
-- =============================================================================

-- ---------------------------------------------------------------------------
-- 13. Shared platform config for streaming OIDC auth fallback
-- ---------------------------------------------------------------------------
INSERT INTO platform_config (
  env_id, config_key, config_value, config_type, description, created_at, updated_at
) VALUES (
  'a0000000-0000-0000-0000-000000000001',
  'aws_oidc_role_arn',
  'arn:aws:iam::905418319372:role/gcp-streaming-mvp-oidc',
  'string',
  'Shared AWS OIDC role ARN used by streaming source validation/runtime when connector config does not override it.',
  NOW(), NOW()
)
ON CONFLICT (config_key) DO UPDATE SET
  env_id = EXCLUDED.env_id,
  config_value = EXCLUDED.config_value,
  config_type = EXCLUDED.config_type,
  description = EXCLUDED.description,
  updated_at = EXCLUDED.updated_at;

-- ---------------------------------------------------------------------------
-- 14. Streaming pipelines parent rows
-- ---------------------------------------------------------------------------
INSERT INTO pipelines (
  pipeline_id, env_id, name, pipeline_type, state, created_at, updated_at, created_by
) VALUES
(
  'f0000000-0000-0000-0000-000000000001',
  'a0000000-0000-0000-0000-000000000001',
  'streaming_orders_cf',
  'streaming',
  'active',
  NOW(), NOW(), 'seed_script'
),
(
  'f0000000-0000-0000-0000-000000000002',
  'a0000000-0000-0000-0000-000000000001',
  'streaming_orders_dataflow',
  'streaming',
  'active',
  NOW(), NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 15. Streaming connectors
-- ---------------------------------------------------------------------------
INSERT INTO streaming_connectors (
  connector_id, env_id, name, type, config, status, created_at, updated_at, created_by, is_validated
) VALUES
(
  'f1000000-0000-0000-0000-000000000001',
  'a0000000-0000-0000-0000-000000000001',
  'sqs-streaming-mvp-queue-cf',
  'aws_sqs_source',
  '{
    "queue_url": "https://sqs.eu-north-1.amazonaws.com/905418319372/streaming-mvp-queue",
    "aws_region": "eu-north-1",
    "auth_method": "oidc",
    "aws_oidc_role_arn": "arn:aws:iam::905418319372:role/gcp-streaming-mvp-oidc",
    "batch_size": 10,
    "wait_time_seconds": 5,
    "visibility_timeout": 120,
    "sink_max_retries": 2,
    "sink_retry_delay_seconds": 2.0
  }'::jsonb,
  'active', NOW(), NOW(), 'seed_script', TRUE
),
(
  'f1000000-0000-0000-0000-000000000002',
  'a0000000-0000-0000-0000-000000000001',
  'pubsub-orders-events-cf',
  'gcp_pubsub_sink',
  '{
    "project_id": "my-gcp-project-dev",
    "topic": "orders-events-cf"
  }'::jsonb,
  'active', NOW(), NOW(), 'seed_script', TRUE
),
(
  'f1000000-0000-0000-0000-000000000003',
  'a0000000-0000-0000-0000-000000000001',
  'bq-my-gcp-project-dev.raw_streaming.orders_cf',
  'gcp_bq_sink',
  '{
    "project_id": "my-gcp-project-dev",
    "dataset_id": "raw_streaming",
    "table_id": "orders_cf"
  }'::jsonb,
  'active', NOW(), NOW(), 'seed_script', TRUE
),
(
  'f1000000-0000-0000-0000-000000000004',
  'a0000000-0000-0000-0000-000000000001',
  'sqs-streaming-mvp-queue-dataflow',
  'aws_sqs_source',
  '{
    "queue_url": "https://sqs.eu-north-1.amazonaws.com/905418319372/streaming-mvp-queue",
    "aws_region": "eu-north-1",
    "auth_method": "oidc",
    "batch_size": 10,
    "wait_time_seconds": 5,
    "visibility_timeout": 120,
    "sink_max_retries": 2,
    "sink_retry_delay_seconds": 2.0
  }'::jsonb,
  'active', NOW(), NOW(), 'seed_script', TRUE
),
(
  'f1000000-0000-0000-0000-000000000005',
  'a0000000-0000-0000-0000-000000000001',
  'bq-my-gcp-project-dev.raw_streaming.orders_dataflow',
  'gcp_bq_sink',
  '{
    "project_id": "my-gcp-project-dev",
    "dataset_id": "raw_streaming",
    "table_id": "orders_dataflow"
  }'::jsonb,
  'active', NOW(), NOW(), 'seed_script', TRUE
);

-- ---------------------------------------------------------------------------
-- 16. Streaming pipeline child rows
-- ---------------------------------------------------------------------------
INSERT INTO streaming_pipelines (
  pipeline_id, source_connector_id, runtime_mode
) VALUES
(
  'f0000000-0000-0000-0000-000000000001',
  'f1000000-0000-0000-0000-000000000001',
  'cloud_function'
),
(
  'f0000000-0000-0000-0000-000000000002',
  'f1000000-0000-0000-0000-000000000004',
  'dataflow'
);

-- ---------------------------------------------------------------------------
-- 17. Streaming policy
-- ---------------------------------------------------------------------------
INSERT INTO streaming_pipeline_policy (
  pipeline_id, event_id_path, event_time_path,
  dedupe_window_seconds, generate_event_id, event_id_strategy
) VALUES
(
  'f0000000-0000-0000-0000-000000000001',
  ARRAY['order_id', 'event_type'],
  '$.timestamp',
  3600,
  TRUE,
  'sha256'
),
(
  'f0000000-0000-0000-0000-000000000002',
  ARRAY['order_id', 'event_type'],
  '$.timestamp',
  3600,
  TRUE,
  'sha256'
);

-- ---------------------------------------------------------------------------
-- 18. Streaming schedule
-- ---------------------------------------------------------------------------
INSERT INTO streaming_pipeline_schedule (
  pipeline_id, schedule_minutes, phase_a_seconds, function_timeout_seconds,
  phase_c_seconds, overlap_grace_seconds, event_log_retention_days,
  event_log_archive_enabled, event_log_archive_table, scheduler_cron,
  instance_check_interval_seconds, pending_batch_size, updated_at, updated_by
) VALUES
(
  'f0000000-0000-0000-0000-000000000001',
  15, 120, 1800, 60, 10, 30,
  FALSE, NULL, '*/15 * * * *',
  5, 100, NOW(), 'seed_script'
),
(
  'f0000000-0000-0000-0000-000000000002',
  10, 120, 1800, 60, 10, 30,
  FALSE, NULL, '*/10 * * * *',
  5, 100, NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 19. Streaming scaling policy
-- ---------------------------------------------------------------------------
INSERT INTO streaming_pipeline_scaling_policy (
  pipeline_id, enable_pubsub, enable_dataflow, backlog_threshold,
  lag_seconds_threshold, error_rate_threshold, throughput_threshold_eps,
  evaluation_window_seconds, worker_machine_type, min_workers, max_workers,
  updated_at, updated_by
) VALUES
(
  'f0000000-0000-0000-0000-000000000001',
  TRUE, FALSE, 1000, 120, 0.05, 200,
  300, 'n1-standard-2', 1, 3,
  NOW(), 'seed_script'
),
(
  'f0000000-0000-0000-0000-000000000002',
  TRUE, TRUE, 1000, 120, 0.05, 200,
  300, 'n1-standard-2', 1, 5,
  NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 20. Streaming sinks
-- ---------------------------------------------------------------------------
INSERT INTO streaming_pipeline_sinks (
  sink_id, pipeline_id, connector_id, sink_type, enabled, order_index
) VALUES
(
  'f2000000-0000-0000-0000-000000000001',
  'f0000000-0000-0000-0000-000000000001',
  'f1000000-0000-0000-0000-000000000002',
  'pubsub',
  TRUE,
  0
),
(
  'f2000000-0000-0000-0000-000000000002',
  'f0000000-0000-0000-0000-000000000001',
  'f1000000-0000-0000-0000-000000000003',
  'bigquery_storage_write',
  TRUE,
  1
),
(
  'f2000000-0000-0000-0000-000000000003',
  'f0000000-0000-0000-0000-000000000002',
  'f1000000-0000-0000-0000-000000000005',
  'bigquery_storage_write',
  TRUE,
  0
);

-- ---------------------------------------------------------------------------
-- 21. Streaming runtime resources
-- ---------------------------------------------------------------------------
INSERT INTO streaming_pipeline_runtime (
  pipeline_id, pubsub_topic, pubsub_subscription, pubsub_exactly_once_enabled,
  dataflow_template_gcs_path, dataflow_job_id, service_account_email, dlq_topic,
  kms_key, last_deployed_at
) VALUES
(
  'f0000000-0000-0000-0000-000000000001',
  'projects/my-gcp-project-dev/topics/orders-events-cf',
  'projects/my-gcp-project-dev/subscriptions/orders-events-cf-sub',
  FALSE,
  NULL,
  NULL,
  'sa-streaming-cf-rt@my-gcp-project-dev.iam.gserviceaccount.com',
  'projects/my-gcp-project-dev/topics/orders-events-cf-dlq',
  NULL,
  NOW()
),
(
  'f0000000-0000-0000-0000-000000000002',
  'projects/my-gcp-project-dev/topics/relay-streaming-orders-dataflow',
  'projects/my-gcp-project-dev/subscriptions/relay-streaming-orders-dataflow-sub',
  FALSE,
  'gs://atg-event-streaming-source-code/dataflow-templates/streaming/metadata.json',
  '2026-04-22_00_00_00-1000000000000000000',
  'sa-streaming-df-relay@my-gcp-project-dev.iam.gserviceaccount.com',
  'projects/my-gcp-project-dev/topics/orders-events-dataflow-dlq',
  NULL,
  NOW()
);

-- ---------------------------------------------------------------------------
-- 22. Streaming contracts
-- ---------------------------------------------------------------------------
INSERT INTO streaming_data_contracts (
  contract_id, service_name, service_identifier_field,
  service_identifier_value, contract_schema, version, is_active,
  created_at, updated_at, created_by
) VALUES
(
  'f3000000-0000-0000-0000-000000000001',
  'order-service',
  'source_service',
  'order-service',
  '{"type": "object", "required": ["event_id", "order_id", "event_type", "amount", "currency", "timestamp", "source_service"], "properties": {
      "event_id":      {"type": "string"},
      "order_id":      {"type": "string"},
      "event_type":    {"type": "string"},
      "amount":        {"type": "number"},
      "timestamp":     {"type": "string"},
      "source_service":{"type": "string"},
      "customer_id":   {"type": "integer"},
      "status":        {"type": "string"},
      "currency":      {"type": "string"},
      "service_name":  {"type": "string"},
      "created_at":    {"type": "string"},
      "updated_at":    {"type": "string"}
    }}'::jsonb,
  1, TRUE, NOW(), NOW(), 'seed_script'
),
(
  'f3000000-0000-0000-0000-000000000002',
  'payment-service',
  'source_service',
  'payment-service',
  '{"type": "object", "required": ["event_id", "order_id", "event_type", "amount", "currency", "timestamp", "source_service"], "properties": {
      "event_id":      {"type": "string"},
      "order_id":      {"type": "string"},
      "event_type":    {"type": "string"},
      "amount":        {"type": "number"},
      "timestamp":     {"type": "string"},
      "source_service":{"type": "string"},
      "customer_id":   {"type": "integer"},
      "status":        {"type": "string"},
      "currency":      {"type": "string"},
      "service_name":  {"type": "string"},
      "created_at":    {"type": "string"},
      "updated_at":    {"type": "string"}
    }}'::jsonb,
  1, TRUE, NOW(), NOW(), 'seed_script'
),
(
  'f3000000-0000-0000-0000-000000000003',
  'inventory-service',
  'source_service',
  'inventory-service',
  '{
    "type": "object",
    "required": ["event_id", "sku", "warehouse_id", "event_type", "quantity_delta", "timestamp", "source_service"],
    "properties": {
      "event_id": {"type": "string"},
      "sku": {"type": "string"},
      "warehouse_id": {"type": "string"},
      "event_type": {"type": "string"},
      "quantity_delta": {"type": "integer"},
      "timestamp": {"type": "string"},
      "source_service": {"type": "string"}
    }
  }'::jsonb,
  1, TRUE, NOW(), NOW(), 'seed_script'
)
ON CONFLICT (service_name) DO UPDATE SET
  service_identifier_field = EXCLUDED.service_identifier_field,
  service_identifier_value = EXCLUDED.service_identifier_value,
  contract_schema          = EXCLUDED.contract_schema,
  version                  = EXCLUDED.version,
  is_active                = EXCLUDED.is_active,
  updated_at               = NOW();

-- ---------------------------------------------------------------------------
-- 23. Streaming DQ mappings
-- ---------------------------------------------------------------------------
INSERT INTO dq_rule_mapping (
  mapping_id, rule_id, streaming_pipeline_id, column_name, config, dq_phase,
  auto_generated, enabled, created_at, created_by, updated_at, updated_by
) VALUES
(
  'f4000000-0000-0000-0000-000000000001',
  '00000000-0000-0000-0000-000000000002',
  'f0000000-0000-0000-0000-000000000001',
  'amount',
  '{"min": 0, "max": 100000}'::jsonb,
  'pre_load',
  FALSE, TRUE, NOW(), 'seed_script', NOW(), 'seed_script'
),
(
  'f4000000-0000-0000-0000-000000000002',
  '00000000-0000-0000-0000-000000000002',
  'f0000000-0000-0000-0000-000000000002',
  'amount',
  '{"min": 0, "max": 100000}'::jsonb,
  'pre_load',
  FALSE, TRUE, NOW(), 'seed_script', NOW(), 'seed_script'
);

-- ---------------------------------------------------------------------------
-- 24. Streaming deployment history
-- ---------------------------------------------------------------------------
INSERT INTO deployments (
  deployment_id, pipeline_id, config_version, desired_spec_snapshot, status,
  error_message, started_at, ended_at, triggered_by, effective_from, effective_to, is_current
) VALUES
(
  'stream-seed-cf-001',
  'f0000000-0000-0000-0000-000000000001',
  1,
  '{
    "source": {
      "queue_url": "https://sqs.eu-north-1.amazonaws.com/905418319372/streaming-mvp-queue",
      "aws_region": "eu-north-1",
      "auth_method": "oidc"
    },
    "runtime_mode": "cloud_function",
    "scheduler": {
      "scheduler_cron": "*/15 * * * *",
      "scheduler_timezone": "Etc/UTC",
      "scheduler_job_name": "streaming-orders-cf-job"
    },
    "infra": {
      "region": "us-central1",
      "location": "us-central1"
    }
  }'::jsonb,
  'SUCCEEDED',
  NULL,
  NOW(), NOW(), 'seed_script', NOW(), NULL, TRUE
),
(
  'stream-seed-df-001',
  'f0000000-0000-0000-0000-000000000002',
  1,
  '{
    "source": {
      "queue_url": "https://sqs.eu-north-1.amazonaws.com/905418319372/streaming-mvp-queue",
      "aws_region": "eu-north-1",
      "auth_method": "oidc"
    },
    "runtime_mode": "dataflow",
    "scheduler": {
      "scheduler_cron": "*/10 * * * *",
      "scheduler_timezone": "Etc/UTC",
      "scheduler_job_name": "streaming-orders-dataflow-job"
    },
    "infra": {
      "region": "us-central1",
      "location": "us-central1"
    }
  }'::jsonb,
  'SUCCEEDED',
  NULL,
  NOW(), NOW(), 'seed_script', NOW(), NULL, TRUE
);

-- ---------------------------------------------------------------------------
-- 25. Streaming alert config
-- ---------------------------------------------------------------------------
INSERT INTO pipeline_alert_config (
  alert_id, pipeline_id, alert_type, enabled, recipients, notification_groups,
  slack_webhook, threshold, report_cron, created_by, updated_at
) VALUES
(
  'f5000000-0000-0000-0000-000000000001',
  'f0000000-0000-0000-0000-000000000001',
  'job_failure',
  TRUE,
  '["streaming-ops@example.com"]'::jsonb,
  '[{"name": "streaming-ops", "emails": ["streaming-ops@example.com"]}]'::jsonb,
  NULL,
  '{}'::jsonb,
  NULL,
  'seed_script',
  NOW()
),
(
  'f5000000-0000-0000-0000-000000000002',
  'f0000000-0000-0000-0000-000000000002',
  'job_failure',
  TRUE,
  '["streaming-ops@example.com"]'::jsonb,
  '[{"name": "streaming-ops", "emails": ["streaming-ops@example.com"]}]'::jsonb,
  NULL,
  '{}'::jsonb,
  NULL,
  'seed_script',
  NOW()
);


-- ---------------------------------------------------------------------------
-- 26. Batch Bastion Manual Entry
-- ---------------------------------------------------------------------------

insert into batch_jump_host
select 'a0000000-0000-0000-1111-000000000001' jump_host_id,
'a0000000-0000-0000-0000-000000000001' env_id,
'aws_rds_batch_bastion' name,
'aws' network_provider,
'ap-south-1' network_region,
null network_account_id,
'oidc_role' control_plane_auth_mode, 
null control_plane_role_arn,
'13.233.178.118' host,
22 port,
'ec2-user' username,
'batch-bastion-private-key' private_key_secret_ref,
'i-0340903399a78adc9' instance_id,
't3.micro' instance_type,
'vpc-01165fd646dbcabae' vpc_id,
'subnet-0beb7085e23ab426d' subnet_id,
'sg-0c4e5409f2384faed' security_group_id,
'active' status,
'unknown' health_status,
null notes,
NOW() created_at,
NOW() updated_at,
'user' created_by
;
