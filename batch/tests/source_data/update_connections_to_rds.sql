-- =============================================================================
-- update_connections_to_rds.sql
--
-- Run this against the CONTROL-PLANE PostgreSQL DB (not the source RDS).
-- It rewires all three batch_connection rows to point at your single
-- AWS RDS PostgreSQL instance so every DAG extract hits the same host.
--
-- Replace the three placeholder values before running:
--   <RDS_HOST>      e.g.  mydb.cluster-abc123.us-east-1.rds.amazonaws.com
--   <RDS_PORT>      e.g.  5432
--   <SECRET_ARN>    e.g.  projects/my-gcp-project-dev/secrets/rds-pg-creds/versions/latest
-- =============================================================================

BEGIN;

-- MySQL connection → now points at Postgres RDS, schema: app_db
UPDATE batch_connection
SET
    db_type      = 'postgres',
    jdbc_url     = 'jdbc:postgresql://<RDS_HOST>:<RDS_PORT>/app_db',
    driver_class = 'org.postgresql.Driver',
    driver_jar_gcs = 'gs://my-bucket/jars/postgresql-42.7.3.jar',
    secret_ref   = '<SECRET_ARN>',
    updated_at   = NOW()
WHERE connection_id = 'b0000000-0000-0000-0000-000000000001';

-- PostgreSQL connection → same RDS host, same database
UPDATE batch_connection
SET
    jdbc_url     = 'jdbc:postgresql://<RDS_HOST>:<RDS_PORT>/app_db',
    secret_ref   = '<SECRET_ARN>',
    updated_at   = NOW()
WHERE connection_id = 'b0000000-0000-0000-0000-000000000002';

-- MSSQL connection → now points at Postgres RDS, schema: dbo
UPDATE batch_connection
SET
    db_type      = 'postgres',
    jdbc_url     = 'jdbc:postgresql://<RDS_HOST>:<RDS_PORT>/app_db',
    driver_class = 'org.postgresql.Driver',
    driver_jar_gcs = 'gs://my-bucket/jars/postgresql-42.7.3.jar',
    secret_ref   = '<SECRET_ARN>',
    updated_at   = NOW()
WHERE connection_id = 'b0000000-0000-0000-0000-000000000003';

COMMIT;

-- Verify
SELECT connection_id, name, db_type, jdbc_url
FROM batch_connection
WHERE env_id = 'a0000000-0000-0000-0000-000000000001'
ORDER BY name;
