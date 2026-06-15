-- =============================================================================
-- drop_all_tables.sql — wipe the control-plane schema for a clean rebuild.
--
-- Used by the bootstrap script (option 7) before re-applying
-- control_plane_data_plane.sql.  Every DROP uses CASCADE so FK order
-- does not matter.
--
-- DO NOT run this against a production database.
-- =============================================================================

-- DQ framework
DROP TABLE IF EXISTS dq_run_log          CASCADE;
DROP TABLE IF EXISTS dq_rule_mapping     CASCADE;
DROP TABLE IF EXISTS dq_rule_catalog     CASCADE;

-- Batch runtime / config
DROP TABLE IF EXISTS batch_run_resource_log   CASCADE;
DROP TABLE IF EXISTS batch_run_log       CASCADE;
DROP TABLE IF EXISTS batch_target_state  CASCADE;
DROP TABLE IF EXISTS batch_jump_host_runtime_lease CASCADE;
DROP TABLE IF EXISTS batch_source_change_audit CASCADE;
DROP TABLE IF EXISTS batch_schema_change_log CASCADE;
DROP TABLE IF EXISTS batch_column_config CASCADE;
DROP TABLE IF EXISTS batch_dag_group_member CASCADE;
DROP TABLE IF EXISTS batch_table_config  CASCADE;
DROP TABLE IF EXISTS batch_dag_group     CASCADE;
DROP TABLE IF EXISTS batch_type_map      CASCADE;
DROP TABLE IF EXISTS batch_job           CASCADE;
DROP TABLE IF EXISTS control_plane_runtime_config CASCADE;
DROP VIEW IF EXISTS batch_connection_runtime CASCADE;
DROP TABLE IF EXISTS batch_connection    CASCADE;
DROP TABLE IF EXISTS drive_file_registry CASCADE;
DROP TABLE IF EXISTS batch_google_drive_connector CASCADE;
DROP TABLE IF EXISTS batch_google_sheets_connector CASCADE;
DROP TABLE IF EXISTS batch_rdbms_connector CASCADE;
DROP TABLE IF EXISTS batch_jump_host     CASCADE;
DROP TABLE IF EXISTS batch_connectors    CASCADE;
DROP TABLE IF EXISTS batch_destination   CASCADE;

-- Streaming data-plane
DROP TABLE IF EXISTS streaming_instance_registry        CASCADE;
DROP TABLE IF EXISTS streaming_event_log                CASCADE;

-- Streaming control-plane (child tables first)
DROP TABLE IF EXISTS streaming_schema_change_log        CASCADE;
DROP TABLE IF EXISTS streaming_transforms               CASCADE;
DROP TABLE IF EXISTS streaming_pipeline_runtime         CASCADE;
DROP TABLE IF EXISTS streaming_pipeline_sinks           CASCADE;
DROP TABLE IF EXISTS streaming_pipeline_scaling_policy  CASCADE;
DROP TABLE IF EXISTS streaming_pipeline_schedule        CASCADE;
DROP TABLE IF EXISTS streaming_pipeline_policy          CASCADE;
DROP TABLE IF EXISTS streaming_data_contracts           CASCADE;
DROP TABLE IF EXISTS streaming_pipelines                CASCADE;
DROP TABLE IF EXISTS streaming_connectors               CASCADE;

-- Shared
DROP TABLE IF EXISTS pipeline_alert_config CASCADE;
DROP TABLE IF EXISTS okta_group_policy     CASCADE;
DROP TABLE IF EXISTS platform_config       CASCADE;
DROP TABLE IF EXISTS cp_deployments CASCADE;
DROP TABLE IF EXISTS deployments    CASCADE;
DROP TABLE IF EXISTS audit_log      CASCADE;
DROP TABLE IF EXISTS pipelines      CASCADE;
DROP TABLE IF EXISTS login_info     CASCADE;
DROP TABLE IF EXISTS environments   CASCADE;
