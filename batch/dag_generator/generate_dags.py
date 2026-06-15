#!/usr/bin/env python3
"""
generate_dags.py — Batch DAG generator backed by the PostgreSQL control plane.

Reads active batch pipeline configuration from the PostgreSQL control-plane DB
(batch_job + batch_table_config + batch_column_config) and writes Airflow DAG
files to the configured output directory.

Grouping / chunking
-------------------
Tables are already grouped by batch_job (auto-derived from the grouping key).
When a job has more tables than max_tables_per_dag, the generator produces
multiple chunk files — all sharing the same job_id and schedule.

Generated DAG pattern (per table)
-----------------------------------
  INCREMENTAL + SCD1:
    <table>_get_watermark  (PythonOperator)
    <table>_extract        (DataflowStartFlexTemplateOperator)
    <table>_upsert         (PythonOperator → big_query_merge_function)

  FULL_LOAD  (scd_type is ignored / NULL):
    <table>_extract        (DataflowStartFlexTemplateOperator)
    <table>_truncate_load  (PythonOperator → truncate_bigquery_table)

  INCREMENTAL + SCD2:
    <table>_get_watermark  (PythonOperator)
    <table>_extract        (DataflowStartFlexTemplateOperator)
    <table>_scd2_merge     (PythonOperator → big_query_scd2_merge_function)

Usage
-----
  python generate_dags.py [--config PATH] [--output-dir PATH]
                          [--job-id UUID] [--deploy] [--dry-run]
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import subprocess
import sys
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from itertools import groupby
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import psycopg2
import psycopg2.extras

# ---------------------------------------------------------------------------
# JDBC driver config — managed by the framework, not user input.
# JARs are uploaded to the Dataflow staging bucket during control-plane
# bootstrap (scripts/bootstrap_streaming_control_plane.sh).
# ---------------------------------------------------------------------------

# Placeholder resolved at generation time from inp.gcp_project_id +
# the job's temp_bucket (same bucket used for Dataflow staging).
# Format: gs://<dataflow_bucket>/jars/<jar_file>
JDBC_DRIVER_CONFIG: dict[str, dict[str, str]] = {
    "postgres": {
        "driverClassName": "org.postgresql.Driver",
        "driverJars_tpl":  "gs://{dataflow_bucket}/jars/postgresql-42.7.3.jar",
    },
    "mysql": {
        "driverClassName": "com.mysql.cj.jdbc.Driver",
        "driverJars_tpl":  "gs://{dataflow_bucket}/jars/mysql-connector-java-8.0.33.jar",
    },
    "mssql": {
        "driverClassName": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "driverJars_tpl":  "gs://{dataflow_bucket}/jars/mssql-jdbc-12.4.2.jre11.jar",
    },
}


def _resolve_jdbc_driver(db_type: str, dataflow_bucket: str) -> tuple[str, str]:
    """Return (driverJars, driverClassName) for a given db_type.

    dataflow_bucket should be a plain bucket name (no gs:// prefix) or a full
    gs:// URI; the /jars/ path is appended automatically.
    """
    cfg = JDBC_DRIVER_CONFIG.get((db_type or "").lower())
    if not cfg:
        raise ValueError(
            f"Unknown db_type {db_type!r}. Add it to JDBC_DRIVER_CONFIG in generate_dags.py."
        )
    # Strip any trailing slashes and gs:// prefix to get the plain bucket name.
    bucket = dataflow_bucket.strip().rstrip("/")
    if bucket.startswith("gs://"):
        bucket = bucket[len("gs://"):]
    driver_jars = cfg["driverJars_tpl"].replace("{dataflow_bucket}", bucket)
    return driver_jars, cfg["driverClassName"]


# ---------------------------------------------------------------------------
# Repo root bootstrap
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parents[2]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


# ---------------------------------------------------------------------------
# API-facing input / output contracts
# ---------------------------------------------------------------------------

@dataclass
class GenerateDagsInput:
    """All parameters needed to run a DAG generation job.

    Used by both the API endpoint (POST /api/v1/batch/dags/generate)
    and the CLI entrypoint (main).  The pg_conn_str is NOT included here
    because it is a runtime secret resolved by the caller.
    """
    # Generation scope
    job_id_filter: str | None = None      # None = all active jobs
    dry_run: bool = False                  # plan without writing files or connecting to DB

    # Generation settings
    max_tables_per_dag: int = 50
    size_history_window: int = 4
    size_downgrade_safety_factor: float = 0.8
    dag_start_date: str = "2024-01-01"
    output_dir: str = "batch/dags/generated"

    # Placeholders embedded in generated DAG file headers
    pg_conn_str_env_var: str = "CONTROL_PLANE_PG_URL"
    repo_root_env_var: str = "BATCH_REPO_ROOT"
    schedule_labels: dict[str, str] = field(default_factory=dict)
    guard_retries: int = 0
    guard_retry_delay_minutes: int = 5

    # GCP / Composer (required only when deploy=True)
    gcp_project_id: str = ""
    composer_dags_bucket: str = ""        # e.g. "gs://my-composer-bucket/dags"
    deploy: bool = False


@dataclass
class GenerateDagsResult:
    """Structured result returned by generate_dags()."""
    dag_ids: list[str]
    files_written: list[str]
    job_count: int
    dry_run: bool
    deployed: bool = False
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

# ---------------------------------------------------------------------------
# DAG file templates
# ---------------------------------------------------------------------------

_DAG_HEADER = '''\
# =============================================================================
# AUTO-GENERATED — DO NOT EDIT MANUALLY
# Generated by: batch/dag_generator/generate_dags.py
# Generated at: {generated_at}
# Job ID      : {job_id}
# Load type   : {load_type}
# Schedule    : {schedule}
# Chunk       : {chunk_index} / {total_chunks}  ({n_tables} tables)
# =============================================================================
from __future__ import annotations

import os
import logging
import copy
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.utils.task_group import TaskGroup

# dag_util.py is deployed to the same folder as this DAG file.
# Composer adds the DAGs bucket root to sys.path automatically,
# so a sibling-file import works without any path manipulation.
_DAG_DIR = str(Path(__file__).resolve().parent)
if _DAG_DIR not in sys.path:
    sys.path.insert(0, _DAG_DIR)

from dag_util import (
    sync_bq_schema,
    get_max_dt_tm_func_default,
    big_query_merge_function,
    big_query_scd2_merge_function,
    truncate_bigquery_table,
    truncate_and_load_from_staging,
    log_run_to_postgres,
    log_resource_usage_to_postgres,
    log_small_extract_resource_usage_to_postgres,
    call_small_extractor_cf,
    call_workspace_extractor_cf,
    check_dataflow_extract_size,
    ensure_managed_bastions_for_tables,
    stop_managed_bastions_for_tables,
    acquire_batch_target_lock,
    release_batch_target_lock,
    run_dq_checks_for_table,
    log_task_success_to_postgres,
    log_task_failure_to_postgres,
    log_task_skipped_to_postgres,
    normalize_gcs_uri,
    resolve_control_plane_runtime_config_for_job,
    get_platform_config,
)

from airflow.models import Variable

# Prefer Airflow Variable (set via Composer Admin → Variables or
# gcloud composer environments update --update-airflow-variables).
# Falls back to the env var of the same name for local testing.
_PG_CONN_STR = Variable.get(
    "{pg_conn_str_env_var}",
    default_var=os.environ.get("{pg_conn_str_env_var}", ""),
)
_PROJECT_ID  = "{gcp_project_id}"
_JOB_ID = "{job_id}"
_RUNTIME_CONFIG = resolve_control_plane_runtime_config_for_job(_PG_CONN_STR, _JOB_ID)
_DESTINATION_REGION = "{destination_region}"
_WORKSPACE_EXTRACTOR_CF_URL = (
    _RUNTIME_CONFIG.get(f"workspace_extractor_url.{{_DESTINATION_REGION}}")
    or _RUNTIME_CONFIG.get("workspace_extractor_url")
    or ""
)
# DAG-originated Cloud Function calls must go through API Gateway.
_GW_URL = get_platform_config("api_gateway_url", _PG_CONN_STR) or ""
if not _GW_URL:
    logging.getLogger(__name__).error("platform_config.api_gateway_url is missing; DAG Cloud Function calls are disabled")
_SMALL_EXTRACTOR_CF_URL = (
    _RUNTIME_CONFIG.get(f"small_extractor_cf_url.{{_DESTINATION_REGION}}")
    or _RUNTIME_CONFIG.get("small_extractor_cf_url")
    or (f"{{_GW_URL.rstrip('/')}}/extraction/run" if _GW_URL else "")
)
_ALERT_URL = f"{{_GW_URL.rstrip('/')}}/alerts" if _GW_URL else ""
_CONTROL_PLANE_API_URL = (
    get_platform_config("control_plane_api_url", _PG_CONN_STR)
    or get_platform_config("orchestrator_url", _PG_CONN_STR)
    or ""
)
def _send_batch_alert(table_config_id: str, **context) -> None:
    """Best-effort failure notification to the alerting CF — never raises."""
    if not _ALERT_URL:
        _DAG_LOG.warning("Skipping batch alert because platform_config.api_gateway_url is not configured")
        return
    import requests as _req
    try:
        _DAG_LOG.info("Posting batch failure alert through API Gateway url=%s table_config_id=%s", _ALERT_URL, table_config_id)
        _req.post(
            _ALERT_URL,
            json={{
                "alert_type": "batch_failure",
                "pipeline_id": table_config_id,
                "pipeline_name": context.get("dag_run").dag_id if context.get("dag_run") else "",
                "job_type": "batch",
                "run_id": context.get("run_id", ""),
                "error_message": (
                    f"Batch failure for table_config_id={{table_config_id}}, "
                    f"dag_run_id={{context.get('run_id', '')}}"
                ),
            }},
            timeout=5,
        )
    except Exception as _exc:
        _DAG_LOG.warning("Alert notification failed (non-fatal): %s", _exc)


_DAG_LOG = logging.getLogger(__name__)


def _redact_dataflow_launch_body(body):
    safe_body = copy.deepcopy(body)
    sensitive_keys = {{
        "jdbc_url",
        "username",
        "secret_ref",
        "jump_private_key_secret_ref",
        "query",
    }}

    def _redact(value):
        if isinstance(value, dict):
            return {{
                key: ("<redacted>" if key in sensitive_keys else _redact(child))
                for key, child in value.items()
            }}
        if isinstance(value, list):
            return [_redact(child) for child in value]
        return value

    return _redact(safe_body)


class LoggedDataflowStartFlexTemplateOperator(DataflowStartFlexTemplateOperator):
    def execute(self, context):
        safe_body = _redact_dataflow_launch_body(self.body)
        _DAG_LOG.info(
            "Launching Dataflow Flex Template task_id=%s project_id=%s location=%s "
            "impersonation_chain=%s body=%s",
            self.task_id,
            self.project_id,
            self.location,
            getattr(self, "impersonation_chain", None),
            json.dumps(safe_body, sort_keys=True),
        )
        try:
            result = super().execute(context)
            _DAG_LOG.info("Dataflow launch returned task_id=%s result=%s", self.task_id, result)
            return result
        except Exception:
            _DAG_LOG.exception(
                "Dataflow Flex Template launch failed task_id=%s project_id=%s location=%s. "
                "If no Dataflow job exists, this failure happened before the template container started.",
                self.task_id,
                self.project_id,
                self.location,
            )
            raise


_DAG_LOG.info(
    "[generated_dag:%s] file=%s schedule=%s chunk=%s/%s",
    "{dag_id}",
    Path(__file__).name,
    "{schedule}",
    {chunk_index},
    {total_chunks},
)


with DAG(
    dag_id="{dag_id}",
    description="Batch {load_type} — chunk {chunk_index}/{total_chunks}",
    schedule_interval="{schedule}",
    start_date=datetime({start_year}, {start_month}, {start_day}),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={{"retries": 0}},
    tags={tags},
) as dag:

    from airflow.operators.empty import EmptyOperator
    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

'''

# ---------- per-table blocks ----------

_WATERMARK_TASK = '''\
    {table_slug}_get_watermark = PythonOperator(
        task_id="{table_slug}_get_watermark",
        python_callable=get_max_dt_tm_func_default,
        op_kwargs={{
            "bq_prj_name": "{target_project}",
            "target_table":    "{target_dataset}.{target_table}",
            "svc_acct":    "{service_account}",
            "aggr_clause": {aggr_clause!r},
            "default_val": {incremental_default!r},
        }},
        retries=0,
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_EXTRACT_TASK = '''\
    {table_slug}_extract = LoggedDataflowStartFlexTemplateOperator(
        task_id="{table_slug}_extract",
        project_id=_PROJECT_ID,
        location="{dataflow_region}",
        body={{
            "launchParameter": {{
                "jobName": "{dataflow_job_name_prefix}-{{{{ ts_nodash | lower | replace('t', '-') }}}}",
                "containerSpecGcsPath": "{dataflow_template_gcs_path}",
                "parameters": {{
                    "db_type":            "{db_type}",
                    "jdbc_url":           "{jdbc_url}",
                    "username":           "{jdbc_username}",
                    "secret_ref":         "{secret_ref}",
                    "connection_mode":    "{connection_mode}",
                    "jump_host":          "{jump_host}",
                    "jump_port":          "{jump_port}",
                    "jump_user":          "{jump_user}",
                    "jump_private_key_secret_ref": "{jump_private_key_secret_ref}",
                    "tunnel_target_host_override": "{tunnel_target_host_override}",
                    "tunnel_target_port_override": "{tunnel_target_port_override}",
                    "tunnel_connect_timeout_sec": "{tunnel_connect_timeout_sec}",
                    "tunnel_keepalive_sec": "{tunnel_keepalive_sec}",
                    "query":              {source_query!r},
                    "output_table":       "{target_project}:{target_staging_dataset}.{target_staging_table}",
                    "bigquery_temp_dir":  {dataflow_temp_dir_var},
                    "fetch_size":         "1000",
                }},
                "environment": {{
                    "serviceAccountEmail": "{service_account}",
                    "tempLocation":        {dataflow_temp_dir_var},
                    {network_line}
                    {subnetwork_line}
                    {ip_configuration_line}
                    "numWorkers":          "{num_workers}",
                    "machineType":         "{machine_type}",
                }},
            }}
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_SCD1_UPSERT_TASK = '''\
    {table_slug}_upsert = PythonOperator(
        task_id="{table_slug}_upsert",
        python_callable=big_query_merge_function,
        op_kwargs={{
            "bq_prj_name":      "{target_project}",
            "svc_acct":         "{service_account}",
            "table_nm":         "{target_dataset}.{target_table}",
            "staging_table_nm": "{target_staging_dataset}.{target_staging_table}",
            "merge_key":        {merge_key!r},
            "table_schema":     {schema_json!r},
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_TRUNCATE_LOAD_TASK = '''\
    {table_slug}_truncate_load = PythonOperator(
        task_id="{table_slug}_truncate_load",
        python_callable=truncate_and_load_from_staging,
        op_kwargs={{
            "bq_prj_name":        "{target_project}",
            "target_dataset":         "{target_dataset}",
            "target_table":           "{target_table}",
            "target_staging_dataset": "{target_staging_dataset}",
            "target_staging_table":   "{target_staging_table}",
            "svc_acct":           "{service_account}",
            "table_schema":       {schema_json!r},
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_SCD2_MERGE_TASK = '''\
    {table_slug}_scd2_merge = PythonOperator(
        task_id="{table_slug}_scd2_merge",
        python_callable=big_query_scd2_merge_function,
        op_kwargs={{
            "bq_prj_name":      "{target_project}",
            "svc_acct":         "{service_account}",
            "table_nm":         "{target_dataset}.{target_table}",
            "staging_table_nm": "{target_staging_dataset}.{target_staging_table}",
            "merge_key":        {merge_key!r},
            "table_schema":     {schema_json!r},
            "eff_from_col":     {scd2_effective_from_col!r},
            "eff_to_col":       {scd2_effective_to_col!r},
            "is_current_col":   {scd2_is_current_col!r},
            "is_active_col":    {scd2_is_active_col!r},
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_SCHEMA_SYNC_TASK = '''\
    {table_slug}_schema_sync = PythonOperator(
        task_id="{table_slug}_schema_sync",
        python_callable=sync_bq_schema,
        op_kwargs={{
            "table_config_id": "{table_config_id}",
            "pg_conn_str":     _PG_CONN_STR,
            "target_project":      "{target_project}",
            "target_dataset":      "{target_dataset}",
            "target_table":        "{target_table}",
            "svc_acct":        "{service_account}",
            "target_staging_dataset": "{target_staging_dataset}",
            "target_staging_table":   "{target_staging_table}",
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_TARGET_GUARD_ACQUIRE_TASK = '''\
    {table_slug}_target_guard_acquire = PythonOperator(
        task_id="{table_slug}_target_guard_acquire",
        python_callable=acquire_batch_target_lock,
        op_kwargs={{
            "pg_conn_str":        _PG_CONN_STR,
            "table_config_id":    "{table_config_id}",
            "target_project":         "{target_project}",
            "target_dataset":         "{target_dataset}",
            "target_table":           "{target_table}",
            "target_staging_dataset": "{target_staging_dataset}",
            "target_staging_table":   "{target_staging_table}",
            "load_type":          "{load_type}",
            "dag_id":             "{dag_id}",
            "dag_run_id":         "{{{{ run_id }}}}",
            "task_id":            "{table_slug}_target_guard_acquire",
            "bootstrap_schedule": {bootstrap_schedule!r},
        }},
        retries={guard_retries},
        retry_delay=timedelta(minutes={guard_retry_delay_minutes}),
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_TARGET_GUARD_RELEASE_TASK = '''\
    {table_slug}_target_guard_release = PythonOperator(
        task_id="{table_slug}_target_guard_release",
        python_callable=release_batch_target_lock,
        trigger_rule="all_done",
        op_kwargs={{
            "pg_conn_str":         _PG_CONN_STR,
            "table_config_id":     "{table_config_id}",
            "target_project":          "{target_project}",
            "target_dataset":          "{target_dataset}",
            "target_table":            "{target_table}",
            "dag_run_id":          "{{{{ run_id }}}}",
            "completion_task_ids": {completion_task_ids!r},
            "bootstrap_schedule":  {bootstrap_schedule!r},
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_DQ_TASK = '''\
    {table_slug}_dq = PythonOperator(
        task_id="{table_slug}_dq",
        python_callable=run_dq_checks_for_table,
        op_kwargs={{
            "table_config_id": "{table_config_id}",
            "dag_run_id": "{{{{ run_id }}}}",
            "pg_conn_str": _PG_CONN_STR,
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_DEPENDENCY_INC_SCD1 = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_get_watermark >> {table_slug}_extract >> {table_slug}_upsert
    {table_slug}_upsert >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq] >> {table_slug}_alert_failure
'''

_DEPENDENCY_INC_SCD1_FILTER_ONLY = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_extract >> {table_slug}_upsert
    {table_slug}_upsert >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq] >> {table_slug}_alert_failure
'''

_DEPENDENCY_FULL_SCD1 = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_extract >> {table_slug}_truncate_load
    {table_slug}_truncate_load >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_truncate_load, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_truncate_load, {table_slug}_dq] >> {table_slug}_alert_failure
'''

_DEPENDENCY_INC_SCD2 = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_get_watermark >> {table_slug}_extract >> {table_slug}_scd2_merge
    {table_slug}_scd2_merge >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq] >> {table_slug}_alert_failure
'''

_DEPENDENCY_INC_SCD2_FILTER_ONLY = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_extract >> {table_slug}_scd2_merge
    {table_slug}_scd2_merge >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq] >> {table_slug}_alert_failure
'''

# ---------- CF (small-table) extract task ----------

_CF_EXTRACT_TASK = '''\
    {table_slug}_extract = PythonOperator(
        task_id="{table_slug}_extract",
        python_callable=call_small_extractor_cf,
        op_kwargs={{
            "cf_url":          _SMALL_EXTRACTOR_CF_URL,
            "table_config_id": "{table_config_id}",
            "pg_conn_str":     _PG_CONN_STR,
            "history_window":  {size_history_window},
            "load_mode_override": "{load_mode_override}",
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,  {filter_condition_comment}
    )
'''

_WORKSPACE_EXTRACT_TASK = '''\
    {table_slug}_extract = PythonOperator(
        task_id="{table_slug}_extract",
        python_callable=call_workspace_extractor_cf,
        op_kwargs={{
            "cf_url": _WORKSPACE_EXTRACTOR_CF_URL,
            "table_config_id": "{table_config_id}",
            "pg_conn_str": _PG_CONN_STR,
            "connector_type": "{connector_type}",
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

_ENSURE_MANAGED_BASTIONS_TASK = '''\
    ensure_managed_bastions = PythonOperator(
        task_id="ensure_managed_bastions",
        python_callable=ensure_managed_bastions_for_tables,
        op_kwargs={{
            "pg_conn_str": _PG_CONN_STR,
            "table_config_ids": {dataflow_table_config_ids!r},
            "control_plane_api_url": _CONTROL_PLANE_API_URL,
            "dag_id": "{{{{ dag.dag_id }}}}",
            "dag_run_id": "{{{{ run_id }}}}",
        }},
    )

    stop_managed_bastions = PythonOperator(
        task_id="stop_managed_bastions",
        python_callable=stop_managed_bastions_for_tables,
        trigger_rule="all_done",
        op_kwargs={{
            "pg_conn_str": _PG_CONN_STR,
            "table_config_ids": {dataflow_table_config_ids!r},
            "control_plane_api_url": _CONTROL_PLANE_API_URL,
            "dag_id": "{{{{ dag.dag_id }}}}",
            "dag_run_id": "{{{{ run_id }}}}",
        }},
    )
'''

# ---------- post-Dataflow size-check (auto-downgrade to CF) ----------

_DATAFLOW_SIZE_CHECK_TASK = '''\
    {table_slug}_size_check = PythonOperator(
        task_id="{table_slug}_size_check",
        python_callable=check_dataflow_extract_size,
        op_kwargs={{
            "pg_conn_str":        _PG_CONN_STR,
            "table_config_id":    "{table_config_id}",
            "target_project":         "{target_project}",
            "target_staging_dataset": "{target_staging_dataset}",
            "target_staging_table":   "{target_staging_table}",
            "svc_acct":           "{service_account}",
            "history_window":     {size_history_window},
            "safety_factor":      {size_downgrade_safety_factor},
            "auto_downgrade_enabled": {auto_downgrade_enabled},
        }},
        params={task_audit_params},
        on_success_callback=log_task_success_to_postgres,
        on_failure_callback=log_task_failure_to_postgres,
        on_skipped_callback=log_task_skipped_to_postgres,
    )
'''

# ---------- dependency chains with size-check (large / Dataflow path) ----------

_DEPENDENCY_INC_SCD1_LARGE = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_get_watermark >> {table_slug}_extract >> {table_slug}_upsert
    {bastion_dependency_line}
    {table_slug}_upsert >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_size_check >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq, {table_slug}_size_check] >> {table_slug}_alert_failure
'''

_DEPENDENCY_INC_SCD1_FILTER_ONLY_LARGE = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_extract >> {table_slug}_upsert
    {bastion_dependency_line}
    {table_slug}_upsert >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_size_check >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_upsert, {table_slug}_dq, {table_slug}_size_check] >> {table_slug}_alert_failure
'''

_DEPENDENCY_FULL_LARGE = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_extract >> {table_slug}_truncate_load
    {bastion_dependency_line}
    {table_slug}_truncate_load >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_truncate_load, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_size_check >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_truncate_load, {table_slug}_dq, {table_slug}_size_check] >> {table_slug}_alert_failure
'''

_DEPENDENCY_INC_SCD2_LARGE = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_get_watermark >> {table_slug}_extract >> {table_slug}_scd2_merge
    {bastion_dependency_line}
    {table_slug}_scd2_merge >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_size_check >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_get_watermark, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq, {table_slug}_size_check] >> {table_slug}_alert_failure
'''

_DEPENDENCY_INC_SCD2_FILTER_ONLY_LARGE = '''\
    start >> {table_slug}_target_guard_acquire >> {table_slug}_schema_sync >> {table_slug}_extract >> {table_slug}_scd2_merge
    {bastion_dependency_line}
    {table_slug}_scd2_merge >> {table_slug}_dq
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq] >> {table_slug}_target_guard_release >> {table_slug}_size_check >> {table_slug}_resource_log >> end
    [{table_slug}_schema_sync, {table_slug}_extract, {table_slug}_scd2_merge, {table_slug}_dq, {table_slug}_size_check] >> {table_slug}_alert_failure
'''


_RESOURCE_LOG_TASK = '''\
    {table_slug}_resource_log = PythonOperator(
        task_id="{table_slug}_resource_log",
        python_callable=log_resource_usage_to_postgres,
        trigger_rule="all_done",
        op_kwargs={{
            "pg_conn_str":     _PG_CONN_STR,
            "table_config_id": "{table_config_id}",
            "job_id":          "{job_id}",
            "dag_run_id":      "{{{{ run_id }}}}",
            "dataflow_region": "{dataflow_region}",
            "gcp_project_id":  _PROJECT_ID,
            "svc_acct":        "{service_account}",
            "extract_task_id": "{table_slug}_extract",
            "machine_type":    "{machine_type}",
            "num_workers":     {num_workers},
        }},
        dag=dag,
    )
'''

_SMALL_RESOURCE_LOG_TASK = '''\
    {table_slug}_resource_log = PythonOperator(
        task_id="{table_slug}_resource_log",
        python_callable=log_small_extract_resource_usage_to_postgres,
        trigger_rule="all_done",
        op_kwargs={{
            "pg_conn_str":     _PG_CONN_STR,
            "table_config_id": "{table_config_id}",
            "job_id":          "{job_id}",
            "dag_run_id":      "{{{{ run_id }}}}",
            "extract_task_id": "{table_slug}_extract",
            "machine_type":    "cloud_function",
        }},
        dag=dag,
    )
'''

_ALERT_TASK_TEMPLATE = '''\
    {table_slug}_alert_failure = PythonOperator(
        task_id="{table_slug}_alert_failure",
        python_callable=_send_batch_alert,
        op_kwargs={{"table_config_id": "{table_config_id}"}},
        trigger_rule="one_failed",
        dag=dag,
    )
'''

_DAG_FOOTER = "# end of generated DAG\n"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load_config(config_path: str) -> dict[str, Any]:
    with open(config_path) as fh:
        raw = json.load(fh)
    return {k: v for k, v in raw.items() if not k.startswith("_")}


def _slug(text: str, max_len: int = 40) -> str:
    s = re.sub(r"[^a-zA-Z0-9]+", "_", str(text)).strip("_").lower()
    return s[:max_len]


def _schedule_label(schedule: str, labels: dict[str, str]) -> str:
    return labels.get(schedule, _slug(schedule))


def _build_group_dag_prefix(
    job_dag_prefix: str,
    source_slug: str,
    load_type: str,
    schedule_label: str,
) -> str:
    """Build the DAG id prefix for one source/load/schedule group.

    New batch_job.derived_dag_id_prefix values already include the source
    grouping slug, so avoid repeating it in generated DAG ids.
    """
    normalized_prefix = f"_{job_dag_prefix}_"
    normalized_source = f"_{source_slug}_"
    parts = [job_dag_prefix]
    if normalized_source not in normalized_prefix:
        parts.append(source_slug)
    parts.extend([load_type.lower(), schedule_label])
    return "_".join(part for part in parts if part)


def _source_database_from_jdbc_url(jdbc_url: str | None) -> str:
    """Extract the database component used in an RDBMS DAG grouping key."""
    value = (jdbc_url or "").strip()
    if not value.lower().startswith("jdbc:"):
        return ""
    rest = value[5:]
    if rest.lower().startswith("sqlserver://"):
        for item in rest.split(";")[1:]:
            key, separator, val = item.partition("=")
            if separator and key.strip().lower() == "databasename":
                return val.strip()
        return ""
    return urlparse(rest).path.lstrip("/").strip()


def _batch_table_group_key(row: dict) -> tuple[str, str, str, str, str, str]:
    """Return connector-aware DAG grouping identity for one table config."""
    connector_type = (row.get("batch_connector_type") or "").strip().lower()
    source_database = (
        _source_database_from_jdbc_url(row.get("jdbc_url"))
        if connector_type == "rdbms"
        else ""
    )
    if connector_type == "rdbms" and not source_database:
        raise ValueError(
            f"RDBMS connector {row.get('connection_name')!r} has no source database in its JDBC URL"
        )
    return (
        str(row.get("env_id") or ""),
        row.get("destination_region") or "",
        connector_type,
        source_database,
        row.get("effective_schedule") or "",
        row.get("load_type") or "",
    )


def _batch_source_slug(
    connector_type: str,
    connection_name: str,
    source_database: str,
) -> str:
    parts = [connector_type or "connector", connection_name or "connection"]
    if connector_type == "rdbms":
        parts.append(source_database)
    return _slug("_".join(parts), max_len=64) or "connector"


def _dag_group_identity(
    group_key: tuple[str, str, str, str, str, str],
) -> tuple[str, str]:
    env_id, region, connector_type, source_database, schedule, load_type = group_key
    stable_value = "|".join(group_key)
    dag_group_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f"batch-dag-group:{stable_value}"))
    schedule_slug = _slug(schedule, max_len=24) or "manual"
    parts = ["batch", connector_type]
    if source_database:
        parts.append(source_database)
    parts.extend([region, load_type.lower(), schedule_slug])
    return dag_group_id, _slug("_".join(parts), max_len=180)


def _reconcile_dag_group(
    pg_conn_str: str,
    group_key: tuple[str, str, str, str, str, str],
    derived_dag_id: str,
    table_rows: list[dict],
) -> str:
    env_id, region, connector_type, source_database, schedule, load_type = group_key
    dag_group_id, _ = _dag_group_identity(group_key)
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_dag_group (
                        dag_group_id, env_id, destination_region,
                        batch_connector_type, source_database, schedule,
                        load_type, derived_dag_id, active
                    )
                    VALUES (%s::uuid, %s::uuid, %s, %s, NULLIF(%s, ''), %s, %s, %s, TRUE)
                    ON CONFLICT (dag_group_id) DO UPDATE SET
                        destination_region = EXCLUDED.destination_region,
                        schedule = EXCLUDED.schedule,
                        load_type = EXCLUDED.load_type,
                        derived_dag_id = EXCLUDED.derived_dag_id,
                        active = TRUE,
                        updated_at = NOW()
                    """,
                    (
                        dag_group_id,
                        env_id,
                        region,
                        connector_type,
                        source_database,
                        schedule,
                        load_type,
                        derived_dag_id,
                    ),
                )
                for row in table_rows:
                    cur.execute(
                        """
                        INSERT INTO batch_dag_group_member
                            (dag_group_id, table_config_id, job_id)
                        VALUES (%s::uuid, %s::uuid, %s::uuid)
                        ON CONFLICT (table_config_id) DO UPDATE SET
                            dag_group_id = EXCLUDED.dag_group_id,
                            job_id = EXCLUDED.job_id,
                            updated_at = NOW()
                        """,
                        (dag_group_id, row["table_config_id"], row["job_id"]),
                    )
    finally:
        conn.close()
    return dag_group_id


def _require_regional_runtime(
    pg_conn_str: str,
    *,
    env_id: str,
    destination_region: str,
    connector_type: str,
) -> None:
    if connector_type == "rdbms":
        return
    config_key = f"workspace_extractor_url.{destination_region}"
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM control_plane_runtime_config
                WHERE env_id = %s::uuid
                  AND config_key IN (%s, 'workspace_extractor_url')
                  AND NULLIF(btrim(config_value), '') IS NOT NULL
                LIMIT 1
                """,
                (env_id, config_key),
            )
            if cur.fetchone() is None:
                raise ValueError(
                    f"No Workspace extractor runtime is deployed for destination "
                    f"region {destination_region!r} (expected runtime key {config_key!r})"
                )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# PostgreSQL queries
# ---------------------------------------------------------------------------

def _fetch_active_jobs(pg_conn_str: str, job_id_filter: str | None = None) -> list[dict]:
    """
    Return all active batch_job rows joined with their pipelines parent.
    Optionally filter to a single job_id.
    """
    sql = """
        SELECT
            j.job_id,
            p.name                        AS pipeline_name,
            p.state,
            j.env_id,
            j.load_type,
            j.schedule,
            j.service_account,
            j.dataflow_region,
            j.temp_bucket,
            j.subnetwork,
            j.machine_type,
            j.num_workers,
            j.max_workers,
            j.dataflow_template_gcs_path,
            j.derived_dag_id_prefix,
            j.small_table_threshold_bytes,
            j.auto_downgrade_enabled
        FROM batch_job j
        JOIN pipelines p ON j.job_id = p.pipeline_id
        WHERE j.active = TRUE
          AND p.state NOT IN ('deleted', 'paused')
    """
    params: list = []
    if job_id_filter:
        sql += " AND j.job_id = %s"
        params.append(job_id_filter)
    sql += " ORDER BY j.job_id"

    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


def _fetch_table_configs(pg_conn_str: str, job_id: str) -> list[dict]:
    """Return all active batch_table_config rows for a job, joined with batch_connection.

    effective_schedule = COALESCE(per-table schedule, job-level schedule default).
    Tables are grouped by (batch_connector_type, connection_name,
    source_database-for-RDBMS, load_type, effective_schedule) in the
    generation loop.
    """
    sql = """
        SELECT
            tc.table_config_id,
            tc.job_id,
            tc.source_schema,
            tc.source_table,
            tc.source_query_override,
            COALESCE(NULLIF(btrim(tc.target_project), ''), bd.target_project) AS target_project,
            COALESCE(NULLIF(btrim(tc.target_dataset), ''), bd.target_dataset) AS target_dataset,
            tc.target_table,
            COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), bd.target_staging_dataset, 'work') AS target_staging_dataset,
            tc.target_staging_table,
            tc.load_type,
            COALESCE(tc.schedule, j.schedule)                        AS effective_schedule,
            tc.scd_type,
            tc.merge_key,
            tc.incremental_column,
            tc.incremental_bq_aggr,
            tc.incremental_default,
            tc.scd2_effective_from_col,
            tc.scd2_effective_to_col,
            tc.scd2_is_current_col,
            tc.scd2_is_active_col,
            tc.filter_condition,
            COALESCE(tc.num_workers_override,  j.num_workers)        AS num_workers,
            COALESCE(tc.machine_type_override, j.machine_type)       AS machine_type,
            tc.expected_data_size,
            tc.source_config,
            c.name                                                   AS connection_name,
            c.batch_connector_type,
            c.jdbc_url,
            c.driver_class,
            c.driver_jar_gcs,
            c.username,
            c.secret_ref,
            c.db_type,
            c.spreadsheet_id,
            c.folder_id,
            c.mapping_config,
            j.env_id,
            bd.target_region                                         AS destination_region,
            j.service_account,
            j.temp_bucket,
            j.subnetwork,
            j.dataflow_template_gcs_path,
            j.small_table_threshold_bytes,
            j.auto_downgrade_enabled,
            c.connection_mode,
            c.jump_bastion_id::text AS jump_bastion_id,
            c.jump_host AS custom_jump_host,
            c.jump_user AS custom_jump_user,
            COALESCE(c.jump_host, jh.host) AS jump_host,
            COALESCE(c.jump_port, jh.port) AS jump_port,
            COALESCE(c.jump_user, jh.username) AS jump_user,
            COALESCE(c.jump_private_key_secret_ref, jh.private_key_secret_ref) AS jump_private_key_secret_ref,
            c.tunnel_target_host_override,
            c.tunnel_target_port_override,
            c.tunnel_connect_timeout_sec,
            c.tunnel_keepalive_sec
        FROM batch_table_config tc
        JOIN batch_job j        ON tc.job_id        = j.job_id
        JOIN batch_connection_runtime c ON tc.connection_id = c.connection_id
        LEFT JOIN batch_destination bd ON c.destination_id = bd.destination_id
        LEFT JOIN batch_jump_host jh ON c.jump_bastion_id = jh.jump_host_id
        WHERE tc.job_id = %s AND tc.active = TRUE
        ORDER BY c.batch_connector_type, c.name, c.jdbc_url,
                 tc.load_type, COALESCE(tc.schedule, j.schedule),
                 tc.source_schema, tc.source_table
    """
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, (job_id,))
            return [_normalize_table_target(dict(r)) for r in cur.fetchall()]
    finally:
        conn.close()


def _normalize_table_target(row: dict) -> dict:
    """Resolve and validate the BigQuery target used in generated DAG kwargs."""
    table_config_id = row.get("table_config_id")
    source = f"{row.get('source_schema')}.{row.get('source_table')}"

    target_project = (row.get("target_project") or "").strip()
    target_dataset = (row.get("target_dataset") or "").strip()
    target_table = (row.get("target_table") or "").strip()
    target_staging_dataset = (row.get("target_staging_dataset") or "work").strip() or "work"
    target_staging_table = (row.get("target_staging_table") or "").strip()
    if not target_staging_table and target_table:
        target_staging_table = f"{target_staging_dataset}_{target_table}_stg"

    missing = [
        name
        for name, value in (
            ("target_project", target_project),
            ("target_dataset", target_dataset),
            ("target_table", target_table),
            ("target_staging_dataset", target_staging_dataset),
            ("target_staging_table", target_staging_table),
        )
        if not value
    ]
    if missing:
        raise ValueError(
            "Cannot generate batch DAG for table_config_id="
            f"{table_config_id} ({source}): missing BigQuery target field(s): "
            f"{', '.join(missing)}"
        )

    row["target_project"] = target_project
    row["target_dataset"] = target_dataset
    row["target_table"] = target_table
    row["target_staging_dataset"] = target_staging_dataset
    row["target_staging_table"] = target_staging_table
    return row


def _fetch_column_configs(pg_conn_str: str, table_config_id: str) -> list[dict]:
    """Return included column configs ordered by column_order."""
    sql = """
        SELECT column_name, target_data_type, is_primary_key,
               is_incremental_col, source_cast_expr, include, column_order
        FROM batch_column_config
        WHERE table_config_id = %s AND include = TRUE
          AND COALESCE(is_active, TRUE) = TRUE
        ORDER BY column_order
    """
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, (table_config_id,))
            return [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Query and schema builders
# ---------------------------------------------------------------------------

def _build_source_query(
    row: dict,
    columns: list[dict],
    job_row: dict,
    xcom_ref: str,
) -> str:
    """
    Build the JDBC SELECT string injected into the Dataflow template.

    For INCREMENTAL: includes a WHERE clause using the XCom watermark.
    For FULL_LOAD: plain SELECT with no WHERE clause.

    source_cast_expr (when set) wraps the column:
        "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"
        → DATE_FORMAT(col,'%Y-%m-%d %H:%i:%s') AS col
    """
    def _default_source_cast_expr(target_type: str | None) -> str:
        if (target_type or "").strip().upper() not in {"DATE", "TIME", "DATETIME", "TIMESTAMP"}:
            return ""
        db_type = (row.get("db_type") or "").strip().lower()
        if db_type == "mysql":
            fmt = "%%Y-%%m-%%d" if target_type.upper() == "DATE" else "%%Y-%%m-%%d %%H:%%i:%%s"
            return f"DATE_FORMAT(%s,'{fmt}')"
        if db_type == "postgres":
            fmt = "YYYY-MM-DD" if target_type.upper() == "DATE" else "YYYY-MM-DD HH24:MI:SS"
            return f"TO_CHAR(%s,'{fmt}')"
        if db_type == "mssql":
            style = "23" if target_type.upper() == "DATE" else "120"
            return f"CONVERT(varchar,%s,{style})"
        return ""

    col_exprs: list[str] = []
    for col in columns:
        name = col["column_name"]
        expr = (col.get("source_cast_expr") or "").strip() or _default_source_cast_expr(col.get("target_data_type"))
        if expr:
            col_exprs.append(f"{expr.replace('%s', name).replace('{col}', name)} AS {name}")
        else:
            col_exprs.append(name)

    select = f"SELECT {', '.join(col_exprs)} FROM {row['source_schema']}.{row['source_table']}"

    where_clauses: list[str] = []

    if row["load_type"] == "INCREMENTAL" and row.get("incremental_column"):
        inc_col = row["incremental_column"]
        where_clauses.append(f"{inc_col} >= '{xcom_ref}'")

    if row.get("filter_condition"):
        where_clauses.append(row["filter_condition"])

    if where_clauses:
        select += " WHERE " + " AND ".join(where_clauses)

    return select


def _build_schema_json(columns: list[dict]) -> str:
    """
    Build the table_schema JSON string consumed by dag_util merge functions.
    Format: [{"name": "col_name", "type": "BQ_TYPE"}, ...]
    """
    schema = [
        {"name": c["column_name"], "type": c["target_data_type"]}
        for c in columns
    ]
    return json.dumps(schema)


def _build_xcom_ref(table_slug: str) -> str:
    """Return the Airflow Jinja XCom pull expression for the watermark task."""
    return "{{ ti.xcom_pull(task_ids='" + table_slug + "_get_watermark') }}"


def _dataflow_job_name_prefix(dag_id: str, table_slug: str) -> str:
    """Return a Dataflow-safe job name prefix.

    Dataflow job names may contain only [-a-z0-9], must start with a letter,
    and must end with a letter or number. Keep this short enough to leave room
    for the rendered timestamp suffix.
    """
    raw = f"{dag_id}-{table_slug}".lower()
    safe = re.sub(r"[^a-z0-9-]+", "-", raw)
    safe = re.sub(r"-+", "-", safe).strip("-")
    if not safe or not safe[0].isalpha():
        safe = f"df-{safe}"
    safe = safe[:40].rstrip("-")
    if not safe[-1].isalnum():
        safe = f"{safe}0"
    return safe


def _managed_bastion_xcom_value(table_config_id: str, key: str) -> str:
    return (
        "{{ ti.xcom_pull(task_ids='ensure_managed_bastions')"
        f".get('tables', {{}}).get('{table_config_id}', {{}}).get('{key}', '') }}"
        "}"
    )


def _needs_managed_bastion(row: dict) -> bool:
    return (
        row.get("expected_data_size", "large") != "small"
        and (row.get("connection_mode", "ssh_tunnel") or "ssh_tunnel") == "ssh_tunnel"
        and not (row.get("custom_jump_host") or "").strip()
        and not (row.get("custom_jump_user") or "").strip()
    )


# ---------------------------------------------------------------------------
# DAG rendering
# ---------------------------------------------------------------------------

def _render_table_block(
    table_slug: str,
    dag_id: str,
    row: dict,
    columns: list[dict],
    job_row: dict,
    pg_conn_str_env_var: str,
    inp: GenerateDagsInput,
) -> str:
    """Render the Airflow task definitions for a single source table."""
    xcom_ref = _build_xcom_ref(table_slug)
    connector_type = (row.get("batch_connector_type") or "rdbms").lower()
    source_query = (
        _build_source_query(row, columns, job_row, xcom_ref)
        if connector_type == "rdbms"
        else ""
    )
    schema_json = _build_schema_json(columns)

    load_type = row["load_type"].upper()
    scd_type  = (row.get("scd_type") or "SCD1").upper()
    use_workspace = connector_type in {"google_sheets", "google_drive"}
    use_cf = use_workspace or (row.get("expected_data_size", "large") == "small")
    needs_managed_bastion = _needs_managed_bastion(row)
    start_task = "ensure_managed_bastions" if needs_managed_bastion else "start"
    jump_host = row.get("jump_host", "") or ""
    jump_port = row.get("jump_port", 22) or 22
    jump_user = row.get("jump_user", "") or ""
    jump_private_key_secret_ref = row.get("jump_private_key_secret_ref", "") or ""
    if needs_managed_bastion:
        table_config_id = str(row["table_config_id"])
        jump_host = _managed_bastion_xcom_value(table_config_id, "jump_host")
        jump_port = _managed_bastion_xcom_value(table_config_id, "jump_port")
        jump_user = _managed_bastion_xcom_value(table_config_id, "jump_user")
        jump_private_key_secret_ref = _managed_bastion_xcom_value(table_config_id, "jump_private_key_secret_ref")

    subnetwork = (job_row.get("subnetwork") or "").strip()
    network_line = "" if subnetwork else '"network":             "default",'
    subnetwork_line = f'"subnetwork": "{subnetwork}",' if subnetwork else ""
    ip_configuration_line = '"ipConfiguration":    "WORKER_IP_PRIVATE",' if subnetwork else ""

    common = dict(
        table_slug=table_slug,
        table_config_id=row["table_config_id"],
        job_id=row.get("job_id") or job_row["job_id"],
        connector_type=connector_type,
        target_project=row["target_project"],
        target_dataset=row["target_dataset"],
        target_table=row["target_table"],
        target_staging_dataset=row["target_staging_dataset"],
        target_staging_table=row["target_staging_table"],
        service_account=job_row["service_account"],
        merge_key=row.get("merge_key", ""),
        schema_json=schema_json,
        dataflow_region=job_row["dataflow_region"],
        dataflow_template_gcs_path=job_row["dataflow_template_gcs_path"],
        db_type=row.get("db_type", ""),
        jdbc_url=row.get("jdbc_url") or "",
        jdbc_username=row.get("username", "") or "",
        secret_ref=row.get("secret_ref", "") or "",
        connection_mode=row.get("connection_mode", "ssh_tunnel") or "ssh_tunnel",
        jump_host=jump_host,
        jump_port=jump_port,
        jump_user=jump_user,
        jump_private_key_secret_ref=jump_private_key_secret_ref,
        tunnel_target_host_override=row.get("tunnel_target_host_override", "") or "",
        tunnel_target_port_override=row.get("tunnel_target_port_override", 0) or 0,
        tunnel_connect_timeout_sec=row.get("tunnel_connect_timeout_sec", 15) or 15,
        tunnel_keepalive_sec=row.get("tunnel_keepalive_sec", 30) or 30,
        source_query=source_query,
        dataflow_job_name_prefix=_dataflow_job_name_prefix(dag_id, table_slug),
        dataflow_temp_dir_var=f"_{table_slug}_dataflow_temp_dir",
        network_line=network_line,
        subnetwork_line=subnetwork_line,
        ip_configuration_line=ip_configuration_line,
        num_workers=row["num_workers"],
        machine_type=row["machine_type"],
        dag_id=dag_id,
        task_audit_params=repr({
            "table_config_id": row["table_config_id"],
            "pg_conn_str_env_var": pg_conn_str_env_var,
        }),
        load_type=load_type,
        load_mode_override="incremental" if load_type == "INCREMENTAL" else "full",
        bootstrap_schedule=row.get("effective_schedule") or job_row.get("schedule") or "",
        guard_retries=inp.guard_retries,
        guard_retry_delay_minutes=inp.guard_retry_delay_minutes,
        size_history_window=inp.size_history_window,
        size_downgrade_safety_factor=inp.size_downgrade_safety_factor,
        auto_downgrade_enabled=repr(bool(job_row.get("auto_downgrade_enabled", True))),
        start_task=start_task,
        bastion_dependency_line=(
            f"ensure_managed_bastions >> {table_slug}_extract"
            if needs_managed_bastion
            else ""
        ),
    )

    # ------------------------------------------------------------------
    # Route: CF (small) vs Dataflow (large)
    # ------------------------------------------------------------------
    lines = ""
    lines += (
        f'    {common["dataflow_temp_dir_var"]} = '
        f'normalize_gcs_uri({job_row["temp_bucket"]!r}, suffix="/tmp/")\n'
    )

    # Schema sync always runs first — adds any new columns to BQ before Dataflow starts.
    lines += _TARGET_GUARD_ACQUIRE_TASK.format(**common)
    lines += _SCHEMA_SYNC_TASK.format(**common)

    has_watermark = load_type == "INCREMENTAL" and bool(row.get("incremental_column"))

    if has_watermark:
        lines += _WATERMARK_TASK.format(
            **common,
            aggr_clause=row.get("incremental_bq_aggr", f"MAX({row['incremental_column']})"),
            incremental_default=row.get("incremental_default", "1970-01-01 00:00:00"),
        )

    if use_workspace:
        lines += _WORKSPACE_EXTRACT_TASK.format(**common)
    elif use_cf:
        fc = row.get("filter_condition") or ""
        filter_condition_comment = f"# filter_condition: {fc}" if fc else ""
        lines += _CF_EXTRACT_TASK.format(
            **common,
            filter_condition_comment=filter_condition_comment,
        )
    else:
        lines += _EXTRACT_TASK.format(**common)

    # Load / merge task comes after extract (before size_check on Dataflow path)
    if load_type == "FULL_LOAD":
        common["completion_task_ids"] = [f"{table_slug}_truncate_load"]
        lines += _TRUNCATE_LOAD_TASK.format(**common)
        dep_tmpl = _DEPENDENCY_FULL_SCD1 if use_cf else _DEPENDENCY_FULL_LARGE
    elif scd_type == "SCD2":
        common["completion_task_ids"] = [f"{table_slug}_scd2_merge"]
        lines += _SCD2_MERGE_TASK.format(
            **common,
            scd2_effective_from_col=row.get("scd2_effective_from_col", "effective_from"),
            scd2_effective_to_col=row.get("scd2_effective_to_col",   "effective_to"),
            scd2_is_current_col=row.get("scd2_is_current_col",    "is_current"),
            scd2_is_active_col=row.get("scd2_is_active_col",     "is_active"),
        )
        if has_watermark:
            dep_tmpl = _DEPENDENCY_INC_SCD2 if use_cf else _DEPENDENCY_INC_SCD2_LARGE
        else:
            dep_tmpl = _DEPENDENCY_INC_SCD2_FILTER_ONLY if use_cf else _DEPENDENCY_INC_SCD2_FILTER_ONLY_LARGE
    else:
        common["completion_task_ids"] = [f"{table_slug}_upsert"]
        lines += _SCD1_UPSERT_TASK.format(**common)
        if has_watermark:
            dep_tmpl = _DEPENDENCY_INC_SCD1 if use_cf else _DEPENDENCY_INC_SCD1_LARGE
        else:
            dep_tmpl = _DEPENDENCY_INC_SCD1_FILTER_ONLY if use_cf else _DEPENDENCY_INC_SCD1_FILTER_ONLY_LARGE

    common["completion_task_ids"].append(f"{table_slug}_dq")
    lines += _DQ_TASK.format(**common)
    lines += _TARGET_GUARD_RELEASE_TASK.format(**common)

    # Size-check runs after the data load so it observes the current run's data.
    # Only on the Dataflow path (CF path has no size_check task).
    if not use_cf:
        lines += _DATAFLOW_SIZE_CHECK_TASK.format(**common)

    # Resource log task — Dataflow path records Monitoring API metrics; small
    # path records extract volume with no Dataflow job ID.
    # trigger_rule='all_done' so it runs even when prior tasks failed/were skipped.
    lines += (_SMALL_RESOURCE_LOG_TASK if use_cf else _RESOURCE_LOG_TASK).format(**common)

    # Alerting task — always emitted; _send_batch_alert() checks _ALERT_URL at
    # runtime and returns early when no URL is configured.
    # trigger_rule='one_failed' means it fires only when a task in the chain fails.
    # Terminal task (no >> end) so a skipped alert never blocks the success path.
    lines += _ALERT_TASK_TEMPLATE.format(**common)

    lines += dep_tmpl.format(
        table_slug=table_slug,
        start_task=start_task,
        bastion_dependency_line=common["bastion_dependency_line"],
    )
    return lines


def _render_dag(
    dag_id: str,
    job_row: dict,
    table_rows: list[dict],
    pg_conn_str: str,
    chunk_index: int,
    total_chunks: int,
    start_date: datetime,
    inp: GenerateDagsInput,
) -> str:
    """Render a complete DAG .py file as a string."""
    repo_root_env_var = inp.repo_root_env_var
    pg_conn_str_env_var = inp.pg_conn_str_env_var
    dag_depth = len(Path(inp.output_dir).parts)
    schedule_labels = {
        k: v for k, v in inp.schedule_labels.items()
        if not k.startswith("_")
    }

    load_type = job_row["load_type"]
    tags = sorted({"batch", load_type.lower().replace("_", "-")})

    # Derive GCP project from table metadata — tables in one job share the same project.
    # Fall back to inp.gcp_project_id if the metadata column is absent.
    gcp_project_id = (
        (table_rows[0].get("target_project") or "").strip()
        or inp.gcp_project_id
    )

    header = _DAG_HEADER.format(
        generated_at=datetime.now().isoformat(timespec="seconds"),
        job_id=str(job_row["job_id"]),
        load_type=load_type,
        schedule=job_row["schedule"],
        chunk_index=chunk_index,
        total_chunks=total_chunks,
        n_tables=len(table_rows),
        dag_id=dag_id,
        repo_root_env_var=repo_root_env_var,
        pg_conn_str_env_var=pg_conn_str_env_var,
        gcp_project_id=gcp_project_id,
        destination_region=job_row["dataflow_region"],
        dag_depth=dag_depth,
        start_year=start_date.year,
        start_month=start_date.month,
        start_day=start_date.day,
        tags=repr(tags),
    )

    dataflow_table_config_ids = [
        str(row["table_config_id"])
        for row in table_rows
        if _needs_managed_bastion(row)
    ]
    body = ""
    if dataflow_table_config_ids:
        body += _ENSURE_MANAGED_BASTIONS_TASK.format(
            dataflow_table_config_ids=dataflow_table_config_ids,
        ) + "\n"
    for row in table_rows:
        columns = _fetch_column_configs(pg_conn_str, row["table_config_id"])
        table_slug = _slug(f"{row['source_schema']}_{row['source_table']}")
        row_job = {
            **job_row,
            "job_id": row.get("job_id") or job_row["job_id"],
            "service_account": row.get("service_account") or job_row["service_account"],
            "dataflow_region": (
                row.get("destination_region") or job_row["dataflow_region"]
            ),
            "temp_bucket": row.get("temp_bucket") or job_row["temp_bucket"],
            "subnetwork": row.get("subnetwork"),
            "dataflow_template_gcs_path": (
                row.get("dataflow_template_gcs_path")
                or job_row["dataflow_template_gcs_path"]
            ),
            "small_table_threshold_bytes": (
                row.get("small_table_threshold_bytes")
                or job_row["small_table_threshold_bytes"]
            ),
            "auto_downgrade_enabled": row.get("auto_downgrade_enabled", True),
        }
        block = _render_table_block(
            table_slug,
            dag_id,
            row,
            columns,
            row_job,
            inp.pg_conn_str_env_var,
            inp,
        )
        # Substitute the dag_id placeholder
        block = block.replace("__DAG_ID_PLACEHOLDER__", dag_id)
        body += block + "\n"

    if dataflow_table_config_ids:
        extract_task_ids = []
        for row in table_rows:
            if not _needs_managed_bastion(row):
                continue
            source_name = f"{row['source_schema']}_{row['source_table']}"
            extract_task_ids.append(f"{_slug(source_name)}_extract")
        body += f"    start >> ensure_managed_bastions\n"
        body += f"    [{', '.join(extract_task_ids)}] >> stop_managed_bastions >> end\n"

    return header + body + _DAG_FOOTER


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------

def generate_all(
    inp: GenerateDagsInput,
    pg_conn_str: str,
    output_dir: Path,
) -> tuple[list[Path], list[str]]:
    """Main generation loop.

    Returns:
        (generated_file_paths, dag_ids)
    """
    max_per_dag = inp.max_tables_per_dag
    start_date = datetime.strptime(inp.dag_start_date, "%Y-%m-%d")
    schedule_labels = {k: v for k, v in inp.schedule_labels.items() if not k.startswith("_")}

    if inp.dry_run:
        print("[DRY RUN] No DB connection or file I/O.")
        print(f"  max_tables_per_dag : {max_per_dag}")
        print(f"  output_dir         : {output_dir}")
        print(f"  pg_conn_str_env_var: {inp.pg_conn_str_env_var}")
        return [], []

    print("Fetching active batch jobs from control-plane DB …")
    jobs = _fetch_active_jobs(pg_conn_str, inp.job_id_filter)
    print(f"  → {len(jobs)} active batch job(s) found.\n")

    generated: list[Path] = []
    dag_ids: list[str] = []
    job_by_id = {str(job["job_id"]): job for job in jobs}
    all_tables: list[dict] = []
    for job_id, job_row in job_by_id.items():
        rows = _fetch_table_configs(pg_conn_str, job_id)
        for row in rows:
            row["env_id"] = str(row.get("env_id") or job_row["env_id"])
            if not row.get("destination_region"):
                raise ValueError(
                    f"table_config_id={row['table_config_id']} has no destination target_region"
                )
            all_tables.append(row)

    all_tables.sort(
        key=lambda row: (
            *_batch_table_group_key(row),
            str(row.get("job_id") or ""),
            row.get("source_schema") or "",
            row.get("source_table") or "",
        )
    )
    grouped_tables = [
        (key, list(rows))
        for key, rows in groupby(all_tables, key=_batch_table_group_key)
    ]
    print(
        f"  → {len(all_tables)} table(s) across {len(grouped_tables)} shared DAG group(s)"
    )

    for group_key, group_tables in grouped_tables:
        env_id, region, connector_type, source_database, sched, load_type = group_key
        _require_regional_runtime(
            pg_conn_str,
            env_id=env_id,
            destination_region=region,
            connector_type=connector_type,
        )
        _, dag_prefix = _dag_group_identity(group_key)
        dag_group_id = _reconcile_dag_group(
            pg_conn_str, group_key, dag_prefix, group_tables
        )
        first_job = dict(job_by_id[str(group_tables[0]["job_id"])])
        first_job.update(
            {
                "job_id": str(group_tables[0]["job_id"]),
                "load_type": load_type,
                "schedule": sched,
                "dataflow_region": region,
            }
        )
        total_chunks = math.ceil(len(group_tables) / max_per_dag)
        print(
            f"    Group {dag_group_id} ({connector_type}/{region}/"
            f"{source_database or '-'}/{load_type}/{sched}) "
            f"→ {len(group_tables)} table(s), {total_chunks} DAG chunk(s)"
        )
        for chunk_idx, offset in enumerate(
            range(0, len(group_tables), max_per_dag), start=1
        ):
            chunk = group_tables[offset : offset + max_per_dag]
            dag_id = f"{dag_prefix}_{chunk_idx:03d}"
            content = _render_dag(
                dag_id=dag_id,
                job_row=first_job,
                table_rows=chunk,
                pg_conn_str=pg_conn_str,
                chunk_index=chunk_idx,
                total_chunks=total_chunks,
                start_date=start_date,
                inp=inp,
            )
            output_dir.mkdir(parents=True, exist_ok=True)
            out_path = output_dir / f"{dag_id}.py"
            out_path.write_text(content)
            generated.append(out_path)
            dag_ids.append(dag_id)
            print(f"    Written: {out_path}")

    print(f"\nTotal: {len(generated)} DAG file(s) written to {output_dir}")
    return generated, dag_ids


# ---------------------------------------------------------------------------
# On-demand single-table DAG generation
# ---------------------------------------------------------------------------

def _fetch_single_table_config(pg_conn_str: str, table_config_id: str) -> tuple[dict, dict]:
    """
    Return (table_row, job_row) for a single table_config_id.
    Raises ValueError if not found.
    """
    sql = """
        SELECT
            tc.table_config_id,
            tc.source_schema,
            tc.source_table,
            tc.source_query_override,
            COALESCE(NULLIF(btrim(tc.target_project), ''), bd.target_project) AS target_project,
            COALESCE(NULLIF(btrim(tc.target_dataset), ''), bd.target_dataset) AS target_dataset,
            tc.target_table,
            COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), bd.target_staging_dataset, 'work') AS target_staging_dataset,
            tc.target_staging_table,
            tc.load_type,
            COALESCE(tc.schedule, j.schedule) AS effective_schedule,
            tc.scd_type,
            tc.merge_key,
            tc.incremental_column,
            tc.incremental_bq_aggr,
            tc.incremental_default,
            tc.scd2_effective_from_col,
            tc.scd2_effective_to_col,
            tc.scd2_is_current_col,
            tc.scd2_is_active_col,
            tc.filter_condition,
            COALESCE(tc.num_workers_override,  j.num_workers)  AS num_workers,
            COALESCE(tc.machine_type_override, j.machine_type) AS machine_type,
            tc.expected_data_size,
            c.jdbc_url,
            c.driver_class,
            c.driver_jar_gcs,
            c.secret_ref,
            c.db_type,
            -- job fields
            j.job_id,
            j.service_account,
            j.dataflow_region,
            j.temp_bucket,
            j.subnetwork,
            j.dataflow_template_gcs_path,
            j.small_table_threshold_bytes,
            j.auto_downgrade_enabled
        FROM batch_table_config tc
        JOIN batch_job j        ON tc.job_id        = j.job_id
        JOIN batch_connection_runtime c ON tc.connection_id = c.connection_id
        LEFT JOIN batch_destination bd ON c.destination_id = bd.destination_id
        WHERE tc.table_config_id = %s AND tc.active = TRUE
    """
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, (table_config_id,))
            row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        raise ValueError(f"table_config_id {table_config_id!r} not found or inactive")

    row = _normalize_table_target(dict(row))
    job_row = {
        "job_id":                    row.pop("job_id"),
        "service_account":           row.pop("service_account"),
        "dataflow_region":           row.pop("dataflow_region"),
        "temp_bucket":               row.pop("temp_bucket"),
        "subnetwork":                row.pop("subnetwork"),
        "dataflow_template_gcs_path": row.pop("dataflow_template_gcs_path"),
        "small_table_threshold_bytes": row.pop("small_table_threshold_bytes"),
        "auto_downgrade_enabled": row.pop("auto_downgrade_enabled"),
    }
    return row, job_row


_ONDEMAND_DAG_HEADER = '''\
# =============================================================================
# ON-DEMAND — SINGLE-TABLE — DO NOT EDIT OR COMMIT
# Generated by: batch/dag_generator/generate_dags.py
# Generated at: {generated_at}
# table_config_id: {table_config_id}
# Load mode   : {load_mode}
# Run ID      : {run_id}
# This DAG will be deleted automatically after completion.
# =============================================================================
from __future__ import annotations

import os
import logging
import copy
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator
from airflow.operators.empty import EmptyOperator

_DAG_DIR = str(Path(__file__).resolve().parent)
if _DAG_DIR not in sys.path:
    sys.path.insert(0, _DAG_DIR)

from dag_util import (
    sync_bq_schema,
    get_max_dt_tm_func_default,
    big_query_merge_function,
    big_query_scd2_merge_function,
    truncate_bigquery_table,
    truncate_and_load_from_staging,
    log_run_to_postgres,
    log_resource_usage_to_postgres,
    log_small_extract_resource_usage_to_postgres,
    call_small_extractor_cf,
    check_dataflow_extract_size,
    acquire_batch_target_lock,
    release_batch_target_lock,
    log_task_success_to_postgres,
    log_task_failure_to_postgres,
    log_task_skipped_to_postgres,
    normalize_gcs_uri,
    get_platform_config,
    resolve_control_plane_runtime_config_for_job,
)

from airflow.models import Variable

_PG_CONN_STR = Variable.get(
    "{pg_conn_str_env_var}",
    default_var=os.environ.get("{pg_conn_str_env_var}", ""),
)
_PROJECT_ID = "{gcp_project_id}"
_JOB_ID = "{job_id}"
_RUNTIME_CONFIG = resolve_control_plane_runtime_config_for_job(_PG_CONN_STR, _JOB_ID)
# DAG-originated Cloud Function calls must go through API Gateway.
_GW_URL = get_platform_config("api_gateway_url", _PG_CONN_STR) or ""
if not _GW_URL:
    logging.getLogger(__name__).error("platform_config.api_gateway_url is missing; DAG Cloud Function calls are disabled")
_SMALL_EXTRACTOR_CF_URL = f"{{_GW_URL.rstrip('/')}}/extraction/run" if _GW_URL else ""

_DAG_LOG = logging.getLogger(__name__)


def _redact_dataflow_launch_body(body):
    safe_body = copy.deepcopy(body)
    sensitive_keys = {{
        "jdbc_url",
        "username",
        "secret_ref",
        "jump_private_key_secret_ref",
        "query",
    }}

    def _redact(value):
        if isinstance(value, dict):
            return {{
                key: ("<redacted>" if key in sensitive_keys else _redact(child))
                for key, child in value.items()
            }}
        if isinstance(value, list):
            return [_redact(child) for child in value]
        return value

    return _redact(safe_body)


class LoggedDataflowStartFlexTemplateOperator(DataflowStartFlexTemplateOperator):
    def execute(self, context):
        safe_body = _redact_dataflow_launch_body(self.body)
        _DAG_LOG.info(
            "Launching Dataflow Flex Template task_id=%s project_id=%s location=%s "
            "impersonation_chain=%s body=%s",
            self.task_id,
            self.project_id,
            self.location,
            getattr(self, "impersonation_chain", None),
            json.dumps(safe_body, sort_keys=True),
        )
        try:
            result = super().execute(context)
            _DAG_LOG.info("Dataflow launch returned task_id=%s result=%s", self.task_id, result)
            return result
        except Exception:
            _DAG_LOG.exception(
                "Dataflow Flex Template launch failed task_id=%s project_id=%s location=%s. "
                "If no Dataflow job exists, this failure happened before the template container started.",
                self.task_id,
                self.project_id,
                self.location,
            )
            raise

with DAG(
    dag_id="{dag_id}",
    description="On-demand {load_mode} — {source_schema}.{source_table}",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args={{"retries": 0}},
    tags=["batch", "ondemand", "{load_mode}"],
) as dag:

    start = EmptyOperator(task_id="start")
    end   = EmptyOperator(task_id="end")

'''


def generate_ondemand_dag(
    table_config_id: str,
    load_mode: str,
    pg_conn_str: str,
    inp: GenerateDagsInput,
    output_dir: Path,
    run_id: str,
) -> tuple[str, Path]:
    """
    Generate a single-table, schedule=None DAG for an on-demand trigger.

    Args:
        table_config_id:  UUID from batch_table_config.
        load_mode:        'full' or 'incremental'.
        pg_conn_str:      PostgreSQL DSN for the control-plane DB.
        inp:              GenerateDagsInput with generation settings.
        output_dir:       Directory to write the temp DAG file.
        run_id:           Short unique suffix (e.g. first 8 chars of a UUID).

    Returns:
        (dag_id, output_path)
    """
    load_mode = load_mode.lower()
    if load_mode not in ("full", "incremental"):
        raise ValueError(f"load_mode must be 'full' or 'incremental', got {load_mode!r}")

    table_row, job_row = _fetch_single_table_config(pg_conn_str, table_config_id)
    columns = _fetch_column_configs(pg_conn_str, table_config_id)

    table_slug = _slug(f"{table_row['source_schema']}_{table_row['source_table']}")
    dag_id = f"temp_ondemand_{table_slug[:20]}_{run_id}"

    pg_conn_str_env_var = inp.pg_conn_str_env_var
    gcp_project_id = inp.gcp_project_id

    header = _ONDEMAND_DAG_HEADER.format(
        generated_at=datetime.now().isoformat(timespec="seconds"),
        table_config_id=table_config_id,
        load_mode=load_mode,
        run_id=run_id,
        dag_id=dag_id,
        job_id=job_row["job_id"],
        pg_conn_str_env_var=pg_conn_str_env_var,
        gcp_project_id=gcp_project_id,
        source_schema=table_row["source_schema"],
        source_table=table_row["source_table"],
    )

    # Override load_type in table_row so _render_table_block generates the
    # correct task pattern (full load bypasses the watermark task).
    effective_row = dict(table_row)
    if load_mode == "full":
        effective_row["load_type"] = "FULL_LOAD"
    else:
        # Preserve whatever scd_type is configured
        effective_row["load_type"] = "INCREMENTAL"

    body = _render_table_block(
        table_slug,
        dag_id,
        effective_row,
        columns,
        job_row,
        inp.pg_conn_str_env_var,
        inp,
    )
    body = body.replace("__DAG_ID_PLACEHOLDER__", dag_id)

    content = header + body + _DAG_FOOTER

    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / f"{dag_id}.py"
    out_path.write_text(content)
    print(f"generate_ondemand_dag: written {out_path}  (dag_id={dag_id})")
    return dag_id, out_path


# ---------------------------------------------------------------------------
# Deployment
# ---------------------------------------------------------------------------

def deploy_to_composer(generated_files: list[Path], inp: GenerateDagsInput) -> None:
    """Upload generated DAG files and dag_util.py to the Cloud Composer GCS DAGs bucket."""
    project = inp.gcp_project_id.strip()
    bucket  = inp.composer_dags_bucket.strip().rstrip("/")

    if not project:
        raise RuntimeError("gcp_project_id is required for deployment")
    if not bucket:
        raise RuntimeError("composer_dags_bucket is required for deployment")

    # dag_util.py must live at the root of the DAGs bucket so Composer workers
    # can import it as `from dag_util import ...` without needing the repo.
    dag_util_src = _REPO_ROOT / "batch" / "utilities" / "dag_util.py"

    # DQ handlers — uploaded to dq_handlers/ so dag_util can import BatchDQHandler
    # as `from dq_handlers.batch_handler import BatchDQHandler`.
    dq_handlers_dir = _REPO_ROOT / "data_quality" / "src" / "dq_handlers"
    dq_handler_files: list[tuple[Path, str]] = []
    if not dq_handlers_dir.exists():
        raise RuntimeError(
            f"DQ handlers directory not found: {dq_handlers_dir}. "
            "The backend image must include data_quality/src/dq_handlers before deploying batch DAGs."
        )
    for f in sorted(dq_handlers_dir.rglob("*.py")):
        rel = f.relative_to(dq_handlers_dir)
        dq_handler_files.append((f, f"{bucket}/dq_handlers/{rel}"))
    if not any(f.name == "batch_handler.py" for f, _ in dq_handler_files):
        raise RuntimeError(f"batch_handler.py not found under {dq_handlers_dir}")

    files_to_upload: list[tuple[Path, str]] = (
        [(dag_util_src, f"{bucket}/dag_util.py")]
        + dq_handler_files
        + [(f, f"{bucket}/{f.name}") for f in generated_files]
    )

    print(
        f"\nDeploying dag_util.py + {len(dq_handler_files)} DQ handler(s) "
        f"+ {len(generated_files)} DAG(s) to {bucket} …\n"
    )
    errors: list[str] = []

    for src, dest in files_to_upload:
        if not src.exists():
            msg = f"source file not found: {src}"
            print(f"  FAILED: {msg}\n")
            errors.append(f"{src.name}: {msg}")
            continue
        cmd = ["gcloud", "storage", "cp", str(src), dest, "--project", project]
        print(f"  $ {' '.join(cmd)}")
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            msg = result.stderr.strip() or "unknown error"
            print(f"  FAILED: {msg}\n")
            errors.append(f"{src.name}: {msg}")
        else:
            print(f"  OK → {dest}\n")

    if errors:
        print(f"{len(errors)} deployment(s) failed:")
        for e in errors:
            print(f"  {e}")
        raise RuntimeError(f"{len(errors)} file(s) failed to deploy: {'; '.join(errors)}")
    else:
        print("All files deployed successfully.")


# ---------------------------------------------------------------------------
# Public API entry point (called by POST /api/v1/batch/dags/generate)
# ---------------------------------------------------------------------------

def generate_dags(inp: GenerateDagsInput, pg_conn_str: str) -> GenerateDagsResult:
    """Generate (and optionally deploy) Airflow DAGs from control-plane config.

    This is the single callable used by the REST API.  The CLI ``main()``
    also delegates here after building a ``GenerateDagsInput`` from args.

    Args:
        inp:          All generation parameters (see GenerateDagsInput).
        pg_conn_str:  PostgreSQL DSN for the control-plane DB.  The caller
                      is responsible for resolving this from env / secrets.

    Returns:
        GenerateDagsResult with dag_ids, file paths, and any errors.
    """
    output_dir = Path(inp.output_dir)
    if not output_dir.is_absolute():
        output_dir = _REPO_ROOT / output_dir

    if inp.dry_run:
        generate_all(inp, pg_conn_str, output_dir)   # prints dry-run plan, returns ([], [])
        return GenerateDagsResult(
            dag_ids=[],
            files_written=[],
            job_count=0,
            dry_run=True,
        )

    generated, dag_ids = generate_all(inp, pg_conn_str, output_dir)

    deployed = False
    errors: list[str] = []
    if inp.deploy:
        try:
            deploy_to_composer(generated, inp)
            deployed = True
        except RuntimeError as exc:
            errors.append(str(exc))

    # Derive unique job count from the DAG id prefixes written
    job_count = len({p.stem.rsplit("_", 1)[0] for p in generated}) if generated else 0

    return GenerateDagsResult(
        dag_ids=dag_ids,
        files_written=[str(p) for p in generated],
        job_count=job_count,
        dry_run=False,
        deployed=deployed,
        errors=errors,
    )


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=__doc__,
    )
    p.add_argument(
        "--config",
        default=str(Path(__file__).parent / "dag_config.json"),
        metavar="PATH",
        help="Path to dag_config.json",
    )
    p.add_argument(
        "--output-dir",
        default=None,
        metavar="PATH",
        help="Override output directory for generated DAG files",
    )
    p.add_argument(
        "--job-id",
        default=None,
        metavar="UUID",
        help="Generate DAGs only for this batch_job.job_id",
    )
    p.add_argument(
        "--max-tables",
        type=int,
        default=None,
        metavar="N",
        help="Override max_tables_per_dag from dag_config.json",
    )
    p.add_argument(
        "--deploy",
        action="store_true",
        help="Upload generated DAGs to Cloud Composer via gcloud storage cp",
    )
    p.add_argument(
        "--dry-run",
        action="store_true",
        help="Print plan without connecting to DB or writing files",
    )

    # On-demand single-table trigger mode
    p.add_argument(
        "--ondemand-table-config-id",
        default=None,
        metavar="UUID",
        help="Generate a single-table on-demand DAG for this table_config_id",
    )
    p.add_argument(
        "--ondemand-load-mode",
        default="incremental",
        choices=["full", "incremental"],
        help="Load mode for the on-demand DAG (default: incremental)",
    )
    p.add_argument(
        "--ondemand-run-id",
        default=None,
        metavar="ID",
        help="Short unique suffix for the temp DAG id (default: 8-char uuid4)",
    )

    return p.parse_args()


def main() -> None:
    import uuid as _uuid

    args = _parse_args()
    config = _load_config(args.config)

    # Build GenerateDagsInput from config file + CLI overrides
    gcp = {k: v for k, v in config.get("gcp", {}).items() if not k.startswith("_")}
    raw_out = args.output_dir or config.get("output_dir", "batch/dags/generated")
    inp = GenerateDagsInput(
        job_id_filter=args.job_id,
        dry_run=args.dry_run,
        max_tables_per_dag=args.max_tables if args.max_tables is not None
                           else int(config.get("max_tables_per_dag", 50)),
        size_history_window=int(config.get("size_history_window", 4)),
        size_downgrade_safety_factor=float(config.get("size_downgrade_safety_factor", 0.8)),
        dag_start_date=config.get("dag_start_date", "2024-01-01"),
        output_dir=raw_out,
        pg_conn_str_env_var=config.get("pg_conn_str_env_var", "CONTROL_PLANE_PG_URL"),
        repo_root_env_var=config.get("repo_root_env_var", "BATCH_REPO_ROOT"),
        guard_retries=int(config.get("guard_retries", 0)),
        guard_retry_delay_minutes=int(config.get("guard_retry_delay_minutes", 5)),
        schedule_labels={k: v for k, v in config.get("schedule_labels", {}).items()
                         if not k.startswith("_")},
        gcp_project_id=gcp.get("project_id", ""),
        composer_dags_bucket=gcp.get("composer_dags_bucket", ""),
        deploy=args.deploy,
    )

    pg_conn_str = os.environ.get(inp.pg_conn_str_env_var, "")
    if not pg_conn_str and not inp.dry_run:
        sys.exit(
            f"ERROR: environment variable {inp.pg_conn_str_env_var!r} is not set. "
            "Set it to the PostgreSQL connection string for the control-plane DB."
        )

    out_path = (
        Path(raw_out) if Path(raw_out).is_absolute()
        else _REPO_ROOT / raw_out
    )

    # --- On-demand single-table mode ---
    if args.ondemand_table_config_id:
        run_id = args.ondemand_run_id or str(_uuid.uuid4())[:8]
        dag_id, dag_path = generate_ondemand_dag(
            table_config_id=args.ondemand_table_config_id,
            load_mode=args.ondemand_load_mode,
            pg_conn_str=pg_conn_str,
            inp=inp,
            output_dir=out_path,
            run_id=run_id,
        )
        # Machine-readable marker so callers can parse dag_id + path
        print(f"ONDEMAND_RESULT:{dag_id}:{dag_path}")
        return

    result = generate_dags(inp, pg_conn_str)
    if result.errors:
        sys.exit(f"Generation completed with errors: {result.errors}")


if __name__ == "__main__":
    main()
