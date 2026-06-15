"""
dag_util.py — Airflow task callables for batch ingestion DAGs.

Functions
---------
sync_bq_schema                Ensure BQ target schema contains all active columns (add missing).
get_max_dt_tm_func_default    Query BQ target for the incremental watermark.
big_query_merge_function      SCD1 MERGE (upsert) into the final BQ target.
truncate_bigquery_table       DELETE all rows from a BQ table (full-load reset).
big_query_scd2_merge_function Two-step SCD2 merge with is_current / is_active flags.
get_scd2_merge_queries        Build the SCD2 SQL pair without executing.
get_platform_config           Read a deployment resource reference from platform_config table.
log_run_to_postgres           Write task run audit record to batch_run_log.
log_dq_run_to_postgres        Write one DQ execution record to dq_run_log.
run_dq_checks_for_table       Evaluate DQ rules and write results to dq_run_log.
log_resource_usage_to_postgres  Fetch Dataflow Monitoring API metrics, compute cost, write batch_run_resource_log.
call_small_extractor_cf       Invoke the small-table extractor Cloud Function via HTTP.
check_dataflow_extract_size   Post-Dataflow size check; auto-downgrades to CF if below threshold.
"""

from __future__ import annotations

import inspect
import logging
import os
import json
import sys
import uuid
from functools import lru_cache
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import google.auth
import google.auth.impersonated_credentials
import psycopg2
import psycopg2.extras
import requests
from google.api_core.exceptions import NotFound
from google.cloud import bigquery, secretmanager

# AirflowSkipException is provided by the Composer runtime — not installed
# locally.  The fallback stub means dag_util can be imported outside Composer
# (unit tests, DAG generation runs) without crashing.
try:
    from airflow.exceptions import AirflowSkipException  # type: ignore[import-untyped]
except ImportError:
    class AirflowSkipException(Exception):  # type: ignore[no-redef]
        pass

try:
    from airflow.models import Variable  # type: ignore[import-untyped]
except ImportError:
    Variable = None  # type: ignore[assignment]

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

_BQ_SCOPES = ["https://www.googleapis.com/auth/bigquery"]
_LOGGER = logging.getLogger(__name__)


def _ensure_dq_handlers_import_path() -> list[str]:
    """Make Composer-uploaded dq_handlers importable during task execution."""
    candidates = [
        Path(__file__).resolve().parent,
        Path(os.environ.get("DAGS_FOLDER", "")).expanduser(),
        Path("/home/airflow/gcs/dags"),
    ]
    checked: list[str] = []
    for candidate in candidates:
        if not str(candidate) or str(candidate) == ".":
            continue
        batch_handler = candidate / "dq_handlers" / "batch_handler.py"
        checked.append(str(batch_handler))
        if batch_handler.exists():
            candidate_str = str(candidate)
            if candidate_str not in sys.path:
                sys.path.insert(0, candidate_str)
            return checked
    return checked


def _log(level: int, message: str, *args: Any, stacklevel: int = 2) -> None:
    """Emit a runtime log line with stable source metadata in the message."""
    frame = inspect.currentframe()
    for _ in range(stacklevel):
        if frame is None:
            break
        frame = frame.f_back

    if frame is not None:
        prefix = f"[{Path(frame.f_code.co_filename).name}:{frame.f_lineno} {frame.f_code.co_name}]"
    else:
        prefix = "[unknown:0 unknown]"

    rendered = message % args if args else message
    _LOGGER.log(level, "%s %s", prefix, rendered)


def _log_info(message: str, *args: Any, stacklevel: int = 2) -> None:
    _log(logging.INFO, message, *args, stacklevel=stacklevel)


def _log_warning(message: str, *args: Any, stacklevel: int = 2) -> None:
    _log(logging.WARNING, message, *args, stacklevel=stacklevel)


def _log_error(message: str, *args: Any, stacklevel: int = 2) -> None:
    _log(logging.ERROR, message, *args, stacklevel=stacklevel)


def _bq_client(svc_acct: str) -> bigquery.Client:
    _log_info("Creating BigQuery client via impersonation for service_account=%s", svc_acct)
    creds, _ = google.auth.default()
    tcreds = google.auth.impersonated_credentials.Credentials(
        source_credentials=creds,
        target_principal=svc_acct,
        target_scopes=_BQ_SCOPES,
    )
    return bigquery.Client(credentials=tcreds)


def _run_query(client: bigquery.Client, sql: str) -> bigquery.QueryJob:
    sql_preview = " ".join(sql.split())[:240]
    _log_info("Submitting BigQuery query preview=%s", sql_preview)
    job = client.query(sql)
    _log_info("BigQuery job submitted job_id=%s", job.job_id)
    job.result()
    _log_info("BigQuery job completed job_id=%s state=%s", job.job_id, job.state)
    return job


def _pg_connect(pg_conn_str: str):
    return psycopg2.connect(pg_conn_str)


def _redact_url_for_log(url: str) -> str:
    value = (url or "").strip()
    if not value:
        return ""
    return value.split("?", 1)[0]


def _gateway_route_url(pg_conn_str: str, route_path: str) -> str:
    """Resolve an API Gateway route URL for DAG-originated CF calls."""
    gateway_url = (get_platform_config("api_gateway_url", pg_conn_str) or "").strip()
    if not gateway_url:
        raise RuntimeError(
            "api_gateway_url is not configured in platform_config. "
            "DAG-originated Cloud Function calls must go through API Gateway."
        )
    return f"{gateway_url.rstrip('/')}/{route_path.strip('/')}"


def _control_plane_api_url(pg_conn_str: str, explicit_url: str | None = None) -> str:
    value = (explicit_url or "").strip()
    if not value:
        for key in ("control_plane_api_url", "orchestrator_url", "backend_url"):
            value = (get_platform_config(key, pg_conn_str) or "").strip()
            if value:
                break
    if not value:
        raise RuntimeError(
            "control_plane_api_url is not configured in platform_config. "
            "Dataflow DAGs need it to start and stop managed bastions."
        )
    return value.rstrip("/")


def ensure_managed_bastions_for_tables(
    pg_conn_str: str,
    table_config_ids: list[str],
    control_plane_api_url: str | None = None,
    dag_id: str | None = None,
    dag_run_id: str | None = None,
    timeout_seconds: int = 900,
) -> dict:
    ids = [str(value).strip() for value in table_config_ids if str(value).strip()]
    if not ids:
        return {"ok": True, "jump_hosts": [], "skipped": []}
    url = f"{_control_plane_api_url(pg_conn_str, control_plane_api_url)}/runtime/batch/jump-hosts/ensure-managed"
    _log_info("ensure_managed_bastions_for_tables: POST url=%s tables=%s", _redact_url_for_log(url), len(ids))
    resp = requests.post(
        url,
        json={"table_config_ids": ids, "dag_id": dag_id, "dag_run_id": dag_run_id},
        timeout=timeout_seconds,
    )
    _log_info("ensure_managed_bastions_for_tables: response status_code=%s", resp.status_code)
    resp.raise_for_status()
    return resp.json()


def stop_managed_bastions_for_tables(
    pg_conn_str: str,
    table_config_ids: list[str],
    control_plane_api_url: str | None = None,
    dag_id: str | None = None,
    dag_run_id: str | None = None,
    timeout_seconds: int = 900,
) -> dict:
    ids = [str(value).strip() for value in table_config_ids if str(value).strip()]
    if not ids:
        return {"ok": True, "jump_hosts": []}
    url = f"{_control_plane_api_url(pg_conn_str, control_plane_api_url)}/runtime/batch/jump-hosts/stop-managed"
    _log_info("stop_managed_bastions_for_tables: POST url=%s tables=%s", _redact_url_for_log(url), len(ids))
    resp = requests.post(
        url,
        json={"table_config_ids": ids, "dag_id": dag_id, "dag_run_id": dag_run_id},
        timeout=timeout_seconds,
    )
    _log_info("stop_managed_bastions_for_tables: response status_code=%s", resp.status_code)
    resp.raise_for_status()
    return resp.json()


def _build_batch_target_key(target_project: str, target_dataset: str, target_table: str) -> str:
    return f"{(target_project or '').strip()}.{(target_dataset or '').strip()}.{(target_table or '').strip()}".strip(".")


def ensure_batch_target_state(
    pg_conn_str: str,
    *,
    target_project: str,
    target_dataset: str,
    target_table: str,
    target_staging_dataset: str | None = None,
    target_staging_table: str | None = None,
    bootstrap_required: bool = False,
    bootstrap_table_config_id: str | None = None,
    bootstrap_status: str | None = None,
) -> str:
    """Ensure a latest-state row exists for a BigQuery target and return its key."""
    target_key = _build_batch_target_key(target_project, target_dataset, target_table)
    resolved_bootstrap_status = bootstrap_status or ("pending" if bootstrap_required else "not_required")
    _log_info(
        "ensure_batch_target_state: target=%s staging=%s.%s bootstrap_required=%s bootstrap_status=%s",
        target_key,
        target_staging_dataset,
        target_staging_table,
        bootstrap_required,
        resolved_bootstrap_status,
    )
    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_target_state (
                        target_project,
                        target_dataset,
                        target_table,
                        target_key,
                        target_staging_dataset,
                        target_staging_table,
                        bootstrap_required,
                        bootstrap_table_config_id,
                        bootstrap_status,
                        updated_at
                    ) VALUES (
                        %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s
                    )
                    ON CONFLICT (target_project, target_dataset, target_table) DO UPDATE SET
                        target_key = EXCLUDED.target_key,
                        target_staging_dataset = COALESCE(EXCLUDED.target_staging_dataset, batch_target_state.target_staging_dataset),
                        target_staging_table = COALESCE(EXCLUDED.target_staging_table, batch_target_state.target_staging_table),
                        bootstrap_required = batch_target_state.bootstrap_required OR EXCLUDED.bootstrap_required,
                        bootstrap_table_config_id = COALESCE(EXCLUDED.bootstrap_table_config_id, batch_target_state.bootstrap_table_config_id),
                        bootstrap_status = CASE
                            WHEN %s IS NOT NULL THEN EXCLUDED.bootstrap_status
                            ELSE batch_target_state.bootstrap_status
                        END,
                        updated_at = EXCLUDED.updated_at
                    """,
                    (
                        target_project,
                        target_dataset,
                        target_table,
                        target_key,
                        target_staging_dataset,
                        target_staging_table,
                        bootstrap_required,
                        bootstrap_table_config_id,
                        resolved_bootstrap_status,
                        now,
                        bootstrap_status,
                    ),
                )
    finally:
        conn.close()
    _log_info("ensure_batch_target_state: state ensured target=%s", target_key)
    return target_key


def mark_batch_target_bootstrap_pending(
    pg_conn_str: str,
    *,
    target_project: str,
    target_dataset: str,
    target_table: str,
    target_staging_dataset: str | None = None,
    target_staging_table: str | None = None,
    table_config_id: str,
) -> str:
    """Mark a target as requiring a bootstrap full load."""
    _log_info(
        "mark_batch_target_bootstrap_pending: target=%s table_config_id=%s",
        _build_batch_target_key(target_project, target_dataset, target_table),
        table_config_id,
    )
    target_key = ensure_batch_target_state(
        pg_conn_str,
        target_project=target_project,
        target_dataset=target_dataset,
        target_table=target_table,
        target_staging_dataset=target_staging_dataset,
        target_staging_table=target_staging_table,
        bootstrap_required=True,
        bootstrap_table_config_id=table_config_id,
        bootstrap_status="pending",
    )
    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_target_state
                    SET bootstrap_required = TRUE,
                        bootstrap_table_config_id = %s::uuid,
                        bootstrap_status = 'pending',
                        bootstrap_satisfied_at = NULL,
                        updated_at = %s
                    WHERE target_project = %s
                      AND target_dataset = %s
                      AND target_table = %s
                    """,
                    (table_config_id, now, target_project, target_dataset, target_table),
                )
    finally:
        conn.close()
    _log_info("mark_batch_target_bootstrap_pending: marked target=%s", target_key)
    return target_key


def mark_batch_target_bootstrap_succeeded(
    pg_conn_str: str,
    *,
    target_project: str,
    target_dataset: str,
    target_table: str,
    last_error: str | None = None,
) -> None:
    target_key = _build_batch_target_key(target_project, target_dataset, target_table)
    _log_info("mark_batch_target_bootstrap_succeeded: target=%s", target_key)
    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_target_state
                    SET bootstrap_required = TRUE,
                        bootstrap_status = 'succeeded',
                        bootstrap_satisfied_at = %s,
                        last_error = %s,
                        updated_at = %s
                    WHERE target_project = %s
                      AND target_dataset = %s
                      AND target_table = %s
                    """,
                    (now, last_error, now, target_project, target_dataset, target_table),
                )
    finally:
        conn.close()
    _log_info("mark_batch_target_bootstrap_succeeded: marked target=%s", target_key)


def mark_batch_target_bootstrap_failed(
    pg_conn_str: str,
    *,
    target_project: str,
    target_dataset: str,
    target_table: str,
    last_error: str | None = None,
) -> None:
    target_key = _build_batch_target_key(target_project, target_dataset, target_table)
    _log_warning(
        "mark_batch_target_bootstrap_failed: target=%s error=%s",
        target_key,
        (last_error or "")[:500],
    )
    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_target_state
                    SET bootstrap_required = TRUE,
                        bootstrap_status = 'failed',
                        last_error = %s,
                        updated_at = %s
                    WHERE target_project = %s
                      AND target_dataset = %s
                      AND target_table = %s
                    """,
                    (last_error, now, target_project, target_dataset, target_table),
                )
    finally:
        conn.close()
    _log_info("mark_batch_target_bootstrap_failed: marked target=%s", target_key)


def check_batch_target_ready_for_incremental(
    pg_conn_str: str,
    *,
    target_project: str,
    target_dataset: str,
    target_table: str,
) -> None:
    """Raise when a target still requires bootstrap before incremental runs."""
    target_key = _build_batch_target_key(target_project, target_dataset, target_table)
    _log_info("check_batch_target_ready_for_incremental: checking target=%s", target_key)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT bootstrap_required, bootstrap_status
                FROM batch_target_state
                WHERE target_project = %s
                  AND target_dataset = %s
                  AND target_table = %s
                """,
                (target_project, target_dataset, target_table),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    if row and row["bootstrap_required"] and row["bootstrap_status"] != "succeeded":
        _log_warning(
            "check_batch_target_ready_for_incremental: blocked target=%s bootstrap_status=%s",
            target_key,
            row["bootstrap_status"],
        )
        raise RuntimeError(
            "Target bootstrap is not complete for "
            f"{target_key} "
            f"(status={row['bootstrap_status']})"
        )
    _log_info("check_batch_target_ready_for_incremental: target ready=%s", target_key)


def acquire_batch_target_lock(
    pg_conn_str: str,
    *,
    table_config_id: str,
    target_project: str,
    target_dataset: str,
    target_table: str,
    target_staging_dataset: str | None,
    target_staging_table: str | None,
    load_type: str,
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    bootstrap_schedule: str | None = None,
) -> str:
    """Acquire the target-level write lock or raise a retryable error."""
    load_type = (load_type or "").strip().upper()
    bootstrap_once = load_type == "FULL_LOAD" and (bootstrap_schedule or "").strip() == "@once"
    _log_info(
        "acquire_batch_target_lock: attempting target=%s table_config_id=%s dag_run_id=%s load_type=%s bootstrap_once=%s",
        _build_batch_target_key(target_project, target_dataset, target_table),
        table_config_id,
        dag_run_id,
        load_type,
        bootstrap_once,
    )
    target_key = ensure_batch_target_state(
        pg_conn_str,
        target_project=target_project,
        target_dataset=target_dataset,
        target_table=target_table,
        target_staging_dataset=target_staging_dataset,
        target_staging_table=target_staging_table,
        bootstrap_required=bootstrap_once,
        bootstrap_table_config_id=table_config_id if bootstrap_once else None,
        bootstrap_status="pending" if bootstrap_once else None,
    )
    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT *
                    FROM batch_target_state
                    WHERE target_project = %s
                      AND target_dataset = %s
                      AND target_table = %s
                    FOR UPDATE
                    """,
                    (target_project, target_dataset, target_table),
                )
                row = cur.fetchone()

                if row is None:
                    raise RuntimeError(f"Target state row missing for {target_key}")

                if bootstrap_once:
                    cur.execute(
                        """
                        UPDATE batch_target_state
                        SET bootstrap_required = TRUE,
                            bootstrap_table_config_id = %s::uuid,
                            bootstrap_status = CASE
                                WHEN bootstrap_status = 'succeeded' THEN 'succeeded'
                                ELSE 'pending'
                            END,
                            updated_at = %s
                        WHERE target_project = %s
                          AND target_dataset = %s
                          AND target_table = %s
                        """,
                        (table_config_id, now, target_project, target_dataset, target_table),
                    )
                    row["bootstrap_required"] = True
                    row["bootstrap_table_config_id"] = table_config_id
                    if row["bootstrap_status"] != "succeeded":
                        row["bootstrap_status"] = "pending"

                if load_type == "INCREMENTAL" and row["bootstrap_required"] and row["bootstrap_status"] != "succeeded":
                    _log_warning(
                        "acquire_batch_target_lock: incremental blocked target=%s bootstrap_status=%s dag_run_id=%s",
                        target_key,
                        row["bootstrap_status"],
                        dag_run_id,
                    )
                    cur.execute(
                        """
                        UPDATE batch_target_state
                        SET last_error = %s,
                            updated_at = %s
                        WHERE target_project = %s
                          AND target_dataset = %s
                          AND target_table = %s
                        """,
                        (
                            f"Incremental run blocked until bootstrap succeeds (status={row['bootstrap_status']})",
                            now,
                            target_project,
                            target_dataset,
                            target_table,
                        ),
                    )
                    raise RuntimeError(
                        f"Target {target_key} is waiting for bootstrap completion "
                        f"(status={row['bootstrap_status']})"
                    )

                if row["active_lock"] and row["active_dag_run_id"] != dag_run_id:
                    holder = row["active_dag_run_id"] or "unknown"
                    _log_warning(
                        "acquire_batch_target_lock: target=%s already locked holder_dag_run_id=%s requested_dag_run_id=%s",
                        target_key,
                        holder,
                        dag_run_id,
                    )
                    cur.execute(
                        """
                        UPDATE batch_target_state
                        SET last_error = %s,
                            updated_at = %s
                        WHERE target_project = %s
                          AND target_dataset = %s
                          AND target_table = %s
                        """,
                        (
                            f"Target lock is already held by dag_run_id={holder}",
                            now,
                            target_project,
                            target_dataset,
                            target_table,
                        ),
                    )
                    raise RuntimeError(
                        f"Target {target_key} is already locked by dag_run_id={holder}"
                    )

                cur.execute(
                    """
                    UPDATE batch_target_state
                    SET target_staging_dataset = %s,
                        target_staging_table = %s,
                        active_lock = TRUE,
                        active_table_config_id = %s::uuid,
                        active_load_type = %s,
                        active_dag_id = %s,
                        active_dag_run_id = %s,
                        active_task_id = %s,
                        lock_acquired_at = COALESCE(lock_acquired_at, %s),
                        lock_heartbeat_at = %s,
                        last_error = NULL,
                        updated_at = %s
                    WHERE target_project = %s
                      AND target_dataset = %s
                      AND target_table = %s
                    """,
                    (
                        target_staging_dataset,
                        target_staging_table,
                        table_config_id,
                        load_type,
                        dag_id,
                        dag_run_id,
                        task_id,
                        now,
                        now,
                        now,
                        target_project,
                        target_dataset,
                        target_table,
                    ),
                )
    finally:
        conn.close()

    _log_info(
        "acquire_batch_target_lock: acquired target=%s dag_run_id=%s load_type=%s",
        target_key,
        dag_run_id,
        load_type,
    )
    return target_key


def _resolve_upstream_state(context: dict[str, Any], task_id: str) -> str | None:
    dag_run = context.get("dag_run")
    if dag_run is None:
        return None
    ti = dag_run.get_task_instance(task_id)
    return None if ti is None else str(getattr(ti, "state", None) or "")


def release_batch_target_lock(
    pg_conn_str: str,
    *,
    table_config_id: str,
    target_project: str,
    target_dataset: str,
    target_table: str,
    dag_run_id: str,
    completion_task_ids: list[str] | None = None,
    bootstrap_schedule: str | None = None,
    **context: Any,
) -> None:
    """Release the current target-level write lock and update bootstrap state."""
    target_key = _build_batch_target_key(target_project, target_dataset, target_table)
    now = datetime.now(tz=timezone.utc).replace(tzinfo=None)
    completion_task_ids = completion_task_ids or []
    bootstrap_once = (bootstrap_schedule or "").strip() == "@once"
    terminal_states = {_resolve_upstream_state(context, task_id) for task_id in completion_task_ids}
    success = bool(completion_task_ids) and all(state == "success" for state in terminal_states)
    error_message = None
    exc = context.get("exception")
    if exc is not None:
        error_message = str(exc)
    _log_info(
        "release_batch_target_lock: attempting target=%s dag_run_id=%s success=%s terminal_states=%s bootstrap_once=%s",
        target_key,
        dag_run_id,
        success,
        sorted(state for state in terminal_states if state),
        bootstrap_once,
    )

    conn = _pg_connect(pg_conn_str)
    owned_lock = False
    try:
        with conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT active_lock, active_dag_run_id
                    FROM batch_target_state
                    WHERE target_project = %s
                      AND target_dataset = %s
                      AND target_table = %s
                    FOR UPDATE
                    """,
                    (target_project, target_dataset, target_table),
                )
                row = cur.fetchone()
                if not row:
                    _log_warning("release_batch_target_lock: no target state row found target=%s", target_key)
                    return

                if row["active_lock"] and row["active_dag_run_id"] == dag_run_id:
                    owned_lock = True
                    cur.execute(
                        """
                        UPDATE batch_target_state
                        SET active_lock = FALSE,
                            active_table_config_id = NULL,
                            active_load_type = NULL,
                            active_dag_id = NULL,
                            active_dag_run_id = NULL,
                            active_task_id = NULL,
                            lock_acquired_at = NULL,
                            lock_heartbeat_at = %s,
                            updated_at = %s
                        WHERE target_project = %s
                          AND target_dataset = %s
                          AND target_table = %s
                        """,
                        (now, now, target_project, target_dataset, target_table),
                    )
                else:
                    _log_warning(
                        "release_batch_target_lock: lock not owned target=%s active_lock=%s active_dag_run_id=%s requested_dag_run_id=%s",
                        target_key,
                        row["active_lock"],
                        row["active_dag_run_id"],
                        dag_run_id,
                    )

        if bootstrap_once and owned_lock:
            if success:
                mark_batch_target_bootstrap_succeeded(
                    pg_conn_str,
                    target_project=target_project,
                    target_dataset=target_dataset,
                    target_table=target_table,
                )
            else:
                mark_batch_target_bootstrap_failed(
                    pg_conn_str,
                    target_project=target_project,
                    target_dataset=target_dataset,
                    target_table=target_table,
                    last_error=error_message or "Bootstrap full load did not complete successfully.",
                )
    finally:
        conn.close()
    _log_info(
        "release_batch_target_lock: finished target=%s dag_run_id=%s owned_lock=%s success=%s",
        target_key,
        dag_run_id,
        owned_lock,
        success,
    )


def get_platform_config(key: str, pg_conn_str: str) -> str | None:
    """Read a single value from the platform_config metadata table.

    Returns None if the key is not found or the table does not yet exist
    (e.g. before the first schema apply).
    """
    try:
        conn = psycopg2.connect(pg_conn_str)
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT config_value FROM platform_config WHERE config_key = %s",
                (key,),
            )
            row = cur.fetchone()
            _log_info("get_platform_config: key=%s found=%s", key, bool(row))
            return row[0] if row else None
        finally:
            conn.close()
    except Exception as exc:  # noqa: BLE001
        _log(logging.WARNING, "get_platform_config(%s) failed: %s", key, exc)
        return None


def normalize_gcs_uri(uri: str, suffix: str = "") -> str:
    """Return a normalised gs:// URI with an optional appended suffix."""
    value = (uri or "").strip()
    if not value:
        return suffix or ""
    # Strip any existing gs:// prefix(es) before re-attaching exactly one
    while value.startswith("gs://"):
        value = value[len("gs://"):]
    value = f"gs://{value}"
    value = value.rstrip("/")
    if suffix:
        suffix = suffix if suffix.startswith("/") else f"/{suffix}"
        value = f"{value}{suffix}"
    return value


@lru_cache(maxsize=256)
def resolve_control_plane_runtime_config_for_job(pg_conn_str: str, job_id: str) -> dict[str, str]:
    """Return env-scoped shared runtime config for the job as key/value strings."""
    _log_info("resolve_control_plane_runtime_config_for_job: loading job_id=%s", job_id)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT rc.config_key, rc.config_value
                FROM batch_job bj
                LEFT JOIN control_plane_runtime_config rc
                  ON rc.env_id = bj.env_id
                WHERE bj.job_id = %s::uuid
                """,
                (job_id,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    config = {
        str(key): str(value or "")
        for key, value in rows
        if key is not None
    }
    _log_info(
        "resolve_control_plane_runtime_config_for_job: loaded job_id=%s keys=%s",
        job_id,
        sorted(config.keys()),
    )
    return config


def _resolve_secret_credentials(secret_ref: str) -> tuple[str, str]:
    """Resolve username/password stored in Secret Manager."""
    if not secret_ref:
        return "", ""

    _log_info("_resolve_secret_credentials: resolving secret_ref=%s", secret_ref)
    resp = secretmanager.SecretManagerServiceClient().access_secret_version(name=secret_ref)
    raw = resp.payload.data.decode("UTF-8").strip()
    try:
        payload = json.loads(raw)
        return str(payload.get("username", "") or ""), str(payload.get("password", "") or "")
    except json.JSONDecodeError:
        user, _, password = raw.partition(":")
        return user, password


@lru_cache(maxsize=1024)
def resolve_batch_connection_credentials(pg_conn_str: str, table_config_id: str) -> tuple[str, str]:
    """
    Resolve JDBC credentials for a table from batch_connection metadata.

    Uses batch_connection.username as the preferred username and batch_connection.secret_ref
    for password lookup. If the secret payload also contains a username, it is used when the
    explicit username column is blank.
    """
    _log_info("resolve_batch_connection_credentials: resolving table_config_id=%s", table_config_id)
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT c.username, c.secret_ref
                FROM batch_table_config tc
                JOIN batch_connection_runtime c ON c.connection_id = tc.connection_id
                WHERE tc.table_config_id = %s::uuid
                """,
                (table_config_id,),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    if not row:
        raise RuntimeError(
            f"resolve_batch_connection_credentials: no metadata found for table_config_id={table_config_id}"
        )

    username = str(row[0] or "")
    secret_ref = str(row[1] or "")

    if not secret_ref:
        _log_info(
            "resolve_batch_connection_credentials: resolved table_config_id=%s has_username=%s has_secret=False",
            table_config_id,
            bool(username),
        )
        return username, ""

    try:
        secret_user, password = _resolve_secret_credentials(secret_ref)
    except Exception as exc:
        _log_error(
            "resolve_batch_connection_credentials: secret lookup failed table_config_id=%s secret_ref=%s (%s)",
            table_config_id,
            secret_ref,
            exc,
        )
        raise RuntimeError(
            "resolve_batch_connection_credentials failed to resolve secret "
            f"{secret_ref} for table_config_id={table_config_id}: {exc}"
        ) from exc

    resolved_user = username or secret_user
    _log_info(
        "resolve_batch_connection_credentials: resolved table_config_id=%s has_username=%s has_password=%s",
        table_config_id,
        bool(resolved_user),
        bool(password),
    )
    return resolved_user, password


# ---------------------------------------------------------------------------
# Schema sync
# ---------------------------------------------------------------------------

PLATFORM_AUDIT_COLS = [("_sync_date", "TIMESTAMP"), ("_sync_user", "STRING")]
TIME_LIKE_BQ_TYPES = {"DATE", "TIME", "DATETIME", "TIMESTAMP"}


def _ensure_target_dataset(client: bigquery.Client, target_project: str, target_dataset: str) -> None:
    dataset_ref = f"{target_project}.{target_dataset}"
    try:
        client.get_dataset(dataset_ref)
        _log_info("sync_bq_schema: BigQuery dataset exists dataset=%s", dataset_ref)
        return
    except NotFound:
        _log_warning("sync_bq_schema: BigQuery dataset missing; creating dataset=%s", dataset_ref)

    dataset = bigquery.Dataset(dataset_ref)
    client.create_dataset(dataset, exists_ok=True)
    _log_info("sync_bq_schema: BigQuery dataset created dataset=%s", dataset_ref)


def _normalize_bq_type(value: str | None) -> str:
    return (value or "STRING").strip().upper() or "STRING"


def _staging_type_for_target(target_type: str | None) -> str:
    bq_type = _normalize_bq_type(target_type)
    if bq_type in TIME_LIKE_BQ_TYPES:
        return "STRING"
    return bq_type


def _expected_col_name(expected_col: tuple) -> str:
    return str(expected_col[0])


def _expected_target_type(expected_col: tuple) -> str:
    return _normalize_bq_type(str(expected_col[1] if len(expected_col) > 1 else "STRING"))


def _expected_staging_type(expected_col: tuple) -> str:
    if len(expected_col) > 2 and expected_col[2]:
        return _normalize_bq_type(str(expected_col[2]))
    return _staging_type_for_target(_expected_target_type(expected_col))


def _schema_fields_from_expected(
    expected: list[tuple],
    *,
    include_audit_cols: bool = True,
    use_staging_types: bool = False,
) -> list[bigquery.SchemaField]:
    fields = [
        bigquery.SchemaField(
            _expected_col_name(expected_col),
            _expected_staging_type(expected_col) if use_staging_types else _expected_target_type(expected_col),
            mode="NULLABLE",
        )
        for expected_col in expected
    ]
    if not include_audit_cols:
        return fields
    existing = {field.name.lower() for field in fields}
    for col_name, bq_type in PLATFORM_AUDIT_COLS:
        if col_name.lower() not in existing:
            fields.append(bigquery.SchemaField(col_name, bq_type, mode="NULLABLE"))
    return fields


def _ensure_bq_table_schema(
    *,
    client: bigquery.Client,
    project: str,
    dataset: str,
    table: str,
    expected: list[tuple],
    include_audit_cols: bool,
    use_staging_types: bool,
    recreate_on_type_mismatch: bool,
    schema_label: str,
) -> list[bigquery.SchemaField]:
    fqt = f"{project}.{dataset}.{table}"
    _ensure_target_dataset(client, project, dataset)
    expected_fields = _schema_fields_from_expected(
        expected,
        include_audit_cols=include_audit_cols,
        use_staging_types=use_staging_types,
    )
    expected_by_name = {field.name.lower(): field for field in expected_fields}

    try:
        table_obj = client.get_table(fqt)
    except NotFound:
        table_obj = bigquery.Table(fqt, schema=expected_fields)
        _log_warning(
            "sync_bq_schema: %s table missing; creating table=%s columns=%s",
            schema_label,
            fqt,
            [field.name for field in expected_fields],
        )
        client.create_table(table_obj, exists_ok=True)
        _log_info("sync_bq_schema: %s table created table=%s", schema_label, fqt)
        return expected_fields
    except Exception as exc:
        _log_error("sync_bq_schema: failed to access %s %s; failing task (%s)", schema_label, fqt, exc)
        raise RuntimeError(f"sync_bq_schema failed to access BigQuery table {fqt}: {exc}") from exc

    existing_by_name = {field.name.lower(): field for field in table_obj.schema}
    type_mismatches = [
        (expected_field.name, existing_by_name[lower_name].field_type, expected_field.field_type)
        for lower_name, expected_field in expected_by_name.items()
        if lower_name in existing_by_name
        and _normalize_bq_type(existing_by_name[lower_name].field_type) != _normalize_bq_type(expected_field.field_type)
    ]
    if type_mismatches:
        mismatch_text = ", ".join(f"{name}: {old}->{new}" for name, old, new in type_mismatches)
        if recreate_on_type_mismatch:
            _log_warning(
                "sync_bq_schema: %s table=%s has transient type drift (%s); recreating",
                schema_label,
                fqt,
                mismatch_text,
            )
            client.delete_table(fqt, not_found_ok=True)
            table_obj = bigquery.Table(fqt, schema=expected_fields)
            client.create_table(table_obj, exists_ok=True)
            return expected_fields
        _log_warning(
            "sync_bq_schema: %s table=%s has type drift (%s). Existing target column types were not changed.",
            schema_label,
            fqt,
            mismatch_text,
        )

    new_fields = [
        field
        for lower_name, field in expected_by_name.items()
        if lower_name not in existing_by_name
    ]
    if not new_fields:
        _log_info("sync_bq_schema: %s %s schema is up to date; no columns to add", schema_label, fqt)
        return []

    table_obj.schema = list(table_obj.schema) + new_fields
    client.update_table(table_obj, ["schema"])
    added = ", ".join(f.name for f in new_fields)
    _log_info("sync_bq_schema: %s %s added %s column(s): %s", schema_label, fqt, len(new_fields), added)
    return new_fields


def sync_bq_schema(
    table_config_id: str,
    pg_conn_str: str,
    target_project: str,
    target_dataset: str,
    target_table: str,
    svc_acct: str,
    dag_run_id: str | None = None,
    target_staging_dataset: str | None = None,
    target_staging_table: str | None = None,
) -> None:
    """
    Ensure the BQ target table schema contains every active, included column
    from batch_column_config.  Adds missing columns (NULLABLE).  Never removes
    or renames columns.

    Dataflow's Jdbc_to_BigQuery_Flex template does not auto-add columns to an
    existing BQ table, so this task must run before every extract to pick up
    any columns the user activated via "Refresh Schema" in the UI.

    Args:
        table_config_id:  UUID from batch_table_config.
        pg_conn_str:      PostgreSQL DSN for the control-plane DB.
        target_project:       GCP project that owns the BQ dataset.
        target_dataset:       BQ dataset name.
        target_table:         BQ table name (without project/dataset prefix).
        svc_acct:         Service account email to impersonate for BQ access.
    """
    # 1. Fetch expected columns from control-plane DB
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    bcc.column_name,
                    bcc.target_data_type,
                    CASE
                        WHEN upper(bcc.target_data_type) IN ('DATE', 'TIME', 'DATETIME', 'TIMESTAMP') THEN 'STRING'
                        ELSE bcc.target_data_type
                    END AS staging_data_type
                FROM batch_column_config bcc
                WHERE bcc.table_config_id = %s
                  AND bcc.include = TRUE
                  AND COALESCE(bcc.is_active, TRUE) = TRUE
                ORDER BY bcc.column_order
                """,
                (table_config_id,),
            )
            expected = [(row[0], row[1], row[2]) for row in cur.fetchall()]
    finally:
        conn.close()

    if not expected:
        raise RuntimeError(
            f"sync_bq_schema: no active columns found for table_config_id={table_config_id}"
        )

    client = _bq_client(svc_acct)

    target_new_fields = _ensure_bq_table_schema(
        client=client,
        project=target_project,
        dataset=target_dataset,
        table=target_table,
        expected=expected,
        include_audit_cols=True,
        use_staging_types=False,
        recreate_on_type_mismatch=False,
        schema_label="target",
    )

    if target_staging_dataset and target_staging_table:
        _ensure_bq_table_schema(
            client=client,
            project=target_project,
            dataset=target_staging_dataset,
            table=target_staging_table,
            expected=expected,
            include_audit_cols=False,
            use_staging_types=True,
            recreate_on_type_mismatch=True,
            schema_label="staging",
        )

    # 5. Write batch_schema_change_log entries for user columns (not platform audit cols)
    platform_col_names = {c[0] for c in PLATFORM_AUDIT_COLS}
    user_added = [f for f in target_new_fields if f.name not in platform_col_names]
    if user_added:
        conn2 = psycopg2.connect(pg_conn_str)
        try:
            import datetime as _dt
            with conn2.cursor() as cur:
                for field in user_added:
                    cur.execute(
                        """
                        INSERT INTO batch_schema_change_log
                            (change_id, table_config_id, dag_run_id, column_name,
                             change_type, old_bq_type, new_bq_type, detected_at)
                        VALUES (gen_random_uuid(), %s, %s, %s, 'added', NULL, %s, %s)
                        """,
                        (table_config_id, dag_run_id, field.name, field.field_type,
                         _dt.datetime.utcnow()),
                    )
            conn2.commit()
        except Exception as exc:
            _log_error("sync_bq_schema: failed to write batch_schema_change_log: %s", exc)
            raise RuntimeError(f"sync_bq_schema failed to write batch_schema_change_log: {exc}") from exc
        finally:
            conn2.close()


# ---------------------------------------------------------------------------
# Watermark helpers
# ---------------------------------------------------------------------------

def get_max_dt_tm_func_default(
    bq_prj_name: str,
    target_table: str,
    svc_acct: str,
    aggr_clause: str,
    default_val: str,
) -> str:
    """
    Query the BQ target table for the current watermark.

    Args:
        bq_prj_name:  GCP project id.
        target_table:     Fully-qualified BQ table  (dataset.table_name).
        svc_acct:     Service account email to impersonate.
        aggr_clause:  BQ aggregation expression, e.g.
                      "FORMAT_DATETIME('%Y%m%d%H%M', MAX(updated_at))".
        default_val:  Fallback value returned when the table is empty or the
                      aggregation returns NULL / empty string.

    Returns:
        Watermark string to inject into the Dataflow JDBC query.
    """
    client = _bq_client(svc_acct)
    sql = f"SELECT {aggr_clause} AS max_dt_tm FROM `{bq_prj_name}.{target_table}`"
    _log_info("get_max_dt_tm_func_default: executing watermark query sql=%s", sql)

    max_dt_tm: str | None = None
    for row in client.query(sql).result():
        max_dt_tm = row.max_dt_tm

    if not max_dt_tm:
        max_dt_tm = default_val
        _log_warning("get_max_dt_tm_func_default: watermark NULL/empty; using default=%s", default_val)

    _log_info("get_max_dt_tm_func_default: resolved watermark for %s.%s => %s", bq_prj_name, target_table, max_dt_tm)
    return max_dt_tm


# ---------------------------------------------------------------------------
# SCD1 merge
# ---------------------------------------------------------------------------

def _target_cast_expr(column_name: str, target_type: str | None, source_alias: str = "S") -> str:
    col = column_name.upper()
    bq_type = _normalize_bq_type(target_type)
    ref = f"{source_alias}.`{col}`"
    # Always cast at the staging-to-target boundary.  The physical staging
    # schema can drift from metadata across reruns, and BigQuery does not
    # implicitly coerce types such as FLOAT64 into NUMERIC in MERGE assignments.
    return f"CAST({ref} AS {bq_type})"


def _source_target_struct_expr(cols: list[dict], alias: str) -> str:
    values = [
        _target_cast_expr(c["name"], c.get("type"), alias) if alias == "S" else f"{alias}.`{c['name'].upper()}`"
        for c in cols
    ]
    return f"TO_JSON_STRING((SELECT AS STRUCT {', '.join(values)}))"


def get_merge_query(
    bq_prj_name: str,
    table_nm: str,
    staging_table_nm: str,
    merge_key: str,
    table_schema: str,
) -> str:
    """
    Build a BigQuery MERGE (SCD1 upsert) statement.

    Args:
        bq_prj_name:      GCP project id.
        table_nm:         Target table  (dataset.table).
        staging_table_nm: Staging table (dataset.table).
        merge_key:        Comma-separated primary-key column names.
        table_schema:     JSON string — list of {"name": ..., "type": ...} dicts
                          matching the BQ target schema.

    Returns:
        MERGE SQL string.
    """
    merge_key_list = [k.strip().upper() for k in merge_key.split(",")]
    src = f"`{bq_prj_name}.{staging_table_nm}`"
    tgt = f"`{bq_prj_name}.{table_nm}`"
    cols: list[dict] = json.loads(table_schema)

    cols_by_name = {c["name"].upper(): c for c in cols}
    join = " AND ".join(
        f"T.`{pk}` = {_target_cast_expr(pk, cols_by_name.get(pk, {}).get('type'))}"
        for pk in merge_key_list
    )

    _PLATFORM_COLS = {"_sync_date", "_sync_user"}
    non_pk_cols = [
        c["name"].upper() for c in cols
        if c["name"].upper() not in merge_key_list
           and c["name"].lower() not in _PLATFORM_COLS
    ]
    update_set = ", ".join(
        f"`{c}` = {_target_cast_expr(c, cols_by_name.get(c, {}).get('type'))}"
        for c in non_pk_cols
    )
    # Always refresh audit columns on UPDATE
    update_set += ", `_sync_date` = CURRENT_TIMESTAMP(), `_sync_user` = SESSION_USER()"

    all_cols = [c["name"].upper() for c in cols
                if c["name"].lower() not in _PLATFORM_COLS]
    insert_cols = ", ".join(f"`{c}`" for c in all_cols) + ", `_sync_date`, `_sync_user`"
    insert_vals = ", ".join(
        _target_cast_expr(c, cols_by_name.get(c, {}).get("type"))
        for c in all_cols
    ) + ", CURRENT_TIMESTAMP(), SESSION_USER()"

    sql = (
        f"MERGE {tgt} T USING {src} S ON {join} "
        f"WHEN MATCHED THEN UPDATE SET {update_set} "
        f"WHEN NOT MATCHED BY TARGET THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
    )
    _log_info("get_merge_query: generated SCD1 merge sql=%s", sql)
    return sql


def big_query_merge_function(
    bq_prj_name: str,
    svc_acct: str,
    table_nm: str,
    staging_table_nm: str,
    merge_key: str,
    table_schema: str,
) -> None:
    """Execute a SCD1 MERGE from the staging table into the final BQ target."""
    _log_info("big_query_merge_function: starting SCD1 merge target=%s staging=%s", table_nm, staging_table_nm)
    client = _bq_client(svc_acct)
    sql = get_merge_query(bq_prj_name, table_nm, staging_table_nm, merge_key, table_schema)
    _run_query(client, sql)
    _log_info("big_query_merge_function: merge complete %s.%s -> %s.%s", bq_prj_name, staging_table_nm, bq_prj_name, table_nm)


# ---------------------------------------------------------------------------
# Full-load truncate
# ---------------------------------------------------------------------------

def truncate_bigquery_table(
    bq_prj_name: str,
    target_dataset: str,
    target_table: str,
    svc_acct: str,
) -> None:
    """
    Delete all rows from a BQ table (used before a full-load INSERT).

    Bug fix vs original: defines target_scopes before using it.
    """
    _log_info("truncate_bigquery_table: deleting all rows from %s.%s.%s", bq_prj_name, target_dataset, target_table)
    client = _bq_client(svc_acct)
    sql = f"DELETE FROM `{bq_prj_name}.{target_dataset}.{target_table}` WHERE TRUE"
    _run_query(client, sql)
    _log_info("truncate_bigquery_table: truncate complete for %s.%s.%s", bq_prj_name, target_dataset, target_table)


def truncate_and_load_from_staging(
    bq_prj_name: str,
    target_dataset: str,
    target_table: str,
    target_staging_dataset: str,
    target_staging_table: str,
    svc_acct: str,
    table_schema: str | None = None,
) -> None:
    """
    Full-load: truncate the target table then copy all rows from staging,
    appending platform audit columns (_sync_date, _sync_user).
    """
    tgt = f"`{bq_prj_name}.{target_dataset}.{target_table}`"
    stg = f"`{bq_prj_name}.{target_staging_dataset}.{target_staging_table}`"
    _log_info("truncate_and_load_from_staging: truncating target %s", tgt)
    client = _bq_client(svc_acct)
    _run_query(client, f"DELETE FROM {tgt} WHERE TRUE")

    if table_schema:
        cols: list[dict] = json.loads(table_schema)
        user_cols = [c for c in cols if c["name"].lower() not in {"_sync_date", "_sync_user"}]
        insert_cols = ", ".join(f"`{c['name'].upper()}`" for c in user_cols) + ", `_sync_date`, `_sync_user`"
        select_vals = ", ".join(_target_cast_expr(c["name"], c.get("type")) for c in user_cols)
        insert_sql = (
            f"INSERT INTO {tgt} ({insert_cols}) "
            f"SELECT {select_vals}, CURRENT_TIMESTAMP() AS `_sync_date`, SESSION_USER() AS `_sync_user` "
            f"FROM {stg} S"
        )
    else:
        insert_sql = (
            f"INSERT INTO {tgt} "
            f"SELECT *, CURRENT_TIMESTAMP() AS `_sync_date`, SESSION_USER() AS `_sync_user` "
            f"FROM {stg}"
        )
    _log_info("truncate_and_load_from_staging: inserting from staging into %s", tgt)
    _run_query(client, insert_sql)
    _log_info("truncate_and_load_from_staging: full-load complete for %s", tgt)


# ---------------------------------------------------------------------------
# SCD2 merge
# ---------------------------------------------------------------------------

def get_scd2_merge_queries(
    bq_prj_name: str,
    table_nm: str,
    staging_table_nm: str,
    merge_key: str,
    table_schema: str,
    eff_from_col: str,
    eff_to_col: str,
    is_current_col: str,
    is_active_col: str,
) -> tuple[str, str]:
    """
    Build the two SQL statements required for an SCD2 merge.

    SCD2 flag semantics
    -------------------
    is_current=TRUE,  is_active=TRUE   → current live record
    is_current=TRUE,  is_active=FALSE  → soft-deleted (source row no longer exists)
    is_current=FALSE, is_active=FALSE  → historical / expired version

    Step A (merge_sql)
        Single MERGE statement with three WHEN clauses:
          WHEN MATCHED AND data changed   → expire old version (is_current=FALSE, is_active=FALSE)
          WHEN NOT MATCHED BY TARGET      → insert brand-new record (is_current=TRUE, is_active=TRUE)
          WHEN NOT MATCHED BY SOURCE      → soft-delete (is_current stays TRUE, is_active=FALSE)

        The join condition includes T.is_current=TRUE so historical rows are
        never touched by the MERGE.

    Step B (insert_sql)
        Inserts the new current version for every record that was changed
        (expired) in Step A. Net-new records are already handled by the MERGE,
        so this INSERT only targets rows whose old version now has
        is_current=FALSE and is_active=FALSE.

    Args:
        bq_prj_name:       GCP project id.
        table_nm:          Final target table  (dataset.table).
        staging_table_nm:  Staging table       (dataset.table).
        merge_key:         Comma-separated PK columns.
        table_schema:      JSON list of {"name": ..., "type": ...} dicts.
        eff_from_col:      Column name for effective-from timestamp in target.
        eff_to_col:        Column name for effective-to  timestamp in target.
        is_current_col:    Column name for is_current flag.
        is_active_col:     Column name for is_active  flag.

    Returns:
        (merge_sql, insert_sql)
    """
    merge_key_list = [k.strip().upper() for k in merge_key.split(",")]
    src = f"`{bq_prj_name}.{staging_table_nm}`"
    tgt = f"`{bq_prj_name}.{table_nm}`"
    cols: list[dict] = json.loads(table_schema)

    # Data columns — excludes SCD2 book-keeping columns and platform audit cols
    scd2_meta = {eff_from_col.upper(), eff_to_col.upper(),
                 is_current_col.upper(), is_active_col.upper()}
    _platform_audit = {"_sync_date", "_sync_user"}
    data_cols = [c["name"].upper() for c in cols
                 if c["name"].upper() not in scd2_meta
                 and c["name"].lower() not in _platform_audit]

    # Join only on current rows — historical rows must never be touched by the MERGE
    cols_by_name = {c["name"].upper(): c for c in cols}
    pk_join_with_current = (
        " AND ".join(
            f"T.`{pk}` = {_target_cast_expr(pk, cols_by_name.get(pk, {}).get('type'))}"
            for pk in merge_key_list
        )
        + f" AND T.`{is_current_col}` = TRUE"
    )
    pk_join = " AND ".join(
        f"T.`{pk}` = {_target_cast_expr(pk, cols_by_name.get(pk, {}).get('type'))}"
        for pk in merge_key_list
    )

    src_col_list    = ", ".join(_target_cast_expr(c, cols_by_name.get(c, {}).get("type")) for c in data_cols)
    tgt_col_list    = ", ".join(f"`{c}`"   for c in data_cols)
    insert_val_list = ", ".join(_target_cast_expr(c, cols_by_name.get(c, {}).get("type")) for c in data_cols)

    data_hash_s = f"TO_JSON_STRING((SELECT AS STRUCT {', '.join(_target_cast_expr(c, cols_by_name.get(c, {}).get('type')) for c in data_cols)}))"
    data_hash_t = f"TO_JSON_STRING((SELECT AS STRUCT {', '.join(f'T.`{c}`' for c in data_cols)}))"

    # ------------------------------------------------------------------
    # Step A — MERGE handles three cases in one statement
    # ------------------------------------------------------------------
    merge_sql = f"""
MERGE {tgt} T
USING {src} S
ON ({pk_join_with_current})
WHEN MATCHED AND {data_hash_s} != {data_hash_t} THEN
  UPDATE SET
    `{eff_to_col}`     = CURRENT_DATETIME(),
    `{is_current_col}` = FALSE,
    `{is_active_col}`  = FALSE
WHEN NOT MATCHED BY TARGET THEN
  INSERT ({tgt_col_list}, `{eff_from_col}`, `{eff_to_col}`, `{is_current_col}`, `{is_active_col}`, `_sync_date`, `_sync_user`)
  VALUES ({insert_val_list}, CURRENT_DATETIME(), NULL, TRUE, TRUE, CURRENT_TIMESTAMP(), SESSION_USER())
WHEN NOT MATCHED BY SOURCE AND T.`{is_current_col}` = TRUE THEN
  UPDATE SET
    `{eff_to_col}`     = CURRENT_DATETIME(),
    `{is_current_col}` = TRUE,
    `{is_active_col}`  = FALSE
""".strip()

    # ------------------------------------------------------------------
    # Step B — insert new current version for changed records only
    # ------------------------------------------------------------------
    # Net-new records are already inserted by the MERGE above.
    # We only need rows from staging whose previous version was just expired
    # (is_current=FALSE, is_active=FALSE means it was changed, not deleted).
    insert_sql = f"""
INSERT INTO {tgt} ({tgt_col_list}, `{eff_from_col}`, `{eff_to_col}`, `{is_current_col}`, `{is_active_col}`, `_sync_date`, `_sync_user`)
SELECT
  {src_col_list},
  CURRENT_DATETIME()  AS `{eff_from_col}`,
  NULL                AS `{eff_to_col}`,
  TRUE                AS `{is_current_col}`,
  TRUE                AS `{is_active_col}`,
  CURRENT_TIMESTAMP() AS `_sync_date`,
  SESSION_USER()      AS `_sync_user`
FROM {src} S
WHERE EXISTS (
  SELECT 1 FROM {tgt} T
  WHERE {pk_join}
    AND T.`{is_current_col}` = FALSE
    AND T.`{is_active_col}`  = FALSE
)
""".strip()

    return merge_sql, insert_sql


def big_query_scd2_merge_function(
    bq_prj_name: str,
    svc_acct: str,
    table_nm: str,
    staging_table_nm: str,
    merge_key: str,
    table_schema: str,
    eff_from_col: str,
    eff_to_col: str,
    is_current_col: str,
    is_active_col: str,
) -> None:
    """
    Execute the two-step SCD2 merge.

    Step A (MERGE): expires changed rows, inserts net-new records, soft-deletes
        rows absent from source — all in one BigQuery MERGE statement.
    Step B (INSERT): inserts the new current version for records changed in Step A.

    Soft-delete detection requires FULL_LOAD extracts where the staging table
    contains the complete current source state. For INCREMENTAL extracts,
    rows absent from staging are simply not updated — they are not treated as
    deleted. A separate periodic reconciliation job is needed for that case.
    """
    _log_info("big_query_scd2_merge_function: starting SCD2 merge target=%s staging=%s", table_nm, staging_table_nm)
    client = _bq_client(svc_acct)
    merge_sql, insert_sql = get_scd2_merge_queries(
        bq_prj_name, table_nm, staging_table_nm, merge_key, table_schema,
        eff_from_col, eff_to_col, is_current_col, is_active_col,
    )

    _log_info("big_query_scd2_merge_function: step_a_merge preview=%s", merge_sql[:240])
    _run_query(client, merge_sql)
    _log_info("big_query_scd2_merge_function: step_a_merge complete")

    _log_info("big_query_scd2_merge_function: step_b_insert preview=%s", insert_sql[:240])
    _run_query(client, insert_sql)
    _log_info("big_query_scd2_merge_function: step_b_insert complete")

    _log_info("big_query_scd2_merge_function: merge complete %s.%s -> %s.%s", bq_prj_name, staging_table_nm, bq_prj_name, table_nm)


# ---------------------------------------------------------------------------
# Run audit logging (PostgreSQL batch_run_log)
# ---------------------------------------------------------------------------

def log_run_to_postgres(
    pg_conn_str: str,
    table_config_id: str,
    dag_id: str,
    task_id: str,
    dag_run_id: str,
    status: str,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
    rows_extracted: int | None = None,
    rows_upserted: int | None = None,
    bytes_loaded: int | None = None,
    watermark_used: str | None = None,
    error_message: str | None = None,
) -> None:
    """
    Insert a row into batch_run_log in the control-plane PostgreSQL database.

    Args:
        pg_conn_str:      PostgreSQL DSN, e.g.
                          "postgresql://user:pass@host:5432/dbname".
        table_config_id:  UUID of the batch_table_config row being processed.
        dag_id, task_id, dag_run_id:  Airflow identifiers.
        status:           'success' | 'failed' | 'skipped'.
        start_time / end_time:  Task start/end as UTC datetimes.
        rows_extracted:   Row count from the Dataflow staging write.
        rows_upserted:    Row count from the BQ MERGE.
        watermark_used:   Watermark string passed to the Dataflow query.
        error_message:    Exception message if status == 'failed'.
    """

    duration_seconds: int | None = None
    if start_time and end_time:
        duration_seconds = int((end_time - start_time).total_seconds())

    now = datetime.now(tz=timezone.utc)
    run_log_id = str(uuid.uuid4())

    sql = """
        INSERT INTO batch_run_log (
            run_log_id, table_config_id, dag_id, task_id, dag_run_id,
            start_time, end_time, duration_seconds, status,
            rows_extracted, rows_upserted, bytes_loaded, watermark_used, error_message,
            created_at
        ) VALUES (
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s
        )
    """
    values = (
        run_log_id, table_config_id, dag_id, task_id, dag_run_id,
        start_time, end_time, duration_seconds, status,
        rows_extracted, rows_upserted, bytes_loaded, watermark_used, error_message,
        now,
    )

    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(sql, values)
        _log_info("log_run_to_postgres: recorded run_log_id=%s status=%s dag_id=%s task_id=%s", run_log_id, status, dag_id, task_id)
    finally:
        conn.close()


def _resolve_pg_conn_str(env_var_name: str) -> str:
    """Resolve the control-plane DSN from Airflow Variable or env var."""
    if Variable is not None:
        try:
            return Variable.get(env_var_name, default_var=os.environ.get(env_var_name, ""))
        except Exception as exc:
            _log_warning("_resolve_pg_conn_str: Variable.get(%r) failed (%s)", env_var_name, exc)
    return os.environ.get(env_var_name, "")


def _extract_task_metrics_from_xcom(context: dict[str, Any]) -> tuple[int | None, int | None]:
    """Best-effort extraction of rows/bytes from the current task's XCom result."""
    ti = context.get("ti")
    if ti is None:
        return None, None

    try:
        result = ti.xcom_pull(task_ids=ti.task_id)
    except Exception as exc:
        _log_warning("_extract_task_metrics_from_xcom: xcom_pull failed for %s (%s)", ti.task_id, exc)
        return None, None

    if isinstance(result, dict):
        rows = result.get("rows_extracted")
        bytes_loaded = (
            result.get("bytes_loaded")
            if result.get("bytes_loaded") is not None
            else result.get("bytes_written")
        )
        return (
            int(rows) if rows is not None else None,
            int(bytes_loaded) if bytes_loaded is not None else None,
        )

    if isinstance(result, int):
        # Only treat plain ints as bytes for the size_check task.
        if str(getattr(ti, "task_id", "")).endswith("_size_check"):
            return None, int(result)
        return int(result), None

    return None, None


def _recent_size_observations(
    cur: psycopg2.extensions.cursor,
    table_config_id: str,
    history_window: int,
) -> list[int]:
    """Fetch the most recent routing-relevant size observations from batch_run_log."""
    cur.execute(
        """
        SELECT bytes_loaded
        FROM batch_run_log
        WHERE table_config_id = %s
          AND bytes_loaded IS NOT NULL
          AND (
                task_id LIKE %s
                OR (dag_id = 'small_extractor_cf' AND task_id = 'extract')
              )
        ORDER BY created_at DESC
        LIMIT %s
        """,
        (table_config_id, "%_size_check", history_window),
    )
    return [int(row[0]) for row in cur.fetchall() if row and row[0] is not None]


def _maybe_flip_expected_size(
    cur: psycopg2.extensions.cursor,
    table_config_id: str,
    observed_bytes: int,
    threshold: int,
    history_window: int,
    current_size: str,
    safety_factor: float,
    auto_downgrade_enabled: bool = True,
) -> str:
    """
    Decide whether expected_data_size should flip based on recent observations.

    Rules:
    - large -> small requires at least history_window recent observations,
      all below threshold * safety_factor
    - small -> large requires at least history_window recent observations,
      all above threshold
    """
    if history_window < 1:
        history_window = 1

    observations = [observed_bytes] + _recent_size_observations(
        cur, table_config_id, max(history_window - 1, 0)
    )

    if len(observations) < history_window:
        _log_info(
            "_maybe_flip_expected_size: insufficient history table_config_id=%s current=%s observations=%s/%s",
            table_config_id,
            current_size,
            len(observations),
            history_window,
        )
        return current_size

    downgrade_threshold = int(threshold * safety_factor)

    if current_size == "large" and not auto_downgrade_enabled:
        _log_info(
            "_maybe_flip_expected_size: auto-downgrade disabled table_config_id=%s observations=%s below %s B",
            table_config_id,
            len(observations),
            f"{downgrade_threshold:,}",
        )
        return current_size

    if current_size == "large" and all(v < downgrade_threshold for v in observations):
        cur.execute(
            """
            UPDATE batch_table_config
            SET expected_data_size = 'small', updated_at = NOW()
            WHERE table_config_id = %s
            """,
            (table_config_id,),
        )
        _log_info(
            "_maybe_flip_expected_size: flipped table_config_id=%s large->small using %s observations below %s B",
            table_config_id,
            len(observations),
            f"{downgrade_threshold:,}",
        )
        return "small"

    if current_size == "small" and all(v > threshold for v in observations):
        cur.execute(
            """
            UPDATE batch_table_config
            SET expected_data_size = 'large', updated_at = NOW()
            WHERE table_config_id = %s
            """,
            (table_config_id,),
        )
        _log_info(
            "_maybe_flip_expected_size: flipped table_config_id=%s small->large using %s observations above %s B",
            table_config_id,
            len(observations),
            f"{threshold:,}",
        )
        return "large"

    _log_info(
        "_maybe_flip_expected_size: retained table_config_id=%s current=%s observations=%s threshold=%s safety_factor=%.2f",
        table_config_id,
        current_size,
        observations,
        f"{threshold:,}",
        safety_factor,
    )
    return current_size


def _log_task_status_callback(context: dict[str, Any], status: str) -> None:
    """
    Best-effort Airflow callback that mirrors task outcome into batch_run_log.

    This keeps per-task execution history available even when Composer log
    retrieval from Cloud Logging is incomplete.
    """
    task = context.get("task")
    ti = context.get("ti")

    if task is None or ti is None:
        _log_warning("_log_task_status_callback: missing task instance context for status=%s", status)
        return

    params = getattr(task, "params", {}) or {}
    table_config_id = params.get("table_config_id")
    if not table_config_id:
        _log_warning("_log_task_status_callback: task %s has no table_config_id param; skipping audit log", ti.task_id)
        return

    pg_conn_str_env_var = params.get("pg_conn_str_env_var", "CONTROL_PLANE_PG_URL")
    pg_conn_str = _resolve_pg_conn_str(pg_conn_str_env_var)
    if not pg_conn_str:
        _log_warning(
            "_log_task_status_callback: control-plane DSN unavailable for task %s via %r; skipping audit log",
            ti.task_id,
            pg_conn_str_env_var,
        )
        return

    exc = context.get("exception")
    error_message = None if exc is None else str(exc)
    rows_extracted, bytes_loaded = _extract_task_metrics_from_xcom(context)

    try:
        log_run_to_postgres(
            pg_conn_str=pg_conn_str,
            table_config_id=str(table_config_id),
            dag_id=ti.dag_id,
            task_id=ti.task_id,
            dag_run_id=ti.run_id,
            status=status,
            start_time=ti.start_date,
            end_time=ti.end_date or datetime.now(tz=timezone.utc),
            rows_extracted=rows_extracted,
            bytes_loaded=bytes_loaded,
            error_message=error_message,
        )
    except Exception as callback_exc:
        _log_error(
            "_log_task_status_callback: failed to write audit row for %s.%s status=%s (%s)",
            ti.dag_id,
            ti.task_id,
            status,
            callback_exc,
        )


def log_task_success_to_postgres(context: dict[str, Any]) -> None:
    """Airflow success callback wrapper for batch_run_log audit rows."""
    _log_task_status_callback(context, "success")


def log_task_failure_to_postgres(context: dict[str, Any]) -> None:
    """Airflow failure callback wrapper for batch_run_log audit rows."""
    _log_task_status_callback(context, "failed")


def log_task_skipped_to_postgres(context: dict[str, Any]) -> None:
    """Airflow skipped callback wrapper for batch_run_log audit rows."""
    _log_task_status_callback(context, "skipped")


# ---------------------------------------------------------------------------
# DQ run logging (PostgreSQL dq_run_log)
# ---------------------------------------------------------------------------

def log_dq_run_to_postgres(
    pg_conn_str: str,
    table_config_id: str,
    dag_run_id: str,
    mapping_id: str,
    rows_checked: int | None = None,
    rows_failed: int | None = None,
    pass_rate_pct: float | None = None,
    status: str = "passed",
    execution_ms: int | None = None,
    rule_results: list[dict[str, Any]] | None = None,
) -> str:
    """
    Insert one per-rule DQ record into dq_run_log.

    One row per (rule_mapping × table_config × dag_run).

    Args:
        pg_conn_str:      PostgreSQL DSN.
        table_config_id:  UUID of the batch_table_config row being validated.
        dag_run_id:       Airflow dag_run_id.
        mapping_id:       UUID of the dq_rule_mapping row (stored in rule_id column).
        rows_checked:     Total BQ rows inspected by this rule.
        rows_failed:      Rows that violated this rule.
        pass_rate_pct:    Pass rate for this rule (0–100).
        status:           'passed' | 'warning' | 'failed'.
        execution_ms:     Wall-clock time for this rule execution in milliseconds.
        rule_results:     Failure sample — {failure_sample: [row_id, ...]}.

    Returns:
        The newly inserted dq_run_id (UUID string).
    """
    dq_run_id = str(uuid.uuid4())
    now = datetime.now(tz=timezone.utc)

    sql = """
        INSERT INTO dq_run_log (
            dq_run_id, table_config_id, dag_run_id, rule_id,
            rows_checked, rows_failed, pass_rate_pct,
            status, execution_ms, rule_results, executed_at
        ) VALUES (
            %s, %s, %s, %s,
            %s, %s, %s,
            %s, %s, %s::jsonb, %s
        )
    """
    values = (
        dq_run_id, table_config_id, dag_run_id, mapping_id,
        rows_checked, rows_failed, pass_rate_pct,
        status, execution_ms,
        json.dumps(rule_results or []),
        now,
    )

    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(sql, values)
        _log_info("log_dq_run_to_postgres: recorded dq_run_id=%s mapping_id=%s status=%s", dq_run_id, mapping_id, status)
    finally:
        conn.close()

    return dq_run_id


def run_dq_checks_for_table(
    table_config_id: str,
    dag_run_id: str,
    pg_conn_str: str,
) -> None:
    """
    Execute all enabled DQ rules for a batch table.

    DQ rule violations (FAILURE/ERROR status) are logged to dq_run_log and
    then raised here so Airflow marks the task and DAG run failed. Later, the
    alerting path can decide which failures to downgrade.
    """
    checked_dq_handler_paths = _ensure_dq_handlers_import_path()
    try:
        from dq_handlers.batch_handler import BatchDQHandler
    except ImportError as exc:
        raise RuntimeError(
            "run_dq_checks_for_table: BatchDQHandler not importable "
            "(ensure dq_handlers/ is uploaded next to dag_util.py in the Composer DAGs bucket). "
            f"Original import error: {exc!r}. "
            f"Checked batch_handler.py paths: {checked_dq_handler_paths}"
        ) from exc

    _log_info(
        "run_dq_checks_for_table: starting DQ for table_config_id=%s dag_run_id=%s",
        table_config_id, dag_run_id,
    )

    # BatchDQHandler writes one dq_run_log row per rule internally.
    # Infrastructure errors raise from the handler; rule failures are checked
    # below so the Airflow task fails in this fail-fast mode.
    handler = BatchDQHandler(pg_conn_str=pg_conn_str)
    results = handler.run(table_config_id=table_config_id, dag_run_id=dag_run_id)

    if not results:
        _log_info(
            "run_dq_checks_for_table: no DQ rules configured for table_config_id=%s",
            table_config_id,
        )
        return

    failed_results = [
        result
        for result in results
        if str(result.get("status") or "").upper() not in {"SUCCESS", "PASSED", "PASS"}
    ]
    if failed_results:
        failed_labels = ", ".join(
            f"{result.get('rule_name') or result.get('mapping_id')}={result.get('status')}"
            for result in failed_results
        )
        raise RuntimeError(
            "run_dq_checks_for_table: one or more DQ rules failed for "
            f"table_config_id={table_config_id}: {failed_labels}"
        )

    _log_info(
        "run_dq_checks_for_table: completed %d DQ rule(s) for table_config_id=%s",
        len(results), table_config_id,
    )


# ---------------------------------------------------------------------------
# Dataflow resource metrics (Monitoring API → batch_run_resource_log)
# ---------------------------------------------------------------------------

# GCP Dataflow pricing constants (update when GCP pricing changes)
_DATAFLOW_VCPU_PRICE_PER_HOUR   = 0.056       # $/vCPU-hour
_DATAFLOW_MEM_PRICE_PER_GB_HOUR = 0.003750    # $/GB-hour
_DATAFLOW_SHUFFLE_PRICE_PER_GB  = 0.011       # $/GB shuffled


def _fetch_dataflow_metrics(
    project_id: str, location: str, job_id: str, svc_acct: str
) -> dict[str, Any]:
    """
    Call the Dataflow Monitoring API for a completed job and return:
        cpu_hours, memory_gb_hours, shuffle_bytes, pd_hours

    Unit conversions:
        TotalVcpuTime          vCPU-seconds  → vCPU-hours   (÷ 3600)
        TotalMemoryUsage       GB-ms         → GB-hours      (÷ 3_600_000)
        TotalShuffleDataProcessed  bytes     → bytes         (no conversion)
        TotalPdUsage           GB-ms         → GB-hours      (÷ 3_600_000)
    """
    import google.auth.transport.requests as _google_req
    from google.auth import impersonated_credentials as _impersonated

    base_creds, _ = google.auth.default()
    if svc_acct:
        creds = _impersonated.Credentials(
            source_credentials=base_creds,
            target_principal=svc_acct,
            target_scopes=["https://www.googleapis.com/auth/cloud-platform"],
        )
    else:
        creds = base_creds

    auth_req = _google_req.Request()
    creds.refresh(auth_req)

    url = (
        f"https://dataflow.googleapis.com/v1b3/projects/{project_id}"
        f"/locations/{location}/jobs/{job_id}/metrics"
    )
    _log_info(
        "_fetch_dataflow_metrics: requesting metrics project_id=%s location=%s job_id=%s impersonated=%s",
        project_id,
        location,
        job_id,
        bool(svc_acct),
    )
    resp = requests.get(
        url,
        headers={"Authorization": f"Bearer {creds.token}"},
        timeout=30,
    )
    _log_info("_fetch_dataflow_metrics: response status_code=%s job_id=%s", resp.status_code, job_id)
    if resp.status_code == 403:
        raise RuntimeError(
            "_fetch_dataflow_metrics: Dataflow metrics request was forbidden (403). "
            f"Grant roles/dataflow.viewer to {svc_acct or 'the Airflow runtime service account'} "
            f"on project {project_id}; dataflow.worker does not include dataflow.metrics.get."
        )
    if resp.status_code == 404:
        raise RuntimeError(f"_fetch_dataflow_metrics: Dataflow job {job_id} not found (404)")
    resp.raise_for_status()

    raw_metrics: list[dict] = resp.json().get("metrics", [])
    # Build name → latest scalar value dict
    by_name: dict[str, float] = {}
    for m in raw_metrics:
        name = m.get("name", {}).get("name", "")
        scalar = m.get("scalar")
        if name and scalar is not None:
            by_name[name] = float(scalar)

    return {
        "cpu_hours":        by_name.get("TotalVcpuTime", 0.0) / 3600,
        "memory_gb_hours":  by_name.get("TotalMemoryUsage", 0.0) / 3_600_000,
        "shuffle_bytes":    int(by_name.get("TotalShuffleDataProcessed", 0)),
        "pd_hours":         by_name.get("TotalPdUsage", 0.0) / 3_600_000,
    }


def log_resource_usage_to_postgres(
    pg_conn_str: str,
    table_config_id: str,
    job_id: str,
    dag_run_id: str,
    dataflow_region: str,
    gcp_project_id: str,
    svc_acct: str,
    extract_task_id: str,
    machine_type: str = "",
    num_workers: int | None = None,
    **context: Any,
) -> None:
    """
    Post-run DAG task: fetch Dataflow resource metrics and write one row to
    batch_run_resource_log.

    Pulls the Dataflow job ID from the extract task's XCom result. Any
    operational error raises so Airflow marks the task and DAG run failed.

    Args:
        pg_conn_str:      Control-plane PostgreSQL DSN.
        table_config_id:  UUID of the batch_table_config being processed.
        job_id:           UUID of the parent batch_job (FK: pipeline_id).
        dag_run_id:       Airflow run_id — used to match the batch_run_log row.
        dataflow_region:  GCP region where the Dataflow job ran.
        gcp_project_id:   GCP project ID.
        svc_acct:         Service account email used for Dataflow API auth.
        extract_task_id:  task_id of the DataflowStartFlexTemplateOperator task
                          whose XCom holds the Dataflow job response.
        machine_type:     Worker machine type (recorded for cost context).
        num_workers:      Initial worker count (recorded for cost context).
    """
    _log_resource_usage_inner(
        pg_conn_str=pg_conn_str,
        table_config_id=table_config_id,
        job_id=job_id,
        dag_run_id=dag_run_id,
        dataflow_region=dataflow_region,
        gcp_project_id=gcp_project_id,
        svc_acct=svc_acct,
        extract_task_id=extract_task_id,
        machine_type=machine_type,
        num_workers=num_workers,
        context=context,
    )


def log_small_extract_resource_usage_to_postgres(
    pg_conn_str: str,
    table_config_id: str,
    job_id: str,
    dag_run_id: str,
    extract_task_id: str,
    machine_type: str = "cloud_function",
    **context: Any,
) -> None:
    """
    Post-run DAG task for the small-table Cloud Function path.

    There is no Dataflow job to query, but we still write
    batch_run_resource_log so downstream reporting and routing history have a
    per-run volume record for small-mode runs.
    """
    ti = context.get("ti")
    rows_extracted: int | None = None
    bytes_loaded: int | None = None
    if ti is not None:
        try:
            result = ti.xcom_pull(task_ids=extract_task_id)
            if isinstance(result, dict):
                rows = result.get("rows_extracted")
                loaded = result.get("bytes_loaded")
                if loaded is None:
                    loaded = result.get("bytes_written")
                rows_extracted = int(rows) if rows is not None else None
                bytes_loaded = int(loaded) if loaded is not None else None
        except Exception as exc:
            _log_warning(
                "log_small_extract_resource_usage_to_postgres: xcom_pull(%r) failed: %s",
                extract_task_id,
                exc,
            )

    now = datetime.now(tz=timezone.utc)
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT run_log_id::text, start_time, end_time, duration_seconds,
                           rows_extracted, bytes_loaded
                    FROM   batch_run_log
                    WHERE  table_config_id = %s::uuid
                      AND  dag_run_id      = %s
                      AND  task_id         = %s
                    ORDER  BY created_at DESC
                    LIMIT  1
                    """,
                    (table_config_id, dag_run_id, extract_task_id),
                )
                row = cur.fetchone()
                run_log_id_ref: str | None = row[0] if row else None
                started_at = row[1] if row and row[1] else now
                ended_at = row[2] if row and row[2] else now
                duration_seconds = row[3] if row else None
                if rows_extracted is None and row and row[4] is not None:
                    rows_extracted = int(row[4])
                if bytes_loaded is None and row and row[5] is not None:
                    bytes_loaded = int(row[5])

                resource_log_id = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO batch_run_resource_log (
                        resource_log_id, pipeline_id, run_log_id, dataflow_job_id,
                        machine_type, num_workers, rows_extracted, bytes_loaded,
                        cpu_hours, memory_gb_hours, shuffle_bytes, pd_hours,
                        estimated_cost_usd,
                        started_at, ended_at, duration_seconds
                    ) VALUES (
                        %s, %s::uuid, %s::uuid, NULL,
                        %s, NULL, %s, %s,
                        NULL, NULL, NULL, NULL,
                        0,
                        %s, %s, %s
                    )
                    """,
                    (
                        resource_log_id,
                        job_id,
                        run_log_id_ref,
                        machine_type or "cloud_function",
                        rows_extracted,
                        bytes_loaded,
                        started_at,
                        ended_at,
                        duration_seconds,
                    ),
                )
        _log_info(
            "log_small_extract_resource_usage_to_postgres: wrote resource_log_id=%s rows=%s bytes=%s",
            resource_log_id,
            rows_extracted,
            bytes_loaded,
        )
    finally:
        conn.close()


def _log_resource_usage_inner(
    pg_conn_str: str,
    table_config_id: str,
    job_id: str,
    dag_run_id: str,
    dataflow_region: str,
    gcp_project_id: str,
    svc_acct: str,
    extract_task_id: str,
    machine_type: str,
    num_workers: int | None,
    context: dict[str, Any],
) -> None:
    # ── 1. Pull Dataflow job ID from extract task XCom ──────────────────────
    ti = context.get("ti")
    dataflow_job_id: str | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None

    if ti is not None:
        try:
            result = ti.xcom_pull(task_ids=extract_task_id)
            if isinstance(result, dict):
                # DataflowStartFlexTemplateOperator may return the job dict
                # directly or nested under "job".
                job_dict = result.get("job") or result
                dataflow_job_id = (
                    job_dict.get("id")
                    or job_dict.get("dataflow_job_id")
                    or job_dict.get("jobId")
                )
                # Best-effort: parse Dataflow timestamps if present
                for key in ("createTime", "create_time"):
                    if key in job_dict:
                        try:
                            from datetime import timezone as _tz
                            started_at = datetime.fromisoformat(
                                job_dict[key].replace("Z", "+00:00")
                            )
                        except Exception:
                            pass
                        break
                for key in ("currentStateTime", "current_state_time"):
                    if key in job_dict:
                        try:
                            ended_at = datetime.fromisoformat(
                                job_dict[key].replace("Z", "+00:00")
                            )
                        except Exception:
                            pass
                        break
        except Exception as exc:
            _log_error("_log_resource_usage_inner: xcom_pull(%r) failed: %s", extract_task_id, exc)
            raise RuntimeError(
                f"_log_resource_usage_inner failed to read XCom for extract_task_id={extract_task_id}: {exc}"
            ) from exc
    else:
        raise RuntimeError("_log_resource_usage_inner: missing task instance context")

    if not dataflow_job_id:
        raise RuntimeError(
            "_log_resource_usage_inner: no Dataflow job ID in XCom for "
            f"extract_task_id={extract_task_id!r} dag_run_id={dag_run_id}"
        )

    now = datetime.now(tz=timezone.utc)
    started_at = started_at or now
    ended_at   = ended_at   or now
    duration_seconds = max(0, int((ended_at - started_at).total_seconds())) or None

    # ── 2. Fetch metrics from the Dataflow Monitoring API ───────────────────
    metrics = _fetch_dataflow_metrics(gcp_project_id, dataflow_region, dataflow_job_id, svc_acct)

    cpu_hours       = metrics.get("cpu_hours")
    memory_gb_hours = metrics.get("memory_gb_hours")
    shuffle_bytes   = metrics.get("shuffle_bytes")
    pd_hours        = metrics.get("pd_hours")

    # ── 3. Compute estimated cost ────────────────────────────────────────────
    estimated_cost_usd: float | None = None
    if cpu_hours is not None and memory_gb_hours is not None and shuffle_bytes is not None:
        estimated_cost_usd = (
            cpu_hours        * _DATAFLOW_VCPU_PRICE_PER_HOUR
            + memory_gb_hours  * _DATAFLOW_MEM_PRICE_PER_GB_HOUR
            + (shuffle_bytes / 1e9) * _DATAFLOW_SHUFFLE_PRICE_PER_GB
        )

    # ── 4. Resolve run_log_id via latest matching batch_run_log row ──────────
    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT run_log_id::text
                    FROM   batch_run_log
                    WHERE  table_config_id = %s::uuid
                      AND  dag_run_id      = %s
                    ORDER  BY created_at DESC
                    LIMIT  1
                    """,
                    (table_config_id, dag_run_id),
                )
                row = cur.fetchone()
                run_log_id_ref: str | None = row[0] if row else None

                resource_log_id = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO batch_run_resource_log (
                        resource_log_id, pipeline_id, run_log_id, dataflow_job_id,
                        machine_type, num_workers,
                        cpu_hours, memory_gb_hours, shuffle_bytes, pd_hours,
                        estimated_cost_usd,
                        started_at, ended_at, duration_seconds
                    ) VALUES (
                        %s, %s::uuid, %s::uuid, %s,
                        %s, %s,
                        %s, %s, %s, %s,
                        %s,
                        %s, %s, %s
                    )
                    """,
                    (
                        resource_log_id, job_id, run_log_id_ref, dataflow_job_id,
                        machine_type or None, num_workers,
                        cpu_hours, memory_gb_hours, shuffle_bytes, pd_hours,
                        estimated_cost_usd,
                        started_at, ended_at, duration_seconds,
                    ),
                )
        _log_info(
            "_log_resource_usage_inner: wrote resource_log_id=%s dataflow_job_id=%s "
            "cpu_hours=%s cost_usd=%s",
            resource_log_id, dataflow_job_id,
            f"{cpu_hours:.4f}" if cpu_hours is not None else "N/A",
            f"{estimated_cost_usd:.6f}" if estimated_cost_usd is not None else "N/A",
        )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Small-table CF routing
# ---------------------------------------------------------------------------

def call_small_extractor_cf(
    cf_url: str,
    table_config_id: str,
    pg_conn_str: str,
    history_window: int = 4,
    timeout_seconds: int = 600,
    load_mode_override: str | None = None,
) -> dict[str, int]:
    """
    Invoke the small-table extractor Cloud Function for one table.

    Args:
        cf_url:           HTTPS URL of the deployed extract_small_table CF.
        table_config_id:  UUID from batch_table_config.
        pg_conn_str:      PostgreSQL DSN passed to the CF so it can fetch its
                          own config and write the run audit log.
        timeout_seconds:  HTTP request timeout (default 600 s / 10 min).
        load_mode_override:
                          Optional one-time override for on-demand DAGs:
                          "full" or "incremental".

    Returns:
        Dict with rows_extracted and bytes_loaded on success.

    Raises:
        AirflowSkipException when the CF auto-upgraded the table to the
        Dataflow path (route_to_dataflow=True).  All downstream tasks will be
        skipped for this DAG run; the table will use Dataflow after the next
        DAG generation run.
    """
    requested_url = (cf_url or "").strip()
    gateway_url = requested_url or _gateway_route_url(pg_conn_str, "/extraction/run")
    headers = None
    if requested_url and not requested_url.rstrip("/").endswith("/extraction/run"):
        try:
            import google.auth.transport.requests
            import google.oauth2.id_token

            auth_request = google.auth.transport.requests.Request()
            token = google.oauth2.id_token.fetch_id_token(auth_request, requested_url)
            headers = {"Authorization": f"Bearer {token}"}
        except Exception as exc:
            raise RuntimeError(
                f"Unable to obtain identity token for regional extractor {requested_url!r}"
            ) from exc
    _log_info(
        "call_small_extractor_cf: POST gateway_url=%s table_config_id=%s history_window=%s timeout_seconds=%s load_mode_override=%s",
        _redact_url_for_log(gateway_url),
        table_config_id,
        history_window,
        timeout_seconds,
        load_mode_override,
    )

    resp = requests.post(
        gateway_url,
        json={
            "table_config_id": table_config_id,
            "pg_conn_str": pg_conn_str,
            "history_window": history_window,
            "load_mode": load_mode_override,
        },
        headers=headers,
        timeout=timeout_seconds,
    )
    _log_info(
        "call_small_extractor_cf: response status_code=%s table_config_id=%s",
        resp.status_code,
        table_config_id,
    )
    resp.raise_for_status()
    data: dict = resp.json()

    if data.get("status") == "error":
        _log_error(
            "call_small_extractor_cf: CF returned error table_config_id=%s message=%s",
            table_config_id,
            data.get("message"),
        )
        raise RuntimeError(f"small_extractor CF error: {data.get('message')}")

    if data.get("route_to_dataflow"):
        _log_warning(
            "call_small_extractor_cf: route_to_dataflow requested table_config_id=%s message=%s",
            table_config_id,
            data.get("message", ""),
        )
        raise AirflowSkipException(
            f"Table {table_config_id} auto-upgraded to Dataflow "
            f"(source exceeded threshold). Re-generate DAGs and retry. "
            f"CF message: {data.get('message', '')}"
        )

    rows = int(data.get("rows_extracted", 0))
    bytes_loaded = int(data.get("bytes_written", 0))
    _log_info(
        "call_small_extractor_cf: extracted rows=%s bytes_written=%s table_config_id=%s",
        rows,
        f"{bytes_loaded:,}",
        table_config_id,
    )
    return {"rows_extracted": rows, "bytes_loaded": bytes_loaded}


def call_workspace_extractor_cf(
    cf_url: str,
    table_config_id: str,
    pg_conn_str: str,
    connector_type: str,
    timeout_seconds: int = 600,
) -> dict[str, int]:
    """Invoke the destination-region Workspace runtime for one source object."""
    requested_url = (cf_url or "").strip()
    if not requested_url:
        raise RuntimeError(
            f"No regional Workspace extractor is configured for {connector_type!r}"
        )
    try:
        import google.auth.transport.requests
        import google.oauth2.id_token

        auth_request = google.auth.transport.requests.Request()
        token = google.oauth2.id_token.fetch_id_token(auth_request, requested_url)
    except Exception as exc:
        raise RuntimeError(
            f"Unable to obtain an identity token for {requested_url!r}"
        ) from exc

    action = "extract" if connector_type == "google_sheets" else "extract_drive_object"
    response = requests.post(
        requested_url,
        json={
            "action": action,
            "table_config_id": table_config_id,
            "pg_conn_str": pg_conn_str,
        },
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        timeout=timeout_seconds,
    )
    if response.status_code not in {200, 206}:
        raise RuntimeError(
            f"Workspace extraction failed status={response.status_code}: "
            f"{response.text[:1000]}"
        )
    payload = response.json()
    return {
        "rows_extracted": int(
            payload.get("rows_extracted")
            or payload.get("row_count")
            or payload.get("total_rows")
            or 0
        ),
        "bytes_loaded": int(
            payload.get("bytes_loaded")
            or payload.get("bytes_written")
            or payload.get("total_bytes")
            or 0
        ),
    }


def check_dataflow_extract_size(
    pg_conn_str: str,
    table_config_id: str,
    target_project: str,
    target_staging_dataset: str,
    target_staging_table: str,
    svc_acct: str,
    history_window: int = 4,
    safety_factor: float = 0.8,
    auto_downgrade_enabled: bool = True,
) -> dict[str, int | str]:
    """
    Post-Dataflow size check — auto-downgrade to CF path when appropriate.

    After a Dataflow extract completes, query the BQ staging table size and
    compare against the job-level small_table_threshold_bytes × safety_factor.
    If the loaded bytes fall below the downgrade threshold:
      - Sets expected_data_size = 'small' so the next DAG generation run
        produces a CF-based extract task for this table.
    Always updates last_extracted_bytes regardless of routing decision.

    The safety_factor (default 0.8) prevents oscillation: a table must be
    comfortably below the threshold before it is downgraded.

    Args:
        pg_conn_str:         PostgreSQL DSN for the control-plane DB.
        table_config_id:     UUID from batch_table_config.
        target_project:          GCP project that owns the BQ staging dataset.
        target_staging_dataset:  BQ dataset name for the staging table.
        target_staging_table:    BQ staging table name (without project/dataset).
        svc_acct:            Service account email to impersonate for BQ access.
        safety_factor:       Fraction of threshold below which downgrade triggers.
    """
    fqt = f"{target_project}.{target_staging_dataset}.{target_staging_table}"
    _log_info("check_dataflow_extract_size: reading size for %s table_config_id=%s", fqt, table_config_id)

    client = _bq_client(svc_acct)
    target_table_obj = client.get_table(fqt)
    num_bytes: int = target_table_obj.num_bytes or 0
    _log_info("check_dataflow_extract_size: measured num_bytes=%s table=%s", f"{num_bytes:,}", fqt)

    conn = psycopg2.connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT j.small_table_threshold_bytes,
                           tc.expected_data_size
                    FROM batch_table_config tc
                    JOIN batch_job j ON tc.job_id = j.job_id
                    WHERE tc.table_config_id = %s
                    """,
                    (table_config_id,),
                )
                row = cur.fetchone()
                if not row:
                    raise RuntimeError(
                        f"check_dataflow_extract_size: table_config_id={table_config_id!r} not found"
                    )
                threshold = int(row[0])
                current_size = str(row[1] or "large")

                # Always persist the measured size.
                cur.execute(
                    """
                    UPDATE batch_table_config
                    SET last_extracted_bytes = %s, updated_at = NOW()
                    WHERE table_config_id = %s
                    """,
                    (num_bytes, table_config_id),
                )
                new_size = _maybe_flip_expected_size(
                    cur=cur,
                    table_config_id=table_config_id,
                    observed_bytes=num_bytes,
                    threshold=threshold,
                    history_window=history_window,
                    current_size=current_size,
                    safety_factor=safety_factor,
                    auto_downgrade_enabled=auto_downgrade_enabled,
                )
    finally:
        conn.close()

    return {"bytes_loaded": num_bytes, "expected_data_size": new_size}


# ---------------------------------------------------------------------------
# Deprecated — kept for backwards compatibility with any existing DAGs
# ---------------------------------------------------------------------------

def log_load_status(bq_prj_name: str, target_dataset: str, task_id: str, svc_acct: str, **kwargs: Any) -> None:
    """
    DEPRECATED: used Airflow 1.x API (airflow.api.common.experimental.get_task_instance).
    Replaced by log_run_to_postgres() which writes to the control-plane PostgreSQL DB.
    This stub is retained so old generated DAGs do not crash on import.
    """
    _log_warning("log_load_status() is deprecated and does nothing. Use log_run_to_postgres() instead.")
