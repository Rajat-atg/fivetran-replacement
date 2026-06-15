"""
small_extractor/main.py — Cloud Function for small-table batch extraction.

Replaces the Dataflow JDBC→BQ flex template for tables where
expected_data_size = 'small' in batch_table_config.

Deployed once with the batch pipeline deployment; invoked per-table by the
Airflow DAG via an HTTP PythonOperator task (call_small_extractor_cf in
dag_util.py).

HTTP POST body (JSON)
---------------------
{
  "table_config_id": "<uuid>",
  "pg_conn_str":     "<dsn>",  # optional — falls back to CONTROL_PLANE_PG_URL env var
  "load_mode":       "full" | "incremental"  # optional on-demand override
}

Response (JSON)
---------------
{
  "status":            "success" | "error",
  "rows_extracted":    <int>,
  "bytes_written":     <int>,
  "route_to_dataflow": <bool>,  # true when source size > threshold (table auto-upgraded)
  "message":           "<str>"
}

Auto-upgrade flow
-----------------
1. Estimate source size from information_schema before extraction.
2. If estimate > small_table_threshold_bytes → mark expected_data_size='large',
   return route_to_dataflow=True (no data moved; Airflow DAG skips downstream
   tasks and re-generates on the next DAG generation run).
3. After successful load, check actual BQ staging bytes.
4. If actual bytes > threshold → mark expected_data_size='large' for next run.
   The current run has already completed successfully.
"""

from __future__ import annotations

import json
import os
import traceback
import uuid
from datetime import datetime, timezone
from typing import Any

import functions_framework
import google.auth
import pandas as pd
import psycopg2
import psycopg2.extras
import pymssql
import pymysql
from google.cloud import bigquery, secretmanager
from ssh_tunnel import SshTunnel


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_PG_CONN_STR_ENV = "CONTROL_PLANE_PG_URL"
_TIME_LIKE_BQ_TYPES = {"DATE", "TIME", "DATETIME", "TIMESTAMP"}


def _normalize_bq_type(value: str | None) -> str:
    return (value or "STRING").strip().upper() or "STRING"


def _staging_type_for_target(value: str | None) -> str:
    bq_type = _normalize_bq_type(value)
    return "STRING" if bq_type in _TIME_LIKE_BQ_TYPES else bq_type


# ---------------------------------------------------------------------------
# Source DB helpers
# ---------------------------------------------------------------------------

def _source_connect(
    db_type: str,
    jdbc_url: str,
    username: str,
    password: str,
    *,
    connection_mode: str = "direct",
    jump_host: str = "",
    jump_port: int = 22,
    jump_user: str = "",
    jump_private_key_secret_ref: str = "",
    tunnel_target_host_override: str = "",
    tunnel_target_port_override: int = 0,
    tunnel_connect_timeout_sec: int = 15,
    tunnel_keepalive_sec: int = 30,
):
    """Open a native Python connection to the source RDBMS."""
    tunnel = None
    if db_type == "mysql":
        url = jdbc_url.replace("jdbc:mysql://", "")
        host_part, db_part = url.split("/", 1)
        host, port = (host_part.split(":", 1) + ["3306"])[:2]
        db = db_part.split("?")[0]
        if connection_mode == "ssh_tunnel":
            tunnel = SshTunnel(
                jump_host=jump_host,
                jump_port=int(jump_port or 22),
                jump_user=jump_user,
                private_key_pem=_resolve_text_secret(jump_private_key_secret_ref),
                remote_host=tunnel_target_host_override or host,
                remote_port=int(tunnel_target_port_override or int(port)),
                connect_timeout_sec=int(tunnel_connect_timeout_sec or 15),
                keepalive_sec=int(tunnel_keepalive_sec or 30),
            ).__enter__()
            host = tunnel.local_host
            port = str(tunnel.local_port)
        conn = pymysql.connect(
            host=host, port=int(port), db=db,
            user=username, password=password, charset="utf8mb4",
        )
        setattr(conn, "_ssh_tunnel", tunnel)
        return conn

    if db_type == "postgres":
        url = jdbc_url.replace("jdbc:postgresql://", "")
        host_part, db_part = url.split("/", 1)
        host, port = (host_part.split(":", 1) + ["5432"])[:2]
        db = db_part.split("?")[0]
        if connection_mode == "ssh_tunnel":
            tunnel = SshTunnel(
                jump_host=jump_host,
                jump_port=int(jump_port or 22),
                jump_user=jump_user,
                private_key_pem=_resolve_text_secret(jump_private_key_secret_ref),
                remote_host=tunnel_target_host_override or host,
                remote_port=int(tunnel_target_port_override or int(port)),
                connect_timeout_sec=int(tunnel_connect_timeout_sec or 15),
                keepalive_sec=int(tunnel_keepalive_sec or 30),
            ).__enter__()
            host = tunnel.local_host
            port = str(tunnel.local_port)
        conn = psycopg2.connect(
            host=host, port=int(port), dbname=db,
            user=username, password=password,
        )
        setattr(conn, "_ssh_tunnel", tunnel)
        return conn

    if db_type == "mssql":
        # jdbc:sqlserver://host:1433;databaseName=mydb;...
        url = jdbc_url.replace("jdbc:sqlserver://", "")
        host_part, rest = (url.split(";", 1) + [""])[:2]
        host, port = (host_part.split(":", 1) + ["1433"])[:2]
        params = dict(kv.split("=", 1) for kv in rest.split(";") if "=" in kv)
        db = params.get("databaseName", "master")
        if connection_mode == "ssh_tunnel":
            tunnel = SshTunnel(
                jump_host=jump_host,
                jump_port=int(jump_port or 22),
                jump_user=jump_user,
                private_key_pem=_resolve_text_secret(jump_private_key_secret_ref),
                remote_host=tunnel_target_host_override or host,
                remote_port=int(tunnel_target_port_override or int(port)),
                connect_timeout_sec=int(tunnel_connect_timeout_sec or 15),
                keepalive_sec=int(tunnel_keepalive_sec or 30),
            ).__enter__()
            host = tunnel.local_host
            port = str(tunnel.local_port)
        conn = pymssql.connect(
            server=host, port=int(port), database=db,
            user=username, password=password,
        )
        setattr(conn, "_ssh_tunnel", tunnel)
        return conn

    raise ValueError(f"Unsupported db_type: {db_type!r}")


def _estimate_source_bytes(
    conn: Any,
    db_type: str,
    source_schema: str,
    source_table: str,
) -> int:
    """Estimate total table size in bytes from the source RDBMS catalog."""
    with conn.cursor() as cur:
        if db_type == "mysql":
            cur.execute(
                """
                SELECT COALESCE(data_length + index_length, 0)
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
                """,
                (source_schema, source_table),
            )
        elif db_type == "postgres":
            cur.execute(
                "SELECT pg_total_relation_size(%s::regclass)",
                (f"{source_schema}.{source_table}",),
            )
        elif db_type == "mssql":
            cur.execute(
                """
                SELECT COALESCE(SUM(a.total_pages) * 8192, 0)
                FROM sys.tables     t
                JOIN sys.schemas    s ON t.schema_id      = s.schema_id
                JOIN sys.partitions p ON t.object_id      = p.object_id
                JOIN sys.allocation_units a
                                     ON p.partition_id   = a.container_id
                WHERE s.name = %s AND t.name = %s
                """,
                (source_schema, source_table),
            )
        else:
            return 0

        row = cur.fetchone()
        return int(row[0]) if row and row[0] is not None else 0


def _build_select_query(
    source_schema: str,
    source_table: str,
    columns: list[dict],
    load_type: str,
    incremental_column: str | None,
    watermark: str | None,
    filter_condition: str | None = None,
    db_type: str | None = None,
) -> str:
    def _default_source_cast_expr(target_type: str | None) -> str:
        if (target_type or "").strip().upper() not in {"DATE", "TIME", "DATETIME", "TIMESTAMP"}:
            return ""
        source_db = (db_type or "").strip().lower()
        if source_db == "mysql":
            fmt = "%%Y-%%m-%%d" if target_type.upper() == "DATE" else "%%Y-%%m-%%d %%H:%%i:%%s"
            return f"DATE_FORMAT(%s,'{fmt}')"
        if source_db == "postgres":
            fmt = "YYYY-MM-DD" if target_type.upper() == "DATE" else "YYYY-MM-DD HH24:MI:SS"
            return f"TO_CHAR(%s,'{fmt}')"
        if source_db == "mssql":
            style = "23" if target_type.upper() == "DATE" else "120"
            return f"CONVERT(varchar,%s,{style})"
        return ""

    col_exprs: list[str] = []
    for col in columns:
        name = col["column_name"]
        expr = (col.get("source_cast_expr") or "").strip() or _default_source_cast_expr(col.get("target_data_type"))
        col_exprs.append(f"{expr.replace('%s', name).replace('{col}', name)} AS {name}" if expr else name)

    query = f"SELECT {', '.join(col_exprs)} FROM {source_schema}.{source_table}"
    where_clauses: list[str] = []

    if load_type == "INCREMENTAL" and incremental_column and watermark:
        where_clauses.append(f"{incremental_column} >= '{watermark}'")

    if filter_condition:
        where_clauses.append(filter_condition)

    if where_clauses:
        query += " WHERE " + " AND ".join(where_clauses)

    return query


# ---------------------------------------------------------------------------
# BigQuery helpers
# ---------------------------------------------------------------------------

def _bq_client() -> bigquery.Client:
    creds, _ = google.auth.default()
    return bigquery.Client(credentials=creds)


def _get_current_watermark(
    bq: bigquery.Client,
    target_project: str,
    target_dataset: str,
    target_table: str,
    aggr_clause: str,
    default_val: str,
) -> str:
    sql = f"SELECT {aggr_clause} AS wm FROM `{target_project}.{target_dataset}.{target_table}`"
    try:
        for row in bq.query(sql).result():
            if row.wm:
                return str(row.wm)
    except Exception as exc:
        print(f"Watermark query failed ({exc}); using default {default_val!r}")
    return default_val


# ---------------------------------------------------------------------------
# Control-plane helpers
# ---------------------------------------------------------------------------

def _pg_connect(pg_conn_str: str):
    return psycopg2.connect(pg_conn_str)


def _resolve_credentials(secret_ref: str) -> tuple[str, str]:
    """Resolve username + password from Secret Manager."""
    if not secret_ref:
        return "", ""
    sm = secretmanager.SecretManagerServiceClient()
    resp = sm.access_secret_version(name=secret_ref)
    raw = resp.payload.data.decode("UTF-8").strip()
    try:
        d = json.loads(raw)
        return d.get("username", ""), d.get("password", "")
    except json.JSONDecodeError:
        parts = raw.split(":", 1)
        return parts[0], parts[1] if len(parts) > 1 else ""


def _resolve_text_secret(secret_ref: str) -> str:
    if not secret_ref:
        return ""
    sm = secretmanager.SecretManagerServiceClient()
    resp = sm.access_secret_version(name=secret_ref)
    return resp.payload.data.decode("UTF-8")


def _fetch_config(pg_conn_str: str, table_config_id: str) -> tuple[dict, list[dict]]:
    """Return (table_cfg dict, columns list) from the control-plane DB."""
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    tc.table_config_id,
                    tc.source_schema,
                    tc.source_table,
                    tc.source_query_override,
                    COALESCE(NULLIF(btrim(tc.target_project), ''), bd.target_project) AS target_project,
                    COALESCE(NULLIF(btrim(tc.target_dataset), ''), bd.target_dataset) AS target_dataset,
                    tc.target_table,
                    COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work') AS target_staging_dataset,
                    COALESCE(
                        NULLIF(btrim(tc.target_staging_table), ''),
                        COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work') || '_' || tc.target_table || '_stg'
                    )                        AS target_staging_table,
                    tc.load_type,
                    tc.incremental_column,
                    tc.incremental_bq_aggr,
                    tc.incremental_default,
                    tc.filter_condition,
                    tc.expected_data_size,
                    j.small_table_threshold_bytes,
                    j.service_account,
                    c.db_type,
                    c.jdbc_url,
                    c.secret_ref,
                    c.connection_mode,
                    c.jump_bastion_id::text,
                    COALESCE(c.jump_host, jh.host) AS jump_host,
                    COALESCE(c.jump_port, jh.port) AS jump_port,
                    COALESCE(c.jump_user, jh.username) AS jump_user,
                    COALESCE(c.jump_private_key_secret_ref, jh.private_key_secret_ref) AS jump_private_key_secret_ref,
                    c.tunnel_target_host_override,
                    c.tunnel_target_port_override,
                    c.tunnel_connect_timeout_sec,
                    c.tunnel_keepalive_sec
                FROM batch_table_config  tc
                JOIN batch_job         j  ON tc.job_id        = j.job_id
                JOIN batch_connection_runtime c ON tc.connection_id = c.connection_id
                LEFT JOIN batch_destination bd ON c.destination_id = bd.destination_id
                LEFT JOIN batch_jump_host jh ON c.jump_bastion_id = jh.jump_host_id
                WHERE tc.table_config_id = %s AND tc.active = TRUE
                """,
                (table_config_id,),
            )
            cfg_row = cur.fetchone()
            if not cfg_row:
                return {}, []

            cur.execute(
                """
                SELECT column_name, target_data_type, is_primary_key,
                       is_incremental_col, source_cast_expr, column_order
                FROM batch_column_config
                WHERE table_config_id = %s AND include = TRUE
                ORDER BY column_order
                """,
                (table_config_id,),
            )
            columns = [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()

    return dict(cfg_row), columns


def _update_table_metadata(
    pg_conn_str: str,
    table_config_id: str,
    bytes_written: int,
) -> None:
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_table_config
                    SET last_extracted_bytes = %s,
                        updated_at           = NOW()
                    WHERE table_config_id = %s
                    """,
                    (bytes_written, table_config_id),
                )
    finally:
        conn.close()


def _recent_size_observations(
    cur: psycopg2.extensions.cursor,
    table_config_id: str,
    history_window: int,
) -> list[int]:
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
    pg_conn_str: str,
    table_config_id: str,
    observed_bytes: int,
    history_window: int,
    safety_factor: float = 0.8,
) -> str:
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT j.small_table_threshold_bytes,
                           tc.expected_data_size,
                           j.auto_downgrade_enabled
                    FROM batch_table_config tc
                    JOIN batch_job j ON tc.job_id = j.job_id
                    WHERE tc.table_config_id = %s
                    """,
                    (table_config_id,),
                )
                row = cur.fetchone()
                if not row:
                    return "small"

                threshold = int(row[0])
                current_size = str(row[1] or "small")
                auto_downgrade_enabled = row[2] is not False
                observations = _recent_size_observations(cur, table_config_id, max(history_window, 1))

                if len(observations) < max(history_window, 1):
                    return current_size

                downgrade_threshold = int(threshold * safety_factor)
                new_size = current_size

                if current_size == "small" and all(v > threshold for v in observations):
                    new_size = "large"
                elif (
                    current_size == "large"
                    and auto_downgrade_enabled
                    and all(v < downgrade_threshold for v in observations)
                ):
                    new_size = "small"

                if new_size != current_size:
                    cur.execute(
                        """
                        UPDATE batch_table_config
                        SET expected_data_size = %s,
                            updated_at = NOW()
                        WHERE table_config_id = %s
                        """,
                        (new_size, table_config_id),
                    )
                return new_size
    finally:
        conn.close()


def _log_run(
    pg_conn_str: str,
    table_config_id: str,
    rows_extracted: int,
    bytes_loaded: int,
    watermark: str | None,
    start_time: datetime,
    end_time: datetime,
) -> None:
    duration = int((end_time - start_time).total_seconds())
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_run_log (
                        run_log_id, table_config_id, dag_id, task_id, dag_run_id,
                        start_time, end_time, duration_seconds, status,
                        rows_extracted, bytes_loaded, watermark_used, created_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        str(uuid.uuid4()), table_config_id,
                        "small_extractor_cf", "extract", "cf_direct",
                        start_time, end_time, duration,
                        "success", rows_extracted, bytes_loaded, watermark,
                        datetime.now(timezone.utc),
                    ),
                )
    finally:
        conn.close()


# ---------------------------------------------------------------------------
# Main Cloud Function entry point
# ---------------------------------------------------------------------------

@functions_framework.http
def extract_small_table(request):
    """HTTP entry point — extract one small table to BQ staging."""
    start_time = datetime.now(timezone.utc)

    try:
        body = request.get_json(silent=True) or {}
        table_config_id: str = body.get("table_config_id", "")
        pg_conn_str: str = body.get("pg_conn_str") or os.environ.get(_PG_CONN_STR_ENV, "")
        history_window: int = int(body.get("history_window", 4) or 4)
        load_mode: str = str(body.get("load_type") or body.get("load_mode") or "").strip().lower()

        if not table_config_id:
            return (json.dumps({"status": "error", "message": "table_config_id required"}), 400)
        if not pg_conn_str:
            return (json.dumps({"status": "error", "message": "pg_conn_str required (or set CONTROL_PLANE_PG_URL)"}), 400)

        # ------------------------------------------------------------------
        # 1. Fetch config
        # ------------------------------------------------------------------
        cfg, columns = _fetch_config(pg_conn_str, table_config_id)
        if not cfg:
            return (json.dumps({"status": "error", "message": f"table_config_id {table_config_id!r} not found or inactive"}), 404)

        if load_mode:
            if load_mode not in {"full", "incremental"}:
                return (json.dumps({"status": "error", "message": "load_mode/load_type must be 'full' or 'incremental'"}), 400)
            cfg["load_type"] = "FULL_LOAD" if load_mode == "full" else "INCREMENTAL"

        threshold: int = cfg["small_table_threshold_bytes"]
        db_type: str = cfg["db_type"]

        # ------------------------------------------------------------------
        # 2. Resolve credentials
        # ------------------------------------------------------------------
        username, password = _resolve_credentials(cfg.get("secret_ref") or "")

        # ------------------------------------------------------------------
        # 3. Estimate source size and check threshold
        # ------------------------------------------------------------------
        src_conn = _source_connect(
            db_type,
            cfg["jdbc_url"],
            username,
            password,
            connection_mode=cfg.get("connection_mode") or "ssh_tunnel",
            jump_host=cfg.get("jump_host") or "",
            jump_port=int(cfg.get("jump_port") or 22),
            jump_user=cfg.get("jump_user") or "",
            jump_private_key_secret_ref=cfg.get("jump_private_key_secret_ref") or "",
            tunnel_target_host_override=cfg.get("tunnel_target_host_override") or "",
            tunnel_target_port_override=int(cfg.get("tunnel_target_port_override") or 0),
            tunnel_connect_timeout_sec=int(cfg.get("tunnel_connect_timeout_sec") or 15),
            tunnel_keepalive_sec=int(cfg.get("tunnel_keepalive_sec") or 30),
        )
        try:
            estimated_bytes = _estimate_source_bytes(
                src_conn, db_type, cfg["source_schema"], cfg["source_table"]
            )
        finally:
            src_conn.close()

        print(f"Estimated source size: {estimated_bytes:,} B  threshold: {threshold:,} B")

        if estimated_bytes > threshold:
            _update_table_metadata(pg_conn_str, table_config_id, estimated_bytes)
            return (json.dumps({
                "status": "success",
                "rows_extracted": 0,
                "bytes_written": 0,
                "route_to_dataflow": True,
                "message": (
                    f"Source estimated at {estimated_bytes:,} B > threshold {threshold:,} B. "
                    "Auto-upgraded to Dataflow. Re-generate DAGs and retry."
                ),
            }), 200)

        # ------------------------------------------------------------------
        # 4. Get watermark for INCREMENTAL loads
        # ------------------------------------------------------------------
        bq = _bq_client()
        watermark: str | None = None
        if cfg["load_type"] == "INCREMENTAL" and cfg.get("incremental_column"):
            watermark = _get_current_watermark(
                bq,
                cfg["target_project"], cfg["target_dataset"], cfg["target_table"],
                cfg.get("incremental_bq_aggr") or f"MAX({cfg['incremental_column']})",
                cfg.get("incremental_default") or "1970-01-01 00:00:00",
            )

        # ------------------------------------------------------------------
        # 5. Extract from source into a DataFrame
        # ------------------------------------------------------------------
        query = cfg.get("source_query_override") or _build_select_query(
            cfg["source_schema"], cfg["source_table"],
            columns, cfg["load_type"],
            cfg.get("incremental_column"), watermark,
            cfg.get("filter_condition"),
            db_type,
        )
        print(f"Extracting: {query[:300]}")

        src_conn = _source_connect(
            db_type,
            cfg["jdbc_url"],
            username,
            password,
            connection_mode=cfg.get("connection_mode") or "ssh_tunnel",
            jump_host=cfg.get("jump_host") or "",
            jump_port=int(cfg.get("jump_port") or 22),
            jump_user=cfg.get("jump_user") or "",
            jump_private_key_secret_ref=cfg.get("jump_private_key_secret_ref") or "",
            tunnel_target_host_override=cfg.get("tunnel_target_host_override") or "",
            tunnel_target_port_override=int(cfg.get("tunnel_target_port_override") or 0),
            tunnel_connect_timeout_sec=int(cfg.get("tunnel_connect_timeout_sec") or 15),
            tunnel_keepalive_sec=int(cfg.get("tunnel_keepalive_sec") or 30),
        )
        try:
            with src_conn.cursor() as cur:
                cur.execute(query)
                col_names = [d[0] for d in cur.description]
                rows_data = cur.fetchall()
        finally:
            src_conn.close()

        df = pd.DataFrame(rows_data, columns=col_names)
        rows_extracted = len(df)
        print(f"Extracted {rows_extracted} rows from source")

        # ------------------------------------------------------------------
        # 6. Write to BQ staging (WRITE_TRUNCATE)
        # ------------------------------------------------------------------
        staging_fqt = (
            f"{cfg['target_project']}.{cfg['target_staging_dataset']}.{cfg['target_staging_table']}"
        )
        load_job = bq.load_table_from_dataframe(
            df, staging_fqt,
            job_config=bigquery.LoadJobConfig(
                write_disposition="WRITE_TRUNCATE",
                schema=[
                    bigquery.SchemaField(col["column_name"], _staging_type_for_target(col.get("target_data_type")))
                    for col in columns
                ],
            ),
        )
        load_job.result()

        target_table_obj = bq.get_table(staging_fqt)
        bytes_written: int = target_table_obj.num_bytes or 0
        print(f"Wrote {rows_extracted} rows ({bytes_written:,} B) to {staging_fqt}")

        # ------------------------------------------------------------------
        # 7. Auto-upgrade if actual bytes exceeded threshold
        # ------------------------------------------------------------------
        # ------------------------------------------------------------------
        # 8. Persist metadata + audit
        # ------------------------------------------------------------------
        _update_table_metadata(pg_conn_str, table_config_id, bytes_written)

        end_time = datetime.now(timezone.utc)
        _log_run(pg_conn_str, table_config_id, rows_extracted, bytes_written, watermark, start_time, end_time)
        new_size_category = _maybe_flip_expected_size(
            pg_conn_str=pg_conn_str,
            table_config_id=table_config_id,
            observed_bytes=bytes_written,
            history_window=history_window,
        )
        route_to_dataflow = (new_size_category == "large")

        return (json.dumps({
            "status": "success",
            "rows_extracted": rows_extracted,
            "bytes_written": bytes_written,
            "route_to_dataflow": route_to_dataflow,
            "message": "OK",
        }), 200)

    except Exception as exc:
        print(f"ERROR in extract_small_table: {exc}\n{traceback.format_exc()}")
        return (json.dumps({"status": "error", "message": str(exc)}), 500)
