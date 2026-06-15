"""
─────────────────────────────────────────────────────────────
Google Workspace Extractor — Cloud Function
─────────────────────────────────────────────────────────────
Handles both Google Sheets and Google Drive ingestion into
BigQuery. Single CF, dispatches on the `action` field.
 
Project:  atg-event-streaming-platform
Region:   asia-south1
Entry:    sheets_extractor  (name kept for backward compat)
 
─────────────────────────────────────────────────────────────
HTTP POST — actions
─────────────────────────────────────────────────────────────
 
── GOOGLE SHEETS ──────────────────────────────────────────
 
1. discover_sheets
   { "action": "discover_sheets", "spreadsheet_id": "<id>",
     "secret_ref": "projects/.../secrets/.../versions/latest" }
 
2. discover_columns
   { "action": "discover_columns", "spreadsheet_id": "<id>",
     "sheet_name": "Budget Tracker",
     "cell_range": "D4:G200",        ← optional
     "header_row_offset": 0,         ← optional, default 0
     "secret_ref": "projects/..." }
 
3. extract  (default — called by Airflow)
   { "table_config_id": "<uuid>", "load_type": "FULL_LOAD"|"INCREMENTAL" }
 
── GOOGLE DRIVE ───────────────────────────────────────────
 
4. discover_folder
   { "action": "discover_folder", "folder_id": "<id>",
     "secret_ref": "projects/..." }
   → returns full BQ mapping preview before anything is created
 
5. extract_drive
   { "action": "extract_drive", "connection_id": "<uuid>",
     "folder_id": "<id>", "secret_ref": "projects/...",
     "target_project": "<gcp-project>",
     "parent_bq_dataset": "<dataset>" }
   → auto-creates BQ datasets/tables, logs to drive_file_registry
 

 
─────────────────────────────────────────────────────────────
Authentication
─────────────────────────────────────────────────────────────
Service-account JSON stored in GCP Secret Manager.
For Sheets: spreadsheet shared with SA email (Viewer).
For Drive:  folder shared with SA email (Viewer).
"""

from __future__ import annotations

import json
import io
import os
import re
import traceback
import uuid
from datetime import datetime, timezone
from typing import Any

import chardet
import functions_framework
import google.auth
import pandas as pd
import psycopg2
import psycopg2.extras
from flask import Request
from google.cloud import bigquery, secretmanager
from batch.schema_evolution import (
    normalize_column_name,
    normalize_dataset_name,
    normalize_table_name,
)

#CONSTANTS
 
_PG_CONN_STR_ENV  = "CONTROL_PLANE_PG_URL"
_SHEETS_SCOPES    = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
_DRIVE_SCOPES     = ["https://www.googleapis.com/auth/drive.readonly"]
_WORKSPACE_SCOPES = _SHEETS_SCOPES + _DRIVE_SCOPES   # combined for Drive+Sheets SA
 
_TIME_LIKE_BQ_TYPES   = {"DATE", "TIME", "DATETIME", "TIMESTAMP"}
_DRIVE_MIME_CSV        = "text/csv"
_DRIVE_MIME_TSV        = "text/tab-separated-values"
_DRIVE_MIME_EXCEL      = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
_DRIVE_MIME_EXCEL_OLD  = "application/vnd.ms-excel"
_DRIVE_MIME_FOLDER     = "application/vnd.google-apps.folder"
_DRIVE_COMPATIBLE_MIMES = {_DRIVE_MIME_CSV, _DRIVE_MIME_TSV,
                            _DRIVE_MIME_EXCEL, _DRIVE_MIME_EXCEL_OLD}
 
_BQ_DATASET_LOCATION  = "asia-south1"

_RE_INTEGER  = re.compile(r"^-?\d+$")
_RE_NUMERIC  = re.compile(r"^-?[\$€£]?[\d,]+(\.\d+)?$")
_RE_DATE     = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_RE_DATETIME = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}")
_RE_TIME     = re.compile(r"^\d{1,2}:\d{2}(:\d{2})?$")
_BOOL_TRUE   = {"true", "yes", "1"}
_BOOL_FALSE  = {"false", "no", "0"}


def _resolve_secret_json(secret_ref: str) -> dict:
    """
    Fetch a JSON secret from GCP Secret Manager → dict.

    """
    client = secretmanager.SecretManagerServiceClient()
    response = client.access_secret_version(request={"name": secret_ref})
    return json.loads(response.payload.data.decode("UTF-8"))


def _build_google_service(secret_ref: str, api: str, version: str, scopes: list[str]):
    
    """
    Build an authenticated Google API service object using a SA JSON key
    stored in Secret Manager. Generic — works for Sheets, Drive, etc.
    """
    from google.oauth2 import service_account
    from googleapiclient.discovery import build

    sa_info = _resolve_secret_json(secret_ref)
    creds = service_account.Credentials.from_service_account_info(
        sa_info, scopes=scopes
    )
    return build(api, version, credentials=creds, cache_discovery=False)


def _build_sheets_service(secret_ref: str):
    """Convenience wrapper — returns an authenticated Sheets v4 service."""
    return _build_google_service(secret_ref, "sheets", "v4", _SHEETS_SCOPES)

def _build_drive_service(secret_ref: str):
    return _build_google_service(secret_ref, "drive", "v3", _DRIVE_SCOPES)


def _extract_spreadsheet_id(url_or_id: str) -> str | None:
    """
    Accepts either a raw spreadsheet ID or a full Google Sheets URL.
    https://docs.google.com/spreadsheets/d/<ID>/edit  → <ID>
    If already a plain ID (no slash), returns as-is.
    """
    if not url_or_id:
        return None
    match = re.search(r"/spreadsheets/d/([a-zA-Z0-9_-]+)", url_or_id)
    if match:
        return match.group(1)
    # Already a plain ID — no slashes, reasonable length
    if re.match(r"^[a-zA-Z0-9_-]{20,}$", url_or_id):
        return url_or_id
    return None


def _extract_folder_id(url_or_id: str) -> str | None:
    """
    Accepts either a raw folder ID or a full Google Drive folder URL.
    https://drive.google.com/drive/folders/<ID>       → <ID>
    https://drive.google.com/drive/u/0/folders/<ID>   → <ID>
    https://drive.google.com/open?id=<ID>             → <ID>
    If already a plain ID, returns as-is.
    """
    if not url_or_id:
        return None
    match = re.search(r"/folders/([a-zA-Z0-9_-]+)", url_or_id)
    if match:
        return match.group(1)
    match = re.search(r"[?&]id=([a-zA-Z0-9_-]+)", url_or_id)
    if match:
        return match.group(1)
    if re.match(r"^[a-zA-Z0-9_-]{20,}$", url_or_id):
        return url_or_id
    return None


# Type inference + casting  (shared by Sheets + Drive)

def _infer_bq_type(samples: list) -> str:
    """
    Fivetran-style majority-vote type inference from a list of raw cell values.
    If ANY value votes STRING the whole column becomes STRING (safest fallback).
    """
    votes: dict[str, int] = {}
    for raw in samples:
        s = str(raw).strip()
        if not s:
            continue
        if s.lower() in _BOOL_TRUE | _BOOL_FALSE:
            t = "BOOL"
        elif _RE_INTEGER.match(s):
            t = "INTEGER"
        elif _RE_NUMERIC.match(s.replace(",", "")):
            t = "NUMERIC"
        elif _RE_DATETIME.match(s):
            t = "DATETIME"
        elif _RE_DATE.match(s):
            t = "DATE"
        elif _RE_TIME.match(s):
            t = "TIME"
        else:
            t = "STRING"
        votes[t] = votes.get(t, 0) + 1

    if not votes:
        return "STRING"
    if "STRING" in votes:
        return "STRING"
    return max(votes, key=votes.get)


def _cast_value(raw: Any, bq_type: str) -> Any:
    """Cast a raw cell value to the correct Python type for BQ."""
    if raw is None or str(raw).strip() == "":
        return None
    s = str(raw).strip()
    try:
        if bq_type == "INTEGER":
            return int(re.sub(r"[^\d\-]", "", s))
        if bq_type == "NUMERIC":
            return float(re.sub(r"[^\d.\-]", "", s))
        if bq_type == "BOOL":
            return s.lower() in _BOOL_TRUE
        return s   # STRING / DATE / TIME / DATETIME — passthrough, BQ handles parsing
    except (ValueError, TypeError):
        return s   # never lose the value


def _coerce_dataframe_types(df: pd.DataFrame, col_type_map: dict[str, str]) -> pd.DataFrame:
    """
    Force correct pandas dtypes so load_table_from_dataframe + pyarrow
    don't throw bytestring errors.

    col_type_map: { column_name → bq_type }
    """
    for col_name, bq_type in col_type_map.items():
        if col_name not in df.columns:
            continue
        try:
            if bq_type == "INTEGER":
                df[col_name] = pd.to_numeric(df[col_name], errors="coerce").astype("Int64")
            elif bq_type == "NUMERIC":
                df[col_name] = pd.to_numeric(df[col_name], errors="coerce").astype("float64")
            elif bq_type == "BOOL":
                df[col_name] = df[col_name].astype("boolean")
            else:
                df[col_name] = df[col_name].where(df[col_name].isna(), df[col_name].astype(str))
        except Exception as e:
            print(f"[coerce] {col_name} → {bq_type}: {e}")
    return df


def _staging_type_for_target(value: str | None) -> str:
    """
    BQ type → staging BQ type.
    Time-likes staged as STRING (cast in downstream transform).
    NUMERIC staged as FLOAT64 (pyarrow compatibility).
    """
    bq_type = (value or "STRING").strip().upper() or "STRING"
    if bq_type in _TIME_LIKE_BQ_TYPES:
        return "STRING"
    if bq_type == "NUMERIC":
        return "FLOAT64"
    return bq_type



# ========================
# Control-plane DB helpers

def _pg_connect(pg_conn_str: str):
    return psycopg2.connect(pg_conn_str)


def _fetch_config(pg_conn_str: str, table_config_id: str) -> tuple[dict, list[dict]]:
    """
    Fetch extraction metadata from control-plane DB for one Sheets table config
    """
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    tc.table_config_id,
                    tc.source_table,
                    tc.source_config,
                    tc.cell_range,
                    tc.header_row_offset,
                    tc.load_type,
                    tc.incremental_column,
                    tc.incremental_bq_aggr,
                    tc.incremental_default,
                    tc.filter_condition,
                    COALESCE(NULLIF(btrim(tc.target_project), ''), bd.target_project)  AS target_project,
                    COALESCE(NULLIF(btrim(tc.target_dataset), ''), bd.target_dataset)  AS target_dataset,
                    tc.target_table,
                    COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work')     AS target_staging_dataset,
                    COALESCE(
                        NULLIF(btrim(tc.target_staging_table), ''),
                        COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work')
                            || '_' || tc.target_table || '_stg'
                    )  AS target_staging_table,
                    c.db_type,
                    c.batch_connector_type,
                    c.spreadsheet_id,
                    c.secret_ref
                FROM batch_table_config  tc
                JOIN batch_job           j  ON tc.job_id        = j.job_id
                JOIN batch_connection_runtime c ON tc.connection_id = c.connection_id
                LEFT JOIN batch_destination bd ON c.destination_id = bd.destination_id
                WHERE tc.table_config_id = %s
                  AND tc.active          = TRUE
                  AND c.batch_connector_type = 'google_sheets'
                """,
                (table_config_id,),
            )
            cfg_row = cur.fetchone()
            if not cfg_row:
                return {}, []

            cur.execute(
                """
                SELECT column_name,
                       target_data_type,
                       is_primary_key,
                       is_incremental_col,
                       source_cast_expr,
                       column_order
                FROM batch_column_config
                WHERE table_config_id = %s
                  AND include = TRUE
                ORDER BY column_order
                """,
                (table_config_id,),
            )
            columns = [dict(r) for r in cur.fetchall()]
    finally:
        conn.close()

    return dict(cfg_row), columns


def _fetch_drive_table_config(
    pg_conn_str: str, table_config_id: str
) -> tuple[dict, list[dict]]:
    """Fetch one configured Drive file/worksheet and its staging destination."""
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    tc.table_config_id,
                    tc.connection_id,
                    tc.source_table,
                    tc.source_config,
                    tc.header_row_offset,
                    COALESCE(NULLIF(btrim(tc.target_project), ''), bd.target_project)
                        AS target_project,
                    COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work')
                        AS target_staging_dataset,
                    COALESCE(
                        NULLIF(btrim(tc.target_staging_table), ''),
                        COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work')
                            || '_' || tc.target_table || '_stg'
                    ) AS target_staging_table,
                    c.folder_id,
                    c.secret_ref
                FROM batch_table_config tc
                JOIN batch_connection_runtime c ON c.connection_id = tc.connection_id
                LEFT JOIN batch_destination bd ON bd.destination_id = c.destination_id
                WHERE tc.table_config_id = %s::uuid
                  AND tc.active = TRUE
                  AND c.batch_connector_type = 'google_drive'
                """,
                (table_config_id,),
            )
            cfg = cur.fetchone()
            if not cfg:
                return {}, []
            cur.execute(
                """
                SELECT column_name, target_data_type, column_order
                FROM batch_column_config
                WHERE table_config_id = %s::uuid
                  AND include = TRUE
                  AND COALESCE(is_active, TRUE) = TRUE
                ORDER BY column_order
                """,
                (table_config_id,),
            )
            return dict(cfg), [dict(row) for row in cur.fetchall()]
    finally:
        conn.close()

def _fetch_drive_connection(pg_conn_str: str, connection_id: str) -> dict:
    """Fetch Drive connection details from control-plane DB."""
    conn = _pg_connect(pg_conn_str)
    try:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT c.connection_id, c.folder_id, c.secret_ref,
                       bd.target_project
                FROM batch_connection_runtime c
                LEFT JOIN batch_destination bd ON c.destination_id = bd.destination_id
                WHERE c.connection_id = %s
                  AND UPPER(c.db_type) = 'GOOGLE_DRIVE'
                """,
                (connection_id,),
            )
            row = cur.fetchone()
            return dict(row) if row else {}
    finally:
        conn.close()





def _log_run(
    pg_conn_str: str,
    table_config_id: str,
    rows_extracted: int,
    bytes_loaded: int,
    watermark: str | None,
    status: str,
    error_message: str | None,
    start_time: datetime,
    end_time: datetime,
    dag_id: str = "sheets_extractor_cf",
) -> None:

    """Write one row to batch_run_log."""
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
                        rows_extracted, bytes_loaded, watermark_used, created_at,error_message
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,%s)
                    """,
                    (
                        str(uuid.uuid4()), table_config_id,
                        dag_id, "extract", "cf_direct",
                        start_time, end_time, duration, status,
                        rows_extracted, bytes_loaded, watermark,
                        datetime.now(timezone.utc),
                        error_message,
                    ),
                )
    except Exception:
                print(f"[run_log] WARNING: {traceback.format_exc()}")
    finally:
        conn.close()



def _upsert_drive_file_registry(
    pg_conn_str: str,
    connection_id: str,
    drive_file_id: str,
    drive_file_url: str,
    file_name: str,
    file_type: str,
    drive_parent_type: str,
    bq_dataset: str,
    bq_table: str,
    sheet_name: str | None,
    header_row_offset: int,
    row_count: int,
    bytes_written: int,
) -> None:
    """Insert or update a drive_file_registry row after a successful load."""
    conn = _pg_connect(pg_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT batch_connector_id
                    FROM batch_connection_runtime
                    WHERE connection_id = %s::uuid
                      AND batch_connector_type = 'google_drive'
                    """,
                    (connection_id,),
                )
                connector_row = cur.fetchone()
                if not connector_row:
                    raise ValueError(f"Google Drive connector not found for connection_id={connection_id}")
                cur.execute(
                    """
                    INSERT INTO drive_file_registry (
                        file_registry_id, batch_connector_id, drive_file_id, drive_file_url,
                        file_name, file_type, drive_parent_type,
                        sheet_name, header_row_offset,
                        first_seen_at, last_extracted_at,
                        last_row_count, last_bytes_written,
                        status, created_at, updated_at
                    ) VALUES (
                        %s,%s,%s,%s,%s,%s,%s,%s,%s,
                        now(), now(), %s,%s,'active', now(), now()
                    )
                    ON CONFLICT (batch_connector_id, drive_file_id, COALESCE(sheet_name,''))
                    DO UPDATE SET
                        drive_file_url     = EXCLUDED.drive_file_url,
                        last_extracted_at  = now(),
                        last_row_count     = EXCLUDED.last_row_count,
                        last_bytes_written = EXCLUDED.last_bytes_written,
                        updated_at         = now()
                    """,
                    (
                        str(uuid.uuid4()), connector_row[0], drive_file_id, drive_file_url,
                        file_name, file_type, drive_parent_type,
                        sheet_name, header_row_offset,
                        row_count, bytes_written,
                    ),
                )
    except Exception:
        print(f"[drive_registry] WARNING: {traceback.format_exc()}")
    finally:
        conn.close()

# ─────────────────────────────────────────────────────────────
# BigQuery helpers
# ─────────────────────────────────────────────────────────────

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
    """Read the current max watermark from the BQ target table."""
    sql = (
        f"SELECT {aggr_clause} AS wm "
        f"FROM `{target_project}.{target_dataset}.{target_table}`"
    )
    try:
        for row in bq.query(sql).result():
            if row.wm:
                return str(row.wm)
    except Exception as exc:
        print(f"[watermark] query failed ({exc}); using default {default_val!r}")
    return default_val

def _ensure_bq_dataset(bq: bigquery.Client, project: str, dataset_id: str) -> None:
    """Create BQ dataset if it doesn't exist. Always asia-south1."""
    full_id = f"{project}.{dataset_id}"
    try:
        bq.get_dataset(full_id)
    except Exception:
        ds = bigquery.Dataset(full_id)
        ds.location = _BQ_DATASET_LOCATION
        bq.create_dataset(ds, exists_ok=True)
        print(f"[BQ] created dataset {full_id}")


def _load_df_to_bq(
    bq: bigquery.Client,
    df: pd.DataFrame,
    project: str,
    dataset_id: str,
    table_id: str,
    col_type_map: dict[str, str],
) -> int:
    """
    Load a DataFrame to BQ with WRITE_TRUNCATE.
    Returns bytes written.
    """
    fqt = f"{project}.{dataset_id}.{table_id}"
    schema = [
        bigquery.SchemaField(col, _staging_type_for_target(bq_type))
        for col, bq_type in col_type_map.items()
        if col in df.columns
    ]
    job = bq.load_table_from_dataframe(
        df, fqt,
        job_config=bigquery.LoadJobConfig(
            write_disposition="WRITE_TRUNCATE",
            schema=schema,
        ),
    )
    job.result()
    return bq.get_table(fqt).num_bytes or 0



# ─────────────────────────────────────────────────────────────
# Google Sheets reading
# ─────────────────────────────────────────────────────────────

def _read_sheet_range(
    service,
    spreadsheet_id: str,
    sheet_name: str,
    cell_range: str | None,
    header_row_offset: int,
) -> tuple[list[str], list[list]]:
    """
    Call the Sheets API and return (headers, data_rows).

    cell_range and header_row_offset together let you skip any description
    rows or columns that appear before the real data in the sheet.

    How it works
    ────────────
    Suppose your sheet looks like this:

        Row 1  │ "Finance Report — Q1 2024"          ← description, ignore
        Row 2  │ "Generated by: ERP system"           ← description, ignore
        Row 3  │ "Note: amounts in USD"               ← description, ignore
        Row 4  │ Department │ Cost Centre │ Budget    ← HEADER  (col D–G)
        Row 5  │ Engineering│ ENG-01      │ 50000     ← data
        ...
        Row 200│ ...

    Set:  cell_range = "D4:G200",  header_row_offset = 0

    The Sheets API is called with range  'Budget Tracker'!D4:G200
    It returns ONLY rows 4–200, columns D–G.
    Rows 1–3 and columns A–C are never fetched at all.
    Row 4 (first returned row, offset 0) becomes the header.
    Rows 5–200 become data_rows.

    If instead the header were at row 5 within the range (e.g. range starts
    at row 4 but row 4 is still a sub-header), set header_row_offset = 1.
    """
    range_notation = (
        f"'{sheet_name}'!{cell_range}" if cell_range else f"'{sheet_name}'"
    )
    print(f"[Sheets] fetching range: {range_notation!r}")

    result = (
        service.spreadsheets().values().get(
            spreadsheetId=spreadsheet_id,
            range=range_notation,
            valueRenderOption="UNFORMATTED_VALUE",
            dateTimeRenderOption="FORMATTED_STRING",
        )
        .execute()
    )

    values: list[list] = result.get("values", [])
    if not values:
        return [], []

    if header_row_offset >= len(values):
        raise ValueError(
            f"header_row_offset={header_row_offset} is out of range — "
            f"only {len(values)} rows returned for {range_notation!r}. "
        )

    raw_headers = values[header_row_offset]
    width       = len(raw_headers)
    headers     = [str(h) for h in raw_headers]

    data_rows = []
    for row in values[header_row_offset + 1:]:
        # Pad short rows so every row is the same width as the header.
        padded = row + [""] * max(0, width - len(row))
        data_rows.append(padded[:width])

    print(f"[Sheets] headers={len(headers)}  data_rows={len(data_rows)}")

    return headers, data_rows



def _build_dataframe(
    headers: list[str],
    data_rows: list[list],
    columns: list[dict],
    load_type: str,
    incremental_column: str | None,
    watermark: str | None,
) -> pd.DataFrame:
    """
    Map raw sheet rows → DataFrame matching batch_column_config.
    """
    # Build lookup: normalised header text → index in the raw row list
    norm_to_idx: dict[str, int] = {
        normalize_column_name(h): i
        for i, h in enumerate(headers) if h.strip()
    }

    wm_norm = normalize_column_name(incremental_column) if incremental_column else None

    records: list[dict] = []
    for raw_row in data_rows:

        if not any(str(v).strip() for v in raw_row):
            continue

        if wm_norm and watermark:
            wm_idx = norm_to_idx.get(wm_norm)
            if wm_idx is not None and wm_idx < len(raw_row):
                row_ts = str(raw_row[wm_idx]).strip()
                if row_ts and row_ts <= watermark:
                    continue

        record: dict[str, Any] = {}
        for col in columns:
            col_name = col["column_name"]
            idx = norm_to_idx.get(col_name)
            val: Any = None
            if idx is not None and idx < len(raw_row):

                raw_val = raw_row[idx]
                bq_type = col.get("target_data_type") or "STRING"
                val = _cast_value(raw_val, bq_type)
            record[col_name] = val

        records.append(record)

    col_names = [c["column_name"] for c in columns]
    df = pd.DataFrame(records, columns=col_names)
    print(f"[Sheets] DataFrame: {df.shape[0]} rows × {df.shape[1]} cols")
    return df

def _list_folder_contents(drive_svc, folder_id: str) -> tuple[list[dict], list[dict]]:
    """
    List one level of a Drive folder.
    Returns (compatible_files, subfolders).
    compatible_files: dicts with id, name, mimeType
    subfolders:       dicts with id, name
    """
    query = f"'{folder_id}' in parents and trashed = false"
    fields = "files(id,name,mimeType)"
    result = drive_svc.files().list(q=query, fields=fields).execute()
    all_items = result.get("files", [])
 
    compatible_files = [
        f for f in all_items if f["mimeType"] in _DRIVE_COMPATIBLE_MIMES
    ]
    subfolders = [
        f for f in all_items if f["mimeType"] == _DRIVE_MIME_FOLDER
    ]
    return compatible_files, subfolders
 
 
def _download_drive_file(drive_svc, file_id: str) -> bytes:
    """Download file bytes from Drive."""
    request = drive_svc.files().get_media(fileId=file_id)
    return request.execute()
 
 
def _detect_encoding(raw_bytes: bytes) -> str:
    detected = chardet.detect(raw_bytes)
    return detected.get("encoding") or "utf-8"
 
 
def _parse_csv_tsv(raw_bytes: bytes, mime_type: str) -> pd.DataFrame:
    """
    Parse CSV or TSV bytes → DataFrame.
    Row 1 is always the header (enforced for Drive files).
    Auto-detects encoding.
    """
    encoding = _detect_encoding(raw_bytes)
    sep = "\t" if mime_type == _DRIVE_MIME_TSV else ","
    df = pd.read_csv(
        io.BytesIO(raw_bytes),
        sep=sep,
        encoding=encoding,
        dtype=str,          # read everything as string first, cast later
        keep_default_na=False,
    )
    # Normalize column names
    df.columns = [normalize_column_name(str(c)) for c in df.columns]
    return df
 
 
def _parse_excel(raw_bytes: bytes, header_row_offset: int = 0) -> dict[str, pd.DataFrame]:
    """
    Parse Excel bytes → { normalized_sheet_name: DataFrame }.
    header_row_offset: 0-based row index of the header within each sheet.
    All sheets are parsed.
    """
    xl = pd.ExcelFile(io.BytesIO(raw_bytes), engine="openpyxl")
    sheets: dict[str, pd.DataFrame] = {}
    for sheet_name in xl.sheet_names:
        df = xl.parse(
            sheet_name,
            header=header_row_offset,
            dtype=str,
            keep_default_na=False,
        )
        df.columns = [normalize_column_name(str(c)) for c in df.columns]
        norm_sheet = normalize_table_name(sheet_name)
        sheets[norm_sheet] = df
        print(f"[Drive/Excel] sheet={sheet_name!r}  rows={len(df)}  cols={len(df.columns)}")
    return sheets
 
 
def _infer_types_from_df(df: pd.DataFrame) -> dict[str, str]:
    """Infer BQ type for every column in a DataFrame. Returns {col_name: bq_type}."""
    type_map: dict[str, str] = {}
    sample = df.head(50)
    for col in df.columns:
        samples = [v for v in sample[col].tolist() if str(v).strip()]
        type_map[col] = _infer_bq_type(samples)
    return type_map
 
 
def _cast_df_columns(df: pd.DataFrame, type_map: dict[str, str]) -> pd.DataFrame:
    """Apply _cast_value to every cell in the DataFrame according to type_map."""
    for col, bq_type in type_map.items():
        if col not in df.columns:
            continue
        df[col] = df[col].apply(lambda v: _cast_value(v, bq_type))
    return df
 
 
def _build_drive_bq_mapping(
    parent_dataset: str,
    files: list[dict],
    subfolders: list[dict],
    drive_svc,
    header_row_offset_excel: int = 0,
) -> list[dict]:
    """
    Build the full BQ mapping preview without touching BQ at all.
    Returns a list of load_spec dicts, one per table to be created.
 
    load_spec keys:
        drive_file_id, file_name, file_type,
        drive_parent_type,  (root_file | subfolder_file | excel_sheet)
        bq_dataset, bq_table,
        sheet_name,         (only for excel sheets)
        header_row_offset,
        mime_type
    """
    specs: list[dict] = []
 
    # ── root-level CSV / TSV ────────────────────────────────
    for f in files:
        mime = f["mimeType"]
        if mime not in (_DRIVE_MIME_CSV, _DRIVE_MIME_TSV):
            continue
        specs.append({
            "drive_file_id":    f["id"],
            "drive_file_url": f"https://drive.google.com/file/d/{f['id']}/view",
            "file_name":        f["name"],
            "file_type":        "csv" if mime == _DRIVE_MIME_CSV else "tsv",
            "drive_parent_type": "root_file",
            "bq_dataset":       parent_dataset,
            "bq_table":         normalize_table_name(f["name"]),
            "sheet_name":       None,
            "header_row_offset": 0,
            "mime_type":        mime,
        })
 
    # ── root-level Excel ────────────────────────────────────
    for f in files:
        mime = f["mimeType"]
        if mime not in (_DRIVE_MIME_EXCEL, _DRIVE_MIME_EXCEL_OLD):
            continue
        excel_dataset = f"{parent_dataset}_{normalize_dataset_name(f['name'])}"
        # Peek at sheet names without downloading full file
        raw = _download_drive_file(drive_svc, f["id"])
        xl  = pd.ExcelFile(io.BytesIO(raw), engine="openpyxl")
        for sheet_name in xl.sheet_names:
            specs.append({
                "drive_file_id":    f["id"],
                "file_name":        f["name"],
                "file_type":        "xlsx",
                "drive_parent_type": "excel_sheet",
                "bq_dataset":       excel_dataset,
                "bq_table":         normalize_table_name(sheet_name),
                "sheet_name":       normalize_table_name(sheet_name),
                "header_row_offset": header_row_offset_excel,
                "mime_type":        mime,
                "_raw_bytes":       raw,   # cache — avoid re-download at extract time
            })
 
    # ── subfolders → their own dataset ─────────────────────
    for sf in subfolders:
        sf_dataset = f"{parent_dataset}_{normalize_dataset_name(sf['name'])}"
        sf_files, _ = _list_folder_contents(drive_svc, sf["id"])
        compatible = [
            fi for fi in sf_files
            if fi["mimeType"] in (_DRIVE_MIME_CSV, _DRIVE_MIME_TSV)
        ]
        incompatible = [
            fi for fi in sf_files
            if fi["mimeType"] not in _DRIVE_COMPATIBLE_MIMES
            and fi["mimeType"] != _DRIVE_MIME_FOLDER
        ]
        if incompatible:
            print(f"[Drive] subfolder {sf['name']!r}: "
                  f"skipping {len(incompatible)} incompatible files")
        for fi in compatible:
            mime = fi["mimeType"]
            specs.append({
                "drive_file_id":    fi["id"],
                "file_name":        fi["name"],
                "file_type":        "csv" if mime == _DRIVE_MIME_CSV else "tsv",
                "drive_parent_type": "subfolder_file",
                "bq_dataset":       sf_dataset,
                "bq_table":         normalize_table_name(fi["name"]),
                "sheet_name":       None,
                "header_row_offset": 0,
                "mime_type":        mime,
            })
 
    return specs
 

def _handle_discover_sheets(body: dict) -> tuple[dict, int]:
    """
    List all tabs in a spreadsheet.
    """

    spreadsheet_id = _extract_spreadsheet_id(
    body.get("spreadsheet_id", "").strip()
    )

    if not spreadsheet_id:
        return {"status": "error", "message": "Invalid or missing Google Sheets URL/ID"}, 400

    secret_ref     = body.get("secret_ref", "").strip()

    if not spreadsheet_id or not secret_ref:
        return {"status": "error", "message": "spreadsheet_id and secret_ref are required"}, 400

    try:
        service = _build_sheets_service(secret_ref)
        meta = service.spreadsheets().get(
            spreadsheetId=spreadsheet_id,includeGridData=False,
        ).execute()

        sheets = []
        for sheet in meta.get("sheets", []):
            props = sheet.get("properties", {})
            grid  = props.get("gridProperties", {})
            sheets.append({
                "sheet_name": props.get("title", ""),
                "sheet_id":   props.get("sheetId", 0),
                "row_count":  grid.get("rowCount", 0),
                "col_count":  grid.get("columnCount", 0),
            })

        return {"status": "success", "sheets": sheets}, 200

    except Exception as exc:
        print(f"[discover_sheets] {exc}\n{traceback.format_exc()}")
        return {"status": "error", "message": str(exc)}, 500


def _handle_discover_columns(body: dict) -> tuple[dict, int]:
    """
    Read header row from a sheet range and return column metadata with inferred types.
    """
    spreadsheet_id    = body.get("spreadsheet_id", "").strip()
    sheet_name        = body.get("sheet_name", "").strip()
    secret_ref        = body.get("secret_ref", "").strip()
    cell_range        = body.get("cell_range", "").strip() or None
    header_row_offset = int(body.get("header_row_offset", 0))

    if not all([spreadsheet_id, sheet_name, secret_ref]):
        return {
            "status": "error",
            "message": "spreadsheet_id, sheet_name, and secret_ref are required",
        }, 400

    try:
        service         = _build_sheets_service(secret_ref)
        headers,data_rows       = _read_sheet_range(
            service, spreadsheet_id, sheet_name, cell_range, header_row_offset
        )

        sample_rows = data_rows[:50]
        columns = []
        for i, h in enumerate(headers):
            if not h.strip():
                continue
            samples = [
                row[i] for row in sample_rows
                if i < len(row) and str(row[i]).strip()
            ]
            columns.append({
                "source_column":     h,
                "bq_column":         normalize_column_name(h),
                "suggested_bq_type": _infer_bq_type(samples),
            })
            
        return {"status": "success", "columns": columns}, 200

    except Exception as exc:
        print(f"[discover_columns] {exc}\n{traceback.format_exc()}")
        return {"status": "error", "message": str(exc)}, 500


# ─────────────────────────────────────────────────────────────
# Extraction action handler
# ─────────────────────────────────────────────────────────────

def _handle_extract(body: dict) -> tuple[dict, int]:
    
    """Full extraction flow for one GOOGLE_SHEETS table config."""
    start_time = datetime.now(timezone.utc)

    pg_conn_str: str = (
        body.get("pg_conn_str") or os.environ.get(_PG_CONN_STR_ENV, "")
    )
    table_config_id: str = body.get("table_config_id", "").strip()
    load_mode: str = str(
        body.get("load_type") or body.get("load_mode") or ""
    ).strip().upper()

    if not table_config_id:
        return {"status": "error", "message": "table_config_id is required"}, 400
    if not pg_conn_str:
        return {"status": "error",
        "message": f"pg_conn_str required or set {_PG_CONN_STR_ENV}"}, 400


    rows_extracted = 0
    bytes_written  = 0
    watermark      = None
    status         = "error"
    error_message  = None

    try:
        cfg, columns = _fetch_config(pg_conn_str, table_config_id)
        if not cfg:
            return {
                "status": "error",
                "message": f"table_config_id {table_config_id!r} not found, "
                           f"inactive, or not a GOOGLE_SHEETS connection",
            }, 404

        if load_mode in ("FULL_LOAD", "INCREMENTAL"):
            cfg["load_type"] = load_mode

        if not columns:
            raise ValueError(f"No active columns for table_config_id={table_config_id}")


        spreadsheet_id    = cfg.get("spreadsheet_id", "")
        sheet_name        = cfg["source_table"] 
        cell_range        = cfg.get("cell_range") or None
        header_row_offset = int(cfg.get("header_row_offset") or 0)
        secret_ref        = cfg["secret_ref"]

        if not spreadsheet_id:
            raise ValueError("batch_connection.spreadsheet_id is empty.")

        staging_fqt = (
            f"{cfg['target_project']}"
            f".{cfg['target_staging_dataset']}"
            f".{cfg['target_staging_table']}"
        )

        print(f"[extract] sheet={spreadsheet_id}  tab={sheet_name!r}  "
              f"range={cell_range or 'entire tab'}  load={cfg['load_type']}")


        # ── 2. Watermark for INCREMENTAL ─────────────────────────────────
        bq = _bq_client()
        if cfg["load_type"] == "INCREMENTAL" and cfg.get("incremental_column"):
            watermark = _get_current_watermark(
                bq,
                cfg["target_project"],
                cfg["target_dataset"],
                cfg["target_table"],
                cfg.get("incremental_bq_aggr") or f"MAX({cfg['incremental_column']})",
                cfg.get("incremental_default") or "1970-01-01 00:00:00",
            )
            print(f"[extract] watermark={watermark!r}")

        # ── 3. Read from Google Sheets ────────────────────────────────────
        service = _build_sheets_service(secret_ref)
        headers, data_rows = _read_sheet_range(
            service, spreadsheet_id, sheet_name, cell_range, header_row_offset
        )

        if not headers:
            print("[extract] sheet returned no data — staging table left empty")
            status = "success"
            return {
                "status": "success",
                "rows_extracted": 0,
                "bytes_written": 0,
                "message": "Sheet returned no data",
            }, 200

        # ── 4. Build DataFrame ────────────────────────────────────────────
        df = _build_dataframe(
            headers, data_rows, columns,
            cfg["load_type"],
            cfg.get("incremental_column"),
            watermark,
        )
        col_type_map = {c["column_name"]: (c.get("target_data_type") or "STRING")
                    for c in columns}
        df = _coerce_dataframe_types(df, col_type_map)
        rows_extracted = len(df)

        
        load_job = bq.load_table_from_dataframe(
            df,
            staging_fqt,
            job_config=bigquery.LoadJobConfig(
                write_disposition="WRITE_TRUNCATE",
                schema=[
                    bigquery.SchemaField(
                        col["column_name"],
                        _staging_type_for_target(col.get("target_data_type")),
                    )
                    for col in columns
                ],
            ),
        )
        
        load_job.result()
        bytes_written = bq.get_table(staging_fqt).num_bytes or 0
        status = "success"
        print(f"[extract] {rows_extracted} rows → {staging_fqt}")


    except Exception as exc:
        error_message = str(exc)
        print(f"[extract] ERROR: {exc}\n{traceback.format_exc()}")

    finally:
        end_time = datetime.now(timezone.utc)
        _log_run(pg_conn_str, table_config_id, rows_extracted, bytes_written,
                 watermark, status, error_message, start_time, end_time,
                 dag_id="sheets_extractor_cf")

    if status == "error":
        return {"status": "error", "message": error_message}, 500
    return {"status": "success", "rows_extracted": rows_extracted,
            "bytes_written": bytes_written, "message": "OK"}, 200



# ─────────────────────────────────────────────────────────────
# Drive action handlers
# ─────────────────────────────────────────────────────────────

def _handle_discover_folder(body: dict) -> tuple[dict, int]:
    """
    Preview what BQ datasets and tables would be created from a Drive folder.
    Does NOT touch BQ or the DB — pure discovery.

    Request:
    {
      "action":               "discover_folder",
      "folder_id":            "<drive-folder-id>",
      "secret_ref":           "projects/.../secrets/.../versions/latest",
      "parent_bq_dataset":    "my_drive_data",       ← what you want to name the BQ parent
      "header_row_offset":    0                       ← for Excel files, optional default 0
    }
    """
    folder_id = _extract_folder_id(
    body.get("folder_id", "").strip()
    )

    secret_ref         = body.get("secret_ref", "").strip()
    parent_bq_dataset  = body.get("parent_bq_dataset", "").strip()
    header_row_offset  = int(body.get("header_row_offset", 0))

    if not all([folder_id, secret_ref, parent_bq_dataset]):
        return {"status": "error",
                "message": "folder_id, secret_ref, and parent_bq_dataset are required"}, 400

    try:
        drive_svc = _build_drive_service(secret_ref)
        files, subfolders = _list_folder_contents(drive_svc, folder_id)

        # Check for incompatible files at root level
        incompatible = [
            f["name"] for f in files
            if f["mimeType"] not in _DRIVE_COMPATIBLE_MIMES
        ]

        if not files and not subfolders:
            return {"status": "error",
                    "message": "Folder is empty or service account has no access"}, 400

        all_compatible = [f for f in files if f["mimeType"] in _DRIVE_COMPATIBLE_MIMES]
        if not all_compatible and not subfolders:
            return {
                "status": "error",
                "message": (
                    "No compatible files found. "
                    "Please choose a folder containing CSV, TSV, or Excel files."
                ),
            }, 400

        specs = _build_drive_bq_mapping(
            normalize_dataset_name(parent_bq_dataset),
            all_compatible, subfolders, drive_svc,
            header_row_offset_excel=header_row_offset,
        )

        # Strip internal _raw_bytes before returning to caller
        clean_specs = [
            {k: v for k, v in s.items() if k != "_raw_bytes"}
            for s in specs
        ]
        # Add parameter
        drive_file_id = spec["drive_file_id"]
        drive_file_url = f"https://drive.google.com/file/d/{drive_file_id}/view"

        connection_id = body.get("connection_id", "").strip()
        pg_conn_str   = body.get("pg_conn_str") or os.environ.get(_PG_CONN_STR_ENV, "")
        if connection_id and pg_conn_str:
            for spec in specs:
                _upsert_drive_file_registry(
                    pg_conn_str,
                    connection_id,
                    spec["drive_file_id"],
                    f"https://drive.google.com/file/d/{file_id}/view",  # ← add this
                    spec["file_name"],
                    spec["file_type"],
                    spec["drive_parent_type"],
                    spec["bq_dataset"],
                    spec["bq_table"],
                    spec.get("sheet_name"),
                    spec["header_row_offset"],
                    0,   # row_count unknown at discovery time
                    0,   # bytes unknown at discovery time
                )
            print(f"[discover_folder] registry populated — {len(specs)} files")

        return {
            "status":            "success",
            "parent_bq_dataset": normalize_dataset_name(parent_bq_dataset),
            "tables_to_create":  len(clean_specs),
            "incompatible_files": incompatible,
            "mapping":           clean_specs,
        }, 200

    except Exception as exc:
        print(f"[discover_folder] {exc}\n{traceback.format_exc()}")
        return {"status": "error", "message": str(exc)}, 500


def _handle_extract_drive(body: dict) -> tuple[dict, int]:
    """
    Full Drive folder extraction.
    Downloads every compatible file, infers types, loads to BQ.
    Auto-creates datasets and tables. Logs to drive_file_registry.

    Request:
    {
      "action":            "extract_drive",
      "connection_id":     "<uuid>",           ← from batch_connection
      "folder_id":         "<drive-folder-id>",
      "secret_ref":        "projects/.../secrets/.../versions/latest",
      "target_project":    "atg-event-streaming-platform",
      "parent_bq_dataset": "my_drive_data",
      "header_row_offset": 0                   ← for Excel, optional
    }
    """
    start_time = datetime.now(timezone.utc)

    pg_conn_str       = body.get("pg_conn_str") or os.environ.get(_PG_CONN_STR_ENV, "")
    connection_id     = body.get("connection_id", "").strip()
    folder_id         = body.get("folder_id", "").strip()
    secret_ref        = body.get("secret_ref", "").strip()
    target_project    = body.get("target_project", "").strip()
    parent_bq_dataset = normalize_dataset_name(
        body.get("parent_bq_dataset", "").strip()
    )
    header_row_offset = int(body.get("header_row_offset", 0))

    if not all([connection_id, folder_id, secret_ref, target_project, parent_bq_dataset]):
        return {"status": "error",
                "message": "connection_id, folder_id, secret_ref, "
                           "target_project, parent_bq_dataset are required"}, 400
    if not pg_conn_str:
        return {"status": "error",
                "message": f"pg_conn_str required or set {_PG_CONN_STR_ENV}"}, 400

    total_rows    = 0
    total_bytes   = 0
    tables_loaded = []
    tables_failed = []

    try:
        drive_svc = _build_drive_service(secret_ref)
        bq        = _bq_client()

        # ── 1. Discover folder contents ───────────────────────────────
        files, subfolders = _list_folder_contents(drive_svc, folder_id)
        compatible_files  = [f for f in files if f["mimeType"] in _DRIVE_COMPATIBLE_MIMES]

        if not compatible_files and not subfolders:
            return {
                "status": "error",
                "message": "No compatible files found in folder. "
                           "Choose a folder with CSV, TSV, or Excel files.",
            }, 400

        # ── 2. Build mapping ──────────────────────────────────────────
        specs = _build_drive_bq_mapping(
            parent_bq_dataset, compatible_files, subfolders, drive_svc,
            header_row_offset_excel=header_row_offset,
        )

        print(f"[Drive] {len(specs)} tables to load → parent={parent_bq_dataset}")

        # ── 2a. Fetch excluded files + destination overrides ──────────
        conn = _pg_connect(pg_conn_str)
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT r.drive_file_id, r.sheet_name, r.include
                    FROM drive_file_registry r
                    JOIN batch_connection_runtime c
                      ON c.batch_connector_id = r.batch_connector_id
                    WHERE c.connection_id = %s
                    """,
                    (connection_id,)
                )
                registry_rows = cur.fetchall()
        finally:
            conn.close()

        # Build excluded set
        excluded = {
            (r["drive_file_id"], r["sheet_name"] or "")
            for r in registry_rows
            if not r["include"]
        }

        overrides = {}

        # ── 2b. Filter excluded files ─────────────────────────────────
        specs = [
            s for s in specs
            if (s["drive_file_id"], s.get("sheet_name") or "") not in excluded
        ]

        # ── 3. Ensure parent dataset exists ──────────────────────────
        _ensure_bq_dataset(bq, target_project, parent_bq_dataset)

        # ── 4. Process each spec ──────────────────────────────────────
        excel_raw_cache: dict[str, bytes] = {}
        for spec in specs:
            if spec.get("_raw_bytes"):
                excel_raw_cache[spec["drive_file_id"]] = spec.pop("_raw_bytes")

        for spec in specs:
            file_id    = spec["drive_file_id"]
            file_name  = spec["file_name"]
            file_type  = spec["file_type"]
            sheet_name = spec.get("sheet_name")
            mime_type  = spec["mime_type"]
            h_offset   = spec["header_row_offset"]

            # ── apply destination overrides if user set them ──────────
            override_key = (file_id, sheet_name or "")
            ov           = overrides.get(override_key, {})
            bq_dataset   = ov.get("target_dataset") or spec["bq_dataset"]
            bq_table     = ov.get("target_table")   or spec["bq_table"]

            try:
                # ── ensure target dataset ────────────────────────────
                _ensure_bq_dataset(bq, target_project, bq_dataset)

                # ── download + parse ─────────────────────────────────
                if file_type in ("csv", "tsv"):
                    raw = _download_drive_file(drive_svc, file_id)
                    df  = _parse_csv_tsv(raw, mime_type)

                elif file_type == "xlsx":
                    if file_id not in excel_raw_cache:
                        excel_raw_cache[file_id] = _download_drive_file(drive_svc, file_id)
                    all_sheets = _parse_excel(excel_raw_cache[file_id], h_offset)
                    df = all_sheets.get(sheet_name)
                    if df is None:
                        raise ValueError(f"Sheet {sheet_name!r} not found in {file_name!r}")
                else:
                    continue

                if df.empty:
                    print(f"[Drive] {file_name}/{sheet_name or ''} — empty, skipping")
                    continue

                # ── infer types + cast ───────────────────────────────
                type_map = _infer_types_from_df(df)
                df = _cast_df_columns(df, type_map)
                df = _coerce_dataframe_types(df, type_map)

                # ── load to BQ ───────────────────────────────────────
                bytes_written = _load_df_to_bq(
                    bq, df, target_project, bq_dataset, bq_table, type_map
                )
                row_count    = len(df)
                total_rows  += row_count
                total_bytes += bytes_written

                print(f"[Drive] ✓ {bq_dataset}.{bq_table}  "
                      f"{row_count} rows  {bytes_written:,} B")

                # ── update registry ──────────────────────────────────
                _upsert_drive_file_registry(
                    pg_conn_str, connection_id, file_id, f"https://drive.google.com/file/d/{file_id}/view",  # ← add this
                    file_name, file_type, spec["drive_parent_type"],
                    bq_dataset, bq_table, sheet_name, h_offset,
                    row_count, bytes_written,
                )
                tables_loaded.append(f"{bq_dataset}.{bq_table}")

            except Exception as file_exc:
                err = str(file_exc)
                print(f"[Drive] ✗ {file_name}/{sheet_name or ''}: {err}\n"
                      f"{traceback.format_exc()}")
                tables_failed.append({
                    "file":  file_name,
                    "sheet": sheet_name,
                    "error": err,
                })

    except Exception as exc:
        print(f"[extract_drive] FATAL: {exc}\n{traceback.format_exc()}")
        return {"status": "error", "message": str(exc)}, 500

    finally:
        end_time = datetime.now(timezone.utc)
        _log_run(
            pg_conn_str, connection_id,
            total_rows, total_bytes, None,
            "success" if not tables_failed else "partial",
            json.dumps(tables_failed) if tables_failed else None,
            start_time, end_time,
            dag_id="drive_extractor_cf",
        )

    return {
        "status":        "success" if not tables_failed else "partial",
        "tables_loaded": len(tables_loaded),
        "tables_failed": len(tables_failed),
        "total_rows":    total_rows,
        "total_bytes":   total_bytes,
        "loaded":        tables_loaded,
        "failed":        tables_failed,
        "message":       "OK" if not tables_failed else "Some files failed — see 'failed'",
    }, 200


def _handle_extract_drive_object(body: dict) -> tuple[dict, int]:
    """Extract one configured Drive file/worksheet to its staging table."""
    started_at = datetime.now(timezone.utc)
    pg_conn_str = body.get("pg_conn_str") or os.environ.get(_PG_CONN_STR_ENV, "")
    table_config_id = str(body.get("table_config_id") or "").strip()
    if not pg_conn_str or not table_config_id:
        return {
            "status": "error",
            "message": "table_config_id and pg_conn_str are required",
        }, 400

    rows_extracted = 0
    bytes_written = 0
    status = "error"
    error_message = None
    try:
        cfg, columns = _fetch_drive_table_config(pg_conn_str, table_config_id)
        if not cfg:
            return {
                "status": "error",
                "message": f"Drive table config {table_config_id!r} was not found",
            }, 404
        source_config = cfg.get("source_config") or {}
        file_id = str(source_config.get("drive_file_id") or "").strip()
        file_type = str(source_config.get("file_type") or "").strip().lower()
        mime_type = str(source_config.get("mime_type") or "").strip()
        sheet_name = source_config.get("sheet_name")
        header_offset = int(
            source_config.get("header_row_offset")
            if source_config.get("header_row_offset") is not None
            else cfg.get("header_row_offset") or 0
        )
        if not file_id:
            raise ValueError(
                "batch_table_config.source_config.drive_file_id is required for Drive extraction"
            )

        drive_service = _build_drive_service(cfg["secret_ref"])
        raw = _download_drive_file(drive_service, file_id)
        if file_type in {"csv", "tsv"}:
            df = _parse_csv_tsv(
                raw,
                mime_type or (
                    _DRIVE_MIME_TSV if file_type == "tsv" else _DRIVE_MIME_CSV
                ),
            )
        elif file_type in {"xlsx", "xls"}:
            worksheets = _parse_excel(raw, header_offset)
            df = worksheets.get(sheet_name)
            if df is None:
                raise ValueError(
                    f"Worksheet {sheet_name!r} is not present in Drive file {file_id!r}"
                )
        else:
            raise ValueError(f"Unsupported Drive file_type {file_type!r}")

        df.columns = [normalize_column_name(str(column)) for column in df.columns]
        type_map = {
            column["column_name"]: column.get("target_data_type") or "STRING"
            for column in columns
        }
        missing = sorted(set(type_map) - set(df.columns))
        if missing:
            raise ValueError(f"Configured Drive columns are missing from source: {missing}")
        df = _coerce_dataframe_types(df[list(type_map)], type_map)
        rows_extracted = len(df)
        bytes_written = _load_df_to_bq(
            _bq_client(),
            df,
            cfg["target_project"],
            cfg["target_staging_dataset"],
            cfg["target_staging_table"],
            type_map,
        )
        status = "success"
    except Exception as exc:
        error_message = str(exc)
        print(f"[extract_drive_object] ERROR: {exc}\n{traceback.format_exc()}")
    finally:
        _log_run(
            pg_conn_str,
            table_config_id,
            rows_extracted,
            bytes_written,
            None,
            status,
            error_message,
            started_at,
            datetime.now(timezone.utc),
            dag_id="drive_extractor_cf",
        )
    if status == "error":
        return {"status": "error", "message": error_message}, 500
    return {
        "status": "success",
        "rows_extracted": rows_extracted,
        "bytes_written": bytes_written,
    }, 200


# ─────────────────────────────────────────────────────────────
# Cloud Function entry point
# ─────────────────────────────────────────────────────────────

@functions_framework.http
def sheets_extractor(request: Request):
    """
    HTTP entry point — dispatches on action field.

    Sheets:
      discover_sheets   → list tabs
      discover_columns  → infer column types from a range
      extract (default) → full Sheets → BQ staging

    Drive:
      discover_folder   → preview BQ mapping, no side effects
      extract_drive     → full Drive folder → BQ, auto-creates datasets/tables

    """
    try:
        body = request.get_json(force=True) or {}
    except Exception:
        return json.dumps({"status": "error", "message": "Invalid JSON body"}), 400

    action = body.get("action", "extract").strip().lower()

    if action == "discover_sheets":
        result, code = _handle_discover_sheets(body)
    
    elif action == "discover_columns":
        result, code = _handle_discover_columns(body)
       
    elif action == "discover_folder":
        result, code = _handle_discover_folder(body)
    
    elif action == "extract_drive":
        result, code = _handle_extract_drive(body)

    elif action == "extract_drive_object":
        result, code = _handle_extract_drive_object(body)
    
    else:
        result, code = _handle_extract(body)

    # Default: extract
    return json.dumps(result), code
