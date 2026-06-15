from __future__ import annotations
from pydantic import BaseModel as _PydanticBase
import json
import logging
import os
from pathlib import Path
import re
import ipaddress
import subprocess
import sys
import threading
import time
from urllib.parse import quote, quote_plus, urlencode
from typing import Any, Dict, Optional
import uuid
import secrets
from datetime import datetime, timezone
import psycopg2
import psycopg2.extras
from psycopg2 import pool as _pg_pool
import pymysql
import pymysql.cursors
import requests
import ssl
import certifi

import jwt as pyjwt
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import google.auth
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery
from google.cloud import storage
from dotenv import load_dotenv
load_dotenv()
from google.api_core.exceptions import NotFound, Forbidden, GoogleAPICallError

from app.services.deployment_upserts import (
    insert_deployment,
    get_deployment_by_id,
    upsert_deployment_status,
)
from app.services.utils import (
    extract_sqs_queue_name,
    generate_env_id,
    generate_pipeline_id,
    generate_batch_job_id,
    get_connection,
    get_secret,
    upsert_secret,
    delete_secret,
)
from app.services.scheduler_manager import (
    get_pipeline_scheduler_info,
    set_scheduler_job_paused,
)
from batch.schema_evolution import (
    ConfiguredColumn,
    ConfiguredObject,
    SourceColumn,
    SourceObject,
    build_decision_matrix,
    normalize_column_name,
    resolve_schema_evolution_mode,
)

_sheets_client = None


def _get_sheets_client():
    global _sheets_client
    if _sheets_client is None:
        from app.clients.sheets_client import SheetsClient

        _sheets_client = SheetsClient()
    return _sheets_client


from app.models import (
    DeploymentRequest,
    DeploymentStatus,
    DeploymentStatusUpdateRequest,
    SinkValidationRequest,
    SourceValidationRequest,
    EnsureBucketRequest,
    SchemaApplyRequest,
    DeploymentInsertRequest,
    RollbackRequest,
    SignupRequest,
    LoginRequest,
    OAuthLoginRequest,
    UpdatePasswordRequest,
    LoginInfoResponse,
    AuthResponse,
    BatchTriggerRequest,
    BatchTriggerResponse,
    BatchTriggerStatusResponse,
    PipelineDetailResponse,   
    RunLogEntry,               
    DeploymentSummary, 
    BatchConnectionRequest,
    BatchConnectionResponse,
    BatchConnectionDestinationPatchRequest,
    BatchConnectorSummary,
    BatchRdbmsConnectorRequest,
    BatchRdbmsConnectorResponse,
    BatchGoogleSheetsConnectorRequest,
    BatchGoogleSheetsConnectorResponse,
    BatchGoogleDriveConnectorRequest,
    BatchGoogleDriveConnectorResponse,
    BatchPipelineConnectionRequest,
    BatchPipelineConnectionResponse,
    BatchJumpHostRequest,
    BatchJumpHostResponse,
    BatchJumpHostOptionsResponse,
    BatchJumpHostActionRequest,
    BatchManagedNetworkBootstrapRequest,
    BatchManagedNetworkBootstrapResponse,
    BatchConnectionTablesResponse,
    BatchConnectionColumnsResponse,
    BatchTableConfigColumnsResponse,
    ColumnEntry,
    ConflictEntry,
    TableConflictsResponse,
    TableConflictsRequest,
    BatchJobUpdateRequest,
    BatchJobUpdateResponse,
    BatchTableConfigPatchRequest,
    BatchTableConfigPatchResponse,
    BatchColumnConfigsRefreshRequest,
    BatchColumnConfigsRefreshResponse,
    BatchJobLookupResponse,
    BatchJobDetailResponse,
    BatchJobFinalizeRequest,
    BatchJobFinalizeResponse,
    BatchJobResponse,
    BatchJobTablesSyncRequest,
    BatchJobTablesSyncResponse,
    BatchJobsUpsertRequest,
    BatchJobsUpsertResponse,
    BatchJobSyncResult,
    BatchJobTableAssignmentResult,
    TableEntry,
    PipelineScheduleRequest,
    PipelineRuntimeControlRequest,
    PipelineUpdateRequest,
    PipelineUpdateResponse,
    DbSourceValidationRequest,
    ParseDDLRequest,
    EnsureBQTablesRequest,
    DagGenerateRequest,
    DagGenerateResponse,
    DagFileEntry,
    DagFilesResponse,
    BatchTableConfigsRequest,
    StopCloudRunRequest,
    PipelineConfig,
    DashboardPipelineCounts,
    DashboardRunStats,
    DashboardSummaryResponse,
    DashboardPipelineCounts,
    DashboardRunStats,
    DashboardDQHealth,
    PipelineHealthResponse,
    PipelineHealthLastRun,
    PipelineHealthRunStats7d,
    PipelineHealthDQHealth7d,
    PipelineHealthLastDeployed,
    OverallPipelineHealthResponse,
    UpdateDQRuleMappingRequest,
    UpdateDQRuleMappingResponse,
    DeleteDQRuleMappingResponse,
    DQMappingItem,      
    DQMappingsResponse, 
    CreateEnvironmentRequest,
    EnvironmentResponse,
    ListEnvironmentsResponse,
    ControlPlaneDeploymentManifest,
    ControlPlaneManifestUploadResponse,
    CreateDQMappingsRequest,
    ConnectorValidationRequest,
    SchemaRefreshResponse,
    BatchTableConfigValidateRequest,
    BatchTableConfigValidateResponse,
    DeployBQSPsRequest,
    DeployBQSPsResponse,
    BatchDestinationRequest,
    BatchDestinationResponse,
    PlatformConfigItem,
    PlatformConfigListResponse,
    PlatformConfigUpsertRequest,
    PlatformConfigUpsertResponse,
    PlatformConfigBulkUpsertRequest,
    PlatformConfigBulkUpsertResponse,
    PlatformConfigDeleteResponse,
    ControlPlaneRuntimeConfigItem,
    ControlPlaneRuntimeConfigListResponse,
    ControlPlaneRuntimeConfigBulkUpsertRequest,
    ControlPlaneRuntimeConfigBulkUpsertResponse,
    StreamingSourceRequest,
    StreamingSourceResponse,
    StreamingDestinationRequest,
    StreamingDestinationResponse,
    StreamingPipelineSinkRequest,
    StreamingPipelineSinkResponse,
    StreamingPipelineDraftRequest,
    StreamingPipelineDraftResponse,
    StreamingDedupePolicyRequest,
    StreamingDedupePolicyResponse,
    RbacPermissionsUpsertRequest,
    RbacCapabilitiesResponse,
    RbacRolesCapabilitiesResponse,
    RbacMyCapabilitiesResponse,
    PipelineRunCreateRequest,
    PipelineRunCreateResponse,
    MetricsTimeseries,
    MetricsSummary,
    PipelineMetricsResponse,
    ColumnConfigItem,
    SaveColumnsRequest,
    SaveColumnsResponse,
    BulkSaveColumnsRequest,
    BulkSaveColumnsResponse,
    BulkSaveColumnsResult,
    PipelineCostResponse,
    CostTimeseriesEntry,
    CostPrediction,
    CostActuals,
    GoogleSheetsConnectionRequest,
    GoogleSheetsConnectionResponse,
    GoogleSheetsDiscoverSheetsResponse,
    GoogleSheetsDiscoverColumnsResponse,
    GoogleSheetsTableConfigRequest,
    GoogleSheetsTableConfigResponse,
    GoogleSheetsColumnToggleRequest,
    GoogleSheetsColumnConfigItem,
    GoogleSheetsExtractRequest,
    GoogleSheetsExtractResponse,
    GoogleSheetsConnectionQuickRequest,
    GoogleSheetsQuickExtractResponse,
    GoogleDriveConnectionRequest,
    GoogleDriveConnectionResponse,
    GoogleDriveDiscoverFolderResponse,
    GoogleDriveFileDestinationPatchRequest,
    GoogleDriveExtractResponse,
    GoogleDriveConnectionRequest,
    GoogleDriveConnectionResponse,
    GoogleDriveDiscoverFolderResponse,
    GoogleDriveFileRegistryItem,
    GoogleDriveFileRegistryResponse,
    GoogleDriveFileToggleRequest,
    GoogleDriveExtractResponse,
    GoogleDriveFileDestinationPatchRequest,
)

from app.services.login_service import (
    hash_password,
    verify_password,
    create_password_user,
    upsert_oauth_user,
    upsert_okta_user,
    update_last_login,
    update_password,
    get_user_by_id,
    get_user_by_email_for_auth,
    create_access_token,
    decode_access_token,
)
from app.services.schema_manager import apply_control_plane_schema
from app.services.storage_manager import ensure_source_bucket, list_project_buckets
from app.services.terraform_manager import (
    PIPELINE_WORKSPACE,
    TERRAFORM_DIR,
    create_function_zip,
    ensure_terraform_available,
    generate_runtime_tfvars,
    force_replace_streaming_dataflow_job,
    read_terraform_output,
    run_terraform,
    run_terraform_destroy,
    runtime_tfvars_path,
    trigger_first_run_and_resume_scheduler,
    write_runtime_tfvars,
)
from app.services.validators import validate_bq_table, validate_pubsub_topic, validate_db_source, validate_sqs_queue, _parse_jdbc_url
from app.services.batch_db_connectivity import JumpHostConfig, SshTunnel, open_db_connection, parse_jdbc_url
from app.services.batch_jump_hosts import (
    bootstrap_managed_jump_host_network,
    generate_jump_host_ssh_keypair,
    get_jump_host_usage,
    load_jump_host_record,
    provision_jump_host,
    repair_jump_host_network,
    start_jump_host_instance,
    stop_jump_host_instance,
)

from app.services.cloud_run_manager import stop_cloud_run_service
from app.services.post_deploy_checks import CheckContext, run_post_deploy_checks
from app.services.test_runner import run_test_gate
from app.services.batch_trigger import (
    _airflow_headers,
    get_ondemand_dag_status,
    trigger_existing_dag,
    trigger_ondemand_dag,
)
from app.services.connector_validator import (
    validate_sqs_connector,
    validate_streaming_connector_by_type,
)
from app.services.inserts import (
    insert_audit_log,
    mark_pipeline_deleted,
    persist_pipeline_to_db,
    sync_streaming_bq_schema,
    upsert_streaming_connector,
    upsert_streaming_data_contract,
    upsert_pipeline,
    upsert_streaming_pipeline,
    upsert_streaming_pipeline_sink,
)
from app.services.dq_rule import get_dq_rules
from app.services.dq_rule_mapping import create_dq_mappings
from app.rbac_constants import ROUTE_PERMISSION_MAP
from functools import lru_cache

def _discover_repo_root() -> Path:
    env_root = os.getenv("REPO_ROOT")
    if env_root:
        resolved = Path(env_root).expanduser().resolve()
        if not (resolved / "scripts" / "bootstrap_streaming_control_plane.sh").exists():
            raise RuntimeError(
                "Invalid REPO_ROOT: expected scripts/bootstrap_streaming_control_plane.sh under repo root"
            )
        return resolved

    current = Path(__file__).resolve()
    for candidate in [current, *current.parents]:
        if (candidate / "scripts" / "bootstrap_streaming_control_plane.sh").exists() and (
            (candidate / "terraform").exists()
            or (candidate / "streaming" / "terraform").exists()
        ):
            return candidate
    raise RuntimeError("Could not discover repository root. Set REPO_ROOT explicitly.")


_REPO_ROOT = _discover_repo_root()
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

_BATCH_DAG_GENERATOR_ROOT = _REPO_ROOT / "batch" / "dag_generator"
if str(_BATCH_DAG_GENERATOR_ROOT) not in sys.path:
    sys.path.insert(0, str(_BATCH_DAG_GENERATOR_ROOT))

from batch.utilities.dag_discovery import discover_fks, discover_tables
from generate_dags import GenerateDagsInput, generate_dags  # type: ignore[import]

app = FastAPI(title="Streaming Deployment Orchestrator", version="0.1.0")
logger = logging.getLogger("uvicorn.error")

ssl_verify = os.environ.get("CF_SSL_VERIFY", "true").lower() != "false"


def _postgres_error_detail(exc: psycopg2.Error) -> tuple[int, str]:
    pgcode = getattr(exc, "pgcode", None)
    constraint = str(getattr(getattr(exc, "diag", None), "constraint_name", "") or "")

    if pgcode == "23503":
        if constraint.endswith("_env_id_fkey") or "env_id" in constraint:
            return (
                422,
                "Environment does not exist in the control-plane database. "
                "Sync the current environment with POST /api/v1/environments/ensure-current and retry.",
            )
        return 422, "Referenced resource does not exist or is no longer available."
    if pgcode == "23505":
        return 409, "A resource with the same unique key already exists."
    if pgcode == "23502":
        return 422, "A required field is missing for this operation."
    if pgcode == "23514":
        return 422, "Request violates a database check constraint."
    if pgcode == "22P02":
        return 422, "Request contains an invalid identifier or value format."
    if pgcode in {"42P01", "42703", "42883"}:
        return 500, "Control-plane database schema is out of date. Apply the latest schema and retry."
    return 500, "Database operation failed."


@app.exception_handler(psycopg2.IntegrityError)
async def _handle_postgres_integrity_error(_: Request, exc: psycopg2.IntegrityError) -> JSONResponse:
    status_code, detail = _postgres_error_detail(exc)
    logger.warning("postgres_integrity_error status=%s detail=%s error=%s", status_code, detail, exc)
    return JSONResponse(status_code=status_code, content={"detail": detail})


@app.exception_handler(psycopg2.OperationalError)
async def _handle_postgres_operational_error(_: Request, exc: psycopg2.OperationalError) -> JSONResponse:
    logger.exception("postgres_operational_error: %s", exc)
    return JSONResponse(
        status_code=503,
        content={"detail": "Control-plane database is unavailable. Check database connectivity and retry."},
    )


@app.exception_handler(psycopg2.Error)
async def _handle_postgres_error(_: Request, exc: psycopg2.Error) -> JSONResponse:
    status_code, detail = _postgres_error_detail(exc)
    logger.exception("postgres_error status=%s detail=%s error=%s", status_code, detail, exc)
    return JSONResponse(status_code=status_code, content={"detail": detail})


@app.exception_handler(ValueError)
async def _handle_value_error(_: Request, exc: ValueError) -> JSONResponse:
    logger.warning("request_value_error: %s", exc)
    return JSONResponse(status_code=422, content={"detail": str(exc)})


@app.exception_handler(Exception)
async def _handle_unexpected_error(_: Request, exc: Exception) -> JSONResponse:
    logger.exception("unexpected_api_error: %s", exc)
    return JSONResponse(status_code=500, content={"detail": "Internal server error. Check backend logs for details."})

DEFAULT_ALLOWED_ORIGINS = [
    "http://localhost:5173",
    "http://localhost:3000",
    "http://localhost:8080",
    "http://localhost:8081",
    "http://localhost:8000"
]
ALLOWED_ORIGINS_FILE = Path(__file__).parent / "config" / "allowed_origins.json"
TERRAFORM_DEPLOYMENTS_FILE = Path(__file__).parent / "state" / "terraform_deployments.json"
STATE_DIR = Path(__file__).parent / "state"
CONTROL_PLANE_MANIFESTS_DIR = STATE_DIR / "control_plane_manifests"
DEPLOYMENT_DEFAULTS_FILE = Path(__file__).parent / "config" / "deployment_defaults.json"
CONTROL_PLANE_TFVARS_FILE = TERRAFORM_DIR / "terraform.control-plane.auto.tfvars"
CONTROL_PLANE_WORKSPACE = os.getenv("TERRAFORM_CONTROL_PLANE_WORKSPACE", "control-plane")
RBAC_PERMISSIONS_FILE = Path(__file__).parent / "config" / "rbac_permissions.json"


def _normalize_batch_load_type(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().upper()
    return normalized or None


def _normalize_batch_schedule(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    if not normalized:
        return None
    if normalized.lower() == "once":
        return "@once"
    return normalized


def _batch_target_key(target_project: str, target_dataset: str, target_table: str) -> str:
    return f"{(target_project or '').strip()}.{(target_dataset or '').strip()}.{(target_table or '').strip()}".strip(".")


def _upsert_batch_target_state(
    db_conn,
    *,
    target_project: str,
    target_dataset: str | None,
    target_table: str,
    target_staging_dataset: str | None,
    target_staging_table: str | None,
    bootstrap_required: bool,
    bootstrap_table_config_id: str | None,
    bootstrap_status: str,
) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    target_key = _batch_target_key(target_project, target_dataset, target_table)
    resolved_bootstrap_status = bootstrap_status or ("pending" if bootstrap_required else "not_required")
    with db_conn.cursor() as cur:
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
                %s, %s, %s, %s, %s, %s, %s, %s::uuid, %s, %s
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
                bootstrap_satisfied_at = CASE
                    WHEN EXCLUDED.bootstrap_required THEN NULL
                    ELSE batch_target_state.bootstrap_satisfied_at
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


def _initialize_bootstrap_target_state_rows(db_conn, job_id: str) -> list[dict[str, str]]:
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT
                tc.table_config_id::text AS table_config_id,
                COALESCE(NULLIF(btrim(tc.target_project), ''), bd.target_project) AS target_project,
                COALESCE(NULLIF(btrim(tc.target_dataset), ''), bd.target_dataset) AS target_dataset,
                tc.target_table,
                COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work') AS target_staging_dataset,
                COALESCE(
                    NULLIF(btrim(tc.target_staging_table), ''),
                    COALESCE(NULLIF(btrim(tc.target_staging_dataset), ''), 'work') || '_' || tc.target_table || '_stg'
                ) AS target_staging_table
            FROM batch_table_config tc
            JOIN batch_job bj ON bj.job_id = tc.job_id
            JOIN batch_connection bc ON bc.connection_id = tc.connection_id
            LEFT JOIN batch_destination bd ON bd.destination_id = bc.destination_id
            WHERE tc.job_id = %s::uuid
              AND tc.active = TRUE
              AND tc.load_type = 'FULL_LOAD'
              AND COALESCE(tc.schedule, bj.schedule) = '@once'
            ORDER BY target_project, target_dataset, tc.target_table
            """,
            (job_id,),
        )
        rows = [dict(r) for r in cur.fetchall()]

    for row in rows:
        _upsert_batch_target_state(
            db_conn,
            target_project=row["target_project"],
            target_dataset=row["target_dataset"],
            target_table=row["target_table"],
            target_staging_dataset=row["target_staging_dataset"],
            target_staging_table=row["target_staging_table"],
            bootstrap_required=True,
            bootstrap_table_config_id=row["table_config_id"],
            bootstrap_status="pending",
        )
    return rows


def _trigger_bootstrap_full_load_dags(
    *,
    dag_ids: list[str],
    triggered_by: str,
) -> list[str]:
    triggered: list[str] = []
    for dag_id in dag_ids:
        if "_full_load_once_" not in dag_id:
            continue
        trigger_existing_dag(
            dag_id,
            triggered_by=triggered_by,
            conf={"bootstrap_trigger": True},
        )
        triggered.append(dag_id)
    return triggered


def load_allowed_origins() -> list[str]:
    if not ALLOWED_ORIGINS_FILE.exists():
        return DEFAULT_ALLOWED_ORIGINS

    try:
        data = json.loads(ALLOWED_ORIGINS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return DEFAULT_ALLOWED_ORIGINS

    if not isinstance(data, list):
        return DEFAULT_ALLOWED_ORIGINS

    origins = [origin for origin in data if isinstance(origin, str) and origin.strip()]
    return origins or DEFAULT_ALLOWED_ORIGINS


app.add_middleware(
    CORSMiddleware,
    allow_origins=load_allowed_origins(),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["Content-Disposition", "X-Control-Plane-Manifest-Source"],
)


@app.middleware("http")
async def log_requests(request, call_next):
    origin = request.headers.get("origin")
    acr_method = request.headers.get("access-control-request-method")
    acr_headers = request.headers.get("access-control-request-headers")

    response = await call_next(request)
    allow_origin = response.headers.get("access-control-allow-origin")

    logger.info(
        "method=%s path=%s status=%s origin=%s acr_method=%s acr_headers=%s allow_origin=%s",
        request.method,
        request.url.path,
        response.status_code,
        origin,
        acr_method,
        acr_headers,
        allow_origin,
    )
    return response


# Public paths that do NOT require authentication
_AUTH_WHITELIST: tuple[str, ...] = (
    "/health",
    "/api/v1/auth/",   # login, signup, oauth
    "/docs",
    "/openapi.json",
    "/redoc",
)

# ── Okta configuration (from environment variables) ───────────────────────
OKTA_ISSUER   = os.getenv("OKTA_ISSUER", "").strip()
OKTA_JWKS_URL = os.getenv("OKTA_JWKS_URL", f"{OKTA_ISSUER}/v1/keys").strip()
OKTA_AUDIENCE = os.getenv("OKTA_AUDIENCE", "api://default").strip()

RBAC_PERMISSIONS_FILE = Path(__file__).parent / "config" / "rbac_permissions.json"


# ── RBAC permissions loader ───────────────────────────────────────────────
def _load_rbac_permissions() -> dict[str, set[str]]:
    """
    Reads rbac_permissions.json once at startup.
    Returns { "developer": {"pipeline.read", ...}, "viewer": {...} }
    """
    if not RBAC_PERMISSIONS_FILE.exists():
        logger.warning("rbac_permissions.json not found, all roles will have no capabilities")
        return {}
    try:
        data = json.loads(RBAC_PERMISSIONS_FILE.read_text(encoding="utf-8"))
        return {
            entry["role"]: set(entry["capabilities"])
            for entry in data
            if isinstance(entry, dict) and "role" in entry
        }
    except Exception as exc:
        logger.error("Failed to load RBAC permissions: %s", exc)
        return {}


# Loaded once at startup, lives in memory
_RBAC_ROLE_CAPABILITIES: dict[str, set[str]] = _load_rbac_permissions()
_OKTA_SKIP_GROUPS = {"everyone", "Everyone"}

def _extract_role_from_token(payload: dict) -> str:
    """
    Extracts role from Okta token claims.
    
    Preferred token shape: { "role": "admin" }
    Group fallback shape: { "groups": ["Everyone", "developer"] }
    """
    role = (payload.get("role") or "").lower().strip()
    if role:
        return role

    groups: list = payload.get("groups") or []
    for group in groups:
        if group in _OKTA_SKIP_GROUPS:
            continue
        return group.lower().strip()
    return ""


def _resolve_okta_policy_id_for_groups(db_conn, groups: list[Any], env_id: str | None = None) -> str | None:
    group_names = [
        str(group).strip()
        for group in groups
        if str(group).strip() and str(group).strip() not in _OKTA_SKIP_GROUPS
    ]
    if not group_names:
        return None
    with db_conn.cursor() as cur:
        if env_id:
            cur.execute(
                """
                SELECT policy_id::text
                FROM okta_group_policy
                WHERE env_id = %s::uuid
                  AND okta_group_name = ANY(%s)
                ORDER BY array_position(%s, okta_group_name)
                LIMIT 1
                """,
                (env_id, group_names, group_names),
            )
        else:
            cur.execute(
                """
                SELECT policy_id::text
                FROM okta_group_policy
                WHERE okta_group_name = ANY(%s)
                ORDER BY array_position(%s, okta_group_name)
                LIMIT 1
                """,
                (group_names, group_names),
            )
        row = cur.fetchone()
    return row[0] if row else None

# ── Okta token helpers ────────────────────────────────────────────────────
@lru_cache(maxsize=1)
def _get_okta_jwks_client():
    """
    Uses certifi certificate bundle to verify Okta SSL.
    Fixes SSL issues on Mac/Linux local development.
    """
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    return pyjwt.PyJWKClient(
        OKTA_JWKS_URL,
        ssl_context=ssl_context,
    )


def _decode_okta_access_token(token: str) -> dict:
    """
    Verifies and decodes Okta access token.
    Checks: signature, expiry, audience, issuer.
    Returns payload with role, sub, email etc.
    Raises pyjwt exceptions on failure — caught in middleware.
    """
    jwks_client = _get_okta_jwks_client()
    signing_key = jwks_client.get_signing_key_from_jwt(token)
    payload = pyjwt.decode(
        token,
        signing_key.key,
        algorithms=["RS256"],
        audience=OKTA_AUDIENCE,
        issuer=OKTA_ISSUER,
    )
    logger.info("Okta token payload: %s", payload)
    return payload


def _is_okta_token(token: str) -> bool:
    """
    Peeks at JWT header without verifying signature.
    RS256 = Okta token
    HS256 = internal JWT (Google users)
    """
    try:
        header = pyjwt.get_unverified_header(token)
        return header.get("alg") == "RS256"
    except Exception:
        return False


# ── Single combined Auth + RBAC middleware ────────────────────────────────
@app.middleware("http")
async def authenticate_request(request, call_next):
    """
    Handles auth and RBAC in one middleware.

    Token types:
    - Okta (RS256)    → verified via Okta public JWKS → RBAC checked
    - Google (HS256)  → verified via our secret key   → RBAC bypassed for now
    """
    path   = request.url.path
    method = request.method

    # Skip auth for OPTIONS preflight and whitelisted paths (login, docs etc.)
    if method == "OPTIONS" or any(path.startswith(p) for p in _AUTH_WHITELIST):
        return await call_next(request)

    if not path.startswith("/api/"):
        return await call_next(request)

    # Pytest: skip real auth, inject stub user
    if _is_pytest_runtime():
        request.state.user = {
            "sub":        "pytest-user",
            "email":      "pytest@example.com",
            "login_type": "test",
            "role":       "admin",
        }
        return await call_next(request)

    # Extract Bearer token
    authorization = request.headers.get("Authorization", "")
    parts = authorization.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return JSONResponse(
            status_code=401,
            content={"detail": "Missing or invalid Authorization header"},
        )

    token = parts[1]

    # ── Decode based on token type ────────────────────────────────────
    if _is_okta_token(token):
        # Okta access token — RS256, verified with Okta public keys
        try:
            payload = _decode_okta_access_token(token)
            payload["login_type"] = "okta"
            # Extract role from groups claim
            role = _extract_role_from_token(payload)
            payload["role"] = role
            logger.info("Extracted role from Okta token: role=%s groups=%s", role, payload.get("groups"))
        except pyjwt.ExpiredSignatureError:
            logger.warning("Okta token expired")
            return JSONResponse(
                status_code=401,
                content={"detail": "Okta token expired. Please login again."}
            )
        except pyjwt.InvalidTokenError as exc:
            logger.warning("Invalid Okta token: %s", exc)
            return JSONResponse(
                status_code=401,
                content={"detail": f"Invalid Okta token: {exc}"}
            )
        except Exception as exc:
            logger.error("Okta token decode failed: %s", exc, exc_info=True)
            return JSONResponse(
                status_code=401,
                content={"detail": "Could not verify Okta token"}
            )
    else:
        # Internal JWT — HS256, used for Google login users
        try:
            payload = decode_access_token(token)
        except pyjwt.ExpiredSignatureError:
            return JSONResponse(
                status_code=401,
                content={"detail": "Token expired. Please login again."}
            )
        except pyjwt.InvalidTokenError:
            return JSONResponse(
                status_code=401,
                content={"detail": "Invalid token"}
            )

    request.state.user = payload

    # ── RBAC CHECK ────────────────────────────────────────────────────
    login_type = (payload.get("login_type") or "").lower().strip()

    # Google users bypass RBAC for now
    if login_type == "google":
        logger.info(
            "RBAC - bypassing for google user=%s path=%s",
            payload.get("sub"), path,
        )
        return await call_next(request)

    # Only check routes that are in the permission map
    required_capability = ROUTE_PERMISSION_MAP.get((method, path))
    if required_capability is None:
        # Route not in map → allow through
        return await call_next(request)

    role: str = (payload.get("role") or "").lower().strip()

    logger.info(
        "RBAC - user=%s login_type=%s role=%s required=%s path=%s",
        payload.get("sub"), login_type, role, required_capability, path,
    )

    if not role:
        return JSONResponse(
            status_code=403,
            content={"detail": "Role not found in token. Contact your admin."},
        )

    allowed_capabilities = _RBAC_ROLE_CAPABILITIES.get(role, set())

    if required_capability not in allowed_capabilities:
        logger.warning(
            "rbac_denied user=%s role=%s required=%s path=%s",
            payload.get("sub"), role, required_capability, path,
        )
        return JSONResponse(
            status_code=403,
            content={
                "detail": f"Access denied. Role '{role}' does not have '{required_capability}' permission."
            },
        )
    # ── END RBAC ──────────────────────────────────────────────────────

    return await call_next(request)


_STATUS_STORE: dict[str, DeploymentStatus] = {}
_PROJECT_DEPLOY_LOCK_GUARD = threading.Lock()
_PROJECT_DEPLOY_LOCKS: set[str] = set()
_CONFIG_CACHE_LOCK = threading.Lock()
_CONFIG_CACHE_TTL_SECONDS = max(1, int(os.getenv("CONFIG_CACHE_TTL_SECONDS", "60")))
_PLATFORM_CONFIG_CACHE: dict[str, Any] = {"expires_at": 0.0, "values": {}}
_CONTROL_PLANE_RUNTIME_CONFIG_CACHE: dict[str, tuple[float, dict[str, str]]] = {}

_BATCH_PLATFORM_DEFAULTS: dict[str, Any] = {
    "dataflow_region": "us-central1",
    "machine_type": "n2-standard-4",
    "num_workers": 2,
    "max_workers": 10,
    "small_table_threshold_bytes": 1073741824,
    "size_history_window": 4,
    "size_downgrade_safety_factor": 0.8,
}
_BATCH_PLATFORM_CONFIG_KEYS: dict[str, tuple[str, ...]] = {
    "service_account": ("batch_service_account_email",),
    "dataflow_region": ("batch_dataflow_region",),
    "temp_bucket": ("batch_temp_bucket", "dataflow_staging_bucket"),
    "dataflow_template_gcs_path": ("batch_dataflow_template_gcs_path",),
    "subnetwork": ("batch_subnetwork",),
    "machine_type": ("batch_machine_type",),
    "num_workers": ("batch_num_workers",),
    "max_workers": ("batch_max_workers",),
    "small_table_threshold_bytes": ("batch_small_table_threshold_bytes",),
    "size_history_window": ("batch_size_history_window",),
    "size_downgrade_safety_factor": ("batch_size_downgrade_safety_factor",),
}
_PLATFORM_CONFIG_ALLOWED_TYPES = {"string", "url", "resource_id", "email", "json"}
_PLATFORM_CONFIG_TYPE_ALIASES = {
    "int": "string",
    "integer": "string",
    "number": "string",
    "float": "string",
    "bool": "string",
    "boolean": "string",
}


def _normalize_platform_config_type(config_type: str | None) -> str:
    normalized_type = str(config_type or "").strip().lower() or "string"
    normalized_type = _PLATFORM_CONFIG_TYPE_ALIASES.get(normalized_type, normalized_type)
    return normalized_type if normalized_type in _PLATFORM_CONFIG_ALLOWED_TYPES else "string"


def _get_required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def _resolve_gcp_project_id(explicit_project_id: str | None = None) -> str:
    return (
        explicit_project_id
        or os.getenv("BACKEND_GCP_PROJECT_ID")
        or os.getenv("GCP_PROJECT_ID")
        or ""
    ).strip()


def _invalidate_platform_config_cache() -> None:
    with _CONFIG_CACHE_LOCK:
        _PLATFORM_CONFIG_CACHE["expires_at"] = 0.0
        _PLATFORM_CONFIG_CACHE["values"] = {}


def _invalidate_control_plane_runtime_config_cache(env_id: str | None = None) -> None:
    with _CONFIG_CACHE_LOCK:
        if env_id:
            _CONTROL_PLANE_RUNTIME_CONFIG_CACHE.pop(env_id, None)
        else:
            _CONTROL_PLANE_RUNTIME_CONFIG_CACHE.clear()


def _read_tfvars_value(file_path: Path, key: str) -> str | None:
    if not file_path.exists():
        return None
    pattern = re.compile(rf"^{re.escape(key)}\s*=\s*\"?([^\"]+)\"?\s*$")
    try:
        for line in file_path.read_text(encoding="utf-8").splitlines():
            match = pattern.match(line.strip())
            if match:
                value = match.group(1).strip()
                return value or None
    except Exception:
        return None
    return None


def _upsert_tfvars_literal(file_path: Path, key: str, rendered_value: str) -> None:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    lines = file_path.read_text(encoding="utf-8").splitlines() if file_path.exists() else []
    pattern = re.compile(rf"^\s*{re.escape(key)}\s*=")
    output: list[str] = []
    replaced = False
    for line in lines:
        if pattern.match(line):
            if not replaced:
                output.append(f"{key} = {rendered_value}")
                replaced = True
            continue
        output.append(line)
    if not replaced:
        if output and output[-1].strip():
            output.append("")
        output.append(f"{key} = {rendered_value}")
    file_path.write_text("\n".join(output) + "\n", encoding="utf-8")


def _upsert_tfvars_string(file_path: Path, key: str, value: str) -> None:
    _upsert_tfvars_literal(file_path, key, json.dumps(str(value or "")))


def _run_control_plane_gateway_apply() -> str | None:
    ensure_terraform_available()
    subprocess.run(["terraform", "init"], cwd=TERRAFORM_DIR, check=True)
    workspace_select = subprocess.run(
        ["terraform", "workspace", "select", CONTROL_PLANE_WORKSPACE],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    if workspace_select.returncode != 0:
        subprocess.run(["terraform", "workspace", "new", CONTROL_PLANE_WORKSPACE], cwd=TERRAFORM_DIR, check=True)

    targets = [
        "-target=google_project_service.apis",
        "-target=google_project_iam_member.orchestrator_required_roles",
        "-target=google_service_account.api_gateway_sa",
        "-target=google_service_account_iam_member.deployer_act_as_api_gateway_sa",
        "-target=google_service_account_iam_member.orchestrator_act_as_api_gateway_sa",
        "-target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming",
        "-target=google_cloud_run_v2_service_iam_member.gateway_invoker_alerting",
        "-target=google_cloud_run_v2_service_iam_member.gateway_invoker_small_extractor",
        "-target=google_api_gateway_api.platform",
        "-target=google_api_gateway_api_config.platform",
        "-target=google_api_gateway_gateway.platform",
    ]
    apply_proc = subprocess.run(
        [
            "terraform",
            "apply",
            "-auto-approve",
            f"-var-file={CONTROL_PLANE_TFVARS_FILE.name}",
            *targets,
        ],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    if apply_proc.returncode != 0:
        output = (apply_proc.stderr or apply_proc.stdout or "").strip()
        raise RuntimeError(f"API Gateway refresh failed: {output[-2000:]}")

    output_proc = subprocess.run(
        ["terraform", "output", "-raw", "api_gateway_url"],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    gateway_url = output_proc.stdout.strip() if output_proc.returncode == 0 else ""
    return gateway_url or None


def _refresh_api_gateway_for_streaming_function(
    *,
    deployment_payload: DeploymentRequest,
    function_url: str | None,
) -> str | None:
    if not CONTROL_PLANE_TFVARS_FILE.exists():
        return None
    if (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "deploy_api_gateway") or "").lower() != "true":
        return None
    if not (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "api_gateway_region") or "").strip():
        logger.warning("api_gateway_region missing in control-plane tfvars; skipping gateway streaming route update")
        return None

    resolved_url = (function_url or "").strip()
    if not resolved_url:
        project_id = (deployment_payload.project_id or "").strip()
        location = (deployment_payload.location or deployment_payload.region or "").strip()
        function_name = (deployment_payload.function_name or "").strip()
        if project_id and location and function_name:
            resolved_url = f"https://{location}-{project_id}.cloudfunctions.net/{function_name}"
    if not resolved_url:
        logger.warning("Streaming function URL could not be resolved; skipping gateway route update")
        return None

    _upsert_tfvars_string(CONTROL_PLANE_TFVARS_FILE, "function_name", deployment_payload.function_name or "")
    _upsert_tfvars_string(CONTROL_PLANE_TFVARS_FILE, "api_gateway_streaming_cf_url", resolved_url)
    _upsert_tfvars_literal(CONTROL_PLANE_TFVARS_FILE, "deploy_pipeline", "false")
    _upsert_tfvars_literal(CONTROL_PLANE_TFVARS_FILE, "deploy_api_gateway", "true")
    return _run_control_plane_gateway_apply()


def _resolve_shared_streaming_function_name(fallback: str) -> str:
    return (
        (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "function_name") or "").strip()
        or fallback
    )


def _resolve_shared_streaming_function_url(
    *,
    project_id: str,
    location: str,
    function_name: str,
    latest_project_metadata: dict[str, Any] | None = None,
) -> str:
    metadata = latest_project_metadata or {}
    terraform_outputs = metadata.get("terraform_outputs")
    if isinstance(terraform_outputs, dict):
        output_url = str(terraform_outputs.get("function_http_url") or "").strip()
        if output_url:
            return output_url

    direct_metadata_url = str(metadata.get("function_http_url") or "").strip()
    if direct_metadata_url:
        return direct_metadata_url

    tfvars_url = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "api_gateway_streaming_cf_url") or "").strip()
    if tfvars_url:
        return tfvars_url

    if project_id and location and function_name:
        return f"https://{location}-{project_id}.cloudfunctions.net/{function_name}"
    return ""


def _streaming_pipeline_resource_name(pipeline_id: str, fallback: str) -> str:
    compact_id = (pipeline_id or "").replace("-", "").strip()
    if compact_id:
        return f"pipeline-{compact_id[:32]}"
    return fallback


def _resolve_streaming_scheduler_target_uri(
    shared_function_url: str,
    *,
    latest_project_metadata: dict[str, Any] | None = None,
) -> str:
    metadata = latest_project_metadata or {}
    terraform_outputs = metadata.get("terraform_outputs")
    metadata_gateway_url = ""
    if isinstance(terraform_outputs, dict):
        metadata_gateway_url = str(terraform_outputs.get("api_gateway_url") or "").strip()
    if not metadata_gateway_url:
        metadata_gateway_url = str(metadata.get("api_gateway_url") or "").strip()
    api_gateway_url = (
        _get_platform_config_value("api_gateway_url")
        or metadata_gateway_url
        or (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "api_gateway_url") or "").strip()
    )
    if api_gateway_url:
        return f"{api_gateway_url.rstrip('/')}/streaming/poll"
    return (shared_function_url or "").strip()


def _normalize_optional_config_value(value: str | None) -> str:
    normalized = (value or "").strip()
    return "" if normalized.lower() == "null" else normalized


def _resolve_composer_environment_name(terraform_outputs: dict[str, str] | None = None) -> str:
    return (
        _normalize_optional_config_value((terraform_outputs or {}).get("composer_environment_name"))
        or _normalize_optional_config_value(os.getenv("COMPOSER_ENVIRONMENT_NAME"))
        or _normalize_optional_config_value(
            _read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "existing_composer_environment_name")
        )
        or _normalize_optional_config_value(
            _read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "composer_environment_name")
        )
    )


def _resolve_composer_dags_bucket(terraform_outputs: dict[str, str] | None = None) -> str:
    return (
        _normalize_optional_config_value((terraform_outputs or {}).get("composer_dags_bucket"))
        or _normalize_optional_config_value(os.getenv("COMPOSER_DAGS_BUCKET")).rstrip("/")
    )


def _normalize_gcs_bucket_name(value: str | None) -> str:
    normalized = _normalize_optional_config_value(value).rstrip("/")
    if normalized.startswith("gs://"):
        normalized = normalized[5:]
    bucket, _, _prefix = normalized.partition("/")
    return bucket.strip()


def _resolve_control_plane_source_bucket() -> str:
    return (
        _normalize_gcs_bucket_name(_get_platform_config_value("cf_source_bucket"))
        or _normalize_gcs_bucket_name(_get_platform_config_value("dataflow_staging_bucket"))
        or _normalize_gcs_bucket_name(_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "source_bucket_name"))
        or _normalize_gcs_bucket_name(os.getenv("SOURCE_BUCKET_NAME"))
    )


def _resolve_composer_airflow_url(terraform_outputs: dict[str, str] | None = None) -> str:
    return (
        _normalize_optional_config_value((terraform_outputs or {}).get("composer_airflow_url")).rstrip("/")
        or _normalize_optional_config_value(os.getenv("COMPOSER_AIRFLOW_URL")).rstrip("/")
    )


def _resolve_default_terraform_region() -> str:
    env_region = (os.getenv("BACKEND_TERRAFORM_REGION") or os.getenv("TERRAFORM_REGION") or "").strip()
    if env_region:
        return env_region
    tfvars_region = _read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "region")
    if tfvars_region:
        return tfvars_region
    return "asia-south1"


def _is_truthy(value: str | None) -> bool:
    return (value or "").strip().lower() in {"1", "true", "yes", "y", "on"}


def _use_public_sql_ip_mode() -> bool:
    if _is_truthy(os.getenv("USE_PUBLIC_SQL_IP")):
        return True
    return (os.getenv("RUN_MODE") or "").strip().lower() == "local"


def _is_pytest_runtime() -> bool:
    return "PYTEST_CURRENT_TEST" in os.environ


def _resolve_cloudsql_public_ip(project_id: str, instance_name: str) -> str | None:
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    session = AuthorizedSession(credentials)
    url = f"https://sqladmin.googleapis.com/sql/v1beta4/projects/{project_id}/instances/{instance_name}"
    response = session.get(url, timeout=20)
    if response.status_code >= 400:
        snippet = response.text[:500] if response.text else ""
        raise RuntimeError(
            f"Failed to resolve Cloud SQL public IP (status={response.status_code}) for instance "
            f"'{instance_name}': {snippet}"
        )

    payload = response.json() if response.content else {}
    addresses = payload.get("ipAddresses") if isinstance(payload, dict) else None
    if not isinstance(addresses, list):
        return None

    for entry in addresses:
        if not isinstance(entry, dict):
            continue
        addr = str(entry.get("ipAddress") or "").strip()
        if not addr:
            continue
        try:
            parsed = ipaddress.ip_address(addr)
        except ValueError:
            continue
        if not parsed.is_private:
            return addr
    return None


def _resolve_pipeline_network_settings(
    *,
    project_id: str,
    pipeline_prefix: str,
    request_vpc_name: str | None,
    request_subnet_name: str | None,
    request_subnet_cidr: str | None,
) -> tuple[str, str, str]:
    tfvars_project_id = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "project_id") or "").strip()
    tfvars_vpc_name = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "vpc_name") or "").strip()
    tfvars_subnet_name = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "subnet_name") or "").strip()
    tfvars_subnet_cidr = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "subnet_cidr") or "").strip()

    use_tfvars_network = bool(tfvars_project_id and tfvars_project_id == project_id)

    default_vpc_name = f"vpc-{pipeline_prefix}"
    default_subnet_name = f"subnet-{pipeline_prefix}"
    default_subnet_cidr = "10.10.0.0/24"

    vpc_name = (request_vpc_name or "").strip()
    subnet_name = (request_subnet_name or "").strip()
    subnet_cidr = (request_subnet_cidr or "").strip()

    if not vpc_name:
        vpc_name = tfvars_vpc_name if use_tfvars_network and tfvars_vpc_name else default_vpc_name
    if not subnet_name:
        subnet_name = (
            tfvars_subnet_name if use_tfvars_network and tfvars_subnet_name else default_subnet_name
        )
    if not subnet_cidr:
        subnet_cidr = (
            tfvars_subnet_cidr if use_tfvars_network and tfvars_subnet_cidr else default_subnet_cidr
        )

    return (
        _sanitize_resource_name(vpc_name)[:63] or default_vpc_name,
        _sanitize_resource_name(subnet_name)[:63] or default_subnet_name,
        subnet_cidr,
    )


def _sanitize_secret_id(value: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]+", "-", value).strip("-_")


def _sanitize_resource_name(value: str) -> str:
    return re.sub(r"[^a-z0-9-]+", "-", value.lower()).strip("-")


def _streaming_display_name_part(value: str | None, fallback: str = "connector") -> str:
    sanitized = re.sub(r"[^A-Za-z0-9]+", "-", (value or "").strip()).strip("-")
    return sanitized[:48] or fallback


def _short_project_suffix(project_id: str, width: int = 12) -> str:
    sanitized = _sanitize_resource_name(project_id)
    return (sanitized[:width] or "project")


def _compact_project_prefix(project_id: str, max_len: int = 14) -> str:
    sanitized = _sanitize_resource_name(project_id)
    parts = [part for part in sanitized.split("-") if part]
    if not parts:
        return "project"
    compact = "-".join(part[:3] for part in parts[:3])
    compact = re.sub(r"-+", "-", compact).strip("-")
    return (compact[:max_len] or "project")


def _short_deployment_suffix(deployment_id: str, width: int = 8) -> str:
    sanitized = _sanitize_resource_name(deployment_id)
    if sanitized:
        return sanitized[-width:]
    return uuid.uuid4().hex[:width]


def _derive_project_prefix(project_id: str, explicit_prefix: str | None = None) -> str:
    candidate = (explicit_prefix or "").strip()
    if candidate:
        sanitized = _sanitize_resource_name(candidate)
        if sanitized:
            return sanitized[:14]
    return _compact_project_prefix(project_id, max_len=14)


def _derive_pipeline_prefix(project_prefix: str, explicit_prefix: str | None = None) -> str:
    candidate = (explicit_prefix or "").strip()
    if candidate:
        sanitized = _sanitize_resource_name(candidate)
        if sanitized:
            return sanitized[:18]
    return f"{project_prefix[:12]}-pipe"


def _stable_pipeline_id(project_id: str, pipeline_prefix: str, pipeline_name: str = "default-pipeline") -> str:
    # Delegates to the canonical utility so the formula is never duplicated.
    return generate_pipeline_id(project_id, pipeline_prefix, pipeline_name)


def _resolve_existing_pipeline_id(project_id: str, pipeline_name: str = "default-pipeline") -> str | None:
    if not _has_db_connection_config():
        return None

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.pipeline_id::text
                FROM pipelines p
                JOIN environments e ON e.env_id = p.env_id
                WHERE e.gcp_project_id = %s
                  AND p.name = %s
                ORDER BY p.updated_at DESC NULLS LAST
                LIMIT 1
                """,
                (project_id, pipeline_name),
            )
            row = cur.fetchone()
            if row and row[0]:
                return str(row[0])
    except Exception as exc:
        logger.warning("Failed to resolve existing pipeline_id for project %s: %s", project_id, exc)
    finally:
        if db_conn is not None:
            try:
                release_db_connection(db_conn)
            except Exception:
                pass
    return None


def _load_streaming_pipeline_connector_ids(db_conn, pipeline_id: str | None) -> dict[str, str | None]:
    ids: dict[str, str | None] = {
        "source_connector_id": None,
        "pubsub_connector_id": None,
        "bq_connector_id": None,
    }
    if not pipeline_id:
        return ids

    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT source_connector_id::text
            FROM streaming_pipelines
            WHERE pipeline_id = %s::uuid
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()
        if row:
            ids["source_connector_id"] = row[0]

        cur.execute(
            """
            SELECT sink_type, connector_id::text
            FROM streaming_pipeline_sinks
            WHERE pipeline_id = %s::uuid
              AND enabled = TRUE
            """,
            (pipeline_id,),
        )
        for sink_type, connector_id in cur.fetchall():
            if sink_type == "pubsub":
                ids["pubsub_connector_id"] = connector_id
            elif sink_type == "bigquery_storage_write":
                ids["bq_connector_id"] = connector_id
    return ids


def _normalize_sink_transformations(transformations: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(transformations, dict):
        return {}
    normalized = dict(transformations)
    if "apply_flattening" in normalized:
        normalized["apply_flattening"] = bool(normalized.get("apply_flattening"))
    return normalized


def _resolve_deployment_id_for_pipeline(pipeline_id: str) -> str | None:
    """
    Return the latest SUCCEEDED deployment_id for a pipeline_id.

    Resolution order:
      1. DB  — deployments table (authoritative, handles multi-deployment history)
    """
    # ── 1. DB lookup ──────────────────────────────────────────────────────
    if _has_db_connection_config() or _is_pytest_runtime():
        db_conn = None
        try:
            db_conn = get_db_connection()
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT deployment_id::text
                    FROM   deployments
                    WHERE  pipeline_id = %s
                      AND  status      = 'SUCCEEDED'
                    ORDER  BY started_at DESC NULLS LAST
                    LIMIT  1
                    """,
                    (pipeline_id,),
                )
                row = cur.fetchone()
                if row and row[0]:
                    return str(row[0])
        except Exception as exc:
            logger.warning(
                "DB deployment lookup failed for pipeline_id=%s: %s", pipeline_id, exc
            )
        finally:
            if db_conn is not None:
                release_db_connection(db_conn)

    return None 
def _sanitize_pg_identifier(value: str, max_len: int = 63) -> str:
    cleaned = re.sub(r"[^a-z0-9_]+", "_", value.lower()).strip("_")
    if not cleaned:
        cleaned = "pipeline"
    if cleaned[0].isdigit():
        cleaned = f"p_{cleaned}"
    return cleaned[:max_len]


def _sanitize_sql_instance_name(value: str, max_len: int = 98) -> str:
    cleaned = _sanitize_resource_name(value)
    if not cleaned:
        cleaned = "pipeline-pg"
    if not cleaned[0].isalpha():
        cleaned = f"p-{cleaned}"
    return cleaned[:max_len]


def _format_name_template(template: str, **kwargs: str) -> str:
    try:
        return template.format(**kwargs)
    except KeyError as exc:
        missing = str(exc).strip("'")
        raise RuntimeError(f"Invalid deployment defaults template '{template}': missing key {missing}") from exc


def _load_deployment_defaults() -> dict[str, Any]:
    fallback: dict[str, Any] = {
        "terraform_deployer_member_env_var": "TERRAFORM_DEPLOYER_MEMBER",
        "source_object_name": "artifacts/code.zip",
        "source_zip_path": "../streaming/export/code.zip",
        "scheduler": {
            "enabled": True,
            "paused": True,
            "cron": "*/25 * * * *",
            "timezone": "Etc/UTC",
            "job_name_template": "{pipeline_prefix}-event-streaming-platform-job-{deployment_suffix}",
        },
        "runtime": {
            "function_name_template": "{pipeline_prefix}-event-streaming-platform-fn",
        },
        "control_plane": {
            "orchestrator_service_name_template": "orchestrator-{pipeline_prefix}",
            "orchestrator_service_name": "streaming-orchestrator",
        },
        "database": {
            "instance_name_template": "{pipeline_prefix}-pg",
            "name_template": "{pipeline_prefix}_{project_suffix}_db",
            "user_template": "{pipeline_prefix}_{project_suffix}_user",
        },
    }

    if not DEPLOYMENT_DEFAULTS_FILE.exists():
        return fallback

    try:
        loaded = json.loads(DEPLOYMENT_DEFAULTS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return fallback

    if not isinstance(loaded, dict):
        return fallback

    merged = fallback.copy()
    for section in ("scheduler", "runtime", "control_plane", "database"):
        section_val = loaded.get(section)
        if isinstance(section_val, dict):
            merged[section] = {**fallback[section], **section_val}

    for key in ("terraform_deployer_member_env_var", "source_object_name", "source_zip_path"):
        value = loaded.get(key)
        if isinstance(value, str) and value.strip():
            merged[key] = value.strip()

    return merged


def _resolve_terraform_deployer_member(
    config: dict[str, Any],
    request_value: str | None = None,
) -> str:
    if request_value and request_value.strip():
        return request_value.strip()

    env_name = str(config.get("terraform_deployer_member_env_var", "TERRAFORM_DEPLOYER_MEMBER")).strip()
    env_name = env_name or "TERRAFORM_DEPLOYER_MEMBER"
    member = os.getenv(env_name, "").strip()
    if member:
        return member

    try:
        credentials, _ = google.auth.default()
        service_account_email = getattr(credentials, "service_account_email", None)
        if service_account_email:
            return f"serviceAccount:{service_account_email}"
    except Exception:
        pass

    raise RuntimeError(
        f"Missing terraform deployer member. Set environment variable {env_name}, "
        "pass terraform_deployer_member in request, or configure ADC with a service account."
    )


def _build_project_stable_sql_secret_id(project_id: str, pipeline_prefix: str) -> str:
    return (
        f"{_sanitize_secret_id(pipeline_prefix)}-"
        f"{_sanitize_secret_id(project_id)}-sql-user-password"
    )


def _build_project_stable_db_secret_id(project_id: str, pipeline_prefix: str, suffix: str) -> str:
    return (
        f"{_sanitize_secret_id(pipeline_prefix)}-"
        f"{_sanitize_secret_id(project_id)}-{suffix}"
    )


def _build_batch_connection_secret_id(env_id: str, connection_name: str) -> str:
    stable_suffix = uuid.uuid5(
        uuid.NAMESPACE_DNS,
        f"batch-connection-secret:{env_id}:{connection_name}",
    ).hex[:12]
    name_part = (_sanitize_secret_id(connection_name) or "connection")[:48]
    return f"batch-{name_part}-{stable_suffix}-db-creds"


def _secret_ref_to_secret_id(secret_ref: str | None) -> str | None:
    value = (secret_ref or "").strip()
    if not value:
        return None
    if not value.startswith("projects/"):
        return value
    match = re.match(r"^projects/[^/]+/secrets/([^/]+)/versions/[^/]+$", value)
    if not match:
        raise RuntimeError(f"Invalid Secret Manager version path: {value}")
    return match.group(1)


def _secret_ref_requires_project_id(secret_ref: str | None) -> bool:
    value = (secret_ref or "").strip()
    return bool(value and not value.startswith("projects/"))


def _build_secret_version_ref(project_id: str, secret_id: str, version: str = "latest") -> str:
    normalized_project_id = str(project_id or "").strip()
    normalized_secret_id = str(secret_id or "").strip()
    normalized_version = str(version or "").strip() or "latest"
    if not normalized_project_id or not normalized_secret_id:
        raise RuntimeError("project_id and secret_id are required to build a secret ref")
    return f"projects/{normalized_project_id}/secrets/{normalized_secret_id}/versions/{normalized_version}"


def _build_jump_host_secret_id(env_id: str, jump_host_name: str) -> str:
    stable_suffix = uuid.uuid5(
        uuid.NAMESPACE_DNS,
        f"batch-jump-host-secret:{env_id}:{jump_host_name}",
    ).hex[:12]
    name_part = (_sanitize_secret_id(jump_host_name) or "jump-host")[:48]
    return f"batch-{name_part}-{stable_suffix}-jump-key"


def _rotate_jump_host_ssh_key(
    db_conn: psycopg2.extensions.connection,
    *,
    jump_host_id: str,
    record: dict[str, Any],
    project_id: str,
) -> tuple[str, str]:
    private_key_pem, ssh_public_key = generate_jump_host_ssh_keypair()
    secret_id = (
        _secret_ref_to_secret_id(record.get("private_key_secret_ref"))
        or _build_jump_host_secret_id(
            str(record["env_id"]),
            str(record["name"]),
        )
    )
    upsert_secret(secret_id=secret_id, value=private_key_pem, gcp_project_id=project_id)
    secret_ref = _build_secret_version_ref(project_id, secret_id)
    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_jump_host
            SET private_key_secret_ref = %s,
                updated_at = NOW()
            WHERE jump_host_id = %s::uuid
            """,
            (secret_ref, jump_host_id),
        )
    db_conn.commit()
    return secret_ref, ssh_public_key


def _slugify_bastion_name(value: str, *, default: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", "-", (value or "").strip().lower()).strip("-")
    return cleaned or default


def _resolve_managed_jump_host_setting(
    *,
    env_id: str,
    runtime_key: str,
    platform_key: str,
    env_var: str | None = None,
    default: str = "",
) -> str:
    return (
        _resolve_control_plane_runtime_config_value(key=runtime_key, env_id=env_id)
        or _get_platform_config_value(platform_key)
        or (os.getenv(env_var, "").strip() if env_var else "")
        or default
    ).strip()


def _infer_managed_jump_host_source_defaults(*, jdbc_url: str) -> dict[str, str]:
    parsed = parse_jdbc_url(jdbc_url)
    host = str(parsed.get("host") or "").strip().lower()
    defaults: dict[str, str] = {}

    rds_match = re.search(r"\.([a-z0-9-]+)\.rds\.amazonaws\.com$", host)
    if rds_match:
        defaults["network_provider"] = "aws"
        defaults["network_region"] = rds_match.group(1)
        defaults["username"] = "ec2-user"
        defaults["instance_type"] = "t3.small"

    return defaults


def _build_managed_bastion_identity(
    *,
    jdbc_url: str,
    db_name: str | None = None,
    network_region: str | None = None,
) -> dict[str, str]:
    parsed = parse_jdbc_url(jdbc_url)
    source_host = str(parsed.get("host") or "").strip().lower()
    source_port = str(parsed.get("port") or "").strip() or "0"
    region_slug = _slugify_bastion_name(str(network_region or "").strip(), default="region")
    source_host_slug = _slugify_bastion_name(source_host, default="source-host")[:48]
    identity_seed = source_host
    identity_suffix = uuid.uuid5(uuid.NAMESPACE_DNS, f"managed-bastion:{identity_seed}").hex[:12]
    return {
        "source_host": source_host,
        "source_port": source_port,
        "source_host_slug": source_host_slug,
        "network_region": region_slug,
        "jump_host_name": f"managed-{source_host_slug}-{region_slug}-{identity_suffix}",
    }


def _resolve_managed_jump_host_defaults(
    *,
    env_id: str,
    jdbc_url: str,
    network_provider: str | None = None,
    network_region: str | None = None,
    network_account_id: str | None = None,
    control_plane_role_arn: str | None = None,
) -> dict[str, str]:
    source_defaults = _infer_managed_jump_host_source_defaults(jdbc_url=jdbc_url)
    config = {
        "network_provider": (network_provider or "").strip() or _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_network_provider",
            platform_key="batch_jump_host_network_provider",
            env_var="BATCH_JUMP_HOST_NETWORK_PROVIDER",
            default=source_defaults.get("network_provider", "aws"),
        ),
        "network_region": (network_region or "").strip() or _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_network_region",
            platform_key="batch_jump_host_network_region",
            env_var="BATCH_JUMP_HOST_NETWORK_REGION",
            default=source_defaults.get("network_region", ""),
        ),
        "network_account_id": (network_account_id or "").strip() or _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_network_account_id",
            platform_key="batch_jump_host_network_account_id",
            env_var="BATCH_JUMP_HOST_NETWORK_ACCOUNT_ID",
        ),
        "control_plane_role_arn": (control_plane_role_arn or "").strip() or _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_control_plane_role_arn",
            platform_key="batch_jump_host_control_plane_role_arn",
            env_var="BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN",
            default=_resolve_batch_control_plane_role_arn(None),
        ),
        "username": _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_username",
            platform_key="batch_jump_host_username",
            env_var="BATCH_JUMP_HOST_USERNAME",
            default=source_defaults.get("username", "ec2-user"),
        ),
        "instance_type": _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_instance_type",
            platform_key="batch_jump_host_instance_type",
            env_var="BATCH_JUMP_HOST_INSTANCE_TYPE",
            default=source_defaults.get("instance_type", "t3.small"),
        ),
        "vpc_id": _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_vpc_id",
            platform_key="batch_jump_host_vpc_id",
            env_var="BATCH_JUMP_HOST_VPC_ID",
        ),
        "subnet_id": _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_subnet_id",
            platform_key="batch_jump_host_subnet_id",
            env_var="BATCH_JUMP_HOST_SUBNET_ID",
        ),
        "security_group_id": _resolve_managed_jump_host_setting(
            env_id=env_id,
            runtime_key="batch_jump_host_security_group_id",
            platform_key="batch_jump_host_security_group_id",
            env_var="BATCH_JUMP_HOST_SECURITY_GROUP_ID",
        ),
    }
    missing = [key for key in ("network_region", "control_plane_role_arn", "subnet_id", "security_group_id") if not config[key]]
    if missing:
        raise HTTPException(
            status_code=422,
            detail=(
                "Missing managed bastion configuration for ssh_tunnel mode. "
                f"Configure: {', '.join(missing)}"
            ),
        )
    return config


def _ensure_managed_jump_host(
    *,
    db_conn: psycopg2.extensions.connection,
    env_id: str,
    jdbc_url: str,
    db_name: str | None,
    project_id: str,
    network_provider: str | None = None,
    network_region: str | None = None,
    network_account_id: str | None = None,
    control_plane_role_arn: str | None = None,
) -> dict[str, Any]:
    record = _ensure_managed_jump_host_record(
        db_conn=db_conn,
        env_id=env_id,
        jdbc_url=jdbc_url,
        db_name=db_name,
        project_id=project_id,
        network_provider=network_provider,
        network_region=network_region,
        network_account_id=network_account_id,
        control_plane_role_arn=control_plane_role_arn,
    )
    if not str(record.get("instance_id") or "").strip() or not str(record.get("host") or "").strip():
        record = _provision_jump_host_record(
            db_conn=db_conn,
            jump_host_id=str(record["jump_host_id"]),
            project_id=project_id,
        )
    elif str(record.get("status") or "").strip().lower() != "active":
        record = _start_jump_host_record(
            db_conn=db_conn,
            jump_host_id=str(record["jump_host_id"]),
            project_id=project_id,
        )
    return record


def _resolve_environment_name(db_conn, *, env_id: str) -> str:
    with db_conn.cursor() as cur:
        cur.execute("SELECT name FROM environments WHERE env_id = %s::uuid", (env_id,))
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail=f"Environment '{env_id}' not found")
    return str(row[0] or "").strip() or "dev"


def _ensure_environment_exists_for_request(db_conn, *, env_id: str) -> None:
    with db_conn.cursor() as cur:
        cur.execute("SELECT 1 FROM environments WHERE env_id = %s::uuid", (env_id,))
        exists = cur.fetchone()
    if not exists:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Environment '{env_id}' is not synced in the control-plane database. "
                "Call POST /api/v1/environments/ensure-current and retry."
            ),
        )


def _ensure_managed_jump_host_record(
    *,
    db_conn: psycopg2.extensions.connection,
    env_id: str,
    jdbc_url: str,
    db_name: str | None,
    project_id: str,
    network_provider: str | None = None,
    network_region: str | None = None,
    network_account_id: str | None = None,
    control_plane_role_arn: str | None = None,
) -> dict[str, Any]:
    defaults = _resolve_managed_jump_host_defaults(
        env_id=env_id,
        jdbc_url=jdbc_url,
        network_provider=network_provider,
        network_region=network_region,
        network_account_id=network_account_id,
        control_plane_role_arn=control_plane_role_arn,
    )
    identity = _build_managed_bastion_identity(
        jdbc_url=jdbc_url,
        db_name=db_name,
        network_region=defaults["network_region"],
    )
    jump_host_name = identity["jump_host_name"]
    source_host = identity["source_host"]
    source_target_prefix = f"targeting {source_host}:"

    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT jump_host_id::text
            FROM batch_jump_host
            WHERE env_id = %s::uuid
              AND (
                    name = %s
                 OR (LOWER(COALESCE(notes, '')) LIKE %s)
              )
            ORDER BY CASE WHEN name = %s THEN 0 ELSE 1 END
            LIMIT 1
            """,
            (
                env_id,
                jump_host_name,
                f"%{source_target_prefix}%",
                jump_host_name,
            ),
        )
        existing = cur.fetchone()

    if existing:
        jump_host_id = str(existing[0])
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=500, detail="Managed jump host could not be loaded")
    else:
        now = datetime.now(timezone.utc)
        jump_host_id = str(uuid.uuid4())
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_jump_host (
                    jump_host_id, env_id, name, network_provider, network_region,
                    network_account_id, control_plane_auth_mode, control_plane_role_arn,
                    host, port, username, private_key_secret_ref, instance_id, instance_type,
                    vpc_id, subnet_id, security_group_id, status, health_status, notes,
                    created_at, updated_at, created_by
                ) VALUES (
                    %s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
                """,
                (
                    jump_host_id,
                    env_id,
                    jump_host_name,
                    defaults["network_provider"],
                    defaults["network_region"],
                    defaults["network_account_id"] or None,
                    "oidc_role",
                    defaults["control_plane_role_arn"],
                    None,
                    22,
                    defaults["username"],
                    None,
                    None,
                    defaults["instance_type"],
                    defaults["vpc_id"] or None,
                    defaults["subnet_id"],
                    defaults["security_group_id"],
                    "draft",
                    "unknown",
                    (
                        f"Managed bastion for RDS host {source_host} "
                        f"in {defaults['network_region']} targeting "
                        f"{identity['source_host']}:{identity['source_port']}"
                    ),
                    now,
                    now,
                    "api",
                ),
            )
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=500, detail="Managed jump host could not be loaded after insert")

    return record


def _provision_jump_host_record(
    *,
    db_conn: psycopg2.extensions.connection,
    jump_host_id: str,
    project_id: str,
) -> dict[str, Any]:
    if not project_id:
        raise HTTPException(
            status_code=400,
            detail="BACKEND_GCP_PROJECT_ID (or GCP_PROJECT_ID) is required to provision jump hosts",
        )
    record = load_jump_host_record(db_conn, jump_host_id)
    if not record:
        raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")

    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_jump_host
            SET status = 'provisioning',
                health_status = COALESCE(NULLIF(health_status, ''), 'unknown'),
                updated_at = NOW()
            WHERE jump_host_id = %s::uuid
            """,
            (jump_host_id,),
        )
    db_conn.commit()

    secret_ref, ssh_public_key = _rotate_jump_host_ssh_key(
        db_conn,
        jump_host_id=jump_host_id,
        record=record,
        project_id=project_id,
    )

    provision_payload = dict(record)
    provision_payload["private_key_secret_ref"] = secret_ref
    provision_payload["ssh_public_key"] = ssh_public_key
    provision_payload["oidc_audience"] = _resolve_batch_aws_oidc_audience(project_id)
    provision_payload["gcp_project_id"] = project_id
    result = provision_jump_host(provision_payload)

    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_jump_host
            SET instance_id = %s,
                host = %s,
                port = %s,
                username = %s,
                status = 'active',
                health_status = COALESCE(NULLIF(health_status, ''), 'unknown'),
                updated_at = NOW()
            WHERE jump_host_id = %s::uuid
            """,
            (
                result.get("instance_id"),
                result.get("host"),
                22,
                result.get("username") or record.get("username") or "ec2-user",
                jump_host_id,
            ),
        )
    db_conn.commit()
    updated = load_jump_host_record(db_conn, jump_host_id)
    if not updated:
        raise HTTPException(status_code=500, detail="Managed jump host could not be loaded after provisioning")
    return updated


def _start_jump_host_record(
    *,
    db_conn: psycopg2.extensions.connection,
    jump_host_id: str,
    project_id: str,
) -> dict[str, Any]:
    record = load_jump_host_record(db_conn, jump_host_id)
    if not record:
        raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")
    if not str(record.get("instance_id") or "").strip():
        return _provision_jump_host_record(db_conn=db_conn, jump_host_id=jump_host_id, project_id=project_id)

    payload = dict(record)
    payload["oidc_audience"] = _resolve_batch_aws_oidc_audience(project_id)
    payload["gcp_project_id"] = project_id
    result = start_jump_host_instance(payload)

    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_jump_host
            SET host = COALESCE(%s, host),
                port = COALESCE(NULLIF(port, 0), 22),
                username = COALESCE(%s, username, 'ec2-user'),
                status = 'active',
                health_status = COALESCE(NULLIF(health_status, ''), 'unknown'),
                updated_at = NOW()
            WHERE jump_host_id = %s::uuid
            """,
            (
                result.get("host"),
                result.get("username") or record.get("username"),
                jump_host_id,
            ),
        )
    db_conn.commit()
    updated = load_jump_host_record(db_conn, jump_host_id)
    if not updated:
        raise HTTPException(status_code=500, detail="Managed jump host could not be loaded after start")
    return updated


def _stop_jump_host_record(
    *,
    db_conn: psycopg2.extensions.connection,
    jump_host_id: str,
    project_id: str,
) -> dict[str, Any]:
    record = load_jump_host_record(db_conn, jump_host_id)
    if not record:
        raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")
    if not str(record.get("instance_id") or "").strip():
        return record

    payload = dict(record)
    payload["oidc_audience"] = _resolve_batch_aws_oidc_audience(project_id)
    payload["gcp_project_id"] = project_id
    stop_jump_host_instance(payload)

    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_jump_host
            SET status = 'stopped',
                health_status = COALESCE(NULLIF(health_status, ''), 'unknown'),
                updated_at = NOW()
            WHERE jump_host_id = %s::uuid
            """,
            (jump_host_id,),
        )
    db_conn.commit()
    return load_jump_host_record(db_conn, jump_host_id) or record


def _provision_jump_host_async(*, jump_host_id: str) -> None:
    db_conn = None
    try:
        project_id = _resolve_gcp_project_id() or ""
        if not project_id:
            raise RuntimeError("BACKEND_GCP_PROJECT_ID (or GCP_PROJECT_ID) is required to provision jump hosts")
        db_conn = get_db_connection()
        _provision_jump_host_record(
            db_conn=db_conn,
            jump_host_id=jump_host_id,
            project_id=project_id,
        )
    except Exception as exc:
        logger.exception("Jump host provisioning failed jump_host_id=%s: %s", jump_host_id, exc)
        if db_conn is not None:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_jump_host
                    SET status = 'failed',
                        health_status = 'unhealthy',
                        notes = %s,
                        updated_at = NOW()
                    WHERE jump_host_id = %s::uuid
                    """,
                    (f"Provisioning failed: {exc}", jump_host_id),
                )
            db_conn.commit()
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _resolve_managed_jump_bastion_id(
    *,
    db_conn: psycopg2.extensions.connection,
    env_id: str,
    jdbc_url: str,
    db_name: str | None,
    project_id: str,
    connection_mode: str | None,
    jump_bastion_id: str | None,
    jump_host: str | None,
    jump_user: str | None,
    network_provider: str | None = None,
    network_region: str | None = None,
    network_account_id: str | None = None,
    control_plane_role_arn: str | None = None,
    connection_id: str | None = None,
) -> str | None:
    resolved_jump_bastion_id = jump_bastion_id
    if (connection_mode or "ssh_tunnel") != "ssh_tunnel":
        return resolved_jump_bastion_id
    if resolved_jump_bastion_id or (jump_host or jump_user):
        return resolved_jump_bastion_id

    managed_jump_host = _ensure_managed_jump_host(
        db_conn=db_conn,
        env_id=env_id,
        jdbc_url=jdbc_url,
        db_name=db_name,
        project_id=project_id,
        network_provider=network_provider,
        network_region=network_region,
        network_account_id=network_account_id,
        control_plane_role_arn=control_plane_role_arn,
    )
    resolved_jump_bastion_id = str(managed_jump_host["jump_host_id"])

    if connection_id:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_rdbms_connector r
                SET jump_bastion_id = %s::uuid
                FROM batch_connection_runtime bc
                WHERE bc.batch_connector_id = r.batch_connector_id
                  AND bc.connection_id = %s::uuid
                """,
                (resolved_jump_bastion_id, connection_id),
            )
        db_conn.commit()

    return resolved_jump_bastion_id


def _connection_mode_uses_catalog(jump_bastion_id: str | None, jump_host: str | None, jump_user: str | None) -> tuple[bool, bool]:
    using_catalog = bool((jump_bastion_id or "").strip())
    using_custom = bool((jump_host or "").strip() or (jump_user or "").strip())
    return using_catalog, using_custom


def _resolve_batch_jump_host_summary(
    db_conn: psycopg2.extensions.connection,
    jump_host_id: str | None,
) -> dict[str, Any] | None:
    if not jump_host_id:
        return None
    jump_host = load_jump_host_record(db_conn, jump_host_id)
    if not jump_host:
        return None
    usage = get_jump_host_usage(db_conn, jump_host_id)
    return {
        "jump_host_id": jump_host["jump_host_id"],
        "name": jump_host["name"],
        "host": jump_host.get("host"),
        "port": jump_host.get("port"),
        "username": jump_host.get("username"),
        "status": jump_host.get("status"),
        "health_status": jump_host.get("health_status"),
        **usage,
    }


def _managed_jump_host_save_validation_allowed(
    db_conn: psycopg2.extensions.connection,
    jump_host_id: str | None,
) -> bool:
    if not jump_host_id:
        return False
    jump_host = load_jump_host_record(db_conn, str(jump_host_id))
    if not jump_host:
        return False
    return (
        str(jump_host.get("status") or "").strip().lower() == "active"
        and str(jump_host.get("health_status") or "").strip().lower() in {"healthy", "ok", "unknown", ""}
        and bool(str(jump_host.get("host") or "").strip())
        and bool(str(jump_host.get("private_key_secret_ref") or "").strip())
    )


def _get_connection_env_id(
    db_conn: psycopg2.extensions.connection,
    connection_id: str,
) -> str:
    with db_conn.cursor() as cur:
        cur.execute(
            "SELECT env_id::text FROM batch_connection_runtime WHERE connection_id = %s::uuid",
            (connection_id,),
        )
        row = cur.fetchone()
    if not row or not row[0]:
        raise HTTPException(status_code=404, detail=f"Connection '{connection_id}' not found")
    return str(row[0])


def _resolve_jump_host_cfg(
    *,
    db_conn: psycopg2.extensions.connection,
    project_id: str,
    jump_bastion_id: str | None,
    jump_host: str | None,
    jump_port: int | None,
    jump_user: str | None,
    jump_private_key_secret_ref: str | None,
    tunnel_target_host_override: str | None,
    tunnel_target_port_override: int | None,
    tunnel_connect_timeout_sec: int,
    tunnel_keepalive_sec: int,
) -> JumpHostConfig | None:
    using_catalog, using_custom = _connection_mode_uses_catalog(jump_bastion_id, jump_host, jump_user)
    if using_catalog and using_custom:
        raise HTTPException(status_code=422, detail="Provide either jump_bastion_id or custom jump host fields, not both")
    if not using_catalog and not using_custom:
        return None

    if using_catalog:
        jump_host_row = load_jump_host_record(db_conn, str(jump_bastion_id))
        if not jump_host_row:
            raise HTTPException(status_code=404, detail=f"Jump host '{jump_bastion_id}' not found")
        jump_host_status = str(jump_host_row.get("status") or "").strip().lower()
        if (
            jump_host_status != "active"
            or not str(jump_host_row.get("host") or "").strip()
        ):
            jump_host_row = _start_jump_host_record(
                db_conn=db_conn,
                jump_host_id=str(jump_bastion_id),
                project_id=project_id,
            )
        jump_host = jump_host_row.get("host")
        jump_port = int(jump_host_row.get("port") or 22)
        jump_user = jump_host_row.get("username")
        jump_private_key_secret_ref = jump_private_key_secret_ref or jump_host_row.get("private_key_secret_ref")

    if not jump_host or not jump_user or not jump_private_key_secret_ref:
        raise HTTPException(status_code=422, detail="SSH tunnel mode requires jump host, user, and private key secret")

    key_secret = str(jump_private_key_secret_ref)
    private_key_pem = get_secret(key_secret, project_id)
    return JumpHostConfig(
        host=str(jump_host),
        port=int(jump_port or 22),
        username=str(jump_user),
        private_key_pem=private_key_pem,
        target_host_override=tunnel_target_host_override,
        target_port_override=tunnel_target_port_override,
        connect_timeout_sec=int(tunnel_connect_timeout_sec or 15),
        keepalive_sec=int(tunnel_keepalive_sec or 30),
    )


def _batch_connection_response_from_row(
    db_conn: psycopg2.extensions.connection,
    row: tuple[Any, ...],
    *,
    created: bool,
) -> BatchConnectionResponse:
    (
        connection_id, env_id, name, db_type, jdbc_url,
        username, secret_ref,
        connection_mode, network_provider, network_region, network_account_id,
        control_plane_auth_mode, control_plane_role_arn, jump_bastion_id,
        jump_host, jump_port, jump_user, jump_private_key_secret_ref,
        tunnel_target_host_override, tunnel_target_port_override,
        tunnel_connect_timeout_sec, tunnel_keepalive_sec,
        destination_id, status, is_validated, created_at,
        *destination_fields,
    ) = row
    (
        destination_name,
        target_project,
        target_region,
        use_source_schema_names,
        target_dataset,
        target_staging_dataset,
    ) = (list(destination_fields) + [None] * 6)[:6]
    resolved_control_plane_role_arn = _resolve_batch_control_plane_role_arn(control_plane_role_arn)
    return BatchConnectionResponse(
        connection_id=connection_id,
        env_id=env_id,
        name=name,
        db_type=db_type,
        jdbc_url=jdbc_url,
        username=username,
        secret_ref=secret_ref,
        connection_mode=connection_mode or "ssh_tunnel",
        network_provider=network_provider,
        network_region=network_region,
        network_account_id=network_account_id,
        control_plane_auth_mode=control_plane_auth_mode or "oidc_role",
        control_plane_role_arn=resolved_control_plane_role_arn or None,
        jump_bastion_id=jump_bastion_id,
        jump_host=jump_host,
        jump_port=jump_port,
        jump_user=jump_user,
        jump_private_key_secret_ref=jump_private_key_secret_ref,
        tunnel_target_host_override=tunnel_target_host_override,
        tunnel_target_port_override=tunnel_target_port_override,
        tunnel_connect_timeout_sec=int(tunnel_connect_timeout_sec or 15),
        tunnel_keepalive_sec=int(tunnel_keepalive_sec or 30),
        jump_host_summary=_resolve_batch_jump_host_summary(db_conn, jump_bastion_id),
        destination_id=destination_id,
        destination_name=destination_name,
        target_project=target_project,
        target_region=target_region,
        use_source_schema_names=use_source_schema_names,
        target_dataset=target_dataset,
        target_staging_dataset=target_staging_dataset,
        status=status,
        is_validated=bool(is_validated),
        created_at=created_at,
        created=created,
    )


def _batch_jump_host_response_from_record(
    db_conn: psycopg2.extensions.connection,
    record: dict[str, Any],
    *,
    created: bool,
) -> BatchJumpHostResponse:
    usage = get_jump_host_usage(db_conn, record["jump_host_id"])
    return BatchJumpHostResponse(
        jump_host_id=record["jump_host_id"],
        env_id=record["env_id"],
        name=record["name"],
        network_provider=record["network_provider"],
        network_region=record["network_region"],
        network_account_id=record.get("network_account_id"),
        control_plane_auth_mode=record.get("control_plane_auth_mode") or "oidc_role",
        control_plane_role_arn=record.get("control_plane_role_arn"),
        host=record.get("host"),
        port=int(record.get("port") or 22),
        username=record.get("username") or "ec2-user",
        private_key_secret_ref=record.get("private_key_secret_ref"),
        instance_id=record.get("instance_id"),
        instance_type=record.get("instance_type"),
        vpc_id=record.get("vpc_id"),
        subnet_id=record.get("subnet_id"),
        security_group_id=record.get("security_group_id"),
        status=record.get("status") or "active",
        health_status=record.get("health_status") or "unknown",
        notes=record.get("notes"),
        usage_connection_count=usage["usage_connection_count"],
        usage_connection_names=usage["usage_connection_names"],
        usage_databases=usage["usage_databases"],
        created_at=record["created_at"],
        updated_at=record["updated_at"],
        created=created,
    )


def _recommend_jump_hosts(
    items: list[BatchJumpHostResponse],
    *,
    network_provider: str | None,
    network_region: str | None,
    network_account_id: str | None,
) -> tuple[list[BatchJumpHostResponse], str | None]:
    if not items:
        return items, None

    normalized_provider = (network_provider or "").strip().lower()
    normalized_region = (network_region or "").strip().lower()
    normalized_account_id = (network_account_id or "").strip()

    ranked: list[tuple[int, BatchJumpHostResponse, list[str]]] = []
    for item in items:
        compatible = True
        reasons: list[str] = []
        score = 0

        if (item.status or "").lower() == "active":
            score += 50
            reasons.append("active")
        if (item.health_status or "").lower() == "healthy":
            score += 100
            reasons.append("healthy")

        if normalized_provider:
            if (item.network_provider or "").strip().lower() == normalized_provider:
                score += 30
                reasons.append("provider match")
            else:
                compatible = False

        if normalized_region:
            if (item.network_region or "").strip().lower() == normalized_region:
                score += 20
                reasons.append("region match")
            else:
                compatible = False

        if normalized_account_id:
            if (item.network_account_id or "").strip() == normalized_account_id:
                score += 20
                reasons.append("account match")
            else:
                compatible = False

        score -= int(item.usage_connection_count or 0) * 5
        if int(item.usage_connection_count or 0) == 0:
            reasons.append("unused")
        else:
            reasons.append(f"lower usage ({int(item.usage_connection_count or 0)} connections)")

        item.compatible = compatible
        ranked.append((score if compatible else score - 1000, item, reasons))

    ranked.sort(
        key=lambda entry: (
            entry[0],
            -int(entry[1].usage_connection_count or 0),
            entry[1].updated_at,
        ),
        reverse=True,
    )

    recommended_id = ranked[0][1].jump_host_id if ranked else None
    for _, item, reasons in ranked:
        item.recommended = item.jump_host_id == recommended_id
        item.recommendation_reason = ", ".join(reasons[:3]) if item.recommended else None
    return [entry[1] for entry in ranked], recommended_id


def _resolve_saved_batch_connection_runtime(
    db_conn: psycopg2.extensions.connection,
    *,
    connection_id: str | None = None,
    batch_connector_id: str | None = None,
    table_config_id: str | None = None,
) -> dict[str, Any]:
    if connection_id:
        sql = """
            SELECT
                c.connection_id::text,
                c.env_id::text,
                c.db_type,
                c.jdbc_url,
                c.username,
                c.secret_ref,
                c.connection_mode,
                c.jump_bastion_id::text,
                c.jump_host,
                c.jump_port,
                c.jump_user,
                c.network_provider,
                c.network_region,
                c.network_account_id,
                c.control_plane_role_arn,
                c.jump_private_key_secret_ref,
                c.tunnel_target_host_override,
                c.tunnel_target_port_override,
                c.tunnel_connect_timeout_sec,
                c.tunnel_keepalive_sec
            FROM batch_connection_runtime c
            WHERE c.connection_id = %s::uuid
        """
        params = (connection_id,)
    elif batch_connector_id:
        sql = """
            SELECT
                NULL::text,
                c.env_id::text,
                r.db_type,
                r.jdbc_url,
                r.username,
                c.credential_ref,
                r.connection_mode,
                r.jump_bastion_id::text,
                r.jump_host,
                r.jump_port,
                r.jump_user,
                r.network_provider,
                r.network_region,
                r.network_account_id,
                r.control_plane_role_arn,
                r.jump_private_key_secret_ref,
                r.tunnel_target_host_override,
                r.tunnel_target_port_override,
                r.tunnel_connect_timeout_sec,
                r.tunnel_keepalive_sec
            FROM batch_connectors c
            JOIN batch_rdbms_connector r
              ON r.batch_connector_id = c.batch_connector_id
            WHERE c.batch_connector_id = %s::uuid
              AND c.batch_connector_type = 'rdbms'
              AND c.status = 'active'
        """
        params = (batch_connector_id,)
    else:
        sql = """
            SELECT
                c.connection_id::text,
                c.env_id::text,
                c.db_type,
                c.jdbc_url,
                c.username,
                c.secret_ref,
                c.connection_mode,
                c.jump_bastion_id::text,
                c.jump_host,
                c.jump_port,
                c.jump_user,
                c.network_provider,
                c.network_region,
                c.network_account_id,
                c.control_plane_role_arn,
                c.jump_private_key_secret_ref,
                c.tunnel_target_host_override,
                c.tunnel_target_port_override,
                c.tunnel_connect_timeout_sec,
                c.tunnel_keepalive_sec
            FROM batch_table_config tc
            JOIN batch_connection_runtime c ON c.connection_id = tc.connection_id
            WHERE tc.table_config_id = %s::uuid
        """
        params = (table_config_id,)

    with db_conn.cursor() as cur:
        cur.execute(sql, params)
        row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Connection metadata not found")

    project_id = _resolve_gcp_project_id()
    secret_ref = row[5]
    password = _resolve_plain_or_secret(
        label="password",
        plain_value=None,
        secret_id=secret_ref,
        gcp_project_id=project_id,
    ) if secret_ref else ""
    resolved_jump_bastion_id = _resolve_managed_jump_bastion_id(
        db_conn=db_conn,
        env_id=row[1],
        jdbc_url=row[3],
        db_name=None,
        project_id=project_id or "",
        connection_mode=row[6],
        jump_bastion_id=row[7],
        jump_host=row[8],
        jump_user=row[10],
        network_provider=row[11],
        network_region=row[12],
        network_account_id=row[13],
        control_plane_role_arn=row[14],
        connection_id=row[0],
    )
    jump_host_cfg = _resolve_jump_host_cfg(
        db_conn=db_conn,
        project_id=project_id or "",
        jump_bastion_id=resolved_jump_bastion_id,
        jump_host=row[8],
        jump_port=row[9],
        jump_user=row[10],
        jump_private_key_secret_ref=row[15],
        tunnel_target_host_override=row[16],
        tunnel_target_port_override=row[17],
        tunnel_connect_timeout_sec=int(row[18] or 15),
        tunnel_keepalive_sec=int(row[19] or 30),
    ) if (row[6] or "ssh_tunnel") == "ssh_tunnel" else None
    return {
        "connection_id": row[0],
        "db_type": row[2],
        "jdbc_url": row[3],
        "username": row[4] or "",
        "password": password,
        "connection_mode": row[6] or "ssh_tunnel",
        "jump_host_cfg": jump_host_cfg,
    }


def _build_deployment_scoped_secret_id(
    project_id: str,
    deployment_id: str,
    secret_kind: str,
    pipeline_prefix: str,
) -> str:
    return (
        f"{_sanitize_secret_id(pipeline_prefix)}-"
        f"{_sanitize_secret_id(project_id)}-"
        f"{_sanitize_secret_id(deployment_id)}-{secret_kind}"
    )


def _resolve_plain_or_secret(
    *,
    label: str,
    plain_value: str | None,
    secret_id: str | None,
    gcp_project_id: str,
) -> str:
    if plain_value:
        return plain_value
    if secret_id:
        return get_secret(secret_id=secret_id, gcp_project_id=gcp_project_id)
    raise RuntimeError(f"Missing {label}: provide value or secret id")


def _resolve_or_upsert_secret(
    *,
    label: str,
    plain_value: str | None,
    secret_id: str | None,
    gcp_project_id: str,
    default_secret_id: str,
) -> tuple[str, str]:
    resolved_secret_id = secret_id or default_secret_id
    if plain_value:
        upsert_secret(
            secret_id=resolved_secret_id,
            value=plain_value,
            gcp_project_id=gcp_project_id,
        )
        return plain_value, resolved_secret_id

    if secret_id:
        return (
            get_secret(secret_id=secret_id, gcp_project_id=gcp_project_id),
            secret_id,
        )

    raise RuntimeError(f"Missing {label}: provide value or secret id")


def _resolve_project_sql_password_secret(
    *,
    project_id: str,
    pipeline_prefix: str,
    gcp_project_id: str,
) -> tuple[str, str]:
    resolved_secret_id = _build_project_stable_sql_secret_id(
        project_id,
        pipeline_prefix,
    )

    # Keep one stable SQL password per project: if secret already exists, always reuse it.
    try:
        existing_value = get_secret(secret_id=resolved_secret_id, gcp_project_id=gcp_project_id)
        if existing_value:
            return existing_value, resolved_secret_id
    except NotFound:
        pass

    created_value = secrets.token_urlsafe(24)
    upsert_secret(
        secret_id=resolved_secret_id,
        value=created_value,
        gcp_project_id=gcp_project_id,
    )
    return created_value, resolved_secret_id


def _get_env_or_secret(env_name: str) -> str:
    secret_id = os.getenv(f"{env_name}_SECRET_ID", "").strip()
    if secret_id:
        project_id = _resolve_gcp_project_id()
        if not project_id:
            raise RuntimeError(
                f"Missing GCP project context for secret lookup of {env_name}. "
                "Set BACKEND_GCP_PROJECT_ID or GCP_PROJECT_ID."
            )
        return get_secret(secret_id=secret_id, gcp_project_id=project_id)
    return _get_required_env(env_name)


# ---------------------------------------------------------------------------
# Connection pool — shared across all request threads.
# Lazily initialised on first use so startup succeeds even when DB env vars
# are not set (e.g. local dev without Cloud SQL).
#
# Tune via env vars:
#   DB_POOL_MIN  — minimum kept-open connections  (default 2)
#   DB_POOL_MAX  — maximum connections in the pool (default 10)
# ---------------------------------------------------------------------------

_db_pool: _pg_pool.ThreadedConnectionPool | None = None
_db_pool_lock = threading.Lock()
_db_pools_by_dsn: dict[str, _pg_pool.ThreadedConnectionPool] = {}


def _get_or_create_pool() -> _pg_pool.ThreadedConnectionPool:
    """Return the shared pool, creating it on first call (thread-safe)."""
    global _db_pool
    if _db_pool is not None:
        return _db_pool
    with _db_pool_lock:
        if _db_pool is not None:  # re-check after acquiring lock
            return _db_pool
        min_conn = int(os.getenv("DB_POOL_MIN", "2"))
        max_conn = int(os.getenv("DB_POOL_MAX", "10"))
        _db_pool = _pg_pool.ThreadedConnectionPool(
            minconn=min_conn,
            maxconn=max_conn,
            host=_get_env_or_secret("DB_HOST"),
            port=int(os.getenv("DB_PORT", "5432")),
            database=_get_env_or_secret("DB_NAME"),
            user=_get_env_or_secret("DB_USER"),
            password=_get_env_or_secret("DB_PASSWORD"),
            connect_timeout=15,
        )
        logger.info(
            "db_pool_created min=%d max=%d",
            min_conn,
            max_conn,
        )
        return _db_pool


def _make_pool_dsn(
    *,
    db_host: str,
    db_port: int | str,
    db_name: str,
    db_user: str,
    db_password: str,
) -> str:
    return (
        f"postgresql://{quote_plus(db_user)}:{quote_plus(db_password)}"
        f"@{db_host}:{int(db_port)}/{quote_plus(db_name)}"
    )


def _get_or_create_param_pool(
    *,
    db_host: str,
    db_port: int | str,
    db_name: str,
    db_user: str,
    db_password: str,
) -> _pg_pool.ThreadedConnectionPool:
    dsn = _make_pool_dsn(
        db_host=db_host,
        db_port=db_port,
        db_name=db_name,
        db_user=db_user,
        db_password=db_password,
    )
    pool = _db_pools_by_dsn.get(dsn)
    if pool is not None:
        return pool

    with _db_pool_lock:
        pool = _db_pools_by_dsn.get(dsn)
        if pool is not None:
            return pool

        min_conn = int(os.getenv("DB_POOL_MIN", "2"))
        max_conn = int(os.getenv("DB_POOL_MAX", "10"))
        pool = _pg_pool.ThreadedConnectionPool(
            minconn=min_conn,
            maxconn=max_conn,
            dsn=dsn,
            connect_timeout=15,
        )
        _db_pools_by_dsn[dsn] = pool
        logger.info(
            "db_pool_created_for_dsn min=%d max=%d host=%s port=%s db=%s user=%s",
            min_conn,
            max_conn,
            db_host,
            db_port,
            db_name,
            db_user,
        )
        return pool


def get_db_connection():
    """Borrow a connection from the pool.  Always pair with release_db_connection()."""
    try:
        return _get_or_create_pool().getconn()
    except _pg_pool.PoolError as exc:
        raise RuntimeError(f"DB connection pool exhausted: {exc}") from exc


def get_db_connection_for_params(
    *,
    db_host: str,
    db_port: int | str,
    db_name: str,
    db_user: str,
    db_password: str,
):
    """Borrow a connection from a pool keyed by the provided DB parameters."""
    try:
        return _get_or_create_param_pool(
            db_host=db_host,
            db_port=db_port,
            db_name=db_name,
            db_user=db_user,
            db_password=db_password,
        ).getconn()
    except _pg_pool.PoolError as exc:
        raise RuntimeError(f"DB connection pool exhausted: {exc}") from exc


def _get_control_plane_pg_conn_str() -> str:
    conn_str = os.getenv("CONTROL_PLANE_PG_URL", "").strip()
    if conn_str:
        return conn_str

    pg_host = _get_env_or_secret("DB_HOST")
    pg_port = int(os.getenv("DB_PORT", "5432"))
    pg_name = _get_env_or_secret("DB_NAME")
    pg_user = _get_env_or_secret("DB_USER")
    pg_pass = _get_env_or_secret("DB_PASSWORD")
    return f"postgresql://{pg_user}:{pg_pass}@{pg_host}:{pg_port}/{pg_name}"


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[3]


def _get_pipeline_env_id(db_conn, pipeline_id: str) -> str | None:
    with db_conn.cursor() as cur:
        cur.execute("SELECT env_id::text FROM pipelines WHERE pipeline_id = %s::uuid", (pipeline_id,))
        row = cur.fetchone()
    return row[0] if row else None


def _get_dq_mapping_env_id(db_conn, mapping_id: str) -> str | None:
    try:
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.env_id::text
                FROM dq_rule_mapping m
                LEFT JOIN streaming_pipelines sp ON sp.pipeline_id = m.streaming_pipeline_id
                LEFT JOIN batch_table_config btc ON btc.table_config_id = m.table_config_id
                LEFT JOIN batch_job bj ON bj.job_id = btc.job_id
                JOIN pipelines p ON p.pipeline_id = COALESCE(sp.pipeline_id, bj.job_id)
                WHERE m.mapping_id = %s
                """,
                (mapping_id,),
            )
            row = cur.fetchone()
        return row[0] if row else None
    except Exception:
        return None


_AUDIT_REDACT_KEYS = (
    "access_key",
    "access_token",
    "api_key",
    "client_secret",
    "credential",
    "password",
    "private_key",
    "secret",
    "token",
)


def _redact_audit_diff(value: Any) -> Any:
    if isinstance(value, dict):
        redacted: dict[str, Any] = {}
        for key, item in value.items():
            key_text = str(key).lower()
            if any(sensitive in key_text for sensitive in _AUDIT_REDACT_KEYS):
                redacted[key] = "[REDACTED]"
            else:
                redacted[key] = _redact_audit_diff(item)
        return redacted
    if isinstance(value, list):
        return [_redact_audit_diff(item) for item in value]
    return value


def _audit(db_conn, *, env_id: str | None, entity_type: str, entity_id: str | None = None,
           entity_key: str | None = None, action: str, diff: dict | None = None,
           deployment_id: str | None = None, user: str = "") -> None:
    """Best-effort audit log write; never breaks the main flow."""
    if not env_id:
        return
    if not entity_id and not entity_key:
        logger.warning(
            "audit_log skipped entity_type=%s action=%s: missing entity_id/entity_key",
            entity_type,
            action,
        )
        return
    try:
        insert_audit_log(
            db_conn=db_conn,
            env_id=env_id,
            deployment_id=deployment_id,
            entity_type=entity_type,
            entity_id=entity_id,
            entity_key=entity_key,
            action=action,
            diff=_redact_audit_diff(diff) if diff is not None else None,
            created_by=user,
        )
        db_conn.commit()
    except Exception as exc:
        try:
            db_conn.rollback()
        except Exception:
            pass
        logger.warning(
            "audit_log write failed entity_type=%s entity_id=%s entity_key=%s action=%s: %s",
            entity_type,
            entity_id,
            entity_key,
            action,
            exc,
        )



def _parse_gcs_uri(uri: str) -> tuple[str, str]:
    if not uri.startswith("gs://"):
        raise ValueError(f"Invalid GCS URI: {uri}")
    rest = uri[5:]
    bucket, _, prefix = rest.partition("/")
    return bucket, prefix.rstrip("/")


def _gcs_blob_exists(gcs_uri: str) -> bool:
    bucket_name, blob_name = _parse_gcs_uri(gcs_uri)
    client = storage.Client(project=_resolve_gcp_project_id() or None)
    return client.bucket(bucket_name).blob(blob_name).exists(client)


def _get_control_plane_runtime_config(env_id: str) -> dict[str, str]:
    if not env_id or not _has_db_connection_config():
        return {}

    now_ts = time.time()
    with _CONFIG_CACHE_LOCK:
        cached = _CONTROL_PLANE_RUNTIME_CONFIG_CACHE.get(env_id)
        if cached and cached[0] > now_ts:
            return dict(cached[1])

    conn = psycopg2.connect(_get_control_plane_pg_conn_str())
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT config_key, config_value
                FROM control_plane_runtime_config
                WHERE env_id = %s::uuid
                """,
                (env_id,),
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    values = {
        str(key): str(value or "")
        for key, value in rows
        if key is not None
    }
    with _CONFIG_CACHE_LOCK:
        _CONTROL_PLANE_RUNTIME_CONFIG_CACHE[env_id] = (
            time.time() + _CONFIG_CACHE_TTL_SECONDS,
            values,
        )
    return dict(values)


def _resolve_control_plane_runtime_config_value(*, key: str, env_id: str | None = None, job_id: str | None = None) -> str:
    if env_id:
        return (_get_control_plane_runtime_config(env_id).get(key, "") or "").strip()

    if not job_id or not _has_db_connection_config():
        return ""

    conn = psycopg2.connect(_get_control_plane_pg_conn_str())
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT rc.config_value
                FROM batch_job bj
                LEFT JOIN control_plane_runtime_config rc
                  ON rc.env_id = bj.env_id
                 AND rc.config_key = %s
                WHERE bj.job_id = %s::uuid
                """,
                (key, job_id),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    return str(row[0] or "").strip() if row else ""


def _get_platform_config_value(key: str) -> str:
    if not key or not _has_db_connection_config():
        return ""

    now_ts = time.time()
    with _CONFIG_CACHE_LOCK:
        expires_at = float(_PLATFORM_CONFIG_CACHE.get("expires_at") or 0.0)
        cached_values = _PLATFORM_CONFIG_CACHE.get("values") or {}
        if expires_at > now_ts and key in cached_values:
            return str(cached_values.get(key) or "").strip()

    conn = psycopg2.connect(_get_control_plane_pg_conn_str())
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT config_key, config_value
                FROM platform_config
                """
            )
            rows = cur.fetchall()
    finally:
        conn.close()

    values = {
        str(config_key): str(config_value or "")
        for config_key, config_value in rows
        if config_key is not None
    }
    with _CONFIG_CACHE_LOCK:
        _PLATFORM_CONFIG_CACHE["expires_at"] = time.time() + _CONFIG_CACHE_TTL_SECONDS
        _PLATFORM_CONFIG_CACHE["values"] = values
    return str(values.get(key) or "").strip()


def _get_first_platform_config_value(*keys: str) -> str:
    for key in keys:
        value = _get_platform_config_value(key)
        if value:
            return value
    return ""


def _resolve_streaming_oidc_role_arn(explicit_role_arn: str | None = None) -> str:
    """Resolve the streaming SQS AWS OIDC role ARN using request/config precedence."""
    return (
        (explicit_role_arn or "").strip()
        or _get_first_platform_config_value(
            "streaming-sqs-aws-oidc-role-arn",
            "streaming_sqs_aws_oidc_role_arn",
            "aws_oidc_role_arn",
        )
        or os.getenv("STREAMING_SQS_AWS_OIDC_ROLE_ARN", "").strip()
        or os.getenv("AWS_OIDC_ROLE_ARN", "").strip()
    )


def _default_streaming_aws_oidc_audience(project_id: str | None = None) -> str:
    resolved_project_id = _resolve_gcp_project_id(project_id)
    if not resolved_project_id:
        return ""
    return f"ext-fr-event-streaming:streaming-sqs:{resolved_project_id}"


def _resolve_streaming_aws_oidc_audience(project_id: str | None = None) -> str:
    """Resolve the audience used when minting Google ID tokens for streaming SQS AWS STS."""
    return (
        _get_first_platform_config_value(
            "streaming-sqs-aws-oidc-audience",
            "streaming_sqs_aws_oidc_audience",
        )
        or os.getenv("STREAMING_SQS_AWS_OIDC_AUDIENCE", "").strip()
        or _default_streaming_aws_oidc_audience(project_id)
    )


def _resolve_batch_control_plane_role_arn(explicit_role_arn: str | None = None) -> str:
    """Resolve the batch RDS AWS OIDC role ARN using request/config precedence."""
    return (
        (explicit_role_arn or "").strip()
        or _get_first_platform_config_value(
            "batch-rds-aws-oidc-role-arn",
            "batch_rds_aws_oidc_role_arn",
            "aws_oidc_role_arn",
        )
        or os.getenv("BATCH_RDS_AWS_OIDC_ROLE_ARN", "").strip()
        or os.getenv("AWS_OIDC_ROLE_ARN", "").strip()
    )


def _default_batch_aws_oidc_audience(project_id: str | None = None) -> str:
    resolved_project_id = _resolve_gcp_project_id(project_id)
    if not resolved_project_id:
        return ""
    return f"ext-fr-event-streaming:batch-rds:{resolved_project_id}"


def _resolve_batch_aws_oidc_audience(project_id: str | None = None) -> str:
    """Resolve the audience used when minting Google ID tokens for AWS STS."""
    return (
        _get_first_platform_config_value(
            "batch-rds-aws-oidc-audience",
            "batch_rds_aws_oidc_audience",
            "aws_oidc_audience",
        )
        or os.getenv("BATCH_RDS_AWS_OIDC_AUDIENCE", "").strip()
        or os.getenv("AWS_OIDC_AUDIENCE", "").strip()
        or _default_batch_aws_oidc_audience(project_id)
    )


def _resolve_control_plane_env_name(requested_env_name: str | None = None) -> str:
    requested = (requested_env_name or "").strip().lower()
    if requested and requested != "default":
        return requested

    configured = (
        _get_platform_config_value("control_plane_env_name")
        or os.getenv("CONTROL_PLANE_ENV_NAME", "")
    ).strip().lower()
    return configured or requested or "default"


def _resolve_current_environment_defaults(
    requested_env_name: str | None = None,
) -> tuple[str, str, str, str]:
    project_id = (
        _resolve_gcp_project_id()
        or (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "project_id") or "").strip()
    )
    if not project_id:
        raise HTTPException(
            status_code=500,
            detail="Unable to resolve GCP profject for current environment",
        )

    env_id = (os.getenv("CONTROL_PLANE_ENV_ID") or "").strip()
    if not env_id:
        raise HTTPException(
            status_code=500,
            detail="Missing CONTROL_PLANE_ENV_ID for current environment",
        )

    env_name = _resolve_control_plane_env_name(requested_env_name)
    region = _resolve_default_terraform_region()
    return project_id, env_name, region, env_id


def _upsert_environment_row(
    db_conn,
    *,
    env_id: str,
    env_name: str,
    gcp_project_id: str,
    region: str,
    default_network: str | None,
    created_by: str,
) -> EnvironmentResponse:
    normalized_env_name = env_name.strip().lower()
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    savepoint_name = f"sp_env_upsert_{uuid.uuid4().hex}"

    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(f"SAVEPOINT {savepoint_name}")
        try:
            try:
                cur.execute(
                    """
                    INSERT INTO environments
                      (env_id, name, gcp_project_id, region, default_network, created_at, created_by)
                    VALUES (%s::uuid, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (gcp_project_id, name) 
                    DO UPDATE
                      SET region          = EXCLUDED.region,
                          default_network = EXCLUDED.default_network
                    RETURNING env_id::text, name, gcp_project_id, region,
                              default_network, created_by, created_at
                    """,
                    (
                        str(env_id),
                        normalized_env_name,
                        gcp_project_id,
                        region,
                        default_network,
                        now,
                        created_by,
                    ),
                )
                row = cur.fetchone()
            except psycopg2.Error as exc:
                cur.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
                if getattr(exc, "pgcode", None) != "42P10":
                    raise
                logger.warning(
                    "Falling back to legacy environment upsert without ON CONFLICT; missing unique constraint on environments(gcp_project_id, name)"
                )
                cur.execute(
                    """
                    UPDATE environments
                       SET region = %s,
                           default_network = %s
                     WHERE gcp_project_id = %s
                       AND name = %s
                 RETURNING env_id::text, name, gcp_project_id, region,
                           default_network, created_by, created_at
                    """,
                    (region, default_network, gcp_project_id, normalized_env_name),
                )
                row = cur.fetchone()
                if row is None:
                    cur.execute(
                        """
                        INSERT INTO environments
                          (env_id, name, gcp_project_id, region, default_network, created_at, created_by)
                        VALUES (%s::uuid, %s, %s, %s, %s, %s, %s)
                        RETURNING env_id::text, name, gcp_project_id, region,
                                  default_network, created_by, created_at
                        """,
                        (
                            env_id,
                            normalized_env_name,
                            gcp_project_id,
                            region,
                            default_network,
                            now,
                            created_by,
                        ),
                    )
                    row = cur.fetchone()
        except psycopg2.Error as exc:
            cur.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
            raise
        finally:
            cur.execute(f"RELEASE SAVEPOINT {savepoint_name}")

    return EnvironmentResponse(
        env_id=row["env_id"],
        name=row["name"],
        gcp_project_id=row["gcp_project_id"],
        region=row["region"],
        default_network=row.get("default_network"),
        pipeline_count=0,
        created_by=row["created_by"],
        created_at=row["created_at"],
    )


def _upsert_control_plane_runtime_config_rows(
    db_conn,
    *,
    env_id: str,
    created_by: str,
    values: dict[str, tuple[str, str]],
) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    with db_conn.cursor() as cur:
        for key, payload in values.items():
            value, description = payload
            normalized_value = str(value or "").strip()
            if not normalized_value:
                continue
            savepoint_name = f"sp_runtime_cfg_upsert_{uuid.uuid4().hex}"
            cur.execute(f"SAVEPOINT {savepoint_name}")
            try:
                try:
                    cur.execute(
                        """
                        INSERT INTO control_plane_runtime_config (
                            env_id, config_key, config_value, description, created_at, updated_at, created_by
                        ) VALUES (
                            %s::uuid, %s, %s, %s, %s, %s, %s
                        )
                        ON CONFLICT (env_id, config_key) DO UPDATE SET
                            config_value = EXCLUDED.config_value,
                            description  = EXCLUDED.description,
                            updated_at   = EXCLUDED.updated_at
                        """,
                        (env_id, key, normalized_value, description, now, now, created_by),
                    )
                except psycopg2.Error as exc:
                    cur.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
                    if getattr(exc, "pgcode", None) != "42P10" and not isinstance(
                        exc,
                        psycopg2.errors.InvalidColumnReference,
                    ):
                        raise
                    logger.warning(
                        "Falling back to legacy runtime-config upsert without ON CONFLICT; missing primary key on control_plane_runtime_config(env_id, config_key)"
                    )
                    cur.execute(
                        """
                        UPDATE control_plane_runtime_config
                           SET config_value = %s,
                               description = %s,
                               updated_at = %s
                         WHERE env_id = %s::uuid
                           AND config_key = %s
                        """,
                        (normalized_value, description, now, env_id, key),
                    )
                    if cur.rowcount == 0:
                        cur.execute(
                            """
                            INSERT INTO control_plane_runtime_config (
                                env_id, config_key, config_value, description, created_at, updated_at, created_by
                            ) VALUES (
                                %s::uuid, %s, %s, %s, %s, %s, %s
                            )
                            """,
                            (env_id, key, normalized_value, description, now, now, created_by),
                        )
            except psycopg2.Error as exc:
                cur.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
                raise
            finally:
                cur.execute(f"RELEASE SAVEPOINT {savepoint_name}")
    _invalidate_control_plane_runtime_config_cache(env_id)


def _upsert_platform_config_rows(
    db_conn,
    *,
    env_id: str,
    values: dict[str, tuple[str, str, str]],
) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    with db_conn.cursor() as cur:
        for key, payload in values.items():
            value, config_type, description = payload
            normalized_value = str(value or "").strip()
            normalized_type = _normalize_platform_config_type(config_type)
            if not normalized_value:
                continue
            savepoint_name = f"sp_platform_cfg_upsert_{uuid.uuid4().hex}"
            cur.execute(f"SAVEPOINT {savepoint_name}")
            try:
                try:
                    cur.execute(
                        """
                        INSERT INTO platform_config (
                            env_id, config_key, config_value, config_type, description, created_at, updated_at
                        ) VALUES (
                            %s::uuid, %s, %s, %s, %s, %s, %s
                        )
                        ON CONFLICT (config_key) DO UPDATE SET
                            env_id       = EXCLUDED.env_id,
                            config_value = EXCLUDED.config_value,
                            config_type  = EXCLUDED.config_type,
                            description  = EXCLUDED.description,
                            updated_at   = EXCLUDED.updated_at
                        """,
                        (env_id, key, normalized_value, normalized_type, description, now, now),
                    )
                except psycopg2.Error as exc:
                    cur.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
                    if getattr(exc, "pgcode", None) != "42P10" and not isinstance(
                        exc,
                        psycopg2.errors.InvalidColumnReference,
                    ):
                        raise
                    logger.warning(
                        "Falling back to legacy platform-config upsert without ON CONFLICT; missing primary key on platform_config(config_key)"
                    )
                    cur.execute(
                        """
                        UPDATE platform_config
                           SET env_id = %s::uuid,
                               config_value = %s,
                               config_type = %s,
                               description = %s,
                               updated_at = %s
                         WHERE config_key = %s
                        """,
                        (env_id, normalized_value, normalized_type, description, now, key),
                    )
                    if cur.rowcount == 0:
                        cur.execute(
                            """
                            INSERT INTO platform_config (
                                env_id, config_key, config_value, config_type, description, created_at, updated_at
                            ) VALUES (
                                %s::uuid, %s, %s, %s, %s, %s, %s
                            )
                            """,
                            (env_id, key, normalized_value, normalized_type, description, now, now),
                        )
            except psycopg2.Error as exc:
                cur.execute(f"ROLLBACK TO SAVEPOINT {savepoint_name}")
                raise
            finally:
                cur.execute(f"RELEASE SAVEPOINT {savepoint_name}")
    _invalidate_platform_config_cache()


def _sync_current_environment_metadata(
    db_conn,
    *,
    created_by: str,
    requested_env_name: str | None = None,
    sync_config: bool = True,
) -> EnvironmentResponse:
    project_id, env_name, region, requested_env_id = _resolve_current_environment_defaults(requested_env_name)
    environment = _upsert_environment_row(
        db_conn,
        env_id=requested_env_id,
        env_name=env_name,
        gcp_project_id=project_id,
        region=region,
        default_network=None,
        created_by=created_by,
    )
    canonical_env_id = str(environment.env_id)
    if canonical_env_id != requested_env_id:
        logger.warning(
            "current_environment_env_id_mismatch requested_env_id=%s canonical_env_id=%s project_id=%s env_name=%s",
            requested_env_id,
            canonical_env_id,
            project_id,
            env_name,
        )

    tf_source_bucket = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "source_bucket_name") or "").strip()
    dq_dataset = (
        _read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "dq_bq_dataset")
        or _read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "dq_target_dataset")
        or "DataQuality"
    ).strip()
    # Keep read-side metadata DB-backed. Manifests are upload/export artifacts,
    # not a source used to hydrate API responses.
    manifest_payload: dict[str, Any] = {}
    terraform_outputs = _get_backend_terraform_outputs(
        project_id=project_id,
        manifest_payload=manifest_payload,
    )
    composer_bucket = _resolve_composer_dags_bucket(terraform_outputs)
    composer_airflow_url = _resolve_composer_airflow_url(terraform_outputs)
    composer_environment_name = _resolve_composer_environment_name(terraform_outputs)
    small_extractor_url = str(terraform_outputs.get("small_extractor_cf_url") or "").strip()
    streaming_dataflow_template_gcs_path = (
        str(terraform_outputs.get("streaming_dataflow_flex_template_gcs_path") or "").strip()
        or os.getenv("STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH", "").strip()
    )

    if sync_config:
        runtime_config_values = _overlay_manifest_runtime_config(
            {
                "composer_dags_bucket": (
                    composer_bucket,
                    "Cloud Composer DAGs GCS bucket prefix for this environment",
                ),
                "composer_airflow_url": (
                    composer_airflow_url,
                    "Cloud Composer Airflow web server URL for this environment",
                ),
                "small_extractor_cf_url": (
                    small_extractor_url,
                    "Small-table extractor Cloud Function URL for this environment",
                ),
            },
            manifest_payload.get("control_plane_runtime_config"),
        )

        platform_config_values = _overlay_manifest_platform_config(
            {
                "streaming_cf_url": (
                    str(terraform_outputs.get("function_http_url") or "").strip(),
                    "url",
                    "Main streaming Cloud Function URL",
                ),
                "small_extractor_cf_url": (
                    small_extractor_url,
                    "url",
                    "Small-table extractor Cloud Function URL",
                ),
                "composer_dags_bucket": (
                    composer_bucket,
                    "resource_id",
                    "Cloud Composer DAGs GCS bucket prefix",
                ),
                "composer_airflow_url": (
                    composer_airflow_url,
                    "url",
                    "Cloud Composer Airflow web server URL",
                ),
                "composer_env_name": (
                    composer_environment_name,
                    "resource_id",
                    "Cloud Composer environment name",
                ),
                "streaming_exec_sa_email": (
                    str(terraform_outputs.get("streaming_cf_runtime_sa_email") or "").strip(),
                    "email",
                    "Shared streaming CF runtime service account (sa-streaming-cf-rt)",
                ),
                "control_plane_api_sa_email": (
                    str(terraform_outputs.get("orchestrator_runtime_sa_email") or "").strip(),
                    "email",
                    "Control plane API (FastAPI backend) service account",
                ),
                "control_plane_api_url": (
                    str(terraform_outputs.get("orchestrator_url") or "").strip(),
                    "url",
                    "Control plane API (FastAPI backend) URL",
                ),
                "cf_source_bucket": (
                    tf_source_bucket,
                    "resource_id",
                    "GCS bucket for CF source ZIPs and JDBC JARs",
                ),
                "dataflow_staging_bucket": (
                    tf_source_bucket,
                    "resource_id",
                    "GCS bucket for Dataflow staging (same as cf_source_bucket)",
                ),
                "target_project": (
                    project_id,
                    "resource_id",
                    "BigQuery project ID",
                ),
                "bq_dq_dataset": (
                    dq_dataset,
                    "resource_id",
                    "BigQuery dataset for DQ stored procedures",
                ),
                "control_plane_env_name": (
                    env_name,
                    "string",
                    "Control-plane environment name",
                ),
                "control_plane_env_id": (
                    canonical_env_id,
                    "string",
                    "Deterministic environment UUID for control-plane scope",
                ),
                "streaming_dataflow_sa_email": (
                    str(terraform_outputs.get("streaming_dataflow_sa_email") or "").strip(),
                    "email",
                    "Shared streaming Dataflow relay worker SA (sa-streaming-df-relay)",
                ),
                "streaming_cf_runtime_sa_email": (
                    str(terraform_outputs.get("streaming_cf_runtime_sa_email") or "").strip(),
                    "email",
                    "Shared streaming CF runtime SA (sa-streaming-cf-rt)",
                ),
                "streaming_dataflow_flex_template_gcs_path": (
                    streaming_dataflow_template_gcs_path,
                    "resource_id",
                    "Streaming Dataflow Flex Template metadata path used for per-pipeline Dataflow jobs",
                ),
                "api_gateway_url": (
                    str(terraform_outputs.get("api_gateway_url") or "").strip(),
                    "url",
                    "API Gateway base URL",
                ),
                "alerting_cf_url": (
                    str(terraform_outputs.get("alerting_cf_url") or "").strip(),
                    "url",
                    "Alerting Cloud Function URL",
                ),
                "batch_service_account_email": (
                    (os.getenv("BATCH_SERVICE_ACCOUNT_EMAIL") or "").strip(),
                    "email",
                    "Batch pipeline Dataflow worker service account",
                ),
                "batch_dataflow_region": (
                    (os.getenv("BATCH_DATAFLOW_REGION") or region or str(_BATCH_PLATFORM_DEFAULTS["dataflow_region"])).strip(),
                    "string",
                    "Default Dataflow region for batch pipelines",
                ),
                "batch_dataflow_template_gcs_path": (
                    (os.getenv("BATCH_DATAFLOW_TEMPLATE_GCS_PATH") or "").strip(),
                    "resource_id",
                    "Batch JDBC-to-BigQuery Dataflow template GCS path",
                ),
                "batch_subnetwork": (
                    (os.getenv("BATCH_SUBNETWORK") or "").strip(),
                    "resource_id",
                    "Default subnetwork for batch Dataflow jobs",
                ),
                "batch_machine_type": (
                    (os.getenv("BATCH_MACHINE_TYPE") or str(_BATCH_PLATFORM_DEFAULTS["machine_type"])).strip(),
                    "string",
                    "Default machine type for batch Dataflow jobs",
                ),
                "batch_num_workers": (
                    str(os.getenv("BATCH_NUM_WORKERS") or _BATCH_PLATFORM_DEFAULTS["num_workers"]),
                    "integer",
                    "Default worker count for batch Dataflow jobs",
                ),
                "batch_max_workers": (
                    str(os.getenv("BATCH_MAX_WORKERS") or _BATCH_PLATFORM_DEFAULTS["max_workers"]),
                    "integer",
                    "Default max worker count for batch Dataflow jobs",
                ),
                "batch_small_table_threshold_bytes": (
                    str(
                        os.getenv("BATCH_SMALL_TABLE_THRESHOLD_BYTES")
                        or _BATCH_PLATFORM_DEFAULTS["small_table_threshold_bytes"]
                    ),
                    "integer",
                    "Default threshold used to classify batch tables as small",
                ),
                "batch_size_history_window": (
                    str(
                        os.getenv("BATCH_SIZE_HISTORY_WINDOW")
                        or _BATCH_PLATFORM_DEFAULTS["size_history_window"]
                    ),
                    "integer",
                    "Recent byte-size observation count required before auto-changing batch table runtime routing",
                ),
                "batch_size_downgrade_safety_factor": (
                    str(
                        os.getenv("BATCH_SIZE_DOWNGRADE_SAFETY_FACTOR")
                        or _BATCH_PLATFORM_DEFAULTS["size_downgrade_safety_factor"]
                    ),
                    "float",
                    "Fraction of the small-table threshold used before auto-downgrading large batch tables",
                ),
                "batch-rds-aws-oidc-audience": (
                    (
                        os.getenv("BATCH_RDS_AWS_OIDC_AUDIENCE")
                        or os.getenv("AWS_OIDC_AUDIENCE")
                        or _default_batch_aws_oidc_audience(project_id)
                    ).strip(),
                    "string",
                    "Google ID token audience expected by AWS trust policy for batch RDS OIDC federation",
                ),
                "streaming-sqs-aws-oidc-audience": (
                    (
                        os.getenv("STREAMING_SQS_AWS_OIDC_AUDIENCE")
                        or _default_streaming_aws_oidc_audience(project_id)
                    ).strip(),
                    "string",
                    "Google ID token audience expected by AWS trust policy for streaming SQS OIDC federation",
                ),
            },
            manifest_payload.get("platform_config"),
        )
        legacy_aws_oidc_role = platform_config_values.get("aws_oidc_role_arn")
        if legacy_aws_oidc_role:
            platform_config_values.setdefault(
                "streaming-sqs-aws-oidc-role-arn",
                legacy_aws_oidc_role,
            )
            platform_config_values.setdefault(
                "batch-rds-aws-oidc-role-arn",
                legacy_aws_oidc_role,
            )

        _upsert_control_plane_runtime_config_rows(
            db_conn,
            env_id=canonical_env_id,
            created_by=created_by,
            values=runtime_config_values,
        )

        _upsert_platform_config_rows(
            db_conn,
            env_id=canonical_env_id,
            values=platform_config_values,
        )

    return environment


def _load_current_environment_metadata(db_conn) -> EnvironmentResponse | None:
    project_id, env_name, region, requested_env_id = _resolve_current_environment_defaults()
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT
                env_id::text,
                name,
                gcp_project_id,
                region,
                default_network,
                created_by,
                created_at
            FROM environments
            WHERE env_id = %s::uuid
               OR (gcp_project_id = %s AND lower(name) = lower(%s))
            ORDER BY CASE WHEN env_id = %s::uuid THEN 0 ELSE 1 END
            LIMIT 1
            """,
            (requested_env_id, project_id, env_name, requested_env_id),
        )
        row = cur.fetchone()

    if not row:
        return None

    return EnvironmentResponse(
        env_id=row["env_id"],
        name=row["name"],
        gcp_project_id=row["gcp_project_id"],
        region=row["region"] or region,
        default_network=row["default_network"],
        pipeline_count=0,
        created_by=row["created_by"],
        created_at=row["created_at"],
    )


def _build_control_plane_manifest_from_metadata(
    db_conn,
    *,
    environment: EnvironmentResponse,
) -> dict[str, Any]:
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT config_key, config_value, config_type, description
            FROM platform_config
            WHERE env_id = %s::uuid
            ORDER BY config_key
            """,
            (str(environment.env_id),),
        )
        platform_rows = cur.fetchall()

    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT config_key, config_value, description
            FROM control_plane_runtime_config
            WHERE env_id = %s::uuid
            ORDER BY config_key
            """,
            (str(environment.env_id),),
        )
        runtime_rows = cur.fetchall()

    platform_config = {
        str(row["config_key"]): _platform_config_manifest_entry(
            value=row.get("config_value"),
            config_type=row.get("config_type"),
            description=row.get("description"),
        )
        for row in platform_rows
        if row.get("config_key")
    }
    control_plane_runtime_config = {
        str(row["config_key"]): {
            "value": row.get("config_value") if row.get("config_value") is not None else "",
            "description": row.get("description"),
        }
        for row in runtime_rows
        if row.get("config_key")
    }

    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    return {
        "env_id": str(environment.env_id),
        "gcp_project_id": str(environment.gcp_project_id),
        "env_name": environment.name,
        "region": environment.region,
        "source": {
            "generated_from": "metadata",
            "generated_at": now,
        },
        "terraform_entities": {},
        "terraform_outputs": {},
        "platform_config": platform_config,
        "control_plane_runtime_config": control_plane_runtime_config,
        "updated_at": now,
        "updated_by": "metadata-export",
    }


def _resolve_batch_composer_bucket(job_id: str | None = None) -> str:
    if job_id:
        bucket = _resolve_control_plane_runtime_config_value(key="composer_dags_bucket", job_id=job_id)
        if bucket:
            return bucket.rstrip("/")
        bucket = _get_platform_config_value("composer_dags_bucket")
        if bucket:
            return bucket.rstrip("/")
        return os.getenv("COMPOSER_DAGS_BUCKET", "").strip().rstrip("/")

    if not _has_db_connection_config():
        return os.getenv("COMPOSER_DAGS_BUCKET", "").strip().rstrip("/")

    conn = psycopg2.connect(_get_control_plane_pg_conn_str())
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT bj.env_id::text
                FROM batch_job bj
                JOIN pipelines p ON p.pipeline_id = bj.job_id
                WHERE bj.active = TRUE
                  AND p.state NOT IN ('deleted', 'paused')
                """
            )
            env_ids = [str(row[0]) for row in cur.fetchall() if row and row[0]]
    finally:
        conn.close()

    if len(env_ids) == 1:
        bucket = _resolve_control_plane_runtime_config_value(key="composer_dags_bucket", env_id=env_ids[0])
        if bucket:
            return bucket.rstrip("/")

    bucket = _get_platform_config_value("composer_dags_bucket")
    if bucket:
        return bucket.rstrip("/")

    return os.getenv("COMPOSER_DAGS_BUCKET", "").strip().rstrip("/")


def _resolve_batch_composer_airflow_url(env_id: str | None = None) -> str:
    if env_id:
        airflow_url = _resolve_control_plane_runtime_config_value(key="composer_airflow_url", env_id=env_id)
        if airflow_url:
            return airflow_url.rstrip("/")

    airflow_url = _get_platform_config_value("composer_airflow_url")
    if airflow_url:
        return airflow_url.rstrip("/")

    return os.getenv("COMPOSER_AIRFLOW_URL", "").strip().rstrip("/")


def _resolve_batch_composer_bucket_for_env(env_id: str | None = None) -> str:
    if env_id:
        bucket = _resolve_control_plane_runtime_config_value(key="composer_dags_bucket", env_id=env_id)
        if bucket:
            return bucket.rstrip("/")

    bucket = _get_platform_config_value("composer_dags_bucket")
    if bucket:
        return bucket.rstrip("/")

    return os.getenv("COMPOSER_DAGS_BUCKET", "").strip().rstrip("/")


def _resolve_batch_dag_gcp_project_id(job_id: str | None = None, explicit_project_id: str | None = None) -> str:
    explicit = (explicit_project_id or "").strip()
    if explicit:
        return explicit

    if job_id and _has_db_connection_config():
        conn = psycopg2.connect(_get_control_plane_pg_conn_str())
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT e.gcp_project_id
                    FROM batch_job bj
                    JOIN environments e ON e.env_id = bj.env_id
                    WHERE bj.job_id = %s::uuid
                    LIMIT 1
                    """,
                    (job_id,),
                )
                row = cur.fetchone()
                if row and row[0]:
                    return str(row[0]).strip()
        finally:
            conn.close()

    return (
        _resolve_gcp_project_id()
        or _get_platform_config_value("target_project")
        or _get_platform_config_value("bq_project")
    ).strip()


def release_db_connection(conn) -> None:
    """Return a connection to the pool.  Rolls back any open transaction first."""
    global _db_pool
    if _db_pool is None or conn is None:
        try:
            conn.close()
        except Exception:
            pass
        return
    try:
        if not conn.closed:
            conn.rollback()  # ensure the connection is in a clean state
    except Exception:
        pass
    _db_pool.putconn(conn)


def release_db_connection_for_params(
    conn,
    *,
    db_host: str,
    db_port: int | str,
    db_name: str,
    db_user: str,
    db_password: str,
) -> None:
    """Return a connection to the pool keyed by the provided DB parameters."""
    dsn = _make_pool_dsn(
        db_host=db_host,
        db_port=db_port,
        db_name=db_name,
        db_user=db_user,
        db_password=db_password,
    )
    pool = _db_pools_by_dsn.get(dsn)
    if pool is None or conn is None:
        try:
            conn.close()
        except Exception:
            pass
        return
    try:
        if not conn.closed:
            conn.rollback()
    except Exception:
        pass
    pool.putconn(conn)


def _load_terraform_deployments() -> dict[str, Any]:
    if not TERRAFORM_DEPLOYMENTS_FILE.exists():
        return {"deployments": {}, "latest_by_project": {}}

    try:
        raw = json.loads(TERRAFORM_DEPLOYMENTS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {"deployments": {}, "latest_by_project": {}}

    deployments = raw.get("deployments")
    latest_by_project = raw.get("latest_by_project")
    if not isinstance(deployments, dict) or not isinstance(latest_by_project, dict):
        return {"deployments": {}, "latest_by_project": {}}

    return {"deployments": deployments, "latest_by_project": latest_by_project}


def _acquire_project_inmemory_lock(project_id: str) -> bool:
    with _PROJECT_DEPLOY_LOCK_GUARD:
        if project_id in _PROJECT_DEPLOY_LOCKS:
            return False
        _PROJECT_DEPLOY_LOCKS.add(project_id)
        return True


def _release_project_inmemory_lock(project_id: str) -> None:
    with _PROJECT_DEPLOY_LOCK_GUARD:
        _PROJECT_DEPLOY_LOCKS.discard(project_id)


def _has_db_connection_config() -> bool:
    def _has_plain_or_secret(name: str) -> bool:
        plain = os.getenv(name, "").strip()
        secret = os.getenv(f"{name}_SECRET_ID", "").strip()
        return bool(plain or secret)

    return all(
        _has_plain_or_secret(name)
        for name in ("DB_HOST", "DB_NAME", "DB_USER", "DB_PASSWORD")
    )


def _db_row_to_deployment_status(row: dict[str, Any]) -> dict[str, Any]:
    raw_snapshot = row.get("desired_spec_snapshot")
    snapshot = raw_snapshot if isinstance(raw_snapshot, dict) else {}
    stage = str(snapshot.get("stage") or "UNKNOWN")
    details = {k: v for k, v in snapshot.items() if k != "stage"}
    infra = details.get("infra") if isinstance(details.get("infra"), dict) else {}
    streaming = details.get("streaming") if isinstance(details.get("streaming"), dict) else {}
    terraform_outputs = details.get("terraform_outputs") if isinstance(details.get("terraform_outputs"), dict) else {}
    deployment_request = details.get("deployment_request") if isinstance(details.get("deployment_request"), dict) else {}
    error_message = row.get("error_message") or snapshot.get("error")
    if error_message:
        details = {"error": error_message, **details}

    deployment_id = row.get("deployment_id")
    if isinstance(deployment_id, uuid.UUID):
        deployment_id = str(deployment_id)

    return {
        "deployment_id": str(deployment_id),
        "pipeline_id": str(row.get("pipeline_id")) if row.get("pipeline_id") else None,
        "pipeline_name": row.get("pipeline_name"),
        "pipeline_type": row.get("pipeline_type") or details.get("pipeline_type"),
        "status": str(row.get("status") or "UNKNOWN"),
        "stage": stage,
        "started_at": row.get("started_at").isoformat() if row.get("started_at") else None,
        "ended_at": row.get("ended_at").isoformat() if row.get("ended_at") else None,
        "triggered_by": row.get("triggered_by"),
        "error_message": error_message,
        "project_id": (
            details.get("project_id")
            or infra.get("project_id")
            or deployment_request.get("project_id")
        ),
        "gcp_project_id": (
            details.get("project_id")
            or infra.get("project_id")
            or deployment_request.get("project_id")
        ),
        "region": (
            details.get("effective_region")
            or details.get("requested_region")
            or infra.get("region")
            or deployment_request.get("region")
        ),
        "location": (
            details.get("effective_location")
            or details.get("requested_location")
            or infra.get("location")
            or deployment_request.get("location")
        ),
        "runtime_mode": details.get("runtime_mode") or deployment_request.get("runtime_mode"),
        "function_name": (
            streaming.get("function_name")
            or streaming.get("shared_function_name")
            or details.get("function_name")
            or deployment_request.get("function_name")
        ),
        "shared_function_name": (
            streaming.get("shared_function_name")
            or streaming.get("function_name")
            or details.get("function_name")
            or deployment_request.get("function_name")
        ),
        "dataflow_job_id": terraform_outputs.get("dataflow_job_id") or details.get("dataflow_job_id"),
        "dataflow_job_name": terraform_outputs.get("dataflow_job_name") or details.get("dataflow_job_name"),
        "dataflow_region": (
            terraform_outputs.get("dataflow_region")
            or details.get("dataflow_region")
            or details.get("effective_location")
            or infra.get("location")
            or deployment_request.get("location")
        ),
        "snapshot": details,
        "details": details,
    }


def _deployment_list_item(record: dict[str, Any]) -> dict[str, Any]:
    """Return the compact deployment shape used by GET /deployments."""
    return {
        k: v
        for k, v in record.items()
        if k not in {"error_message", "snapshot", "desired_spec_snapshot", "details"}
    }


def _deployment_detail_item(record: dict[str, Any]) -> dict[str, Any]:
    """Ensure GET /deployments/{id} exposes the full diagnostic fields."""
    item = dict(record)
    details = item.get("details")
    if isinstance(details, dict):
        item.setdefault("snapshot", details)
        item.setdefault("error_message", details.get("error") or details.get("error_message"))
    return item


def _deployment_request_snapshot(req: DeploymentRequest) -> dict[str, Any]:
    snapshot = req.model_dump()
    # Store redeployable configuration without raw secret material. Redeploys
    # should use Secret Manager references persisted during the original deploy.
    for key in (
        "aws_access_key_id",
        "aws_secret_access_key",
        "aws_token_signing_key",
        "sql_user_password",
    ):
        snapshot.pop(key, None)
    return {k: v for k, v in snapshot.items() if v is not None}


def _deployment_request_from_snapshot(
    *,
    deployment_id: str,
    snapshot: dict[str, Any],
    created_by: str,
) -> DeploymentRequest:
    payload = dict(snapshot)
    payload["deployment_id"] = deployment_id
    payload["created_by"] = created_by
    return DeploymentRequest(**payload)


def _merge_current_streaming_config_into_redeploy_snapshot(
    *,
    pipeline_id: str | None,
    snapshot: dict[str, Any],
) -> dict[str, Any]:
    """Overlay redeploy snapshot fields that are mutable through pipeline PATCH."""
    if not pipeline_id or not _has_db_connection_config():
        return snapshot

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(sp.runtime_mode, %s) AS runtime_mode,
                    COALESCE(sp.data_contract_id, p.contract_id)::text AS contract_id,
                    spp.event_id_path,
                    spp.event_time_path,
                    spp.dedupe_window_seconds,
                    spp.generate_event_id,
                    spp.event_id_strategy,
                    spscale.worker_machine_type,
                    spscale.min_workers,
                    spscale.max_workers,
                    spr.dataflow_template_gcs_path
                FROM pipelines p
                LEFT JOIN streaming_pipelines sp ON sp.pipeline_id = p.pipeline_id
                LEFT JOIN streaming_pipeline_policy spp ON spp.pipeline_id = p.pipeline_id
                LEFT JOIN streaming_pipeline_scaling_policy spscale ON spscale.pipeline_id = p.pipeline_id
                LEFT JOIN streaming_pipeline_runtime spr ON spr.pipeline_id = p.pipeline_id
                WHERE p.pipeline_id = %s::uuid
                """,
                (snapshot.get("runtime_mode") or "cloud_function", pipeline_id),
            )
            row = cur.fetchone()
        if not row:
            return snapshot

        merged = dict(snapshot)
        merged["pipeline_id"] = pipeline_id
        if row.get("runtime_mode"):
            merged["runtime_mode"] = row["runtime_mode"]
        if row.get("contract_id"):
            merged["contract_id"] = row["contract_id"]
        if row.get("worker_machine_type"):
            merged["worker_machine_type"] = row["worker_machine_type"]
        if row.get("min_workers") is not None:
            merged["min_workers"] = row["min_workers"]
        if row.get("max_workers") is not None:
            merged["max_workers"] = row["max_workers"]
        if row.get("dataflow_template_gcs_path"):
            merged["dataflow_template_gcs_path"] = row["dataflow_template_gcs_path"]

        event_id_path = row.get("event_id_path")
        if event_id_path is not None:
            merged["dedupe_policy"] = {
                "event_id_path": list(event_id_path) if isinstance(event_id_path, (list, tuple)) else [event_id_path],
                "event_time_path": row.get("event_time_path") or "$.event_time",
                "dedupe_window_seconds": row.get("dedupe_window_seconds"),
                "generate_event_id": row.get("generate_event_id") if row.get("generate_event_id") is not None else True,
                "event_id_strategy": row.get("event_id_strategy") or "sha256",
            }
        return merged
    except Exception as exc:
        logger.warning("Failed to merge current pipeline config into redeploy snapshot for pipeline_id=%s: %s", pipeline_id, exc)
        return snapshot
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _persist_status_to_db(
    *,
    deployment_id: str,
    pipeline_id: str | None,
    status: str,
    stage: str,
    details: dict[str, Any] | None,
    triggered_by: str | None,
    error_message: str | None = None,
    mark_ended: bool = False,
) -> None:
    if not _has_db_connection_config():
        return

    # deployments.pipeline_id references pipelines.pipeline_id; pipeline row is seeded later.
    # Persist early stages with NULL pipeline_id and attach real pipeline_id in later stages.
    persist_pipeline_id = pipeline_id
    if stage in {"QUEUED", "PACKAGING", "TERRAFORM_APPLY", "METADATA_SYNC"}:
        persist_pipeline_id = None

    db_conn = None
    try:
        db_conn = get_db_connection()
        upsert_deployment_status(
            db_conn=db_conn,
            deployment_id=deployment_id,
            pipeline_id=persist_pipeline_id,
            status=status,
            stage=stage,
            triggered_by=triggered_by or "system",
            desired_spec_snapshot=details or {},
            error_message=error_message,
            mark_ended=mark_ended,
        )
    except Exception as exc:
        logger.warning(
            "Failed to persist deployment status to DB for deployment_id=%s stage=%s: %s",
            deployment_id,
            stage,
            exc,
        )
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _set_deployment_status(
    *,
    deployment_id: str,
    status: str,
    stage: str,
    details: dict[str, Any] | None = None,
    pipeline_id: str | None = None,
    triggered_by: str | None = None,
    error_message: str | None = None,
    mark_ended: bool = False,
) -> DeploymentStatus:
    previous_details = (
        _STATUS_STORE[deployment_id].details
        if deployment_id in _STATUS_STORE and isinstance(_STATUS_STORE[deployment_id].details, dict)
        else {}
    )
    preserved_keys = {
        "deployment_request",
        "pipeline_id",
        "pipeline_name",
        "pipeline_type",
        "project_id",
        "env_id",
        "triggered_by",
        "started_at",
        "requested_region",
        "requested_location",
        "effective_region",
        "effective_location",
        "resume_runtime_control",
    }
    merged_details = {
        key: previous_details[key]
        for key in preserved_keys
        if key in previous_details and key not in (details or {})
    }
    merged_details.update(details or {})
    if pipeline_id and "pipeline_id" not in merged_details:
        merged_details["pipeline_id"] = pipeline_id
    if triggered_by and "triggered_by" not in merged_details:
        merged_details["triggered_by"] = triggered_by

    current = DeploymentStatus(
        deployment_id=deployment_id,
        status=status,
        stage=stage,
        details=merged_details,
    )
    _STATUS_STORE[deployment_id] = current
    _persist_status_to_db(
        deployment_id=deployment_id,
        pipeline_id=pipeline_id,
        status=status,
        stage=stage,
        details=current.details,
        triggered_by=triggered_by,
        error_message=error_message,
        mark_ended=mark_ended,
    )
    return current


def _save_terraform_deployments(store: dict[str, Any]) -> None:
    TERRAFORM_DEPLOYMENTS_FILE.parent.mkdir(parents=True, exist_ok=True)
    TERRAFORM_DEPLOYMENTS_FILE.write_text(
        json.dumps(store, indent=2, sort_keys=True),
        encoding="utf-8",
    )


def _control_plane_manifest_file_path(*, env_id: str, gcp_project_id: str) -> Path:
    safe_project = re.sub(r"[^A-Za-z0-9._-]+", "-", (gcp_project_id or "").strip()).strip("-") or "project"
    safe_env = re.sub(r"[^A-Za-z0-9._-]+", "-", (env_id or "").strip()).strip("-") or "env"
    return CONTROL_PLANE_MANIFESTS_DIR / f"{safe_project}__{safe_env}.json"


def _merge_string_keyed_dict(existing: Any, incoming: Any) -> dict[str, Any]:
    merged: dict[str, Any] = {}
    if isinstance(existing, dict):
        merged.update({str(k): v for k, v in existing.items()})
    if isinstance(incoming, dict):
        merged.update({str(k): v for k, v in incoming.items()})
    return merged


def _save_control_plane_manifest(
    manifest: ControlPlaneDeploymentManifest,
    *,
    updated_by: str,
) -> tuple[dict[str, Any], Path]:
    manifest_path = _control_plane_manifest_file_path(
        env_id=manifest.env_id,
        gcp_project_id=manifest.gcp_project_id,
    )
    existing: dict[str, Any] = {}

    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    merged = {
        "env_id": manifest.env_id,
        "gcp_project_id": manifest.gcp_project_id,
        "env_name": (manifest.env_name or existing.get("env_name") or "").strip() or None,
        "region": (manifest.region or existing.get("region") or "").strip() or None,
        "source": _merge_string_keyed_dict(existing.get("source"), manifest.source),
        "terraform_entities": _merge_string_keyed_dict(
            existing.get("terraform_entities"),
            manifest.terraform_entities,
        ),
        "terraform_outputs": _merge_string_keyed_dict(
            existing.get("terraform_outputs"),
            manifest.terraform_outputs,
        ),
        "platform_config": _merge_string_keyed_dict(existing.get("platform_config"), manifest.platform_config),
        "control_plane_runtime_config": _merge_string_keyed_dict(
            existing.get("control_plane_runtime_config"),
            manifest.control_plane_runtime_config,
        ),
        "updated_at": now,
        "updated_by": updated_by,
    }

    CONTROL_PLANE_MANIFESTS_DIR.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps(merged, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return merged, manifest_path


def _normalize_manifest_config_entry(entry: Any) -> tuple[str, str | None, str | None]:
    if isinstance(entry, dict):
        raw_value = entry.get("value")
        config_type = str(entry.get("config_type") or "").strip() or None
        description = str(entry.get("description") or "").strip() or None
    else:
        raw_value = entry
        config_type = None
        description = None

    if raw_value is None:
        return "", config_type, description
    if isinstance(raw_value, bool):
        return ("true" if raw_value else "false"), config_type or "string", description
    if isinstance(raw_value, (dict, list)):
        return json.dumps(raw_value, sort_keys=True), config_type or "json", description
    return str(raw_value).strip(), config_type, description


def _platform_config_manifest_entry(
    *,
    value: Any,
    config_type: str | None,
    description: str | None,
) -> dict[str, Any]:
    return {
        "value": value if value is not None else "",
        "config_type": _normalize_platform_config_type(config_type),
        "description": description,
    }


def _upsert_platform_config_manifest_entries(
    *,
    env_id: str,
    gcp_project_id: str,
    env_name: str | None,
    region: str | None,
    values: dict[str, tuple[Any, str | None, str | None]],
    updated_by: str,
) -> tuple[dict[str, Any], Path]:
    manifest = ControlPlaneDeploymentManifest(
        env_id=env_id,
        gcp_project_id=gcp_project_id,
        env_name=env_name,
        region=region,
        platform_config={
            str(key).strip(): _platform_config_manifest_entry(
                value=value,
                config_type=config_type,
                description=description,
            )
            for key, (value, config_type, description) in values.items()
            if str(key or "").strip()
        },
    )
    return _save_control_plane_manifest(manifest, updated_by=updated_by)


def _delete_platform_config_manifest_entry(
    *,
    env_id: str,
    gcp_project_id: str,
    config_key: str,
    updated_by: str,
) -> tuple[dict[str, Any], Path]:
    manifest_path = _control_plane_manifest_file_path(env_id=env_id, gcp_project_id=gcp_project_id)
    existing: dict[str, Any] = {}
    now = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
    platform_config = _merge_string_keyed_dict(existing.get("platform_config"), {})
    platform_config.pop(config_key, None)

    merged = {
        "env_id": env_id,
        "gcp_project_id": gcp_project_id,
        "env_name": existing.get("env_name"),
        "region": existing.get("region"),
        "source": _merge_string_keyed_dict(existing.get("source"), {}),
        "terraform_entities": _merge_string_keyed_dict(existing.get("terraform_entities"), {}),
        "terraform_outputs": _merge_string_keyed_dict(existing.get("terraform_outputs"), {}),
        "platform_config": platform_config,
        "control_plane_runtime_config": _merge_string_keyed_dict(
            existing.get("control_plane_runtime_config"),
            {},
        ),
        "updated_at": now,
        "updated_by": updated_by,
    }

    CONTROL_PLANE_MANIFESTS_DIR.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps(merged, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return merged, manifest_path


def _get_backend_terraform_outputs(*, project_id: str, manifest_payload: dict[str, Any] | None = None) -> dict[str, str]:
    # Do not hydrate runtime metadata from manifest files or terraform_deployments.json.
    # API reads should reflect the control-plane DB only.
    return {}


def _overlay_manifest_runtime_config(
    base_values: dict[str, tuple[str, str]],
    manifest_values: Any,
) -> dict[str, tuple[str, str]]:
    merged = dict(base_values)
    if not isinstance(manifest_values, dict):
        return merged

    for key, entry in manifest_values.items():
        normalized_key = str(key or "").strip()
        if not normalized_key:
            continue
        value, _, description = _normalize_manifest_config_entry(entry)
        if not value:
            continue
        existing_description = merged.get(normalized_key, ("", ""))[1]
        merged[normalized_key] = (value, description or existing_description or normalized_key)
    return merged


def _overlay_manifest_platform_config(
    base_values: dict[str, tuple[str, str, str]],
    manifest_values: Any,
) -> dict[str, tuple[str, str, str]]:
    merged = dict(base_values)
    if not isinstance(manifest_values, dict):
        return merged

    for key, entry in manifest_values.items():
        normalized_key = str(key or "").strip()
        if not normalized_key:
            continue
        value, config_type, description = _normalize_manifest_config_entry(entry)
        if not value:
            continue
        existing = merged.get(normalized_key, ("", "string", normalized_key))
        merged[normalized_key] = (
            value,
            config_type or existing[1] or "string",
            description or existing[2] or normalized_key,
        )
    return merged


def _record_terraform_deployment(deployment_id: str, metadata: dict[str, Any]) -> None:
    store = _load_terraform_deployments()
    store["deployments"][deployment_id] = metadata
    project_id = metadata.get("project_id")
    if isinstance(project_id, str) and project_id:
        store["latest_by_project"][project_id] = deployment_id
    _save_terraform_deployments(store)


def _record_terraform_rollback(deployment_id: str, rollback: dict[str, Any]) -> None:
    store = _load_terraform_deployments()
    deployments_store = store.setdefault("deployments", {})
    if not isinstance(deployments_store, dict):
        deployments_store = {}
        store["deployments"] = deployments_store

    existing_raw = deployments_store.get(deployment_id)
    existing: dict[str, Any]
    if isinstance(existing_raw, dict):
        existing = dict(existing_raw)
    else:
        existing = {"deployment_id": deployment_id}

    existing["rollback"] = {
        "status": "SUCCEEDED",
        "rolled_back_at": datetime.now(timezone.utc).isoformat(),
        **rollback,
    }
    deployments_store[deployment_id] = existing
    _save_terraform_deployments(store)


def _rollback_on_failure_if_safe(req: DeploymentRequest, error_message: str) -> dict[str, Any]:
    latest_project_metadata = _get_latest_project_metadata(req.project_id)
    first_project_deployment = not bool(latest_project_metadata)
    isolated_workspace = PIPELINE_WORKSPACE == req.deployment_id

    if not first_project_deployment and not isolated_workspace:
        return {
            "eligible": False,
            "executed": False,
            "rolled_back": False,
            "reason": "auto-rollback skipped: shared workspace with existing project deployment",
            "workspace": PIPELINE_WORKSPACE,
        }

    tfvars_path = runtime_tfvars_path(req.deployment_id)
    if not tfvars_path.exists():
        return {
            "eligible": True,
            "executed": False,
            "rolled_back": False,
            "reason": f"auto-rollback skipped: tfvars file not found ({tfvars_path})",
            "workspace": PIPELINE_WORKSPACE,
        }

    try:
        logger.info(
            "Starting auto-rollback for deployment_id=%s workspace=%s tfvars=%s reason=%s",
            req.deployment_id,
            PIPELINE_WORKSPACE,
            tfvars_path,
            error_message,
        )
        rollback_result = run_terraform_destroy(tfvars_path)
        rollback_result["auto_triggered"] = True
        rollback_result["trigger"] = "deployment_failure"
        rollback_result["failed_error"] = error_message
        _record_terraform_rollback(req.deployment_id, rollback_result)
        return {
            "eligible": True,
            "executed": True,
            "rolled_back": True,
            "workspace": PIPELINE_WORKSPACE,
            "details": rollback_result,
        }
    except Exception as rollback_exc:
        return {
            "eligible": True,
            "executed": True,
            "rolled_back": False,
            "workspace": PIPELINE_WORKSPACE,
            "reason": f"auto-rollback failed: {rollback_exc}",
        }


def _get_latest_project_metadata(project_id: str) -> dict[str, Any]:
    store = _load_terraform_deployments()
    latest_id = store["latest_by_project"].get(project_id)
    if not latest_id:
        return {}
    metadata = store["deployments"].get(latest_id, {})
    return metadata if isinstance(metadata, dict) else {}


def _read_runtime_tfvars_map(deployment_id: str) -> dict[str, str]:
    tfvars_file = runtime_tfvars_path(deployment_id)
    if not tfvars_file.exists():
        return {}

    parsed: dict[str, str] = {}
    for raw_line in tfvars_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not key:
            continue
        if value.startswith('"') and value.endswith('"') and len(value) >= 2:
            value = value[1:-1]
        parsed[key] = value
    return parsed


def _resolve_rollback_secret_plan(
    deployment_id: str,
    delete_secrets: bool,
    delete_sql_secret: bool,
) -> tuple[str | None, list[str], list[str]]:
    if not delete_secrets:
        return None, [], []

    store = _load_terraform_deployments()
    metadata = store.get("deployments", {}).get(deployment_id, {})
    metadata = metadata if isinstance(metadata, dict) else {}
    tfvars_values = _read_runtime_tfvars_map(deployment_id)

    project_id = (
        (metadata.get("project_id") if isinstance(metadata.get("project_id"), str) else None)
        or tfvars_values.get("project_id")
        or _resolve_gcp_project_id()
        or None
    )

    to_delete: list[str] = []
    skipped: list[str] = []

    aws_access_key_secret_id = (
        (metadata.get("aws_access_key_secret_id") if isinstance(metadata.get("aws_access_key_secret_id"), str) else None)
        or tfvars_values.get("aws_access_key_secret_id")
    )
    aws_secret_access_key_secret_id = (
        (metadata.get("aws_secret_access_key_secret_id") if isinstance(metadata.get("aws_secret_access_key_secret_id"), str) else None)
        or tfvars_values.get("aws_secret_key_secret_id")
    )
    sql_user_password_secret_id = (
        (metadata.get("sql_user_password_secret_id") if isinstance(metadata.get("sql_user_password_secret_id"), str) else None)
        or tfvars_values.get("sql_user_password_secret_id")
    )

    for secret_id in (aws_access_key_secret_id, aws_secret_access_key_secret_id):
        if secret_id and secret_id not in to_delete:
            to_delete.append(secret_id)

    if delete_sql_secret and sql_user_password_secret_id:
        if sql_user_password_secret_id not in to_delete:
            to_delete.append(sql_user_password_secret_id)
    elif sql_user_password_secret_id:
        skipped.append(sql_user_password_secret_id)

    return project_id, to_delete, skipped


def _resolve_orchestrator_service_name(
    *,
    project_id: str,
    terraform_outputs: dict[str, str | None],
    default_name: str,
) -> str:
    output_name = terraform_outputs.get("orchestrator_service_name")
    if output_name:
        return output_name

    latest = _get_latest_project_metadata(project_id)
    latest_name = latest.get("orchestrator_service_name")
    if isinstance(latest_name, str) and latest_name:
        return latest_name

    return default_name
    
def _fetch_rds_tables(*, jdbc_url: str, username: str, secret_ref: str) -> list[dict[str, Any]]:
    """
    Resolve the RDS password from Secret Manager, open a direct DB connection
    using the JDBC URL parsed into host/port/dbname components, run
    information_schema introspection, and return a list of table dicts.
    Supports mysql / postgres — inferred from the jdbc_url scheme.
    """
    # ── resolve password from Secret Manager ───────────────────────────────
    # secret_ref format: projects/<proj>/secrets/<name>/versions/<ver>
    gcp_project_id = _resolve_gcp_project_id()
    if not gcp_project_id:
        raise RuntimeError(
            "Cannot resolve GCP project for Secret Manager lookup. "
            "Set BACKEND_GCP_PROJECT_ID or GCP_PROJECT_ID."
        )
    password = get_secret(secret_id=secret_ref, gcp_project_id=gcp_project_id)

    # ── parse jdbc_url into connectable parts ───────────────────────────────
    # jdbc:mysql://host:port/dbname  or  jdbc:postgresql://host:port/dbname
    jdbc_pattern = re.compile(
        r"^jdbc:(?P<scheme>[^:]+)://(?P<host>[^:/]+)(?::(?P<port>\d+))?/(?P<dbname>[^?]+)"
    )
    match = jdbc_pattern.match(jdbc_url)
    if not match:
        raise RuntimeError(f"Cannot parse JDBC URL: {jdbc_url}")

    scheme  = match.group("scheme").lower()   # "mysql" | "postgresql"
    host    = match.group("host")
    port    = int(match.group("port") or (3306 if scheme == "mysql" else 5432))
    dbname  = match.group("dbname")

    # ── connect and introspect ──────────────────────────────────────────────
    if scheme == "mysql":
        conn = pymysql.connect(
            host=host,
            port=port,
            user=username,
            password=password,
            database=dbname,
            connect_timeout=10,
            cursorclass=pymysql.cursors.DictCursor,
        )
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT table_schema  AS `schema`,
                           table_name,
                           table_rows    AS row_count
                    FROM   information_schema.tables
                    WHERE  table_type   = 'BASE TABLE'
                      AND  table_schema = %s
                    ORDER  BY table_name
                    """,
                    (dbname,),
                )
                rows = cur.fetchall()
        finally:
            conn.close()

    elif scheme in {"postgresql", "postgres"}:
        conn = psycopg2.connect(
            host=host,
            port=port,
            user=username,
            password=password,
            dbname=dbname,
            connect_timeout=10,
        )
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT table_schema         AS schema,
                           table_name,
                           NULL::bigint         AS row_count
                    FROM   information_schema.tables
                    WHERE  table_type   = 'BASE TABLE'
                      AND  table_schema NOT IN ('pg_catalog', 'information_schema')
                    ORDER  BY table_schema, table_name
                    """,
                )
                rows = cur.fetchall()
        finally:
            conn.close()

    else:
        raise RuntimeError(f"Unsupported JDBC scheme '{scheme}' — only mysql/postgresql supported")

    return [
        {
            "schema":     str(r["schema"] if "schema" in r else r.get("schema", dbname)),
            "table_name": str(r["table_name"]),
            "row_count":  int(r["row_count"]) if r.get("row_count") is not None else None,
        }
        for r in rows
    ]
 

# ---------------------------------------------------------------------------
# Auth helpers
# --------------------------------------------------------------------------

def _bearer_token(authorization: str = Header(...)) -> str:
    """FastAPI dependency — extracts the Bearer token from the Authorization header."""
    parts = authorization.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        raise HTTPException(status_code=401, detail="Invalid Authorization header")
    return parts[1]


def get_current_user(request: Request) -> dict:
    """FastAPI dependency — returns the authenticated user from request state.

    The middleware already validated the token and stored the user in request.state.user.
    This dependency just retrieves it.

    Inject into any endpoint that requires an authenticated user:
        current_user: dict = Depends(get_current_user)

    Payload keys: sub (user_id), email, login_type, role, iat, exp.
    """
    user = getattr(request.state, "user", None)
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    return user


@app.get("/api/v1/audit-logs")
def list_audit_logs(
    env_id: str = Query(..., description="Environment UUID"),
    limit: int = Query(50, ge=1, le=200),
    entity_type: str | None = Query(None),
    action: str | None = Query(None),
    actor: str | None = Query(None),
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Return newest-first audit activity for one environment."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        clauses = ["env_id = %s::uuid"]
        params: list[Any] = [env_id]

        if entity_type:
            clauses.append("entity_type = %s")
            params.append(entity_type)
        if action:
            clauses.append("action = %s")
            params.append(action)
        if actor:
            clauses.append("created_by ILIKE %s")
            params.append(f"%{actor}%")

        params.append(limit)
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                f"""
                SELECT
                    audit_id::text,
                    env_id::text,
                    deployment_id,
                    entity_type,
                    entity_id::text,
                    entity_key,
                    action,
                    diff,
                    created_at,
                    created_by
                FROM audit_log
                WHERE {" AND ".join(clauses)}
                ORDER BY created_at DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()

        return {
            "items": [_serialize(dict(row)) for row in rows],
            "total": len(rows),
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


"""
ALL API ENDPOINTS
"""
@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/api/v1/validate/source/sqs")
def validate_source_sqs(req: SourceValidationRequest) -> dict[str, Any]:
    project_id = _resolve_gcp_project_id(req.gcp_project_id)

    try:
        access_key = None
        secret_key = None
        if req.auth_method == "access_key":
            using_secret_lookup = (
                (req.aws_access_key_secret_id and not req.aws_access_key_id)
                or (req.aws_secret_access_key_secret_id and not req.aws_secret_access_key)
            )
            if using_secret_lookup and not project_id:
                raise HTTPException(
                    status_code=400,
                    detail="gcp_project_id (or BACKEND_GCP_PROJECT_ID/GCP_PROJECT_ID env) is required for secret lookups",
                )
            access_key = _resolve_plain_or_secret(
                label="aws_access_key_id",
                plain_value=req.aws_access_key_id,
                secret_id=req.aws_access_key_secret_id,
                gcp_project_id=project_id,
            )
            secret_key = _resolve_plain_or_secret(
                label="aws_secret_access_key",
                plain_value=req.aws_secret_access_key,
                secret_id=req.aws_secret_access_key_secret_id,
                gcp_project_id=project_id,
            )
            result = validate_sqs_queue(
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                aws_region=req.aws_region,
                sqs_queue_url=req.sqs_queue_url,
                sqs_queue_name=req.sqs_queue_name,
            )
        else:
            result = validate_sqs_connector(
                queue_url=req.sqs_queue_url or "",
                aws_region=req.aws_region,
                auth_method=req.auth_method,
                access_key_id=access_key,
                secret_access_key=secret_key,
                aws_oidc_role_arn=_resolve_streaming_oidc_role_arn(req.aws_oidc_role_arn),
                aws_oidc_audience=_resolve_streaming_aws_oidc_audience(project_id),
            )
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"SQS validation failed: {exc}",
        ) from exc

    return {"ok": True, **result}


@app.post("/api/v1/validate/sinks")
def validate_sinks(req: SinkValidationRequest) -> dict[str, Any]:
    if not req.pubsub and not req.bigquery:
        raise HTTPException(status_code=400, detail="At least one sink must be provided")

    response: dict[str, Any] = {"ok": True}

    try:
        if req.pubsub:
            response["pubsub_topic"] = validate_pubsub_topic(
                req.pubsub.gcp_project_id, 
                req.pubsub.topic_id)
        if req.bigquery:
            response["bigquery_table"] = validate_bq_table(
                req.bigquery.bq_project_id,
                req.bigquery.dataset_id,
                req.bigquery.table_id,
            )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Sink validation failed: {exc}") from exc

    return response


def _rbac_seed_permissions_from_file() -> list[dict[str, Any]]:
    data = json.loads(RBAC_PERMISSIONS_FILE.read_text(encoding="utf-8"))
    items: list[dict[str, Any]] = []
    for entry in data:
        role = str(entry.get("role", "")).strip().lower()
        for capability in entry.get("capabilities", []):
            cap = str(capability).strip()
            if role and cap:
                items.append({"role": role, "capability": cap, "scopes": []})
    return items


@app.post("/api/v1/rbac/permissions")
def upsert_rbac_permissions(
    req: RbacPermissionsUpsertRequest | None = None,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    if req and req.permissions:
        items = [item.model_dump() for item in req.permissions]
    else:
        items = _rbac_seed_permissions_from_file()

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            for item in items:
                cur.execute(
                    """
                    INSERT INTO rbac_permissions (role, capability, scopes, created_by)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT (role, capability) DO UPDATE SET
                        scopes = EXCLUDED.scopes,
                        updated_at = NOW()
                    """,
                    (
                        str(item["role"]).strip().lower(),
                        str(item["capability"]).strip(),
                        psycopg2.extras.Json(item.get("scopes") or []),
                        current_user.get("email", "api"),
                    ),
                )
        db_conn.commit()
        global _RBAC_ROLE_CAPABILITIES
        refreshed: dict[str, set[str]] = {}
        with db_conn.cursor() as cur:
            cur.execute("SELECT role, capability FROM rbac_permissions")
            for role, capability in cur.fetchall():
                refreshed.setdefault(str(role), set()).add(str(capability))
        _RBAC_ROLE_CAPABILITIES = refreshed
        return {"ok": True, "upserted": len(items)}
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/rbac/capabilities", response_model=RbacCapabilitiesResponse)
def list_rbac_capabilities(_: dict = Depends(get_current_user)) -> RbacCapabilitiesResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute("SELECT DISTINCT capability FROM rbac_permissions ORDER BY capability")
            rows = cur.fetchall()
        return RbacCapabilitiesResponse(capabilities=[r[0] for r in rows])
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/rbac/roles", response_model=RbacRolesCapabilitiesResponse)
def list_rbac_roles(_: dict = Depends(get_current_user)) -> RbacRolesCapabilitiesResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT role, capability
                FROM rbac_permissions
                ORDER BY role, capability
                """
            )
            rows = cur.fetchall()
        roles: dict[str, list[str]] = {}
        for role, capability in rows:
            roles.setdefault(role, []).append(capability)
        return RbacRolesCapabilitiesResponse(roles=roles)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/rbac/me/capabilities", response_model=RbacMyCapabilitiesResponse)
def get_my_capabilities(current_user: dict = Depends(get_current_user)) -> RbacMyCapabilitiesResponse:
    """
    Returns RBAC capabilities for the currently authenticated user's role only.

    - Role is extracted from the validated JWT (set by auth middleware).
    - Capabilities are resolved from the in-memory _RBAC_ROLE_CAPABILITIES cache
      (no database query — instant response).
    - Returns ONLY the capabilities for that specific role.

    Example response for a 'developer' user:
        {
            "role": "developer",
            "capabilities": ["batch.execute", "batch.read", ...]
        }
    """
    role = str(current_user.get("role") or "").lower().strip()
    capabilities = sorted(_RBAC_ROLE_CAPABILITIES.get(role, set()))
    return RbacMyCapabilitiesResponse(role=role, capabilities=capabilities)



@app.post("/api/v1/validate/batch/table-config", response_model=BatchTableConfigValidateResponse)
def validate_batch_table_config(
    req: BatchTableConfigValidateRequest,
    _: dict = Depends(get_current_user),
) -> BatchTableConfigValidateResponse:
    errors: list[str] = []
    warnings: list[str] = []

    if req.load_type not in ("FULL_LOAD", "INCREMENTAL"):
        errors.append(f"load_type must be FULL_LOAD or INCREMENTAL, got '{req.load_type}'")

    if req.load_type == "INCREMENTAL" and not req.incremental_column and not req.filter_condition:
        errors.append(
            "incremental_column is required when load_type is INCREMENTAL unless filter_condition is configured"
        )
    if req.load_type == "INCREMENTAL" and req.filter_condition and not req.incremental_column:
        warnings.append("Incremental load will rely on filter_condition because no watermark column is configured")

    if req.scd_type == "SCD2" and not req.merge_key:
        errors.append("merge_key is required when scd_type is SCD2")

    SCD2_RESERVED = {"eff_from", "eff_to", "is_current", "is_active"}
    if req.scd_type == "SCD2" and req.columns:
        col_names = {c.column_name.lower() for c in req.columns}
        conflicts = col_names & SCD2_RESERVED
        if conflicts:
            errors.append(f"Column name(s) conflict with SCD2 reserved fields: {sorted(conflicts)}")

    if req.merge_key and req.columns:
        col_names = {c.column_name for c in req.columns}
        for key in req.merge_key.split(","):
            key = key.strip()
            if key and key not in col_names:
                errors.append(f"merge_key column '{key}' not found in columns list")

    if req.filter_condition:
        for banned in (";", "--", "/*"):
            if banned in req.filter_condition:
                errors.append(f"filter_condition contains disallowed sequence '{banned}'")
                break

    if errors:
        raise HTTPException(status_code=422, detail=errors)

    return BatchTableConfigValidateResponse(valid=True, warnings=warnings)

@app.post("/api/v1/validate/source/db")
def validate_source_db(
    req: DbSourceValidationRequest,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """
    Validate RDS connection credentials.
    Requires: db_type, jdbc_url, username, secret_ref (GCP Secret Manager), db_name
    """
    project_id = _resolve_gcp_project_id()
    meta_db_conn = None

    if _secret_ref_requires_project_id(req.secret_ref) and not project_id:
        raise HTTPException(
            status_code=400,
            detail="BACKEND_GCP_PROJECT_ID (or GCP_PROJECT_ID) env var is required when secret_ref is set",
        )

    if not req.password and not req.secret_ref:
        raise HTTPException(
            status_code=422,
            detail="Either password or secret_ref is required",
        )

    try:
        password = _resolve_plain_or_secret(
            label="password",
            plain_value=req.password,
            secret_id=req.secret_ref,
            gcp_project_id=project_id or "",
        )
        if req.connection_mode == "ssh_tunnel":
            meta_db_conn = get_db_connection()
            managed_jump_host_id = _resolve_managed_jump_bastion_id(
                db_conn=meta_db_conn,
                env_id=req.env_id,
                jdbc_url=req.jdbc_url,
                db_name=req.db_name,
                project_id=project_id or "",
                connection_mode=req.connection_mode,
                jump_bastion_id=req.jump_bastion_id,
                jump_host=req.jump_host,
                jump_user=req.jump_user,
                network_provider=req.network_provider,
                network_region=req.network_region,
                network_account_id=req.network_account_id,
                control_plane_role_arn=req.control_plane_role_arn,
            )
            jump_host_cfg = _resolve_jump_host_cfg(
                db_conn=meta_db_conn,
                project_id=project_id or "",
                jump_bastion_id=managed_jump_host_id,
                jump_host=req.jump_host,
                jump_port=req.jump_port,
                jump_user=req.jump_user,
                jump_private_key_secret_ref=req.jump_private_key_secret_ref,
                tunnel_target_host_override=req.tunnel_target_host_override,
                tunnel_target_port_override=req.tunnel_target_port_override,
                tunnel_connect_timeout_sec=req.tunnel_connect_timeout_sec,
                tunnel_keepalive_sec=req.tunnel_keepalive_sec,
            )
        else:
            jump_host_cfg = None

        result = validate_db_source(
            db_type=req.db_type,
            jdbc_url=req.jdbc_url,
            username=req.username or "",
            password=password,
            db_name=req.db_name,
            connection_mode=req.connection_mode,
            jump_host_cfg=jump_host_cfg,
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"DB validation failed: {exc}",
        ) from exc
    finally:
        if meta_db_conn is not None:
            release_db_connection(meta_db_conn)

    return {"ok": True, "valid": True, **result}


def _resolve_sa_email_from_outputs(terraform_outputs: dict[str, str | None]) -> str:
    """
    Try to derive a service-account e-mail from terraform outputs.
    """
    candidates = (
        "function_sa_email",
        "runtime_service_account",
        "runtime_service_account_email",
        "streaming_cf_runtime_sa_email",
        "service_account_email",
    )
    for key in candidates:
        val = terraform_outputs.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    return "No service account was found."

def _execute_deployment(req: DeploymentRequest) -> None:
    pipeline_id: str | None = None
    has_inmemory_lock = _acquire_project_inmemory_lock(req.project_id)
    if not has_inmemory_lock:
        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="FAILED",
            stage="FAILED",
            details={
                "error": (
                    f"Another deployment is already in progress for project '{req.project_id}'. "
                    "Retry after the active deployment completes."
                )
            },
            pipeline_id=None,
            triggered_by=req.created_by,
            error_message=f"Concurrent deployment blocked for project {req.project_id}",
            mark_ended=True,
        )
        return

    try:
        gcp_project_id = _resolve_gcp_project_id(req.project_id)
        if not gcp_project_id:
            raise RuntimeError("Missing project id for Secret Manager operations")
        deployment_defaults = _load_deployment_defaults()
        latest_project_metadata = _get_latest_project_metadata(req.project_id)
        pinned_region = latest_project_metadata.get("region")
        pinned_location = latest_project_metadata.get("location")
        requested_region = (req.region or "").strip()
        requested_location = (req.location or "").strip()
        default_region = _resolve_default_terraform_region()
        effective_region = (
            pinned_region
            if isinstance(pinned_region, str) and pinned_region
            else (requested_region or default_region)
        )
        # Keep GCP service location aligned with deployment region by default.
        effective_location = (
            pinned_location
            if isinstance(pinned_location, str) and pinned_location
            else (requested_location or effective_region)
        )

        project_prefix = _derive_project_prefix(req.project_id, req.project_prefix)
        pipeline_prefix = _derive_pipeline_prefix(project_prefix, req.pipeline_prefix)
        queue_slug = (
            req.aws_sqs_queue_url.rstrip("/").split("/")[-1]
            if req.aws_sqs_queue_url
            else "pipeline"
        )
        pipeline_display_name = req.pipeline_name or f"streaming-{queue_slug}"
        project_suffix = _short_project_suffix(req.project_id, width=8)
        deployment_suffix = _short_deployment_suffix(req.deployment_id, width=8)
        vpc_name, subnet_name, subnet_cidr = _resolve_pipeline_network_settings(
            project_id=req.project_id,
            pipeline_prefix=pipeline_prefix,
            request_vpc_name=req.vpc_name,
            request_subnet_name=req.subnet_name,
            request_subnet_cidr=req.subnet_cidr,
        )

        sql_user_password, sql_user_password_secret_id = _resolve_project_sql_password_secret(
            project_id=req.project_id,
            pipeline_prefix=pipeline_prefix,
            gcp_project_id=gcp_project_id,
        )

        function_name_template = str(
            deployment_defaults.get("runtime", {}).get(
                "function_name_template",
                "{pipeline_prefix}-event-streaming-platform-fn-{deployment_suffix}",
            )
        )
        scheduler_job_template = str(
            deployment_defaults.get("scheduler", {}).get(
                "job_name_template",
                "{pipeline_prefix}-event-streaming-platform-job-{deployment_suffix}",
            )
        )
        db_name_template = str(
            deployment_defaults.get("database", {}).get(
                "name_template",
                "{pipeline_prefix}_{project_suffix}_db",
            )
        )
        db_user_template = str(
            deployment_defaults.get("database", {}).get(
                "user_template",
                "{pipeline_prefix}_{project_suffix}_user",
            )
        )
        db_instance_template = str(
            deployment_defaults.get("database", {}).get(
                "instance_name_template",
                "{pipeline_prefix}-pg",
            )
        )
        orchestrator_name_template = str(
            deployment_defaults.get("control_plane", {}).get(
                "orchestrator_service_name_template",
                "orchestrator-{pipeline_prefix}",
            )
        )
        legacy_orchestrator_name = str(
            deployment_defaults.get("control_plane", {}).get(
                "orchestrator_service_name",
                "streaming-orchestrator",
            )
        )
        orchestrator_default_name = _sanitize_resource_name(
            _format_name_template(
                orchestrator_name_template,
                project_id=req.project_id,
                project_prefix=project_prefix,
                project_suffix=project_suffix,
                pipeline_prefix=pipeline_prefix,
                deployment_id=req.deployment_id,
                deployment_suffix=deployment_suffix,
            )
        ) or _sanitize_resource_name(legacy_orchestrator_name) or "orchestrator"

        generated_function_name = _sanitize_resource_name(
            _format_name_template(
                function_name_template,
                project_id=req.project_id,
                project_prefix=project_prefix,
                project_suffix=project_suffix,
                pipeline_prefix=pipeline_prefix,
                deployment_id=req.deployment_id,
                deployment_suffix=deployment_suffix,
            )
        ) or f"{pipeline_prefix}-event-streaming-platform-fn-{deployment_suffix}"
        function_name = (req.function_name or "").strip() or _resolve_shared_streaming_function_name(generated_function_name)
        scheduler_job_name = _sanitize_resource_name(
            _format_name_template(
                scheduler_job_template,
                project_id=req.project_id,
                project_prefix=project_prefix,
                project_suffix=project_suffix,
                pipeline_prefix=pipeline_prefix,
                deployment_id=req.deployment_id,
                deployment_suffix=deployment_suffix,
            )
        ) or f"{pipeline_prefix}-event-streaming-platform-job-{deployment_suffix}"
        # All three DB identifiers are authoritative from the control-plane
        # tfvars (written during bootstrap). Fall back to derived templates only
        # when the tfvars file is absent (e.g. local dev without a control plane).
        cp_sql_instance = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "sql_instance_name") or "").strip()
        cp_sql_db      = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "sql_db_name")        or "").strip()
        cp_sql_user    = (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "sql_user_name")      or "").strip()

        sql_instance_name = cp_sql_instance if cp_sql_instance else _sanitize_sql_instance_name(
            _format_name_template(
                db_instance_template,
                project_id=req.project_id,
                project_prefix=project_prefix,
                project_suffix=project_suffix,
                pipeline_prefix=pipeline_prefix,
            )
        )
        sql_db_name = cp_sql_db if cp_sql_db else _sanitize_pg_identifier(
            _format_name_template(
                db_name_template,
                project_id=req.project_id,
                project_prefix=project_prefix,
                project_suffix=project_suffix,
                pipeline_prefix=pipeline_prefix,
            )
        )
        sql_user_name = cp_sql_user if cp_sql_user else _sanitize_pg_identifier(
            _format_name_template(
                db_user_template,
                project_id=req.project_id,
                project_prefix=project_prefix,
                project_suffix=project_suffix,
                pipeline_prefix=pipeline_prefix,
            )
        )

        scheduler_enabled = bool(deployment_defaults.get("scheduler", {}).get("enabled", True))
        scheduler_paused = bool(deployment_defaults.get("scheduler", {}).get("paused", True))
        scheduler_cron = str(deployment_defaults.get("scheduler", {}).get("cron", "*/25 * * * *"))
        scheduler_timezone = str(deployment_defaults.get("scheduler", {}).get("timezone", "Etc/UTC"))
        source_object_name = str(
            deployment_defaults.get("source_object_name")
            or f"artifacts/{pipeline_prefix}-streaming-fn.zip"
        )
        source_zip_path = str(deployment_defaults.get("source_zip_path", "../streaming/export/code.zip"))
        terraform_deployer_member = _resolve_terraform_deployer_member(
            deployment_defaults,
            req.terraform_deployer_member,
        )

        aws_access_key_id = ""
        aws_access_key_secret_id = None
        aws_secret_access_key = ""
        aws_secret_access_key_secret_id = None
        if req.auth_method == "access_key":
            aws_access_key_id, aws_access_key_secret_id = _resolve_or_upsert_secret(
                label="aws_access_key_id",
                plain_value=req.aws_access_key_id,
                secret_id=req.aws_access_key_secret_id,
                gcp_project_id=gcp_project_id,
                default_secret_id=_build_deployment_scoped_secret_id(
                    req.project_id,
                    req.deployment_id,
                    "aws-access-key-id",
                    pipeline_prefix,
                ),
            )
            aws_secret_access_key, aws_secret_access_key_secret_id = _resolve_or_upsert_secret(
                label="aws_secret_access_key",
                plain_value=req.aws_secret_access_key,
                secret_id=req.aws_secret_access_key_secret_id,
                gcp_project_id=gcp_project_id,
                default_secret_id=_build_deployment_scoped_secret_id(
                    req.project_id,
                    req.deployment_id,
                    "aws-secret-access-key",
                    pipeline_prefix,
                ),
            )

        source_bucket_name = _resolve_control_plane_source_bucket()
        if not source_bucket_name:
            raise RuntimeError(
                "Missing source_bucket_name. Select the shared GCS source bucket during "
                "control-plane deployment and rerun bootstrap option 1 before deploying pipelines."
            )

        stable_pipeline_id = _stable_pipeline_id(req.project_id, pipeline_prefix, "default-pipeline")
        existing_pipeline_id = _resolve_existing_pipeline_id(req.project_id, "default-pipeline")
        effective_pipeline_id = req.pipeline_id or existing_pipeline_id or stable_pipeline_id
        streaming_resource_name = _streaming_pipeline_resource_name(
            effective_pipeline_id,
            generated_function_name,
        )
        shared_streaming_cf_url = _resolve_shared_streaming_function_url(
            project_id=req.project_id,
            location=effective_location,
            function_name=function_name,
            latest_project_metadata=latest_project_metadata,
        )
        streaming_scheduler_target_uri = _resolve_streaming_scheduler_target_uri(
            shared_streaming_cf_url,
            latest_project_metadata=latest_project_metadata,
        )

        deployment_payload = req.model_copy(
            update={
                "project_prefix": project_prefix,
                "pipeline_prefix": pipeline_prefix,
                "region": effective_region,
                "location": effective_location,
                "terraform_deployer_member": terraform_deployer_member,
                "source_bucket_name": source_bucket_name,
                "source_object_name": source_object_name,
                "source_zip_path": source_zip_path,
                "vpc_name": vpc_name,
                "subnet_name": subnet_name,
                "subnet_cidr": subnet_cidr,
                "pipeline_id": effective_pipeline_id,
                "function_name": function_name,
                "shared_streaming_cf_url": shared_streaming_cf_url,
                "sql_db_name": sql_db_name,
                "sql_user_name": sql_user_name,
                "sql_instance_name": sql_instance_name,
                "scheduler_job_name": scheduler_job_name,
                "scheduler_enabled": scheduler_enabled,
                "scheduler_paused": scheduler_paused,
                "scheduler_cron": scheduler_cron,
                "scheduler_timezone": scheduler_timezone,
                "orchestrator_service_name": orchestrator_default_name,
                "sql_user_password": sql_user_password,
                "sql_user_password_secret_id": sql_user_password_secret_id,
                "aws_access_key_id": aws_access_key_id,
                "aws_access_key_secret_id": aws_access_key_secret_id,
                "aws_secret_access_key": aws_secret_access_key,
                "aws_secret_access_key_secret_id": aws_secret_access_key_secret_id,
            }
        )
        pipeline_id = deployment_payload.pipeline_id or effective_pipeline_id
        sql_db_name_value = deployment_payload.sql_db_name or sql_db_name
        sql_user_name_value = deployment_payload.sql_user_name or sql_user_name
        sql_user_password_value = deployment_payload.sql_user_password or sql_user_password
        scheduler_cron_value = deployment_payload.scheduler_cron or scheduler_cron
        post_terraform_result: dict[str, Any] = {}
        post_db_seed_result: dict[str, Any] = {}

        dataflow_template_path = ""
        if deployment_payload.runtime_mode == "dataflow":
            dataflow_template_path = (
                deployment_payload.dataflow_template_gcs_path
                or _get_platform_config_value("streaming_dataflow_flex_template_gcs_path")
            )
        tfvars = generate_runtime_tfvars(
            deployment_payload,
            dataflow_template_path=dataflow_template_path,
            scheduler_target_uri=streaming_scheduler_target_uri,
        )
        tfvars_path = write_runtime_tfvars(tfvars, deployment_payload.deployment_id)

        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="PACKAGING",
            details={
                "tfvars": str(tfvars_path),
                "deployment_request": _deployment_request_snapshot(deployment_payload),
            },
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
        )

        if not bool(tfvars.get("use_shared_streaming_function")):
            create_function_zip()

        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="TERRAFORM_APPLY",
            details={
                "tfvars": str(tfvars_path),
                "deployment_request": _deployment_request_snapshot(deployment_payload),
            },
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
        )

        if deployment_payload.runtime_mode == "dataflow" and deployment_payload.force_dataflow_restart:
            _set_deployment_status(
                deployment_id=req.deployment_id,
                status="RUNNING",
                stage="DATAFLOW_RESTART_PREP",
                details={
                    "tfvars": str(tfvars_path),
                    "deployment_request": _deployment_request_snapshot(deployment_payload),
                },
                pipeline_id=pipeline_id,
                triggered_by=req.created_by,
            )
            tainted = force_replace_streaming_dataflow_job(tfvars_path)
            logger.info(
                "Dataflow restart prep for deployment_id=%s pipeline_id=%s tainted=%s",
                req.deployment_id,
                pipeline_id,
                tainted,
            )

        run_terraform(tfvars_path)
        post_terraform_result = run_test_gate("post_terraform")

        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="METADATA_SYNC",
            details={},
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
        )

        terraform_outputs = {
            "cloudsql_private_ip": read_terraform_output("cloudsql_private_ip"),
            "cloudsql_instance_name": read_terraform_output("cloudsql_instance_name"),
            "function_http_url": read_terraform_output("function_http_url"),
            "scheduler_job_name": read_terraform_output("scheduler_job_name"),
            "scheduler_target_uri": read_terraform_output("scheduler_target_uri") or streaming_scheduler_target_uri,
            "orchestrator_service_name": read_terraform_output("orchestrator_service_name"),
            "orchestrator_url": read_terraform_output("orchestrator_url"),
            "relay_pubsub_topic": read_terraform_output("relay_pubsub_topic"),
            "relay_pubsub_subscription": read_terraform_output("relay_pubsub_subscription"),
            "dataflow_job_id": read_terraform_output("dataflow_job_id"),
            "dataflow_job_name": read_terraform_output("dataflow_job_name"),
        }

        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="API_GATEWAY_SYNC",
            details={},
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
        )
        api_gateway_url = _get_platform_config_value("api_gateway_url")
        if api_gateway_url:
            terraform_outputs["api_gateway_url"] = api_gateway_url

        private_db_host = terraform_outputs["cloudsql_private_ip"]
        sql_instance_name = terraform_outputs["cloudsql_instance_name"] or ""
        use_public_sql_ip = _use_public_sql_ip_mode()
        if use_public_sql_ip:
            if not sql_instance_name:
                raise RuntimeError(
                    "USE_PUBLIC_SQL_IP is enabled but Terraform output 'cloudsql_instance_name' is missing"
                )
            db_host = _resolve_cloudsql_public_ip(req.project_id, sql_instance_name)
            if not db_host:
                raise RuntimeError(
                    f"USE_PUBLIC_SQL_IP is enabled but no public IP found for Cloud SQL instance "
                    f"'{sql_instance_name}'. Enable public IP on Cloud SQL or disable USE_PUBLIC_SQL_IP."
                )
        else:
            db_host = private_db_host
            if not db_host:
                raise RuntimeError("Could not resolve Cloud SQL private IP from Terraform output 'cloudsql_private_ip'")

        db_host_secret_id = _build_project_stable_db_secret_id(
            req.project_id, pipeline_prefix, "db-host"
        )
        db_name_secret_id = _build_project_stable_db_secret_id(
            req.project_id, pipeline_prefix, "db-name"
        )
        db_user_secret_id = _build_project_stable_db_secret_id(
            req.project_id, pipeline_prefix, "db-user"
        )
        upsert_secret(secret_id=db_host_secret_id, value=db_host, gcp_project_id=gcp_project_id)
        upsert_secret(secret_id=db_name_secret_id, value=sql_db_name_value, gcp_project_id=gcp_project_id)
        upsert_secret(secret_id=db_user_secret_id, value=sql_user_name_value, gcp_project_id=gcp_project_id)

        db_conn = None
        try:
            db_conn = get_db_connection_for_params(
                db_host=db_host,
                db_port=5432,
                db_name=sql_db_name_value,
                db_user=sql_user_name_value,
                db_password=sql_user_password_value,
            )
            _sync_current_environment_metadata(
                db_conn,
                created_by=req.created_by,
                requested_env_name=deployment_payload.env_name,
            )
            db_conn.commit()

            #Added a new status such that in this step
            _set_deployment_status(
                deployment_id=req.deployment_id,
                status="RUNNING",
                stage="PERSISTING_PIPELINE",
                details={},
                pipeline_id=pipeline_id,
                triggered_by=req.created_by,
            )
            service_account_email = _resolve_sa_email_from_outputs(terraform_outputs)
            draft_connector_ids = _load_streaming_pipeline_connector_ids(db_conn, pipeline_id)

            persist_ids = persist_pipeline_to_db(
                db_conn=db_conn,
                # identity
                project_id=deployment_payload.project_id,
                env_name=_resolve_control_plane_env_name(deployment_payload.env_name),
                pipeline_id=pipeline_id,
                pipeline_name=pipeline_display_name,
                deployment_id=req.deployment_id,
                created_by=deployment_payload.created_by,
                # location
                region=deployment_payload.region,
                vpc_name=deployment_payload.vpc_name,
                # source
                aws_sqs_queue_url=deployment_payload.aws_sqs_queue_url,
                aws_region=deployment_payload.aws_region,
                runtime_mode=deployment_payload.runtime_mode,
                auth_method=deployment_payload.auth_method,
                aws_oidc_role_arn=_resolve_streaming_oidc_role_arn(deployment_payload.aws_oidc_role_arn),
                aws_access_key_secret_id=aws_access_key_secret_id,
                aws_secret_access_key_secret_id=aws_secret_access_key_secret_id,
                source_connector_id=draft_connector_ids["source_connector_id"],
                # sinks
                pubsub_topic_name=deployment_payload.pubsub_topic_name,
                bq_project_id=deployment_payload.bq_project_id or deployment_payload.project_id,
                bq_dataset_id=deployment_payload.bq_dataset_id,
                bq_table_id=deployment_payload.bq_table_id,
                pubsub_connector_id=draft_connector_ids["pubsub_connector_id"],
                bq_connector_id=draft_connector_ids["bq_connector_id"],
                # runtime
                service_account_email=service_account_email,
                dataflow_template_gcs_path=dataflow_template_path or None,
                dataflow_job_id=terraform_outputs.get("dataflow_job_id") or None,
                dataflow_job_name=terraform_outputs.get("dataflow_job_name") or None,
                dataflow_region=deployment_payload.location or deployment_payload.region,
                runtime_pubsub_topic=terraform_outputs.get("relay_pubsub_topic") or None,
                runtime_pubsub_subscription=terraform_outputs.get("relay_pubsub_subscription") or None,
                worker_machine_type=str(tfvars.get("worker_machine_type") or "n1-standard-2"),
                min_workers=int(tfvars.get("min_workers") or 1),
                max_workers=int(tfvars.get("max_workers") or 5),
                dataflow_subnetwork=f"regions/{deployment_payload.location}/subnetworks/{deployment_payload.subnet_name}",
                dataflow_temp_location=f"gs://{deployment_payload.source_bucket_name}/dataflow-temp/{streaming_resource_name}",
                dataflow_staging_location=f"gs://{deployment_payload.source_bucket_name}/dataflow-staging/{streaming_resource_name}",
                dlq_topic=None,
                # schedule
                scheduler_cron=scheduler_cron_value,
                function_timeout_seconds=1800,
                # wizard selections (all optional)
                contract=deployment_payload.contract.dict() if deployment_payload.contract else None,
                contract_id=deployment_payload.contract_id,
                dedupe_policy=deployment_payload.dedupe_policy.dict() if deployment_payload.dedupe_policy else None,
                dq_mappings=[m.dict() for m in deployment_payload.dq_mappings] if deployment_payload.dq_mappings else None,
                alert_configs=[a.dict() for a in deployment_payload.alert_configs] if deployment_payload.alert_configs else None,
            )
            logger.info(
                "Pipeline persisted to DB: deployment_id=%s env_id=%s pipeline_id=%s "
                "source=%s pubsub=%s bq=%s",
                req.deployment_id,
                persist_ids["env_id"],
                persist_ids["pipeline_id"],
                persist_ids["source_connector_id"],
                persist_ids["pubsub_connector_id"],
                persist_ids["bq_connector_id"],
            )
            post_db_seed_result = run_test_gate("post_db_seed")
        finally:
            if db_conn is not None:
                release_db_connection_for_params(
                    db_conn,
                    db_host=db_host,
                    db_port=5432,
                    db_name=sql_db_name_value,
                    db_user=sql_user_name_value,
                    db_password=sql_user_password_value,
                )
        orchestrator_service_name = _resolve_orchestrator_service_name(
            project_id=req.project_id,
            terraform_outputs=terraform_outputs,
            default_name=orchestrator_default_name,
        )
        scheduler_job_name = terraform_outputs["scheduler_job_name"] or deployment_payload.scheduler_job_name

        if deployment_payload.scheduler_enabled:
            if not scheduler_job_name:
                raise RuntimeError("Scheduler is enabled but no scheduler job name was resolved")
            _set_deployment_status(
                deployment_id=req.deployment_id,
                status="RUNNING",
                stage="SCHEDULER_START",
                details={},
                pipeline_id=pipeline_id,
                triggered_by=req.created_by,
            )
            trigger_first_run_and_resume_scheduler(
                scheduler_job_name=scheduler_job_name,
                region=deployment_payload.region,
            )

        _record_terraform_deployment(
            deployment_id=req.deployment_id,
            metadata={
                "deployment_id": req.deployment_id,
                "project_id": deployment_payload.project_id,
                "region": deployment_payload.region,
                "location": deployment_payload.location,
                "vpc_name": deployment_payload.vpc_name,
                "subnet_name": deployment_payload.subnet_name,
                "subnet_cidr": deployment_payload.subnet_cidr,
                "function_name": deployment_payload.function_name,
                "streaming_pipeline_resource_name": streaming_resource_name,
                "scheduler_job_name": scheduler_job_name,
                "orchestrator_service_name": orchestrator_service_name,
                "orchestrator_url": terraform_outputs["orchestrator_url"],
                "cloudsql_private_ip": private_db_host,
                "cloudsql_instance_name": sql_instance_name,
                "db_host_used": db_host,
                "db_host_mode": "public" if use_public_sql_ip else "private",
                "db_host_secret_id": db_host_secret_id,
                "db_name_secret_id": db_name_secret_id,
                "db_user_secret_id": db_user_secret_id,
                "sql_user_password_secret_id": sql_user_password_secret_id,
                "aws_access_key_secret_id": aws_access_key_secret_id,
                "aws_secret_access_key_secret_id": aws_secret_access_key_secret_id,
                "terraform_outputs": terraform_outputs,
            },
        )

        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="POST_DEPLOY_CHECKS",
            details={},
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
        )
        scheduler_job_name_for_checks = scheduler_job_name or ""
        enabled_service_accounts = [
            "function_runtime",
            "function_build",
            "scheduler_invoker",
            "orchestrator_runtime",
        ]
        if deployment_payload.runtime_mode == "dataflow":
            enabled_service_accounts.append("streaming_dataflow_worker")
        if (_read_tfvars_value(CONTROL_PLANE_TFVARS_FILE, "deploy_api_gateway") or "").lower() == "true":
            enabled_service_accounts.append("api_gateway_invoker")
        post_deploy_result = run_post_deploy_checks(
            CheckContext(
                project_id=deployment_payload.project_id,
                function_name=deployment_payload.function_name or function_name,
                location=deployment_payload.location or effective_location,
                scheduler_job_name=scheduler_job_name_for_checks,
                orchestrator_service_name=orchestrator_service_name,
                pubsub_topic_name=deployment_payload.pubsub_topic_name or "",
                bq_dataset_id=deployment_payload.bq_dataset_id or "",
                use_vpc_connector=True,
                scheduler_enabled=bool(deployment_payload.scheduler_enabled),
                pipeline_prefix=deployment_payload.pipeline_prefix or "streaming",
                runtime_mode=deployment_payload.runtime_mode,
                enabled_service_accounts=enabled_service_accounts,
                terraform_outputs=terraform_outputs,
            )
        )
        if not post_deploy_result.get("ok", False):
            raise RuntimeError(f"Post-deploy checks failed: {post_deploy_result.get('failed_checks')}")

        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="SUCCEEDED",
            stage="COMPLETED",
            details={
                # --- Universal fields ---
                "pipeline_type": "streaming",
                "pipeline_id": pipeline_id,
                "pipeline_name": pipeline_display_name,
                # --- Infrastructure ---
                "infra": {
                    "project_id": deployment_payload.project_id,
                    "region": deployment_payload.region,
                    "location": deployment_payload.location,
                    "vpc_name": deployment_payload.vpc_name,
                    "subnet_name": deployment_payload.subnet_name,
                    "cloudsql_instance_name": terraform_outputs.get("cloudsql_instance_name"),
                    "cloudsql_private_ip": terraform_outputs.get("cloudsql_private_ip"),
                },
                # --- Scheduler (used by scheduler_manager to pause/resume/retrigger) ---
                "scheduler": {
                    "scheduler_job_name": scheduler_job_name,
                    "scheduler_url": (
                        f"projects/{deployment_payload.project_id}"
                        f"/locations/{deployment_payload.location}"
                        f"/jobs/{scheduler_job_name}"
                        if scheduler_job_name else None
                    ),
                    "scheduler_cron": deployment_payload.scheduler_cron,
                    "scheduler_timezone": deployment_payload.scheduler_timezone,
                    "scheduler_enabled": deployment_payload.scheduler_enabled,
                    "scheduler_paused": deployment_payload.scheduler_paused,
                } if deployment_payload.scheduler_enabled else None,
                # --- Streaming-specific resources ---
                "streaming": {
                    "function_name": deployment_payload.function_name,
                    "shared_function_name": deployment_payload.function_name,
                    "shared_function_url": terraform_outputs.get("function_http_url") or shared_streaming_cf_url,
                    "invoke_url": terraform_outputs.get("scheduler_target_uri") or streaming_scheduler_target_uri,
                    "pipeline_resource_name": streaming_resource_name,
                    "orchestrator_service_name": orchestrator_service_name,
                    "orchestrator_url": terraform_outputs.get("orchestrator_url"),
                },
                "batch": None,
                # --- Deployment outcomes (kept for audit/rollback) ---
                "test_gates": {
                    "post_terraform": post_terraform_result,
                    "post_db_seed": post_db_seed_result,
                },
                "post_deploy_checks": post_deploy_result,
            },
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
            mark_ended=True,
        )
        _finalize_runtime_resume_audit(deployment_id=req.deployment_id, status="completed")
    except Exception as exc:
        current_status = _STATUS_STORE.get(req.deployment_id)
        logger.exception(
            "Deployment %s failed in stage %s",
            req.deployment_id,
            current_status.stage if current_status is not None else "UNKNOWN",
        )
        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="FAILED_ROLLBACK_IN_PROGRESS",
            details={
                "error": str(exc),
                "rollback": {"started": True},
            },
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
            error_message=str(exc),
            mark_ended=False,
        )
        auto_rollback = _rollback_on_failure_if_safe(req, str(exc))
        failed_stage = "FAILED_ROLLED_BACK" if auto_rollback.get("rolled_back") else "FAILED"
        _set_deployment_status(
            deployment_id=req.deployment_id,
            status="FAILED",
            stage=failed_stage,
            details={"error": str(exc), "auto_rollback": auto_rollback},
            pipeline_id=pipeline_id,
            triggered_by=req.created_by,
            error_message=str(exc),
            mark_ended=True,
        )
        _finalize_runtime_resume_audit(deployment_id=req.deployment_id, status="failed", error=str(exc))
    finally:
        _release_project_inmemory_lock(req.project_id)


@app.post("/api/v1/deployments", response_model=DeploymentStatus)
def create_deployment(req: DeploymentRequest) -> DeploymentStatus:
    try:
        ensure_terraform_available()
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return _queue_streaming_deployment(req)


@app.post("/api/v1/storage/buckets/ensure")
def ensure_bucket(req: EnsureBucketRequest) -> dict[str, Any]:
    try:
        return ensure_source_bucket(
            project_id=req.project_id,
            location=req.location,
            bucket_name=req.bucket_name,
            prefix=req.prefix,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Bucket ensure/create failed: {exc}") from exc


@app.get("/api/v1/storage/buckets")
def get_project_buckets(project_id: str, prefix: str | None = None) -> dict[str, Any]:
    try:
        buckets = list_project_buckets(project_id=project_id, prefix=prefix)
        return {
            "project_id": project_id,
            "count": len(buckets),
            "buckets": buckets,
        }
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Bucket list failed: {exc}") from exc


@app.post("/api/v1/schema/apply")
def apply_schema(req: SchemaApplyRequest) -> dict[str, Any]:
    db_conn = None
    try:
        db_conn = get_connection(
            db_host=req.host,
            db_port=req.port,
            db_name=req.database,
            db_user=req.user,
            db_password=req.password,
        )
        return apply_control_plane_schema(db_conn=db_conn)
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Schema apply failed: {exc}") from exc
    finally:
        if db_conn is not None:
            try:
                db_conn.close()
            except Exception:
                pass


@app.get("/api/v1/deployments")
def list_deployments(
    project_id: str | None = None,
    env_id: str | None = None,
    pipeline_type: str | None = None,
    status: str | None = None,
    limit: int = Query(100, ge=1, le=500),
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    items_by_id: dict[str, dict[str, Any]] = {}

    if _has_db_connection_config() or _is_pytest_runtime():
        db_conn = None
        try:
            db_conn = get_db_connection()
            filters = ["1=1"]
            params: list[Any] = []
            if env_id:
                filters.append("(p.env_id = %s::uuid OR d.desired_spec_snapshot->>'env_id' = %s)")
                params.extend([env_id, env_id])
            if pipeline_type:
                filters.append("p.pipeline_type = %s")
                params.append(pipeline_type)
            if status:
                filters.append("upper(d.status) = upper(%s)")
                params.append(status)
            where = " AND ".join(filters)
            with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    f"""
                    SELECT
                        d.deployment_id::text,
                        d.pipeline_id::text,
                        p.name AS pipeline_name,
                        p.pipeline_type,
                        d.config_version,
                        d.desired_spec_snapshot,
                        d.status,
                        d.error_message,
                        d.started_at,
                        d.ended_at,
                        d.triggered_by
                    FROM deployments d
                    LEFT JOIN pipelines p ON p.pipeline_id = d.pipeline_id
                    WHERE {where}
                    ORDER BY COALESCE(d.started_at, d.ended_at) DESC NULLS LAST, d.deployment_id DESC
                    LIMIT %s
                    """,
                    params + [limit],
                )
                rows = cur.fetchall()
            for row in rows:
                record = _db_row_to_deployment_status(dict(row))
                items_by_id[record["deployment_id"]] = record
        except Exception as exc:
            logger.warning("deployments DB list failed: %s", exc)
        finally:
            if db_conn is not None:
                release_db_connection(db_conn)

    latest_by_project = {}

    items = list(items_by_id.values())
    if any(item.get("started_at") for item in items):
        items.sort(key=lambda item: str(item.get("started_at") or item.get("deployment_id") or ""), reverse=True)
    items = [_deployment_list_item(item) for item in items[:limit]]

    return {
        "count": len(items),
        "deployments": items,
        "latest_by_project": (
            {project_id: latest_by_project.get(project_id)}
            if project_id and latest_by_project.get(project_id)
            else latest_by_project
        ),
    }


@app.get("/api/v1/deployments/stats")
def get_deployment_stats(
    env_id: str | None = None,
    pipeline_id: str | None = None,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Return aggregate deployment counts from the deployments table.

    Counts are broken down by status (RUNNING / SUCCEEDED / FAILED) with an
    optional filter on env_id or pipeline_id.
    """
    db_stats: dict[str, int] = {"total": 0, "running": 0, "failed": 0, "succeeded": 0}

    if _has_db_connection_config() or _is_pytest_runtime():
        db_conn = None
        try:
            db_conn = get_db_connection()
            with db_conn.cursor() as cur:
                filters = ["1=1"]
                params: list[Any] = []

                if env_id:
                    # deployments joins to pipelines for env_id
                    filters.append(
                        "d.pipeline_id IN ("
                        "  SELECT pipeline_id FROM pipelines WHERE env_id = %s::uuid"
                        ")"
                    )
                    params.append(env_id)
                if pipeline_id:
                    filters.append("d.pipeline_id = %s::uuid")
                    params.append(pipeline_id)

                where = " AND ".join(filters)
                cur.execute(
                    f"""
                    SELECT
                        COUNT(*)                                             AS total,
                        COUNT(*) FILTER (WHERE d.status = 'RUNNING')        AS running,
                        COUNT(*) FILTER (WHERE d.status = 'FAILED')         AS failed,
                        COUNT(*) FILTER (WHERE d.status = 'SUCCEEDED')      AS succeeded
                    FROM deployments d
                    WHERE {where}
                    """,
                    params,
                )
                row = cur.fetchone()
            if row:
                db_stats = {
                    "total":     row[0] or 0,
                    "running":   row[1] or 0,
                    "failed":    row[2] or 0,
                    "succeeded": row[3] or 0,
                }
        except Exception as exc:
            logger.warning("deployments/stats DB query failed: %s", exc)
        finally:
            if db_conn is not None:
                release_db_connection(db_conn)

    return db_stats


@app.get("/api/v1/deployments/{deployment_id}")
def get_deployment(deployment_id: str) -> dict:
    if _has_db_connection_config() or _is_pytest_runtime():
        db_conn = None
        try:
            db_conn = get_db_connection()
            deployment = get_deployment_by_id(
                db_conn=db_conn,
                deployment_id=deployment_id,
            )
            if deployment:
                return _deployment_detail_item(_db_row_to_deployment_status(deployment))
        except Exception as exc:
            logger.warning(
                "DB lookup failed for deployment_id=%s: %s",
                deployment_id,
                exc,
            )
        finally:
            if db_conn is not None:
                release_db_connection(db_conn)

    raise HTTPException(
        status_code=404,
        detail=f"Deployment '{deployment_id}' not found",
    )


@app.post("/api/v1/deployments/{deployment_id}/redeploy", response_model=DeploymentStatus)
def redeploy_deployment(
    deployment_id: str,
    current_user: dict = Depends(get_current_user),
) -> DeploymentStatus:
    deployment = get_deployment(deployment_id)
    status = str(deployment.get("status") or "").upper()
    redeployable_statuses = {"FAILED", "SUCCEEDED"}
    if status not in redeployable_statuses:
        raise HTTPException(
            status_code=400,
            detail=(
                "Only failed or succeeded deployments can be redeployed. "
                f"Current status is '{status or 'UNKNOWN'}'."
            ),
        )

    details = deployment.get("details") if isinstance(deployment.get("details"), dict) else {}
    pipeline_type = deployment.get("pipeline_type") or details.get("pipeline_type")
    if pipeline_type and pipeline_type != "streaming":
        raise HTTPException(status_code=400, detail="Only streaming deployments can be redeployed from this endpoint")

    request_snapshot = details.get("deployment_request")
    if not isinstance(request_snapshot, dict):
        raise HTTPException(
            status_code=400,
            detail=(
                "Deployment cannot be redeployed because desired_spec_snapshot does not contain "
                "a deployment_request snapshot."
            ),
        )

    actor = current_user.get("email") or current_user.get("sub") or "system"
    pipeline_id = deployment.get("pipeline_id") or details.get("pipeline_id") or request_snapshot.get("pipeline_id")
    request_snapshot = _merge_current_streaming_config_into_redeploy_snapshot(
        pipeline_id=pipeline_id,
        snapshot=request_snapshot,
    )
    if request_snapshot.get("runtime_mode") == "dataflow":
        request_snapshot["force_dataflow_restart"] = True
    try:
        redeploy_req = _deployment_request_from_snapshot(
            deployment_id=deployment_id,
            snapshot=request_snapshot,
            created_by=actor,
        )
    except Exception as exc:
        raise HTTPException(status_code=400, detail=f"Invalid redeploy snapshot: {exc}") from exc

    return create_deployment(redeploy_req)


@app.post("/api/v1/deployments/{deployment_id}/status", response_model=DeploymentStatus)
def update_deployment_status_endpoint(
    deployment_id: str,
    req: DeploymentStatusUpdateRequest,
    current_user: dict = Depends(get_current_user),
) -> DeploymentStatus:
    details = dict(req.details or {})
    if req.pipeline_id:
        details["pipeline_id"] = req.pipeline_id
    if req.pipeline_type:
        details["pipeline_type"] = req.pipeline_type
    details.setdefault("triggered_by", req.triggered_by or current_user.get("email") or current_user.get("sub") or "system")
    if req.mark_ended:
        details.setdefault("ended_at", datetime.utcnow().isoformat() + "Z")
    else:
        details.setdefault("started_at", datetime.utcnow().isoformat() + "Z")

    return _set_deployment_status(
        deployment_id=deployment_id,
        status=req.status.upper(),
        stage=req.stage,
        details=details,
        pipeline_id=req.pipeline_id,
        triggered_by=req.triggered_by or current_user.get("email") or current_user.get("sub") or "system",
        error_message=req.error_message,
        mark_ended=req.mark_ended,
    )


@app.post("/api/v1/deployments/{deployment_id}/rollback", response_model=DeploymentStatus)
def rollback_deployment(deployment_id: str, req: RollbackRequest | None = None) -> DeploymentStatus:
    request = req or RollbackRequest()

    _STATUS_STORE[deployment_id] = DeploymentStatus(
        deployment_id=deployment_id,
        status="RUNNING",
        stage="ROLLBACK_PREPARING",
        details={},
    )

    tfvars_path = runtime_tfvars_path(deployment_id)
    if not tfvars_path.exists():
        failed = DeploymentStatus(
            deployment_id=deployment_id,
            status="FAILED",
            stage="ROLLBACK_FAILED",
            details={"error": f"Runtime tfvars file not found for deployment '{deployment_id}'", "tfvars": str(tfvars_path)},
        )
        _STATUS_STORE[deployment_id] = failed
        raise HTTPException(status_code=404, detail=failed.details["error"])

    try:
        _STATUS_STORE[deployment_id] = DeploymentStatus(
            deployment_id=deployment_id,
            status="RUNNING",
            stage="ROLLBACK_TERRAFORM_DESTROY",
            details={"tfvars": str(tfvars_path)},
        )
        logger.info(
            "Starting manual rollback for deployment_id=%s workspace=%s tfvars=%s delete_secrets=%s delete_sql_secret=%s",
            deployment_id,
            PIPELINE_WORKSPACE,
            tfvars_path,
            request.delete_secrets,
            request.delete_sql_secret,
        )
        destroy_result = run_terraform_destroy(tfvars_path)
        _record_terraform_rollback(deployment_id, destroy_result)

        secret_cleanup: dict[str, Any] = {
            "requested": request.delete_secrets,
            "delete_sql_secret": request.delete_sql_secret,
            "project_id": None,
            "deleted": [],
            "skipped": [],
            "errors": [],
        }
        if request.delete_secrets:
            project_id, delete_secret_ids, skipped_secret_ids = _resolve_rollback_secret_plan(
                deployment_id=deployment_id,
                delete_secrets=request.delete_secrets,
                delete_sql_secret=request.delete_sql_secret,
            )
            secret_cleanup["project_id"] = project_id
            secret_cleanup["skipped"] = skipped_secret_ids

            if not project_id:
                secret_cleanup["errors"].append("Could not resolve project_id for secret deletion")
            else:
                for secret_id in delete_secret_ids:
                    try:
                        deleted = delete_secret(secret_id=secret_id, gcp_project_id=project_id)
                        if deleted:
                            secret_cleanup["deleted"].append(secret_id)
                        else:
                            secret_cleanup["skipped"].append(secret_id)
                    except Exception as secret_exc:
                        secret_cleanup["errors"].append(f"{secret_id}: {secret_exc}")

        final_status = DeploymentStatus(
            deployment_id=deployment_id,
            status="SUCCEEDED",
            stage="ROLLED_BACK",
            details={
                "rollback": destroy_result,
                "secret_cleanup": secret_cleanup,
            },
        )
        _STATUS_STORE[deployment_id] = final_status
        return final_status
    except Exception as exc:
        failed = DeploymentStatus(
            deployment_id=deployment_id,
            status="FAILED",
            stage="ROLLBACK_FAILED",
            details={"error": str(exc), "tfvars": str(tfvars_path)},
        )
        _STATUS_STORE[deployment_id] = failed
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/api/v1/deployments/insert")
def insert_deployment_record(req: DeploymentInsertRequest) -> dict:
    db_conn = None
    try:
        db_conn = get_db_connection()
        deployment_id = insert_deployment(
            db_conn=db_conn,
            pipeline_id=req.pipeline_id,
            config_version=req.config_version,
            desired_spec_snapshot=req.desired_spec_snapshot,
            status=req.status,
            triggered_by=req.triggered_by,
        )

        return {
            "ok": True,
            "deployment_id": deployment_id,
        }

    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Batch-Connections endpoints
# ---------------------------------------------------------------------------

# Save a validated AWS RDS source connection to the control-plane DB
# ---------------------------------------------------------------------------
# Platform JDBC driver config — mirrors JDBC_DRIVER_CONFIG in generate_dags.py.
# These values are resolved at connection-save time from db_type; users never
# specify driver_class or driver_jar_gcs directly.
# ---------------------------------------------------------------------------
_JDBC_DRIVER_CONFIG: dict[str, dict[str, str]] = {
    "postgres": {
        "driver_class":   "org.postgresql.Driver",
        "driver_jar_tpl": "gs://{dataflow_bucket}/jars/postgresql-42.7.3.jar",
    },
    "mysql": {
        "driver_class":   "com.mysql.cj.jdbc.Driver",
        "driver_jar_tpl": "gs://{dataflow_bucket}/jars/mysql-connector-java-8.0.33.jar",
    },
    "mssql": {
        "driver_class":   "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "driver_jar_tpl": "gs://{dataflow_bucket}/jars/mssql-jdbc-12.4.2.jre11.jar",
    },
}


@app.post(
    "/api/v1/batch/jump-hosts/bootstrap-managed-network",
    response_model=BatchManagedNetworkBootstrapResponse,
)
def bootstrap_managed_batch_jump_host_network(
    req: BatchManagedNetworkBootstrapRequest,
    _: dict = Depends(get_current_user),
) -> BatchManagedNetworkBootstrapResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        env_name = _resolve_environment_name(db_conn, env_id=req.env_id)
        control_plane_role_arn = (req.control_plane_role_arn or "").strip() or _resolve_managed_jump_host_setting(
            env_id=req.env_id,
            runtime_key="batch_jump_host_control_plane_role_arn",
            platform_key="batch_jump_host_control_plane_role_arn",
            env_var="BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN",
            default=_resolve_batch_control_plane_role_arn(None),
        )
        if not control_plane_role_arn:
            raise HTTPException(status_code=422, detail="Missing managed bastion control-plane role ARN")

        vpc_id = (req.vpc_id or "").strip() or _resolve_managed_jump_host_setting(
            env_id=req.env_id,
            runtime_key="batch_jump_host_vpc_id",
            platform_key="batch_jump_host_vpc_id",
            env_var="BATCH_JUMP_HOST_VPC_ID",
        )
        if not vpc_id:
            raise HTTPException(status_code=422, detail="Missing managed bastion VPC ID")

        try:
            result = bootstrap_managed_jump_host_network(
                env_id=req.env_id,
                env_name=env_name,
                network_region=req.network_region,
                control_plane_role_arn=control_plane_role_arn,
                vpc_id=vpc_id,
                oidc_audience=_resolve_batch_aws_oidc_audience(),
                gcp_project_id=_resolve_gcp_project_id() or None,
                subnet_id=(req.subnet_id or "").strip() or None,
                subnet_cidr=(req.subnet_cidr or "").strip() or None,
                subnet_name=(req.subnet_name or "").strip() or None,
                security_group_id=(req.security_group_id or "").strip() or None,
                security_group_name=(req.security_group_name or "").strip() or None,
                allowed_ssh_cidrs=req.allowed_ssh_cidrs,
                min_available_ip_count=req.min_available_ip_count,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        persisted_keys: list[str] = []
        if req.persist_as_defaults:
            config_values = {
                "batch_jump_host_network_provider": (
                    "aws",
                    "string",
                    "Managed batch bastion network provider",
                ),
                "batch_jump_host_network_region": (
                    result["network_region"],
                    "resource_id",
                    "Managed batch bastion AWS region",
                ),
                "batch_jump_host_control_plane_role_arn": (
                    result["control_plane_role_arn"],
                    "resource_id",
                    "Managed batch bastion control-plane AWS role ARN",
                ),
                "batch_jump_host_vpc_id": (
                    result["vpc_id"],
                    "resource_id",
                    "Managed batch bastion VPC ID",
                ),
                "batch_jump_host_subnet_id": (
                    result["subnet_id"],
                    "resource_id",
                    "Managed batch bastion subnet ID",
                ),
                "batch_jump_host_security_group_id": (
                    result["security_group_id"],
                    "resource_id",
                    "Managed batch bastion security group ID",
                ),
            }
            _upsert_platform_config_rows(
                db_conn,
                env_id=req.env_id,
                values=config_values,
            )
            db_conn.commit()
            persisted_keys = sorted(config_values.keys())

        result["persisted_config_keys"] = persisted_keys
        return BatchManagedNetworkBootstrapResponse(**result)
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn is not None:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _resolve_batch_jdbc_driver(db_type: str) -> tuple[str, str]:
    """Return (driver_class, driver_jar_gcs_template) for a given db_type.

    driver_jar_gcs contains the {dataflow_bucket} placeholder — it is rendered
    at DAG generation time by generate_dags.py._resolve_jdbc_driver().
    Raises HTTPException 400 for unknown db_type.
    """
    cfg = _JDBC_DRIVER_CONFIG.get((db_type or "").lower())
    if not cfg:
        raise HTTPException(
            status_code=400,
            detail=f"Unknown db_type '{db_type}'. Supported: {', '.join(_JDBC_DRIVER_CONFIG)}",
    )
    return cfg["driver_class"], cfg["driver_jar_tpl"]


@app.post("/api/v1/batch/jump-hosts", response_model=BatchJumpHostResponse)
def create_batch_jump_host(
    req: BatchJumpHostRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> BatchJumpHostResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc)
        actor = current_user.get("email", "api")
        created = False
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT jump_host_id::text, private_key_secret_ref FROM batch_jump_host WHERE env_id = %s::uuid AND name = %s LIMIT 1",
                (req.env_id, req.name),
            )
            existing = cur.fetchone()

        secret_ref_to_store = (req.private_key_secret_ref or "").strip()
        project_id = _resolve_gcp_project_id()
        if secret_ref_to_store and project_id and not secret_ref_to_store.startswith("projects/"):
            secret_ref_to_store = _build_secret_version_ref(project_id, secret_ref_to_store)

        if existing:
            jump_host_id = existing[0]
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_jump_host
                    SET network_provider = %s, network_region = %s, network_account_id = %s,
                        control_plane_auth_mode = %s, control_plane_role_arn = %s,
                        host = %s, port = %s, username = %s,
                        private_key_secret_ref = %s, instance_id = %s, instance_type = %s,
                        vpc_id = %s, subnet_id = %s, security_group_id = %s,
                        status = %s, health_status = %s, notes = %s, updated_at = %s
                    WHERE jump_host_id = %s::uuid
                    """,
                    (
                        req.network_provider, req.network_region, req.network_account_id,
                        req.control_plane_auth_mode, req.control_plane_role_arn,
                        req.host, int(req.port or 22), req.username,
                        secret_ref_to_store or existing[1], req.instance_id, req.instance_type,
                        req.vpc_id, req.subnet_id, req.security_group_id,
                        req.status, req.health_status, req.notes, now, jump_host_id,
                    ),
                )
            response.status_code = 200
        else:
            jump_host_id = str(uuid.uuid4())
            created = True
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_jump_host (
                        jump_host_id, env_id, name, network_provider, network_region,
                        network_account_id, control_plane_auth_mode, control_plane_role_arn,
                        host, port, username, private_key_secret_ref, instance_id, instance_type,
                        vpc_id, subnet_id, security_group_id, status, health_status, notes,
                        created_at, updated_at, created_by
                    ) VALUES (
                        %s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    (
                        jump_host_id, req.env_id, req.name, req.network_provider, req.network_region,
                        req.network_account_id, req.control_plane_auth_mode, req.control_plane_role_arn,
                        req.host, int(req.port or 22), req.username, secret_ref_to_store or None,
                        req.instance_id, req.instance_type, req.vpc_id, req.subnet_id,
                        req.security_group_id, req.status, req.health_status, req.notes,
                        now, now, actor,
                    ),
                )
            response.status_code = 201
        db_conn.commit()
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=500, detail="Jump host could not be loaded after save")
        return _batch_jump_host_response_from_record(db_conn, record, created=created)
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/jump-hosts", response_model=BatchJumpHostOptionsResponse)
def list_batch_jump_hosts(
    env_id: str = Query(...),
    network_provider: str | None = Query(None),
    network_region: str | None = Query(None),
    network_account_id: str | None = Query(None),
    _: dict = Depends(get_current_user),
) -> BatchJumpHostOptionsResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute("SELECT jump_host_id::text FROM batch_jump_host WHERE env_id = %s::uuid ORDER BY created_at DESC", (env_id,))
            ids = [row[0] for row in cur.fetchall()]
        items = []
        for jump_host_id in ids:
            record = load_jump_host_record(db_conn, jump_host_id)
            if record:
                items.append(_batch_jump_host_response_from_record(db_conn, record, created=False))
        ranked_items, recommended_jump_host_id = _recommend_jump_hosts(
            items,
            network_provider=network_provider,
            network_region=network_region,
            network_account_id=network_account_id,
        )
        return BatchJumpHostOptionsResponse(
            jump_hosts=ranked_items,
            recommended_jump_host_id=recommended_jump_host_id,
            total=len(ranked_items),
        )
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/jump-hosts/options", response_model=BatchJumpHostOptionsResponse)
def list_batch_jump_host_options(
    env_id: str = Query(...),
    network_provider: str | None = Query(None),
    network_region: str | None = Query(None),
    network_account_id: str | None = Query(None),
    _: dict = Depends(get_current_user),
) -> BatchJumpHostOptionsResponse:
    return list_batch_jump_hosts(
        env_id=env_id,
        network_provider=network_provider,
        network_region=network_region,
        network_account_id=network_account_id,
        _={},
    )


@app.get("/api/v1/batch/jump-hosts/{jump_host_id}", response_model=BatchJumpHostResponse)
def get_batch_jump_host(
    jump_host_id: str,
    _: dict = Depends(get_current_user),
) -> BatchJumpHostResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")
        return _batch_jump_host_response_from_record(db_conn, record, created=False)
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/jump-hosts/ensure-managed", response_model=BatchJumpHostResponse)
def ensure_managed_batch_jump_host(
    req: DbSourceValidationRequest,
    user: dict = Depends(get_current_user),
) -> BatchJumpHostResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    if req.connection_mode != "ssh_tunnel":
        raise HTTPException(status_code=422, detail="Managed bastion is only applicable for ssh_tunnel mode")
    if (req.jump_host or "").strip() or (req.jump_user or "").strip():
        raise HTTPException(status_code=422, detail="Managed bastion ensure does not apply to custom jump host configuration")

    db_conn = None
    try:
        db_conn = get_db_connection()
        _ensure_environment_exists_for_request(db_conn, env_id=req.env_id)

        if (req.jump_bastion_id or "").strip():
            record = load_jump_host_record(db_conn, str(req.jump_bastion_id))
            if not record:
                raise HTTPException(status_code=404, detail=f"Jump host '{req.jump_bastion_id}' not found")
        else:
            project_id = _resolve_gcp_project_id() or ""
            ensure_kwargs = {
                "db_conn": db_conn,
                "env_id": req.env_id,
                "jdbc_url": req.jdbc_url,
                "db_name": req.db_name,
                "project_id": project_id,
                "network_provider": req.network_provider,
                "network_region": req.network_region,
                "network_account_id": req.network_account_id,
                "control_plane_role_arn": req.control_plane_role_arn,
            }
            try:
                record = _ensure_managed_jump_host_record(**ensure_kwargs)
            except HTTPException as exc:
                if exc.status_code != 422 or "Missing managed bastion configuration" not in str(exc.detail):
                    raise
                _sync_current_environment_metadata(
                    db_conn,
                    created_by=user.get("email", "api"),
                    sync_config=True,
                )
                db_conn.commit()
                record = _ensure_managed_jump_host_record(**ensure_kwargs)

        status_value = (record.get("status") or "").strip().lower()
        has_runtime_details = bool(str(record.get("instance_id") or "").strip() and str(record.get("host") or "").strip())
        if has_runtime_details and status_value not in {"active", "provisioning"}:
            record = _start_jump_host_record(
                db_conn=db_conn,
                jump_host_id=str(record["jump_host_id"]),
                project_id=_resolve_gcp_project_id() or "",
            )
        elif status_value not in {"active", "provisioning"} or not has_runtime_details:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_jump_host
                    SET status = 'provisioning',
                        health_status = COALESCE(NULLIF(health_status, ''), 'unknown'),
                        updated_at = NOW()
                    WHERE jump_host_id = %s::uuid
                    """,
                    (str(record["jump_host_id"]),),
                )
            db_conn.commit()
            threading.Thread(
                target=_provision_jump_host_async,
                kwargs={"jump_host_id": str(record["jump_host_id"])},
                daemon=True,
            ).start()
            record = load_jump_host_record(db_conn, str(record["jump_host_id"])) or record

        return _batch_jump_host_response_from_record(db_conn, record, created=False)
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


class BatchRuntimeJumpHostRequest(_PydanticBase):
    table_config_ids: list[str]
    dag_id: str | None = None
    dag_run_id: str | None = None


def _table_jump_host_payload(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "jump_host_id": str(record.get("jump_host_id") or ""),
        "jump_host": str(record.get("host") or ""),
        "jump_port": int(record.get("port") or 22),
        "jump_user": str(record.get("username") or ""),
        "jump_private_key_secret_ref": str(record.get("private_key_secret_ref") or ""),
        "status": str(record.get("status") or ""),
    }


def _upsert_jump_host_runtime_lease(
    db_conn,
    *,
    jump_host_id: str,
    dag_id: str | None,
    dag_run_id: str | None,
    lease_minutes: int = 360,
) -> None:
    if not (dag_id or "").strip() or not (dag_run_id or "").strip():
        return
    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO batch_jump_host_runtime_lease (
                lease_id, jump_host_id, dag_id, dag_run_id,
                acquired_at, heartbeat_at, expires_at
            ) VALUES (
                %s::uuid, %s::uuid, %s, %s, NOW(), NOW(), NOW() + (%s || ' minutes')::interval
            )
            ON CONFLICT (jump_host_id, dag_id, dag_run_id) DO UPDATE SET
                heartbeat_at = EXCLUDED.heartbeat_at,
                expires_at = EXCLUDED.expires_at
            """,
            (str(uuid.uuid4()), jump_host_id, dag_id, dag_run_id, str(int(lease_minutes))),
        )


def _release_jump_host_runtime_lease(
    db_conn,
    *,
    jump_host_id: str,
    dag_id: str | None,
    dag_run_id: str | None,
) -> None:
    if not (dag_id or "").strip() or not (dag_run_id or "").strip():
        return
    with db_conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM batch_jump_host_runtime_lease
            WHERE jump_host_id = %s::uuid
              AND dag_id = %s
              AND dag_run_id = %s
            """,
            (jump_host_id, dag_id, dag_run_id),
        )


def _has_active_jump_host_runtime_leases(db_conn, *, jump_host_id: str) -> bool:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM batch_jump_host_runtime_lease
            WHERE expires_at < NOW()
            """
        )
        cur.execute(
            """
            SELECT 1
            FROM batch_jump_host_runtime_lease
            WHERE jump_host_id = %s::uuid
              AND expires_at >= NOW()
            LIMIT 1
            """,
            (jump_host_id,),
        )
        return cur.fetchone() is not None


def _runtime_managed_jump_host_rows(db_conn, table_config_ids: list[str]) -> list[dict[str, Any]]:
    ids = [str(value).strip() for value in table_config_ids if str(value).strip()]
    if not ids:
        return []
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT DISTINCT
                tc.table_config_id::text,
                c.connection_id::text,
                c.env_id::text,
                c.jdbc_url,
                c.connection_mode,
                c.jump_bastion_id::text,
                c.jump_host,
                c.jump_user,
                c.network_provider,
                c.network_region,
                c.network_account_id,
                c.control_plane_role_arn
            FROM batch_table_config tc
            JOIN batch_connection_runtime c ON c.connection_id = tc.connection_id
            WHERE tc.table_config_id = ANY(%s::uuid[])
              AND tc.active = TRUE
            """,
            (ids,),
        )
        return [dict(row) for row in cur.fetchall()]


@app.post("/runtime/batch/jump-hosts/ensure-managed")
def runtime_ensure_managed_batch_jump_hosts(req: BatchRuntimeJumpHostRequest) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    ensured: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    tables: dict[str, dict[str, Any]] = {}
    try:
        db_conn = get_db_connection()
        project_id = _resolve_gcp_project_id() or ""
        for row in _runtime_managed_jump_host_rows(db_conn, req.table_config_ids):
            if (row.get("connection_mode") or "ssh_tunnel") != "ssh_tunnel":
                skipped.append({"connection_id": row.get("connection_id"), "reason": "connection_mode_not_ssh_tunnel"})
                continue
            if (row.get("jump_host") or "").strip() or (row.get("jump_user") or "").strip():
                skipped.append({"connection_id": row.get("connection_id"), "reason": "custom_jump_host"})
                continue
            record = _ensure_managed_jump_host(
                db_conn=db_conn,
                env_id=str(row["env_id"]),
                jdbc_url=str(row["jdbc_url"]),
                db_name=None,
                project_id=project_id,
                network_provider=row.get("network_provider"),
                network_region=row.get("network_region"),
                network_account_id=row.get("network_account_id"),
                control_plane_role_arn=row.get("control_plane_role_arn"),
            )
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_connection
                    SET jump_bastion_id = %s::uuid,
                        updated_at = NOW()
                    WHERE connection_id = %s::uuid
                    """,
                    (str(record["jump_host_id"]), str(row["connection_id"])),
                )
            _upsert_jump_host_runtime_lease(
                db_conn,
                jump_host_id=str(record["jump_host_id"]),
                dag_id=req.dag_id,
                dag_run_id=req.dag_run_id,
            )
            db_conn.commit()
            payload = _table_jump_host_payload(record)
            ensured.append(_batch_jump_host_response_from_record(db_conn, record, created=False).model_dump(mode="json"))
            tables[str(row["table_config_id"])] = payload
        return {"ok": True, "jump_hosts": ensured, "tables": tables, "skipped": skipped}
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/runtime/batch/jump-hosts/stop-managed")
def runtime_stop_managed_batch_jump_hosts(req: BatchRuntimeJumpHostRequest) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    stopped: list[dict[str, Any]] = []
    try:
        db_conn = get_db_connection()
        project_id = _resolve_gcp_project_id() or ""
        jump_host_ids = sorted({
            str(row.get("jump_bastion_id") or "").strip()
            for row in _runtime_managed_jump_host_rows(db_conn, req.table_config_ids)
            if str(row.get("jump_bastion_id") or "").strip()
               and not (row.get("jump_host") or "").strip()
               and not (row.get("jump_user") or "").strip()
        })
        for jump_host_id in jump_host_ids:
            _release_jump_host_runtime_lease(
                db_conn,
                jump_host_id=jump_host_id,
                dag_id=req.dag_id,
                dag_run_id=req.dag_run_id,
            )
            if _has_active_jump_host_runtime_leases(db_conn, jump_host_id=jump_host_id):
                db_conn.commit()
                continue
            record = _stop_jump_host_record(db_conn=db_conn, jump_host_id=jump_host_id, project_id=project_id)
            stopped.append(_batch_jump_host_response_from_record(db_conn, record, created=False).model_dump(mode="json"))
        return {"ok": True, "jump_hosts": stopped}
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/jump-hosts/{jump_host_id}/validate")
def validate_batch_jump_host(
    jump_host_id: str,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")
        project_id = _resolve_gcp_project_id() or ""
        if not record.get("private_key_secret_ref"):
            raise HTTPException(status_code=422, detail="Jump host has no private_key_secret_ref")
        cfg = JumpHostConfig(
            host=str(record.get("host") or ""),
            port=int(record.get("port") or 22),
            username=str(record.get("username") or "ec2-user"),
            private_key_pem=get_secret(str(record["private_key_secret_ref"]), project_id),
        )
        with SshTunnel(cfg, remote_host="127.0.0.1", remote_port=22):
            pass
        with db_conn.cursor() as cur:
            cur.execute("UPDATE batch_jump_host SET health_status = 'healthy', updated_at = NOW() WHERE jump_host_id = %s::uuid", (jump_host_id,))
        db_conn.commit()
        return {"ok": True, "jump_host_id": jump_host_id, "health_status": "healthy"}
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn is not None:
            with db_conn.cursor() as cur:
                cur.execute("UPDATE batch_jump_host SET health_status = 'unhealthy', updated_at = NOW() WHERE jump_host_id = %s::uuid", (jump_host_id,))
                db_conn.commit()
        raise HTTPException(status_code=422, detail=f"Jump host validation failed: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/jump-hosts/{jump_host_id}/repair")
def repair_batch_jump_host(
    jump_host_id: str,
    req: BatchJumpHostActionRequest,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")
        result = repair_jump_host_network(record) if req.repair_network else {"ok": True, "action": "noop"}
        with db_conn.cursor() as cur:
            cur.execute("UPDATE batch_jump_host SET health_status = 'healthy', updated_at = NOW() WHERE jump_host_id = %s::uuid", (jump_host_id,))
        db_conn.commit()
        return {"jump_host_id": jump_host_id, **result}
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Jump host repair failed: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/jump-hosts/{jump_host_id}/provision")
def provision_batch_jump_host(
    jump_host_id: str,
    req: BatchJumpHostActionRequest,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        record = load_jump_host_record(db_conn, jump_host_id)
        if not record:
            raise HTTPException(status_code=404, detail=f"Jump host '{jump_host_id}' not found")
        if not _resolve_gcp_project_id():
            raise HTTPException(
                status_code=400,
                detail="BACKEND_GCP_PROJECT_ID (or GCP_PROJECT_ID) is required to provision jump hosts",
            )
        project_id = _resolve_gcp_project_id() or ""
        provision_payload = dict(record)
        provision_payload["oidc_audience"] = _resolve_batch_aws_oidc_audience(project_id)
        provision_payload["gcp_project_id"] = project_id
        secret_ref, ssh_public_key = _rotate_jump_host_ssh_key(
            db_conn,
            jump_host_id=jump_host_id,
            record=record,
            project_id=project_id,
        )
        provision_payload["private_key_secret_ref"] = secret_ref
        provision_payload["ssh_public_key"] = ssh_public_key
        result = provision_jump_host(provision_payload)
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_jump_host
                SET instance_id = %s,
                    host = %s,
                    port = %s,
                    username = %s,
                    status = 'active',
                    updated_at = NOW()
                WHERE jump_host_id = %s::uuid
                """,
                (
                    result.get("instance_id"),
                    result.get("host"),
                    22,
                    result.get("username") or record.get("username") or "ec2-user",
                    jump_host_id,
                ),
            )
        db_conn.commit()
        return {"jump_host_id": jump_host_id, **result}
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Jump host provisioning failed: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


_BATCH_CONNECTOR_TYPES = (
    {
        "batch_connector_type": "rdbms",
        "name": "Relational Database",
        "enabled": True,
        "capabilities": ["validate", "discover_tables", "discover_columns"],
    },
    {
        "batch_connector_type": "google_sheets",
        "name": "Google Sheets",
        "enabled": True,
        "capabilities": ["validate", "discover_sheets", "discover_columns", "extract"],
    },
    {
        "batch_connector_type": "google_drive",
        "name": "Google Drive",
        "enabled": True,
        "capabilities": ["validate", "discover_files", "extract"],
    },
    {
        "batch_connector_type": "aws_s3",
        "name": "Amazon S3",
        "enabled": False,
        "capabilities": [],
    },
    {
        "batch_connector_type": "webhook_landing",
        "name": "Webhook Landing",
        "enabled": False,
        "capabilities": [],
    },
)


def _batch_connector_summary(record: dict[str, Any]) -> BatchConnectorSummary:
    return BatchConnectorSummary(
        batch_connector_id=str(record["batch_connector_id"]),
        env_id=str(record["env_id"]),
        name=str(record["name"]),
        batch_connector_type=str(record["batch_connector_type"]),
        credential_ref=record.get("credential_ref"),
        validation_status=str(record["validation_status"]),
        status=str(record["status"]),
        created_at=record["created_at"],
        updated_at=record["updated_at"],
    )


def _load_batch_connector_record(
    db_conn: psycopg2.extensions.connection,
    batch_connector_id: str,
) -> dict[str, Any] | None:
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT batch_connector_id::text, env_id::text, name, batch_connector_type,
                   credential_ref, validation_status, status, created_at, updated_at
            FROM batch_connectors
            WHERE batch_connector_id = %s::uuid
            """,
            (batch_connector_id,),
        )
        return cur.fetchone()


def _lock_batch_connector_identities(
    db_conn: psycopg2.extensions.connection,
    *,
    env_id: str,
    identities: list[str],
) -> None:
    lock_keys = sorted({f"{env_id}:{identity}" for identity in identities if identity})
    with db_conn.cursor() as cur:
        for lock_key in lock_keys:
            cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (lock_key,))


def _load_batch_connector_detail(
    db_conn: psycopg2.extensions.connection,
    batch_connector_id: str,
) -> BatchRdbmsConnectorResponse | BatchGoogleSheetsConnectorResponse | BatchGoogleDriveConnectorResponse | BatchConnectorSummary | None:
    record = _load_batch_connector_record(db_conn, batch_connector_id)
    if not record:
        return None

    summary = _batch_connector_summary(record)
    connector_type = record["batch_connector_type"]
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        if connector_type == "rdbms":
            cur.execute(
                """
                SELECT db_type, jdbc_url, username, kms_key_ref, connection_mode,
                       network_provider, network_region, network_account_id,
                       control_plane_auth_mode, control_plane_role_arn,
                       jump_bastion_id::text, jump_host, jump_port, jump_user,
                       jump_private_key_secret_ref, tunnel_target_host_override,
                       tunnel_target_port_override, tunnel_connect_timeout_sec,
                       tunnel_keepalive_sec
                FROM batch_rdbms_connector
                WHERE batch_connector_id = %s::uuid
                """,
                (batch_connector_id,),
            )
            detail = cur.fetchone()
            if not detail:
                raise HTTPException(status_code=500, detail="RDBMS connector subtype record is missing")
            return BatchRdbmsConnectorResponse(**summary.model_dump(), **detail)
        if connector_type == "google_sheets":
            cur.execute(
                "SELECT spreadsheet_id FROM batch_google_sheets_connector WHERE batch_connector_id = %s::uuid",
                (batch_connector_id,),
            )
            detail = cur.fetchone()
            if not detail:
                raise HTTPException(status_code=500, detail="Google Sheets connector subtype record is missing")
            return BatchGoogleSheetsConnectorResponse(**summary.model_dump(), **detail)
        if connector_type == "google_drive":
            cur.execute(
                "SELECT folder_id FROM batch_google_drive_connector WHERE batch_connector_id = %s::uuid",
                (batch_connector_id,),
            )
            detail = cur.fetchone()
            if not detail:
                raise HTTPException(status_code=500, detail="Google Drive connector subtype record is missing")
            return BatchGoogleDriveConnectorResponse(**summary.model_dump(), **detail)
    return summary


@app.get("/api/v1/batch/connector-types")
def list_batch_connector_types(_: dict = Depends(get_current_user)) -> dict[str, Any]:
    return {"connector_types": list(_BATCH_CONNECTOR_TYPES), "total": len(_BATCH_CONNECTOR_TYPES)}


@app.get("/api/v1/batch/connectors")
def list_batch_connectors(
    env_id: str = Query(...),
    batch_connector_type: str | None = Query(default=None),
    status: str = Query(default="active"),
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    db_conn = None
    try:
        db_conn = get_db_connection()
        params: list[Any] = [env_id, status]
        type_filter = ""
        if batch_connector_type:
            type_filter = " AND batch_connector_type = %s"
            params.append(batch_connector_type)
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                f"""
                SELECT batch_connector_id::text, env_id::text, name, batch_connector_type,
                       credential_ref, validation_status, status, created_at, updated_at
                FROM batch_connectors
                WHERE env_id = %s::uuid
                  AND status = %s
                  {type_filter}
                ORDER BY created_at DESC
                """,
                tuple(params),
            )
            connectors = [_batch_connector_summary(row).model_dump(mode="json") for row in cur.fetchall()]
        return {"connectors": connectors, "total": len(connectors)}
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/connectors/{batch_connector_id}")
def get_batch_connector(
    batch_connector_id: str,
    _: dict = Depends(get_current_user),
) -> BatchRdbmsConnectorResponse | BatchGoogleSheetsConnectorResponse | BatchGoogleDriveConnectorResponse | BatchConnectorSummary:
    db_conn = None
    try:
        db_conn = get_db_connection()
        connector = _load_batch_connector_detail(db_conn, batch_connector_id)
        if not connector:
            raise HTTPException(status_code=404, detail=f"Batch connector '{batch_connector_id}' not found")
        return connector
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.delete("/api/v1/batch/connectors/{batch_connector_id}")
def delete_batch_connector(
    batch_connector_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_connectors
                SET status = 'inactive', validation_status = 'not_validated', updated_at = NOW()
                WHERE batch_connector_id = %s::uuid
                  AND status <> 'inactive'
                  AND NOT EXISTS (
                    SELECT 1 FROM batch_connection
                    WHERE batch_connector_id = %s::uuid AND status = 'active'
                  )
                RETURNING env_id::text, name
                """,
                (batch_connector_id, batch_connector_id),
            )
            row = cur.fetchone()
        if not row:
            record = _load_batch_connector_record(db_conn, batch_connector_id)
            if not record:
                raise HTTPException(status_code=404, detail=f"Batch connector '{batch_connector_id}' not found")
            raise HTTPException(status_code=409, detail="Connector is active in one or more batch pipelines")
        db_conn.commit()
        _audit(
            db_conn,
            env_id=row[0],
            entity_type="batch_connectors",
            entity_id=batch_connector_id,
            action="delete",
            diff={"name": row[1], "status": "inactive"},
            user=current_user.get("email", "api"),
        )
        return {"batch_connector_id": batch_connector_id, "deleted": True, "status": "inactive"}
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/sources/rdbms/connectors", response_model=BatchRdbmsConnectorResponse)
def create_rdbms_connector(
    req: BatchRdbmsConnectorRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchRdbmsConnectorResponse:
    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc)
        actor = current_user.get("email", "api")
        project_id = _resolve_gcp_project_id()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if req.batch_connector_id:
                cur.execute(
                    """
                    SELECT batch_connector_id::text, batch_connector_type, credential_ref
                    FROM batch_connectors
                    WHERE batch_connector_id = %s::uuid
                      AND env_id = %s::uuid
                    """,
                    (req.batch_connector_id, req.env_id),
                )
                existing = cur.fetchone()
                if not existing:
                    raise HTTPException(
                        status_code=404,
                        detail=f"RDBMS connector '{req.batch_connector_id}' was not found in this environment",
                    )
                if existing["batch_connector_type"] != "rdbms":
                    raise HTTPException(status_code=409, detail="Connector is not an RDBMS connector")
                cur.execute(
                    """
                    SELECT 1
                    FROM batch_connectors
                    WHERE env_id = %s::uuid
                      AND name = %s
                      AND batch_connector_id <> %s::uuid
                    """,
                    (req.env_id, req.name, req.batch_connector_id),
                )
                if cur.fetchone():
                    raise HTTPException(
                        status_code=409,
                        detail=f"Connector name '{req.name}' is already used in this environment",
                    )
            else:
                existing = None
                cur.execute(
                    """
                    SELECT batch_connector_id::text
                    FROM batch_connectors
                    WHERE env_id = %s::uuid AND name = %s
                    """,
                    (req.env_id, req.name),
                )
                if cur.fetchone():
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Connector name '{req.name}' already exists. "
                            "Provide batch_connector_id to update it."
                        ),
                    )

        connector_id = existing["batch_connector_id"] if existing else str(uuid.uuid4())
        credential_ref = (req.credential_ref or "").strip() or (
            existing["credential_ref"] if existing else None
        )
        if req.password:
            if not project_id:
                raise HTTPException(status_code=400, detail="GCP project is required when password is provided")
            _, secret_id = _resolve_or_upsert_secret(
                label="batch RDBMS connector password",
                plain_value=json.dumps({"username": req.username or "", "password": req.password}),
                secret_id=_secret_ref_to_secret_id(credential_ref),
                gcp_project_id=project_id,
                default_secret_id=_build_batch_connection_secret_id(req.env_id, req.name),
            )
            credential_ref = _build_secret_version_ref(project_id, secret_id)

        driver_class, driver_jar_gcs = _resolve_batch_jdbc_driver(req.db_type)
        jump_bastion_id = _resolve_managed_jump_bastion_id(
            db_conn=db_conn,
            env_id=req.env_id,
            jdbc_url=req.jdbc_url,
            db_name=None,
            project_id=project_id or "",
            connection_mode=req.connection_mode,
            jump_bastion_id=req.jump_bastion_id,
            jump_host=req.jump_host,
            jump_user=req.jump_user,
            network_provider=req.network_provider,
            network_region=req.network_region,
            network_account_id=req.network_account_id,
            control_plane_role_arn=req.control_plane_role_arn,
        )
        using_catalog, _ = _connection_mode_uses_catalog(jump_bastion_id, req.jump_host, req.jump_user)
        with db_conn.cursor() as cur:
            if existing:
                cur.execute(
                    """
                    UPDATE batch_connectors
                    SET name = %s,
                        credential_ref = %s,
                        validation_status = 'not_validated',
                        status = 'active',
                        updated_at = %s
                    WHERE batch_connector_id = %s::uuid
                    """,
                    (req.name, credential_ref, now, connector_id),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO batch_connectors (
                        batch_connector_id, env_id, name, batch_connector_type, credential_ref,
                        validation_status, status, created_at, updated_at, created_by
                    ) VALUES (%s::uuid, %s::uuid, %s, 'rdbms', %s, 'not_validated', 'active', %s, %s, %s)
                    """,
                    (connector_id, req.env_id, req.name, credential_ref, now, now, actor),
                )
            cur.execute(
                """
                INSERT INTO batch_rdbms_connector (
                    batch_connector_id, db_type, jdbc_url, driver_class, driver_jar_gcs,
                    username, kms_key_ref, connection_mode, network_provider, network_region,
                    network_account_id, control_plane_auth_mode, control_plane_role_arn,
                    jump_bastion_id, jump_host, jump_port, jump_user,
                    jump_private_key_secret_ref, tunnel_target_host_override,
                    tunnel_target_port_override, tunnel_connect_timeout_sec, tunnel_keepalive_sec
                ) VALUES (
                    %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (batch_connector_id) DO UPDATE SET
                    db_type = EXCLUDED.db_type,
                    jdbc_url = EXCLUDED.jdbc_url,
                    driver_class = EXCLUDED.driver_class,
                    driver_jar_gcs = EXCLUDED.driver_jar_gcs,
                    username = EXCLUDED.username,
                    kms_key_ref = EXCLUDED.kms_key_ref,
                    connection_mode = EXCLUDED.connection_mode,
                    network_provider = EXCLUDED.network_provider,
                    network_region = EXCLUDED.network_region,
                    network_account_id = EXCLUDED.network_account_id,
                    control_plane_auth_mode = EXCLUDED.control_plane_auth_mode,
                    control_plane_role_arn = EXCLUDED.control_plane_role_arn,
                    jump_bastion_id = EXCLUDED.jump_bastion_id,
                    jump_host = EXCLUDED.jump_host,
                    jump_port = EXCLUDED.jump_port,
                    jump_user = EXCLUDED.jump_user,
                    jump_private_key_secret_ref = EXCLUDED.jump_private_key_secret_ref,
                    tunnel_target_host_override = EXCLUDED.tunnel_target_host_override,
                    tunnel_target_port_override = EXCLUDED.tunnel_target_port_override,
                    tunnel_connect_timeout_sec = EXCLUDED.tunnel_connect_timeout_sec,
                    tunnel_keepalive_sec = EXCLUDED.tunnel_keepalive_sec
                """,
                (
                    connector_id, req.db_type, req.jdbc_url, driver_class, driver_jar_gcs,
                    req.username, req.kms_key_ref, req.connection_mode, req.network_provider,
                    req.network_region, req.network_account_id, req.control_plane_auth_mode,
                    _resolve_batch_control_plane_role_arn(req.control_plane_role_arn) or None,
                    jump_bastion_id, None if using_catalog else req.jump_host,
                    22 if using_catalog else req.jump_port, None if using_catalog else req.jump_user,
                    req.jump_private_key_secret_ref, req.tunnel_target_host_override,
                    req.tunnel_target_port_override, req.tunnel_connect_timeout_sec,
                    req.tunnel_keepalive_sec,
                ),
            )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="batch_connectors",
            entity_id=connector_id,
            action="update" if existing else "create",
            diff={"name": req.name, "batch_connector_type": "rdbms", "db_type": req.db_type},
            user=actor,
        )
        connector = _load_batch_connector_detail(db_conn, connector_id)
        if not isinstance(connector, BatchRdbmsConnectorResponse):
            raise HTTPException(status_code=500, detail="Failed to load saved RDBMS connector")
        return connector
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    except Exception:
        if db_conn is not None:
            db_conn.rollback()
        raise
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _legacy_create_batch_connection(
    req: BatchConnectionRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> BatchConnectionResponse:
    """
    Create or update a batch connection.
    If connection credentials change, is_validated is reset to FALSE.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        now = datetime.now(timezone.utc)
        actor = current_user.get("email", "api")
        created = False
        normalized_username = (req.username or "").strip() or None
        normalized_secret_ref = (req.secret_ref or "").strip() or None

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT connection_id::text, created_at, destination_id::text, secret_ref
                FROM   batch_connection
                WHERE  env_id = %s::uuid
                  AND  name   = %s
                LIMIT  1
                """,
                (req.env_id, req.name),
            )
            existing_row = cur.fetchone()

        driver_class, driver_jar_gcs = _resolve_batch_jdbc_driver(req.db_type)
        project_id = _resolve_gcp_project_id()
        resolved_jump_bastion_id = _resolve_managed_jump_bastion_id(
            db_conn=db_conn,
            env_id=req.env_id,
            jdbc_url=req.jdbc_url,
            db_name=None,
            project_id=project_id or "",
            connection_mode=req.connection_mode,
            jump_bastion_id=req.jump_bastion_id,
            jump_host=req.jump_host,
            jump_user=req.jump_user,
            network_provider=req.network_provider,
            network_region=req.network_region,
            network_account_id=req.network_account_id,
            control_plane_role_arn=req.control_plane_role_arn,
        )

        using_catalog, using_custom = _connection_mode_uses_catalog(resolved_jump_bastion_id, req.jump_host, req.jump_user)
        resolved_control_plane_role_arn = _resolve_batch_control_plane_role_arn(req.control_plane_role_arn)
        if using_catalog and load_jump_host_record(db_conn, str(resolved_jump_bastion_id)) is None:
            raise HTTPException(status_code=404, detail=f"Jump host '{resolved_jump_bastion_id}' not found")
        requested_validated = bool(req.is_validated) and (
            req.connection_mode != "ssh_tunnel"
            or not using_catalog
            or _managed_jump_host_save_validation_allowed(db_conn, resolved_jump_bastion_id)
        )

        if existing_row is not None:
            connection_id = existing_row[0]
            created_at = existing_row[1]
            destination_id = existing_row[2]
            existing_secret_ref = existing_row[3]
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_connection
                    SET db_type = %s,
                        jdbc_url = %s,
                        driver_class = %s,
                        driver_jar_gcs = %s,
                        username = %s,
                        secret_ref = %s,
                        kms_key_ref = %s,
                        connection_mode = %s,
                        network_provider = %s,
                        network_region = %s,
                        network_account_id = %s,
                        control_plane_auth_mode = %s,
                        control_plane_role_arn = %s,
                        jump_bastion_id = %s::uuid,
                        jump_host = %s,
                        jump_port = %s,
                        jump_user = %s,
                        jump_private_key_secret_ref = %s,
                        tunnel_target_host_override = %s,
                        tunnel_target_port_override = %s,
                        tunnel_connect_timeout_sec = %s,
                        tunnel_keepalive_sec = %s,
                        status = 'active',
                        updated_at = %s,
                        is_validated = CASE
                            WHEN %s THEN TRUE
                            WHEN jdbc_url IS DISTINCT FROM %s OR
                                 username IS DISTINCT FROM %s OR
                                 secret_ref IS DISTINCT FROM %s OR
                                 connection_mode IS DISTINCT FROM %s OR
                                 jump_bastion_id::text IS DISTINCT FROM %s OR
                                 jump_host IS DISTINCT FROM %s OR
                                 jump_user IS DISTINCT FROM %s
                            THEN FALSE
                            ELSE is_validated
                        END
                    WHERE connection_id = %s::uuid
                    RETURNING is_validated
                    """,
                    (
                        req.db_type,
                        req.jdbc_url,
                        driver_class,
                        driver_jar_gcs,
                        normalized_username,
                        normalized_secret_ref,
                        req.kms_key_ref,
                        req.connection_mode,
                        req.network_provider,
                        req.network_region,
                        req.network_account_id,
                        req.control_plane_auth_mode,
                        resolved_control_plane_role_arn or None,
                        resolved_jump_bastion_id,
                        None if using_catalog else req.jump_host,
                        22 if using_catalog else int(req.jump_port or 22),
                        None if using_catalog else req.jump_user,
                        req.jump_private_key_secret_ref,
                        req.tunnel_target_host_override,
                        req.tunnel_target_port_override,
                        int(req.tunnel_connect_timeout_sec or 15),
                        int(req.tunnel_keepalive_sec or 30),
                        now,
                        requested_validated,
                        req.jdbc_url,
                        normalized_username,
                        normalized_secret_ref,
                        req.connection_mode,
                        resolved_jump_bastion_id,
                        None if using_catalog else req.jump_host,
                        None if using_catalog else req.jump_user,
                        connection_id,
                    ),
                )
                updated_row = cur.fetchone()
                is_validated = bool(updated_row[0]) if updated_row else False
            response.status_code = 200
        else:
            connection_id = str(uuid.uuid4())
            created_at = now
            destination_id = None
            existing_secret_ref = None
            created = True
            is_validated = requested_validated

            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_connection (
                        connection_id,
                        env_id,
                        name,
                        destination_id,
                        db_type,
                        jdbc_url,
                        driver_class,
                        driver_jar_gcs,
                        username,
                        secret_ref,
                        kms_key_ref,
                        connection_mode,
                        network_provider,
                        network_region,
                        network_account_id,
                        control_plane_auth_mode,
                        control_plane_role_arn,
                        jump_bastion_id,
                        jump_host,
                        jump_port,
                        jump_user,
                        jump_private_key_secret_ref,
                        tunnel_target_host_override,
                        tunnel_target_port_override,
                        tunnel_connect_timeout_sec,
                        tunnel_keepalive_sec,
                        status,
                        is_validated,
                        created_at,
                        updated_at,
                        created_by
                    ) VALUES (
                        %s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s,
                        'active', %s, %s, %s, %s
                    )
                    """,
                    (
                        connection_id,
                        req.env_id,
                        req.name,
                        None,
                        req.db_type,
                        req.jdbc_url,
                        driver_class,
                        driver_jar_gcs,
                        normalized_username,
                        normalized_secret_ref,
                        req.kms_key_ref,
                        req.connection_mode,
                        req.network_provider,
                        req.network_region,
                        req.network_account_id,
                        req.control_plane_auth_mode,
                        resolved_control_plane_role_arn or None,
                        resolved_jump_bastion_id,
                        None if using_catalog else req.jump_host,
                        22 if using_catalog else int(req.jump_port or 22),
                        None if using_catalog else req.jump_user,
                        req.jump_private_key_secret_ref,
                        req.tunnel_target_host_override,
                        req.tunnel_target_port_override,
                        int(req.tunnel_connect_timeout_sec or 15),
                        int(req.tunnel_keepalive_sec or 30),
                        requested_validated,
                        now,
                        now,
                        actor,
                    ),
                )
            response.status_code = 201

        project_id = _resolve_gcp_project_id()
        if req.password and not project_id:
            raise HTTPException(
                status_code=400,
                detail="BACKEND_GCP_PROJECT_ID (or GCP_PROJECT_ID) env var is required when password is provided",
            )
        if _secret_ref_requires_project_id(req.secret_ref) and not project_id:
            raise HTTPException(
                status_code=400,
                detail="BACKEND_GCP_PROJECT_ID (or GCP_PROJECT_ID) env var is required when secret_ref is set",
            )

        secret_ref_to_store = normalized_secret_ref or ((existing_secret_ref or "").strip() or None)
        if req.password:
            _, resolved_secret_id = _resolve_or_upsert_secret(
                label="batch connection password",
                plain_value=json.dumps(
                    {
                        "username": normalized_username or "",
                        "password": req.password,
                    }
                ),
                secret_id=_secret_ref_to_secret_id(secret_ref_to_store),
                gcp_project_id=project_id or "",
                default_secret_id=_build_batch_connection_secret_id(req.env_id, req.name),
            )
            secret_ref_to_store = _build_secret_version_ref(project_id, resolved_secret_id)
        elif secret_ref_to_store and project_id and not secret_ref_to_store.startswith("projects/"):
            secret_ref_to_store = _build_secret_version_ref(project_id, secret_ref_to_store)

        credentials_complete = bool(normalized_username and secret_ref_to_store)

        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_connection
                SET secret_ref = %s,
                    username = %s,
                    updated_at = %s,
                    is_validated = CASE
                        WHEN NOT %s THEN FALSE
                        WHEN %s THEN TRUE
                        ELSE is_validated
                    END
                WHERE connection_id = %s::uuid
                """,
                (
                    secret_ref_to_store,
                    normalized_username,
                    now,
                    credentials_complete,
                    requested_validated,
                    connection_id,
                ),
            )

        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="batch_connections",
            entity_id=connection_id,
            action="create" if created else "update",
            diff={
                "name": req.name,
                "db_type": req.db_type,
                "connection_mode": req.connection_mode,
                "network_provider": req.network_provider,
            },
            user=actor,
        )

        # Fetch the final is_validated state (may have been preserved on update)
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT is_validated FROM batch_connection WHERE connection_id = %s::uuid",
                (connection_id,),
            )
            is_validated_row = cur.fetchone()
        is_validated = bool(is_validated_row[0]) if is_validated_row else False

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    connection_id::text, env_id::text, name, db_type, jdbc_url,
                    username, secret_ref,
                    connection_mode, network_provider, network_region, network_account_id,
                    control_plane_auth_mode, control_plane_role_arn, jump_bastion_id::text,
                    jump_host, jump_port, jump_user, jump_private_key_secret_ref,
                    tunnel_target_host_override, tunnel_target_port_override,
                    tunnel_connect_timeout_sec, tunnel_keepalive_sec,
                    destination_id::text, status, is_validated, created_at
                FROM batch_connection
                WHERE connection_id = %s::uuid
                """,
                (connection_id,),
            )
            final_row = cur.fetchone()
        return _batch_connection_response_from_row(db_conn, final_row, created=created)

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# List batch connections
# ---------------------------------------------------------------------------

@app.get("/api/v1/batch/connections")
def list_batch_connections(
    env_id: str = Query(...),
    status: str = Query(default="active"),
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                       bc.connection_id::text,
                       bc.pipeline_id::text,
                       bc.batch_connector_id::text,
                       bc.destination_id::text,
                       bc.mapping_config,
                       bc.status,
                       bc.created_at,
                       bc.updated_at,
                       c.env_id::text,
                       c.name,
                       c.batch_connector_type,
                       c.credential_ref,
                       c.validation_status,
                       c.status AS connector_status,
                       c.created_at AS connector_created_at,
                       c.updated_at AS connector_updated_at,
                       bd.name AS destination_name,
                       bd.target_project,
                       bd.target_region,
                       bd.target_dataset,
                       bd.target_staging_dataset
                FROM   batch_connection bc
                JOIN batch_connectors c
                  ON c.batch_connector_id = bc.batch_connector_id
                JOIN batch_destination bd
                  ON bd.destination_id = bc.destination_id
                WHERE  c.env_id = %s::uuid
                  AND  bc.status = %s
                ORDER  BY bc.created_at DESC
                """,
                (env_id, status),
            )
            rows = cur.fetchall()

        connections = []
        for row in rows:
            connector = BatchConnectorSummary(
                batch_connector_id=row["batch_connector_id"],
                env_id=row["env_id"],
                name=row["name"],
                batch_connector_type=row["batch_connector_type"],
                credential_ref=row["credential_ref"],
                validation_status=row["validation_status"],
                status=row["connector_status"],
                created_at=row["connector_created_at"],
                updated_at=row["connector_updated_at"],
            )
            connections.append(
                BatchPipelineConnectionResponse(
                    connection_id=row["connection_id"],
                    pipeline_id=row["pipeline_id"],
                    batch_connector_id=row["batch_connector_id"],
                    destination_id=row["destination_id"],
                    mapping_config=row["mapping_config"] or {},
                    status=row["status"],
                    connector=connector,
                    destination_name=row["destination_name"],
                    target_project=row["target_project"],
                    target_region=row["target_region"],
                    target_dataset=row["target_dataset"],
                    target_staging_dataset=row["target_staging_dataset"],
                    created_at=row["created_at"],
                    updated_at=row["updated_at"],
                ).model_dump(mode="json")
            )
        return {"connections": connections, "total": len(connections)}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _load_pipeline_connection_response(
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
) -> BatchPipelineConnectionResponse | None:
    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            """
            SELECT
                bc.connection_id::text, bc.pipeline_id::text,
                bc.batch_connector_id::text, bc.destination_id::text,
                bc.mapping_config, bc.status, bc.created_at, bc.updated_at,
                c.env_id::text, c.name, c.batch_connector_type, c.credential_ref,
                c.validation_status, c.status AS connector_status,
                c.created_at AS connector_created_at, c.updated_at AS connector_updated_at,
                bd.name AS destination_name, bd.target_project, bd.target_region,
                bd.target_dataset, bd.target_staging_dataset
            FROM batch_connection bc
            JOIN batch_connectors c ON c.batch_connector_id = bc.batch_connector_id
            JOIN batch_destination bd ON bd.destination_id = bc.destination_id
            WHERE bc.pipeline_id = %s::uuid
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()
    if not row:
        return None
    connector = BatchConnectorSummary(
        batch_connector_id=row["batch_connector_id"],
        env_id=row["env_id"],
        name=row["name"],
        batch_connector_type=row["batch_connector_type"],
        credential_ref=row["credential_ref"],
        validation_status=row["validation_status"],
        status=row["connector_status"],
        created_at=row["connector_created_at"],
        updated_at=row["connector_updated_at"],
    )
    return BatchPipelineConnectionResponse(
        connection_id=row["connection_id"],
        pipeline_id=row["pipeline_id"],
        batch_connector_id=row["batch_connector_id"],
        destination_id=row["destination_id"],
        mapping_config=row["mapping_config"] or {},
        status=row["status"],
        connector=connector,
        destination_name=row["destination_name"],
        target_project=row["target_project"],
        target_region=row["target_region"],
        target_dataset=row["target_dataset"],
        target_staging_dataset=row["target_staging_dataset"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


@app.put(
    "/api/v1/batch/pipelines/{pipeline_id}/connection",
    response_model=BatchPipelineConnectionResponse,
)
def put_batch_pipeline_connection(
    pipeline_id: str,
    req: BatchPipelineConnectionRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchPipelineConnectionResponse:
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.env_id::text, p.pipeline_type,
                       c.env_id::text, c.status, c.batch_connector_type,
                       d.env_id::text, d.status
                FROM pipelines p
                JOIN batch_connectors c ON c.batch_connector_id = %s::uuid
                JOIN batch_destination d ON d.destination_id = %s::uuid
                WHERE p.pipeline_id = %s::uuid
                """,
                (req.batch_connector_id, req.destination_id, pipeline_id),
            )
            ownership = cur.fetchone()
        if not ownership:
            raise HTTPException(status_code=404, detail="Pipeline, connector, or destination not found")
        (
            pipeline_env,
            pipeline_type,
            connector_env,
            connector_status,
            connector_type,
            destination_env,
            destination_status,
        ) = ownership
        if pipeline_type != "batch":
            raise HTTPException(status_code=422, detail="Pipeline must have pipeline_type='batch'")
        if len({pipeline_env, connector_env, destination_env}) != 1:
            raise HTTPException(status_code=422, detail="Pipeline, connector, and destination must share an environment")
        if connector_status != "active" or destination_status != "active":
            raise HTTPException(status_code=422, detail="Connector and destination must be active")
        mapping_config = dict(req.mapping_config)
        try:
            mapping_config["schema_evolution_mode"] = resolve_schema_evolution_mode(
                connector_type,
                mapping_config.get("schema_evolution_mode"),
            ).value
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        connection_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_connection (
                    connection_id, pipeline_id, batch_connector_id, destination_id,
                    mapping_config, status, created_at, updated_at, created_by
                ) VALUES (%s::uuid, %s::uuid, %s::uuid, %s::uuid, %s::jsonb, 'active', %s, %s, %s)
                ON CONFLICT (pipeline_id) DO UPDATE
                SET batch_connector_id = EXCLUDED.batch_connector_id,
                    destination_id = EXCLUDED.destination_id,
                    mapping_config = EXCLUDED.mapping_config,
                    status = 'active',
                    updated_at = EXCLUDED.updated_at
                RETURNING connection_id::text
                """,
                (
                    connection_id, pipeline_id, req.batch_connector_id, req.destination_id,
                    json.dumps(mapping_config), now, now, current_user.get("email", "api"),
                ),
            )
            connection_id = cur.fetchone()[0]
        db_conn.commit()
        result = _load_pipeline_connection_response(db_conn, pipeline_id)
        if result is None:
            raise HTTPException(status_code=500, detail="Pipeline connection could not be loaded after save")
        return result
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get(
    "/api/v1/batch/pipelines/{pipeline_id}/connection",
    response_model=BatchPipelineConnectionResponse,
)
def get_batch_pipeline_connection(
    pipeline_id: str,
    _: dict = Depends(get_current_user),
) -> BatchPipelineConnectionResponse:
    db_conn = None
    try:
        db_conn = get_db_connection()
        result = _load_pipeline_connection_response(db_conn, pipeline_id)
        if result is None:
            raise HTTPException(status_code=404, detail=f"Batch pipeline '{pipeline_id}' has no connection")
        return result
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.delete("/api/v1/batch/pipelines/{pipeline_id}/connection")
def delete_batch_pipeline_connection(
    pipeline_id: str,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_connection
                SET status = 'inactive', updated_at = NOW()
                WHERE pipeline_id = %s::uuid AND status = 'active'
                RETURNING connection_id::text
                """,
                (pipeline_id,),
            )
            row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Batch pipeline '{pipeline_id}' has no active connection")
        db_conn.commit()
        return {"pipeline_id": pipeline_id, "connection_id": row[0], "deleted": True}
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _batch_dashboard_status(raw_status: str | None) -> str:
    raw = (raw_status or "").strip().lower()
    if raw in {"running", "queued", "scheduled", "up_for_retry"}:
        return "Running"
    if raw in {"failed", "failure", "error", "upstream_failed"}:
        return "Failed"
    if raw in {"success", "succeeded"}:
        return "Succeeded"
    if raw in {"skipped"}:
        return "Skipped"
    return "Pending"


def _batch_airflow_url(dag_id: str | None, dag_run_id: str | None, task_id: str | None = None) -> str | None:
    airflow_base_url = _resolve_batch_composer_airflow_url()
    if not airflow_base_url or not dag_id or not dag_run_id:
        return None

    url = f"{airflow_base_url}/dags/{quote(str(dag_id), safe='')}/grid?dag_run_id={quote(str(dag_run_id), safe='')}"
    if task_id:
        url = f"{url}&task_id={quote(str(task_id), safe='')}"
    return url


def _batch_run_status_from_flags(run: dict[str, Any] | None) -> str:
    if not run:
        return "Pending"
    if run.get("has_failed"):
        return "Failed"
    if run.get("has_running"):
        return "Running"
    if run.get("has_success"):
        return "Succeeded"
    if run.get("all_skipped"):
        return "Skipped"
    return "Pending"


def _format_batch_run_duration(run: dict[str, Any]) -> str:
    duration = run.get("duration_seconds")
    if duration is None:
        return "-"
    try:
        seconds = max(0, int(duration))
    except (TypeError, ValueError):
        return "-"
    minutes, rem = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"{hours}h {minutes}m"
    if minutes:
        return f"{minutes}m {rem}s"
    return f"{rem}s"


def _format_batch_run_time(run: dict[str, Any]) -> str:
    ts = run.get("started_at") or run.get("created_at")
    if not ts:
        return "-"
    return ts.isoformat() if hasattr(ts, "isoformat") else str(ts)


def _batch_recent_run_payload(run: dict[str, Any]) -> dict[str, Any]:
    dag_id = run.get("dag_id")
    dag_run_id = run.get("dag_run_id")
    failed_task_id = run.get("failed_task_id")
    rows = int(run.get("rows_extracted") or 0)
    return {
        "id": dag_run_id,
        "dagId": dag_id,
        "status": _batch_run_status_from_flags(run),
        "time": _format_batch_run_time(run),
        "duration": _format_batch_run_duration(run),
        "rows": f"{rows:,}" if rows else "-",
        "errorMessage": run.get("error_message"),
        "failedTaskId": failed_task_id,
        "airflowDagUrl": _batch_airflow_url(dag_id, dag_run_id),
        "airflowTaskUrl": _batch_airflow_url(dag_id, dag_run_id, failed_task_id),
    }


@app.get("/api/v1/batch/dashboard")
def get_batch_dashboard(
    env_id: str = Query(...),
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Return live batch dashboard data: connections, job groups, and configured tables."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    bc.connection_id::text AS connection_id,
                    bc.name,
                    COALESCE(bc.db_type, bc.batch_connector_type) AS db_type,
                    bc.jdbc_url,
                    bc.destination_id::text AS destination_id,
                    bd.name AS destination_name,
                    bd.target_project,
                    bd.target_region,
                    bd.use_source_schema_names,
                    bd.target_dataset,
                    bd.target_staging_dataset,
                    bc.status,
                    bc.is_validated,
                    bc.created_at,
                    COUNT(DISTINCT btc.table_config_id) FILTER (WHERE btc.active = TRUE) AS tables,
                    COUNT(DISTINCT btc.job_id) FILTER (WHERE btc.active = TRUE) AS active_jobs
                FROM batch_connection_runtime bc
                LEFT JOIN batch_table_config btc
                       ON btc.connection_id = bc.connection_id
                      AND btc.active = TRUE
                LEFT JOIN batch_destination bd
                       ON bd.destination_id = bc.destination_id
                WHERE bc.env_id = %s::uuid
                  AND bc.status = 'active'
                GROUP BY bc.connection_id, bc.name, bc.db_type, bc.batch_connector_type, bc.jdbc_url,
                         bc.destination_id, bd.name, bd.target_project, bd.target_region,
                         bd.use_source_schema_names, bd.target_dataset, bd.target_staging_dataset,
                         bc.status, bc.is_validated, bc.created_at
                ORDER BY bc.created_at DESC
                """,
                (env_id,),
            )
            connections = []
            for row in cur.fetchall():
                connections.append({
                    "id": row["connection_id"],
                    "connection_id": row["connection_id"],
                    "name": row["name"],
                    "type": str(row["db_type"] or "").upper(),
                    "db_type": row["db_type"],
                    "host": row["jdbc_url"],
                    "jdbc_url": row["jdbc_url"],
                    "destination_id": row["destination_id"],
                    "destination_name": row["destination_name"],
                    "target_project": row["target_project"],
                    "target_region": row["target_region"],
                    "use_source_schema_names": row["use_source_schema_names"],
                    "target_dataset": row["target_dataset"],
                    "target_staging_dataset": row["target_staging_dataset"],
                    "status": "Connected" if row["is_validated"] else "Not validated",
                    "raw_status": row["status"],
                    "is_validated": row["is_validated"],
                    "created_at": row["created_at"].isoformat() if row["created_at"] else None,
                    "tables": int(row["tables"] or 0),
                    "activeJobs": int(row["active_jobs"] or 0),
                })

            cur.execute(
                """
                SELECT
                    bj.job_id::text AS job_id,
                    bj.connection_name,
                    bj.load_type AS job_load_type,
                    bj.schedule AS job_schedule,
                    bj.derived_dag_id_prefix,
                    bj.table_count,
                    bj.active,
                    p.name AS pipeline_name,
                    p.state,
                    p.created_at,
                    bc.connection_id::text AS connection_id,
                    bc.name AS connection_display_name,
                    btc.table_config_id::text AS table_config_id,
                    btc.source_schema,
                    btc.source_table,
                    COALESCE(NULLIF(btrim(btc.target_project), ''), bd.target_project) AS target_project,
                    COALESCE(NULLIF(btrim(btc.target_dataset), ''), bd.target_dataset) AS target_dataset,
                    btc.target_table,
                    btc.load_type AS table_load_type,
                    COALESCE(btc.schedule, bj.schedule) AS effective_schedule,
                    btc.expected_data_size,
                    btc.last_extracted_bytes,
                    run.dag_id AS last_run_dag_id,
                    run.dag_run_id AS last_run_id,
                    run.started_at AS last_run_at,
                    run.rows_extracted AS last_rows,
                    run.has_failed AS last_run_has_failed,
                    run.has_running AS last_run_has_running,
                    run.has_success AS last_run_has_success,
                    run.all_skipped AS last_run_all_skipped,
                    COALESCE(run.error_message, bts.last_error) AS last_run_error,
                    run.failed_task_id AS last_failed_task_id,
                    recent.recent_runs
                FROM batch_job bj
                JOIN pipelines p ON p.pipeline_id = bj.job_id
                JOIN batch_table_config btc
                     ON btc.job_id = bj.job_id
                    AND btc.active = TRUE
                JOIN batch_connection_runtime bc
                     ON bc.connection_id = btc.connection_id
                LEFT JOIN batch_destination bd
                     ON bd.destination_id = bc.destination_id
                LEFT JOIN batch_target_state bts
                     ON bts.target_project = COALESCE(NULLIF(btrim(btc.target_project), ''), bd.target_project)
                    AND bts.target_dataset = COALESCE(NULLIF(btrim(btc.target_dataset), ''), bd.target_dataset)
                    AND bts.target_table = btc.target_table
                LEFT JOIN LATERAL (
                    SELECT grouped.*
                    FROM (
                        SELECT
                            brl.dag_id,
                            brl.dag_run_id,
                            MIN(brl.start_time) AS started_at,
                            MAX(brl.end_time) AS ended_at,
                            MAX(brl.created_at) AS created_at,
                            EXTRACT(EPOCH FROM (MAX(brl.end_time) - MIN(brl.start_time)))::int AS duration_seconds,
                            COALESCE(SUM(brl.rows_extracted), 0)::bigint AS rows_extracted,
                            BOOL_OR(lower(COALESCE(brl.status, '')) IN ('failed', 'failure', 'error', 'upstream_failed')) AS has_failed,
                            BOOL_OR(lower(COALESCE(brl.status, '')) IN ('running', 'queued', 'scheduled', 'up_for_retry')) AS has_running,
                            BOOL_OR(lower(COALESCE(brl.status, '')) IN ('success', 'succeeded')) AS has_success,
                            BOOL_AND(lower(COALESCE(brl.status, '')) = 'skipped') AS all_skipped,
                            (ARRAY_AGG(brl.error_message ORDER BY brl.end_time DESC NULLS LAST, brl.created_at DESC)
                                FILTER (
                                    WHERE lower(COALESCE(brl.status, '')) IN ('failed', 'failure', 'error', 'upstream_failed')
                                      AND NULLIF(btrim(brl.error_message), '') IS NOT NULL
                                )
                            )[1] AS error_message,
                            (ARRAY_AGG(brl.task_id ORDER BY brl.end_time DESC NULLS LAST, brl.created_at DESC)
                                FILTER (WHERE lower(COALESCE(brl.status, '')) IN ('failed', 'failure', 'error', 'upstream_failed'))
                            )[1] AS failed_task_id
                        FROM batch_run_log brl
                        WHERE brl.table_config_id = btc.table_config_id
                        GROUP BY brl.dag_id, brl.dag_run_id
                    ) grouped
                    ORDER BY COALESCE(grouped.ended_at, grouped.started_at, grouped.created_at) DESC NULLS LAST
                    LIMIT 1
                ) run ON TRUE
                LEFT JOIN LATERAL (
                    SELECT jsonb_agg(to_jsonb(grouped) ORDER BY grouped.sort_at DESC NULLS LAST) AS recent_runs
                    FROM (
                        SELECT
                            brl.dag_id,
                            brl.dag_run_id,
                            MIN(brl.start_time) AS started_at,
                            MAX(brl.end_time) AS ended_at,
                            MAX(brl.created_at) AS created_at,
                            COALESCE(MAX(brl.end_time), MAX(brl.start_time), MAX(brl.created_at)) AS sort_at,
                            EXTRACT(EPOCH FROM (MAX(brl.end_time) - MIN(brl.start_time)))::int AS duration_seconds,
                            COALESCE(SUM(brl.rows_extracted), 0)::bigint AS rows_extracted,
                            BOOL_OR(lower(COALESCE(brl.status, '')) IN ('failed', 'failure', 'error', 'upstream_failed')) AS has_failed,
                            BOOL_OR(lower(COALESCE(brl.status, '')) IN ('running', 'queued', 'scheduled', 'up_for_retry')) AS has_running,
                            BOOL_OR(lower(COALESCE(brl.status, '')) IN ('success', 'succeeded')) AS has_success,
                            BOOL_AND(lower(COALESCE(brl.status, '')) = 'skipped') AS all_skipped,
                            (ARRAY_AGG(brl.error_message ORDER BY brl.end_time DESC NULLS LAST, brl.created_at DESC)
                                FILTER (
                                    WHERE lower(COALESCE(brl.status, '')) IN ('failed', 'failure', 'error', 'upstream_failed')
                                      AND NULLIF(btrim(brl.error_message), '') IS NOT NULL
                                )
                            )[1] AS error_message,
                            (ARRAY_AGG(brl.task_id ORDER BY brl.end_time DESC NULLS LAST, brl.created_at DESC)
                                FILTER (WHERE lower(COALESCE(brl.status, '')) IN ('failed', 'failure', 'error', 'upstream_failed'))
                            )[1] AS failed_task_id
                        FROM batch_run_log brl
                        WHERE brl.table_config_id = btc.table_config_id
                        GROUP BY brl.dag_id, brl.dag_run_id
                        ORDER BY COALESCE(MAX(brl.end_time), MAX(brl.start_time), MAX(brl.created_at)) DESC NULLS LAST
                        LIMIT 5
                    ) grouped
                ) recent ON TRUE
                WHERE bj.env_id = %s::uuid
                  AND bj.active = TRUE
                ORDER BY p.updated_at DESC NULLS LAST, bj.job_id, btc.source_schema, btc.source_table
                """,
                (env_id,),
            )
            job_map: dict[str, dict[str, Any]] = {}
            rows_synced_today = 0
            for row in cur.fetchall():
                job_id = row["job_id"]
                latest_run = {
                    "dag_id": row["last_run_dag_id"],
                    "dag_run_id": row["last_run_id"],
                    "started_at": row["last_run_at"],
                    "rows_extracted": row["last_rows"],
                    "has_failed": row["last_run_has_failed"],
                    "has_running": row["last_run_has_running"],
                    "has_success": row["last_run_has_success"],
                    "all_skipped": row["last_run_all_skipped"],
                    "error_message": row["last_run_error"],
                    "failed_task_id": row["last_failed_task_id"],
                } if row["last_run_id"] else None
                status = _batch_run_status_from_flags(latest_run)
                if job_id not in job_map:
                    job_map[job_id] = {
                        "key": job_id,
                        "jobId": job_id,
                        "job_id": job_id,
                        "name": row["pipeline_name"] or row["connection_name"],
                        "loadType": row["job_load_type"] or "Per-table",
                        "schedule": row["job_schedule"] or "Per-table",
                        "connector": row["connection_display_name"] or row["connection_name"],
                        "connectionId": row["connection_id"],
                        "dagId": row["derived_dag_id_prefix"] or job_id,
                        "status": status,
                        "state": row["state"],
                        "tableCount": 0,
                        "tables": [],
                        "created_at": row["created_at"].isoformat() if row["created_at"] else None,
                    }
                elif status == "Running" or (status == "Failed" and job_map[job_id]["status"] != "Running"):
                    job_map[job_id]["status"] = status

                last_rows = int(row["last_rows"] or 0)
                if row["last_run_at"] and row["last_run_at"].date() == datetime.now(timezone.utc).date():
                    rows_synced_today += last_rows
                recent_runs = row["recent_runs"] or []
                if isinstance(recent_runs, str):
                    try:
                        recent_runs = json.loads(recent_runs)
                    except json.JSONDecodeError:
                        recent_runs = []
                last_failed_task_id = row["last_failed_task_id"]
                last_run_id = row["last_run_id"]
                last_run_dag_id = row["last_run_dag_id"] or row["derived_dag_id_prefix"] or job_id
                job_map[job_id]["tables"].append({
                    "key": row["table_config_id"],
                    "tableConfigId": row["table_config_id"],
                    "table_config_id": row["table_config_id"],
                    "name": f"{row['source_schema']}.{row['source_table']}",
                    "schema": row["source_schema"],
                    "table": row["source_table"],
                    "destination": f"{row['target_project']}.{row['target_dataset']}.{row['target_table']}",
                    "status": status,
                    "nextRun": row["effective_schedule"] or "On demand",
                    "lastRows": f"{last_rows:,}" if last_rows else "-",
                    "lastRunAt": row["last_run_at"].isoformat() if row["last_run_at"] else None,
                    "lastRunId": last_run_id,
                    "lastRunError": row["last_run_error"] if status == "Failed" else None,
                    "lastFailedTaskId": last_failed_task_id if status == "Failed" else None,
                    "airflowDagUrl": _batch_airflow_url(last_run_dag_id, last_run_id),
                    "airflowTaskUrl": _batch_airflow_url(last_run_dag_id, last_run_id, last_failed_task_id),
                    "recentRuns": [_batch_recent_run_payload(dict(run)) for run in recent_runs],
                    "loadType": row["table_load_type"],
                    "expectedDataSize": row["expected_data_size"],
                    "lastExtractedBytes": row["last_extracted_bytes"],
                    "connectionId": row["connection_id"],
                })
                job_map[job_id]["tableCount"] += 1

        jobs = list(job_map.values())
        stats = {
            "total": len(jobs),
            "running": sum(1 for job in jobs if job["status"] == "Running"),
            "failed": sum(1 for job in jobs if job["status"] == "Failed"),
            "succeeded": sum(1 for job in jobs if job["status"] == "Succeeded"),
            "rows_synced_today": rows_synced_today,
        }
        return {"connectors": connections, "jobs": jobs, "stats": stats}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/streaming/dashboard")
def get_streaming_dashboard(
    env_id: str = Query(...),
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Return live streaming dashboard data: source connectors, sink connectors, and pipelines."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    sc.connector_id::text AS connector_id,
                    sc.name,
                    sc.type,
                    sc.config,
                    sc.status,
                    sc.is_validated,
                    sc.created_at,
                    COUNT(DISTINCT sp.pipeline_id) FILTER (WHERE p.state = 'active') AS active_pipelines,
                    MAX(p.updated_at) AS last_used_at
                FROM streaming_connectors sc
                LEFT JOIN streaming_pipelines sp
                       ON sp.source_connector_id = sc.connector_id
                LEFT JOIN pipelines p
                       ON p.pipeline_id = sp.pipeline_id
                WHERE sc.env_id = %s::uuid
                  AND sc.type = 'aws_sqs_source'
                GROUP BY sc.connector_id, sc.name, sc.type, sc.config, sc.status,
                         sc.is_validated, sc.created_at
                ORDER BY COALESCE(MAX(p.updated_at), sc.created_at) DESC NULLS LAST
                """,
                (env_id,),
            )
            sources = []
            for row in cur.fetchall():
                cfg = row["config"] or {}
                sources.append({
                    "id": row["connector_id"],
                    "connector_id": row["connector_id"],
                    "name": row["name"],
                    "type": row["type"],
                    "connector_type": row["type"],
                    "queue_url": cfg.get("queue_url"),
                    "aws_region": cfg.get("aws_region"),
                    "auth_method": cfg.get("auth_method"),
                    "status": "Connected" if row["is_validated"] else "Not validated",
                    "raw_status": row["status"],
                    "is_validated": row["is_validated"],
                    "created_at": row["created_at"].isoformat() if row["created_at"] else None,
                    "last_used_at": row["last_used_at"].isoformat() if row["last_used_at"] else None,
                    "activePipelines": int(row["active_pipelines"] or 0),
                })

            cur.execute(
                """
                SELECT
                    sc.connector_id::text AS connector_id,
                    sc.name,
                    sc.type,
                    sc.config,
                    sc.status,
                    sc.is_validated,
                    sc.created_at,
                    COALESCE(
                        (ARRAY_AGG(sps.sink_type ORDER BY sps.order_index NULLS LAST)
                            FILTER (WHERE sps.sink_type IS NOT NULL))[1],
                        CASE
                          WHEN sc.type = 'gcp_pubsub_sink' THEN 'pubsub'
                          WHEN sc.type = 'gcp_bq_sink' THEN 'bigquery_storage_write'
                          ELSE sc.type
                        END
                    ) AS sink_type,
                    COUNT(DISTINCT sps.pipeline_id) FILTER (WHERE p.state = 'active') AS active_pipelines,
                    MAX(p.updated_at) AS last_used_at
                FROM streaming_connectors sc
                LEFT JOIN streaming_pipeline_sinks sps
                       ON sps.connector_id = sc.connector_id
                LEFT JOIN pipelines p
                       ON p.pipeline_id = sps.pipeline_id
                WHERE sc.env_id = %s::uuid
                  AND sc.type IN ('gcp_pubsub_sink', 'gcp_bq_sink', 'gcp_bigquery_sink')
                GROUP BY sc.connector_id, sc.name, sc.type, sc.config, sc.status,
                         sc.is_validated, sc.created_at
                ORDER BY COALESCE(MAX(p.updated_at), sc.created_at) DESC NULLS LAST
                """,
                (env_id,),
            )
            sinks = []
            for row in cur.fetchall():
                cfg = row["config"] or {}
                sink_type = row["sink_type"]
                destination = (
                    f"{cfg.get('project_id')}.{cfg.get('dataset_id')}.{cfg.get('table_id')}"
                    if sink_type in ("bigquery", "bigquery_storage_write") and cfg.get("dataset_id") and cfg.get("table_id")
                    else f"{cfg.get('project_id')}.{cfg.get('topic') or cfg.get('topic_id')}"
                    if sink_type == "pubsub" and (cfg.get("topic") or cfg.get("topic_id"))
                    else row["name"]
                )
                sinks.append({
                    "id": row["connector_id"],
                    "connector_id": row["connector_id"],
                    "name": row["name"],
                    "type": row["type"],
                    "connector_type": row["type"],
                    "sink_type": sink_type,
                    "project_id": cfg.get("project_id"),
                    "topic": cfg.get("topic") or cfg.get("topic_id"),
                    "dataset_id": cfg.get("dataset_id"),
                    "table_id": cfg.get("table_id"),
                    "destination": destination,
                    "status": "Connected" if row["is_validated"] else "Not validated",
                    "raw_status": row["status"],
                    "is_validated": row["is_validated"],
                    "created_at": row["created_at"].isoformat() if row["created_at"] else None,
                    "last_used_at": row["last_used_at"].isoformat() if row["last_used_at"] else None,
                    "activePipelines": int(row["active_pipelines"] or 0),
                })

            cur.execute(
                """
                SELECT
                    p.pipeline_id::text,
                    p.name,
                    p.pipeline_type,
                    p.state,
                    p.env_id::text,
                    p.created_by,
                    p.created_at,
                    p.updated_at,
                    e.gcp_project_id,
                    e.region AS environment_region,
                    sp.runtime_mode,
                    src.connector_id::text AS source_connector_id,
                    src.name AS source_name,
                    src.config AS source_config,
                    spr.dataflow_job_id,
                    spr.dataflow_job_name,
                    spr.dataflow_region,
                    spsched.scheduler_cron AS schedule,
                    latest_deployment.deployment_id::text AS latest_deployment_id,
                    latest_deployment.desired_spec_snapshot AS latest_deployment_snapshot,
                    s_run.last_run_at,
                    s_run.last_run_status,
                    COALESCE(sink_summary.sink_count, 0) AS sink_count,
                    COALESCE(sink_summary.sinks, '[]'::jsonb) AS sinks
                FROM pipelines p
                JOIN environments e
                  ON e.env_id = p.env_id
                JOIN streaming_pipelines sp
                  ON sp.pipeline_id = p.pipeline_id
                JOIN streaming_connectors src
                  ON src.connector_id = sp.source_connector_id
                LEFT JOIN streaming_pipeline_runtime spr
                  ON spr.pipeline_id = p.pipeline_id
                LEFT JOIN streaming_pipeline_schedule spsched
                  ON spsched.pipeline_id = p.pipeline_id
                LEFT JOIN LATERAL (
                    SELECT d.deployment_id, d.desired_spec_snapshot
                    FROM deployments d
                    WHERE d.pipeline_id = p.pipeline_id
                      AND d.status = 'SUCCEEDED'
                    ORDER BY d.started_at DESC NULLS LAST
                    LIMIT 1
                ) latest_deployment ON TRUE
                LEFT JOIN LATERAL (
                    SELECT
                        MAX(sir.started_at) AS last_run_at,
                        (ARRAY_AGG(sir.status ORDER BY sir.started_at DESC))[1] AS last_run_status
                    FROM streaming_instance_registry sir
                    WHERE sir.pipeline_id = p.pipeline_id
                ) s_run ON TRUE
                LEFT JOIN LATERAL (
                    SELECT
                        COUNT(*)::int AS sink_count,
                        jsonb_agg(
                            jsonb_build_object(
                                'sink_id', sps.sink_id::text,
                                'connector_id', sc.connector_id::text,
                                'name', sc.name,
                                'sink_type', sps.sink_type,
                                'transformations', sps.transformations,
                                'enabled', sps.enabled,
                                'order_index', sps.order_index,
                                'config', sc.config
                            )
                            ORDER BY sps.order_index NULLS LAST
                        ) AS sinks
                    FROM streaming_pipeline_sinks sps
                    JOIN streaming_connectors sc
                      ON sc.connector_id = sps.connector_id
                    WHERE sps.pipeline_id = p.pipeline_id
                ) sink_summary ON TRUE
                WHERE p.env_id = %s::uuid
                  AND p.pipeline_type = 'streaming'
                ORDER BY p.updated_at DESC NULLS LAST
                """,
                (env_id,),
            )
            pipelines = []
            for row in cur.fetchall():
                source_config = row["source_config"] or {}
                latest_snapshot = row["latest_deployment_snapshot"] or {}
                if isinstance(latest_snapshot, str):
                    try:
                        latest_snapshot = json.loads(latest_snapshot)
                    except json.JSONDecodeError:
                        latest_snapshot = {}
                streaming_snapshot = latest_snapshot.get("streaming") if isinstance(latest_snapshot, dict) else {}
                infra_snapshot = latest_snapshot.get("infra") if isinstance(latest_snapshot, dict) else {}
                streaming_snapshot = streaming_snapshot if isinstance(streaming_snapshot, dict) else {}
                infra_snapshot = infra_snapshot if isinstance(infra_snapshot, dict) else {}
                sink_rows = row["sinks"] or []
                if isinstance(sink_rows, str):
                    try:
                        sink_rows = json.loads(sink_rows)
                    except json.JSONDecodeError:
                        sink_rows = []
                pipelines.append({
                    "pipeline_id": row["pipeline_id"],
                    "id": row["pipeline_id"],
                    "name": row["name"],
                    "pipeline_type": row["pipeline_type"],
                    "state": row["state"],
                    "env_id": row["env_id"],
                    "gcp_project_id": row["gcp_project_id"],
                    "project_id": row["gcp_project_id"],
                    "region": row["environment_region"],
                    "location": row["dataflow_region"] or infra_snapshot.get("location") or row["environment_region"],
                    "created_by": row["created_by"],
                    "created_at": row["created_at"].isoformat() if row["created_at"] else None,
                    "updated_at": row["updated_at"].isoformat() if row["updated_at"] else None,
                    "runtime_mode": row["runtime_mode"],
                    "function_name": streaming_snapshot.get("function_name") or streaming_snapshot.get("shared_function_name"),
                    "shared_function_name": streaming_snapshot.get("shared_function_name") or streaming_snapshot.get("function_name"),
                    "dataflow_job_id": row["dataflow_job_id"],
                    "dataflow_job_name": row["dataflow_job_name"],
                    "dataflow_region": row["dataflow_region"],
                    "latest_deployment_id": row["latest_deployment_id"],
                    "deployment_id": row["latest_deployment_id"],
                    "source_connector_id": row["source_connector_id"],
                    "source_name": row["source_name"],
                    "aws_region": source_config.get("aws_region"),
                    "queue_url": source_config.get("queue_url"),
                    "schedule": row["schedule"],
                    "last_run_at": row["last_run_at"].isoformat() if row["last_run_at"] else None,
                    "last_run_status": row["last_run_status"],
                    "sink_count": int(row["sink_count"] or 0),
                    "sink_connector_ids": [s.get("connector_id") for s in sink_rows if s.get("connector_id")],
                    "sinks": sink_rows,
                })

        stats = {
            "total": len(pipelines),
            "running": sum(1 for p in pipelines if str(p.get("last_run_status") or "").lower() == "running"),
            "failed": sum(1 for p in pipelines if "fail" in str(p.get("last_run_status") or "").lower()),
            "succeeded": sum(1 for p in pipelines if str(p.get("last_run_status") or "").lower() in ("success", "succeeded")),
            "sources": len(sources),
            "sinks": len(sinks),
        }
        return {"sources": sources, "sinks": sinks, "pipelines": pipelines, "stats": stats}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _legacy_delete_batch_connection(
    connection_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_connection
                SET status = 'inactive',
                    is_validated = FALSE,
                    updated_at = NOW()
                WHERE connection_id = %s::uuid
                  AND status <> 'inactive'
                RETURNING connection_id::text, env_id::text, name
                """,
                (connection_id,),
            )
            row = cur.fetchone()

        if not row:
            with db_conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM batch_connection WHERE connection_id = %s::uuid",
                    (connection_id,),
                )
                exists = cur.fetchone()
            if not exists:
                raise HTTPException(status_code=404, detail=f"Connection '{connection_id}' not found")
            return {"connection_id": connection_id, "deleted": False, "status": "inactive"}

        db_conn.commit()
        _audit(
            db_conn,
            env_id=row[1],
            entity_type="batch_connections",
            entity_id=row[0],
            action="delete",
            diff={"name": row[2], "status": "inactive", "is_validated": False},
            user=current_user.get("email", "api"),
        )
        return {"connection_id": row[0], "deleted": True, "status": "inactive"}
    except HTTPException:
        if db_conn:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _legacy_patch_batch_connection_destination(
    connection_id: str,
    req: BatchConnectionDestinationPatchRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchConnectionResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    connection_id::text, env_id::text, name, db_type, jdbc_url,
                    username, secret_ref,
                    connection_mode, network_provider, network_region, network_account_id,
                    control_plane_auth_mode, control_plane_role_arn, jump_bastion_id::text,
                    jump_host, jump_port, jump_user, jump_private_key_secret_ref,
                    tunnel_target_host_override, tunnel_target_port_override,
                    tunnel_connect_timeout_sec, tunnel_keepalive_sec,
                    destination_id::text, status, is_validated, created_at
                FROM batch_connection
                WHERE connection_id = %s::uuid
                """,
                (connection_id,),
            )
            connection_row = cur.fetchone()

        if not connection_row:
            raise HTTPException(status_code=404, detail=f"Connection '{connection_id}' not found")

        env_id = connection_row[1]

        if req.destination_id:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT env_id::text
                    FROM batch_destination
                    WHERE destination_id = %s::uuid
                    """,
                    (req.destination_id,),
                )
                destination_row = cur.fetchone()
            if not destination_row:
                raise HTTPException(status_code=404, detail=f"Destination '{req.destination_id}' not found")
            if destination_row[0] != env_id:
                raise HTTPException(
                    status_code=422,
                    detail="Destination must belong to the same environment as the connection",
                )

        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_connection
                SET destination_id = %s::uuid,
                    updated_at = NOW()
                WHERE connection_id = %s::uuid
                """,
                (req.destination_id, connection_id),
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="batch_connections",
            entity_id=connection_id,
            action="update",
            diff={"destination_id": req.destination_id},
            user=current_user.get("email", "api"),
        )

        updated_row = list(connection_row)
        updated_row[22] = req.destination_id
        return _batch_connection_response_from_row(db_conn, tuple(updated_row), created=False)
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Validate an existing batch connection (marks is_validated = TRUE on success)
# ---------------------------------------------------------------------------

@app.post("/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/validate")
def validate_rdbms_connector(
    batch_connector_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Validate an existing batch connection and mark is_validated = TRUE on success.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    project_id = _resolve_gcp_project_id()
    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    c.env_id::text, r.db_type, r.jdbc_url, r.username, c.credential_ref,
                    r.connection_mode, r.jump_bastion_id::text, r.jump_host, r.jump_port, r.jump_user,
                    r.network_provider, r.network_region, r.network_account_id, r.control_plane_role_arn,
                    r.jump_private_key_secret_ref, r.tunnel_target_host_override, r.tunnel_target_port_override,
                    r.tunnel_connect_timeout_sec, r.tunnel_keepalive_sec
                FROM batch_connectors c
                JOIN batch_rdbms_connector r
                  ON r.batch_connector_id = c.batch_connector_id
                WHERE c.batch_connector_id = %s::uuid
                  AND c.batch_connector_type = 'rdbms'
                """,
                (batch_connector_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"RDBMS connector '{batch_connector_id}' not found")

        (
            env_id, db_type, jdbc_url, username, secret_ref,
            connection_mode, jump_bastion_id, jump_host, jump_port, jump_user,
            network_provider, network_region, network_account_id, control_plane_role_arn,
            jump_private_key_secret_ref, tunnel_target_host_override, tunnel_target_port_override,
            tunnel_connect_timeout_sec, tunnel_keepalive_sec,
        ) = row

        if not (username or "").strip() or not (secret_ref or "").strip():
            raise HTTPException(
                status_code=422,
                detail="Connection credentials are incomplete. Provide username and password or secret_ref before validation.",
            )

        if _secret_ref_requires_project_id(secret_ref) and not project_id:
            raise HTTPException(
                status_code=400,
                detail="BACKEND_GCP_PROJECT_ID env var is required when secret_ref is set",
            )

        password = _resolve_plain_or_secret(
            label="password",
            plain_value=None,
            secret_id=secret_ref,
            gcp_project_id=project_id,
        ) if secret_ref else ""

        resolved_jump_bastion_id = _resolve_managed_jump_bastion_id(
            db_conn=db_conn,
            env_id=env_id,
            jdbc_url=jdbc_url,
            db_name=None,
            project_id=project_id or "",
            connection_mode=connection_mode,
            jump_bastion_id=jump_bastion_id,
            jump_host=jump_host,
            jump_user=jump_user,
            network_provider=network_provider,
            network_region=network_region,
            network_account_id=network_account_id,
            control_plane_role_arn=control_plane_role_arn,
            connection_id=None,
        )

        jump_host_cfg = _resolve_jump_host_cfg(
            db_conn=db_conn,
            project_id=project_id or "",
            jump_bastion_id=resolved_jump_bastion_id,
            jump_host=jump_host,
            jump_port=jump_port,
            jump_user=jump_user,
            jump_private_key_secret_ref=jump_private_key_secret_ref,
            tunnel_target_host_override=tunnel_target_host_override,
            tunnel_target_port_override=tunnel_target_port_override,
            tunnel_connect_timeout_sec=int(tunnel_connect_timeout_sec or 15),
            tunnel_keepalive_sec=int(tunnel_keepalive_sec or 30),
        ) if connection_mode == "ssh_tunnel" else None

        result = validate_db_source(
            db_type=db_type,
            jdbc_url=jdbc_url,
            username=username or "",
            password=password,
            db_name=None,
            connection_mode=connection_mode or "direct",
            jump_host_cfg=jump_host_cfg,
        )

        # Mark connection as validated
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_connectors
                SET validation_status = 'valid', updated_at = NOW()
                WHERE batch_connector_id = %s::uuid
                """,
                (batch_connector_id,),
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="batch_connectors",
            entity_id=batch_connector_id,
            action="validate",
            diff={"db_type": db_type, "is_validated": True},
            user=current_user.get("email", "api"),
        )

        return {
            "batch_connector_id": batch_connector_id,
            "validation_status": "valid",
            "success": True,
            **result,
        }

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=422, detail=f"Validation failed: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Batch destinations CRUD
# ---------------------------------------------------------------------------

def _batch_destination_response(
    *,
    destination_id: str,
    env_id: str,
    name: str,
    destination_type: str,
    target_project: str | None,
    target_region: str | None,
    use_source_schema_names: bool | None,
    target_dataset: str | None,
    target_staging_dataset: str | None,
    target_config: dict[str, Any] | None,
    is_validated: bool,
    status: str,
    created_at: datetime,
    already_exists: bool = False,
) -> BatchDestinationResponse:
    if isinstance(target_config, str):
        try:
            target_config = json.loads(target_config)
        except json.JSONDecodeError:
            target_config = {}

    return BatchDestinationResponse(
        destination_id=destination_id,
        env_id=env_id,
        name=name,
        destination_type=destination_type,
        target_project=target_project,
        target_region=target_region,
        use_source_schema_names=bool(use_source_schema_names),
        target_dataset=target_dataset,
        target_staging_dataset=target_staging_dataset,
        target_config=target_config or {},
        is_validated=is_validated,
        status=status,
        created_at=created_at,
        already_exists=already_exists,
    )


@app.post("/api/v1/batch/destinations", response_model=BatchDestinationResponse)
def create_batch_destination(
    req: BatchDestinationRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> BatchDestinationResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc)

        # Destination identity is env-scoped name. Dataset mapping is per source
        # schema/table and is stored on batch_table_config rows.
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT destination_id::text, name, destination_type, target_project, target_region,
                       use_source_schema_names,
                       target_dataset, target_staging_dataset, target_config, is_validated, status, created_at
                FROM   batch_destination
                WHERE  env_id = %s::uuid
                  AND  name = %s
                LIMIT  1
                """,
                (req.env_id, req.name),
            )
            existing = cur.fetchone()

        if existing:
            response.status_code = 200
            return _batch_destination_response(
                destination_id=existing[0],
                env_id=req.env_id,
                name=existing[1],
                destination_type=existing[2],
                target_project=existing[3],
                target_region=existing[4],
                use_source_schema_names=existing[5],
                target_dataset=existing[6],
                target_staging_dataset=existing[7],
                target_config=existing[8],
                is_validated=bool(existing[9]),
                status=existing[10],
                created_at=existing[11],
                already_exists=True,
            )

        destination_id = str(uuid.uuid4())
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_destination (
                    destination_id, env_id, name, destination_type, target_project, target_region,
                    use_source_schema_names,
                    target_dataset, target_staging_dataset, target_config,
                    is_validated, status, created_at, updated_at, created_by
                )
                VALUES (%s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s::jsonb,
                        FALSE, 'active', %s, %s, %s)
                """,
                (
                    destination_id,
                    req.env_id,
                    req.name,
                    req.destination_type,
                    req.target_project,
                    req.target_region,
                    req.use_source_schema_names,
                    req.target_dataset,
                    req.target_staging_dataset,
                    json.dumps(req.target_config or {}),
                    now,
                    now,
                    req.created_by,
                ),
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="batch_destinations",
            entity_id=destination_id,
            action="create",
            diff={
                "name": req.name,
                "destination_type": req.destination_type,
                "target_project": req.target_project,
                "target_region": req.target_region,
                "use_source_schema_names": req.use_source_schema_names,
            },
            user=current_user.get("email", req.created_by),
        )
        response.status_code = 201

        return _batch_destination_response(
            destination_id=destination_id,
            env_id=req.env_id,
            name=req.name,
            destination_type=req.destination_type,
            target_project=req.target_project,
            target_region=req.target_region,
            use_source_schema_names=req.use_source_schema_names,
            target_dataset=req.target_dataset,
            target_staging_dataset=req.target_staging_dataset,
            target_config=req.target_config,
            is_validated=False,
            status="active",
            created_at=now,
            already_exists=False,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/destinations")
def list_batch_destinations(
    env_id: str = Query(...),
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT destination_id::text, name, destination_type, target_project, target_region,
                       use_source_schema_names,
                       target_dataset, target_staging_dataset, target_config, is_validated, status, created_at
                FROM   batch_destination
                WHERE  env_id  = %s::uuid
                  AND  status  = 'active'
                ORDER  BY created_at DESC
                """,
                (env_id,),
            )
            rows = cur.fetchall()

        destinations = [
            {
                "destination_id": r[0],
                "env_id": env_id,
                "name": r[1],
                "destination_type": r[2],
                "target_project": r[3],
                "target_region": r[4],
                "use_source_schema_names": bool(r[5]),
                "target_dataset": r[6],
                "target_staging_dataset": r[7],
                "target_config": r[8] or {},
                "is_validated": bool(r[9]),
                "status": r[10],
                "created_at": r[11].isoformat() if r[11] else None,
            }
            for r in rows
        ]
        return {"destinations": destinations, "total": len(destinations)}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/destinations/{destination_id}", response_model=BatchDestinationResponse)
def get_batch_destination(
    destination_id: str,
    _: dict = Depends(get_current_user),
) -> BatchDestinationResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT destination_id::text, env_id::text, name, destination_type,
                       target_project, target_region, use_source_schema_names,
                       target_dataset, target_staging_dataset, target_config, is_validated,
                       status, created_at
                FROM batch_destination
                WHERE destination_id = %s::uuid
                """,
                (destination_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"Destination '{destination_id}' not found")

        return _batch_destination_response(
            destination_id=row[0],
            env_id=row[1],
            name=row[2],
            destination_type=row[3],
            target_project=row[4],
            target_region=row[5],
            use_source_schema_names=row[6],
            target_dataset=row[7],
            target_staging_dataset=row[8],
            target_config=row[9],
            is_validated=bool(row[10]),
            status=row[11],
            created_at=row[12],
            already_exists=True,
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.patch("/api/v1/batch/destinations/{destination_id}", response_model=BatchDestinationResponse)
def update_batch_destination(
    destination_id: str,
    req: BatchDestinationRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchDestinationResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT env_id::text
                FROM batch_destination
                WHERE destination_id = %s::uuid
                """,
                (destination_id,),
            )
            existing = cur.fetchone()

        if not existing:
            raise HTTPException(status_code=404, detail=f"Destination '{destination_id}' not found")
        if existing[0] != req.env_id:
            raise HTTPException(status_code=422, detail="Destination environment cannot be changed")

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1
                FROM batch_destination
                WHERE env_id = %s::uuid
                  AND name = %s
                  AND destination_id <> %s::uuid
                  AND status = 'active'
                LIMIT 1
                """,
                (req.env_id, req.name, destination_id),
            )
            if cur.fetchone():
                raise HTTPException(
                    status_code=409,
                    detail=f"Destination name '{req.name}' already exists in this environment",
                )

            cur.execute(
                """
                UPDATE batch_destination
                SET name = %s,
                    destination_type = %s,
                    target_project = %s,
                    target_region = %s,
                    use_source_schema_names = %s,
                    target_dataset = %s,
                    target_staging_dataset = %s,
                    target_config = %s::jsonb,
                    is_validated = FALSE,
                    updated_at = NOW()
                WHERE destination_id = %s::uuid
                RETURNING destination_id::text, env_id::text, name, destination_type,
                          target_project, target_region, use_source_schema_names,
                          target_dataset, target_staging_dataset, target_config,
                          is_validated, status, created_at
                """,
                (
                    req.name,
                    req.destination_type,
                    req.target_project,
                    req.target_region,
                    req.use_source_schema_names,
                    req.target_dataset,
                    req.target_staging_dataset,
                    json.dumps(req.target_config or {}),
                    destination_id,
                ),
            )
            row = cur.fetchone()

        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="batch_destinations",
            entity_id=destination_id,
            action="update",
            diff={
                "name": req.name,
                "destination_type": req.destination_type,
                "target_project": req.target_project,
                "target_region": req.target_region,
                "use_source_schema_names": req.use_source_schema_names,
            },
            user=current_user.get("email", req.created_by),
        )

        return _batch_destination_response(
            destination_id=row[0],
            env_id=row[1],
            name=row[2],
            destination_type=row[3],
            target_project=row[4],
            target_region=row[5],
            use_source_schema_names=row[6],
            target_dataset=row[7],
            target_staging_dataset=row[8],
            target_config=row[9],
            is_validated=bool(row[10]),
            status=row[11],
            created_at=row[12],
            already_exists=True,
        )
    except HTTPException:
        if db_conn:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/destinations/{destination_id}/validate")
def validate_batch_destination(
    destination_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT env_id::text, destination_type, target_project, target_region,
                       use_source_schema_names
                FROM batch_destination
                WHERE destination_id = %s::uuid
                """,
                (destination_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"Destination '{destination_id}' not found")

        env_id, destination_type, target_project, target_region, use_source_schema_names = row
        if destination_type.lower() != "bigquery":
            raise HTTPException(
                status_code=422,
                detail=f"Validation is currently supported only for BigQuery destinations, not '{destination_type}'",
            )

        try:
            bq_client = bigquery.Client(project=target_project)
            next(bq_client.list_datasets(project=target_project, max_results=1), None)
        except Exception as exc:
            raise HTTPException(status_code=422, detail=f"BQ validation failed: {exc}") from exc

        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_destination
                SET is_validated = TRUE, updated_at = NOW()
                WHERE destination_id = %s::uuid
                """,
                (destination_id,),
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="batch_destinations",
            entity_id=destination_id,
            action="validate",
            diff={
                "destination_type": destination_type,
                "target_project": target_project,
                "target_region": target_region,
                "use_source_schema_names": bool(use_source_schema_names),
                "is_validated": True,
            },
            user=current_user.get("email", "api"),
        )

        return {"destination_id": destination_id, "is_validated": True,
                "destination_type": destination_type,
                "target_project": target_project,
                "target_region": target_region,
                "use_source_schema_names": bool(use_source_schema_names)}

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Refresh tables — re-fetch live table list from a saved RDS connection
# ---------------------------------------------------------------------------

@app.get(
    "/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables",
    response_model=BatchConnectionTablesResponse,
)
def list_connection_tables(
    batch_connector_id: str,
    job_id: str | None = Query(default=None, description="Optional batch job_id to mark tables selected in this job"),
    _: dict = Depends(get_current_user),
) -> BatchConnectionTablesResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        runtime_cfg = _resolve_saved_batch_connection_runtime(
            db_conn,
            batch_connector_id=batch_connector_id,
        )
        db_type = runtime_cfg["db_type"]
        jdbc_url = runtime_cfg["jdbc_url"]
        parsed = _parse_jdbc_url(jdbc_url)
        host, port, database = parsed["host"], parsed["port"], parsed["database"]

        tables: list[dict] = []
        db_type_key = db_type.lower()

        if db_type_key in ("postgres", "postgresql"):
            with open_db_connection(
                db_type="postgres",
                jdbc_url=jdbc_url,
                username=runtime_cfg["username"],
                password=runtime_cfg["password"],
                connection_mode=runtime_cfg["connection_mode"],
                jump_host_cfg=runtime_cfg["jump_host_cfg"],
            ) as source_conn:
                with source_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT t.table_schema,
                               t.table_name,
                               s.n_live_tup                  AS row_count,
                               pg_total_relation_size(c.oid) AS estimated_source_bytes
                        FROM information_schema.tables t
                        LEFT JOIN pg_stat_user_tables s
                               ON s.schemaname = t.table_schema AND s.relname = t.table_name
                        LEFT JOIN pg_class c ON c.relname = t.table_name
                        LEFT JOIN pg_namespace n ON n.oid = c.relnamespace
                               AND n.nspname = t.table_schema
                        WHERE t.table_type = 'BASE TABLE'
                          AND t.table_schema NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
                        ORDER BY t.table_schema, t.table_name
                        """
                    )
                    for schema_name, table_name, row_count, est_bytes in cur.fetchall():
                        tables.append({
                            "schema": schema_name,
                            "table_name": table_name,
                            "row_count": row_count,
                            "estimated_source_bytes": est_bytes,
                        })

        elif db_type_key == "mysql":
            with open_db_connection(
                db_type="mysql",
                jdbc_url=jdbc_url,
                username=runtime_cfg["username"],
                password=runtime_cfg["password"],
                connection_mode=runtime_cfg["connection_mode"],
                jump_host_cfg=runtime_cfg["jump_host_cfg"],
            ) as source_conn:
                with source_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT TABLE_SCHEMA, TABLE_NAME, TABLE_ROWS,
                               DATA_LENGTH + INDEX_LENGTH AS estimated_source_bytes
                        FROM information_schema.TABLES
                        WHERE TABLE_TYPE = 'BASE TABLE'
                          AND TABLE_SCHEMA NOT IN ('information_schema', 'mysql', 'performance_schema', 'sys')
                        ORDER BY TABLE_SCHEMA, TABLE_NAME
                        """
                    )
                    for schema_name, table_name, row_count, est_bytes in cur.fetchall():
                        tables.append({
                            "schema": schema_name,
                            "table_name": table_name,
                            "row_count": row_count,
                            "estimated_source_bytes": int(est_bytes) if est_bytes is not None else None,
                        })

        else:
            raise HTTPException(
                status_code=501,
                detail=f"Live table discovery is not supported for db_type '{db_type}'. Use parse-ddl instead.",
            )

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT tc.source_schema,
                       tc.source_table,
                       tc.job_id::text,
                       tc.table_config_id::text,
                       bj.schedule,
                       bj.load_type,
                       tc.expected_data_size
                FROM batch_table_config tc
                JOIN batch_job bj ON bj.job_id = tc.job_id
                JOIN batch_connection bc ON bc.connection_id = tc.connection_id
                WHERE bc.batch_connector_id = %s::uuid
                  AND tc.active = TRUE
                """,
                (batch_connector_id,),
            )
            selected_rows = cur.fetchall()

        selected_map: dict[tuple[str, str], dict[str, Any]] = {}
        for row in selected_rows:
            key = (row[0], row[1])
            entry = selected_map.setdefault(
                key,
                {
                    "existing_job_id": row[2],
                    "existing_table_config_id": row[3],
                    "existing_table_config_ids": [],
                    "existing_schedules": set(),
                    "existing_load_types": set(),
                    "existing_expected_data_sizes": set(),
                },
            )
            entry["existing_table_config_ids"].append(row[3])
            if row[4]:
                entry["existing_schedules"].add(str(row[4]))
            if row[5]:
                entry["existing_load_types"].add(str(row[5]))
            if row[6]:
                entry["existing_expected_data_sizes"].add(str(row[6]).lower())

        # Persist source_row_count and source_estimated_bytes for tables that
        # already have a batch_table_config row (best-effort, non-blocking).
        size_updates = [
            t for t in tables
            if (t["schema"], t["table_name"]) in selected_map
            and (t.get("row_count") is not None or t.get("estimated_source_bytes") is not None)
        ]
        if size_updates:
            try:
                with db_conn.cursor() as cur:
                    for t in size_updates:
                        tc_ids = selected_map[(t["schema"], t["table_name"])]["existing_table_config_ids"]
                        for tc_id in tc_ids:
                            cur.execute(
                                """
                                UPDATE batch_table_config
                                   SET source_row_count       = %s,
                                       source_estimated_bytes = %s
                                 WHERE table_config_id = %s::uuid
                                """,
                                (t.get("row_count"), t.get("estimated_source_bytes"), tc_id),
                            )
                db_conn.commit()
            except Exception:
                db_conn.rollback()  # Non-fatal — discovery result is still returned

        return BatchConnectionTablesResponse(
            batch_connector_id=batch_connector_id,
            tables=[
                TableEntry(
                    **t,
                    selected=((t["schema"], t["table_name"]) in selected_map),
                    selected_in_job=(
                        job_id is not None
                        and selected_map.get((t["schema"], t["table_name"]), {}).get("existing_job_id") == job_id
                    ),
                    existing_job_id=selected_map.get((t["schema"], t["table_name"]), {}).get("existing_job_id"),
                    existing_table_config_id=selected_map.get((t["schema"], t["table_name"]), {}).get("existing_table_config_id"),
                    existing_schedule=", ".join(sorted(selected_map.get((t["schema"], t["table_name"]), {}).get("existing_schedules", set()))) or None,
                    existing_load_type=", ".join(sorted(selected_map.get((t["schema"], t["table_name"]), {}).get("existing_load_types", set()))) or None,
                    expected_data_size=(
                        "small"
                        if selected_map.get((t["schema"], t["table_name"]), {}).get("existing_expected_data_sizes") == {"small"}
                        else (
                            "large"
                            if selected_map.get((t["schema"], t["table_name"]), {}).get("existing_expected_data_sizes")
                            else None
                        )
                    ),
                )
                for t in tables
            ],
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Refresh columns — re-fetch live column list for one table from a saved RDS connection
# ---------------------------------------------------------------------------

_COLUMN_TYPE_MAP: dict[str, dict[str, tuple[str, str | None]]] = {
    "mysql": {
        "VARCHAR": ("STRING", None), "CHAR": ("STRING", None), "TEXT": ("STRING", None),
        "MEDIUMTEXT": ("STRING", None), "LONGTEXT": ("STRING", None),
        "TINYINT": ("INT64", None), "SMALLINT": ("INT64", None), "INT": ("INT64", None),
        "MEDIUMINT": ("INT64", None), "BIGINT": ("INT64", None),
        "DECIMAL": ("NUMERIC", None), "NUMERIC": ("NUMERIC", None),
        "FLOAT": ("FLOAT64", None), "DOUBLE": ("FLOAT64", None),
        "BOOLEAN": ("BOOL", None), "BOOL": ("BOOL", None),
        "JSON": ("STRING", None), "BLOB": ("BYTES", None),
        "DATE": ("DATE", "DATE_FORMAT(%s,'%%Y-%%m-%%d')"),
        "DATETIME": ("DATETIME", "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"),
        "TIMESTAMP": ("TIMESTAMP", "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"),
    },
    "postgres": {
        "VARCHAR": ("STRING", None), "CHARACTER VARYING": ("STRING", None),
        "CHAR": ("STRING", None), "TEXT": ("STRING", None),
        "SMALLINT": ("INT64", None), "INTEGER": ("INT64", None), "BIGINT": ("INT64", None),
        "NUMERIC": ("NUMERIC", None), "DECIMAL": ("NUMERIC", None),
        "REAL": ("FLOAT64", None), "DOUBLE PRECISION": ("FLOAT64", None),
        "BOOLEAN": ("BOOL", None), "JSON": ("STRING", None), "JSONB": ("STRING", None),
        "BYTEA": ("BYTES", None), "UUID": ("STRING", None),
        "DATE": ("DATE", "TO_CHAR(%s,'YYYY-MM-DD')"),
        "TIMESTAMP": ("DATETIME", "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')"),
        "TIMESTAMP WITHOUT TIME ZONE": ("DATETIME", "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')"),
        "TIMESTAMPTZ": ("TIMESTAMP", "TO_CHAR(%s AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS')"),
    },
    "mssql": {
        "VARCHAR": ("STRING", None), "NVARCHAR": ("STRING", None),
        "CHAR": ("STRING", None), "NCHAR": ("STRING", None),
        "TEXT": ("STRING", None), "NTEXT": ("STRING", None),
        "TINYINT": ("INT64", None), "SMALLINT": ("INT64", None),
        "INT": ("INT64", None), "BIGINT": ("INT64", None),
        "DECIMAL": ("NUMERIC", None), "NUMERIC": ("NUMERIC", None),
        "FLOAT": ("FLOAT64", None), "REAL": ("FLOAT64", None),
        "BIT": ("BOOL", None), "VARBINARY": ("BYTES", None),
        "UNIQUEIDENTIFIER": ("STRING", None),
        "DATE": ("DATE", "CONVERT(varchar,%s,23)"),
        "DATETIME": ("DATETIME", "CONVERT(varchar,%s,120)"),
        "DATETIME2": ("DATETIME", "CONVERT(varchar,%s,120)"),
        "SMALLDATETIME": ("DATETIME", "CONVERT(varchar,%s,120)"),
        "DATETIMEOFFSET": ("TIMESTAMP", "CONVERT(varchar,%s,127)"),
    },
}


def _discover_source_table_columns(
    *,
    db_type: str,
    jdbc_url: str,
    username: str,
    password: str,
    connection_mode: str,
    jump_host_cfg: JumpHostConfig | None,
    source_schema: str,
    source_table: str,
) -> list[ColumnEntry]:
    db_type_key = db_type.lower()
    if db_type_key == "postgresql":
        db_type_key = "postgres"
    type_lookup = _COLUMN_TYPE_MAP.get(db_type_key, {})

    columns: list[ColumnEntry] = []
    if db_type_key in ("postgres", "postgresql"):
        with open_db_connection(
            db_type="postgres",
            jdbc_url=jdbc_url,
            username=username or "",
            password=password,
            connection_mode=connection_mode,
            jump_host_cfg=jump_host_cfg,
        ) as source_conn:
            with source_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT kcu.column_name
                    FROM information_schema.table_constraints tc
                    JOIN information_schema.key_column_usage kcu
                      ON tc.constraint_name = kcu.constraint_name
                     AND tc.table_schema = kcu.table_schema
                     AND tc.table_name = kcu.table_name
                    WHERE tc.constraint_type = 'PRIMARY KEY'
                      AND tc.table_schema = %s
                      AND tc.table_name = %s
                    """,
                    (source_schema, source_table),
                )
                primary_keys = {row[0] for row in cur.fetchall()}

                cur.execute(
                    """
                    SELECT column_name, data_type, is_nullable, ordinal_position
                    FROM information_schema.columns
                    WHERE table_schema = %s AND table_name = %s
                    ORDER BY ordinal_position
                    """,
                    (source_schema, source_table),
                )
                for col_name, data_type, is_nullable, ordinal in cur.fetchall():
                    src_type = data_type.upper()
                    bq_type, cast_expr = type_lookup.get(src_type, ("STRING", None))
                    columns.append(ColumnEntry(
                        column_name=col_name,
                        source_type=src_type,
                        bq_type=bq_type,
                        cast_expr=cast_expr,
                        is_primary_key=(col_name in primary_keys),
                        is_nullable=(is_nullable == "YES"),
                        ordinal_position=ordinal,
                    ))

    elif db_type_key == "mysql":
        with open_db_connection(
            db_type="mysql",
            jdbc_url=jdbc_url,
            username=username or "",
            password=password,
            connection_mode=connection_mode,
            jump_host_cfg=jump_host_cfg,
        ) as source_conn:
            with source_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, ORDINAL_POSITION, COLUMN_KEY
                    FROM information_schema.COLUMNS
                    WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
                    ORDER BY ORDINAL_POSITION
                    """,
                    (source_schema, source_table),
                )
                for col_name, data_type, is_nullable, ordinal, column_key in cur.fetchall():
                    src_type = data_type.upper()
                    bq_type, cast_expr = type_lookup.get(src_type, ("STRING", None))
                    columns.append(ColumnEntry(
                        column_name=col_name,
                        source_type=src_type,
                        bq_type=bq_type,
                        cast_expr=cast_expr,
                        is_primary_key=(str(column_key or "").upper() == "PRI"),
                        is_nullable=(is_nullable == "YES"),
                        ordinal_position=ordinal,
                    ))
    else:
        raise HTTPException(
            status_code=501,
            detail=f"Live column discovery is not supported for db_type '{db_type}'. Use parse-ddl instead.",
        )

    if not columns:
        raise HTTPException(
            status_code=404,
            detail=f"No columns found for '{source_schema}.{source_table}' — verify the table and schema exist.",
        )

    return columns

@app.get(
    "/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables/{table}/columns",
    response_model=BatchConnectionColumnsResponse,
)
def list_connection_table_columns(
    batch_connector_id: str,
    table: str,
    schema: str = Query(..., description="Source schema / database name"),
    _: dict = Depends(get_current_user),
) -> BatchConnectionColumnsResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        runtime_cfg = _resolve_saved_batch_connection_runtime(
            db_conn,
            batch_connector_id=batch_connector_id,
        )
        db_type = runtime_cfg["db_type"]
        jdbc_url = runtime_cfg["jdbc_url"]
        columns = _discover_source_table_columns(
            db_type=db_type,
            jdbc_url=jdbc_url,
            username=runtime_cfg["username"],
            password=runtime_cfg["password"],
            connection_mode=runtime_cfg["connection_mode"],
            jump_host_cfg=runtime_cfg["jump_host_cfg"],
            source_schema=schema,
            source_table=table,
        )

        return BatchConnectionColumnsResponse(
            batch_connector_id=batch_connector_id,
            source_schema=schema,
            source_table=table,
            columns=columns,
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/table-configs/{table_config_id}/columns", response_model=BatchTableConfigColumnsResponse)
def get_batch_table_config_columns(
    table_config_id: str,
    _: dict = Depends(get_current_user),
) -> BatchTableConfigColumnsResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    btc.connection_id::text,
                    btc.source_schema,
                    btc.source_table,
                    bc.db_type,
                    bc.jdbc_url,
                    bc.username,
                    bc.secret_ref
                FROM batch_table_config btc
                JOIN batch_connection_runtime bc
                  ON bc.connection_id = btc.connection_id
                WHERE btc.table_config_id = %s::uuid
                  AND btc.active = TRUE
                LIMIT 1
                """,
                (table_config_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"Table config '{table_config_id}' not found")

        connection_id, source_schema, source_table, db_type, jdbc_url, _, _ = row
        runtime_cfg = _resolve_saved_batch_connection_runtime(db_conn, table_config_id=table_config_id)
        columns = _discover_source_table_columns(
            db_type=db_type,
            jdbc_url=jdbc_url,
            username=runtime_cfg["username"],
            password=runtime_cfg["password"],
            connection_mode=runtime_cfg["connection_mode"],
            jump_host_cfg=runtime_cfg["jump_host_cfg"],
            source_schema=source_schema,
            source_table=source_table,
        )

        return BatchTableConfigColumnsResponse(
            table_config_id=table_config_id,
            connection_id=connection_id,
            source_schema=source_schema,
            source_table=source_table,
            columns=columns,
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


#Look up a batch job by its deterministic UUID-v5. Used to check whether a job group already exists before creating a new one.
@app.get("/api/v1/batch/jobs/{job_id}", response_model=BatchJobLookupResponse)
def get_batch_job(
    job_id: str,
    _: dict = Depends(get_current_user),
) -> BatchJobLookupResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    bj.job_id::text,
                    bj.env_id::text,
                    bj.connection_name,
                    bj.load_type,
                    bj.schedule,
                    bj.service_account,
                    bj.dataflow_region,
                    bj.machine_type,
                    bj.num_workers,
                    bj.max_workers,
                    bj.small_table_threshold_bytes,
                    bj.auto_downgrade_enabled,
                    bj.derived_dag_id_prefix,
                    bj.table_count,
                    bj.active
                FROM batch_job bj
                WHERE bj.job_id = %s::uuid
                """,
                (job_id,),
            )
            row = cur.fetchone()
            cols = [d[0] for d in cur.description]

    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"DB lookup failed for job_id '{job_id}': {exc}",
        ) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

    if not row:
        return BatchJobLookupResponse(exists=False, job=None)

    return BatchJobLookupResponse(
        exists=True,
        job=BatchJobDetailResponse.model_validate(_serialize(dict(zip(cols, row)))),
    )

@app.post("/api/v1/batch/jobs/{job_id}/finalize", # Finalize a batch job and update its table count
          response_model=BatchJobFinalizeResponse)
def finalize_batch_job(
    job_id: str,
    req: BatchJobFinalizeRequest,
    _: dict = Depends(get_current_user),
) -> BatchJobFinalizeResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_job
                SET    table_count = (
                           SELECT COUNT(*)
                           FROM batch_table_config
                           WHERE job_id = %s::uuid
                             AND active = TRUE
                       ),
                       active = EXISTS (
                           SELECT 1
                           FROM batch_table_config
                           WHERE job_id = %s::uuid
                             AND active = TRUE
                       ),
                       updated_at = %s
                WHERE  job_id = %s::uuid
                RETURNING table_count, derived_dag_id_prefix
                """,
                (job_id, job_id, now, job_id),
            )
            row = cur.fetchone()
            if row:
                cur.execute(
                    """
                    UPDATE pipelines
                    SET state = %s,
                        updated_at = %s
                    WHERE pipeline_id = %s::uuid
                    """,
                    ("active" if row[0] > 0 else "archived", now, job_id),
                )

        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Batch job '{job_id}' not found",
            )

        db_conn.commit()

        total_table_count, dag_id_prefix = row
        estimated_chunks = max(1, -(-total_table_count // 50))

        return BatchJobFinalizeResponse(
            job_id=job_id,
            dag_id_prefix=dag_id_prefix,
            total_table_count=total_table_count,
            estimated_chunks=estimated_chunks,
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/batch/jobs/{job_id}/tables")
def list_batch_job_tables(
    job_id: str,
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT job_id::text
                FROM batch_job
                WHERE job_id = %s::uuid
                """,
                (job_id,),
            )
            if cur.fetchone() is None:
                raise HTTPException(status_code=404, detail="Batch job not found")

            cur.execute(
                """
                SELECT
                    table_config_id::text,
                    job_id::text,
                    connection_id::text,
                    source_schema,
                    source_table,
                    source_query_override,
                    target_project,
                    target_dataset,
                    target_table,
                    target_staging_dataset,
                    target_staging_table,
                    load_type,
                    schedule,
                    scd_type,
                    merge_key,
                    incremental_column,
                    incremental_bq_aggr,
                    incremental_default,
                    filter_condition,
                    expected_data_size,
                    num_workers_override,
                    machine_type_override,
                    active,
                    created_at,
                    updated_at
                FROM batch_table_config
                WHERE job_id = %s::uuid
                  AND active = TRUE
                ORDER BY source_schema, source_table
                """,
                (job_id,),
            )
            rows = cur.fetchall()

        return {
            "job_id": job_id,
            "tables": [_serialize(dict(row)) for row in rows],
            "total": len(rows),
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.put("/api/v1/batch/jobs/{job_id}/tables", response_model=BatchJobTablesSyncResponse)
def sync_batch_job_tables(
    job_id: str,
    req: BatchJobTablesSyncRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchJobTablesSyncResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    created_by = current_user.get("email") or "api"
    desired_keys: set[tuple[str, str, str]] = set()
    affected_job_ids: list[str] = [job_id]
    archived_job_ids: list[str] = []
    added_tables = 0
    moved_tables = 0
    updated_tables = 0
    deactivated_tables = 0
    updated_columns = 0

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id::text
                FROM batch_job
                WHERE job_id = %s::uuid
                """,
                (job_id,),
            )
            if cur.fetchone() is None:
                raise HTTPException(status_code=404, detail="Batch job not found")

        _ensure_batch_connection_validated(db_conn, connection_id=req.connection_id)

        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT table_config_id::text, source_schema, source_table, load_type
                FROM batch_table_config
                WHERE job_id = %s::uuid
                  AND connection_id = %s::uuid
                  AND active = TRUE
                """,
                (job_id, req.connection_id),
            )
            active_target_rows = cur.fetchall()

        for table in req.tables:
            normalized_load_type = _normalize_batch_load_type(table.load_type)
            normalized_schedule = _normalize_batch_schedule(table.schedule)
            key = (table.source_schema, table.source_table, normalized_load_type or "")
            if key in desired_keys:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Duplicate table/load_type in request: "
                        f"{table.source_schema}.{table.source_table} ({normalized_load_type or 'UNKNOWN'})"
                    ),
                )
            desired_keys.add(key)

            with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT table_config_id::text, job_id::text, connection_id::text, active, created_by
                    FROM batch_table_config
                    WHERE connection_id = %s::uuid
                      AND source_schema = %s
                      AND source_table = %s
                      AND load_type = %s
                    ORDER BY (job_id = %s::uuid) DESC, active DESC, updated_at DESC
                    """,
                    (req.connection_id, table.source_schema, table.source_table, normalized_load_type, job_id),
                )
                candidates = cur.fetchall()

            target_row = next((r for r in candidates if r["job_id"] == job_id), None)
            active_other = next((r for r in candidates if r["active"] and r["job_id"] != job_id), None)
            reusable_other = next((r for r in candidates if r["job_id"] != job_id), None)

            if target_row:
                table_config_id = target_row["table_config_id"]
                if active_other and active_other["table_config_id"] != table_config_id:
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE batch_table_config
                            SET active = FALSE, updated_at = %s
                            WHERE table_config_id = %s::uuid
                            """,
                            (now, active_other["table_config_id"]),
                        )
                    moved_tables += 1
                    affected_job_ids.append(active_other["job_id"])

                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE batch_table_config
                        SET connection_id = %s::uuid,
                            source_query_override = %s,
                            target_project = %s,
                            target_dataset = %s,
                            target_table = %s,
                            target_staging_dataset = %s,
                            target_staging_table = %s,
                            load_type = %s,
                            schedule = %s,
                            scd_type = %s,
                            merge_key = %s,
                            incremental_column = %s,
                            incremental_bq_aggr = %s,
                            incremental_default = %s,
                            scd2_effective_from_col = %s,
                            scd2_effective_to_col = %s,
                            scd2_is_current_col = %s,
                            scd2_is_active_col = %s,
                            filter_condition = %s,
                            num_workers_override = %s,
                            machine_type_override = %s,
                            expected_data_size = COALESCE(%s, expected_data_size),
                            active = TRUE,
                            updated_at = %s
                        WHERE table_config_id = %s::uuid
                        """,
                        (
                            req.connection_id,
                            table.source_query_override,
                            table.target_project,
                            table.target_dataset,
                            table.target_table,
                            table.target_staging_dataset,
                            table.target_staging_table,
                            normalized_load_type,
                            normalized_schedule,
                            table.scd_type,
                            table.merge_key,
                            table.incremental_column,
                            table.incremental_bq_aggr,
                            table.incremental_default,
                            table.scd2_effective_from_col,
                            table.scd2_effective_to_col,
                            table.scd2_is_current_col,
                            table.scd2_is_active_col,
                            table.filter_condition,
                            table.num_workers_override,
                            table.machine_type_override,
                            table.expected_data_size,
                            now,
                            table_config_id,
                        ),
                    )
                updated_tables += 1

            elif active_other or reusable_other:
                source_row = active_other or reusable_other
                if source_row is None:
                    raise RuntimeError("Expected an existing batch table config row to reuse or move")
                table_config_id = source_row["table_config_id"]
                source_job_id = source_row["job_id"]
                if source_job_id != job_id:
                    moved_tables += 1
                    affected_job_ids.append(source_job_id)

                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE batch_table_config
                        SET job_id = %s::uuid,
                            connection_id = %s::uuid,
                            source_query_override = %s,
                            target_project = %s,
                            target_dataset = %s,
                            target_table = %s,
                            target_staging_dataset = %s,
                            target_staging_table = %s,
                            load_type = %s,
                            schedule = %s,
                            scd_type = %s,
                            merge_key = %s,
                            incremental_column = %s,
                            incremental_bq_aggr = %s,
                            incremental_default = %s,
                            scd2_effective_from_col = %s,
                            scd2_effective_to_col = %s,
                            scd2_is_current_col = %s,
                            scd2_is_active_col = %s,
                            filter_condition = %s,
                            num_workers_override = %s,
                            machine_type_override = %s,
                            expected_data_size = COALESCE(%s, expected_data_size),
                            active = TRUE,
                            updated_at = %s
                        WHERE table_config_id = %s::uuid
                        """,
                        (
                            job_id,
                            req.connection_id,
                            table.source_query_override,
                            table.target_project,
                            table.target_dataset,
                            table.target_table,
                            table.target_staging_dataset,
                            table.target_staging_table,
                            normalized_load_type,
                            normalized_schedule,
                            table.scd_type,
                            table.merge_key,
                            table.incremental_column,
                            table.incremental_bq_aggr,
                            table.incremental_default,
                            table.scd2_effective_from_col,
                            table.scd2_effective_to_col,
                            table.scd2_is_current_col,
                            table.scd2_is_active_col,
                            table.filter_condition,
                            table.num_workers_override,
                            table.machine_type_override,
                            table.expected_data_size,
                            now,
                            table_config_id,
                        ),
                    )
                updated_tables += 1

            else:
                table_config_id = str(uuid.uuid4())
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO batch_table_config (
                            table_config_id, job_id, connection_id,
                            source_schema, source_table, source_query_override,
                            target_project, target_dataset, target_table,
                            target_staging_dataset, target_staging_table,
                            load_type, schedule, scd_type, merge_key,
                            incremental_column, incremental_bq_aggr, incremental_default,
                            scd2_effective_from_col, scd2_effective_to_col,
                            scd2_is_current_col, scd2_is_active_col,
                            filter_condition, num_workers_override, machine_type_override,
                            expected_data_size, active, created_at, updated_at, created_by
                        ) VALUES (
                            %s::uuid, %s::uuid, %s::uuid,
                            %s, %s, %s,
                            %s, %s, %s,
                            %s, %s,
                            %s, %s, %s, %s,
                            %s, %s, %s,
                            %s, %s,
                            %s, %s,
                            %s, %s, %s,
                            COALESCE(%s, 'large'), TRUE, %s, %s, %s
                        )
                        """,
                        (
                            table_config_id, job_id, req.connection_id,
                            table.source_schema, table.source_table, table.source_query_override,
                            table.target_project, table.target_dataset, table.target_table,
                            table.target_staging_dataset, table.target_staging_table,
                            normalized_load_type, normalized_schedule, table.scd_type, table.merge_key,
                            table.incremental_column, table.incremental_bq_aggr, table.incremental_default,
                            table.scd2_effective_from_col, table.scd2_effective_to_col,
                            table.scd2_is_current_col, table.scd2_is_active_col,
                            table.filter_condition, table.num_workers_override, table.machine_type_override,
                            table.expected_data_size, now, now, created_by,
                        ),
                    )
                added_tables += 1

            desired_column_names = {col.column_name for col in table.columns}
            for col in table.columns:
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO batch_column_config (
                            column_config_id, table_config_id, column_name, target_data_type,
                            is_primary_key, is_nullable, is_incremental_column,
                            is_partition_key, is_active, include,
                            source_cast_expr, column_order, created_at, updated_at
                        ) VALUES (
                            %s::uuid, %s::uuid, %s, %s,
                            %s, %s, %s,
                            %s, %s, %s,
                            %s, %s, %s, %s
                        )
                        ON CONFLICT (table_config_id, column_name) DO UPDATE SET
                            target_data_type = EXCLUDED.target_data_type,
                            is_primary_key = EXCLUDED.is_primary_key,
                            is_nullable = EXCLUDED.is_nullable,
                            is_incremental_col = EXCLUDED.is_incremental_col,
                            is_partition_key = EXCLUDED.is_partition_key,
                            is_active = EXCLUDED.is_active,
                            include = EXCLUDED.include,
                            source_cast_expr = EXCLUDED.source_cast_expr,
                            column_order = EXCLUDED.column_order,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            str(uuid.uuid4()), table_config_id, col.column_name, col.target_data_type,
                            col.is_primary_key, col.is_nullable, col.is_incremental_col,
                            col.is_partition_key, col.is_active, col.include,
                            col.source_cast_expr, col.column_order, now, now,
                        ),
                    )
                updated_columns += 1

            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_column_config
                    SET is_active = FALSE,
                        include = FALSE,
                        updated_at = %s
                    WHERE table_config_id = %s::uuid
                      AND NOT (column_name = ANY(%s))
                    """,
                    (now, table_config_id, list(desired_column_names) or [""]),
                )

        for row in active_target_rows:
            key = (row["source_schema"], row["source_table"], _normalize_batch_load_type(row["load_type"]) or "")
            if key not in desired_keys:
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE batch_table_config
                        SET active = FALSE, updated_at = %s
                        WHERE table_config_id = %s::uuid
                        """,
                        (now, row["table_config_id"]),
                    )
                deactivated_tables += 1

        for affected_job_id in list(dict.fromkeys(affected_job_ids)):
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE batch_job
                    SET table_count = (
                        SELECT COUNT(*)
                        FROM batch_table_config
                        WHERE job_id = %s::uuid AND active = TRUE
                    ),
                    updated_at = %s
                    WHERE job_id = %s::uuid
                    """,
                    (affected_job_id, now, affected_job_id),
                )

        for affected_job_id in list(dict.fromkeys(affected_job_ids)):
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT COUNT(*), derived_dag_id_prefix
                    FROM batch_table_config tc
                    JOIN batch_job bj ON bj.job_id = %s::uuid
                    WHERE tc.job_id = %s::uuid AND tc.active = TRUE
                    GROUP BY bj.derived_dag_id_prefix
                    """,
                    (affected_job_id, affected_job_id),
                )
                row = cur.fetchone()

            remaining = row[0] if row else 0
            if remaining == 0:
                with db_conn.cursor() as cur:
                    cur.execute(
                        "UPDATE batch_job SET active = FALSE, updated_at = %s WHERE job_id = %s::uuid",
                        (now, affected_job_id),
                    )
                    cur.execute(
                        """
                        UPDATE pipelines
                        SET state = 'archived', updated_at = %s
                        WHERE pipeline_id = %s::uuid
                        """,
                        (now, affected_job_id),
                    )
                archived_job_ids.append(affected_job_id)

        db_conn.commit()

        for archived_job_id in archived_job_ids:
            with db_conn.cursor() as cur:
                cur.execute(
                    "SELECT derived_dag_id_prefix FROM batch_job WHERE job_id = %s::uuid",
                    (archived_job_id,),
                )
                prefix_row = cur.fetchone()
            if prefix_row and prefix_row[0]:
                _pause_airflow_dags_for_job(prefix_row[0])

        regen_job_ids = [jid for jid in dict.fromkeys(affected_job_ids) if jid not in archived_job_ids]
        dags_regenerated, dags_deployed = _regenerate_batch_dags_for_jobs(
            regen_job_ids,
            req.composer_dags_bucket,
            req.gcp_project_id,
        )

        return BatchJobTablesSyncResponse(
            job_id=job_id,
            added_tables=added_tables,
            moved_tables=moved_tables,
            updated_tables=updated_tables,
            deactivated_tables=deactivated_tables,
            updated_columns=updated_columns,
            archived_job_ids=archived_job_ids,
            dags_regenerated=dags_regenerated,
            dags_deployed=dags_deployed,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _derive_batch_job_pipeline_name(
    source_grouping_name: str,
    load_type: str | None,
    schedule: str | None,
) -> str:
    load_label = (load_type or "mixed").lower()
    schedule_label = (
        re.sub(r"[^a-zA-Z0-9]+", "_", schedule or "no_schedule").strip("_").lower()[:32]
        or "no_schedule"
    )
    return f"{source_grouping_name}-{load_label}-{schedule_label}"


def _derive_batch_job_dag_prefix(source_grouping_name: str, job_id: str) -> str:
    source_slug = (
        re.sub(r"[^a-zA-Z0-9]+", "_", source_grouping_name).strip("_").lower()[:48]
        or "connector"
    )
    return f"batch_{source_slug}_{job_id.replace('-', '')[:8]}"


def _batch_source_grouping_name(
    connector_type: str,
    connection_name: str,
    source_database: str | None,
) -> str:
    normalized_type = (connector_type or "").strip().lower()
    parts = [normalized_type or "connector", connection_name]
    if normalized_type == "rdbms":
        database = (source_database or "").strip()
        if not database:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"RDBMS connector '{connection_name}' JDBC URL must identify "
                    "a source database before DAGs can be created"
                ),
            )
        parts.append(database)
    return ":".join(parts)


def _resolve_batch_connection_id(
    db_conn,
    *,
    env_id: str,
    connection_name: str,
) -> str:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT connection_id::text, is_validated
            FROM batch_connection
            WHERE env_id = %s::uuid
              AND name = %s
              AND status = 'active'
            LIMIT 1
            """,
            (env_id, connection_name),
        )
        row = cur.fetchone()

    if row is None:
        raise HTTPException(
            status_code=404,
            detail=f"Batch connection '{connection_name}' not found in environment '{env_id}'",
        )
    if not row[1]:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Batch connection '{connection_name}' is not validated. "
                "Validate the connection before creating batch jobs."
            ),
        )
    return row[0]


def _ensure_batch_connection_validated(
    db_conn,
    *,
    connection_id: str,
) -> None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT name, is_validated
            FROM batch_connection_runtime
            WHERE connection_id = %s::uuid
              AND status = 'active'
            """,
            (connection_id,),
        )
        row = cur.fetchone()

    if row is None:
        raise HTTPException(status_code=404, detail=f"Batch connection '{connection_id}' not found")
    if not row[1]:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Batch connection '{row[0]}' is not validated. "
                "Validate the connection before creating batch jobs."
            ),
        )


def _resolve_environment_gcp_project_id(db_conn, *, env_id: str) -> str:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT gcp_project_id
            FROM environments
            WHERE env_id = %s::uuid
            LIMIT 1
            """,
            (env_id,),
        )
        row = cur.fetchone()
    return str(row[0] or "").strip() if row else ""


def _resolve_batch_platform_value(
    *,
    env_id: str,
    field_name: str,
    explicit_value: Any,
) -> str:
    if explicit_value is not None:
        return str(explicit_value).strip()

    for config_key in _BATCH_PLATFORM_CONFIG_KEYS.get(field_name, ()):
        value = _resolve_control_plane_runtime_config_value(key=config_key, env_id=env_id)
        if value:
            return value
        value = _get_platform_config_value(config_key)
        if value:
            return value

    default_value = _BATCH_PLATFORM_DEFAULTS.get(field_name)
    if default_value is None:
        return ""
    return str(default_value).strip()


def _resolve_batch_platform_int(
    *,
    env_id: str,
    field_name: str,
    explicit_value: int | None,
) -> int:
    if explicit_value is not None:
        return explicit_value

    value = _resolve_batch_platform_value(
        env_id=env_id,
        field_name=field_name,
        explicit_value=None,
    )
    if not value:
        default_value = _BATCH_PLATFORM_DEFAULTS.get(field_name)
        if isinstance(default_value, int):
            return default_value
        raise HTTPException(status_code=422, detail=f"Missing batch setting '{field_name}'")
    try:
        return int(value)
    except ValueError as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Invalid integer platform config for '{field_name}': {value}",
        ) from exc


def _resolve_batch_platform_float(
    *,
    env_id: str,
    field_name: str,
    explicit_value: float | None,
) -> float:
    if explicit_value is not None:
        return explicit_value

    value = _resolve_batch_platform_value(
        env_id=env_id,
        field_name=field_name,
        explicit_value=None,
    )
    if not value:
        default_value = _BATCH_PLATFORM_DEFAULTS.get(field_name)
        if isinstance(default_value, (int, float)):
            return float(default_value)
        raise HTTPException(status_code=422, detail=f"Missing batch setting '{field_name}'")
    try:
        return float(value)
    except ValueError as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Invalid float platform config for '{field_name}': {value}",
        ) from exc


def _resolve_batch_dag_size_settings(req: DagGenerateRequest | None = None) -> dict[str, int | float]:
    fields_set = getattr(req, "model_fields_set", set()) if req is not None else set()
    explicit_history_window = (
        req.size_history_window
        if req is not None and "size_history_window" in fields_set
        else None
    )
    explicit_safety_factor = (
        req.size_downgrade_safety_factor
        if req is not None and "size_downgrade_safety_factor" in fields_set
        else None
    )
    history_window = _resolve_batch_platform_int(
        env_id="",
        field_name="size_history_window",
        explicit_value=explicit_history_window,
    )
    safety_factor = _resolve_batch_platform_float(
        env_id="",
        field_name="size_downgrade_safety_factor",
        explicit_value=explicit_safety_factor,
    )
    if history_window < 1:
        raise HTTPException(status_code=422, detail="batch_size_history_window must be >= 1")
    if safety_factor <= 0 or safety_factor > 1:
        raise HTTPException(
            status_code=422,
            detail="batch_size_downgrade_safety_factor must be > 0 and <= 1",
        )
    return {
        "size_history_window": history_window,
        "size_downgrade_safety_factor": safety_factor,
    }


def _resolve_batch_job_runtime_settings(
    *,
    db_conn,
    env_id: str,
    destination_region: str,
    explicit_service_account: str | None,
    explicit_temp_bucket: str | None,
    explicit_dataflow_template_gcs_path: str | None,
    explicit_subnetwork: str | None,
    explicit_machine_type: str | None,
    explicit_num_workers: int | None,
    explicit_max_workers: int | None,
    explicit_small_table_threshold_bytes: int | None,
    explicit_gcp_project_id: str | None,
    explicit_composer_dags_bucket: str | None,
) -> dict[str, Any]:
    service_account = _resolve_batch_platform_value(
        env_id=env_id,
        field_name="service_account",
        explicit_value=explicit_service_account,
    )
    if not service_account:
        raise HTTPException(
            status_code=422,
            detail="Missing batch service account. Configure 'batch_service_account_email' in platform config or pass it explicitly.",
        )

    dataflow_region = (destination_region or "").strip()
    if not dataflow_region:
        raise HTTPException(
            status_code=422,
            detail="The selected batch destination must define target_region",
        )
    temp_bucket = _resolve_batch_platform_value(
        env_id=env_id,
        field_name="temp_bucket",
        explicit_value=explicit_temp_bucket,
    )
    dataflow_template_gcs_path = _resolve_batch_platform_value(
        env_id=env_id,
        field_name="dataflow_template_gcs_path",
        explicit_value=explicit_dataflow_template_gcs_path,
    )
    subnetwork = _resolve_batch_platform_value(
        env_id=env_id,
        field_name="subnetwork",
        explicit_value=explicit_subnetwork,
    ) or None
    machine_type = _resolve_batch_platform_value(
        env_id=env_id,
        field_name="machine_type",
        explicit_value=explicit_machine_type,
    ) or str(_BATCH_PLATFORM_DEFAULTS["machine_type"])
    num_workers = _resolve_batch_platform_int(
        env_id=env_id,
        field_name="num_workers",
        explicit_value=explicit_num_workers,
    )
    max_workers = _resolve_batch_platform_int(
        env_id=env_id,
        field_name="max_workers",
        explicit_value=explicit_max_workers,
    )
    small_table_threshold_bytes = _resolve_batch_platform_int(
        env_id=env_id,
        field_name="small_table_threshold_bytes",
        explicit_value=explicit_small_table_threshold_bytes,
    )
    if not temp_bucket:
        raise HTTPException(
            status_code=422,
            detail="Missing batch temp bucket. Configure 'batch_temp_bucket' or 'dataflow_staging_bucket' in platform config or pass it explicitly.",
        )
    if not dataflow_template_gcs_path:
        raise HTTPException(
            status_code=422,
            detail="Missing batch Dataflow template path. Configure 'batch_dataflow_template_gcs_path' in platform config or pass it explicitly.",
        )

    gcp_project_id = (
        (explicit_gcp_project_id or "").strip()
        or _resolve_environment_gcp_project_id(db_conn, env_id=env_id)
        or _resolve_gcp_project_id()
        or _get_platform_config_value("target_project")
        or _get_platform_config_value("bq_project")
    )
    composer_dags_bucket = (
        (explicit_composer_dags_bucket or "").strip()
        or _resolve_control_plane_runtime_config_value(key="composer_dags_bucket", env_id=env_id)
        or _get_platform_config_value("composer_dags_bucket")
        or os.getenv("COMPOSER_DAGS_BUCKET", "").strip()
    )

    return {
        "service_account": service_account,
        "dataflow_region": dataflow_region,
        "temp_bucket": temp_bucket,
        "dataflow_template_gcs_path": dataflow_template_gcs_path,
        "subnetwork": subnetwork,
        "machine_type": machine_type,
        "num_workers": num_workers,
        "max_workers": max_workers,
        "small_table_threshold_bytes": small_table_threshold_bytes,
        "gcp_project_id": gcp_project_id,
        "composer_dags_bucket": composer_dags_bucket,
    }


def _fetch_batch_job_response(db_conn, job_id: str) -> BatchJobResponse:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT bj.job_id::text,
                   bj.env_id::text,
                   bj.connection_name,
                   bj.load_type,
                   bj.schedule,
                   p.state,
                   bj.active,
                   bj.derived_dag_id_prefix,
                   p.created_at
            FROM   batch_job bj
            JOIN   pipelines p ON p.pipeline_id = bj.job_id
            WHERE  bj.job_id = %s::uuid
            """,
            (job_id,),
        )
        row = cur.fetchone()

    if row is None:
        raise HTTPException(status_code=404, detail=f"Batch job '{job_id}' not found")

    return BatchJobResponse(
        job_id=row[0],
        env_id=row[1],
        connection_name=row[2],
        load_type=row[3],
        schedule=row[4],
        state=row[5],
        active=row[6],
        derived_dag_id_prefix=row[7],
        created_at=row[8],
        created=False,
    )


def _fetch_batch_job_response_by_pipeline_name(
    db_conn,
    *,
    env_id: str,
    pipeline_name: str,
) -> BatchJobResponse | None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT bj.job_id::text
            FROM   pipelines p
            JOIN   batch_job bj ON bj.job_id = p.pipeline_id
            WHERE  p.env_id = %s::uuid
              AND  p.name = %s
              AND  p.pipeline_type = 'batch'
            LIMIT 1
            """,
            (env_id, pipeline_name),
        )
        row = cur.fetchone()

    if row is None:
        return None

    response = _fetch_batch_job_response(db_conn, row[0])
    response.created = False
    return response


def _update_existing_batch_job_runtime(
    db_conn,
    *,
    job_id: str,
    temp_bucket: str | None,
    subnetwork: str | None,
    machine_type: str | None,
    num_workers: int | None,
    max_workers: int | None,
    dataflow_template_gcs_path: str | None,
    small_table_threshold_bytes: int | None,
    auto_downgrade_enabled: bool | None,
) -> None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE batch_job
            SET temp_bucket = COALESCE(%s, temp_bucket),
                subnetwork = COALESCE(%s, subnetwork),
                machine_type = COALESCE(%s, machine_type),
                num_workers = COALESCE(%s, num_workers),
                max_workers = COALESCE(%s, max_workers),
                dataflow_template_gcs_path = COALESCE(%s, dataflow_template_gcs_path),
                small_table_threshold_bytes = COALESCE(%s, small_table_threshold_bytes),
                auto_downgrade_enabled = COALESCE(%s, auto_downgrade_enabled),
                updated_at = NOW()
            WHERE job_id = %s::uuid
            """,
            (
                temp_bucket,
                subnetwork,
                machine_type,
                num_workers,
                max_workers,
                dataflow_template_gcs_path,
                small_table_threshold_bytes,
                auto_downgrade_enabled,
                job_id,
            ),
        )


def _ensure_batch_job_exists(
    db_conn,
    *,
    env_id: str,
    connection_name: str,
    connector_type: str,
    source_database: str | None,
    load_type: str | None,
    schedule: str | None,
    service_account: str,
    dataflow_region: str,
    temp_bucket: str | None,
    dataflow_template_gcs_path: str | None,
    subnetwork: str | None,
    machine_type: str | None,
    num_workers: int | None,
    max_workers: int | None,
    small_table_threshold_bytes: int | None,
    auto_downgrade_enabled: bool | None,
    created_by: str,
) -> BatchJobResponse:
    job_id = generate_batch_job_id(
        env_id,
        connection_name,
        connector_type,
        source_database,
        load_type,
        schedule,
        service_account,
        dataflow_region,
    )
    source_grouping_name = _batch_source_grouping_name(
        connector_type,
        connection_name,
        source_database,
    )
    dag_id_prefix = _derive_batch_job_dag_prefix(source_grouping_name, job_id)
    pipeline_name = _derive_batch_job_pipeline_name(
        source_grouping_name,
        load_type,
        schedule,
    )

    existing = None
    try:
        existing = _fetch_batch_job_response(db_conn, job_id)
    except HTTPException as exc:
        if exc.status_code != 404:
            raise

    if existing is not None:
        _update_existing_batch_job_runtime(
            db_conn,
            job_id=existing.job_id,
            temp_bucket=temp_bucket,
            subnetwork=subnetwork,
            machine_type=machine_type,
            num_workers=num_workers,
            max_workers=max_workers,
            dataflow_template_gcs_path=dataflow_template_gcs_path,
            small_table_threshold_bytes=small_table_threshold_bytes,
            auto_downgrade_enabled=auto_downgrade_enabled,
        )
        existing.created = False
        return existing

    existing_by_name = _fetch_batch_job_response_by_pipeline_name(
        db_conn,
        env_id=env_id,
        pipeline_name=pipeline_name,
    )
    if existing_by_name is not None:
        _update_existing_batch_job_runtime(
            db_conn,
            job_id=existing_by_name.job_id,
            temp_bucket=temp_bucket,
            subnetwork=subnetwork,
            machine_type=machine_type,
            num_workers=num_workers,
            max_workers=max_workers,
            dataflow_template_gcs_path=dataflow_template_gcs_path,
            small_table_threshold_bytes=small_table_threshold_bytes,
            auto_downgrade_enabled=auto_downgrade_enabled,
        )
        existing_by_name.created = False
        return existing_by_name

    if not temp_bucket or not dataflow_template_gcs_path:
        raise HTTPException(
            status_code=422,
            detail=(
                "temp_bucket and dataflow_template_gcs_path are required when "
                "creating a new batch job grouping"
            ),
        )

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipelines (
                pipeline_id, env_id, name, pipeline_type,
                state, created_at, updated_at, created_by
            ) VALUES (
                %s::uuid, %s::uuid, %s, 'batch',
                'draft', %s, %s, %s
            )
            ON CONFLICT (pipeline_id) DO NOTHING
            """,
            (job_id, env_id, pipeline_name, now, now, created_by),
        )
        cur.execute(
            """
            INSERT INTO batch_job (
                job_id,
                env_id,
                connection_name,
                load_type,
                schedule,
                service_account,
                dataflow_region,
                temp_bucket,
                subnetwork,
                machine_type,
                num_workers,
                max_workers,
                dataflow_template_gcs_path,
                derived_dag_id_prefix,
                small_table_threshold_bytes,
                auto_downgrade_enabled,
                active,
                created_at,
                updated_at,
                created_by
            ) VALUES (
                %s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, TRUE, %s, %s, %s
            )
            ON CONFLICT (job_id) DO NOTHING
            """,
            (
                job_id,
                env_id,
                connection_name,
                load_type,
                schedule,
                service_account,
                dataflow_region,
                temp_bucket,
                subnetwork,
                machine_type,
                num_workers,
                max_workers,
                dataflow_template_gcs_path,
                dag_id_prefix,
                small_table_threshold_bytes,
                True if auto_downgrade_enabled is None else auto_downgrade_enabled,
                now,
                now,
                created_by,
            ),
        )

    response = _fetch_batch_job_response(db_conn, job_id)
    response.created = True
    return response


def _refresh_batch_job_rollup(
    db_conn,
    *,
    job_id: str,
    now: datetime,
) -> tuple[int, bool, str | None]:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*)::int
            FROM batch_table_config
            WHERE job_id = %s::uuid
              AND active = TRUE
            """,
            (job_id,),
        )
        table_count = cur.fetchone()[0]

        active = table_count > 0
        cur.execute(
            """
            UPDATE batch_job
            SET table_count = %s,
                active = %s,
                updated_at = NOW()
            WHERE job_id = %s::uuid
            RETURNING derived_dag_id_prefix
            """,
            (table_count, active, job_id),
        )
        prefix_row = cur.fetchone()
        cur.execute(
            """
            UPDATE pipelines
            SET state = %s,
                updated_at = %s
            WHERE pipeline_id = %s::uuid
            """,
            ("active" if active else "archived", now, job_id),
        )

    return table_count, active, prefix_row[0] if prefix_row else None


def _upsert_batch_jobs_session(
    req: BatchJobsUpsertRequest,
    *,
    current_user: dict,
) -> BatchJobsUpsertResponse:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    created_by = current_user.get("email") or "api"
    connection_cache: dict[tuple[str, str], str] = {}
    env_runtime_settings_cache: dict[str, dict[str, Any]] = {}
    job_results: dict[str, BatchJobSyncResult] = {}
    assignments: list[BatchJobTableAssignmentResult] = []
    affected_job_ids: set[str] = set()
    archived_prefixes: dict[str, str] = {}
    created_jobs = 0
    reused_jobs = 0
    added_tables = 0
    moved_tables = 0
    updated_tables = 0
    deactivated_tables = 0
    seen_selected_keys: set[tuple[str, str, str, str]] = set()
    seen_session_job_ids: set[str] = set()
    regen_gcp_project_id: str | None = (req.gcp_project_id or "").strip() or None

    db_conn = None
    try:
        db_conn = get_db_connection()
        source_connection = req.source_connection or {}
        source_connector_id = str(source_connection.get("batch_connector_id") or "").strip()
        destination_id = str(source_connection.get("destination_id") or "").strip()
        if not source_connector_id or not destination_id:
            raise HTTPException(
                status_code=422,
                detail="source_connection.batch_connector_id and destination_id are required",
            )

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT c.env_id::text, c.name, c.batch_connector_type,
                       r.jdbc_url, c.validation_status, c.status,
                       d.env_id::text, d.status, d.target_region
                FROM batch_connectors c
                LEFT JOIN batch_rdbms_connector r
                  ON r.batch_connector_id = c.batch_connector_id
                JOIN batch_destination d ON d.destination_id = %s::uuid
                WHERE c.batch_connector_id = %s::uuid
                """,
                (destination_id, source_connector_id),
            )
            source_row = cur.fetchone()
        if not source_row:
            raise HTTPException(status_code=404, detail="Batch connector or destination not found")
        (
            connector_env_id,
            connector_name,
            connector_type,
            connector_jdbc_url,
            validation_status,
            connector_status,
            destination_env_id,
            destination_status,
            destination_region,
        ) = source_row
        if connector_env_id != destination_env_id:
            raise HTTPException(status_code=422, detail="Connector and destination must share an environment")
        if connector_status != "active" or destination_status != "active":
            raise HTTPException(status_code=422, detail="Connector and destination must be active")
        if validation_status != "valid":
            raise HTTPException(status_code=422, detail=f"Batch connector '{connector_name}' is not validated")
        source_database = None
        if connector_type == "rdbms":
            try:
                source_database = parse_jdbc_url(connector_jdbc_url or "")["database"]
            except (TypeError, ValueError) as exc:
                raise HTTPException(
                    status_code=422,
                    detail=f"RDBMS connector '{connector_name}' has an invalid JDBC URL: {exc}",
                ) from exc
        _batch_source_grouping_name(connector_type, connector_name, source_database)

        for table in req.tables:
            if table.env_id != connector_env_id:
                raise HTTPException(status_code=422, detail="Table environment must match the selected connector")
            connection_name = connector_name
            connection_id = ""

            normalized_load_type = _normalize_batch_load_type(table.load_type)
            normalized_schedule = _normalize_batch_schedule(table.schedule)
            runtime_cache_key = (
                f"{table.env_id}|{destination_region}|{table.service_account or ''}|"
                f"{table.temp_bucket or ''}|{table.dataflow_template_gcs_path or ''}|"
                f"{table.subnetwork or ''}|{table.machine_type or ''}|{table.num_workers or ''}|"
                f"{table.max_workers or ''}|{table.small_table_threshold_bytes or ''}|"
                f"{table.auto_downgrade_enabled if table.auto_downgrade_enabled is not None else req.auto_downgrade_enabled}"
            )
            runtime_settings = env_runtime_settings_cache.get(runtime_cache_key)
            if runtime_settings is None:
                runtime_settings = _resolve_batch_job_runtime_settings(
                    db_conn=db_conn,
                    env_id=table.env_id,
                    destination_region=destination_region,
                    explicit_service_account=table.service_account or req.service_account,
                    explicit_temp_bucket=table.temp_bucket or req.temp_bucket,
                    explicit_dataflow_template_gcs_path=(
                        table.dataflow_template_gcs_path or req.dataflow_template_gcs_path
                    ),
                    explicit_subnetwork=(
                        table.subnetwork if table.subnetwork is not None else req.subnetwork
                    ),
                    explicit_machine_type=table.machine_type or req.machine_type,
                    explicit_num_workers=(
                        table.num_workers if table.num_workers is not None else req.num_workers
                    ),
                    explicit_max_workers=(
                        table.max_workers if table.max_workers is not None else req.max_workers
                    ),
                    explicit_small_table_threshold_bytes=(
                        table.small_table_threshold_bytes
                        if table.small_table_threshold_bytes is not None
                        else req.small_table_threshold_bytes
                    ),
                    explicit_gcp_project_id=req.gcp_project_id,
                    explicit_composer_dags_bucket=req.composer_dags_bucket,
                )
                env_runtime_settings_cache[runtime_cache_key] = runtime_settings

            service_account = runtime_settings["service_account"]
            dataflow_region = runtime_settings["dataflow_region"]
            temp_bucket = runtime_settings["temp_bucket"]
            dataflow_template_gcs_path = runtime_settings["dataflow_template_gcs_path"]
            subnetwork = runtime_settings["subnetwork"]
            machine_type = runtime_settings["machine_type"]
            num_workers = runtime_settings["num_workers"]
            max_workers = runtime_settings["max_workers"]
            small_table_threshold_bytes = runtime_settings["small_table_threshold_bytes"]
            auto_downgrade_enabled = (
                table.auto_downgrade_enabled
                if table.auto_downgrade_enabled is not None
                else (req.auto_downgrade_enabled if req.auto_downgrade_enabled is not None else True)
            )
            if not regen_gcp_project_id:
                regen_gcp_project_id = runtime_settings.get("gcp_project_id") or None

            table_key = (
                source_connector_id,
                table.source_schema,
                table.source_table,
                normalized_load_type or "",
            )
            if table.selected and table_key in seen_selected_keys:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "Duplicate active table/load_type in request: "
                        f"{table.source_schema}.{table.source_table} ({normalized_load_type or 'UNKNOWN'}) "
                        f"for connection '{connection_name}'"
                    ),
                )
            if table.selected:
                seen_selected_keys.add(table_key)

            job_id = generate_batch_job_id(
                table.env_id,
                connection_name,
                connector_type,
                source_database,
                normalized_load_type,
                normalized_schedule,
                service_account,
                dataflow_region,
            )

            if table.selected:
                job_response = _ensure_batch_job_exists(
                    db_conn,
                    env_id=table.env_id,
                    connection_name=connection_name,
                    connector_type=connector_type,
                    source_database=source_database,
                    load_type=normalized_load_type,
                    schedule=normalized_schedule,
                    service_account=service_account,
                    dataflow_region=dataflow_region,
                    temp_bucket=temp_bucket,
                    dataflow_template_gcs_path=dataflow_template_gcs_path,
                    subnetwork=subnetwork,
                    machine_type=machine_type,
                    num_workers=num_workers,
                    max_workers=max_workers,
                    small_table_threshold_bytes=small_table_threshold_bytes,
                    auto_downgrade_enabled=auto_downgrade_enabled,
                    created_by=created_by,
                )
                job_id = job_response.job_id
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO batch_connection (
                            connection_id, pipeline_id, batch_connector_id, destination_id,
                            mapping_config, status, created_at, updated_at, created_by
                        ) VALUES (
                            %s::uuid, %s::uuid, %s::uuid, %s::uuid,
                            %s::jsonb, 'active', %s, %s, %s
                        )
                        ON CONFLICT (pipeline_id) DO UPDATE
                        SET batch_connector_id = EXCLUDED.batch_connector_id,
                            destination_id = EXCLUDED.destination_id,
                            mapping_config = EXCLUDED.mapping_config,
                            status = 'active',
                            updated_at = EXCLUDED.updated_at
                        RETURNING connection_id::text
                        """,
                        (
                            str(uuid.uuid4()), job_id, source_connector_id, destination_id,
                            json.dumps(source_connection.get("mapping_config") or {}),
                            now, now, created_by,
                        ),
                    )
                    connection_id = cur.fetchone()[0]
                if job_response.created:
                    if job_id not in seen_session_job_ids:
                        created_jobs += 1
                        _audit(
                            db_conn,
                            env_id=table.env_id,
                            entity_type="batch_jobs",
                            entity_id=job_id,
                            action="create",
                            diff={"connection_name": connection_name},
                            user=created_by,
                        )
                elif job_id not in seen_session_job_ids:
                    reused_jobs += 1
                seen_session_job_ids.add(job_id)

                target_table_config_id: str | None = None
                action = "updated"
                affected_job_ids.add(job_id)

                with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                    cur.execute(
                        """
                        SELECT table_config_id::text, job_id::text, active
                        FROM batch_table_config
                        WHERE connection_id = %s::uuid
                          AND source_schema = %s
                          AND source_table = %s
                          AND load_type = %s
                        ORDER BY (job_id = %s::uuid) DESC, active DESC, updated_at DESC
                        """,
                        (
                            connection_id,
                            table.source_schema,
                            table.source_table,
                            normalized_load_type,
                            job_id,
                        ),
                    )
                    candidates = cur.fetchall()

                target_row = next((r for r in candidates if r["job_id"] == job_id), None)
                active_other = next((r for r in candidates if r["active"] and r["job_id"] != job_id), None)
                reusable_other = next((r for r in candidates if r["job_id"] != job_id), None)

                if target_row:
                    target_table_config_id = target_row["table_config_id"]
                    if active_other and active_other["table_config_id"] != target_table_config_id:
                        with db_conn.cursor() as cur:
                            cur.execute(
                                """
                                UPDATE batch_table_config
                                SET active = FALSE, updated_at = %s
                                WHERE table_config_id = %s::uuid
                                """,
                                (now, active_other["table_config_id"]),
                            )
                        moved_tables += 1
                        affected_job_ids.add(active_other["job_id"])

                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE batch_table_config
                            SET job_id = %s::uuid,
                                connection_id = %s::uuid,
                                source_query_override = %s,
                                source_config = %s::jsonb,
                                target_project = %s,
                                target_dataset = %s,
                                target_table = %s,
                                target_staging_dataset = %s,
                                target_staging_table = %s,
                                load_type = %s,
                                schedule = %s,
                                scd_type = %s,
                                merge_key = %s,
                                incremental_column = %s,
                                incremental_bq_aggr = %s,
                                incremental_default = %s,
                                scd2_effective_from_col = %s,
                                scd2_effective_to_col = %s,
                                scd2_is_current_col = %s,
                                scd2_is_active_col = %s,
                                filter_condition = %s,
                                num_workers_override = %s,
                                machine_type_override = %s,
                                expected_data_size = COALESCE(%s, expected_data_size),
                                active = TRUE,
                                updated_at = %s
                            WHERE table_config_id = %s::uuid
                            """,
                            (
                                job_id,
                                connection_id,
                                table.source_query_override,
                                json.dumps(table.source_config),
                                table.target_project,
                                table.target_dataset,
                                table.target_table,
                                table.target_staging_dataset,
                                table.target_staging_table,
                                normalized_load_type,
                                normalized_schedule,
                                table.scd_type,
                                table.merge_key,
                                table.incremental_column,
                                table.incremental_bq_aggr,
                                table.incremental_default,
                                table.scd2_effective_from_col,
                                table.scd2_effective_to_col,
                                table.scd2_is_current_col,
                                table.scd2_is_active_col,
                                table.filter_condition,
                                table.num_workers_override,
                                table.machine_type_override,
                                table.expected_data_size,
                                now,
                                target_table_config_id,
                            ),
                        )
                    updated_tables += 1

                elif active_other or reusable_other:
                    source_row = active_other or reusable_other
                    if source_row is None:
                        raise RuntimeError("Expected an existing batch table config row to reuse or move")
                    target_table_config_id = source_row["table_config_id"]
                    affected_job_ids.add(source_row["job_id"])
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE batch_table_config
                            SET job_id = %s::uuid,
                                connection_id = %s::uuid,
                                source_query_override = %s,
                                source_config = %s::jsonb,
                                target_project = %s,
                                target_dataset = %s,
                                target_table = %s,
                                target_staging_dataset = %s,
                                target_staging_table = %s,
                                load_type = %s,
                                schedule = %s,
                                scd_type = %s,
                                merge_key = %s,
                                incremental_column = %s,
                                incremental_bq_aggr = %s,
                                incremental_default = %s,
                                scd2_effective_from_col = %s,
                                scd2_effective_to_col = %s,
                                scd2_is_current_col = %s,
                                scd2_is_active_col = %s,
                                filter_condition = %s,
                                num_workers_override = %s,
                                machine_type_override = %s,
                                expected_data_size = COALESCE(%s, expected_data_size),
                                active = TRUE,
                                updated_at = %s
                            WHERE table_config_id = %s::uuid
                            """,
                            (
                                job_id,
                                connection_id,
                                table.source_query_override,
                                json.dumps(table.source_config),
                                table.target_project,
                                table.target_dataset,
                                table.target_table,
                                table.target_staging_dataset,
                                table.target_staging_table,
                                normalized_load_type,
                                normalized_schedule,
                                table.scd_type,
                                table.merge_key,
                                table.incremental_column,
                                table.incremental_bq_aggr,
                                table.incremental_default,
                                table.scd2_effective_from_col,
                                table.scd2_effective_to_col,
                                table.scd2_is_current_col,
                                table.scd2_is_active_col,
                                table.filter_condition,
                                table.num_workers_override,
                                table.machine_type_override,
                                table.expected_data_size,
                                now,
                                target_table_config_id,
                            ),
                        )
                    moved_tables += 1
                    action = "moved"

                else:
                    target_table_config_id = str(uuid.uuid4())
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO batch_table_config (
                                table_config_id, job_id, connection_id,
                                source_schema, source_table, source_query_override, source_config,
                                target_project, target_dataset, target_table,
                                target_staging_dataset, target_staging_table,
                                load_type, schedule, scd_type, merge_key,
                                incremental_column, incremental_bq_aggr, incremental_default,
                                scd2_effective_from_col, scd2_effective_to_col,
                                scd2_is_current_col, scd2_is_active_col,
                                filter_condition, num_workers_override, machine_type_override,
                                expected_data_size, active, created_at, updated_at, created_by
                            ) VALUES (
                                %s::uuid, %s::uuid, %s::uuid,
                                %s, %s, %s, %s::jsonb,
                                %s, %s, %s,
                                %s, %s,
                                %s, %s, %s, %s,
                                %s, %s, %s,
                                %s, %s,
                                %s, %s,
                                %s, %s, %s,
                                COALESCE(%s, 'large'), TRUE, %s, %s, %s
                            )
                            ON CONFLICT DO NOTHING
                            """,
                            (
                                target_table_config_id,
                                job_id,
                                connection_id,
                                table.source_schema,
                                table.source_table,
                                table.source_query_override,
                                json.dumps(table.source_config),
                                table.target_project,
                                table.target_dataset,
                                table.target_table,
                                table.target_staging_dataset,
                                table.target_staging_table,
                                normalized_load_type,
                                normalized_schedule,
                                table.scd_type,
                                table.merge_key,
                                table.incremental_column,
                                table.incremental_bq_aggr,
                                table.incremental_default,
                                table.scd2_effective_from_col,
                                table.scd2_effective_to_col,
                                table.scd2_is_current_col,
                                table.scd2_is_active_col,
                                table.filter_condition,
                                table.num_workers_override,
                                table.machine_type_override,
                                table.expected_data_size,
                                now,
                                now,
                                created_by,
                            ),
                        )
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            SELECT table_config_id::text
                            FROM batch_table_config
                            WHERE job_id = %s::uuid
                              AND connection_id = %s::uuid
                              AND source_schema = %s
                              AND source_table = %s
                              AND load_type = %s
                            ORDER BY updated_at DESC, created_at DESC
                            LIMIT 1
                            """,
                            (
                                job_id,
                                connection_id,
                                table.source_schema,
                                table.source_table,
                                normalized_load_type,
                            ),
                        )
                        target_table_config_id = cur.fetchone()[0]
                    added_tables += 1
                    action = "created"

                assignments.append(
                    BatchJobTableAssignmentResult(
                        env_id=table.env_id,
                        connection_name=connection_name,
                        connection_id=connection_id,
                        job_id=job_id,
                        table_config_id=target_table_config_id,
                        source_schema=table.source_schema,
                        source_table=table.source_table,
                        load_type=normalized_load_type or "",
                        schedule=normalized_schedule,
                        selected=True,
                        action=action,
                    )
                )
            else:
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT connection_id::text
                        FROM batch_connection
                        WHERE pipeline_id = %s::uuid
                          AND batch_connector_id = %s::uuid
                        """,
                        (job_id, source_connector_id),
                    )
                    binding_row = cur.fetchone()
                if not binding_row:
                    continue
                connection_id = binding_row[0]
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT table_config_id::text
                        FROM batch_table_config
                        WHERE job_id = %s::uuid
                          AND connection_id = %s::uuid
                          AND source_schema = %s
                          AND source_table = %s
                          AND load_type = %s
                          AND active = TRUE
                        ORDER BY updated_at DESC
                        LIMIT 1
                        """,
                        (
                            job_id,
                            connection_id,
                            table.source_schema,
                            table.source_table,
                            normalized_load_type,
                        ),
                    )
                    row = cur.fetchone()
                if row:
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE batch_table_config
                            SET active = FALSE,
                                updated_at = %s
                            WHERE table_config_id = %s::uuid
                            """,
                            (now, row[0]),
                        )
                    deactivated_tables += 1
                    affected_job_ids.add(job_id)
                    assignments.append(
                        BatchJobTableAssignmentResult(
                            env_id=table.env_id,
                            connection_name=connection_name,
                            connection_id=connection_id,
                            job_id=job_id,
                            table_config_id=row[0],
                            source_schema=table.source_schema,
                            source_table=table.source_table,
                            load_type=normalized_load_type or "",
                            schedule=normalized_schedule,
                            selected=False,
                            action="deactivated",
                        )
                    )
                else:
                    assignments.append(
                        BatchJobTableAssignmentResult(
                            env_id=table.env_id,
                            connection_name=connection_name,
                            connection_id=connection_id,
                            job_id=job_id,
                            table_config_id=None,
                            source_schema=table.source_schema,
                            source_table=table.source_table,
                            load_type=normalized_load_type or "",
                            schedule=normalized_schedule,
                            selected=False,
                            action="noop",
                        )
                    )

        archived_job_ids: list[str] = []
        for affected_job_id in sorted(affected_job_ids):
            table_count, active, dag_prefix = _refresh_batch_job_rollup(
                db_conn,
                job_id=affected_job_id,
                now=now,
            )
            job_response = _fetch_batch_job_response(db_conn, affected_job_id)
            job_results[affected_job_id] = BatchJobSyncResult(
                **job_response.model_dump(),
                table_count=table_count,
                estimated_chunks=max(1, -(-table_count // 50)) if table_count else 0,
            )
            if not active:
                archived_job_ids.append(affected_job_id)
                if dag_prefix:
                    archived_prefixes[affected_job_id] = dag_prefix

        db_conn.commit()

        for archived_job_id, dag_prefix in archived_prefixes.items():
            _pause_airflow_dags_for_job(dag_prefix)

        regen_job_ids = [job_id for job_id in sorted(affected_job_ids) if job_id not in archived_job_ids]
        dags_regenerated, dags_deployed = _regenerate_batch_dags_for_jobs(
            regen_job_ids,
            req.composer_dags_bucket,
            regen_gcp_project_id,
        )

        return BatchJobsUpsertResponse(
            jobs=[job_results[job_id] for job_id in sorted(job_results)],
            table_assignments=assignments,
            created_jobs=created_jobs,
            reused_jobs=reused_jobs,
            added_tables=added_tables,
            moved_tables=moved_tables,
            updated_tables=updated_tables,
            deactivated_tables=deactivated_tables,
            archived_job_ids=archived_job_ids,
            dags_regenerated=dags_regenerated,
            dags_deployed=dags_deployed,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/jobs", response_model=BatchJobsUpsertResponse)
def create_batch_job(
    req: BatchJobsUpsertRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchJobsUpsertResponse:
    return _upsert_batch_jobs_session(req, current_user=current_user)


# Parse a CREATE TABLE DDL statement and return column definitions in the same format as the RDS discovery endpoint.
@app.post("/api/v1/batch/columns/parse-ddl")
def parse_ddl(
    req: ParseDDLRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    # ---------------------------------------------------------------------------
    # Type maps — sourced directly from batch_type_map seed rows in tables.txt
    # Key: uppercase source type → BQ type
    # Also stores the cast_expr hint where applicable
    # ---------------------------------------------------------------------------
    TYPE_MAP: dict[str, dict[str, tuple[str, str | None]]] = {
        "mysql": {
            "VARCHAR":    ("STRING",  None),
            "CHAR":       ("STRING",  None),
            "TEXT":       ("STRING",  None),
            "MEDIUMTEXT": ("STRING",  None),
            "LONGTEXT":   ("STRING",  None),
            "TINYINT":    ("INT64",   None),
            "SMALLINT":   ("INT64",   None),
            "INT":        ("INT64",   None),
            "MEDIUMINT":  ("INT64",   None),
            "BIGINT":     ("INT64",   None),
            "DECIMAL":    ("NUMERIC", None),
            "NUMERIC":    ("NUMERIC", None),
            "FLOAT":      ("FLOAT64", None),
            "DOUBLE":     ("FLOAT64", None),
            "BOOLEAN":    ("BOOL",    None),
            "BOOL":       ("BOOL",    None),
            "JSON":       ("STRING",  None),
            "BLOB":       ("BYTES",   None),
            # Date/time targets stay typed in BQ; staging/source extract uses string casts.
            "DATE":      ("DATE", "DATE_FORMAT(%s,'%%Y-%%m-%%d')"),
            "DATETIME":  ("DATETIME", "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"),
            "TIMESTAMP": ("TIMESTAMP", "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')"),
        },
        "postgres": {
            "VARCHAR":           ("STRING",  None),
            "CHARACTER VARYING": ("STRING",  None),
            "CHAR":              ("STRING",  None),
            "TEXT":              ("STRING",  None),
            "SMALLINT":          ("INT64",   None),
            "INTEGER":           ("INT64",   None),
            "BIGINT":            ("INT64",   None),
            "NUMERIC":           ("NUMERIC", None),
            "DECIMAL":           ("NUMERIC", None),
            "REAL":              ("FLOAT64", None),
            "DOUBLE PRECISION":  ("FLOAT64", None),
            "BOOLEAN":           ("BOOL",    None),
            "JSON":              ("STRING",  None),
            "JSONB":             ("STRING",  None),
            "BYTEA":             ("BYTES",   None),
            "UUID":              ("STRING",  None),
            # Date/time targets stay typed in BQ; staging/source extract uses string casts.
            "DATE":        ("DATE", "TO_CHAR(%s,'YYYY-MM-DD')"),
            "TIMESTAMP":   ("DATETIME", "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')"),
            "TIMESTAMP WITHOUT TIME ZONE": ("DATETIME", "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')"),
            "TIMESTAMPTZ": ("TIMESTAMP", "TO_CHAR(%s AT TIME ZONE 'UTC','YYYY-MM-DD HH24:MI:SS')"),
        },
        "mssql": {
            "VARCHAR":          ("STRING",  None),
            "NVARCHAR":         ("STRING",  None),
            "CHAR":             ("STRING",  None),
            "NCHAR":            ("STRING",  None),
            "TEXT":             ("STRING",  None),
            "NTEXT":            ("STRING",  None),
            "TINYINT":          ("INT64",   None),
            "SMALLINT":         ("INT64",   None),
            "INT":              ("INT64",   None),
            "BIGINT":           ("INT64",   None),
            "DECIMAL":          ("NUMERIC", None),
            "NUMERIC":          ("NUMERIC", None),
            "FLOAT":            ("FLOAT64", None),
            "REAL":             ("FLOAT64", None),
            "BIT":              ("BOOL",    None),
            "VARBINARY":        ("BYTES",   None),
            "UNIQUEIDENTIFIER": ("STRING",  None),
            # Date/time targets stay typed in BQ; staging/source extract uses string casts.
            "DATE":            ("DATE", "CONVERT(varchar,%s,23)"),
            "DATETIME":        ("DATETIME", "CONVERT(varchar,%s,120)"),
            "DATETIME2":       ("DATETIME", "CONVERT(varchar,%s,120)"),
            "SMALLDATETIME":   ("DATETIME", "CONVERT(varchar,%s,120)"),
            "DATETIMEOFFSET":  ("TIMESTAMP", "CONVERT(varchar,%s,127)"),
        },
    }
 
    db_type_key = req.db_type.lower()
    # accept "postgresql" as alias for "postgres"
    if db_type_key == "postgresql":
        db_type_key = "postgres"
    type_lookup = TYPE_MAP.get(db_type_key)
    if type_lookup is None:
        raise HTTPException(
            status_code=422,
            detail=f"Unsupported db_type '{req.db_type}'. Must be mysql, postgres, or mssql.",
        )
 
    try:
        ddl = req.ddl.strip()
 
        # Extract column definition block from CREATE TABLE (...) DDL
        inner_match = re.search(r"\((.+)\)\s*;?\s*$", ddl, re.DOTALL | re.IGNORECASE)
        if not inner_match:
            raise HTTPException(
                status_code=422,
                detail="Could not parse column block from DDL. "
                       "Expected: CREATE TABLE name (col1 TYPE, col2 TYPE, ...)",
            )
        inner = inner_match.group(1).strip()
 
        columns: list[dict[str, Any]] = []
        order = 1
 
        # Split on commas — but only top-level commas (not inside parentheses)
        depth = 0
        current: list[str] = []
        col_defs: list[str] = []
        for char in inner:
            if char == "(":
                depth += 1
                current.append(char)
            elif char == ")":
                depth -= 1
                current.append(char)
            elif char == "," and depth == 0:
                col_defs.append("".join(current).strip())
                current = []
            else:
                current.append(char)
        if current:
            col_defs.append("".join(current).strip())
 
        for col_def in col_defs:
            col_def = col_def.strip()
            if not col_def:
                continue
 
            upper = col_def.upper()
 
            # Skip table-level constraints
            if upper.startswith((
                "PRIMARY KEY", "UNIQUE", "INDEX", "KEY ",
                "CONSTRAINT", "CHECK", "FOREIGN KEY",
            )):
                continue
 
            # Split into tokens
            tokens = col_def.split()
            if len(tokens) < 2:
                continue
 
            # Column name — strip quoting characters
            col_name = tokens[0].strip('`"[]')
 
            # Raw type — strip type arguments like VARCHAR(255) → VARCHAR,
            # while preserving known multi-word source types.
            type_part = " ".join(tokens[1:]).upper()
            type_part = re.split(
                r"\s+(?:NOT\s+NULL|NULL|PRIMARY\s+KEY|DEFAULT|UNIQUE|CHECK|REFERENCES|COLLATE)\b",
                type_part,
                maxsplit=1,
            )[0].strip()
            raw_type = re.sub(r"\(.*?\)", "", type_part).strip()
            if raw_type not in type_lookup:
                raw_type = raw_type.split()[0]
 
            # Determine primary key from inline declaration
            is_pk = "PRIMARY KEY" in upper
 
            # Determine nullability
            is_nullable = "NOT NULL" not in upper
 
            # BQ type lookup
            bq_type, cast_expr = type_lookup.get(raw_type, ("STRING", None))
 
            columns.append({
                "column_name": col_name,
                "source_type": raw_type,
                "target_data_type": bq_type,
                "is_primary_key": is_pk,
                "is_nullable": is_nullable,
                "source_cast_expr": cast_expr,
                "column_order": order,
            })
            order += 1
 
        if not columns:
            raise HTTPException(
                status_code=422,
                detail="No column definitions could be parsed from the DDL",
            )
 
        logger.info(
            "parse_ddl db_type=%s columns_parsed=%d by %s",
            req.db_type,
            len(columns),
            current_user.get("email"),
        )
        return {"columns": columns}
 
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=422,
            detail=f"DDL parse error: {exc}",
        ) from exc

# ---------------------------------------------------------------------------
# Edit a batch pipeline job — update metadata, migrate tables on reschedule,
# archive empty jobs, and regenerate/deploy affected DAGs automatically.
# ---------------------------------------------------------------------------

_TABLE_CONFIG_COMPARE_FIELDS = (
    "scd_type", "merge_key", "incremental_column", "incremental_bq_aggr",
    "incremental_default", "filter_condition", "expected_data_size",
    "num_workers_override", "machine_type_override", "load_type",
    "target_project", "target_dataset", "target_table", "target_staging_dataset", "target_staging_table",
)


def _pause_airflow_dags_for_job(dag_id_prefix: str) -> None:
    """Best-effort: pause all Airflow DAGs whose dag_id starts with dag_id_prefix."""
    try:
        airflow_url = _resolve_batch_composer_airflow_url()
        if not airflow_url:
            return
        headers = _airflow_headers(airflow_url)
        resp = requests.get(
            f"{airflow_url}/api/v1/dags",
            headers=headers,
            params={"dag_id_pattern": dag_id_prefix, "limit": 50},
            timeout=20,
        )
        if resp.status_code != 200:
            return
        for dag in resp.json().get("dags", []):
            if dag.get("dag_id", "").startswith(dag_id_prefix):
                try:
                    requests.patch(
                        f"{airflow_url}/api/v1/dags/{dag['dag_id']}",
                        headers=headers,
                        json={"is_paused": True},
                        timeout=20,
                    )
                except Exception:
                    pass
    except Exception:
        pass  # Airflow not reachable — skip silently


def _set_airflow_dags_paused(
    dag_ids: list[str],
    paused: bool,
    *,
    attempts: int = 1,
    retry_delay_seconds: float = 5.0,
) -> None:
    """Best-effort: set Airflow pause state for exact DAG ids.

    Composer may take a few scheduler cycles to parse a freshly uploaded DAG.
    For unpause operations after deploy, callers can retry so the PATCH lands
    after Airflow has registered the DAG.
    """
    if not dag_ids:
        return
    try:
        airflow_url = _resolve_batch_composer_airflow_url()
        if not airflow_url:
            return
        headers = _airflow_headers(airflow_url)
        pending = list(dict.fromkeys(dag_ids))
        for attempt in range(max(1, attempts)):
            still_pending: list[str] = []
            for dag_id in pending:
                try:
                    resp = requests.patch(
                        f"{airflow_url}/api/v1/dags/{dag_id}",
                        headers=headers,
                        json={"is_paused": paused},
                        timeout=20,
                    )
                    if resp.status_code in (200, 204):
                        continue
                    if resp.status_code in (404, 409, 429, 500, 502, 503, 504):
                        still_pending.append(dag_id)
                        continue
                    logger.warning(
                        "Airflow pause patch failed dag_id=%s paused=%s status=%s body=%s",
                        dag_id,
                        paused,
                        resp.status_code,
                        resp.text[:500],
                    )
                except Exception:
                    still_pending.append(dag_id)
            if not still_pending:
                return
            pending = still_pending
            if attempt < max(1, attempts) - 1:
                time.sleep(retry_delay_seconds)
        logger.warning(
            "Airflow pause patch incomplete paused=%s remaining_dag_ids=%s",
            paused,
            pending,
        )
    except Exception:
        pass  # Airflow not reachable or auth unavailable; generated DAG flag still applies on first parse.


def _unpause_airflow_dags_after_deploy(dag_ids: list[str]) -> None:
    """Best-effort: keep generated/deployed DAGs active in Composer."""
    _set_airflow_dags_paused(
        dag_ids,
        paused=False,
        attempts=12,
        retry_delay_seconds=5.0,
    )

def _regenerate_batch_dags_for_jobs(
    affected_job_ids: list[str],
    composer_dags_bucket: str | None,
    gcp_project_id: str | None,
) -> tuple[list[str], bool]:
    dags_regenerated: list[str] = []
    dags_deployed = False

    unique_affected = list(dict.fromkeys(affected_job_ids))
    for affected_jid in unique_affected:
        try:
            pg_conn_str = _get_control_plane_pg_conn_str()

            composer_bucket = (
                composer_dags_bucket
                or _resolve_batch_composer_bucket(affected_jid)
            )
            gcp_project = gcp_project_id or _resolve_gcp_project_id()
            size_settings = _resolve_batch_dag_size_settings()

            inp = GenerateDagsInput(
                job_id_filter=affected_jid,
                gcp_project_id=gcp_project,
                composer_dags_bucket=composer_bucket,
                deploy=bool(composer_bucket),
                **size_settings,
            )
            result = generate_dags(inp, pg_conn_str)
            dags_regenerated.extend(result.dag_ids)
            if result.deployed:
                dags_deployed = True
                _unpause_airflow_dags_after_deploy(result.dag_ids)

        except Exception as exc:
            logger.warning("DAG regeneration failed for job %s: %s", affected_jid, exc)

    return dags_regenerated, dags_deployed


def _resolve_batch_job_id_from_dag_id(dag_id: str | None) -> str | None:
    dag_ref = (dag_id or "").strip()
    if not dag_ref:
        return None

    dag_prefix = re.sub(r"_\d{3}$", "", dag_ref)
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id::text
                FROM batch_job
                WHERE active = TRUE
                  AND (
                    derived_dag_id_prefix = %s
                    OR derived_dag_id_prefix = %s
                    OR job_id::text = %s
                  )
                ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST
                LIMIT 2
                """,
                (dag_ref, dag_prefix, dag_ref),
            )
            rows = cur.fetchall()
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

    if not rows:
        raise HTTPException(status_code=404, detail=f"No active batch job found for dag_id '{dag_ref}'")
    if len(rows) > 1:
        raise HTTPException(status_code=409, detail=f"dag_id '{dag_ref}' matches multiple active batch jobs")
    return str(rows[0][0])


@app.patch("/api/v1/batch/jobs/{job_id}", response_model=BatchJobUpdateResponse)
def edit_batch_job(
    job_id: str,
    req: BatchJobUpdateRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchJobUpdateResponse:
    """Edit a batch pipeline job.

    Handles three classes of change in one call:
      1. Non-grouping-key job fields (machine_type, num_workers, etc.) — direct UPDATE.
      2. Grouping-key changes (new_schedule / new_load_type / …) — creates or finds
         the target job, migrates all active tables, and archives the source job when
         it becomes empty.  Conflict detection is automatic:
           - Table already in target with same config → deactivate source row (no-op move).
           - Table already in target with different config → update target row config.
           - Table not yet in target → move the row (UPDATE job_id).
      3. Table-level config updates (table_updates list) — applied after any migration.

    After all DB changes are committed, regenerates DAGs for every affected active job
    and deploys to Cloud Composer when COMPOSER_DAGS_BUCKET is set (or overridden in
    the request).  Archived-job DAGs are paused in Airflow as a best-effort step.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        # ── 1. Load current job ───────────────────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT bj.job_id::text, bj.env_id::text, bj.load_type, bj.schedule,
                       bj.service_account, bj.dataflow_region,
                       bj.machine_type, bj.num_workers, bj.max_workers,
                       bj.small_table_threshold_bytes, bj.auto_downgrade_enabled,
                       bj.derived_dag_id_prefix,
                       bj.active, p.state, p.name
                FROM   batch_job bj
                JOIN   pipelines p ON p.pipeline_id = bj.job_id
                WHERE  bj.job_id = %s::uuid
                """,
                (job_id,),
            )
            row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Batch job not found")

        (_, env_id, load_type, schedule, service_account, dataflow_region,
         cur_machine, cur_workers, cur_max_workers, cur_threshold,
         cur_auto_downgrade_enabled, dag_id_prefix, active, state, name) = row

        if req.new_service_account is not None:
            raise HTTPException(
                status_code=422,
                detail="new_service_account is not supported; service accounts are immutable from the UI",
            )

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        updated_fields: list[str] = []
        migrated_job_id: str | None = None
        tables_migrated = 0
        tables_skipped_no_change = 0
        tables_config_updated = 0
        archived_job_ids: list[str] = []
        affected_job_ids: list[str] = [job_id]

        # ── 2. Direct job-level field updates ────────────────────────────────
        job_field_updates: dict[str, Any] = {}
        if req.machine_type is not None:
            job_field_updates["machine_type"] = req.machine_type
        if req.num_workers is not None:
            job_field_updates["num_workers"] = req.num_workers
        if req.max_workers is not None:
            job_field_updates["max_workers"] = req.max_workers
        if req.small_table_threshold_bytes is not None:
            job_field_updates["small_table_threshold_bytes"] = req.small_table_threshold_bytes
        if req.auto_downgrade_enabled is not None:
            job_field_updates["auto_downgrade_enabled"] = req.auto_downgrade_enabled

        if job_field_updates:
            set_clause = ", ".join(f"{k} = %s" for k in job_field_updates)
            with db_conn.cursor() as cur:
                cur.execute(
                    f"UPDATE batch_job SET {set_clause}, updated_at = %s WHERE job_id = %s::uuid",
                    list(job_field_updates.values()) + [now, job_id],
                )
            updated_fields.extend(job_field_updates.keys())

        # ── 3. Job-level default schedule / infrastructure update ─────────────
        # load_type is now per-table; schedule is a job-level default only.
        # Changing new_schedule or new_dataflow_region is a direct UPDATE —
        # no table migration needed since grouping is per-table.
        infra_updates: dict[str, Any] = {}
        if req.new_schedule is not None:
            infra_updates["schedule"] = req.new_schedule
        if req.new_dataflow_region is not None:
            infra_updates["dataflow_region"] = req.new_dataflow_region

        if infra_updates:
            set_clause = ", ".join(f"{k} = %s" for k in infra_updates)
            with db_conn.cursor() as cur:
                cur.execute(
                    f"UPDATE batch_job SET {set_clause}, updated_at = %s WHERE job_id = %s::uuid",
                    list(infra_updates.values()) + [now, job_id],
                )
            updated_fields.extend(infra_updates.keys())

        # ── 4. Table-level config updates ─────────────────────────────────────
        if req.table_updates:
            for tu in req.table_updates:
                tbl_fields: dict[str, Any] = {}
                if tu.scd_type is not None:
                    tbl_fields["scd_type"] = tu.scd_type
                if tu.merge_key is not None:
                    tbl_fields["merge_key"] = tu.merge_key
                if tu.incremental_column is not None:
                    tbl_fields["incremental_column"] = tu.incremental_column
                if tu.incremental_bq_aggr is not None:
                    tbl_fields["incremental_bq_aggr"] = tu.incremental_bq_aggr
                if tu.incremental_default is not None:
                    tbl_fields["incremental_default"] = tu.incremental_default
                if tu.filter_condition is not None:
                    tbl_fields["filter_condition"] = tu.filter_condition
                if tu.expected_data_size is not None:
                    tbl_fields["expected_data_size"] = tu.expected_data_size
                if tu.num_workers_override is not None:
                    tbl_fields["num_workers_override"] = tu.num_workers_override
                if tu.machine_type_override is not None:
                    tbl_fields["machine_type_override"] = tu.machine_type_override
                if tu.load_type is not None:
                    tbl_fields["load_type"] = tu.load_type
                if tu.schedule is not None:
                    tbl_fields["schedule"] = tu.schedule
                if tu.target_project is not None:
                    tbl_fields["target_project"] = tu.target_project
                if tu.target_dataset is not None:
                    tbl_fields["target_dataset"] = tu.target_dataset
                if tu.target_table is not None:
                    tbl_fields["target_table"] = tu.target_table
                if tu.target_staging_dataset is not None:
                    tbl_fields["target_staging_dataset"] = tu.target_staging_dataset
                if tu.target_staging_table is not None:
                    tbl_fields["target_staging_table"] = tu.target_staging_table

                if tbl_fields:
                    tbl_fields["updated_at"] = now
                    set_clause = ", ".join(f"{k} = %s" for k in tbl_fields)
                    with db_conn.cursor() as cur:
                        cur.execute(
                            f"UPDATE batch_table_config SET {set_clause}"
                            f" WHERE table_config_id = %s::uuid AND active = TRUE",
                            list(tbl_fields.values()) + [tu.table_config_id],
                        )
                    tables_config_updated += 1

        db_conn.commit()

        # ── 5. Pause Airflow DAGs for archived jobs (best-effort) ─────────────
        for archived_jid in archived_job_ids:
            with db_conn.cursor() as cur:
                cur.execute(
                    "SELECT derived_dag_id_prefix FROM batch_job WHERE job_id = %s::uuid",
                    (archived_jid,),
                )
                prefix_row = cur.fetchone()
            if prefix_row and prefix_row[0]:
                _pause_airflow_dags_for_job(prefix_row[0])

        # ── 6. Regenerate and deploy DAGs for affected active jobs ────────────
        dags_regenerated: list[str] = []
        dags_deployed = False

        unique_affected = list(dict.fromkeys(affected_job_ids))
        for affected_jid in unique_affected:
            try:
                pg_conn_str = _get_control_plane_pg_conn_str()

                composer_bucket = (
                    req.composer_dags_bucket
                    or _resolve_batch_composer_bucket(affected_jid)
                )
                gcp_project = req.gcp_project_id or _resolve_gcp_project_id()
                size_settings = _resolve_batch_dag_size_settings()

                inp = GenerateDagsInput(
                    job_id_filter=affected_jid,
                    gcp_project_id=gcp_project,
                    composer_dags_bucket=composer_bucket,
                    deploy=bool(composer_bucket),
                    **size_settings,
                )
                result = generate_dags(inp, pg_conn_str)
                dags_regenerated.extend(result.dag_ids)
                if result.deployed:
                    dags_deployed = True

            except Exception as exc:
                logger.warning(
                    "DAG regeneration failed for job %s: %s", affected_jid, exc
                )

        return BatchJobUpdateResponse(
            job_id=job_id,
            updated_fields=updated_fields,
            migrated_job_id=migrated_job_id,
            tables_migrated=tables_migrated,
            tables_skipped_no_change=tables_skipped_no_change,
            tables_config_updated=tables_config_updated,
            archived_job_ids=archived_job_ids,
            dags_regenerated=dags_regenerated,
            dags_deployed=dags_deployed,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Batch — patch a single table config
# ---------------------------------------------------------------------------

@app.patch("/api/v1/batch/table-configs/{table_config_id}", response_model=BatchTableConfigPatchResponse)
def patch_batch_table_config(
    table_config_id: str,
    req: BatchTableConfigPatchRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchTableConfigPatchResponse:
    """Patch individual fields on a single ``batch_table_config`` row.

    Only the fields that are explicitly set (non-None) are written; all other
    fields are left untouched.  After the DB update the DAG for the owning job
    is regenerated and optionally deployed to Cloud Composer.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        # ── fetch owning job_id ───────────────────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id::text FROM batch_table_config
                WHERE table_config_id = %s::uuid AND active = TRUE
                """,
                (table_config_id,),
            )
            row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Table config not found or inactive")
        job_id = row[0]

        # ── build UPDATE ──────────────────────────────────────────────────────
        _PATCHABLE_TABLE_FIELDS = [
            "scd_type", "merge_key", "incremental_column", "incremental_bq_aggr",
            "incremental_default", "filter_condition", "source_query_override",
            "expected_data_size", "num_workers_override", "machine_type_override",
            "load_type", "schedule", "target_project", "target_dataset", "target_table",
            "target_staging_dataset", "target_staging_table",
        ]
        updates: dict[str, Any] = {
            f: getattr(req, f)
            for f in _PATCHABLE_TABLE_FIELDS
            if getattr(req, f) is not None
        }
        if "load_type" in updates:
            updates["load_type"] = _normalize_batch_load_type(updates["load_type"])
        if "schedule" in updates:
            updates["schedule"] = _normalize_batch_schedule(updates["schedule"])
        if not updates:
            raise HTTPException(status_code=422, detail="No updatable fields provided")

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        updates["updated_at"] = now
        set_clause = ", ".join(f"{k} = %s" for k in updates)
        with db_conn.cursor() as cur:
            cur.execute(
                f"UPDATE batch_table_config SET {set_clause}"
                f" WHERE table_config_id = %s::uuid AND active = TRUE",
                list(updates.values()) + [table_config_id],
            )

        db_conn.commit()
        _env_id = _get_pipeline_env_id(db_conn, job_id)
        _audit(db_conn, env_id=_env_id, entity_type="batch_table_configs",
               entity_id=table_config_id, action="update",
               diff={"updated_fields": [f for f in _PATCHABLE_TABLE_FIELDS if f in updates]},
               user=current_user.get("email", ""))

        # ── regenerate DAG for the owning job ─────────────────────────────────
        dags_regenerated: list[str] = []
        dags_deployed = False
        try:
            pg_conn_str = _get_control_plane_pg_conn_str()
            composer_bucket = (
                req.composer_dags_bucket
                or _resolve_batch_composer_bucket(job_id)
            )
            gcp_project = req.gcp_project_id or _resolve_gcp_project_id()
            size_settings = _resolve_batch_dag_size_settings()
            inp = GenerateDagsInput(
                job_id_filter=job_id,
                gcp_project_id=gcp_project,
                composer_dags_bucket=composer_bucket,
                deploy=bool(composer_bucket),
                **size_settings,
            )
            result = generate_dags(inp, pg_conn_str)
            dags_regenerated.extend(result.dag_ids)
            if result.deployed:
                dags_deployed = True
        except Exception as exc:
            logger.warning("DAG regeneration failed for job %s: %s", job_id, exc)

        updated_fields = [f for f in _PATCHABLE_TABLE_FIELDS if f in updates]
        return BatchTableConfigPatchResponse(
            table_config_id=table_config_id,
            job_id=job_id,
            updated_fields=updated_fields,
            dags_regenerated=dags_regenerated,
            dags_deployed=dags_deployed,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Batch — refresh column configs for a table
# ---------------------------------------------------------------------------

@app.patch("/api/v1/batch/column-configs/{table_config_id}", response_model=BatchColumnConfigsRefreshResponse)
def refresh_batch_column_configs(
    table_config_id: str,
    req: BatchColumnConfigsRefreshRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchColumnConfigsRefreshResponse:
    """Replace the full column list for a ``batch_table_config``.

    Each column in the request is upserted (INSERT … ON CONFLICT DO UPDATE).
    Any previously-active columns whose names are absent from this request are
    deactivated (``is_active = FALSE, include = FALSE``).  The DAG for the
    owning job is then regenerated.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        # ── fetch owning job_id and validate table config exists ──────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id::text FROM batch_table_config
                WHERE table_config_id = %s::uuid AND active = TRUE
                """,
                (table_config_id,),
            )
            row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Table config not found or inactive")
        job_id = row[0]

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        desired_column_names = {col.column_name for col in req.columns}
        upserted = 0

        # ── upsert each column ────────────────────────────────────────────────
        for col in req.columns:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_column_config (
                        column_config_id, table_config_id, column_name, target_data_type,
                        is_primary_key, is_nullable, is_incremental_col,
                        is_partition_key, is_active, include,
                        source_cast_expr, column_order, created_at, updated_at
                    ) VALUES (
                        %s::uuid, %s::uuid, %s, %s,
                        %s, %s, %s,
                        %s, %s, %s,
                        %s, %s, %s, %s
                    )
                    ON CONFLICT (table_config_id, column_name) DO UPDATE SET
                        target_data_type       = EXCLUDED.target_data_type,
                        is_primary_key     = EXCLUDED.is_primary_key,
                        is_nullable        = EXCLUDED.is_nullable,
                        is_incremental_col = EXCLUDED.is_incremental_col,
                        is_partition_key   = EXCLUDED.is_partition_key,
                        is_active          = EXCLUDED.is_active,
                        include            = EXCLUDED.include,
                        source_cast_expr   = EXCLUDED.source_cast_expr,
                        column_order       = EXCLUDED.column_order,
                        updated_at         = EXCLUDED.updated_at
                    """,
                    (
                        str(uuid.uuid4()), table_config_id, col.column_name, col.target_data_type,
                        col.is_primary_key, col.is_nullable, col.is_incremental_col,
                        col.is_partition_key, col.is_active, col.include,
                        col.source_cast_expr, col.column_order, now, now,
                    ),
                )
            upserted += 1

        # ── deactivate columns absent from the new list ───────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_column_config
                SET is_active = FALSE, include = FALSE, updated_at = %s
                WHERE table_config_id = %s::uuid
                  AND is_active = TRUE
                  AND NOT (column_name = ANY(%s))
                """,
                (now, table_config_id, list(desired_column_names) or [""]),
            )
            deactivated = cur.rowcount

        db_conn.commit()

        # ── regenerate DAG ────────────────────────────────────────────────────
        dags_regenerated: list[str] = []
        dags_deployed = False
        try:
            pg_conn_str = _get_control_plane_pg_conn_str()
            composer_bucket = (
                req.composer_dags_bucket
                or _resolve_batch_composer_bucket(job_id)
            )
            gcp_project = req.gcp_project_id or _resolve_gcp_project_id()
            size_settings = _resolve_batch_dag_size_settings()
            inp = GenerateDagsInput(
                job_id_filter=job_id,
                gcp_project_id=gcp_project,
                composer_dags_bucket=composer_bucket,
                deploy=bool(composer_bucket),
                **size_settings,
            )
            result = generate_dags(inp, pg_conn_str)
            dags_regenerated.extend(result.dag_ids)
            if result.deployed:
                dags_deployed = True
        except Exception as exc:
            logger.warning("DAG regeneration failed for job %s: %s", job_id, exc)

        return BatchColumnConfigsRefreshResponse(
            table_config_id=table_config_id,
            job_id=job_id,
            upserted_columns=upserted,
            deactivated_columns=deactivated,
            dags_regenerated=dags_regenerated,
            dags_deployed=dags_deployed,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Batch — Refresh schema (diff source columns vs stored batch_column_config)
# ---------------------------------------------------------------------------

@app.post(
    "/api/v1/batch/table-configs/{table_config_id}/refresh-schema",
    response_model=SchemaRefreshResponse,
    status_code=200,
)
def refresh_batch_table_schema(
    table_config_id: str,
    current_user: dict = Depends(get_current_user),
) -> SchemaRefreshResponse:
    """Discover a live source schema and apply the shared evolution policy."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        # 1. Fetch table config + connection details
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    btc.connection_id::text,
                    btc.source_schema,
                    btc.source_table,
                    btc.job_id::text,
                    bc.pipeline_id::text,
                    bc.batch_connector_type,
                    bc.mapping_config,
                    bc.db_type,
                    bc.jdbc_url,
                    bc.username,
                    bc.secret_ref
                FROM batch_table_config btc
                JOIN batch_connection_runtime bc ON bc.connection_id = btc.connection_id
                WHERE btc.table_config_id = %s::uuid AND btc.active = TRUE
                LIMIT 1
                """,
                (table_config_id,),
            )
            row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Table config '{table_config_id}' not found")

        (
            connection_id,
            source_schema,
            source_table,
            job_id,
            pipeline_id,
            connector_type,
            mapping_config,
            db_type,
            jdbc_url,
            _,
            _,
        ) = row
        if connector_type != "rdbms":
            raise HTTPException(
                status_code=400,
                detail=(
                    "This table refresh endpoint currently performs live JDBC discovery. "
                    "Workspace refreshes must use their connector discovery endpoint, "
                    "which applies the same shared decision service."
                ),
            )
        policy_mode = resolve_schema_evolution_mode(
            connector_type,
            (mapping_config or {}).get("schema_evolution_mode"),
        )
        runtime_cfg = _resolve_saved_batch_connection_runtime(db_conn, connection_id=connection_id)
        live_columns: list[ColumnEntry] = _discover_source_table_columns(
            db_type=db_type,
            jdbc_url=jdbc_url,
            username=runtime_cfg["username"],
            password=runtime_cfg["password"],
            connection_mode=runtime_cfg["connection_mode"],
            jump_host_cfg=runtime_cfg["jump_host_cfg"],
            source_schema=source_schema, source_table=source_table,
        )
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_config_id::text, column_name, target_data_type, column_order,
                       NOT is_nullable, is_primary_key, is_incremental_col, is_partition_key
                FROM batch_column_config
                WHERE table_config_id = %s AND COALESCE(is_active, TRUE) = TRUE
                ORDER BY column_order
                """,
                (table_config_id,),
            )
            stored_rows = cur.fetchall()
        source_id = f"{source_schema or ''}.{source_table}"
        actions = build_decision_matrix(
            connector_type=connector_type,
            mode=policy_mode,
            discovered_objects=[
                SourceObject(
                    source_id=source_id,
                    name=source_table,
                    source_schema=source_schema,
                    columns=tuple(
                        SourceColumn(
                            name=column.column_name,
                            data_type=column.bq_type,
                            nullable=True,
                        )
                        for column in live_columns
                    ),
                )
            ],
            configured_objects=[
                ConfiguredObject(
                    config_id=table_config_id,
                    source_id=source_id,
                    name=source_table,
                    columns=tuple(
                        ConfiguredColumn(
                            name=stored[1],
                            data_type=stored[2],
                            required=stored[4],
                            key=stored[5],
                            incremental=stored[6],
                            partition=stored[7],
                        )
                        for stored in stored_rows
                    ),
                )
            ],
        )

        added: list[dict] = []
        removed: list[str] = []
        type_changed: list[dict] = []
        max_order = max((stored[3] for stored in stored_rows), default=0)
        for action in actions:
            if action.change_type == "column_added":
                applied = action.action == "add_included_column"
                if applied:
                    max_order += 1
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO batch_column_config
                                (column_config_id, table_config_id, column_name, target_data_type,
                                 include, is_primary_key, is_nullable, column_order, is_active,
                                 created_at, updated_at)
                            VALUES (gen_random_uuid(), %s, %s, %s, TRUE, FALSE, TRUE, %s,
                                    TRUE, %s, %s)
                            """,
                            (
                                table_config_id,
                                action.column_name,
                                action.new_type,
                                max_order,
                                now,
                                now,
                            ),
                        )
                added.append(
                    {
                        "column_name": action.column_name,
                        "bq_type": action.new_type,
                        "action": action.action,
                    }
                )
            elif action.change_type == "column_removed":
                removed.append(action.column_name or "")
            elif action.change_type == "type_changed":
                type_changed.append(
                    {
                        "column_name": action.column_name,
                        "old_bq_type": action.old_type,
                        "new_bq_type": action.new_type,
                        "action": action.action,
                    }
                )

            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO batch_source_change_audit
                        (pipeline_id, table_config_id, connector_type, source_object_id,
                         source_object_name, column_name, change_type, policy_mode, action,
                         severity, old_value, new_value, details, applied_at)
                    VALUES
                        (%s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s,
                         %s::jsonb, %s::jsonb, %s::jsonb,
                         CASE WHEN %s IN ('add_included_column', 'create_full_load_config')
                              THEN NOW() ELSE NULL END)
                    """,
                    (
                        pipeline_id,
                        table_config_id,
                        connector_type,
                        action.source_id,
                        action.object_name,
                        action.column_name,
                        action.change_type,
                        policy_mode.value,
                        action.action,
                        action.severity,
                        json.dumps({"data_type": action.old_type}) if action.old_type else None,
                        json.dumps({"data_type": action.new_type}) if action.new_type else None,
                        json.dumps(dict(action.details)),
                        action.action,
                    ),
                )
            if action.column_name:
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO batch_schema_change_log
                            (change_id, table_config_id, column_name, change_type,
                             old_bq_type, new_bq_type, detected_at)
                        VALUES (gen_random_uuid(), %s, %s, %s, %s, %s, %s)
                        """,
                        (
                            table_config_id,
                            action.column_name,
                            action.change_type.replace("column_", ""),
                            action.old_type,
                            action.new_type,
                            now,
                        ),
                    )

        db_conn.commit()

        logger.info(
            "refresh_batch_table_schema table_config_id=%s added=%d removed=%d type_changed=%d by=%s",
            table_config_id, len(added), len(removed), len(type_changed),
            current_user.get("email"),
        )
        return SchemaRefreshResponse(
            table_config_id=table_config_id,
            added=added,
            removed=removed,
            type_changed=type_changed,
            unchanged_count=max(0, len(live_columns) - len(added) - len(type_changed)),
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Batch — DAG generation
# ---------------------------------------------------------------------------

@app.post("/api/v1/batch/dags/generate", response_model=DagGenerateResponse)
def generate_batch_dags(
    req: DagGenerateRequest,
    current_user: dict = Depends(get_current_user),
) -> DagGenerateResponse:
    """Generate Airflow DAG files from the control-plane batch pipeline configuration.

    Reads active batch_job / batch_table_config rows from the control-plane DB,
    renders .py DAG files, and optionally uploads them to Cloud Composer.
    """
    job_id = req.job_id or _resolve_batch_job_id_from_dag_id(req.dag_id)
    try:
        # Only resolve Composer bucket metadata when deployment is requested.
        composer_bucket = (req.composer_dags_bucket or "").strip().rstrip("/")
        if req.deploy and not composer_bucket:
            composer_bucket = _resolve_batch_composer_bucket(job_id)
        if req.deploy and not composer_bucket:
            raise HTTPException(
                status_code=422,
                detail="composer_dags_bucket is required when deploy=true",
            )
        gcp_project_id = _resolve_batch_dag_gcp_project_id(
            job_id=job_id,
            explicit_project_id=req.gcp_project_id,
        )
        if req.deploy and not gcp_project_id:
            raise HTTPException(
                status_code=422,
                detail="gcp_project_id is required when deploy=true and could not be resolved from job environment metadata",
            )

        # Resolve the control-plane PostgreSQL DSN from the backend's env vars —
        # the same variables used by the connection pool.
        if not _has_db_connection_config() and not req.dry_run:
            raise HTTPException(
                status_code=503,
                detail="Control-plane DB credentials (DB_HOST/DB_NAME/DB_USER/DB_PASSWORD) are not configured",
            )
        pg_conn_str = _get_control_plane_pg_conn_str()
        size_settings = _resolve_batch_dag_size_settings(req)

        inp = GenerateDagsInput(
            job_id_filter=job_id,
            dry_run=req.dry_run,
            max_tables_per_dag=req.max_tables_per_dag,
            **size_settings,
            dag_start_date=req.dag_start_date,
            output_dir=req.output_dir or "batch/dags/generated",
            pg_conn_str_env_var=req.pg_conn_str_env_var,
            repo_root_env_var=req.repo_root_env_var,
            guard_retries=req.guard_retries,
            guard_retry_delay_minutes=req.guard_retry_delay_minutes,
            schedule_labels=req.schedule_labels,
            gcp_project_id=gcp_project_id,
            composer_dags_bucket=composer_bucket,
            deploy=req.deploy,
        )

        result = generate_dags(inp, pg_conn_str)
        if req.deploy and result.deployed:
            _unpause_airflow_dags_after_deploy(result.dag_ids)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(
            "generate_batch_dags failed job_id=%s dag_id=%s by=%s: %s",
            job_id, req.dag_id, current_user.get("email"), exc,
        )
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    logger.info(
        "generate_batch_dags job_id=%s dag_id=%s dags=%d deployed=%s by=%s",
        job_id, req.dag_id, len(result.dag_ids), result.deployed, current_user.get("email"),
    )

    triggered_bootstrap_dags: list[str] = []
    if job_id and _has_db_connection_config():
        _db = None
        try:
            _db = get_db_connection()
            if req.deploy and result.deployed:
                _initialize_bootstrap_target_state_rows(_db, job_id)
                _db.commit()
                triggered_bootstrap_dags = _trigger_bootstrap_full_load_dags(
                    dag_ids=result.dag_ids,
                    triggered_by=current_user.get("email", "") or "api",
                )
            _env_id = _get_pipeline_env_id(_db, job_id)
            _audit(_db, env_id=_env_id, entity_type="batch_jobs", entity_id=job_id,
                   action="dag_generate", diff={"dag_ids": result.dag_ids, "deployed": result.deployed, "triggered_bootstrap_dags": triggered_bootstrap_dags},
                   user=current_user.get("email", ""))
        except Exception as exc:
            logger.warning(
                "generate_batch_dags post-processing failed job_id=%s by=%s: %s",
                job_id,
                current_user.get("email"),
                exc,
            )
        finally:
            if _db:
                release_db_connection(_db)

    return DagGenerateResponse(
        ok=result.ok,
        dag_ids=result.dag_ids,
        files_written=result.files_written,
        job_count=result.job_count,
        dry_run=result.dry_run,
        deployed=result.deployed,
        errors=result.errors,
    )


@app.post(
    "/api/v1/batch/table-configs/{table_config_id}/trigger",
    response_model=BatchTriggerResponse,
)
def trigger_batch_table_config(
    table_config_id: str,
    req: BatchTriggerRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchTriggerResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT btc.incremental_column,
                       btc.filter_condition,
                       bj.env_id::text,
                       e.gcp_project_id
                FROM batch_table_config btc
                JOIN batch_job bj ON bj.job_id = btc.job_id
                LEFT JOIN environments e ON e.env_id = bj.env_id
                WHERE btc.table_config_id = %s::uuid AND btc.active = TRUE
                """,
                (table_config_id,),
            )
            table_trigger_cfg = cur.fetchone()
            if not table_trigger_cfg:
                raise HTTPException(
                    status_code=400,
                    detail=f"table_config_id not found or inactive: {table_config_id}",
                )
            if req.load_mode == "incremental" and not table_trigger_cfg[0] and not table_trigger_cfg[1]:
                raise HTTPException(
                    status_code=422,
                    detail="incremental trigger requires either incremental_column or filter_condition",
                )

        table_env_id = str(table_trigger_cfg[2] or "").strip()
        gcp_project_id = (
            str(table_trigger_cfg[3] or "").strip()
            or _resolve_gcp_project_id()
            or _get_platform_config_value("target_project")
            or _get_platform_config_value("bq_project")
        )
        triggered_by = (
            (req.triggered_by or "").strip()
            or current_user.get("sub")
            or current_user.get("email")
            or "ui"
        )
        result = trigger_ondemand_dag(
            table_config_id=table_config_id,
            load_mode=req.load_mode,
            triggered_by=triggered_by,
            airflow_url=_resolve_batch_composer_airflow_url(table_env_id),
            composer_dags_bucket=_resolve_batch_composer_bucket_for_env(table_env_id),
            gcp_project_id=gcp_project_id,
        )
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT bj.env_id::text
                FROM batch_table_config btc
                JOIN batch_job bj ON bj.job_id = btc.job_id
                WHERE btc.table_config_id = %s::uuid
                """,
                (table_config_id,),
            )
            env_row = cur.fetchone()
        _env_id = env_row[0] if env_row else None
        _audit(db_conn, env_id=_env_id, entity_type="batch_table_configs",
               entity_id=table_config_id, action="manual_trigger",
               diff={"load_mode": req.load_mode},
               user=current_user.get("email", ""))
        return BatchTriggerResponse(ok=True, **result)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(
            "trigger_batch_table_config failed table_config_id=%s by=%s: %s",
            table_config_id,
            current_user.get("email"),
            exc,
        )
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/pipelines/{pipeline_id}/trigger")
def trigger_batch_connection_tables(
    pipeline_id: str,
    req: BatchTriggerRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Trigger one-time loads for every active configured table on a batch connection."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT connection_id::text FROM batch_connection WHERE pipeline_id = %s::uuid AND status = 'active'",
                (pipeline_id,),
            )
            binding_row = cur.fetchone()
            if not binding_row:
                raise HTTPException(status_code=404, detail=f"Batch pipeline '{pipeline_id}' has no active connection")
            connection_id = binding_row[0]
            cur.execute(
                """
                SELECT btc.table_config_id::text,
                       btc.source_schema,
                       btc.source_table,
                       btc.incremental_column,
                       btc.filter_condition,
                       bj.env_id::text,
                       e.gcp_project_id
                FROM batch_table_config btc
                JOIN batch_job bj ON bj.job_id = btc.job_id
                LEFT JOIN environments e ON e.env_id = bj.env_id
                WHERE btc.connection_id = %s::uuid
                  AND btc.active = TRUE
                ORDER BY btc.source_schema, btc.source_table
                """,
                (connection_id,),
            )
            rows = cur.fetchall()

        if not rows:
            raise HTTPException(
                status_code=404,
                detail=f"No active batch table configs found for connection_id={connection_id}",
            )

        triggered_by = (
            (req.triggered_by or "").strip()
            or current_user.get("sub")
            or current_user.get("email")
            or "ui"
        )
        triggered: list[dict[str, Any]] = []
        for (
            table_config_id,
            source_schema,
            source_table,
            incremental_column,
            filter_condition,
            table_env_id,
            table_gcp_project_id,
        ) in rows:
            if req.load_mode == "incremental" and not incremental_column and not filter_condition:
                raise HTTPException(
                    status_code=422,
                    detail=(
                        "incremental trigger requires either incremental_column or filter_condition "
                        f"for {source_schema}.{source_table}"
                    ),
                )
            result = trigger_ondemand_dag(
                table_config_id=table_config_id,
                load_mode=req.load_mode,
                triggered_by=triggered_by,
                airflow_url=_resolve_batch_composer_airflow_url(str(table_env_id or "").strip()),
                composer_dags_bucket=_resolve_batch_composer_bucket_for_env(str(table_env_id or "").strip()),
                gcp_project_id=(
                    str(table_gcp_project_id or "").strip()
                    or _resolve_gcp_project_id()
                    or _get_platform_config_value("target_project")
                    or _get_platform_config_value("bq_project")
                ),
            )
            triggered.append({
                "table_config_id": table_config_id,
                "source_schema": source_schema,
                "source_table": source_table,
                **result,
            })

        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT env_id::text FROM batch_connection_runtime WHERE connection_id = %s::uuid",
                (connection_id,),
            )
            env_row = cur.fetchone()
        _env_id = env_row[0] if env_row else None
        _audit(
            db_conn,
            env_id=_env_id,
            entity_type="batch_connections",
            entity_id=connection_id,
            action="manual_trigger",
            diff={"load_mode": req.load_mode, "triggered_tables": len(triggered)},
            user=current_user.get("email", ""),
        )
        return {
            "ok": True,
            "connection_id": connection_id,
            "load_mode": req.load_mode,
            "triggered": triggered,
            "triggered_count": len(triggered),
        }
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(
            "trigger_batch_connection_tables failed connection_id=%s by=%s: %s",
            connection_id,
            current_user.get("email"),
            exc,
        )
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get(
    "/api/v1/batch/table-configs/{table_config_id}/trigger/{run_id}/status",
    response_model=BatchTriggerStatusResponse,
)
def get_batch_table_config_trigger_status(
    table_config_id: str,
    run_id: str,
    dag_id: str = Query(..., description="DAG ID returned by the trigger endpoint"),
    dag_run_id: str = Query(..., description="Airflow DAG run ID returned by the trigger endpoint"),
    gcs_uri: str = Query(..., description="GCS URI of the temporary DAG file"),
    current_user: dict = Depends(get_current_user),
) -> BatchTriggerStatusResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT bj.env_id::text, e.gcp_project_id
                FROM batch_table_config btc
                JOIN batch_job bj ON bj.job_id = btc.job_id
                LEFT JOIN environments e ON e.env_id = bj.env_id
                WHERE btc.table_config_id = %s::uuid AND btc.active = TRUE
                """,
                (table_config_id,),
            )
            table_row = cur.fetchone()
            if not table_row:
                raise HTTPException(
                    status_code=400,
                    detail=f"table_config_id not found or inactive: {table_config_id}",
                )

        if run_id not in dag_id and run_id not in dag_run_id:
            raise HTTPException(
                status_code=400,
                detail="run_id does not match dag_id/dag_run_id",
            )

        result = get_ondemand_dag_status(
            dag_id=dag_id,
            dag_run_id=dag_run_id,
            gcs_uri=gcs_uri,
            airflow_url=_resolve_batch_composer_airflow_url(str(table_row[0] or "").strip()),
            gcp_project_id=(
                str(table_row[1] or "").strip()
                or _resolve_gcp_project_id()
                or _get_platform_config_value("target_project")
                or _get_platform_config_value("bq_project")
            ),
        )
        return BatchTriggerStatusResponse(ok=True, **result)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(
            "get_batch_table_config_trigger_status failed table_config_id=%s run_id=%s by=%s: %s",
            table_config_id,
            run_id,
            current_user.get("email"),
            exc,
        )
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

# Check whether any of the selected tables are already actively configured in another batch job.
@app.post("/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/tables/conflicts")
def check_table_conflicts(
    batch_connector_id: str,
    req: TableConflictsRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
 
    db_conn = None
    try:
        db_conn = get_db_connection()
        conflicts: list[dict[str, Any]] = []
 
        with db_conn.cursor() as cur:
            # Verify connector exists
            cur.execute(
                "SELECT 1 FROM batch_connectors WHERE batch_connector_id = %s::uuid AND batch_connector_type = 'rdbms'",
                (batch_connector_id,),
            )
            if not cur.fetchone():
                raise HTTPException(status_code=404, detail="Connection not found")
 
            for table in req.tables:
                # Look for an active table config on this connection + schema + table
                # that belongs to any job — conflict is flagged regardless of which job
                # it is in (the caller can filter out their own job_id if needed)
                cur.execute(
                    """
                    SELECT
                        btc.table_config_id::text,
                        bj.job_id::text            AS existing_job_id,
                        bj.derived_dag_id_prefix   AS existing_dag_id_prefix,
                        bj.schedule                AS existing_schedule
                    FROM batch_table_config btc
                    JOIN batch_job bj
                         ON bj.job_id = btc.job_id
                    JOIN batch_connection bc
                         ON bc.connection_id = btc.connection_id
                    WHERE bc.batch_connector_id = %s::uuid
                      AND btc.source_schema = %s
                      AND btc.source_table  = %s
                      AND btc.active        = TRUE
                    LIMIT 1
                    """,
                    (batch_connector_id, table.source_schema, table.source_table),
                )
                conflict_row = cur.fetchone()
                if conflict_row:
                    conflicts.append({
                        "source_schema":          table.source_schema,
                        "source_table":           table.source_table,
                        "existing_job_id":        conflict_row[1],
                        "existing_dag_id_prefix": conflict_row[2],
                        "existing_schedule":      conflict_row[3],
                    })
 
        return {"conflicts": conflicts}
 
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
 
# Save one or more table-level config rows into batch_table_config. 
# Returns a table_config_id per table which is required for the column save call.
@app.post("/api/v1/batch/table-configs", status_code=201)
def create_batch_table_configs(
    req: BatchTableConfigsRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
 
    db_conn = None
    try:
        db_conn = get_db_connection()
        saved_tables: list[dict[str, Any]] = []
        seen_keys: set[tuple[str, str, str]] = set()
        now = datetime.now(timezone.utc)
        created_by = current_user.get("email", "api")
 
        with db_conn.cursor() as cur:
 
            # Verify job exists
            cur.execute(
                "SELECT 1 FROM batch_job WHERE job_id = %s::uuid",
                (req.job_id,),
            )
            if not cur.fetchone():
                raise HTTPException(status_code=404, detail=f"Batch job '{req.job_id}' not found")
 
            _ensure_batch_connection_validated(db_conn, connection_id=req.connection_id)
 
            for table in req.tables:
                normalized_load_type = _normalize_batch_load_type(table.load_type)
                normalized_schedule = _normalize_batch_schedule(table.schedule)
                table_key = (table.source_schema, table.source_table, normalized_load_type or "")
                if table_key in seen_keys:
                    raise HTTPException(
                        status_code=422,
                        detail=(
                            "Duplicate table/load_type in request: "
                            f"{table.source_schema}.{table.source_table} ({normalized_load_type or 'UNKNOWN'})"
                        ),
                    )
                seen_keys.add(table_key)

                # ── Conflict check: global unique index ux_batch_table_config_global_src
                # An active config for this (connection_id, source_schema, source_table, load_type)
                # already exists in a DIFFERENT job → reject.
                cur.execute(
                    """
                    SELECT btc.table_config_id::text, btc.job_id::text
                    FROM   batch_table_config btc
                    WHERE  btc.connection_id  = %s::uuid
                      AND  btc.source_schema  = %s
                      AND  btc.source_table   = %s
                      AND  btc.load_type      = %s
                      AND  btc.active         = TRUE
                      AND  btc.job_id        != %s::uuid
                    LIMIT 1
                    """,
                    (req.connection_id, table.source_schema, table.source_table, normalized_load_type, req.job_id),
                )
                conflict = cur.fetchone()
                if conflict:
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            f"Table '{table.source_schema}.{table.source_table}' with "
                            f"load_type '{normalized_load_type}' is already actively "
                            f"configured in job '{conflict[1]}'. "
                            "Resolve the conflict before saving."
                        ),
                    )
 
                cur.execute(
                    """
                    SELECT table_config_id::text
                    FROM batch_table_config
                    WHERE job_id = %s::uuid
                      AND connection_id = %s::uuid
                      AND source_schema = %s
                      AND source_table = %s
                      AND load_type = %s
                    ORDER BY updated_at DESC, created_at DESC
                    LIMIT 1
                    """,
                    (req.job_id, req.connection_id, table.source_schema, table.source_table, normalized_load_type),
                )
                existing_in_job = cur.fetchone()
                table_config_id = existing_in_job[0] if existing_in_job else str(uuid.uuid4())
                bq_full_ref = f"{table.target_project}.{table.target_dataset}.{table.target_table}"
 
                if existing_in_job:
                    cur.execute(
                        """
                        UPDATE batch_table_config
                        SET target_project = %s,
                            target_dataset = %s,
                            target_table = %s,
                            target_staging_dataset = %s,
                            load_type = %s,
                            schedule = %s,
                            scd_type = %s,
                            merge_key = %s,
                            incremental_column = %s,
                            incremental_bq_aggr = %s,
                            incremental_default = %s,
                            filter_condition = %s,
                            active = TRUE,
                            updated_at = %s
                        WHERE table_config_id = %s::uuid
                        """,
                        (
                            table.target_project,
                            table.target_dataset,
                            table.target_table,
                            table.target_staging_dataset,
                            normalized_load_type,
                            normalized_schedule,
                            table.scd_type,
                            table.merge_key,
                            table.incremental_column,
                            table.incremental_bq_aggr,
                            table.incremental_default,
                            table.filter_condition,
                            now,
                            table_config_id,
                        ),
                    )
                else:
                    cur.execute(
                        """
                        INSERT INTO batch_table_config (
                            table_config_id,
                            job_id,
                            connection_id,
                            source_schema,
                            source_table,
                            target_project,
                            target_dataset,
                            target_table,
                            target_staging_dataset,
                            load_type,
                            schedule,
                            scd_type,
                            merge_key,
                            incremental_column,
                            incremental_bq_aggr,
                            incremental_default,
                            filter_condition,
                            active,
                            created_at,
                            updated_at,
                            created_by
                        ) VALUES (
                            %s::uuid, %s::uuid, %s::uuid,
                            %s, %s,
                            %s, %s, %s, %s,
                            %s, %s, %s, %s,
                            %s, %s, %s,
                            %s,
                            TRUE, %s, %s, %s
                        )
                        """,
                        (
                            table_config_id,
                            req.job_id,
                            req.connection_id,
                            table.source_schema,
                            table.source_table,
                            table.target_project,
                            table.target_dataset,
                            table.target_table,
                            table.target_staging_dataset,
                            normalized_load_type,
                            normalized_schedule,
                            table.scd_type,
                            table.merge_key,
                            table.incremental_column,
                            table.incremental_bq_aggr,
                            table.incremental_default,
                            table.filter_condition,
                            now,
                            now,
                            created_by,
                        ),
                    )
                saved_tables.append({
                    "table_config_id": table_config_id,
                    "source_table":    table.source_table,
                    "load_type":       normalized_load_type,
                    "target_table":        bq_full_ref,
                })
 
            db_conn.commit()

        _env_id = _get_pipeline_env_id(db_conn, req.job_id)
        for _tbl in saved_tables:
            _audit(db_conn, env_id=_env_id, entity_type="batch_table_configs",
                   entity_id=_tbl["table_config_id"], action="create",
                   diff={"job_id": req.job_id, "source_table": _tbl["source_table"], "load_type": _tbl["load_type"]},
                   user=created_by)

        logger.info(
            "batch_table_configs saved count=%d job_id=%s by %s",
            len(saved_tables),
            req.job_id,
            created_by,
        )
        return {"saved_tables": len(saved_tables), "tables": saved_tables}

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

def _upsert_columns_for_table_config(
    db_conn,
    *,
    table_config_id: str,
    columns: list[ColumnConfigItem],
    now: datetime,
) -> int:
    with db_conn.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM batch_table_config WHERE table_config_id = %s::uuid",
            (table_config_id,),
        )
        if cur.fetchone() is None:
            raise HTTPException(
                status_code=404,
                detail=(
                    f"table_config_id '{table_config_id}' not found. "
                    "Save table configs first to get a valid table_config_id."
                ),
            )

    with db_conn.cursor() as cur:
        for col in columns:
            cur.execute(
                """
                INSERT INTO batch_column_config (
                    column_config_id,
                    table_config_id,
                    column_name,
                    target_data_type,
                    is_primary_key,
                    is_nullable,
                    is_incremental_col,
                    is_partition_key,
                    is_active,
                    include,
                    source_cast_expr,
                    column_order,
                    created_at,
                    updated_at
                ) VALUES (
                    %s::uuid, %s::uuid,
                    %s, %s,
                    %s, %s, %s, %s, %s, %s,
                    %s, %s,
                    %s, %s
                )
                ON CONFLICT (table_config_id, column_name) DO UPDATE SET
                    target_data_type = EXCLUDED.target_data_type,
                    is_primary_key = EXCLUDED.is_primary_key,
                    is_nullable = EXCLUDED.is_nullable,
                    is_incremental_col = EXCLUDED.is_incremental_col,
                    is_partition_key = EXCLUDED.is_partition_key,
                    is_active = EXCLUDED.is_active,
                    include = EXCLUDED.include,
                    source_cast_expr = EXCLUDED.source_cast_expr,
                    column_order = EXCLUDED.column_order,
                    updated_at = EXCLUDED.updated_at
                """,
                (
                    str(uuid.uuid4()),
                    table_config_id,
                    col.column_name,
                    col.target_data_type,
                    col.is_primary_key,
                    col.is_nullable,
                    col.is_incremental_col,
                    col.is_partition_key,
                    col.is_active,
                    col.include,
                    col.source_cast_expr,
                    col.column_order,
                    now,
                    now,
                ),
            )

        desired_column_names = [col.column_name for col in columns]
        cur.execute(
            """
            UPDATE batch_column_config
            SET is_active = FALSE,
                include = FALSE,
                updated_at = %s
            WHERE table_config_id = %s::uuid
              AND NOT (column_name = ANY(%s))
            """,
            (now, table_config_id, desired_column_names or [""]),
        )

    return len(columns)


@app.post("/api/v1/batch/table-configs/columns",
    response_model=BulkSaveColumnsResponse,
    status_code=201,
)
def save_batch_table_columns_bulk(
    req: BulkSaveColumnsRequest,
    current_user: dict = Depends(get_current_user),
) -> BulkSaveColumnsResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        results: list[BulkSaveColumnsResult] = []
        total_columns = 0

        for table in req.tables:
            saved_count = _upsert_columns_for_table_config(
                db_conn,
                table_config_id=table.table_config_id,
                columns=table.columns,
                now=now,
            )
            total_columns += saved_count
            results.append(
                BulkSaveColumnsResult(
                    table_config_id=table.table_config_id,
                    saved_columns=saved_count,
                )
            )

        db_conn.commit()

        logger.info(
            "batch_column_config bulk-saved tables=%d columns=%d by=%s",
            len(results),
            total_columns,
            current_user.get("email", "api"),
        )

        return BulkSaveColumnsResponse(
            tables=results,
            saved_tables=len(results),
            saved_columns=total_columns,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/batch/table-configs/{table_config_id}/columns",
    response_model=SaveColumnsResponse,
    status_code=201,
)
def save_table_columns(
    table_config_id: str,
    req: SaveColumnsRequest,
    current_user: dict = Depends(get_current_user),
) -> SaveColumnsResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        saved_count = _upsert_columns_for_table_config(
            db_conn,
            table_config_id=table_config_id,
            columns=req.columns,
            now=now,
        )
        db_conn.commit()

        logger.info(
            "batch_column_config saved table_config_id=%s columns=%d by=%s",
            table_config_id,
            saved_count,
            current_user.get("email", "api"),
        )

        return SaveColumnsResponse(
            table_config_id=table_config_id,
            saved_columns=saved_count,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
# ---------------------------------------------------------------------------
# Pipelines Endpoints
# ---------------------------------------------------------------------------

# Helper function used in multiple APIs
def _serialize(record: dict) -> dict:
    """Serialize UUIDs and datetimes to strings for JSON response."""
    return {
        k: (
            v.isoformat() if hasattr(v, "isoformat")
            else str(v) if isinstance(v, uuid.UUID)
            else v
        )
        for k, v in record.items()
    }

# List all pipelines across streaming and batch. Returns from the shared pipelines table joined with type-specific child tables.
@app.get("/api/v1/pipelines")
def list_pipelines(
    env_id: str | None = None,
    pipeline_type: str | None = None,
    state: str | None = None,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
 
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
 
            filters = ["1=1"]
            params: list[Any] = []
 
            if env_id:
                filters.append("p.env_id = %s::uuid")
                params.append(env_id)
            if pipeline_type:
                filters.append("p.pipeline_type = %s")
                params.append(pipeline_type)
            if state:
                filters.append("p.state = %s")
                params.append(state)
 
            where = " AND ".join(filters)
 
            # Streaming last run: lateral join on streaming_instance_registry
            # Batch last run: lateral join through batch_run_log →
            #   batch_table_config → batch_job (no direct pipeline_id on run_log)
            # Schedule: scheduler_cron for streaming, schedule for batch
            cur.execute(
                f"""
                SELECT
                    p.pipeline_id::text,
                    p.name,
                    p.pipeline_type,
                    p.state,
                    p.env_id::text,
                    p.created_by,
                    p.created_at,
 
                    -- last run info (COALESCE streaming vs batch)
                    COALESCE(s_run.last_run_at, b_run.last_run_at)       AS last_run_at,
                    COALESCE(s_run.last_run_status, b_run.last_run_status) AS last_run_status,
 
                    -- schedule (streaming uses scheduler_cron, batch uses schedule)
                    COALESCE(sps.scheduler_cron, bj.schedule)            AS schedule
 
                FROM pipelines p
 
                -- streaming last run (only applies to streaming rows)
                LEFT JOIN LATERAL (
                    SELECT
                        MAX(sir.started_at)                                      AS last_run_at,
                        (ARRAY_AGG(sir.status ORDER BY sir.started_at DESC))[1]  AS last_run_status
                    FROM streaming_instance_registry sir
                    WHERE sir.pipeline_id = p.pipeline_id
                ) s_run ON p.pipeline_type = 'streaming'
 
                -- batch last run: batch_run_log → batch_table_config → batch_job
                LEFT JOIN LATERAL (
                    SELECT
                        MAX(brl.start_time)                                      AS last_run_at,
                        (ARRAY_AGG(brl.status ORDER BY brl.start_time DESC))[1]  AS last_run_status
                    FROM batch_run_log brl
                    JOIN batch_table_config btc
                         ON btc.table_config_id = brl.table_config_id
                    WHERE btc.job_id = p.pipeline_id
                ) b_run ON p.pipeline_type = 'batch'
 
                -- streaming schedule
                LEFT JOIN streaming_pipeline_schedule sps
                       ON sps.pipeline_id = p.pipeline_id
                      AND p.pipeline_type = 'streaming'
 
                -- batch schedule (batch_job.job_id = pipeline_id)
                LEFT JOIN batch_job bj
                       ON bj.job_id = p.pipeline_id
                      AND p.pipeline_type = 'batch'
 
                WHERE {where}
                ORDER BY p.updated_at DESC NULLS LAST
                """,
                params,
            )
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
 
        pipelines = [_serialize(dict(zip(cols, row))) for row in rows]
        return {"pipelines": pipelines, "total": len(pipelines)}
 
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/pipelines/health", response_model=OverallPipelineHealthResponse)
def get_overall_pipeline_health(
    env_id: str | None = Query(default=None, description="Scope to one environment UUID"),
    pipeline_type: str | None = Query(default=None, description="Filter by pipeline type: streaming or batch"),
    state: str | None = Query(default=None, description="Filter by pipeline state"),
    limit: int = Query(100, ge=1, le=200),
    current_user: dict = Depends(get_current_user),
) -> OverallPipelineHealthResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        filters = ["1=1"]
        params: list[Any] = []
        if env_id:
            filters.append("env_id = %s::uuid")
            params.append(env_id)
        if pipeline_type:
            filters.append("pipeline_type = %s")
            params.append(pipeline_type)
        if state:
            filters.append("state = %s")
            params.append(state)

        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                f"""
                SELECT pipeline_id::text
                FROM pipelines
                WHERE {" AND ".join(filters)}
                ORDER BY updated_at DESC NULLS LAST, created_at DESC NULLS LAST
                LIMIT %s
                """,
                params + [limit],
            )
            pipeline_ids = [str(row["pipeline_id"]) for row in cur.fetchall()]
    except Exception as exc:
        logger.error("overall_pipeline_health list error: %s", exc)
        raise HTTPException(status_code=500, detail=f"Failed to fetch pipeline health: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

    return OverallPipelineHealthResponse(
        count=len(pipeline_ids),
        pipelines=[
            get_pipeline_health(pipeline_id=pipeline_id, current_user=current_user)
            for pipeline_id in pipeline_ids
        ],
    )


# ==========================================================
# EDIT PIPELINE AFTER DEPLOYMENT
# ==========================================================

#List pipeline details by a given pipeline_id. Returns information like  
#aws region, gcp project, schedule, policy, and sink configs for streaming pipelines; 
# and connection info for batch pipelines.
@app.get("/api/v1/pipelines/{pipeline_id}", response_model=PipelineDetailResponse)
def get_pipeline_detail(
    pipeline_id: str,
    _: dict = Depends(get_current_user),
) -> PipelineDetailResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        # ── core pipeline + environment ──────────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.pipeline_id::text, p.name, p.pipeline_type, p.state,
                       p.created_by, p.created_at, p.updated_at,
                       e.gcp_project_id, e.region
                FROM   pipelines p
                JOIN   environments e ON e.env_id = p.env_id
                WHERE  p.pipeline_id = %s::uuid
                """,
                (pipeline_id,),
            )
            row = cur.fetchone()

        if row is None:
            raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_id}' not found")

        pid, name, pipeline_type, state, created_by, created_at, updated_at, gcp_project_id, env_region = row

        # flat deployment fields — populated for streaming only
        dep_id = region = location = None
        aws_region = aws_sqs_queue_url = runtime_mode = None
        pubsub_topic_name = pubsub_project_id = None
        bq_project_id = bq_dataset_id = bq_table_id = None
        scheduler_cron = scheduler_timezone = scheduler_job_name = None
        config: Dict[str, Any] = {}

        if pipeline_type == "streaming":
            with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                # source connector
                cur.execute(
                    """
                    SELECT c.connector_id::text, c.name, c.config, c.is_validated, sp.runtime_mode
                    FROM   streaming_pipelines sp
                    JOIN   streaming_connectors c ON c.connector_id = sp.source_connector_id
                    WHERE  sp.pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                src_row = cur.fetchone() or {}
                src: Dict = dict(src_row.get("config") or {})
                if src_row:
                    src["connector_id"] = src_row.get("connector_id")
                    src["name"] = src_row.get("name")
                    src["is_validated"] = bool(src_row.get("is_validated"))
                runtime_mode = src_row.get("runtime_mode")

                # schedule
                cur.execute(
                    """
                    SELECT scheduler_cron, schedule_minutes, function_timeout_seconds,
                           phase_a_seconds, phase_c_seconds,
                           instance_check_interval_seconds, pending_batch_size
                    FROM   streaming_pipeline_schedule
                    WHERE  pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                sched: Dict = dict(cur.fetchone() or {})

                # policy
                cur.execute(
                    """
                    SELECT event_id_path, event_time_path,
                           dedupe_window_seconds, generate_event_id, event_id_strategy
                    FROM   streaming_pipeline_policy
                    WHERE  pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                policy: Dict = dict(cur.fetchone() or {})

                # sinks
                cur.execute(
                    """
                    SELECT sps.sink_type, sps.enabled, sps.order_index,
                           sps.transformations, sps.is_validated AS pipeline_sink_is_validated,
                           c.connector_id::text, c.name, c.is_validated, c.config AS sink_config
                    FROM   streaming_pipeline_sinks sps
                    JOIN   streaming_connectors c ON c.connector_id = sps.connector_id
                    WHERE  sps.pipeline_id = %s::uuid
                    ORDER  BY sps.order_index
                    """,
                    (pipeline_id,),
                )
                sink_rows = cur.fetchall()

            # latest succeeded deployment snapshot → scheduler_job_name, scheduler_timezone, location
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT deployment_id::text, desired_spec_snapshot
                    FROM   deployments
                    WHERE  pipeline_id = %s::uuid AND status = 'SUCCEEDED'
                    ORDER  BY started_at DESC NULLS LAST
                    LIMIT  1
                    """,
                    (pipeline_id,),
                )
                snap_row = cur.fetchone()

            snap: Dict = {}
            if snap_row:
                dep_id = snap_row[0]
                snap = snap_row[1] if isinstance(snap_row[1], dict) else {}

            sched_snap = snap.get("scheduler") or {}
            infra_snap  = snap.get("infra") or {}

            # resolve flat fields
            aws_region        = src.get("aws_region")
            aws_sqs_queue_url = src.get("queue_url")
            scheduler_cron    = sched.get("scheduler_cron") or sched_snap.get("scheduler_cron")
            scheduler_timezone = sched_snap.get("scheduler_timezone")
            scheduler_job_name = sched_snap.get("scheduler_job_name")
            region    = infra_snap.get("region") or env_region
            location  = infra_snap.get("location") or env_region

            for s in sink_rows:
                sc: Dict = dict(s.get("sink_config") or {})
                sc["connector_id"] = s.get("connector_id")
                sc["name"] = s.get("name")
                sc["is_validated"] = bool(s.get("is_validated"))
                sc.setdefault("transformations", s.get("transformations") or {})
                s["sink_config"] = sc
                s["connector_id"] = s.get("connector_id")
                s["name"] = s.get("name")
                s["is_validated"] = bool(s.get("is_validated") or s.get("pipeline_sink_is_validated"))
                if s["sink_type"] == "pubsub":
                    pubsub_project_id  = sc.get("project_id")
                    pubsub_topic_name  = sc.get("topic") or sc.get("topic_id")
                elif s["sink_type"] in ("bigquery_storage_write", "bigquery"):
                    bq_project_id = sc.get("project_id")
                    bq_dataset_id = sc.get("dataset_id")
                    bq_table_id   = sc.get("table_id")

            config = {
                "source": src,
                "schedule": sched,
                "policy": policy,
                "sinks": [dict(r) for r in sink_rows],
            }

        elif pipeline_type == "batch":
            with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT load_type, schedule, service_account, dataflow_region,
                           temp_bucket, subnetwork, machine_type, num_workers,
                           max_workers, dataflow_template_gcs_path,
                           derived_dag_id_prefix, table_count,
                           small_table_threshold_bytes, active
                    FROM   batch_job WHERE job_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                config = dict(cur.fetchone() or {})

        # ── run log ──────────────────────────────────────────────────────────
        with db_conn.cursor() as cur:
            if pipeline_type == "streaming":
                cur.execute(
                    """
                    SELECT instance_id::text, status, started_at, ended_at, events_processed
                    FROM   streaming_instance_registry
                    WHERE  pipeline_id = %s::uuid
                    ORDER  BY started_at DESC NULLS LAST LIMIT 50
                    """,
                    (pipeline_id,),
                )
            else:
                cur.execute(
                    """
                    SELECT brl.run_log_id::text, brl.status, brl.start_time,
                           brl.end_time, brl.rows_extracted
                    FROM   batch_run_log brl
                    JOIN   batch_table_config btc ON btc.table_config_id = brl.table_config_id
                    WHERE  btc.job_id = %s::uuid
                    ORDER  BY brl.start_time DESC NULLS LAST LIMIT 50
                    """,
                    (pipeline_id,),
                )
            run_log = [
                RunLogEntry(run_id=str(r[0]), status=str(r[1] or "unknown"),
                            started_at=r[2], ended_at=r[3], messages_processed=r[4])
                for r in cur.fetchall()
            ]

        # ── deployment history ────────────────────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT deployment_id::text, status, config_version, triggered_by, started_at
                FROM   deployments
                WHERE  pipeline_id = %s::uuid
                ORDER  BY started_at DESC NULLS LAST
                """,
                (pipeline_id,),
            )
            deployments = [
                DeploymentSummary(deployment_id=str(d[0]), status=str(d[1]),
                                  config_version=int(d[2]), triggered_by=d[3], created_at=d[4])
                for d in cur.fetchall()
            ]

        return PipelineDetailResponse(
            pipeline_id=pid,
            name=name,
            pipeline_type=pipeline_type,
            state=state,
            created_by=created_by,
            created_at=created_at,
            updated_at=updated_at,
            config=config,
            run_log=run_log,
            deployments=deployments,
            # flat deployment fields
            deployment_id=dep_id,
            project_id=gcp_project_id,
            region=region,
            location=location,
            aws_region=aws_region,
            aws_sqs_queue_url=aws_sqs_queue_url,
            runtime_mode=runtime_mode,
            pubsub_topic_name=pubsub_topic_name,
            pubsub_project_id=pubsub_project_id,
            bq_project_id=bq_project_id,
            bq_dataset_id=bq_dataset_id,
            bq_table_id=bq_table_id,
            scheduler_cron=scheduler_cron,
            scheduler_timezone=scheduler_timezone,
            scheduler_job_name=scheduler_job_name,
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

# List recent runs for a pipeline. Returns from streaming_instance_registry (streaming) 
# or batch_run_log (batch), unified into a common run summary shape.
@app.get("/api/v1/pipelines/{pipeline_id}/runs")
def list_pipeline_runs(
    pipeline_id: str,
    limit: int = 20,
    status: str | None = None,
    since: str | None = None,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
 
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
 
            # Resolve pipeline type first
            cur.execute(
                "SELECT pipeline_type FROM pipelines WHERE pipeline_id = %s::uuid",
                (pipeline_id,),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Pipeline not found")
            pipeline_type = row[0]
 
            filters: list[str] = []
            params: list[Any] = []
 
            if pipeline_type == "streaming":
                filters.append("sir.pipeline_id = %s::uuid")
                params.append(pipeline_id)
                if status:
                    filters.append("sir.status = %s")
                    params.append(status)
                if since:
                    # started_at is the time column on streaming_instance_registry
                    filters.append("sir.started_at >= %s")
                    params.append(since)
                params.append(limit)
                where = " AND ".join(filters)
 
                cur.execute(
                    f"""
                    SELECT
                        sir.instance_id            AS run_id,
                        sir.status,
                        sir.started_at,
                        sir.ended_at,
                        sir.duration_seconds,
                        sir.events_processed,
                        sir.failures,
                        sir.triggered_by,
                        sir.error_summary          AS error_summary
                    FROM streaming_instance_registry sir
                    WHERE {where}
                    ORDER BY sir.started_at DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
            else:
                # batch_run_log has no pipeline_id — join through batch_table_config
                # batch_table_config.job_id = batch_job.job_id = pipelines.pipeline_id
                # time columns: start_time, end_time (NOT run_started_at / run_ended_at)
                filters.append("btc.job_id = %s::uuid")
                params.append(pipeline_id)
                if status:
                    filters.append("brl.status = %s")
                    params.append(status)
                if since:
                    filters.append("brl.start_time >= %s")
                    params.append(since)
                params.append(limit)
                where = " AND ".join(filters)
 
                cur.execute(
                    f"""
                    SELECT
                        brl.run_log_id::text       AS run_id,
                        brl.status,
                        brl.start_time             AS started_at,
                        brl.end_time               AS ended_at,
                        brl.duration_seconds,
                        brl.rows_extracted         AS events_processed,
                        NULL                       AS failures,
                        brl.triggered_by,
                        brl.error_message          AS error_summary
                    FROM batch_run_log brl
                    JOIN batch_table_config btc
                         ON btc.table_config_id = brl.table_config_id
                    WHERE {where}
                    ORDER BY brl.start_time DESC NULLS LAST
                    LIMIT %s
                    """,
                    params,
                )
 
            run_rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
 
        runs = [_serialize(dict(zip(cols, row))) for row in run_rows]
        return {
            "pipeline_id": pipeline_id,
            "pipeline_type": pipeline_type,
            "runs": runs,
            "total": len(runs),
        }
 
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
 
@app.get("/api/v1/pipelines/{pipeline_id}/runs/{run_id}")
def get_pipeline_run(
    pipeline_id: str,
    run_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Fetch detail for a single pipeline run (streaming instance or batch run log row)."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT pipeline_type FROM pipelines WHERE pipeline_id = %s::uuid",
                (pipeline_id,),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Pipeline not found")
            pipeline_type = row[0]

            if pipeline_type == "streaming":
                # instance_id is TEXT — no cast
                cur.execute(
                    """
                    SELECT
                        instance_id         AS run_id,
                        pipeline_id::text,
                        status,
                        started_at,
                        ended_at,
                        duration_seconds,
                        events_processed,
                        failures,
                        triggered_by,
                        error_summary,
                        estimated_cost_usd
                    FROM streaming_instance_registry
                    WHERE pipeline_id = %s::uuid
                      AND instance_id = %s
                    """,
                    (pipeline_id, run_id),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        brl.run_log_id::text    AS run_id,
                        btc.job_id::text        AS pipeline_id,
                        brl.status,
                        brl.start_time          AS started_at,
                        brl.end_time            AS ended_at,
                        brl.duration_seconds,
                        brl.rows_extracted      AS events_processed,
                        NULL                    AS failures,
                        brl.triggered_by,
                        brl.error_message       AS error_summary,
                        NULL::numeric           AS estimated_cost_usd
                    FROM batch_run_log brl
                    JOIN batch_table_config btc
                         ON btc.table_config_id = brl.table_config_id
                    WHERE btc.job_id    = %s::uuid
                      AND brl.run_log_id = %s::uuid
                    """,
                    (pipeline_id, run_id),
                )

            run_row = cur.fetchone()
            if not run_row:
                raise HTTPException(status_code=404, detail="Run not found")
            cols = [d[0] for d in cur.description]

        return {
            "pipeline_type": pipeline_type,
            **_serialize(dict(zip(cols, run_row))),
        }

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Edit (update) streaming pipeline configuration — metadata-only, no redeploy
# ---------------------------------------------------------------------------

@app.patch("/api/v1/pipelines/{pipeline_id}", response_model=PipelineUpdateResponse)
def update_pipeline(
    pipeline_id: str,
    req: PipelineUpdateRequest,
    current_user: dict = Depends(get_current_user),
) -> PipelineUpdateResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        current_runtime_mode = "cloud_function"
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT p.pipeline_id, p.pipeline_type, p.env_id, COALESCE(sp.runtime_mode, 'cloud_function')
                FROM pipelines p
                LEFT JOIN streaming_pipelines sp ON sp.pipeline_id = p.pipeline_id
                WHERE p.pipeline_id = %s::uuid
                """,
                (pipeline_id,),
            )
            pipeline_row = cur.fetchone()
            if pipeline_row is None:
                raise HTTPException(status_code=404, detail="Pipeline not found")
            if pipeline_row[1] != "streaming":
                raise HTTPException(
                    status_code=422,
                    detail="PATCH /api/v1/pipelines/{pipeline_id} supports streaming pipelines only",
                )
            _pipeline_env_id = str(pipeline_row[2]) if pipeline_row[2] else None
            current_runtime_mode = str(pipeline_row[3] or "cloud_function")

        now = datetime.now(timezone.utc).replace(tzinfo=None)
        updated_tables: list[str] = []
        previous_runtime_mode = current_runtime_mode
        should_upsert_runtime_metadata = False

        def _mark_updated(table_name: str) -> None:
            if table_name not in updated_tables:
                updated_tables.append(table_name)

        def _load_connector(connector_id: str) -> dict[str, Any]:
            with db_conn.cursor() as cur:
                cur.execute(
                    "SELECT config FROM streaming_connectors WHERE connector_id = %s::uuid",
                    (connector_id,),
                )
                row = cur.fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="Connector not found")
            return dict(row[0] or {})

        def _normalize_text_array(value: list[str] | str | None) -> list[str] | None:
            if value is None:
                return None
            if isinstance(value, list):
                return [str(item) for item in value if str(item).strip()]
            text = str(value).strip()
            return [text] if text else []

        def _upsert_streaming_policy(policy_updates: dict[str, Any]) -> None:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT event_id_path, event_time_path, dedupe_window_seconds,
                           generate_event_id, event_id_strategy
                    FROM streaming_pipeline_policy
                    WHERE pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                existing = cur.fetchone()

            event_id_path = (
                policy_updates.get("event_id_path")
                if policy_updates.get("event_id_path") is not None
                else (list(existing[0]) if existing and existing[0] is not None else ["$.event_id"])
            )
            event_time_path = (
                policy_updates.get("event_time_path")
                if policy_updates.get("event_time_path") is not None
                else (existing[1] if existing and existing[1] else "$.event_time")
            )
            dedupe_window_seconds = (
                policy_updates.get("dedupe_window_seconds")
                if policy_updates.get("dedupe_window_seconds") is not None
                else (existing[2] if existing and existing[2] is not None else 0)
            )
            generate_event_id = (
                policy_updates.get("generate_event_id")
                if policy_updates.get("generate_event_id") is not None
                else (existing[3] if existing and existing[3] is not None else True)
            )
            event_id_strategy = (
                policy_updates.get("event_id_strategy")
                if policy_updates.get("event_id_strategy") is not None
                else (existing[4] if existing and existing[4] else "sha256")
            )

            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO streaming_pipeline_policy (
                        pipeline_id, event_id_path, event_time_path,
                        dedupe_window_seconds, generate_event_id, event_id_strategy
                    )
                    VALUES (%s::uuid, %s::text[], %s, %s, %s, %s)
                    ON CONFLICT (pipeline_id) DO UPDATE SET
                        event_id_path = EXCLUDED.event_id_path,
                        event_time_path = EXCLUDED.event_time_path,
                        dedupe_window_seconds = EXCLUDED.dedupe_window_seconds,
                        generate_event_id = EXCLUDED.generate_event_id,
                        event_id_strategy = EXCLUDED.event_id_strategy
                    """,
                    (
                        pipeline_id,
                        event_id_path or ["$.event_id"],
                        event_time_path,
                        dedupe_window_seconds,
                        generate_event_id,
                        event_id_strategy,
                    ),
                )
            _mark_updated("streaming_pipeline_policy")

        def _upsert_streaming_scaling_policy(runtime_mode: str) -> None:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT backlog_threshold, lag_seconds_threshold,
                           error_rate_threshold, throughput_threshold_eps,
                           evaluation_window_seconds, worker_machine_type,
                           min_workers, max_workers, updated_by
                    FROM streaming_pipeline_scaling_policy
                    WHERE pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                existing = cur.fetchone()
                cur.execute(
                    """
                    SELECT EXISTS (
                        SELECT 1
                        FROM streaming_pipeline_sinks
                        WHERE pipeline_id = %s::uuid
                          AND sink_type = 'pubsub'
                          AND enabled = TRUE
                    )
                    """,
                    (pipeline_id,),
                )
                has_enabled_pubsub_sink = bool((cur.fetchone() or [False])[0])

            enable_dataflow = runtime_mode == "dataflow"
            enable_pubsub = True if enable_dataflow else (
                req.enable_pubsub if req.enable_pubsub is not None else has_enabled_pubsub_sink
            )
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO streaming_pipeline_scaling_policy (
                        pipeline_id, enable_pubsub, enable_dataflow,
                        backlog_threshold, lag_seconds_threshold,
                        error_rate_threshold, throughput_threshold_eps,
                        evaluation_window_seconds, worker_machine_type,
                        min_workers, max_workers, updated_at, updated_by
                    )
                    VALUES (%s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (pipeline_id) DO UPDATE SET
                        enable_pubsub = EXCLUDED.enable_pubsub,
                        enable_dataflow = EXCLUDED.enable_dataflow,
                        backlog_threshold = EXCLUDED.backlog_threshold,
                        lag_seconds_threshold = EXCLUDED.lag_seconds_threshold,
                        error_rate_threshold = EXCLUDED.error_rate_threshold,
                        throughput_threshold_eps = EXCLUDED.throughput_threshold_eps,
                        evaluation_window_seconds = EXCLUDED.evaluation_window_seconds,
                        worker_machine_type = EXCLUDED.worker_machine_type,
                        min_workers = EXCLUDED.min_workers,
                        max_workers = EXCLUDED.max_workers,
                        updated_at = EXCLUDED.updated_at,
                        updated_by = EXCLUDED.updated_by
                    """,
                    (
                        pipeline_id,
                        enable_pubsub,
                        enable_dataflow,
                        req.backlog_threshold if req.backlog_threshold is not None else (existing[0] if existing else None),
                        req.lag_seconds_threshold if req.lag_seconds_threshold is not None else (existing[1] if existing else None),
                        req.error_rate_threshold if req.error_rate_threshold is not None else (existing[2] if existing else None),
                        req.throughput_threshold_eps if req.throughput_threshold_eps is not None else (existing[3] if existing else None),
                        req.evaluation_window_seconds if req.evaluation_window_seconds is not None else (existing[4] if existing and existing[4] is not None else 300),
                        req.worker_machine_type if req.worker_machine_type else (existing[5] if existing and existing[5] else "n1-standard-2"),
                        req.min_workers if req.min_workers is not None else (existing[6] if existing and existing[6] is not None else 1),
                        req.max_workers if req.max_workers is not None else (existing[7] if existing and existing[7] is not None else 5),
                        now,
                        current_user.get("email", "") or "ui",
                    ),
                )
            _mark_updated("streaming_pipeline_scaling_policy")

        def _resolve_runtime_service_account(
            runtime_mode: str,
            previous_runtime_mode: str,
            existing_email: str | None,
        ) -> str:
            preferred_key = "streaming_dataflow_sa_email" if runtime_mode == "dataflow" else "streaming_exec_sa_email"
            fallback_key = "streaming_exec_sa_email" if runtime_mode == "dataflow" else "streaming_dataflow_sa_email"
            if existing_email and runtime_mode == previous_runtime_mode:
                return existing_email
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT config_value
                    FROM platform_config
                    WHERE config_key = ANY(%s)
                    ORDER BY CASE config_key WHEN %s THEN 0 ELSE 1 END
                    LIMIT 1
                    """,
                    ([preferred_key, fallback_key], preferred_key),
                )
                row = cur.fetchone()
            platform_email = str(row[0]).strip() if row and row[0] else ""
            return platform_email or existing_email or "pending-redeploy"

        def _upsert_streaming_runtime(runtime_mode: str, previous_runtime_mode: str) -> None:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT pubsub_topic, pubsub_subscription, pubsub_exactly_once_enabled,
                           dataflow_template_gcs_path, dataflow_job_id, dataflow_job_name,
                           dataflow_region, dataflow_job_state, worker_machine_type,
                           min_workers, max_workers, dataflow_subnetwork,
                           dataflow_temp_location, dataflow_staging_location,
                           service_account_email, dlq_topic, kms_key, last_deployed_at
                    FROM streaming_pipeline_runtime
                    WHERE pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                existing = cur.fetchone()

            existing_email = existing[14] if existing else None
            service_account_email = _resolve_runtime_service_account(runtime_mode, previous_runtime_mode, existing_email)
            if runtime_mode == "dataflow":
                dataflow_control_action = "restart_pending"
                dataflow_job_state = existing[7] if existing and existing[7] else "redeploy_pending"
            elif previous_runtime_mode == "dataflow":
                dataflow_control_action = "drain_pending"
                dataflow_job_state = "drain_pending"
            else:
                dataflow_control_action = None
                dataflow_job_state = existing[7] if existing else None

            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO streaming_pipeline_runtime (
                        pipeline_id, pubsub_topic, pubsub_subscription,
                        pubsub_exactly_once_enabled, dataflow_template_gcs_path,
                        dataflow_job_id, dataflow_job_name, dataflow_region,
                        dataflow_job_state, dataflow_control_action,
                        dataflow_control_updated_at, worker_machine_type,
                        min_workers, max_workers, dataflow_subnetwork,
                        dataflow_temp_location, dataflow_staging_location,
                        service_account_email, dlq_topic, kms_key, last_deployed_at
                    )
                    VALUES (
                        %s::uuid, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                        %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (pipeline_id) DO UPDATE SET
                        pubsub_topic = COALESCE(EXCLUDED.pubsub_topic, streaming_pipeline_runtime.pubsub_topic),
                        pubsub_subscription = COALESCE(EXCLUDED.pubsub_subscription, streaming_pipeline_runtime.pubsub_subscription),
                        pubsub_exactly_once_enabled = COALESCE(EXCLUDED.pubsub_exactly_once_enabled, streaming_pipeline_runtime.pubsub_exactly_once_enabled),
                        dataflow_template_gcs_path = COALESCE(EXCLUDED.dataflow_template_gcs_path, streaming_pipeline_runtime.dataflow_template_gcs_path),
                        dataflow_job_id = COALESCE(EXCLUDED.dataflow_job_id, streaming_pipeline_runtime.dataflow_job_id),
                        dataflow_job_name = COALESCE(EXCLUDED.dataflow_job_name, streaming_pipeline_runtime.dataflow_job_name),
                        dataflow_region = COALESCE(EXCLUDED.dataflow_region, streaming_pipeline_runtime.dataflow_region),
                        dataflow_job_state = COALESCE(EXCLUDED.dataflow_job_state, streaming_pipeline_runtime.dataflow_job_state),
                        dataflow_control_action = COALESCE(EXCLUDED.dataflow_control_action, streaming_pipeline_runtime.dataflow_control_action),
                        dataflow_control_updated_at = COALESCE(EXCLUDED.dataflow_control_updated_at, streaming_pipeline_runtime.dataflow_control_updated_at),
                        worker_machine_type = COALESCE(EXCLUDED.worker_machine_type, streaming_pipeline_runtime.worker_machine_type),
                        min_workers = COALESCE(EXCLUDED.min_workers, streaming_pipeline_runtime.min_workers),
                        max_workers = COALESCE(EXCLUDED.max_workers, streaming_pipeline_runtime.max_workers),
                        dataflow_subnetwork = COALESCE(EXCLUDED.dataflow_subnetwork, streaming_pipeline_runtime.dataflow_subnetwork),
                        dataflow_temp_location = COALESCE(EXCLUDED.dataflow_temp_location, streaming_pipeline_runtime.dataflow_temp_location),
                        dataflow_staging_location = COALESCE(EXCLUDED.dataflow_staging_location, streaming_pipeline_runtime.dataflow_staging_location),
                        service_account_email = EXCLUDED.service_account_email,
                        dlq_topic = COALESCE(EXCLUDED.dlq_topic, streaming_pipeline_runtime.dlq_topic),
                        kms_key = COALESCE(EXCLUDED.kms_key, streaming_pipeline_runtime.kms_key)
                    """,
                    (
                        pipeline_id,
                        existing[0] if existing else None,
                        existing[1] if existing else None,
                        existing[2] if existing else None,
                        req.dataflow_template_gcs_path if req.dataflow_template_gcs_path is not None else (existing[3] if existing else None),
                        existing[4] if existing else None,
                        existing[5] if existing else None,
                        existing[6] if existing else None,
                        dataflow_job_state,
                        dataflow_control_action,
                        now if dataflow_control_action else None,
                        req.worker_machine_type if req.worker_machine_type else (existing[8] if existing and existing[8] else "n1-standard-2"),
                        req.min_workers if req.min_workers is not None else (existing[9] if existing and existing[9] is not None else 1),
                        req.max_workers if req.max_workers is not None else (existing[10] if existing and existing[10] is not None else 5),
                        existing[11] if existing else None,
                        existing[12] if existing else None,
                        existing[13] if existing else None,
                        service_account_email,
                        existing[15] if existing else None,
                        existing[16] if existing else None,
                        existing[17] if existing else None,
                    ),
                )
            _mark_updated("streaming_pipeline_runtime")

        # pipelines: state
        if req.state is not None:
            with db_conn.cursor() as cur:
                cur.execute(
                    "UPDATE pipelines SET state = %s, updated_at = %s WHERE pipeline_id = %s::uuid",
                    (req.state, now, pipeline_id),
                )
            _mark_updated("pipelines")

        if req.runtime_mode is not None:
            if req.runtime_mode not in {"dataflow", "cloud_function"}:
                raise HTTPException(status_code=422, detail="runtime_mode must be 'dataflow' or 'cloud_function'")
            with db_conn.cursor() as cur:
                cur.execute(
                    "UPDATE streaming_pipelines SET runtime_mode = %s WHERE pipeline_id = %s::uuid",
                    (req.runtime_mode, pipeline_id),
                )
            current_runtime_mode = req.runtime_mode
            should_upsert_runtime_metadata = True
            _mark_updated("streaming_pipelines")

        # source connector metadata
        source_field_map = {
            "sqs_queue_url": "queue_url",
            "aws_region": "aws_region",
            "sqs_batch_size": "batch_size",
            "sqs_wait_time_seconds": "wait_time_seconds",
            "sqs_visibility_timeout": "visibility_timeout",
        }
        source_updates = {
            cfg_key: getattr(req, req_field)
            for req_field, cfg_key in source_field_map.items()
            if getattr(req, req_field) is not None
        }
        if source_updates:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT sp.source_connector_id::text
                    FROM streaming_pipelines sp
                    WHERE sp.pipeline_id = %s::uuid
                    """,
                    (pipeline_id,),
                )
                row = cur.fetchone()
            if row is None:
                raise HTTPException(status_code=404, detail="Streaming source connector not found")

            source_connector_id = row[0]
            source_config = _load_connector(source_connector_id)
            source_config.update(source_updates)

            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE streaming_connectors
                    SET config = %s::jsonb, updated_at = %s
                    WHERE connector_id = %s::uuid
                    """,
                    (psycopg2.extras.Json(source_config), now, source_connector_id),
                )
            _mark_updated("streaming_connectors")

        # streaming_pipeline_schedule
        sched_fields: dict[str, Any] = {}
        if req.scheduler_cron is not None:
            sched_fields["scheduler_cron"] = req.scheduler_cron
        if req.schedule_minutes is not None:
            sched_fields["schedule_minutes"] = req.schedule_minutes
        if req.function_timeout_seconds is not None:
            sched_fields["function_timeout_seconds"] = req.function_timeout_seconds
        if req.phase_a_seconds is not None:
            sched_fields["phase_a_seconds"] = req.phase_a_seconds
        if req.phase_c_seconds is not None:
            sched_fields["phase_c_seconds"] = req.phase_c_seconds
        if req.instance_check_interval_seconds is not None:
            sched_fields["instance_check_interval_seconds"] = req.instance_check_interval_seconds
        if req.pending_batch_size is not None:
            sched_fields["pending_batch_size"] = req.pending_batch_size
        if sched_fields:
            set_clause = ", ".join(f"{k} = %s" for k in sched_fields)
            values: list[Any] = list(sched_fields.values()) + [now, pipeline_id]
            with db_conn.cursor() as cur:
                cur.execute(
                    f"UPDATE streaming_pipeline_schedule SET {set_clause}, updated_at = %s WHERE pipeline_id = %s::uuid",
                    values,
                )
            _mark_updated("streaming_pipeline_schedule")

        # streaming_pipeline_policy
        policy_updates: dict[str, Any] = {}
        if req.event_id_path is not None:
            policy_updates["event_id_path"] = _normalize_text_array(req.event_id_path)
        if req.dedupe_id_path is not None:
            policy_updates["event_id_path"] = _normalize_text_array(req.dedupe_id_path)
        if req.event_time_path is not None:
            policy_updates["event_time_path"] = req.event_time_path
        if req.dedupe_window_seconds is not None:
            policy_updates["dedupe_window_seconds"] = req.dedupe_window_seconds
        if req.generate_event_id is not None:
            policy_updates["generate_event_id"] = req.generate_event_id
        if req.event_id_strategy is not None:
            policy_updates["event_id_strategy"] = req.event_id_strategy
        if policy_updates:
            _upsert_streaming_policy(policy_updates)
            should_upsert_runtime_metadata = True

        scaling_or_runtime_fields_present = any(
            getattr(req, field_name) is not None
            for field_name in (
                "enable_pubsub",
                "backlog_threshold",
                "lag_seconds_threshold",
                "error_rate_threshold",
                "throughput_threshold_eps",
                "evaluation_window_seconds",
                "worker_machine_type",
                "min_workers",
                "max_workers",
                "dataflow_template_gcs_path",
            )
        )
        if scaling_or_runtime_fields_present:
            should_upsert_runtime_metadata = True

        # streaming_pipeline_sinks
        if req.sinks is not None:
            for sink in req.sinks:
                if current_runtime_mode == "dataflow" and sink.sink_type == "pubsub" and sink.enabled:
                    raise HTTPException(
                        status_code=422,
                        detail="Dataflow-mode streaming pipelines do not allow Pub/Sub as a user sink",
                    )
                sink_cfg_updates: dict[str, Any] = {}
                if sink.sink_type == "pubsub":
                    if sink.project_id is not None:
                        sink_cfg_updates["project_id"] = sink.project_id
                    if sink.topic is not None:
                        sink_cfg_updates["topic"] = sink.topic
                elif sink.sink_type == "bigquery_storage_write":
                    if sink.project_id is not None:
                        sink_cfg_updates["project_id"] = sink.project_id
                    if sink.dataset_id is not None:
                        sink_cfg_updates["dataset_id"] = sink.dataset_id
                    if sink.table_id is not None:
                        sink_cfg_updates["table_id"] = sink.table_id

                if sink_cfg_updates:
                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            SELECT connector_id::text
                            FROM streaming_pipeline_sinks
                            WHERE pipeline_id = %s::uuid AND sink_type = %s
                            """,
                            (pipeline_id, sink.sink_type),
                        )
                        row = cur.fetchone()
                    if row is None:
                        raise HTTPException(
                            status_code=404,
                            detail=f"Sink '{sink.sink_type}' not found for pipeline",
                        )

                    sink_connector_id = row[0]
                    sink_config = _load_connector(sink_connector_id)
                    sink_config.update(sink_cfg_updates)

                    with db_conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE streaming_connectors
                            SET config = %s::jsonb, updated_at = %s
                            WHERE connector_id = %s::uuid
                            """,
                            (psycopg2.extras.Json(sink_config), now, sink_connector_id),
                        )
                    _mark_updated("streaming_connectors")

                with db_conn.cursor() as cur:
                    if sink.transformations is not None:
                        cur.execute(
                            """
                            UPDATE streaming_pipeline_sinks
                               SET enabled = %s, order_index = %s, transformations = %s::jsonb
                             WHERE pipeline_id = %s::uuid AND sink_type = %s
                            """,
                            (
                                sink.enabled,
                                sink.order_index,
                                psycopg2.extras.Json(_normalize_sink_transformations(sink.transformations)),
                                pipeline_id,
                                sink.sink_type,
                            ),
                        )
                    else:
                        cur.execute(
                            """
                            UPDATE streaming_pipeline_sinks
                               SET enabled = %s, order_index = %s
                             WHERE pipeline_id = %s::uuid AND sink_type = %s
                            """,
                            (sink.enabled, sink.order_index, pipeline_id, sink.sink_type),
                        )
            _mark_updated("streaming_pipeline_sinks")
            should_upsert_runtime_metadata = True

        # Contract association only. Pipeline patch must not create or mutate contracts.
        if req.contract_id or req.contract_service_name:
            with db_conn.cursor() as cur:
                if req.contract_id:
                    cur.execute(
                        """
                        SELECT contract_id::text
                        FROM streaming_data_contracts
                        WHERE contract_id = %s::uuid AND is_active = TRUE
                        """,
                        (req.contract_id,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT contract_id::text
                        FROM streaming_data_contracts
                        WHERE service_name = %s AND is_active = TRUE
                        ORDER BY version DESC
                        LIMIT 1
                        """,
                        (req.contract_service_name,),
                    )
                row = cur.fetchone()

            if row is None:
                raise HTTPException(status_code=404, detail="Active streaming data contract not found")

            data_contract_id = row[0]
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE pipelines
                       SET contract_id = %s::uuid, updated_at = %s
                     WHERE pipeline_id = %s::uuid
                    """,
                    (data_contract_id, now, pipeline_id),
                )
                cur.execute(
                    """
                    UPDATE streaming_pipelines
                       SET data_contract_id = %s::uuid
                     WHERE pipeline_id = %s::uuid
                    """,
                    (data_contract_id, pipeline_id),
                )
            _mark_updated("pipelines")
            _mark_updated("streaming_pipelines")
            should_upsert_runtime_metadata = True

        if should_upsert_runtime_metadata:
            _upsert_streaming_scaling_policy(current_runtime_mode)
            _upsert_streaming_runtime(current_runtime_mode, previous_runtime_mode)

        db_conn.commit()
        _audit(db_conn, env_id=_pipeline_env_id, entity_type="pipelines",
               entity_id=pipeline_id, action="update",
               diff={"updated_tables": updated_tables},
               user=current_user.get("email", ""))

        return PipelineUpdateResponse(
            pipeline_id=pipeline_id,
            updated_tables=updated_tables,
            updated_at=now,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Auth helpers
# ---------------------------------------------------------------------------

def _build_auth_response(user: dict) -> AuthResponse:
    token, expires_in = create_access_token(
        user_id=user["user_id"],
        email=user["email"],
        login_type=user["login_type"],
    )
    return AuthResponse(token=token, expires_in=expires_in, user=LoginInfoResponse(**user))


# ---------------------------------------------------------------------------
# Auth endpoints
# ---------------------------------------------------------------------------

@app.post("/api/v1/auth/signup", response_model=AuthResponse)
def signup(req: SignupRequest): 
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        if get_user_by_email_for_auth(conn, req.email):
            raise HTTPException(status_code=409, detail="Email already registered")
        user = create_password_user(conn, req.email, hash_password(req.password), req.display_name)
        return _build_auth_response(user)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)


@app.post("/api/v1/auth/login", response_model=AuthResponse)
def login(req: LoginRequest):
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        user = get_user_by_email_for_auth(conn, req.email)
        if not user or user["login_type"] != "password":
            raise HTTPException(status_code=401, detail="Invalid credentials")
        if not user["is_active"]:
            raise HTTPException(status_code=403, detail="Account disabled")
        if not verify_password(req.password, user["password_hash"]):
            raise HTTPException(status_code=401, detail="Invalid credentials")
        update_last_login(conn, user["user_id"])
        public = get_user_by_id(conn, user["user_id"])
        if public is None:
            raise HTTPException(status_code=500, detail="User record missing after authentication")
        return _build_auth_response(public)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)


@app.post("/api/v1/auth/oauth/google", response_model=AuthResponse)
def oauth_google_login(req: OAuthLoginRequest):
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        user = upsert_oauth_user(conn, req.email, req.oauth_id, req.display_name, req.avatar_url)
        return _build_auth_response(user)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)

@app.post("/api/v1/auth/oauth/okta", response_model=AuthResponse)
def oauth_okta_login(req: OAuthLoginRequest):
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        user = upsert_okta_user(conn, req.email, req.oauth_id, req.display_name)
        return _build_auth_response(user)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)
       


# ---------------------------------------------------------------------------
# Okta OIDC — in-memory state store (CSRF protection, 10-min TTL)
# ---------------------------------------------------------------------------
import time as _time
_okta_states: dict[str, float] = {}  # state_token -> expiry timestamp
_OKTA_STATE_TTL = 600  # seconds


def _okta_env() -> tuple[str, str, str, str]:
    """Return (client_id, client_secret, issuer, redirect_uri). Raises if not configured."""
    client_id     = os.environ.get("OKTA_CLIENT_ID", "")
    client_secret = os.environ.get("OKTA_CLIENT_SECRET", "")
    issuer        = os.environ.get("OKTA_ISSUER", "").rstrip("/")
    redirect_uri  = os.environ.get("OKTA_REDIRECT_URI", "")
    if not all([client_id, client_secret, issuer, redirect_uri]):
        raise HTTPException(
            status_code=500,
            detail="Okta not configured — set OKTA_CLIENT_ID, OKTA_CLIENT_SECRET, OKTA_ISSUER, OKTA_REDIRECT_URI",
        )
    return client_id, client_secret, issuer, redirect_uri


@app.get("/api/v1/auth/okta/login")
def okta_login():
    """Return Okta authorization URL and state token. Frontend redirects to authorization_url."""
    client_id, _, issuer, redirect_uri = _okta_env()
    state = secrets.token_urlsafe(32)
    _okta_states[state] = _time.time() + _OKTA_STATE_TTL
    params = urlencode({
        "response_type": "code",
        "client_id":     client_id,
        "redirect_uri":  redirect_uri,
        "scope":         "openid profile email groups",
        "state":         state,
    })
    return {"authorization_url": f"{issuer}/v1/authorize?{params}", "state": state}


@app.get("/api/v1/auth/okta/callback", response_model=AuthResponse)
def okta_callback(code: str = Query(...), state: str = Query(...)):
    """Exchange Okta authorization code for a platform JWT."""
    # Validate state (CSRF)
    expiry = _okta_states.pop(state, None)
    if expiry is None or _time.time() > expiry:
        raise HTTPException(status_code=400, detail="Invalid or expired state token")

    client_id, client_secret, issuer, redirect_uri = _okta_env()

    # Exchange code for tokens
    token_resp = requests.post(
        f"{issuer}/v1/token",
        data={
            "grant_type":   "authorization_code",
            "code":         code,
            "redirect_uri": redirect_uri,
        },
        auth=(client_id, client_secret),
        headers={"Accept": "application/json"},
        timeout=10,
    )
    if not token_resp.ok:
        raise HTTPException(status_code=401, detail=f"Okta token exchange failed: {token_resp.text}")

    id_token = token_resp.json().get("id_token")
    if not id_token:
        raise HTTPException(status_code=401, detail="No id_token in Okta response")

    # Decode ID token claims (signature verified by Okta HTTPS; no local key needed)
    claims = pyjwt.decode(id_token, options={"verify_signature": False}, algorithms=["RS256"])
    email        = claims.get("email", "")
    okta_sub     = claims.get("sub", "")
    display_name = claims.get("name") or claims.get("preferred_username")
    groups = claims.get("groups") or []

    if not email or not okta_sub:
        raise HTTPException(status_code=401, detail="ID token missing email or sub claim")

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        okta_policy_id = _resolve_okta_policy_id_for_groups(conn, groups)
        user = upsert_okta_user(conn, email, okta_sub, display_name, okta_policy_id)
        return _build_auth_response(user)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)


@app.get("/api/v1/users/{user_id}", response_model=LoginInfoResponse)
def get_user(user_id: str, _: dict = Depends(get_current_user)):
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        user = get_user_by_id(conn, user_id)
        if not user:
            raise HTTPException(status_code=404, detail="User not found")
        return user
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)


@app.patch("/api/v1/users/{user_id}/password")
def change_password(
    user_id: str,
    req: UpdatePasswordRequest,
    current_user: dict = Depends(get_current_user),
):
    # Users may only change their own password.
    if current_user["sub"] != user_id:
        raise HTTPException(status_code=403, detail="Cannot change another user's password")
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    conn = get_db_connection()
    try:
        user = get_user_by_id(conn, user_id)
        if not user:
            raise HTTPException(status_code=404, detail="User not found")
        if user["login_type"] != "password":
            raise HTTPException(status_code=400, detail="Not a password-based account")
        update_password(conn, user_id, hash_password(req.new_password))
        return {"ok": True}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(conn)


@app.post("/api/v1/cloudrun/stop")
def stop_cloud_run(req: StopCloudRunRequest) -> dict:
    try:
        result = stop_cloud_run_service(
            project_id=req.project_id,
            region=req.region,
            service_name=req.service_name,
        )
        return {"ok": True, **result}

    except Exception as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.patch("/api/v1/pipelines/{pipeline_id}/schedule")
def patch_pipeline_schedule(
    pipeline_id: str,
    req: PipelineScheduleRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    # ── 1. Resolve scheduler metadata from DB ──────────────────────────────
    db_conn = None
    try:
        db_conn = get_db_connection()
        scheduler_info = get_pipeline_scheduler_info(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
        )
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"DB lookup failed for pipeline '{pipeline_id}': {exc}",
        ) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

    if not scheduler_info:
        raise HTTPException(
            status_code=404,
            detail=f"Pipeline '{pipeline_id}' not found",
        )

    project_id        = scheduler_info["project_id"]
    region            = scheduler_info["region"]
    scheduler_job_name = scheduler_info["scheduler_job_name"]

    # ── 2. Fallback if job name missing from snapshot ──────────────────────
    if not scheduler_job_name:
        latest_meta = _get_latest_project_metadata(project_id)
        scheduler_job_name = latest_meta.get("scheduler_job_name", "")

    if not scheduler_job_name:
        raise HTTPException(
            status_code=422,
            detail=(
                f"Cannot resolve scheduler_job_name for pipeline '{pipeline_id}'. "
                "Insert a SUCCEEDED deployment with scheduler.scheduler_job_name "
                "in desired_spec_snapshot, or run a real deployment first."
            ),
        )

    # ── 3. Call Cloud Scheduler API ───────────────────────────────────────
    try:
        result = set_scheduler_job_paused(
            project_id=project_id,
            region=region,
            scheduler_job_name=scheduler_job_name,
            paused=req.paused,
        )
    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except RuntimeError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    logger.info(
        "pipeline_schedule_patch pipeline_id=%s scheduler_job=%s paused=%s state=%s",
        pipeline_id, scheduler_job_name, req.paused, result["state"],
    )

    # ── 4. Audit log (best-effort) ────────────────────────────────────────
    if _has_db_connection_config():
        _db = None
        try:
            _db = get_db_connection()
            _env_id = _get_pipeline_env_id(_db, pipeline_id)
            _audit(
                _db,
                env_id=_env_id,
                entity_type="pipelines",
                entity_id=pipeline_id,
                action="schedule_change",
                diff={"paused": req.paused},
                user=current_user.get("email", ""),
            )
        except Exception:
            pass
        finally:
            if _db is not None:
                release_db_connection(_db)

    return {
        "pipeline_id":        pipeline_id,
        "paused":             result["paused"],
        "scheduler_job_name": scheduler_job_name,
    }


def _get_streaming_runtime_control_info(
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
) -> dict[str, Any] | None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                p.env_id::text,
                p.state,
                sp.runtime_mode,
                e.gcp_project_id,
                COALESCE(d.desired_spec_snapshot->>'location', e.region) AS runtime_region,
                COALESCE(
                    d.desired_spec_snapshot->'scheduler'->>'scheduler_job_name',
                    d.desired_spec_snapshot->>'scheduler_job_name'
                ) AS scheduler_job_name,
                COALESCE(
                    d.desired_spec_snapshot->'streaming'->>'function_name',
                    d.desired_spec_snapshot->>'function_name'
                ) AS function_name,
                spr.dataflow_control_action,
                spr.dataflow_job_id
            FROM pipelines p
            JOIN environments e ON e.env_id = p.env_id
            JOIN streaming_pipelines sp ON sp.pipeline_id = p.pipeline_id
            LEFT JOIN streaming_pipeline_runtime spr ON spr.pipeline_id = p.pipeline_id
            LEFT JOIN deployments d
                   ON d.pipeline_id = p.pipeline_id
                  AND d.status = 'SUCCEEDED'
            WHERE p.pipeline_id = %s::uuid
              AND p.pipeline_type = 'streaming'
            ORDER BY d.started_at DESC NULLS LAST
            LIMIT 1
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()

    if not row:
        return None

    (
        env_id,
        state,
        runtime_mode,
        project_id,
        runtime_region,
        scheduler_job_name,
        function_name,
        runtime_action,
        dataflow_job_id,
    ) = row
    return {
        "env_id": str(env_id or ""),
        "state": str(state or ""),
        "runtime_mode": str(runtime_mode or ""),
        "project_id": str(project_id or ""),
        "region": str(runtime_region or ""),
        "scheduler_job_name": str(scheduler_job_name or ""),
        "function_name": str(function_name or ""),
        "runtime_action": str(runtime_action or ""),
        "dataflow_job_id": str(dataflow_job_id or ""),
    }


def _get_streaming_pipeline_destroy_info(
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
) -> dict[str, Any] | None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                p.env_id::text,
                p.state,
                sp.runtime_mode,
                e.gcp_project_id,
                COALESCE(d.desired_spec_snapshot->>'location', e.region) AS runtime_region,
                COALESCE(
                    d.desired_spec_snapshot->'scheduler'->>'scheduler_job_name',
                    d.desired_spec_snapshot->>'scheduler_job_name'
                ) AS scheduler_job_name,
                COALESCE(
                    d.desired_spec_snapshot->'streaming'->>'pipeline_resource_name',
                    d.desired_spec_snapshot->>'streaming_pipeline_resource_name'
                ) AS pipeline_resource_name,
                spr.dataflow_job_id,
                spr.dataflow_job_name,
                spr.dataflow_region,
                spr.pubsub_topic,
                spr.pubsub_subscription,
                spr.dataflow_temp_location,
                spr.dataflow_staging_location
            FROM pipelines p
            JOIN environments e ON e.env_id = p.env_id
            JOIN streaming_pipelines sp ON sp.pipeline_id = p.pipeline_id
            LEFT JOIN streaming_pipeline_runtime spr ON spr.pipeline_id = p.pipeline_id
            LEFT JOIN deployments d
                   ON d.pipeline_id = p.pipeline_id
                  AND d.status = 'SUCCEEDED'
            WHERE p.pipeline_id = %s::uuid
              AND p.pipeline_type = 'streaming'
            ORDER BY d.started_at DESC NULLS LAST
            LIMIT 1
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()

    if not row:
        return None

    (
        env_id,
        state,
        runtime_mode,
        project_id,
        runtime_region,
        scheduler_job_name,
        pipeline_resource_name,
        dataflow_job_id,
        dataflow_job_name,
        dataflow_region,
        pubsub_topic,
        pubsub_subscription,
        dataflow_temp_location,
        dataflow_staging_location,
    ) = row
    return {
        "env_id": str(env_id or ""),
        "state": str(state or ""),
        "runtime_mode": str(runtime_mode or ""),
        "project_id": str(project_id or ""),
        "region": str(runtime_region or ""),
        "scheduler_job_name": str(scheduler_job_name or ""),
        "pipeline_resource_name": str(pipeline_resource_name or ""),
        "dataflow_job_id": str(dataflow_job_id or ""),
        "dataflow_job_name": str(dataflow_job_name or ""),
        "dataflow_region": str(dataflow_region or runtime_region or ""),
        "pubsub_topic": str(pubsub_topic or ""),
        "pubsub_subscription": str(pubsub_subscription or ""),
        "dataflow_temp_location": str(dataflow_temp_location or ""),
        "dataflow_staging_location": str(dataflow_staging_location or ""),
    }


def _gcloud_resource_leaf(resource_name: str, marker: str) -> str:
    value = str(resource_name or "").strip()
    if not value:
        return ""
    marker = marker.strip("/")
    parts = value.split(f"/{marker}/", 1)
    return parts[1] if len(parts) == 2 else value


_GCLOUD_NOT_FOUND_MARKERS = (
    "not found",
    "notfound",
    "does not exist",
    "could not find",
    "no such object",
    "not currently running",
    "is not running",
    "has terminated",
    "already been deleted",
)


def _run_gcloud_destroy_step(
    *,
    step: str,
    cmd: list[str],
    not_found_ok: bool = True,
) -> dict[str, Any]:
    logger.info("pipeline_destroy gcloud step=%s cmd=%s", step, " ".join(cmd))
    try:
        proc = subprocess.run(cmd, check=False, capture_output=True, text=True)
    except FileNotFoundError as exc:
        return {
            "step": step,
            "cmd": cmd,
            "returncode": 127,
            "ok": False,
            "skipped_missing": False,
            "stdout": "",
            "stderr": str(exc),
        }
    stderr = (proc.stderr or "").strip()
    stdout = (proc.stdout or "").strip()
    combined = f"{stdout}\n{stderr}".lower()
    skipped_missing = proc.returncode != 0 and not_found_ok and any(
        marker in combined for marker in _GCLOUD_NOT_FOUND_MARKERS
    )
    return {
        "step": step,
        "cmd": cmd,
        "returncode": proc.returncode,
        "ok": proc.returncode == 0 or skipped_missing,
        "skipped_missing": skipped_missing,
        "stdout": stdout[-4000:],
        "stderr": stderr[-4000:],
    }


def _destroy_streaming_pipeline_with_gcloud(info: dict[str, Any]) -> dict[str, Any]:
    project_id = info["project_id"]
    region = info["region"]
    dataflow_region = info["dataflow_region"] or region
    steps: list[dict[str, Any]] = []

    if not project_id:
        raise HTTPException(status_code=422, detail="Cannot destroy pipeline: missing GCP project id.")

    scheduler_job_name = info.get("scheduler_job_name") or ""
    if scheduler_job_name and region:
        steps.append(_run_gcloud_destroy_step(
            step="scheduler_delete",
            cmd=[
                "gcloud", "scheduler", "jobs", "delete", scheduler_job_name,
                f"--location={region}", f"--project={project_id}", "--quiet",
            ],
        ))

    dataflow_job = info.get("dataflow_job_id") or info.get("dataflow_job_name") or ""
    if dataflow_job and dataflow_region:
        steps.append(_run_gcloud_destroy_step(
            step="dataflow_drain",
            cmd=[
                "gcloud", "dataflow", "jobs", "drain", dataflow_job,
                f"--region={dataflow_region}", f"--project={project_id}", "--quiet",
            ],
        ))

    subscription = _gcloud_resource_leaf(info.get("pubsub_subscription") or "", "subscriptions")
    if subscription:
        steps.append(_run_gcloud_destroy_step(
            step="pubsub_subscription_delete",
            cmd=[
                "gcloud", "pubsub", "subscriptions", "delete", subscription,
                f"--project={project_id}", "--quiet",
            ],
        ))

    topic = _gcloud_resource_leaf(info.get("pubsub_topic") or "", "topics")
    if topic:
        steps.append(_run_gcloud_destroy_step(
            step="pubsub_topic_delete",
            cmd=[
                "gcloud", "pubsub", "topics", "delete", topic,
                f"--project={project_id}", "--quiet",
            ],
        ))

    for step, gcs_uri in (
        ("dataflow_temp_delete", info.get("dataflow_temp_location") or ""),
        ("dataflow_staging_delete", info.get("dataflow_staging_location") or ""),
    ):
        if str(gcs_uri).startswith("gs://"):
            steps.append(_run_gcloud_destroy_step(
                step=step,
                cmd=[
                    "gcloud", "storage", "rm", "--recursive", str(gcs_uri).rstrip("/") + "/",
                    f"--project={project_id}",
                ],
            ))

    failed_steps = [step for step in steps if not step["ok"]]
    return {
        "mode": "gcloud",
        "project_id": project_id,
        "region": region,
        "dataflow_region": dataflow_region,
        "steps": steps,
        "ok": not failed_steps,
        "failed_steps": failed_steps,
    }


def _runtime_control_hint(runtime_mode: str, action: str) -> str:
    mode = (runtime_mode or "cloud_function").strip().lower()
    if action == "resume":
        if mode == "dataflow":
            return "Resuming this Dataflow pipeline starts a Terraform deployment and may take a few minutes to provision a new Dataflow job."
        return "Resuming this Cloud Function pipeline starts a Terraform deployment and may take a few minutes to refresh runtime resources."
    if mode == "dataflow":
        return "Pausing this Dataflow pipeline pauses ingestion and drains the active Dataflow job."
    return "Pausing this Cloud Function pipeline pauses the scheduler and stops active polling cleanly."


def _set_streaming_runtime_state(
    db_conn: psycopg2.extensions.connection,
    *,
    pipeline_id: str,
    runtime_control_action: str,
    pipeline_state: str,
    dataflow_job_state: str | None = None,
) -> None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE streaming_pipeline_runtime
            SET dataflow_control_action = %s,
                dataflow_control_updated_at = NOW(),
                dataflow_job_state = COALESCE(%s, dataflow_job_state)
            WHERE pipeline_id = %s::uuid
            """,
            (runtime_control_action, dataflow_job_state, pipeline_id),
        )
        if cur.rowcount == 0:
            raise HTTPException(
                status_code=422,
                detail=f"Pipeline '{pipeline_id}' has no runtime metadata row; redeploy before controlling runtime.",
            )
        cur.execute(
            """
            UPDATE pipelines
            SET state = %s,
                updated_at = NOW()
            WHERE pipeline_id = %s::uuid
            """,
            (pipeline_state, pipeline_id),
        )
    db_conn.commit()


def _drain_streaming_dataflow_job(info: dict[str, Any]) -> dict[str, Any] | None:
    dataflow_job = info.get("dataflow_job_id") or ""
    if not dataflow_job:
        return None
    dataflow_region = info.get("region") or ""
    if not dataflow_region:
        raise HTTPException(status_code=422, detail="Cannot drain Dataflow job: missing runtime region.")
    return _run_gcloud_destroy_step(
        step="dataflow_drain",
        cmd=[
            "gcloud", "dataflow", "jobs", "drain", dataflow_job,
            f"--region={dataflow_region}", f"--project={info['project_id']}", "--quiet",
        ],
    )


def _queue_streaming_deployment(
    req: DeploymentRequest,
    *,
    extra_details: dict[str, Any] | None = None,
) -> DeploymentStatus:
    latest_project_metadata = _get_latest_project_metadata(req.project_id)
    pinned_region = latest_project_metadata.get("region")
    pinned_location = latest_project_metadata.get("location")
    requested_region = (req.region or "").strip()
    requested_location = (req.location or "").strip()
    default_region = _resolve_default_terraform_region()
    effective_region = (
        pinned_region
        if isinstance(pinned_region, str) and pinned_region
        else (requested_region or default_region)
    )
    effective_location = (
        pinned_location
        if isinstance(pinned_location, str) and pinned_location
        else (requested_location or effective_region)
    )

    details = {
        "message": "deployment accepted",
        "pipeline_type": "streaming",
        "pipeline_name": req.pipeline_name,
        "project_id": req.project_id,
        "requested_region": req.region,
        "requested_location": req.location,
        "effective_region": effective_region,
        "effective_location": effective_location,
        "deployment_request": _deployment_request_snapshot(req),
    }
    if extra_details:
        details.update(extra_details)

    status = _set_deployment_status(
        deployment_id=req.deployment_id,
        status="RUNNING",
        stage="QUEUED",
        details=details,
        pipeline_id=None,
        triggered_by=req.created_by,
    )

    threading.Thread(
        target=_execute_deployment,
        args=(req,),
        daemon=True,
    ).start()
    return status


def _build_runtime_resume_deployment_request(
    *,
    pipeline_id: str,
    actor: str,
) -> tuple[DeploymentRequest, str]:
    source_deployment_id = _resolve_deployment_id_for_pipeline(pipeline_id)
    if not source_deployment_id:
        raise HTTPException(
            status_code=422,
            detail=f"Cannot resume pipeline '{pipeline_id}': no successful deployment snapshot was found.",
        )
    deployment = get_deployment(source_deployment_id)
    details = deployment.get("details") if isinstance(deployment.get("details"), dict) else {}
    request_snapshot = details.get("deployment_request")
    if not isinstance(request_snapshot, dict):
        raise HTTPException(
            status_code=422,
            detail=(
                f"Cannot resume pipeline '{pipeline_id}': latest deployment "
                "does not contain a redeployable request snapshot."
            ),
        )
    resume_deployment_id = f"{source_deployment_id}-resume-{uuid.uuid4().hex[:8]}"
    req = _deployment_request_from_snapshot(
        deployment_id=resume_deployment_id,
        snapshot=request_snapshot,
        created_by=actor,
    )
    req.pipeline_id = pipeline_id
    return req, source_deployment_id


def _cleanup_stale_resume_scheduler(
    *,
    deployment_details: dict[str, Any],
    resume_ctx: dict[str, Any],
) -> dict[str, Any] | None:
    old_scheduler_job_name = str(resume_ctx.get("scheduler_job_name") or "").strip()
    scheduler_details = deployment_details.get("scheduler") if isinstance(deployment_details, dict) else None
    new_scheduler_job_name = (
        str(scheduler_details.get("scheduler_job_name") or "").strip()
        if isinstance(scheduler_details, dict)
        else ""
    )
    project_id = str(resume_ctx.get("project_id") or deployment_details.get("project_id") or "").strip()
    region = str(
        resume_ctx.get("region")
        or resume_ctx.get("location")
        or deployment_details.get("effective_location")
        or deployment_details.get("effective_region")
        or ""
    ).strip()

    if not old_scheduler_job_name or not new_scheduler_job_name:
        return None
    if old_scheduler_job_name == new_scheduler_job_name:
        return None
    if not project_id or not region:
        return {
            "ok": False,
            "skipped": True,
            "reason": "missing project_id or region",
            "old_scheduler_job_name": old_scheduler_job_name,
            "new_scheduler_job_name": new_scheduler_job_name,
        }

    cleanup = _run_gcloud_destroy_step(
        step="stale_scheduler_delete",
        cmd=[
            "gcloud", "scheduler", "jobs", "delete", old_scheduler_job_name,
            f"--location={region}", f"--project={project_id}", "--quiet",
        ],
    )
    cleanup["old_scheduler_job_name"] = old_scheduler_job_name
    cleanup["new_scheduler_job_name"] = new_scheduler_job_name
    return cleanup


def _finalize_runtime_resume_audit(
    *,
    deployment_id: str,
    status: str,
    error: str | None = None,
) -> None:
    details = (
        _STATUS_STORE.get(deployment_id).details
        if deployment_id in _STATUS_STORE and isinstance(_STATUS_STORE[deployment_id].details, dict)
        else {}
    )
    resume_ctx = details.get("resume_runtime_control") if isinstance(details, dict) else None
    if not isinstance(resume_ctx, dict):
        return

    pipeline_id = str(resume_ctx.get("pipeline_id") or "")
    env_id = str(resume_ctx.get("env_id") or "")
    actor = str(resume_ctx.get("triggered_by") or "system")
    runtime_mode = str(resume_ctx.get("runtime_mode") or "")
    if not pipeline_id or not env_id:
        return

    db_conn = None
    scheduler_cleanup = None
    try:
        db_conn = get_db_connection()
        if status == "completed":
            _set_streaming_runtime_state(
                db_conn,
                pipeline_id=pipeline_id,
                runtime_control_action="running",
                pipeline_state="active",
                dataflow_job_state=None,
            )
            scheduler_cleanup = _cleanup_stale_resume_scheduler(
                deployment_details=details,
                resume_ctx=resume_ctx,
            )
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="pipelines",
            entity_id=pipeline_id,
            action="runtime_resume_completed" if status == "completed" else "runtime_resume_failed",
            deployment_id=deployment_id,
            diff={
                "runtime_mode": runtime_mode,
                "deployment_id": deployment_id,
                "scheduler_job_name": resume_ctx.get("scheduler_job_name"),
                "new_scheduler_job_name": (
                    details.get("scheduler", {}).get("scheduler_job_name")
                    if isinstance(details.get("scheduler"), dict)
                    else None
                ),
                "stale_scheduler_cleanup": scheduler_cleanup,
                "dataflow_job_id": resume_ctx.get("dataflow_job_id"),
                "status": status,
                "error": error,
            },
            user=actor,
        )
    except Exception as exc:
        logger.warning("runtime resume audit finalization failed deployment_id=%s: %s", deployment_id, exc)
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.patch("/api/v1/pipelines/{pipeline_id}/runtime")
def patch_pipeline_runtime_control(
    pipeline_id: str,
    req: PipelineRuntimeControlRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    actor = req.triggered_by or current_user.get("email") or current_user.get("sub") or "system"
    db_conn = get_db_connection()
    try:
        info = _get_streaming_runtime_control_info(db_conn, pipeline_id)
        if not info:
            raise HTTPException(status_code=404, detail=f"Streaming pipeline '{pipeline_id}' not found")
        if info["state"] == "deleted":
            raise HTTPException(status_code=409, detail=f"Pipeline '{pipeline_id}' is deleted")
        if not info["scheduler_job_name"]:
            raise HTTPException(
                status_code=422,
                detail=(
                    f"Cannot resolve scheduler_job_name for pipeline '{pipeline_id}'. "
                    "Run a successful deployment before controlling runtime."
                ),
            )

        runtime_mode = (info["runtime_mode"] or "cloud_function").strip().lower()
        hint = _runtime_control_hint(runtime_mode, req.action)

        _audit(
            db_conn,
            env_id=info["env_id"],
            entity_type="pipelines",
            entity_id=pipeline_id,
            action="runtime_pause_requested" if req.action == "pause" else "runtime_resume_requested",
            diff={
                "runtime_mode": runtime_mode,
                "scheduler_job_name": info["scheduler_job_name"],
                "dataflow_job_id": info["dataflow_job_id"] or None,
                "requested_action": req.action,
            },
            user=actor,
        )

        if req.action == "resume":
            if info["state"] == "active" and info["runtime_action"] in {"", "running"}:
                return {
                    "pipeline_id": pipeline_id,
                    "action": req.action,
                    "runtime_control_action": "running",
                    "pipeline_state": "active",
                    "scheduler_paused": False,
                    "scheduler_job_name": info["scheduler_job_name"],
                    "function_name": info["function_name"],
                    "runtime_mode": runtime_mode,
                    "dataflow_job_id": info["dataflow_job_id"] or None,
                    "hint": hint,
                    "message": "Pipeline is already active.",
                }

            resume_req, source_deployment_id = _build_runtime_resume_deployment_request(
                pipeline_id=pipeline_id,
                actor=actor,
            )
            try:
                ensure_terraform_available()
                _set_streaming_runtime_state(
                    db_conn,
                    pipeline_id=pipeline_id,
                    runtime_control_action="running",
                    pipeline_state="paused",
                    dataflow_job_state=None,
                )
                status = _queue_streaming_deployment(
                    resume_req,
                    extra_details={
                        "resume_runtime_control": {
                            "pipeline_id": pipeline_id,
                            "env_id": info["env_id"],
                            "runtime_mode": runtime_mode,
                            "source_deployment_id": source_deployment_id,
                            "scheduler_job_name": info["scheduler_job_name"],
                            "project_id": info["project_id"],
                            "region": info["region"],
                            "dataflow_job_id": info["dataflow_job_id"] or None,
                            "triggered_by": actor,
                        }
                    },
                )
                _audit(
                    db_conn,
                    env_id=info["env_id"],
                    entity_type="pipelines",
                    entity_id=pipeline_id,
                    action="runtime_resume_deployment_started",
                    deployment_id=resume_req.deployment_id,
                    diff={
                        "runtime_mode": runtime_mode,
                        "deployment_id": resume_req.deployment_id,
                        "source_deployment_id": source_deployment_id,
                        "scheduler_job_name": info["scheduler_job_name"],
                        "dataflow_job_id": info["dataflow_job_id"] or None,
                        "status": status.status,
                    },
                    user=actor,
                )
            except Exception as exc:
                _audit(
                    db_conn,
                    env_id=info["env_id"],
                    entity_type="pipelines",
                    entity_id=pipeline_id,
                    action="runtime_resume_failed",
                    diff={
                        "runtime_mode": runtime_mode,
                        "scheduler_job_name": info["scheduler_job_name"],
                        "dataflow_job_id": info["dataflow_job_id"] or None,
                        "error": str(exc),
                    },
                    user=actor,
                )
                if isinstance(exc, HTTPException):
                    raise
                raise HTTPException(status_code=500, detail=str(exc)) from exc

            return JSONResponse(
                status_code=202,
                content={
                    "pipeline_id": pipeline_id,
                    "action": req.action,
                    "runtime_control_action": "running",
                    "pipeline_state": "paused",
                    "scheduler_paused": True,
                    "scheduler_job_name": info["scheduler_job_name"],
                    "function_name": info["function_name"],
                    "runtime_mode": runtime_mode,
                    "dataflow_job_id": info["dataflow_job_id"] or None,
                    "deployment_id": resume_req.deployment_id,
                    "source_deployment_id": source_deployment_id,
                    "hint": hint,
                    "message": "Resume deployment started.",
                },
            )

        _set_streaming_runtime_state(
            db_conn,
            pipeline_id=pipeline_id,
            runtime_control_action="stopped",
            pipeline_state="paused",
            dataflow_job_state="DRAINING" if runtime_mode == "dataflow" else None,
        )
        try:
            scheduler_result = set_scheduler_job_paused(
                project_id=info["project_id"],
                region=info["region"],
                scheduler_job_name=info["scheduler_job_name"],
                paused=True,
            )
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except RuntimeError as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

        dataflow_drain = None
        if runtime_mode == "dataflow":
            dataflow_drain = _drain_streaming_dataflow_job(info)
            if dataflow_drain and not dataflow_drain["ok"]:
                raise HTTPException(
                    status_code=500,
                    detail={
                        "message": f"Dataflow drain failed for pipeline '{pipeline_id}'.",
                        "dataflow_drain": dataflow_drain,
                    },
                )

        _audit(
            db_conn,
            env_id=info["env_id"],
            entity_type="pipelines",
            entity_id=pipeline_id,
            action="runtime_pause_completed",
            diff={
                "runtime_mode": runtime_mode,
                "runtime_control_action": "stopped",
                "scheduler_paused": scheduler_result["paused"],
                "scheduler_job_name": info["scheduler_job_name"],
                "dataflow_job_id": info["dataflow_job_id"] or None,
                "dataflow_drain": dataflow_drain,
                "pipeline_state": "paused",
            },
            user=actor,
        )

        return {
            "pipeline_id": pipeline_id,
            "action": req.action,
            "runtime_control_action": "stopped",
            "pipeline_state": "paused",
            "scheduler_paused": scheduler_result["paused"],
            "scheduler_job_name": info["scheduler_job_name"],
            "function_name": info["function_name"],
            "runtime_mode": runtime_mode,
            "dataflow_job_id": info["dataflow_job_id"] or None,
            "dataflow_drain": dataflow_drain,
            "hint": hint,
        }
    except HTTPException as exc:
        if req.action == "pause":
            try:
                _audit(
                    db_conn,
                    env_id=info["env_id"] if "info" in locals() and info else None,
                    entity_type="pipelines",
                    entity_id=pipeline_id,
                    action="runtime_pause_failed",
                    diff={
                        "requested_action": req.action,
                        "error": exc.detail,
                    },
                    user=actor,
                )
            except Exception:
                pass
        raise
    except Exception as exc:
        try:
            db_conn.rollback()
        except Exception:
            pass
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        release_db_connection(db_conn)



@app.post("/api/v1/pipelines/{pipeline_id}/destroy")
def destroy_pipeline(pipeline_id: str) -> dict[str, Any]:
    """
    Destroy per-pipeline cloud resources for a streaming pipeline.

    Uses recorded runtime metadata and gcloud commands. Control-plane metadata
    is intentionally left untouched so it can be deleted or archived separately.

    Idempotent: already-missing cloud resources are reported as skipped.
    """
    deployment_id = _resolve_deployment_id_for_pipeline(pipeline_id)
    if not deployment_id and not _has_db_connection_config():
        raise HTTPException(
            status_code=404,
            detail=(
                f"No SUCCEEDED deployment found for pipeline '{pipeline_id}'. "
                "Cannot destroy infrastructure with no recorded deployment or database metadata."
            ),
        )

    logger.info(
        "pipeline_destroy started pipeline_id=%s deployment_id=%s mode=gcloud",
        pipeline_id,
        deployment_id,
    )

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        destroy_info = _get_streaming_pipeline_destroy_info(db_conn, pipeline_id)
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

    if not destroy_info:
        raise HTTPException(status_code=404, detail=f"Streaming pipeline '{pipeline_id}' was not found.")

    destroy_result = _destroy_streaming_pipeline_with_gcloud(destroy_info)
    if not destroy_result["ok"]:
        logger.error(
            "pipeline_destroy gcloud_failed pipeline_id=%s deployment_id=%s failed_steps=%s",
            pipeline_id,
            deployment_id,
            [step["step"] for step in destroy_result["failed_steps"]],
        )
        raise HTTPException(
            status_code=500,
            detail={
                "message": f"One or more gcloud delete steps failed for pipeline '{pipeline_id}'.",
                "destroy": destroy_result,
            },
        )

    logger.info(
        "pipeline_destroy completed pipeline_id=%s deployment_id=%s mode=gcloud",
        pipeline_id,
        deployment_id,
    )

    return {
        "pipeline_id": pipeline_id,
        "deployment_id": deployment_id,
        "state": "infra_destroyed",
        "metadata_deleted": False,
        "destroy": destroy_result,
    }


# ---------------------------------------------------------------------------
# BQ type normalisation
# ---------------------------------------------------------------------------

# Maps the string type names stored in column config to BigQuery SchemaField types.
# Anything unrecognised falls back to STRING, which is safe for BQ.
_BQ_FIELD_TYPE_MAP: dict[str, str] = {
    "STRING":    "STRING",
    "INT64":     "INT64",
    "INTEGER":   "INT64",
    "FLOAT64":   "FLOAT64",
    "FLOAT":     "FLOAT64",
    "NUMERIC":   "NUMERIC",
    "BOOL":      "BOOL",
    "BOOLEAN":   "BOOL",
    "TIMESTAMP": "TIMESTAMP",
    "DATE":      "DATE",
    "TIME":      "TIME",
    "DATETIME":  "DATETIME",
    "BYTES":     "BYTES",
    "JSON":      "JSON",
}

def _normalize_bq_type(raw: str) -> str:
    """Return a BQ-recognised type string, defaulting to STRING on unknown input."""
    return _BQ_FIELD_TYPE_MAP.get(raw.upper().strip(), "STRING")


_TIME_LIKE_BQ_TYPES = {"DATE", "TIME", "DATETIME", "TIMESTAMP"}


def _staging_type_for_target(raw: str) -> str:
    bq_type = _normalize_bq_type(raw)
    if bq_type in _TIME_LIKE_BQ_TYPES:
        return "STRING"
    return bq_type


def _build_schema_fields(
    columns: list,                      # list[BQColumnDefinition]
    include_scd2_meta: bool = False,
    include_audit_cols: bool = True,
    use_staging_types: bool = False,
) -> list[bigquery.SchemaField]:
    """
    Convert column definitions to BQ SchemaField objects.

    When include_scd2_meta=True the four SCD2 audit columns are appended.
    When include_audit_cols=True (default), the platform audit columns
    _sync_date and _sync_user are appended. Staging tables should pass
    include_audit_cols=False.
    """
    fields = [
        bigquery.SchemaField(
            name=col.column_name,
            field_type=(
                _staging_type_for_target(col.target_data_type)
                if use_staging_types
                else _normalize_bq_type(col.target_data_type)
            ),
            mode="NULLABLE",
        )
        for col in columns
    ]

    if include_scd2_meta:
        fields += [
            bigquery.SchemaField("eff_from",   "TIMESTAMP", mode="NULLABLE"),
            bigquery.SchemaField("eff_to",     "TIMESTAMP", mode="NULLABLE"),
            bigquery.SchemaField("is_current", "BOOL",      mode="NULLABLE"),
            bigquery.SchemaField("is_active",  "BOOL",      mode="NULLABLE"),
        ]

    if include_audit_cols:
        fields += [
            bigquery.SchemaField("_sync_date", "TIMESTAMP", mode="NULLABLE"),
            bigquery.SchemaField("_sync_user", "STRING",    mode="NULLABLE"),
        ]

    return fields


def _ensure_target_table(
    client: bigquery.Client,
    project: str,
    dataset: str,
    table: str,
    schema: list[bigquery.SchemaField],
) -> bool:
    """
    Create a BQ table if it does not already exist.

    Returns:
        True  — table was created during this call.
        False — table already existed; no change made.

    Raises:
        HTTPException 404 — dataset does not exist.
        HTTPException 403 — caller lacks bigquery.tables.create.
        HTTPException 500 — any other unexpected GCP error.
    """
    table_ref = f"{project}.{dataset}.{table}"
    dataset_ref = f"{project}.{dataset}"
    target_table  = bigquery.Table(table_ref, schema=schema)

    # ── fast-path: table already exists ──────────────────────────────────
    try:
        client.get_table(table_ref)
        return False          # already exists, nothing to do
    except NotFound:
        pass                  # expected — proceed to creation
    except Forbidden as exc:
        raise HTTPException(
            status_code=403,
            detail=f"Permission denied checking table '{table_ref}': {exc}",
        ) from exc

    # ── create table ──────────────────────────────────────────────────────
    try:
        client.create_table(target_table)
        logger.info("target_table_created table_ref=%s", table_ref)
        return True
    except Forbidden as exc:
        raise HTTPException(
            status_code=403,
            detail=f"Permission denied creating table '{table_ref}'. "
                   "Ensure the service account has roles/bigquery.dataEditor "
                   f"on dataset '{dataset_ref}': {exc}",
        ) from exc
    except GoogleAPICallError as exc:
        raise HTTPException(
            status_code=500,
            detail=f"BigQuery API error creating table '{table_ref}': {exc}",
        ) from exc


def _ensure_target_dataset(
    client: bigquery.Client,
    project: str,
    dataset: str,
    location: str | None = "asia-south1",
) -> bool:
    """
    Create a BigQuery dataset if it does not already exist.

    Returns:
        True  — dataset was created during this call.
        False — dataset already existed; no change made.
    """
    dataset_ref = f"{project}.{dataset}"

    try:
        client.get_dataset(dataset_ref)
        return False
    except NotFound:
        pass
    except Forbidden as exc:
        raise HTTPException(
            status_code=403,
            detail=f"Permission denied accessing dataset '{dataset_ref}': {exc}",
        ) from exc

    try:
        target_dataset = bigquery.Dataset(dataset_ref)
        target_dataset.location = location or "asia-south1"
        client.create_dataset(target_dataset, exists_ok=True)
        logger.info("target_dataset_created dataset_ref=%s", dataset_ref)
        return True
    except Forbidden as exc:
        raise HTTPException(
            status_code=403,
            detail=f"Permission denied creating dataset '{dataset_ref}': {exc}",
        ) from exc
    except GoogleAPICallError as exc:
        raise HTTPException(
            status_code=500,
            detail=f"BigQuery API error creating dataset '{dataset_ref}': {exc}",
        ) from exc


@app.post("/api/v1/batch/bq/tables/ensure")
def ensure_target_tables(
    req: EnsureBQTablesRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """
    Idempotently create destination + staging BigQuery tables for a batch pipeline.

    Destination schema:
      - SCD2              : source columns + eff_from, eff_to, is_current, is_active
      - SCD1 / FULL_LOAD  : source columns only

    Staging schema (all strategies): source columns only — no SCD2 metadata.

    Returns 200 whether or not the tables already existed.
    Sets `created: true` only when the table was actually created in this call.
    """
    if not req.columns:
        raise HTTPException(
            status_code=422,
            detail="At least one column definition must be provided.",
        )

    # ── resolve staging table name ────────────────────────────────────────
    staging_table = (req.target_staging_table or "").strip() or f"{req.target_table}_stg"

    # ── decide whether to add SCD2 metadata columns ───────────────────────
    is_scd2 = req.scd_type.upper() == "SCD2"

    # ── build schemas ─────────────────────────────────────────────────────
    destination_schema = _build_schema_fields(req.columns, include_scd2_meta=is_scd2, include_audit_cols=True)
    staging_schema     = _build_schema_fields(req.columns, include_scd2_meta=False, include_audit_cols=False, use_staging_types=True)

    # ── BQ client — uses ADC (same credential as the rest of the service) ─
    try:
        bq_client = bigquery.Client(project=req.target_project)
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to initialise BigQuery client for project '{req.target_project}': {exc}",
        ) from exc

    destination_ref = f"{req.target_project}.{req.target_dataset}.{req.target_table}"
    staging_ref     = f"{req.target_project}.{req.target_staging_dataset}.{staging_table}"

    # ── ensure datasets ───────────────────────────────────────────────────
    try:
        destination_dataset_created = _ensure_target_dataset(
            client=bq_client,
            project=req.target_project,
            dataset=req.target_dataset,
            location=req.target_region,
        )
        if req.target_staging_dataset == req.target_dataset:
            staging_dataset_created = destination_dataset_created
        else:
            staging_dataset_created = _ensure_target_dataset(
                client=bq_client,
                project=req.target_project,
                dataset=req.target_staging_dataset,
                location=req.target_region,
            )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=(
                "Unexpected error ensuring BigQuery datasets "
                f"'{req.target_dataset}' and '{req.target_staging_dataset}': {exc}"
            ),
        ) from exc

    # ── ensure destination table ──────────────────────────────────────────
    try:
        dest_created = _ensure_target_table(
            client=bq_client,
            project=req.target_project,
            dataset=req.target_dataset,
            table=req.target_table,
            schema=destination_schema,
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Unexpected error ensuring destination table '{destination_ref}': {exc}",
        ) from exc

    # ── ensure staging table ──────────────────────────────────────────────
    try:
        staging_created = _ensure_target_table(
            client=bq_client,
            project=req.target_project,
            dataset=req.target_staging_dataset,
            table=staging_table,
            schema=staging_schema,
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Unexpected error ensuring staging table '{staging_ref}': {exc}",
        ) from exc

    logger.info(
        "ensure_target_tables dest_dataset=%s dest_dataset_created=%s dest=%s dest_created=%s "
        "staging_dataset=%s staging_dataset_created=%s staging=%s staging_created=%s by=%s",
        req.target_dataset,
        destination_dataset_created,
        destination_ref,
        dest_created,
        req.target_staging_dataset,
        staging_dataset_created,
        staging_ref,
        staging_created,
        current_user.get("email"),
    )

    return {
        "destination_dataset": {
            "created": destination_dataset_created,
            "dataset_ref": f"{req.target_project}.{req.target_dataset}",
        },
        "destination": {
            "created":   dest_created,
            "table_ref": destination_ref,
        },
        "staging_dataset": {
            "created": staging_dataset_created,
            "dataset_ref": f"{req.target_project}.{req.target_staging_dataset}",
        },
        "staging": {
            "created":   staging_created,
            "table_ref": staging_ref,
        },
    }


@app.get("/api/v1/batch/dags/{job_id}/files")
def list_dag_files(
    job_id: str,
    _: dict = Depends(get_current_user),
):

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    composer_bucket = os.getenv("COMPOSER_BUCKET", "").strip().rstrip("/")

    if not composer_bucket:
        raise HTTPException(status_code=500, detail="Composer bucket not configured")

    db_conn = None

    try:
        db_conn = get_db_connection()

        # Fetch job metadata
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id::text,
                       derived_dag_id_prefix,
                       table_count
                FROM batch_job
                WHERE job_id = %s::uuid
                """,
                (job_id,),
            )

            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail="Job not found")

        job_id_str, dag_prefix, table_count = row

        storage_client = storage.Client()
        bucket = storage_client.bucket(composer_bucket)

        blobs = storage_client.list_blobs(
            bucket,
            prefix=f"dags/{dag_prefix}",
        )

        files = []
        total_tables = 0
        
        for blob in blobs:

            filename = blob.name.split("/")[-1]

            if not filename.endswith(".py"):
                continue

            # Extract chunk number
            chunk = 0
            try:
                chunk = int(filename.replace(".py", "").split("_")[-1])
            except Exception:
                pass

            # table_count per file (currently same value)
            file_table_count = table_count
            
            total_tables += file_table_count

            files.append(
                {
                    "filename": filename,
                    "path": blob.name,
                    "chunk": chunk,
                    "table_count": table_count,
                    "size_bytes": blob.size,
                    "created_at": blob.time_created.isoformat() if blob.time_created else None,
                    "deployed": True,
                    "deployed_at": blob.updated.isoformat() if blob.updated else None,
                }
            )

        return {
            "job_id": job_id_str,
            "dag_id_prefix": dag_prefix,
            "files": files,
            "total_files": len(files),
            "total_tables": total_tables,
        }

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
            
            

@app.post("/api/v1/batch/dq/bq-sps/deploy", response_model=DeployBQSPsResponse)
def deploy_bq_stored_procedures(
    req: DeployBQSPsRequest,
    _: dict = Depends(get_current_user),
) -> DeployBQSPsResponse:
    """Re-deploy BigQuery DQ stored procedures on demand (e.g. after dataset change)."""
    script = _repo_root() / "scripts" / "render_sp_templates.py"
    if not script.exists():
        raise HTTPException(status_code=500, detail="render_sp_templates.py not found in repo")

    result = subprocess.run(
        [sys.executable, str(script), "--project-id", req.target_project, "--dq-dataset", req.dq_dataset],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise HTTPException(status_code=500, detail=result.stderr or "SP deploy failed")

    return DeployBQSPsResponse(
        ok=True,
        sps_deployed=["SpColumnValuesNullCheck", "SpTableUniqueCheck"],
    )


@app.put("/api/v1/dq/mappings/{mapping_id}", response_model=UpdateDQRuleMappingResponse)
def update_dq_rule_mapping(
    mapping_id: str,
    payload: UpdateDQRuleMappingRequest,
    user: dict = Depends(get_current_user),
):

    db_conn = None

    try:
        db_conn = get_db_connection()
        cursor = db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

        # 422 if nothing to update
        if payload.config is None and payload.enabled is None:
            raise HTTPException(
                status_code=422,
                detail="At least one of 'config' or 'enabled' must be provided"
            )

        # Validate config format
        if payload.config is not None and not isinstance(payload.config, dict):
            raise HTTPException(
                status_code=422,
                detail="config does not conform to the rule's config_schema"
            )

        # Fetch existing mapping
        cursor.execute(
            """
            SELECT 
                m.mapping_id,
                c.rule_name AS rule_code,
                m.column_name,
                m.config,
                m.enabled
            FROM dq_rule_mapping m
            JOIN dq_rule_catalog c
            ON m.rule_id = c.rule_id
            WHERE m.mapping_id = %s
            """,
            (str(mapping_id),)
        )

        mapping = cursor.fetchone()

        if not mapping:
            raise HTTPException(status_code=404, detail="Mapping not found")

        new_config = payload.config if payload.config is not None else mapping["config"]
        new_enabled = payload.enabled if payload.enabled is not None else mapping["enabled"]

        # Update mapping
        cursor.execute(
            """
            UPDATE dq_rule_mapping
            SET config = %s,
                enabled = %s,
                updated_at = %s,
                updated_by = %s
            WHERE mapping_id = %s
            RETURNING mapping_id, column_name, config, enabled
            """,
            (
                psycopg2.extras.Json(new_config),
                new_enabled,
                datetime.utcnow(),
                user.get("email"),
                str(mapping_id),
            )
        )

        updated = cursor.fetchone()

        db_conn.commit()
        _env_id = _get_dq_mapping_env_id(db_conn, str(mapping_id))
        _audit(db_conn, env_id=_env_id, entity_type="dq_mappings", entity_id=str(mapping_id),
               action="update", user=user.get("email", ""))

        result = {
            "mapping_id": updated["mapping_id"],
            "rule_code": mapping["rule_code"],
            "column_name": updated["column_name"],
            "config": updated["config"],
            "enabled": updated["enabled"],
        }

        return UpdateDQRuleMappingResponse(**result)

    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.delete("/api/v1/dq/mappings/{mapping_id}", response_model=DeleteDQRuleMappingResponse,)
def delete_dq_rule_mapping(
    mapping_id: str,
    user: dict = Depends(get_current_user),
) -> DeleteDQRuleMappingResponse:

    db_conn = None

    try:
        db_conn = get_db_connection()

        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cursor:

            # Check if mapping exists
            cursor.execute(
                """
                SELECT mapping_id
                FROM dq_rule_mapping
                WHERE mapping_id = %s
                """,
                (mapping_id,),
            )

            mapping = cursor.fetchone()

            if not mapping:
                raise HTTPException(status_code=404, detail="Mapping not found")

            # Delete mapping
            env_id = _get_dq_mapping_env_id(db_conn, mapping_id)

            cursor.execute(
                """
                DELETE FROM dq_rule_mapping
                WHERE mapping_id = %s
                """,
                (mapping_id,),
            )

        db_conn.commit()
        _audit(db_conn, env_id=env_id, entity_type="dq_mappings", entity_id=mapping_id,
               action="delete", user=user.get("email", ""))

        result = {
            "deleted": True,
            "mapping_id": mapping_id,
        }

        return DeleteDQRuleMappingResponse(**result)

    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/dq/rules")
def get_dq_rules_api(job_type: Optional[str] = Query(None)) -> dict:
    db_conn = None

    try:
        db_conn = get_db_connection()

        rules = get_dq_rules(
            db_conn=db_conn,
            job_type=job_type
        )

        return {
            "rules": rules
        }

    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/dq/mappings", status_code=201)
def create_dq_mappings_api(
    req: CreateDQMappingsRequest,
    current_user: dict = Depends(get_current_user),
):
    db_conn = None

    try:
        db_conn = get_db_connection()

        result = create_dq_mappings(
            db_conn=db_conn,
            mappings=[m.dict() for m in req.mappings],
        )

        # Audit each created mapping
        for m_in in req.mappings:
            _pid = str(getattr(m_in, "streaming_pipeline_id", None) or "")
            _env_id = _get_pipeline_env_id(db_conn, _pid) if _pid else None
            _audit(db_conn, env_id=_env_id, entity_type="dq_mappings",
                   entity_id=_pid or "batch", action="create",
                   user=current_user.get("email", ""))

        return result

    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
            
            
@app.get("/api/v1/dq/mappings")
def list_dq_mappings(
    streaming_pipeline_id: Optional[str] = Query(None),
    table_config_id: Optional[str] = Query(None),
    enabled: Optional[bool] = Query(None),
    _: dict = Depends(get_current_user),
) -> dict:
    """List DQ rule mappings, optionally filtered by pipeline or table."""
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            filters = ["1=1"]
            params: list = []
            if streaming_pipeline_id:
                filters.append("m.streaming_pipeline_id = %s::uuid")
                params.append(streaming_pipeline_id)
            if table_config_id:
                filters.append("m.table_config_id = %s::uuid")
                params.append(table_config_id)
            if enabled is not None:
                filters.append("m.enabled = %s")
                params.append(enabled)
            cur.execute(
                f"""
                SELECT
                    m.mapping_id::text,
                    m.rule_id::text,
                    r.rule_name,
                    r.rule_fn_name,
                    r.stored_procedure_name,
                    m.streaming_pipeline_id::text,
                    m.table_config_id::text,
                    m.column_name,
                    m.column_config_id::text,
                    m.config,
                    m.auto_generated,
                    m.enabled,
                    m.created_at,
                    m.updated_at
                FROM dq_rule_mapping m
                JOIN dq_rule_catalog r ON r.rule_id = m.rule_id
                WHERE {" AND ".join(filters)}
                ORDER BY m.created_at
                """,
                params,
            )
            rows = cur.fetchall()
        return {"mappings": [dict(r) for r in rows]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

@app.get("/api/v1/dq/mappings/{mapping_id}")
def get_dq_mapping(
    mapping_id: str,
    _: dict = Depends(get_current_user),
) -> dict:
    """Fetch a single DQ rule mapping by its mapping_id."""
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    m.mapping_id::text,
                    m.rule_id::text,
                    r.rule_name,
                    m.streaming_pipeline_id::text,
                    m.table_config_id::text,
                    m.column_name,
                    m.column_config_id::text,
                    m.config,
                    m.auto_generated,
                    m.enabled,
                    m.created_at,
                    m.updated_at
                FROM  dq_rule_mapping m
                JOIN  dq_rule_catalog r ON r.rule_id = m.rule_id
                WHERE m.mapping_id = %s::uuid
                """,
                (mapping_id,),
            )
            row = cur.fetchone()

        if row is None:
            raise HTTPException(
                status_code=404,
                detail=f"DQ mapping '{mapping_id}' not found",
            )

        return dict(row)

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

@app.get("/api/v1/dq/results")
def list_dq_results(
    streaming_pipeline_id: Optional[str] = Query(None),
    table_config_id: Optional[str] = Query(None),
    status: Optional[str] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    _: dict = Depends(get_current_user),
) -> dict:
    """List DQ run log entries (results) for a pipeline or table."""
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            filters = ["1=1"]
            params: list = []
            if streaming_pipeline_id:
                filters.append("l.streaming_pipeline_id = %s::uuid")
                params.append(streaming_pipeline_id)
            if table_config_id:
                filters.append("l.table_config_id = %s::uuid")
                params.append(table_config_id)
            if status:
                filters.append("l.status = %s")
                params.append(status)
            params.append(limit)
            cur.execute(
                f"""
                SELECT
                    l.dq_run_id::text,
                    l.dq_rule_mapping_id::text,
                    r.rule_name,
                    l.streaming_pipeline_id::text,
                    l.table_config_id::text,
                    l.streaming_run_id,
                    l.dag_run_id,
                    l.rows_checked,
                    l.rows_failed,
                    l.pass_rate_pct,
                    l.status,
                    l.status_message,
                    l.execution_ms,
                    l.view_name,
                    l.executed_at
                FROM dq_run_log l
                JOIN dq_rule_mapping m ON m.mapping_id = l.dq_rule_mapping_id
                JOIN dq_rule_catalog r ON r.rule_id = m.rule_id
                WHERE {" AND ".join(filters)}
                ORDER BY l.executed_at DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return {"results": [dict(r) for r in rows]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/dq/runs")
def list_dq_runs(
    streaming_pipeline_id: Optional[str] = Query(None),
    table_config_id: Optional[str] = Query(None),
    limit: int = Query(50, ge=1, le=500),
    _: dict = Depends(get_current_user),
) -> dict:
    """Aggregated DQ run summaries grouped by run (streaming_run_id or dag_run_id)."""
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            filters = ["1=1"]
            params: list = []
            if streaming_pipeline_id:
                filters.append("streaming_pipeline_id = %s::uuid")
                params.append(streaming_pipeline_id)
            if table_config_id:
                filters.append("table_config_id = %s::uuid")
                params.append(table_config_id)
            params.append(limit)
            cur.execute(
                f"""
                SELECT
                    COALESCE(streaming_run_id, dag_run_id)          AS run_id,
                    streaming_pipeline_id::text,
                    table_config_id::text,
                    COUNT(*)                                         AS rules_evaluated,
                    SUM(rows_checked)                                AS total_rows_checked,
                    SUM(rows_failed)                                 AS total_rows_failed,
                    SUM(CASE WHEN status = 'FAILURE' THEN 1 ELSE 0 END) AS rules_failed,
                    MIN(executed_at)                                 AS started_at,
                    MAX(executed_at)                                 AS ended_at
                FROM dq_run_log
                WHERE {" AND ".join(filters)}
                GROUP BY COALESCE(streaming_run_id, dag_run_id),
                         streaming_pipeline_id, table_config_id
                ORDER BY MAX(executed_at) DESC
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
        return {"runs": [dict(r) for r in rows]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/dq/runs", status_code=202)
def trigger_dq_run(
    table_config_id: str = Query(..., description="UUID of the batch table config to run DQ for"),
    user: dict = Depends(get_current_user),
) -> dict:
    """Trigger an on-demand DQ run for a batch table. Dispatches to the Airflow batch_trigger path."""
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                "SELECT table_config_id FROM batch_table_config WHERE table_config_id = %s::uuid",
                (table_config_id,),
            )
            if not cur.fetchone():
                raise HTTPException(status_code=404, detail="table_config_id not found")
        env_id = _get_pipeline_env_id(db_conn, table_config_id)
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="batch_table_configs",
            entity_id=table_config_id,
            action="dq_run_trigger",
            user=user.get("email", ""),
        )
        return {
            "accepted": True,
            "table_config_id": table_config_id,
            "message": "DQ run queued — use GET /api/v1/dq/results?table_config_id={id} to poll results",
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/environments", response_model=EnvironmentResponse, status_code=201)
def create_environment(
    req: CreateEnvironmentRequest,
    user: dict = Depends(get_current_user),
) -> EnvironmentResponse:
    """Create a new environment (GCP project + region scope)."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        response = _upsert_environment_row(
            db_conn,
            env_id=generate_env_id(req.gcp_project_id, req.name.strip().lower()),
            env_name=req.name,
            gcp_project_id=req.gcp_project_id,
            region=req.region,
            default_network=req.default_network,
            created_by=user.get("email", "api"),
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=str(response.env_id),
            entity_type="environments",
            entity_id=str(response.env_id),
            action="create",
            diff={"name": response.name, "gcp_project_id": response.gcp_project_id, "region": response.region},
            user=user.get("email", "api"),
        )
        return response
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/environments/ensure-current", response_model=EnvironmentResponse)
def ensure_current_environment(
    user: dict = Depends(get_current_user),
) -> EnvironmentResponse:
    """Ensure current environment metadata exists and backend-owned config rows are up to date."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        response = _sync_current_environment_metadata(
            db_conn,
            created_by=user.get("email", "api"),
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=str(response.env_id),
            entity_type="environments",
            entity_id=str(response.env_id),
            action="ensure",
            diff={"name": response.name, "gcp_project_id": response.gcp_project_id, "region": response.region},
            user=user.get("email", "api"),
        )
        return response
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post(
    "/api/v1/control-plane/manifests",
    response_model=ControlPlaneManifestUploadResponse,
    status_code=201,
)
def upload_control_plane_manifest(
    req: ControlPlaneDeploymentManifest,
    user: dict = Depends(get_current_user),
) -> ControlPlaneManifestUploadResponse:
    merged, manifest_path = _save_control_plane_manifest(
        req,
        updated_by=user.get("email", "api"),
    )
    platform_config_keys = sorted(
        str(key) for key in (merged.get("platform_config") or {}).keys()
    )
    runtime_config_keys = sorted(
        str(key) for key in (merged.get("control_plane_runtime_config") or {}).keys()
    )
    updated_at_raw = str(merged.get("updated_at") or "").strip()
    updated_at = datetime.now(timezone.utc)
    if updated_at_raw:
        try:
            updated_at = datetime.fromisoformat(updated_at_raw.replace("Z", "+00:00"))
        except ValueError:
            updated_at = datetime.now(timezone.utc)

    if _has_db_connection_config():
        db_conn = None
        try:
            db_conn = get_db_connection()
            environment = _upsert_environment_row(
                db_conn,
                env_id=req.env_id,
                env_name=(req.env_name or "default"),
                gcp_project_id=req.gcp_project_id,
                region=(req.region or _resolve_default_terraform_region()),
                default_network=None,
                created_by=user.get("email", "api"),
            )
            env_id = str(environment.env_id)

            platform_values: dict[str, tuple[str, str, str]] = {}
            for key, entry in (merged.get("platform_config") or {}).items():
                config_key = str(key or "").strip()
                if not config_key:
                    continue
                value, config_type, description = _normalize_manifest_config_entry(entry)
                platform_values[config_key] = (
                    value,
                    _normalize_platform_config_type(config_type),
                    description or config_key,
                )

            runtime_values: dict[str, tuple[str, str]] = {}
            for key, entry in (merged.get("control_plane_runtime_config") or {}).items():
                config_key = str(key or "").strip()
                if not config_key:
                    continue
                value, _, description = _normalize_manifest_config_entry(entry)
                runtime_values[config_key] = (value, description or config_key)

            if platform_values:
                _upsert_platform_config_rows(
                    db_conn,
                    env_id=env_id,
                    values=platform_values,
                )
            if runtime_values:
                _upsert_control_plane_runtime_config_rows(
                    db_conn,
                    env_id=env_id,
                    created_by=user.get("email", "api"),
                    values=runtime_values,
                )

            db_conn.commit()
            _audit(
                db_conn,
                env_id=env_id,
                entity_type="control_plane_manifests",
                entity_id=env_id,
                action="upload",
                diff={
                    "gcp_project_id": req.gcp_project_id,
                    "platform_config_keys": platform_config_keys,
                    "control_plane_runtime_config_keys": runtime_config_keys,
                },
                user=user.get("email", "api"),
            )
        except Exception as exc:
            if db_conn is not None:
                db_conn.rollback()
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        finally:
            if db_conn is not None:
                release_db_connection(db_conn)

    return ControlPlaneManifestUploadResponse(
        env_id=req.env_id,
        gcp_project_id=req.gcp_project_id,
        manifest_path=str(manifest_path),
        updated_at=updated_at,
        platform_config_keys=platform_config_keys,
        control_plane_runtime_config_keys=runtime_config_keys,
    )


@app.get("/api/v1/control-plane/manifests/current")
def export_current_control_plane_manifest(
    _: dict = Depends(get_current_user),
) -> JSONResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        environment = _load_current_environment_metadata(db_conn)
        if environment is None:
            raise HTTPException(status_code=404, detail="Current environment has not been ensured")

        manifest_payload = _build_control_plane_manifest_from_metadata(
            db_conn,
            environment=environment,
        )
        manifest_source = "metadata"

        manifest_path = _control_plane_manifest_file_path(
            env_id=str(environment.env_id),
            gcp_project_id=str(environment.gcp_project_id),
        )
        return JSONResponse(
            content=manifest_payload,
            headers={
                "Content-Disposition": f'attachment; filename="{manifest_path.name}"',
                "X-Control-Plane-Manifest-Source": manifest_source,
            },
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/control-plane/runtime-config", response_model=ControlPlaneRuntimeConfigListResponse)
def list_control_plane_runtime_config(
    user: dict = Depends(get_current_user),
) -> ControlPlaneRuntimeConfigListResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        environment = _load_current_environment_metadata(db_conn)
        if environment is None:
            raise HTTPException(status_code=404, detail="Current environment has not been ensured")

        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT config_key, config_value, description, created_at, updated_at
                FROM control_plane_runtime_config
                WHERE env_id = %s::uuid
                ORDER BY config_key
                """,
                (str(environment.env_id),),
            )
            rows = cur.fetchall()

        items = [ControlPlaneRuntimeConfigItem(**row) for row in rows]
        return ControlPlaneRuntimeConfigListResponse(items=items, total=len(items))
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn is not None:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/control-plane/runtime-config/bulk", response_model=ControlPlaneRuntimeConfigBulkUpsertResponse)
def bulk_upsert_control_plane_runtime_config(
    req: ControlPlaneRuntimeConfigBulkUpsertRequest,
    user: dict = Depends(get_current_user),
) -> ControlPlaneRuntimeConfigBulkUpsertResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    if not req.items:
        raise HTTPException(status_code=422, detail="At least one runtime config item is required")

    values: dict[str, tuple[str, str]] = {}
    for item in req.items:
        config_key = item.config_key.strip()
        config_value = item.config_value.strip()
        if not config_key:
            raise HTTPException(status_code=422, detail="Config key is required for every item")
        if not config_value:
            raise HTTPException(status_code=422, detail=f"Config value is required for '{config_key}'")
        values[config_key] = (config_value, item.description or config_key)

    db_conn = None
    try:
        db_conn = get_db_connection()
        environment = _load_current_environment_metadata(db_conn)
        if environment is None:
            raise HTTPException(status_code=404, detail="Current environment has not been ensured")

        _upsert_control_plane_runtime_config_rows(
            db_conn,
            env_id=str(environment.env_id),
            created_by=user.get("email", "api"),
            values=values,
        )

        _save_control_plane_manifest(
            ControlPlaneDeploymentManifest(
                env_id=str(environment.env_id),
                gcp_project_id=str(environment.gcp_project_id),
                env_name=environment.name,
                region=environment.region,
                control_plane_runtime_config={
                    key: {"value": value, "description": description}
                    for key, (value, description) in values.items()
                },
            ),
            updated_by=user.get("email", "api"),
        )
        db_conn.commit()

        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT config_key, config_value, description, created_at, updated_at
                FROM control_plane_runtime_config
                WHERE env_id = %s::uuid
                  AND config_key = ANY(%s)
                ORDER BY config_key
                """,
                (str(environment.env_id), list(values.keys())),
            )
            rows = cur.fetchall()

        return ControlPlaneRuntimeConfigBulkUpsertResponse(
            items=[ControlPlaneRuntimeConfigItem(**row) for row in rows],
            total=len(rows),
        )
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn is not None:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/environments", response_model=ListEnvironmentsResponse)
def list_environments(
    _: dict = Depends(get_current_user),
):

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None

    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    e.env_id::text,
                    e.name,
                    e.gcp_project_id,
                    e.region,
                    e.default_network,
                    e.created_by,
                    e.created_at,
                    COUNT(p.pipeline_id) AS pipeline_count
                FROM environments e
                LEFT JOIN pipelines p
                    ON e.env_id = p.env_id
                GROUP BY
                    e.env_id,
                    e.name,
                    e.gcp_project_id,
                    e.region,
                    e.default_network,
                    e.created_by,
                    e.created_at
                ORDER BY e.created_at DESC
                """
            )

            rows = cur.fetchall()

        environments = []

        for row in rows:
            environments.append(
                EnvironmentResponse(
                    env_id=row["env_id"],
                    name=row["name"],
                    gcp_project_id=row["gcp_project_id"],
                    region=row["region"],
                    default_network=row["default_network"],
                    pipeline_count=row["pipeline_count"],
                    created_by=row["created_by"],
                    created_at=row["created_at"],
                )
            )

        return ListEnvironmentsResponse(
            environments=environments,
            total=len(environments),
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/platform-config", response_model=PlatformConfigListResponse)
def list_platform_config(
    user: dict = Depends(get_current_user),
) -> PlatformConfigListResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT config_key, config_value, config_type, description, created_at, updated_at
                FROM platform_config
                ORDER BY config_key
                """
            )
            rows = cur.fetchall()

        items = [PlatformConfigItem(**row) for row in rows]
        return PlatformConfigListResponse(items=items, total=len(items))
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn is not None:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/platform-config/{config_key}", response_model=PlatformConfigItem)
def get_platform_config(
    config_key: str,
    _: dict = Depends(get_current_user),
) -> PlatformConfigItem:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT config_key, config_value, config_type, description, created_at, updated_at
                FROM platform_config
                WHERE config_key = %s
                """,
                (config_key,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"platform_config key '{config_key}' not found")

        return PlatformConfigItem(**row)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/platform-config", response_model=PlatformConfigUpsertResponse, status_code=201)
def upsert_platform_config(
    req: PlatformConfigUpsertRequest,
    response: Response,
    user: dict = Depends(get_current_user),
) -> PlatformConfigUpsertResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        normalized_type = _normalize_platform_config_type(req.config_type)
        current_environment = _sync_current_environment_metadata(
            db_conn,
            created_by="api",
            sync_config=False,
        )
        env_id = str(current_environment.env_id)
        gcp_project_id = str(current_environment.gcp_project_id)
        env_name = str(current_environment.name)
        region = str(current_environment.region)

        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM platform_config WHERE config_key = %s",
                (req.config_key,),
            )
            exists = cur.fetchone() is not None

        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                INSERT INTO platform_config (
                    env_id, config_key, config_value, config_type, description, created_at, updated_at
                ) VALUES (
                    %s::uuid, %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (config_key) DO UPDATE SET
                    env_id = EXCLUDED.env_id,
                    config_value = EXCLUDED.config_value,
                    config_type = EXCLUDED.config_type,
                    description = EXCLUDED.description,
                    updated_at = EXCLUDED.updated_at
                RETURNING config_key, config_value, config_type, description, created_at, updated_at
                """,
                (
                    env_id,
                    req.config_key,
                    req.config_value,
                    normalized_type,
                    req.description,
                    now,
                    now,
                ),
            )
            row = cur.fetchone()
        _upsert_platform_config_manifest_entries(
            env_id=env_id,
            gcp_project_id=gcp_project_id,
            env_name=env_name,
            region=region,
            values={
                req.config_key: (
                    req.config_value,
                    normalized_type,
                    req.description,
                )
            },
            updated_by=user.get("email", "api"),
        )
        db_conn.commit()
        _invalidate_platform_config_cache()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="platform_config",
            entity_key=req.config_key,
            action="update" if exists else "create",
            diff={"config_type": normalized_type, "description": req.description},
            user=user.get("email", "api"),
        )
        response.status_code = 200 if exists else 201
        return PlatformConfigUpsertResponse(**row, created=not exists)
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/platform-config/bulk", response_model=PlatformConfigBulkUpsertResponse, status_code=201)
def bulk_upsert_platform_config(
    req: PlatformConfigBulkUpsertRequest,
    response: Response,
    user: dict = Depends(get_current_user),
) -> PlatformConfigBulkUpsertResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    if not req.items:
        raise HTTPException(status_code=422, detail="At least one platform config item is required")

    normalized_items: dict[str, PlatformConfigUpsertRequest] = {}
    for item in req.items:
        config_key = item.config_key.strip()
        if not config_key:
            raise HTTPException(status_code=422, detail="Config key is required for every item")
        normalized_items[config_key] = PlatformConfigUpsertRequest(
            config_key=config_key,
            config_value=item.config_value,
            config_type=_normalize_platform_config_type(item.config_type),
            description=item.description,
        )

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        current_environment = _sync_current_environment_metadata(
            db_conn,
            created_by=user.get("email", "api"),
            sync_config=False,
        )
        env_id = str(current_environment.env_id)
        existing_keys: set[str] = set()

        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT config_key FROM platform_config WHERE config_key = ANY(%s)",
                (list(normalized_items.keys()),),
            )
            existing_keys = {str(row[0]) for row in cur.fetchall()}

        saved_rows: list[PlatformConfigUpsertResponse] = []
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            for item in normalized_items.values():
                cur.execute(
                    """
                    INSERT INTO platform_config (
                        env_id, config_key, config_value, config_type, description, created_at, updated_at
                    ) VALUES (
                        %s::uuid, %s, %s, %s, %s, %s, %s
                    )
                    ON CONFLICT (config_key) DO UPDATE SET
                        env_id = EXCLUDED.env_id,
                        config_value = EXCLUDED.config_value,
                        config_type = EXCLUDED.config_type,
                        description = EXCLUDED.description,
                        updated_at = EXCLUDED.updated_at
                    RETURNING config_key, config_value, config_type, description, created_at, updated_at
                    """,
                    (
                        env_id,
                        item.config_key,
                        item.config_value,
                        item.config_type,
                        item.description,
                        now,
                        now,
                    ),
                )
                row = cur.fetchone()
                saved_rows.append(
                    PlatformConfigUpsertResponse(
                        **row,
                        created=item.config_key not in existing_keys,
                    )
                )

        _upsert_platform_config_manifest_entries(
            env_id=env_id,
            gcp_project_id=str(current_environment.gcp_project_id),
            env_name=str(current_environment.name),
            region=str(current_environment.region),
            values={
                item.config_key: (
                    item.config_value,
                    item.config_type,
                    item.description,
                )
                for item in normalized_items.values()
            },
            updated_by=user.get("email", "api"),
        )
        db_conn.commit()
        _invalidate_platform_config_cache()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="platform_config",
            entity_key="bulk",
            action="bulk_upsert",
            diff={
                "config_keys": sorted(normalized_items.keys()),
                "created_keys": sorted(key for key in normalized_items if key not in existing_keys),
                "updated_keys": sorted(key for key in normalized_items if key in existing_keys),
            },
            user=user.get("email", "api"),
        )
        response.status_code = 200 if all(item.config_key in existing_keys for item in normalized_items.values()) else 201
        return PlatformConfigBulkUpsertResponse(items=saved_rows, total=len(saved_rows))
    except HTTPException:
        if db_conn:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.delete("/api/v1/platform-config/{config_key}", response_model=PlatformConfigDeleteResponse)
def delete_platform_config(
    config_key: str,
    user: dict = Depends(get_current_user),
) -> PlatformConfigDeleteResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        current_environment = _sync_current_environment_metadata(
            db_conn,
            created_by=user.get("email", "api"),
            sync_config=False,
        )
        with db_conn.cursor() as cur:
            cur.execute(
                "DELETE FROM platform_config WHERE config_key = %s",
                (config_key,),
            )
            deleted = cur.rowcount > 0

        if not deleted:
            raise HTTPException(status_code=404, detail=f"platform_config key '{config_key}' not found")

        _delete_platform_config_manifest_entry(
            env_id=str(current_environment.env_id),
            gcp_project_id=str(current_environment.gcp_project_id),
            config_key=config_key,
            updated_by=user.get("email", "api"),
        )
        db_conn.commit()
        _invalidate_platform_config_cache()
        _audit(
            db_conn,
            env_id=str(current_environment.env_id),
            entity_type="platform_config",
            entity_key=config_key,
            action="delete",
            user=user.get("email", "api"),
        )
        return PlatformConfigDeleteResponse(config_key=config_key, deleted=True)
    except HTTPException:
        if db_conn is not None:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn is not None:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
# ---------------------------------------------------------------------------
# UI - Dashboard  endpoints
# ---------------------------------------------------------------------------

# High-level summary for the authenticated user's environments. Powers the landing page card grid: 
# pipeline counts, recent failure counts, overall DQ health, and cost this week.
@app.get("/api/v1/dashboard/summary", response_model=DashboardSummaryResponse)
def get_dashboard_summary(
    env_id: str | None = Query(default=None, description="Scope to one environment UUID"),
    current_user: dict = Depends(get_current_user),
) -> DashboardSummaryResponse:
    """
    High-level summary for the authenticated user's environments.
    Powers the landing page card grid: pipeline counts, recent failure counts,
    overall DQ health, and cost this week.
    """
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
 
            # ── 1. Environment count ──────────────────────────────────────
            if env_id:
                cur.execute(
                    "SELECT COUNT(*)::int AS cnt FROM environments WHERE env_id = %s",
                    (env_id,),
                )
            else:
                cur.execute("SELECT COUNT(*)::int AS cnt FROM environments")
            env_count: int = cur.fetchone()["cnt"]
 
            # ── 2. Pipeline counts ────────────────────────────────────────
            env_filter_sql = "AND p.env_id = %s" if env_id else ""
            env_params = (env_id,) if env_id else ()
 
            cur.execute(
                f"""
                SELECT
                    COUNT(*)::int                                        AS total,
                    COUNT(*) FILTER (WHERE p.state = 'active')::int     AS active,
                    COUNT(*) FILTER (WHERE p.state = 'paused')::int     AS paused
                FROM pipelines p
                WHERE 1=1
                {env_filter_sql}
                """,
                env_params,
            )
            pipeline_row = cur.fetchone()
 
            # Pipelines that had at least one failed run in the last 24 h.
            # Covers both streaming (streaming_instance_registry) and
            # batch (batch_run_log) pipelines.
            cur.execute(
                f"""
                SELECT COUNT(DISTINCT sub.pipeline_id)::int AS cnt
                FROM (
                    -- streaming failures
                    SELECT sir.pipeline_id::text AS pipeline_id
                    FROM   streaming_instance_registry sir
                    JOIN   streaming_pipelines       sp  ON sp.pipeline_id = sir.pipeline_id
                    JOIN   pipelines                 p   ON p.pipeline_id  = sp.pipeline_id
                    WHERE  sir.status      = 'failed'
                      AND  sir.started_at >= NOW() - INTERVAL '24 hours'
                    {env_filter_sql}
 
                    UNION ALL
 
                    -- batch failures (batch_run_log → batch_table_config → batch_job → pipelines)
                    SELECT bj.job_id::text AS pipeline_id
                    FROM   batch_run_log     brl
                    JOIN   batch_table_config btc ON btc.table_config_id = brl.table_config_id
                    JOIN   batch_job          bj  ON bj.job_id           = btc.job_id
                    JOIN   pipelines          p   ON p.pipeline_id       = bj.job_id
                    WHERE  brl.status      = 'failed'
                      AND  brl.start_time >= NOW() - INTERVAL '24 hours'
                    {env_filter_sql}
                ) sub
                """,
                env_params + env_params,   # params used twice (streaming + batch)
            )
            failed_pipelines_24h: int = cur.fetchone()["cnt"]
 
            # ── 3. Run stats — last 24 h ──────────────────────────────────
            cur.execute(
                f"""
                SELECT
                    COUNT(*)::int                                          AS total,
                    COUNT(*) FILTER (WHERE status = 'success')::int       AS successful,
                    COUNT(*) FILTER (WHERE status = 'failed')::int        AS failed
                FROM (
                    -- streaming runs
                    SELECT sir.status
                    FROM   streaming_instance_registry sir
                    JOIN   streaming_pipelines         sp  ON sp.pipeline_id = sir.pipeline_id
                    JOIN   pipelines                   p   ON p.pipeline_id  = sp.pipeline_id
                    WHERE  sir.started_at >= NOW() - INTERVAL '24 hours'
                    {env_filter_sql}
 
                    UNION ALL
 
                    -- batch runs
                    SELECT brl.status
                    FROM   batch_run_log      brl
                    JOIN   batch_table_config btc ON btc.table_config_id = brl.table_config_id
                    JOIN   batch_job          bj  ON bj.job_id           = btc.job_id
                    JOIN   pipelines          p   ON p.pipeline_id       = bj.job_id
                    WHERE  brl.start_time >= NOW() - INTERVAL '24 hours'
                    {env_filter_sql}
                ) runs
                """,
                env_params + env_params,
            )
            run_row = cur.fetchone()
            run_total: int = run_row["total"]
            run_successful: int = run_row["successful"]
            run_failed: int = run_row["failed"]
            success_rate = round((run_successful / run_total * 100), 1) if run_total else 0.0
 
            # ── 4. DQ health — last 24 h ──────────────────────────────────
            #
            # rules_evaluated  = SUM of rows_checked across all dq_run_log rows
            # pass_rate_pct    = weighted average of pass_rate_pct
            # pipelines_with_failures = distinct pipelines whose last DQ run
            #                           is FAILURE or ERROR.
            cur.execute(
                f"""
                SELECT
                    COALESCE(SUM(drl.rows_checked), 0)::bigint        AS rules_evaluated,
                    ROUND(
                        CASE WHEN SUM(drl.rows_checked) > 0
                             THEN SUM(drl.rows_checked - COALESCE(drl.rows_failed, 0))
                                  * 100.0 / SUM(drl.rows_checked)
                             ELSE 100.0
                        END, 1
                    )                                                  AS pass_rate_pct
                FROM dq_run_log drl
                LEFT JOIN batch_table_config btc ON btc.table_config_id = drl.table_config_id
                LEFT JOIN batch_job          bj  ON bj.job_id           = btc.job_id
                LEFT JOIN pipelines p
                       ON p.pipeline_id = COALESCE(drl.streaming_pipeline_id, bj.job_id)
                WHERE drl.executed_at >= NOW() - INTERVAL '24 hours'
                {("AND p.env_id = %s" if env_id else "")}
                """,
                (env_id,) if env_id else (),
            )
            dq_agg_row = cur.fetchone()
 
            cur.execute(
                f"""
                SELECT COUNT(DISTINCT pipeline_id)::int AS cnt
                FROM (
                    SELECT DISTINCT ON (COALESCE(drl.streaming_pipeline_id, bj.job_id))
                           COALESCE(drl.streaming_pipeline_id, bj.job_id) AS pipeline_id,
                           drl.status
                    FROM   dq_run_log drl
                    LEFT JOIN batch_table_config btc ON btc.table_config_id = drl.table_config_id
                    LEFT JOIN batch_job          bj  ON bj.job_id           = btc.job_id
                    LEFT JOIN pipelines p
                           ON p.pipeline_id = COALESCE(drl.streaming_pipeline_id, bj.job_id)
                    WHERE  COALESCE(drl.streaming_pipeline_id, bj.job_id) IS NOT NULL
                      AND  drl.executed_at >= NOW() - INTERVAL '24 hours'
                    {("AND p.env_id = %s" if env_id else "")}
                    ORDER  BY COALESCE(drl.streaming_pipeline_id, bj.job_id), drl.executed_at DESC
                ) latest
                WHERE status IN ('FAILURE', 'ERROR')
                """,
                (env_id,) if env_id else (),
            )
            dq_failing_pipelines: int = cur.fetchone()["cnt"]
 
            # ── 5. Cost this week ─────────────────────────────────────────
            # Derived from batch_run_resource_log (streaming has no cost table).
            cur.execute(
                f"""
                SELECT COALESCE(SUM(rrl.estimated_cost_usd), 0.0) AS cost
                FROM   batch_run_resource_log rrl
                JOIN   batch_job              bj ON bj.job_id     = rrl.pipeline_id
                JOIN   pipelines              p  ON p.pipeline_id = bj.job_id
                WHERE  rrl.started_at >= date_trunc('week', NOW())
                {env_filter_sql}
                """,
                env_params,
            )
            cost_this_week: float = float(cur.fetchone()["cost"] or 0.0)
 
            # ── 6. Alerts currently firing ────────────────────────────────
            cur.execute(
                f"""
                SELECT COUNT(*)::int AS cnt
                FROM   pipeline_alert_config pac
                JOIN   pipelines             p ON p.pipeline_id = pac.pipeline_id
                WHERE  pac.enabled = TRUE
                {env_filter_sql}
                """,
                env_params,
            )
            alerts_firing: int = cur.fetchone()["cnt"]
 
    except Exception as exc:
        logger.error("dashboard_summary error: %s", exc)
        raise HTTPException(status_code=500, detail=f"Failed to fetch dashboard summary: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
 
    return DashboardSummaryResponse(
        environments=env_count,
        pipelines=DashboardPipelineCounts(
            total=pipeline_row["total"],
            active=pipeline_row["active"],
            paused=pipeline_row["paused"],
            failed_last_24h=failed_pipelines_24h,
        ),
        runs_last_24h=DashboardRunStats(
            total=run_total,
            successful=run_successful,
            failed=run_failed,
            success_rate=success_rate,
        ),
        dq=DashboardDQHealth(
            rules_evaluated_last_24h=int(dq_agg_row["rules_evaluated"] or 0),
            pass_rate_pct=float(dq_agg_row["pass_rate_pct"] or 100.0),
            pipelines_with_failures=dq_failing_pipelines,
        ),
        cost_this_week_usd=round(cost_this_week, 2),
        alerts_firing=alerts_firing,
    )



# Single-pipeline health card for the pipeline detail page. Consolidates run success rate, 
# last run status, DQ pass rate, active alerts, and last deployment info. 
@app.get("/api/v1/pipelines/{pipeline_id}/health", response_model=PipelineHealthResponse)
def get_pipeline_health(
    pipeline_id: str,
    current_user: dict = Depends(get_current_user),
) -> PipelineHealthResponse:
    """
    Single-pipeline health card.
    Consolidates run success rate, last run status, DQ pass rate,
    active alerts count, and last deployment info.
    Returns 404 if the pipeline_id does not exist.
    """
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
 
            # ── 1. Pipeline existence + base fields ───────────────────────
            cur.execute(
                """
                SELECT pipeline_id::text, name, pipeline_type, state
                FROM   pipelines
                WHERE  pipeline_id = %s
                """,
                (pipeline_id,),
            )
            pipeline_row = cur.fetchone()
            if pipeline_row is None:
                raise HTTPException(status_code=404, detail=f"Pipeline '{pipeline_id}' not found")
 
            pipeline_type: str = pipeline_row["pipeline_type"]   # 'streaming' | 'batch'
 
            # ── 2. Last run ───────────────────────────────────────────────
            last_run_data: dict | None = None
 
            if pipeline_type == "streaming":
                cur.execute(
                    """
                    SELECT
                        instance_id                     AS run_id,
                        status,
                        started_at,
                        duration_seconds,
                        events_processed
                    FROM   streaming_instance_registry
                    WHERE  pipeline_id = %s
                    ORDER  BY started_at DESC NULLS LAST
                    LIMIT  1
                    """,
                    (pipeline_id,),
                )
                lr = cur.fetchone()
                if lr:
                    last_run_data = dict(lr)
 
            else:
                # batch: aggregate the last dag_run_id across all table tasks
                cur.execute(
                    """
                    SELECT
                        brl.dag_run_id                              AS run_id,
                        MAX(brl.start_time)                         AS started_at,
                        CASE WHEN bool_or(brl.status = 'failed')
                             THEN 'failed'
                             ELSE 'success'
                        END                                         AS status,
                        EXTRACT(EPOCH FROM (
                            MAX(brl.end_time) - MIN(brl.start_time)
                        ))::int                                     AS duration_seconds,
                        SUM(COALESCE(brl.rows_upserted, 0))::int   AS events_processed
                    FROM   batch_run_log      brl
                    JOIN   batch_table_config btc ON btc.table_config_id = brl.table_config_id
                    JOIN   batch_job          bj  ON bj.job_id           = btc.job_id
                    WHERE  bj.job_id = %s
                    GROUP  BY brl.dag_run_id
                    ORDER  BY started_at DESC NULLS LAST
                    LIMIT  1
                    """,
                    (pipeline_id,),
                )
                lr = cur.fetchone()
                if lr:
                    last_run_data = dict(lr)
 
            # ── 3. Run stats — last 7 days ────────────────────────────────
            if pipeline_type == "streaming":
                cur.execute(
                    """
                    SELECT
                        COUNT(*)::int                                         AS total_runs,
                        ROUND(
                            COUNT(*) FILTER (WHERE status = 'success') * 100.0
                            / NULLIF(COUNT(*), 0), 1
                        )                                                    AS success_rate,
                        ROUND(AVG(duration_seconds), 1)                      AS avg_duration_seconds
                    FROM   streaming_instance_registry
                    WHERE  pipeline_id = %s
                      AND  started_at >= NOW() - INTERVAL '7 days'
                    """,
                    (pipeline_id,),
                )
            else:
                cur.execute(
                    """
                    SELECT
                        COUNT(DISTINCT brl.dag_run_id)::int                       AS total_runs,
                        ROUND(
                            COUNT(DISTINCT brl.dag_run_id) FILTER (
                                WHERE NOT EXISTS (
                                    SELECT 1 FROM batch_run_log brl2
                                    WHERE  brl2.dag_run_id     = brl.dag_run_id
                                      AND  brl2.table_config_id IN (
                                               SELECT btc2.table_config_id
                                               FROM batch_table_config btc2
                                               WHERE btc2.job_id = bj.job_id
                                           )
                                      AND  brl2.status = 'failed'
                                )
                            ) * 100.0 / NULLIF(COUNT(DISTINCT brl.dag_run_id), 0), 1
                        )                                                         AS success_rate,
                        ROUND(AVG(
                            EXTRACT(EPOCH FROM (brl.end_time - brl.start_time))
                        ), 1)                                                     AS avg_duration_seconds
                    FROM   batch_run_log      brl
                    JOIN   batch_table_config btc ON btc.table_config_id = brl.table_config_id
                    JOIN   batch_job          bj  ON bj.job_id           = btc.job_id
                    WHERE  bj.job_id   = %s
                      AND  brl.start_time >= NOW() - INTERVAL '7 days'
                    """,
                    (pipeline_id,),
                )
            run_stats_row = cur.fetchone()
 
            # ── 4. DQ health — last 7 days ────────────────────────────────
            cur.execute(
                """
                WITH pipeline_dq AS (
                    SELECT drl.*
                    FROM   dq_run_log drl
                    LEFT JOIN batch_table_config btc ON btc.table_config_id = drl.table_config_id
                    LEFT JOIN batch_job          bj  ON bj.job_id           = btc.job_id
                    WHERE  drl.streaming_pipeline_id = %s
                       OR  bj.job_id = %s
                )
                SELECT
                    ROUND(
                        CASE WHEN SUM(rows_checked) > 0
                             THEN SUM(rows_checked - COALESCE(rows_failed, 0))
                                  * 100.0 / SUM(rows_checked)
                             ELSE 100.0
                        END, 1
                    )                       AS pass_rate_pct,
                    (
                        SELECT status
                        FROM   pipeline_dq
                        ORDER  BY executed_at DESC NULLS LAST
                        LIMIT  1
                    )                       AS last_run_status
                FROM   pipeline_dq
                WHERE  executed_at >= NOW() - INTERVAL '7 days'
                """,
                (pipeline_id, pipeline_id),
            )
            dq_row = cur.fetchone()
 
            # ── 5. Alerts currently enabled for this pipeline ─────────────
            cur.execute(
                """
                SELECT COUNT(*)::int AS cnt
                FROM   pipeline_alert_config
                WHERE  pipeline_id = %s
                  AND  enabled = TRUE
                """,
                (pipeline_id,),
            )
            alerts_firing: int = cur.fetchone()["cnt"]
 
            # ── 6. Last deployment ────────────────────────────────────────
            cur.execute(
                """
                SELECT
                    deployment_id,
                    config_version,
                    triggered_by,
                    started_at  AS deployed_at
                FROM   deployments
                WHERE  pipeline_id = %s
                  AND  status      = 'SUCCEEDED'
                ORDER  BY started_at DESC NULLS LAST
                LIMIT  1
                """,
                (pipeline_id,),
            )
            dep_row = cur.fetchone()
 
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("pipeline_health error pipeline_id=%s: %s", pipeline_id, exc)
        raise HTTPException(status_code=500, detail=f"Failed to fetch pipeline health: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
 
    # ── Assemble response ─────────────────────────────────────────────────
    last_run: PipelineHealthLastRun | None = None
    if last_run_data:
        last_run = PipelineHealthLastRun(
            run_id=str(last_run_data["run_id"]),
            status=str(last_run_data["status"]),
            started_at=last_run_data.get("started_at"),
            duration_seconds=last_run_data.get("duration_seconds"),
            events_processed=last_run_data.get("events_processed"),
        )
 
    run_stats = PipelineHealthRunStats7d(
        total_runs=int(run_stats_row["total_runs"] or 0),
        success_rate=float(run_stats_row["success_rate"] or 0.0),
        avg_duration_seconds=(
            float(run_stats_row["avg_duration_seconds"])
            if run_stats_row["avg_duration_seconds"] is not None
            else None
        ),
    )
 
    dq_health = PipelineHealthDQHealth7d(
        pass_rate_pct=(
            float(dq_row["pass_rate_pct"])
            if dq_row and dq_row["pass_rate_pct"] is not None
            else None
        ),
        last_run_status=dq_row["last_run_status"] if dq_row else None,
    )
 
    last_deployed: PipelineHealthLastDeployed | None = None
    if dep_row:
        last_deployed = PipelineHealthLastDeployed(
            deployment_id=str(dep_row["deployment_id"]),
            config_version=int(dep_row["config_version"]),
            triggered_by=dep_row.get("triggered_by"),
            deployed_at=dep_row.get("deployed_at"),
        )
 
    logger.info(
        "pipeline_health pipeline_id=%s type=%s by=%s",
        pipeline_id, pipeline_type, current_user.get("email"),
    )
 
    return PipelineHealthResponse(
        pipeline_id=str(pipeline_row["pipeline_id"]),
        name=str(pipeline_row["name"]),
        state=str(pipeline_row["state"]),
        last_run=last_run,
        run_stats_7d=run_stats,
        dq_health_7d=dq_health,
        alerts_firing=alerts_firing,
        last_deployed=last_deployed,
    )
@app.get("/api/v1/dashboard/activity")
def get_dashboard_activity(
    env_id: Optional[str] = Query(None, description="Filter by environment UUID"),
    pipeline_type: Optional[str] = Query(None, description="Filter by pipeline type: streaming or batch"),
    limit: int = Query(50, ge=1, le=200),
    _: dict = Depends(get_current_user),
) -> dict:
    """Recent platform activity — deployments, streaming runs, and batch runs combined."""
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            env_filter = "AND p.env_id = %s::uuid" if env_id else ""
            pipeline_filter = "AND p.pipeline_type = %s" if pipeline_type else ""
            filters_params = []
            for _subquery in range(4):
                if env_id:
                    filters_params.append(env_id)
                if pipeline_type:
                    filters_params.append(pipeline_type)
            cur.execute(
                f"""
                SELECT activity_type, pipeline_id, pipeline_type, pipeline_name, run_id,
                       status, occurred_at, detail
                FROM (
                    -- Deployments
                    SELECT
                        'deployment'            AS activity_type,
                        d.pipeline_id::text     AS pipeline_id,
                        p.pipeline_type          AS pipeline_type,
                        p.name                  AS pipeline_name,
                        d.deployment_id::text   AS run_id,
                        d.status                AS status,
                        d.started_at            AS occurred_at,
                        d.triggered_by          AS detail
                    FROM deployments d
                    JOIN pipelines p ON p.pipeline_id = d.pipeline_id
                    WHERE 1=1 {env_filter} {pipeline_filter}

                    UNION ALL

                    -- Runtime control audit events
                    SELECT
                        a.action                AS activity_type,
                        a.entity_id::text       AS pipeline_id,
                        p.pipeline_type         AS pipeline_type,
                        p.name                  AS pipeline_name,
                        a.audit_id::text        AS run_id,
                        CASE
                            WHEN a.action LIKE '%%failed' THEN 'failed'
                            WHEN a.action LIKE '%%completed' THEN 'completed'
                            WHEN a.action LIKE '%%started' THEN 'running'
                            ELSE 'requested'
                        END                     AS status,
                        a.created_at            AS occurred_at,
                        concat_ws(
                            ' · ',
                            NULLIF(a.diff->>'runtime_mode', ''),
                            CASE
                                WHEN COALESCE(a.deployment_id, a.diff->>'deployment_id') IS NOT NULL
                                THEN 'deployment ' || COALESCE(a.deployment_id, a.diff->>'deployment_id')
                                ELSE NULL
                            END
                        )                       AS detail
                    FROM audit_log a
                    JOIN pipelines p ON p.pipeline_id = a.entity_id
                    WHERE a.entity_type = 'pipelines'
                      AND a.action IN (
                          'runtime_pause_requested',
                          'runtime_pause_completed',
                          'runtime_pause_failed',
                          'runtime_resume_requested',
                          'runtime_resume_deployment_started',
                          'runtime_resume_completed',
                          'runtime_resume_failed'
                      )
                      {env_filter} {pipeline_filter}

                    UNION ALL

                    -- Streaming runs
                    SELECT
                        'streaming_run'         AS activity_type,
                        sir.pipeline_id::text   AS pipeline_id,
                        p.pipeline_type          AS pipeline_type,
                        p.name                  AS pipeline_name,
                        sir.instance_id         AS run_id,
                        sir.status              AS status,
                        sir.started_at          AS occurred_at,
                        sir.error_summary       AS detail
                    FROM streaming_instance_registry sir
                    JOIN pipelines p ON p.pipeline_id = sir.pipeline_id
                    WHERE 1=1 {env_filter} {pipeline_filter}

                    UNION ALL

                    -- Batch runs
                    SELECT
                        'batch_run'                 AS activity_type,
                        bj.job_id::text             AS pipeline_id,
                        p.pipeline_type              AS pipeline_type,
                        p.name                      AS pipeline_name,
                        brl.dag_run_id              AS run_id,
                        brl.status                  AS status,
                        brl.start_time              AS occurred_at,
                        concat_ws('.', btc.source_schema, btc.source_table) AS detail
                    FROM batch_run_log      brl
                    JOIN batch_table_config btc ON btc.table_config_id = brl.table_config_id
                    JOIN batch_job          bj  ON bj.job_id           = btc.job_id
                    JOIN pipelines          p   ON p.pipeline_id       = bj.job_id
                    WHERE 1=1 {env_filter} {pipeline_filter}
                ) combined
                ORDER BY occurred_at DESC NULLS LAST
                LIMIT %s
                """,
                filters_params + [limit],
            )
            rows = cur.fetchall()
        return {"activity": [dict(r) for r in rows]}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


class ConnectorUpdateRequest(_PydanticBase):
    """Body for PUT /api/v1/connectors/{connector_id}."""
    name: str | None = None
    config: dict[str, Any] | None = None
    status: str | None = None
    is_validated: bool | None = None


def _redact_connector_config(config: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of config with secret-like values redacted."""
    _SECRET_KEYS = {
        "aws_access_key_id",
        "aws_secret_access_key",
        "password",
        "secret",
        "token",
        "private_key",
        "api_key",
    }
    return {
        k: ("***" if any(s in k.lower() for s in _SECRET_KEYS) else v)
        for k, v in (config or {}).items()
    }


@app.get("/api/v1/connectors")
def list_connectors(
    env_id: str = Query(..., description="Environment UUID (required)"),
    type: str | None = Query(default=None, description="Connector type filter, e.g. aws_sqs_source"),
    status: str | None = Query(default=None, description="active | inactive"),
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """List all streaming connectors in an environment.

    Optionally filtered by `type` and/or `status`.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        filters = ["sc.env_id = %s::uuid"]
        params: list[Any] = [env_id]

        if type:
            filters.append("sc.type = %s")
            params.append(type)
        if status:
            filters.append("sc.status = %s")
            params.append(status)

        where = " AND ".join(filters)

        with db_conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT
                    sc.connector_id::text,
                    sc.name,
                    sc.type,
                    sc.status,
                    sc.created_by,
                    sc.created_at,
                    sc.updated_at
                FROM streaming_connectors sc
                WHERE {where}
                ORDER BY sc.updated_at DESC NULLS LAST
                """,
                params,
            )
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]

        connectors = [_serialize(dict(zip(cols, row))) for row in rows]
        return {"connectors": connectors, "total": len(connectors)}

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/connectors/{connector_id}")
def get_connector(
    connector_id: str,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Return full connector detail.

    Secret-like keys inside `config` are redacted (shown as '***').
    The raw `secret_ref` field (a GCP Secret Manager resource name) is
    returned as-is — it is a reference, not a secret value.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    sc.connector_id::text,
                    sc.env_id::text,
                    sc.name,
                    sc.type,
                    sc.config,
                    sc.secret_ref,
                    sc.payload_encryption_mode,
                    sc.status,
                    sc.created_by,
                    sc.created_at,
                    sc.updated_at
                FROM streaming_connectors sc
                WHERE sc.connector_id = %s::uuid
                """,
                (connector_id,),
            )
            row = cur.fetchone()
            cols = [d[0] for d in cur.description]

        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Connector '{connector_id}' not found",
            )

        record = dict(zip(cols, row))

        # Redact secret values but keep the rest of config intact
        raw_config = record.get("config") or {}
        record["config"] = _redact_connector_config(raw_config)

        return _serialize(record)

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.put("/api/v1/connectors/{connector_id}")
def update_connector(
    connector_id: str,
    req: ConnectorUpdateRequest,
    current_user: dict = Depends(get_current_user),
) -> dict[str, Any]:
    """Metadata-only update for a streaming connector.

    - Merges the supplied `config` keys into the existing config (no fields
      are deleted unless their value is explicitly set to null).
    - When setting `status` to 'inactive', raises 409 if the connector is
      still referenced by at least one active pipeline.
    - No pipeline redeployment is triggered — the worker picks up the new
      config on its next scheduled run.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    if req.name is None and req.config is None and req.status is None and req.is_validated is None:
        raise HTTPException(
            status_code=422,
            detail="At least one of 'name', 'config', 'status', or 'is_validated' must be provided",
        )

    db_conn = None
    try:
        db_conn = get_db_connection()

        # ── 1. Load current connector row ────────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    sc.connector_id::text,
                    sc.name,
                    sc.status,
                    sc.config,
                    sc.updated_at
                FROM streaming_connectors sc
                WHERE sc.connector_id = %s::uuid
                """,
                (connector_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Connector '{connector_id}' not found",
            )

        current_name, current_status, current_config = row[1], row[2], row[3] or {}

        # ── 2. Guard: disallow deactivating a connector in-use ───────────────
        if req.status == "inactive" and current_status != "inactive":
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT 1
                    FROM streaming_pipelines sp
                    JOIN pipelines p ON p.pipeline_id = sp.pipeline_id
                    WHERE sp.source_connector_id = %s::uuid
                      AND p.state NOT IN ('deleted', 'archived')
                    UNION ALL
                    SELECT 1
                    FROM streaming_pipeline_sinks sps
                    JOIN pipelines p ON p.pipeline_id = sps.pipeline_id
                    WHERE sps.connector_id = %s::uuid
                      AND p.state NOT IN ('deleted', 'archived')
                    LIMIT 1
                    """,
                    (connector_id, connector_id),
                )
                in_use = cur.fetchone()

            if in_use:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        f"Connector '{connector_id}' is referenced by one or more active "
                        "pipelines. Deactivate or redeploy those pipelines before setting "
                        "this connector to 'inactive'."
                    ),
                )

        # ── 3. Build merged config and UPDATE ────────────────────────────────
        now = datetime.now(timezone.utc).replace(tzinfo=None)

        # Shallow-merge: supplied keys win; unmentioned keys are kept as-is
        merged_config = {**current_config, **(req.config or {})}

        updates: dict[str, Any] = {"updated_at": now}
        if req.name is not None:
            clean_name = req.name.strip()
            if not clean_name:
                raise HTTPException(status_code=422, detail="Connector name cannot be blank")
            updates["name"] = clean_name
        if req.config is not None:
            updates["config"] = psycopg2.extras.Json(merged_config)
            updates["is_validated"] = bool(req.is_validated) if req.is_validated is not None else False
        elif req.is_validated is not None:
            updates["is_validated"] = bool(req.is_validated)
        if req.status is not None:
            updates["status"] = req.status

        set_clause = ", ".join(f"{k} = %s" for k in updates)
        with db_conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE streaming_connectors
                SET {set_clause}
                WHERE connector_id = %s::uuid
                """,
                list(updates.values()) + [connector_id],
            )

        db_conn.commit()

        # Resolve env_id via any pipeline that uses this connector
        try:
            with db_conn.cursor() as _cur:
                _cur.execute(
                    """
                    SELECT p.env_id::text FROM pipelines p
                    JOIN streaming_pipelines sp ON sp.pipeline_id = p.pipeline_id
                    WHERE sp.source_connector_id = %s::uuid
                    LIMIT 1
                    """,
                    (connector_id,),
                )
                _env_row = _cur.fetchone()
            _conn_env_id = _env_row[0] if _env_row else None
        except Exception:
            _conn_env_id = None
        _audit(db_conn, env_id=_conn_env_id, entity_type="connectors", entity_id=connector_id,
               action="update", diff={"config_keys": list(req.config.keys()) if req.config else []},
               user=current_user.get("email", ""))

        logger.info(
            "connector_updated connector_id=%s status=%s config_keys=%s by=%s",
            connector_id,
            req.status or current_status,
            list(req.config.keys()) if req.config else [],
            current_user.get("email"),
        )

        return {
            "connector_id": connector_id,
            "name": req.name.strip() if req.name is not None else current_name,
            "status": req.status if req.status is not None else current_status,
            "is_validated": bool(updates["is_validated"]) if "is_validated" in updates else None,
            "updated_at": now.isoformat(),
        }

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/streaming/contracts/catalog")
def list_contract_catalog(
    _: dict = Depends(get_current_user),
) -> dict:
    """Return distinct service_names with their latest contract version across all pipelines."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT DISTINCT ON (service_name)
                    service_name,
                    contract_id::text,
                    version,
                    updated_at
                FROM streaming_data_contracts
                WHERE is_active = TRUE
                ORDER BY service_name, version DESC
                """
            )
            rows = cur.fetchall()
        return {
            "services": [
                {
                    "service_name": r[0],
                    "contract_id": r[1],
                    "latest_version": r[2],
                    "updated_at": r[3].isoformat() if r[3] else None,
                }
                for r in rows
            ]
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/streaming/contracts/catalog/{service_name}")
def get_contract_by_service(
    service_name: str,
    _: dict = Depends(get_current_user),
) -> dict:
    """Return the full contract_schema for the latest active version of a service."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    contract_id::text,
                    service_name,
                    service_identifier_field,
                    service_identifier_value,
                    contract_schema,
                    version,
                    updated_at
                FROM streaming_data_contracts
                WHERE service_name = %s AND is_active = TRUE
                ORDER BY version DESC
                LIMIT 1
                """,
                (service_name,),
            )
            row = cur.fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail=f"No active contract for service '{service_name}'")
        return {
            "contract_id": row[0],
            "service_name": row[1],
            "service_identifier_field": row[2],
            "service_identifier_value": row[3],
            "contract_schema": row[4],
            "version": row[5],
            "updated_at": row[6].isoformat() if row[6] else None,
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/streaming/pipelines/{pipeline_id}/contract")
def get_pipeline_contract(
    pipeline_id: str,
    _: dict = Depends(get_current_user),
) -> dict:
    """Return the active contract and schema for a specific pipeline."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    contract_id::text,
                    service_name,
                    service_identifier_field,
                    service_identifier_value,
                    contract_schema,
                    version,
                    updated_at
                FROM streaming_data_contracts
                WHERE contract_id = (
                    SELECT COALESCE(sp.data_contract_id, p.contract_id)
                    FROM pipelines p
                    LEFT JOIN streaming_pipelines sp ON sp.pipeline_id = p.pipeline_id
                    WHERE p.pipeline_id = %s::uuid
                )
                  AND is_active = TRUE
                LIMIT 1
                """,
                (pipeline_id,),
            )
            row = cur.fetchone()
        if row is None:
            with db_conn.cursor() as cur:
                cur.execute(
                    "SELECT 1 FROM pipelines WHERE pipeline_id = %s::uuid",
                    (pipeline_id,),
                )
                pipeline_exists = cur.fetchone() is not None
            if not pipeline_exists:
                raise HTTPException(status_code=404, detail="Pipeline not found")
            return {}
        return {
            "contract_id": row[0],
            "service_name": row[1],
            "service_identifier_field": row[2],
            "service_identifier_value": row[3],
            "contract_schema": row[4],
            "version": row[5],
            "updated_at": row[6].isoformat() if row[6] else None,
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/streaming/connectors/validate")
def validate_streaming_connector(
    req: ConnectorValidationRequest,
    _: dict = Depends(get_current_user),
) -> dict:
    """Validate streaming connector connectivity before saving config.

    No database write is performed — this is a read-only test.
    """
    try:
        result = validate_streaming_connector_by_type(
            connector_type=req.connector_type,
            config={
                "queue_url": req.queue_url,
                "aws_region": req.aws_region,
                "auth_method": req.auth_method,
                "aws_oidc_role_arn": _resolve_streaming_oidc_role_arn(req.aws_oidc_role_arn),
                "aws_oidc_audience": _resolve_streaming_aws_oidc_audience(),
            },
            access_key_id=req.access_key_id,
            secret_access_key=req.secret_access_key,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Unexpected error during connector validation")
        raise HTTPException(status_code=500, detail=str(exc)) from exc

    return result


# ---------------------------------------------------------------------------
# Validate an existing streaming connector (marks is_validated = TRUE on success)
# ---------------------------------------------------------------------------

@app.post("/api/v1/streaming/connectors/{connector_id}/validate")
def validate_streaming_connector_by_id(
    connector_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """Validate a stored streaming connector and mark is_validated = TRUE on success."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT sc.type, sc.config, e.gcp_project_id, sc.env_id::text
                FROM   streaming_connectors sc
                JOIN   environments e ON e.env_id = sc.env_id
                WHERE  connector_id = %s::uuid
                """,
                (connector_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"Connector '{connector_id}' not found")

        connector_type, config, gcp_project_id, env_id = row

        resolved_config = dict(config or {})
        if connector_type == "aws_sqs_source":
            resolved_config["aws_oidc_role_arn"] = _resolve_streaming_oidc_role_arn(
                resolved_config.get("aws_oidc_role_arn")
            )
            resolved_config["aws_oidc_audience"] = _resolve_streaming_aws_oidc_audience(gcp_project_id)

            result = validate_streaming_connector_by_type(
                connector_type=connector_type,
                config=resolved_config,
                access_key_id=(
                    get_secret(str(resolved_config.get("aws_access_key_secret_id")), str(gcp_project_id))
                    if resolved_config.get("auth_method") == "access_key" and resolved_config.get("aws_access_key_secret_id")
                    else None
                ),
                secret_access_key=(
                    get_secret(str(resolved_config.get("aws_secret_access_key_secret_id")), str(gcp_project_id))
                    if resolved_config.get("auth_method") == "access_key" and resolved_config.get("aws_secret_access_key_secret_id")
                    else None
                ),
            )
        elif connector_type == "gcp_pubsub_sink":
            topic_result = validate_pubsub_topic(
                str(resolved_config.get("project_id") or ""),
                str(resolved_config.get("topic") or resolved_config.get("topic_id") or ""),
            )
            result = {"valid": True, "pubsub_topic": topic_result}
        elif connector_type == "gcp_bq_sink":
            table_result = validate_bq_table(
                str(resolved_config.get("project_id") or ""),
                str(resolved_config.get("dataset_id") or ""),
                str(resolved_config.get("table_id") or ""),
            )
            result = {"valid": True, "bigquery_table": table_result}
        else:
            raise HTTPException(
                status_code=422,
                detail=f"Connector type '{connector_type}' is not supported for validation",
            )

        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE streaming_connectors
                SET is_validated = TRUE, updated_at = NOW()
                WHERE connector_id = %s::uuid
                """,
                (connector_id,),
            )
            if connector_type in {"gcp_pubsub_sink", "gcp_bq_sink"}:
                cur.execute(
                    """
                    UPDATE streaming_pipeline_sinks
                    SET is_validated = TRUE
                    WHERE connector_id = %s::uuid
                    """,
                    (connector_id,),
                )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="connectors",
            entity_id=connector_id,
            action="validate",
            diff={"connector_type": connector_type, "is_validated": True},
            user=current_user.get("email", ""),
        )

        return {"connector_id": connector_id, "is_validated": True, **result}

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=422, detail=f"Validation failed: {exc}") from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Streaming sources standalone CRUD
# ---------------------------------------------------------------------------

_STREAMING_SOURCE_TYPE_MAP = {
    "aws_sqs": "aws_sqs_source",
}

_STREAMING_DESTINATION_TYPE_MAP = {
    "pubsub":    "gcp_pubsub_sink",
    "bigquery":  "gcp_bq_sink",
}


@app.post("/api/v1/streaming/sources", response_model=StreamingSourceResponse)
def create_streaming_source(
    req: StreamingSourceRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> StreamingSourceResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    connector_type = _STREAMING_SOURCE_TYPE_MAP.get(req.source_type)
    if not connector_type:
        raise HTTPException(
            status_code=422,
            detail=f"Unknown source_type '{req.source_type}'. Must be one of: {list(_STREAMING_SOURCE_TYPE_MAP)}",
        )

    config: dict[str, Any] = {
        "queue_url":  req.queue_url,
        "aws_region": req.aws_region,
        "auth_method": req.auth_method,
    }
    if req.aws_oidc_role_arn:
        config["aws_oidc_role_arn"] = req.aws_oidc_role_arn
    if req.auth_method == "access_key" and req.aws_access_key_secret_id:
        config["aws_access_key_secret_id"] = req.aws_access_key_secret_id
    if req.auth_method == "access_key" and req.aws_secret_key_secret_id:
        config["aws_secret_key_secret_id"] = req.aws_secret_key_secret_id

    db_conn = None
    try:
        db_conn = get_db_connection()

        # Duplicate check: same env + same queue_url
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT connector_id::text, name, type, config,
                       is_validated, status, created_at
                FROM   streaming_connectors
                WHERE  env_id = %s::uuid
                  AND  type   = %s
                  AND  config->>'queue_url' = %s
                LIMIT  1
                """,
                (req.env_id, connector_type, req.queue_url),
            )
            existing = cur.fetchone()

        if existing:
            merged_config = dict(existing[3] or {})
            merged_config.update(config)
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE streaming_connectors
                    SET name = %s,
                        config = %s::jsonb,
                        is_validated = CASE
                            WHEN %s THEN TRUE
                            WHEN %s::jsonb IS DISTINCT FROM config THEN FALSE
                            ELSE is_validated
                        END,
                        updated_at = NOW()
                    WHERE connector_id = %s::uuid
                    """,
                    (
                        req.name,
                        psycopg2.extras.Json(merged_config),
                        req.is_validated,
                        psycopg2.extras.Json(merged_config),
                        existing[0],
                    ),
                )
            db_conn.commit()
            response.status_code = 200
            return StreamingSourceResponse(
                connector_id=existing[0],
                name=req.name,
                source_type=req.source_type,
                queue_url=merged_config.get("queue_url", req.queue_url),
                aws_region=merged_config.get("aws_region", req.aws_region),
                auth_method=merged_config.get("auth_method", req.auth_method),
                aws_oidc_role_arn=merged_config.get("aws_oidc_role_arn"),
                is_validated=bool(existing[4]) or req.is_validated,
                status=existing[5],
                created_at=existing[6],
                already_exists=True,
            )

        connector_id = upsert_streaming_connector(
            db_conn=db_conn,
            env_id=req.env_id,
            name=req.name,
            connector_type=connector_type,
            config=config,
            status="active",
            created_by=req.created_by,
            is_validated=req.is_validated,
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="connectors",
            entity_id=connector_id,
            action="create",
            diff={"name": req.name, "connector_type": connector_type, "source_type": req.source_type},
            user=current_user.get("email", req.created_by),
        )
        response.status_code = 201

        # Fetch created_at
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT created_at FROM streaming_connectors WHERE connector_id = %s::uuid",
                (connector_id,),
            )
            ts_row = cur.fetchone()
        created_at = ts_row[0] if ts_row else datetime.now(timezone.utc)

        return StreamingSourceResponse(
            connector_id=connector_id,
            name=req.name,
            source_type=req.source_type,
            queue_url=req.queue_url,
            aws_region=req.aws_region,
            auth_method=req.auth_method,
            aws_oidc_role_arn=config.get("aws_oidc_role_arn"),
            is_validated=req.is_validated,
            status="active",
            created_at=created_at,
            already_exists=False,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/streaming/sources")
def list_streaming_sources(
    env_id: str = Query(...),
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT connector_id::text, name, type, config,
                       is_validated, status, created_at
                FROM   streaming_connectors
                WHERE  env_id  = %s::uuid
                  AND  type    LIKE '%%_source'
                  AND  status  = 'active'
                ORDER  BY created_at DESC
                """,
                (env_id,),
            )
            rows = cur.fetchall()

        sources = []
        for r in rows:
            cfg = r[3] or {}
            sources.append({
                "connector_id": r[0],
                "name": r[1],
                "type": r[2],
                "queue_url": cfg.get("queue_url"),
                "aws_region": cfg.get("aws_region"),
                "auth_method": cfg.get("auth_method"),
                "aws_oidc_role_arn": cfg.get("aws_oidc_role_arn"),
                "is_validated": bool(r[4]),
                "status": r[5],
                "created_at": r[6].isoformat() if r[6] else None,
            })
        return {"sources": sources, "total": len(sources)}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Streaming destinations standalone CRUD
# ---------------------------------------------------------------------------

@app.post("/api/v1/streaming/destinations", response_model=StreamingDestinationResponse)
def create_streaming_destination(
    req: StreamingDestinationRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> StreamingDestinationResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    connector_type = _STREAMING_DESTINATION_TYPE_MAP.get(req.destination_type)
    if not connector_type:
        raise HTTPException(
            status_code=422,
            detail=f"Unknown destination_type '{req.destination_type}'. Must be one of: {list(_STREAMING_DESTINATION_TYPE_MAP)}",
        )

    # Build type-specific config
    transformations = _normalize_sink_transformations(req.transformations)
    if req.destination_type == "pubsub":
        if not req.topic or not req.project_id:
            raise HTTPException(
                status_code=422,
                detail="Fields 'topic' and 'project_id' are required for destination_type='pubsub'",
            )
        config: dict[str, Any] = {"topic": req.topic, "project_id": req.project_id}
    else:  # bigquery
        if not req.target_project or not req.target_dataset or not req.target_table:
            raise HTTPException(
                status_code=422,
                detail="Fields 'target_project', 'target_dataset', 'target_table' are required for destination_type='bigquery'",
            )
        config = {
            "project_id": req.target_project,
            "dataset_id": req.target_dataset,
            "table_id": req.target_table,
        }
    if transformations:
        config["transformations"] = transformations

    db_conn = None
    try:
        db_conn = get_db_connection()

        # Duplicate check by (env_id, name)
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT connector_id::text, name, type, config,
                       is_validated, status, created_at
                FROM   streaming_connectors
                WHERE  env_id = %s::uuid
                  AND  name   = %s
                  AND  type   = %s
                LIMIT  1
                """,
                (req.env_id, req.name, connector_type),
            )
            existing = cur.fetchone()

        if existing:
            if req.is_validated and not bool(existing[4]):
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE streaming_connectors
                        SET is_validated = TRUE, updated_at = NOW()
                        WHERE connector_id = %s::uuid
                        """,
                        (existing[0],),
                    )
                db_conn.commit()
            response.status_code = 200
            return StreamingDestinationResponse(
                connector_id=existing[0],
                name=existing[1],
                destination_type=req.destination_type,
                config=existing[3] or {},
                is_validated=bool(existing[4]) or req.is_validated,
                status=existing[5],
                created_at=existing[6],
                already_exists=True,
            )

        connector_id = upsert_streaming_connector(
            db_conn=db_conn,
            env_id=req.env_id,
            name=req.name,
            connector_type=connector_type,
            config=config,
            status="active",
            created_by=req.created_by,
            is_validated=req.is_validated,
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="connectors",
            entity_id=connector_id,
            action="create",
            diff={"name": req.name, "connector_type": connector_type, "destination_type": req.destination_type},
            user=current_user.get("email", req.created_by),
        )
        response.status_code = 201

        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT created_at FROM streaming_connectors WHERE connector_id = %s::uuid",
                (connector_id,),
            )
            ts_row = cur.fetchone()
        created_at = ts_row[0] if ts_row else datetime.now(timezone.utc)

        return StreamingDestinationResponse(
            connector_id=connector_id,
            name=req.name,
            destination_type=req.destination_type,
            config=config,
            is_validated=req.is_validated,
            status="active",
            created_at=created_at,
            already_exists=False,
        )

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/streaming/sinks", response_model=StreamingPipelineSinkResponse)
@app.post("/api/v1/streaming/pipeline-sinks", response_model=StreamingPipelineSinkResponse)
def create_streaming_pipeline_sink(
    req: StreamingPipelineSinkRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> StreamingPipelineSinkResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    connector_type = _STREAMING_DESTINATION_TYPE_MAP.get(req.destination_type)
    if not connector_type:
        raise HTTPException(
            status_code=422,
            detail=f"Unknown destination_type '{req.destination_type}'. Must be one of: {list(_STREAMING_DESTINATION_TYPE_MAP)}",
        )

    transformations = _normalize_sink_transformations(req.transformations)
    if req.destination_type == "pubsub":
        if not req.topic or not req.project_id:
            raise HTTPException(status_code=422, detail="Fields 'topic' and 'project_id' are required for pubsub sinks")
        config: dict[str, Any] = {"topic": req.topic, "project_id": req.project_id}
        sink_type = "pubsub"
    else:
        if not req.target_project or not req.target_dataset or not req.target_table:
            raise HTTPException(
                status_code=422,
                detail="Fields 'target_project', 'target_dataset', and 'target_table' are required for bigquery sinks",
            )
        config = {
            "project_id": req.target_project,
            "dataset_id": req.target_dataset,
            "table_id": req.target_table,
        }
        sink_type = "bigquery_storage_write"
    if transformations:
        config["transformations"] = transformations

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT pipeline_id::text FROM streaming_pipelines WHERE pipeline_id = %s::uuid",
                (req.pipeline_id,),
            )
            if cur.fetchone() is None:
                raise HTTPException(status_code=404, detail=f"Streaming pipeline '{req.pipeline_id}' not found")

        connector_id = upsert_streaming_connector(
            db_conn=db_conn,
            env_id=req.env_id,
            name=req.name,
            connector_type=connector_type,
            config=config,
            status="active",
            created_by=req.created_by,
            is_validated=req.is_validated,
        )
        if req.is_validated:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE streaming_connectors
                    SET is_validated = TRUE, updated_at = NOW()
                    WHERE connector_id = %s::uuid
                    """,
                    (connector_id,),
                )

        sink_id = upsert_streaming_pipeline_sink(
            db_conn=db_conn,
            pipeline_id=req.pipeline_id,
            connector_id=connector_id,
            sink_type=sink_type,
            transformations=transformations,
            enabled=req.enabled,
            is_validated=req.is_validated,
            order_index=req.order_index,
        )
        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="streaming_pipeline_sinks",
            entity_id=sink_id,
            action="upsert",
            diff={"pipeline_id": req.pipeline_id, "connector_id": connector_id, "sink_type": sink_type},
            user=current_user.get("email", req.created_by),
        )
        response.status_code = 201
        return StreamingPipelineSinkResponse(
            connector_id=connector_id,
            name=req.name,
            destination_type=req.destination_type,
            config=config,
            is_validated=req.is_validated,
            status="active",
            created_at=datetime.now(timezone.utc),
            already_exists=False,
            pipeline_id=req.pipeline_id,
            sink_id=sink_id,
            sink_type=sink_type,
            transformations=transformations,
            enabled=req.enabled,
            order_index=req.order_index,
        )
    except HTTPException:
        if db_conn:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/streaming/pipelines/draft", response_model=StreamingPipelineDraftResponse)
def upsert_streaming_pipeline_draft(
    req: StreamingPipelineDraftRequest,
    current_user: dict = Depends(get_current_user),
) -> StreamingPipelineDraftResponse:
    """Create or update reusable streaming pipeline metadata before Terraform deployment."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    if not req.sinks:
        raise HTTPException(status_code=422, detail="At least one sink is required")
    if req.runtime_mode not in {"dataflow", "cloud_function"}:
        raise HTTPException(status_code=422, detail="runtime_mode must be 'dataflow' or 'cloud_function'")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT connector_id::text, env_id::text, name, type, config
                FROM streaming_connectors
                WHERE connector_id = %s::uuid
                  AND env_id = %s::uuid
                  AND type LIKE '%%_source'
                  AND status = 'active'
                """,
                (req.source_connector_id, req.env_id),
            )
            source_row = cur.fetchone()
        if source_row is None:
            raise HTTPException(status_code=404, detail="Selected streaming source was not found")

        sink_refs: list[dict[str, Any]] = []
        for index, sink in enumerate(req.sinks):
            destination_type = (sink.destination_type or "").strip().lower()
            connector_type = _STREAMING_DESTINATION_TYPE_MAP.get(destination_type)
            if not connector_type:
                raise HTTPException(status_code=422, detail=f"Unknown destination_type '{sink.destination_type}'")

            sink_type = "pubsub" if destination_type == "pubsub" else "bigquery_storage_write"
            transformations = _normalize_sink_transformations(sink.transformations)
            if sink.routing_field:
                transformations["routing_field"] = sink.routing_field.strip()
            if sink.routing_value:
                transformations["routing_value"] = sink.routing_value.strip()
            if sink.apply_flattening is not None:
                transformations["apply_flattening"] = sink.apply_flattening
            if sink.connector_id:
                with db_conn.cursor() as cur:
                    cur.execute(
                        """
                        SELECT connector_id::text, type, config
                        FROM streaming_connectors
                        WHERE connector_id = %s::uuid
                          AND env_id = %s::uuid
                          AND status = 'active'
                        """,
                        (sink.connector_id, req.env_id),
                    )
                    existing_sink = cur.fetchone()
                if existing_sink is None:
                    raise HTTPException(status_code=404, detail=f"Sink connector '{sink.connector_id}' was not found")
                if existing_sink[1] != connector_type:
                    raise HTTPException(status_code=422, detail=f"Sink connector '{sink.connector_id}' is not {destination_type}")
                connector_id = existing_sink[0]
                existing_config = existing_sink[2] or {}
                if not transformations:
                    transformations = _normalize_sink_transformations(existing_config.get("transformations"))
                    if sink.routing_field:
                        transformations["routing_field"] = sink.routing_field.strip()
                    if sink.routing_value:
                        transformations["routing_value"] = sink.routing_value.strip()
                    if sink.apply_flattening is not None:
                        transformations["apply_flattening"] = sink.apply_flattening

            else:
                if destination_type == "pubsub":
                    if not sink.project_id or not sink.topic:
                        raise HTTPException(status_code=422, detail="project_id and topic are required for pubsub sinks")
                    config = {"project_id": sink.project_id, "topic": sink.topic}
                    name = sink.name or f"pubsub-{sink.project_id}.{sink.topic}"
                else:
                    if not sink.target_project or not sink.target_dataset or not sink.target_table:
                        raise HTTPException(
                            status_code=422,
                            detail="target_project, target_dataset, and target_table are required for bigquery sinks",
                        )
                    config = {
                        "project_id": sink.target_project,
                        "dataset_id": sink.target_dataset,
                        "table_id": sink.target_table,
                    }
                    name = sink.name or f"bq-{sink.target_project}.{sink.target_dataset}.{sink.target_table}"
                if transformations:
                    config["transformations"] = transformations
                connector_id = upsert_streaming_connector(
                    db_conn=db_conn,
                    env_id=req.env_id,
                    name=name,
                    connector_type=connector_type,
                    config=config,
                    status="active",
                    created_by=req.created_by,
                    is_validated=sink.is_validated,
                )

            sink_name = sink.name
            if sink.connector_id:
                with db_conn.cursor() as cur:
                    cur.execute("SELECT name FROM streaming_connectors WHERE connector_id = %s::uuid", (connector_id,))
                    sink_name_row = cur.fetchone()
                sink_name = sink_name_row[0] if sink_name_row else sink_name

            sink_refs.append({
                "connector_id": connector_id,
                "name": sink_name or connector_id,
                "sink_type": sink_type,
                "transformations": transformations,
                "enabled": sink.enabled,
                "is_validated": sink.is_validated,
                "order_index": sink.order_index if sink.order_index is not None else index,
            })

        sink_key = ",".join(sorted(ref["connector_id"] for ref in sink_refs))
        pipeline_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"streaming-pipeline:{req.env_id}:{req.source_connector_id}:{sink_key}"))

        with db_conn.cursor() as cur:
            cur.execute("SELECT 1 FROM streaming_pipelines WHERE pipeline_id = %s::uuid", (pipeline_id,))
            already_exists = cur.fetchone() is not None

        sink_name_part = _streaming_display_name_part("-".join(ref["name"] for ref in sink_refs), "sink")
        source_name_part = _streaming_display_name_part(source_row[2], "source")
        pipeline_name = req.pipeline_name or (
            f"streaming-{source_name_part}-to-{sink_name_part}-"
            f"{uuid.uuid5(uuid.NAMESPACE_DNS, sink_key).hex[:8]}"
        )
        upsert_pipeline(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            env_id=req.env_id,
            name=pipeline_name,
            pipeline_type="streaming",
            state="draft",
            created_by=req.created_by,
        )
        upsert_streaming_pipeline(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            source_connector_id=req.source_connector_id,
            runtime_mode=req.runtime_mode,
        )

        sink_ids: list[str] = []
        for ref in sink_refs:
            sink_ids.append(upsert_streaming_pipeline_sink(
                db_conn=db_conn,
                pipeline_id=pipeline_id,
                connector_id=ref["connector_id"],
                sink_type=ref["sink_type"],
                transformations=ref["transformations"],
                enabled=ref["enabled"],
                is_validated=ref["is_validated"],
                order_index=ref["order_index"],
            ))

        db_conn.commit()
        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="pipelines",
            entity_id=pipeline_id,
            action="upsert_draft",
            diff={
                "source_connector_id": req.source_connector_id,
                "sink_connector_ids": [ref["connector_id"] for ref in sink_refs],
                "already_exists": already_exists,
            },
            user=current_user.get("email", req.created_by),
        )
        db_conn.commit()
        return StreamingPipelineDraftResponse(
            pipeline_id=pipeline_id,
            already_exists=already_exists,
            message=(
                "A pipeline already exists for this source and sink configuration. Changes will update that pipeline."
                if already_exists
                else "Pipeline metadata saved."
            ),
            sink_ids=sink_ids,
            sink_connector_ids=[ref["connector_id"] for ref in sink_refs],
            pipeline_name=pipeline_name,
        )
    except HTTPException:
        if db_conn:
            db_conn.rollback()
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.get("/api/v1/streaming/destinations")
def list_streaming_destinations(
    env_id: str = Query(...),
    type: str | None = Query(default=None, description="Filter by destination_type: 'pubsub' or 'bigquery'"),
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    # Map friendly type param to connector type prefix
    type_filter: str | None = None
    if type == "pubsub":
        type_filter = "gcp_pubsub_sink"
    elif type == "bigquery":
        type_filter = "gcp_bq_sink"

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            if type_filter:
                cur.execute(
                    """
                    SELECT connector_id::text, name, type, config,
                           is_validated, status, created_at
                    FROM   streaming_connectors
                    WHERE  env_id  = %s::uuid
                      AND  (
                            type = %s
                            OR (%s = 'gcp_bq_sink' AND type = 'gcp_bigquery_sink')
                          )
                      AND  status  = 'active'
                    ORDER  BY created_at DESC
                    """,
                    (env_id, type_filter, type_filter),
                )
            else:
                cur.execute(
                    """
                    SELECT connector_id::text, name, type, config,
                           is_validated, status, created_at
                    FROM   streaming_connectors
                    WHERE  env_id  = %s::uuid
                      AND  (type LIKE '%%_sink' OR type = 'gcp_bigquery_sink')
                      AND  status  = 'active'
                    ORDER  BY created_at DESC
                    """,
                    (env_id,),
                )
            rows = cur.fetchall()

        destinations = []
        for row in rows:
            cfg = row.get("config") or {}
            if isinstance(cfg, str):
                try:
                    cfg = json.loads(cfg)
                except json.JSONDecodeError:
                    cfg = {}
            # Derive friendly destination_type from connector type
            connector_type = row.get("type")
            dest_type = "pubsub" if connector_type == "gcp_pubsub_sink" else "bigquery"
            destinations.append({
                "connector_id": row.get("connector_id"),
                "name": row.get("name"),
                "connector_type": connector_type,
                "destination_type": dest_type,
                "config": cfg,
                "is_validated": bool(row.get("is_validated")),
                "status": row.get("status"),
                "created_at": row["created_at"].isoformat() if row.get("created_at") else None,
            })
        return {"destinations": destinations, "total": len(destinations)}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post("/api/v1/streaming/pipelines/{pipeline_id}/dedupe-policy", response_model=StreamingDedupePolicyResponse)
def upsert_streaming_dedupe_policy_api(
    pipeline_id: str,
    req: StreamingDedupePolicyRequest,
    current_user: dict = Depends(get_current_user),
) -> StreamingDedupePolicyResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO streaming_pipeline_policy (
                    pipeline_id, event_id_path, event_time_path,
                    dedupe_window_seconds, generate_event_id, event_id_strategy
                )
                VALUES (%s::uuid, %s::text[], %s, %s, %s, %s)
                ON CONFLICT (pipeline_id) DO UPDATE SET
                    event_id_path = EXCLUDED.event_id_path,
                    event_time_path = EXCLUDED.event_time_path,
                    dedupe_window_seconds = EXCLUDED.dedupe_window_seconds,
                    generate_event_id = EXCLUDED.generate_event_id,
                    event_id_strategy = EXCLUDED.event_id_strategy
                """,
                (
                    pipeline_id,
                    (
                        req.dedupe_id_path if isinstance(req.dedupe_id_path, list)
                        else [req.dedupe_id_path] if req.dedupe_id_path
                        else req.event_id_path if isinstance(req.event_id_path, list)
                        else [req.event_id_path]
                    ),
                    req.event_time_path,
                    req.dedupe_window_seconds or 0,
                    req.generate_event_id,
                    req.event_id_strategy,
                ),
            )
            cur.execute("SELECT NOW()")
            updated_at = cur.fetchone()[0]
        db_conn.commit()
        return StreamingDedupePolicyResponse(pipeline_id=pipeline_id, updated_at=updated_at, **req.model_dump())
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# =============================================================================
# Alert configuration endpoints
# =============================================================================

@app.get("/api/v1/pipelines/{pipeline_id}/alerts")
def get_pipeline_alerts(
    pipeline_id: str,
    _: dict = Depends(get_current_user),
) -> list:
    """Return all alert config rows for a pipeline.

    Returns an empty list if the pipeline has no alert configs.
    """
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    alert_id, pipeline_id, alert_type, enabled,
                    recipients, notification_groups, slack_webhook,
                    threshold, report_cron, created_by, updated_at
                FROM pipeline_alert_config
                WHERE pipeline_id = %s
                ORDER BY alert_type
                """,
                (pipeline_id,),
            )
            cols = [d[0] for d in cur.description]
            rows = cur.fetchall()
        return [dict(zip(cols, row)) for row in rows]
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.put("/api/v1/pipelines/{pipeline_id}/alerts")
def put_pipeline_alerts(
    pipeline_id: str,
    body: list,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """Create or replace alert config rows for a pipeline.

    Body: array of alert config objects, each with:
      alert_type (required), enabled, recipients, notification_groups,
      slack_webhook, threshold, report_cron

    Upserts each row on (pipeline_id, alert_type).
    """
    _VALID_TYPES = {
        "job_failure", "daily_summary",
        "dq_failure_rate", "no_events", "lag_threshold", "cost_spike",
    }
    db_conn = None
    try:
        db_conn = get_db_connection()
        upserted = []
        with db_conn.cursor() as cur:
            for item in body:
                alert_type = item.get("alert_type", "")
                if alert_type not in _VALID_TYPES:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Invalid alert_type '{alert_type}'. "
                               f"Must be one of: {sorted(_VALID_TYPES)}",
                    )
                alert_id = str(
                    uuid.uuid5(
                        uuid.NAMESPACE_DNS,
                        f"alert:{alert_type}:{pipeline_id}",
                    )
                )
                cur.execute(
                    """
                    INSERT INTO pipeline_alert_config (
                        alert_id, pipeline_id, alert_type, enabled,
                        recipients, notification_groups, slack_webhook,
                        threshold, report_cron, created_by, updated_at
                    ) VALUES (
                        %s, %s, %s, %s,
                        %s::jsonb, %s::jsonb, %s,
                        %s::jsonb, %s, %s, NOW()
                    )
                    ON CONFLICT (pipeline_id, alert_type) DO UPDATE SET
                        enabled             = EXCLUDED.enabled,
                        recipients          = EXCLUDED.recipients,
                        notification_groups = EXCLUDED.notification_groups,
                        slack_webhook       = EXCLUDED.slack_webhook,
                        threshold           = EXCLUDED.threshold,
                        report_cron         = EXCLUDED.report_cron,
                        updated_at          = NOW()
                    RETURNING alert_id
                    """,
                    (
                        alert_id,
                        pipeline_id,
                        alert_type,
                        item.get("enabled", True),
                        json.dumps(item.get("recipients", [])),
                        json.dumps(item.get("notification_groups", [])),
                        item.get("slack_webhook"),
                        json.dumps(item.get("threshold", {})),
                        item.get("report_cron"),
                        "system",
                    ),
                )
                row = cur.fetchone()
                if row:
                    upserted.append(row[0])
        db_conn.commit()
        _env_id = _get_pipeline_env_id(db_conn, pipeline_id)
        _audit(db_conn, env_id=_env_id, entity_type="pipelines", entity_id=pipeline_id,
               action="alert_update", diff={"alert_count": len(upserted)},
               user=current_user.get("email", ""))
        return {"upserted_count": len(upserted), "alert_ids": upserted}
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Cost estimate — rough Dataflow cost for a batch table
# ---------------------------------------------------------------------------

_CLOUD_NAT_GATEWAY_PER_VM_HOUR_USD = 0.0014
_CLOUD_NAT_DATA_PROCESSING_PER_GB_USD = 0.045
_CLOUD_NAT_EXTERNAL_IP_PER_HOUR_USD = 0.005
_CLOUD_NAT_MONTHLY_HOURS = 730

@app.get("/api/v1/batch/table-configs/{table_config_id}/cost-estimate")
def get_table_cost_estimate(
    table_config_id: str,
    _: dict = Depends(get_current_user),
) -> dict:
    """Return a rough Dataflow cost estimate based on source table size.

    Reads source_estimated_bytes from batch_table_config (populated by the
    GET /tables discovery endpoint) and applies simple cost heuristics.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT source_row_count, source_estimated_bytes
                FROM batch_table_config
                WHERE table_config_id = %s::uuid
                """,
                (table_config_id,),
            )
            row = cur.fetchone()
        if not row:
            raise HTTPException(status_code=404, detail=f"Table config '{table_config_id}' not found")
        source_row_count, source_estimated_bytes = row
        if source_estimated_bytes is None:
            return {
                "table_config_id": table_config_id,
                "source_row_count": source_row_count,
                "source_estimated_bytes": None,
                "estimated_gb": None,
                "estimated_cost_usd": None,
                "note": "Size stats not yet available. Run a table discovery refresh to populate them.",
            }
        gb = source_estimated_bytes / 1e9
        dataflow_processing_cost = gb * 0.011
        dataflow_worker_hours = max(0.5, gb / 10)
        dataflow_worker_cost = dataflow_worker_hours * 0.056
        cloud_nat_gateway_cost = dataflow_worker_hours * _CLOUD_NAT_GATEWAY_PER_VM_HOUR_USD
        cloud_nat_processing_cost = gb * _CLOUD_NAT_DATA_PROCESSING_PER_GB_USD
        cloud_nat_variable_cost = cloud_nat_gateway_cost + cloud_nat_processing_cost
        cloud_nat_static_ip_monthly_cost = (
            _CLOUD_NAT_EXTERNAL_IP_PER_HOUR_USD * _CLOUD_NAT_MONTHLY_HOURS
        )
        total_estimate_usd = (
            dataflow_processing_cost
            + dataflow_worker_cost
            + cloud_nat_variable_cost
        )
        return {
            "table_config_id": table_config_id,
            "source_row_count": source_row_count,
            "source_estimated_bytes": source_estimated_bytes,
            "estimated_gb": round(gb, 4),
            "estimated_cost_usd": round(total_estimate_usd, 6),
            "cost_breakdown_usd": {
                "dataflow_processing": round(dataflow_processing_cost, 6),
                "dataflow_worker": round(dataflow_worker_cost, 6),
                "cloud_nat_gateway_worker_runtime": round(cloud_nat_gateway_cost, 6),
                "cloud_nat_data_processing": round(cloud_nat_processing_cost, 6),
                "cloud_nat_variable": round(cloud_nat_variable_cost, 6),
            },
            "cloud_nat_monthly_baseline_usd": round(cloud_nat_static_ip_monthly_cost, 2),
            "note": (
                "Rough estimate. Includes Cloud NAT variable processing/runtime cost for the table run. "
                "Cloud NAT static IP baseline is shown separately because it is a shared monthly platform cost. "
                "Actual cost depends on compression, Dataflow autoscaling, NAT sharing, and network egress."
            ),
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# ERD export — FK relationships in the source schema
# ---------------------------------------------------------------------------

@app.get("/api/v1/batch/sources/rdbms/connectors/{batch_connector_id}/erd")
def get_connection_erd(
    batch_connector_id: str,
    source_schema: str | None = Query(default=None, description="Source schema name. Defaults to DB-type default (public for Postgres, dbo for MSSQL, database name for MySQL)."),
    _: dict = Depends(get_current_user),
) -> dict:
    """Return tables (with columns) and FK relationships for ERD rendering.

    Response shape:
      {
        "tables": [{"name": "orders", "row_count": ..., "estimated_source_bytes": ...,
                    "columns": [{"name": "id", "source_type": "INTEGER", "bq_type": "INT64",
                                 "nullable": false, "primary_key": true}]}],
        "relationships": [{"source_table": "order_items", "source_column": "order_id",
                           "target_table": "orders", "target_column": "id"}]
      }
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    db_conn = None
    try:
        db_conn = get_db_connection()
        runtime_cfg = _resolve_saved_batch_connection_runtime(
            db_conn,
            batch_connector_id=batch_connector_id,
        )
        db_type = runtime_cfg["db_type"]
        jdbc_url = runtime_cfg["jdbc_url"]
        parsed = _parse_jdbc_url(jdbc_url)

        host = parsed["host"]
        port = int(parsed["port"])
        database = parsed["database"]
        if runtime_cfg["connection_mode"] == "ssh_tunnel":
            tunnel = SshTunnel(runtime_cfg["jump_host_cfg"], remote_host=host, remote_port=port)
            with tunnel:
                tables_meta = discover_tables(
                    db_type=db_type,
                    host=tunnel.local_host,
                    port=int(tunnel.local_port),
                    database=database,
                    username=runtime_cfg["username"],
                    password=runtime_cfg["password"],
                    schema=source_schema or None,
                )
                fk_rels = discover_fks(
                    db_type=db_type,
                    host=tunnel.local_host,
                    port=int(tunnel.local_port),
                    database=database,
                    username=runtime_cfg["username"],
                    password=runtime_cfg["password"],
                    schema=source_schema or None,
                )
        else:
            tables_meta = discover_tables(
                db_type=db_type,
                host=host,
                port=int(port),
                database=database,
                username=runtime_cfg["username"],
                password=runtime_cfg["password"],
                schema=source_schema or None,
            )
            fk_rels = discover_fks(
                db_type=db_type,
                host=host,
                port=int(port),
                database=database,
                username=runtime_cfg["username"],
                password=runtime_cfg["password"],
                schema=source_schema or None,
            )

        # Enrich with column info already stored in the control-plane DB
        table_col_map: dict[str, list[dict]] = {}
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT bcc.column_name, bcc.source_data_type, bcc.target_data_type,
                       bcc.is_nullable, bcc.is_primary_key, btc.source_table
                FROM batch_column_config bcc
                JOIN batch_table_config btc ON btc.table_config_id = bcc.table_config_id
                JOIN batch_connection bc ON bc.connection_id = btc.connection_id
                WHERE bc.batch_connector_id = %s::uuid
                  AND btc.active = TRUE
                ORDER BY btc.source_table, bcc.column_order
                """,
                (batch_connector_id,),
            )
            for col_name, src_type, bq_type, nullable, is_pk, tbl in cur.fetchall():
                table_col_map.setdefault(tbl, []).append({
                    "name": col_name,
                    "source_type": src_type,
                    "bq_type": bq_type,
                    "nullable": nullable,
                    "primary_key": is_pk,
                })

        return {
            "batch_connector_id": batch_connector_id,
            "tables": [
                {
                    "name": t.table_name,
                    "row_count": t.row_count,
                    "estimated_source_bytes": t.estimated_source_bytes,
                    "columns": table_col_map.get(t.table_name, []),
                }
                for t in tables_meta
            ],
            "relationships": [
                {
                    "source_table": r.source_table,
                    "source_column": r.source_column,
                    "target_table": r.target_table,
                    "target_column": r.target_column,
                }
                for r in fk_rels
            ],
        }
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Plan B — streaming contract sync endpoint
# Called by a GitHub Actions workflow on merge to main in the contracts repo.
# ---------------------------------------------------------------------------

_CONTRACTS_SYNC_SECRET = os.environ.get("CONTRACTS_SYNC_SECRET", "")


class ContractSyncItem(_PydanticBase):
    pipeline_id: str
    service_name: str
    contract_schema: dict
    target_project: str
    target_dataset: str
    target_table: str


class ContractSyncRequest(_PydanticBase):
    contracts: list[ContractSyncItem]


@app.post("/api/v1/streaming/contracts/sync")
def sync_streaming_contracts(
    req: ContractSyncRequest,
    x_sync_secret: Optional[str] = Header(default=None, alias="X-Sync-Secret"),
):
    """Upsert data contracts and sync BQ schema for streaming pipelines.

    Called by the GitHub Actions workflow in the contracts repo on PR merge.
    Authenticates via a shared secret in the X-Sync-Secret header
    (set CONTRACTS_SYNC_SECRET env var on the backend Cloud Run service).

    For each contract:
      1. Upserts streaming_data_contracts (increments version).
      2. Diffs new schema vs live BQ table and ADDs new columns immediately.
      3. Writes streaming_schema_change_log rows (bq_alter_applied=true).

    The Dataflow job's background poll will detect the version increment on
    its next cycle and reload its validation cache (BQ alter already done).
    """
    if _CONTRACTS_SYNC_SECRET:
        if not x_sync_secret or not secrets.compare_digest(x_sync_secret, _CONTRACTS_SYNC_SECRET):
            raise HTTPException(status_code=401, detail="Invalid or missing X-Sync-Secret")

    results = []
    db_conn = None
    try:
        db_conn = get_db_connection()
        for item in req.contracts:
            contract_id, new_version = upsert_streaming_data_contract(
                db_conn=db_conn,
                pipeline_id=item.pipeline_id,
                service_name=item.service_name,
                contract_schema=item.contract_schema,
                updated_by="github_actions",
            )
            old_version = new_version - 1 if new_version > 1 else 0
            changes = sync_streaming_bq_schema(
                db_conn=db_conn,
                pipeline_id=item.pipeline_id,
                service_name=item.service_name,
                contract_id=contract_id,
                old_version=old_version,
                new_version=new_version,
                new_schema=item.contract_schema,
                target_project=item.target_project,
                target_dataset=item.target_dataset,
                target_table=item.target_table,
            )
            results.append({
                "pipeline_id": item.pipeline_id,
                "service_name": item.service_name,
                "contract_id": contract_id,
                "new_version": new_version,
                "schema_changes": len(changes),
            })
        db_conn.commit()
        return {"synced": len(results), "results": results}
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

@app.post("/api/v1/pipelines/{pipeline_id}/runs", status_code=201)
def create_pipeline_run(
    pipeline_id: str,
    req: PipelineRunCreateRequest,
) -> PipelineRunCreateResponse:

    if not _has_db_connection_config():
        raise HTTPException(status_code=500, detail="DB not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO streaming_instance_registry (
                    instance_id,
                    pipeline_id,
                    runtime_type,
                    status,
                    events_processed,
                    failures,
                    log_path,
                    cpu_seconds,
                    memory_gb_seconds,
                    egress_bytes,
                    api_calls,
                    estimated_cost_usd,
                    started_at,
                    ended_at,
                    duration_seconds,
                    triggered_by
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
                )
                """,
                (
                    req.instance_id,
                    pipeline_id,
                    req.runtime_type,
                    req.status,
                    req.events_processed,
                    req.failures,
                    req.log_path,
                    req.cpu_seconds,
                    req.memory_gb_seconds,
                    req.egress_bytes,
                    json.dumps(req.api_calls) if req.api_calls else None,  # explicit JSON
                    req.estimated_cost_usd,
                    req.started_at,
                    req.ended_at,
                    req.duration_seconds,
                    req.triggered_by,
                ),
            )

        db_conn.commit()

        return PipelineRunCreateResponse(
            run_id=req.instance_id,   # ← fix: use instance_id, not req.run_id
            recorded=True,
        )

    except Exception as exc:
        logger.exception("Failed to insert pipeline run: %s", exc)
        raise HTTPException(status_code=500, detail=f"Failed to record run: {exc}")  # ← show real error

    finally:
        if db_conn:
            release_db_connection(db_conn)


@app.get("/api/v1/pipelines/{pipeline_id}/metrics",
         response_model=PipelineMetricsResponse)
def get_pipeline_metrics(
    pipeline_id: str,
    period:      str = "7d",
    granularity: str | None = None,
    _: dict = Depends(get_current_user),
) -> PipelineMetricsResponse:
    """
    Aggregate performance metrics for a pipeline over a date range.
    Supports streaming (streaming_instance_registry) and
    batch (batch_run_log + batch_run_resource_log).
    """
    # ── 1. Validate period + resolve interval ─────────────────────────────
    PERIOD_MAP = {
        "1d":  "1 day",
        "7d":  "7 days",
        "30d": "30 days",
    }
    if period not in PERIOD_MAP:
        raise HTTPException(
            status_code=422,
            detail=f"Invalid period '{period}'. Must be one of: 1d, 7d, 30d",
        )
    pg_interval = PERIOD_MAP[period]

    # Default granularity — 1h for 1d, 1 day for 7d/30d
    trunc_unit = "hour" if period == "1d" else "day"
    if granularity:
        GRANULARITY_MAP = {"1h": "hour", "1d": "day"}
        trunc_unit = GRANULARITY_MAP.get(granularity, trunc_unit)

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:

            # ── 2. Resolve pipeline type ───────────────────────────────────
            cur.execute(
                "SELECT pipeline_type FROM pipelines WHERE pipeline_id = %s::uuid",
                (pipeline_id,),
            )
            row = cur.fetchone()
            if not row:
                raise HTTPException(
                    status_code=404,
                    detail=f"Pipeline '{pipeline_id}' not found",
                )
            pipeline_type = row[0]

            # ── 3. Summary query ───────────────────────────────────────────
            if pipeline_type == "streaming":
                cur.execute(
                    """
                    SELECT
                        COUNT(*)                                            AS total_runs,
                        COUNT(*) FILTER (WHERE status = 'completed')        AS successful_runs,
                        COUNT(*) FILTER (WHERE status = 'failed')           AS failed_runs,
                        COALESCE(SUM(events_processed), 0)                  AS total_events,
                        AVG(duration_seconds)                               AS avg_duration,
                        PERCENTILE_CONT(0.95) WITHIN GROUP
                            (ORDER BY duration_seconds)                     AS p95_duration,
                        COALESCE(SUM(estimated_cost_usd), 0)                AS total_cost
                    FROM streaming_instance_registry
                    WHERE pipeline_id = %s::uuid
                      AND started_at >= NOW() - INTERVAL %s
                    """,
                    (pipeline_id, pg_interval),
                )
            else:
                # batch — join run_log → table_config → batch_job for pipeline_id
                # cost comes from batch_run_resource_log keyed on pipeline_id (= job_id)
                cur.execute(
                    """
                    SELECT
                        COUNT(DISTINCT brl.run_log_id)                          AS total_runs,
                        COUNT(DISTINCT brl.run_log_id)
                            FILTER (WHERE brl.status = 'success')               AS successful_runs,
                        COUNT(DISTINCT brl.run_log_id)
                            FILTER (WHERE brl.status = 'failed')                AS failed_runs,
                        COALESCE(SUM(brl.rows_extracted), 0)                    AS total_events,
                        AVG(brl.duration_seconds)                               AS avg_duration,
                        PERCENTILE_CONT(0.95) WITHIN GROUP
                            (ORDER BY brl.duration_seconds)                     AS p95_duration,
                        COALESCE(
                            (SELECT SUM(rrl.estimated_cost_usd)
                             FROM   batch_run_resource_log rrl
                             WHERE  rrl.pipeline_id = %s::uuid
                               AND  rrl.started_at >= NOW() - INTERVAL %s),
                            0
                        )                                                       AS total_cost
                    FROM batch_run_log brl
                    JOIN batch_table_config btc
                         ON btc.table_config_id = brl.table_config_id
                    WHERE btc.job_id    = %s::uuid
                      AND brl.start_time >= NOW() - INTERVAL %s
                    """,
                    (pipeline_id, pg_interval, pipeline_id, pg_interval),
                )

            s = cur.fetchone()
            total_runs       = int(s[0] or 0)
            successful_runs  = int(s[1] or 0)
            failed_runs      = int(s[2] or 0)
            total_events     = int(s[3] or 0)
            avg_duration     = float(s[4]) if s[4] else None
            p95_duration     = float(s[5]) if s[5] else None
            total_cost       = float(s[6]) if s[6] else None
            success_rate     = round((successful_runs / total_runs * 100), 1) \
                               if total_runs > 0 else 0.0

            # ── 4. Timeseries query ────────────────────────────────────────
            if pipeline_type == "streaming":
                cur.execute(
                    f"""
                    SELECT
                        DATE_TRUNC(%s, started_at)                              AS ts,
                        COUNT(*)                                                AS runs,
                        COALESCE(SUM(events_processed), 0)                      AS events,
                        ROUND(
                            COUNT(*) FILTER (WHERE status = 'completed')
                            * 100.0 / NULLIF(COUNT(*), 0), 1
                        )                                                       AS success_rate,
                        AVG(duration_seconds)                                   AS avg_duration,
                        COALESCE(SUM(estimated_cost_usd), 0)                    AS cost
                    FROM streaming_instance_registry
                    WHERE pipeline_id = %s::uuid
                      AND started_at >= NOW() - INTERVAL %s
                    GROUP BY 1
                    ORDER BY 1
                    """,
                    (trunc_unit, pipeline_id, pg_interval),
                )
            else:
                cur.execute(
                    f"""
                    SELECT
                        DATE_TRUNC(%s, brl.start_time)                          AS ts,
                        COUNT(DISTINCT brl.run_log_id)                          AS runs,
                        COALESCE(SUM(brl.rows_extracted), 0)                    AS events,
                        ROUND(
                            COUNT(DISTINCT brl.run_log_id)
                                FILTER (WHERE brl.status = 'success')
                            * 100.0 / NULLIF(COUNT(DISTINCT brl.run_log_id), 0), 1
                        )                                                       AS success_rate,
                        AVG(brl.duration_seconds)                               AS avg_duration,
                        0.0                                                     AS cost
                    FROM batch_run_log brl
                    JOIN batch_table_config btc
                         ON btc.table_config_id = brl.table_config_id
                    WHERE btc.job_id     = %s::uuid
                      AND brl.start_time >= NOW() - INTERVAL %s
                    GROUP BY 1
                    ORDER BY 1
                    """,
                    (trunc_unit, pipeline_id, pg_interval),
                )

            timeseries = [
                MetricsTimeseries(
                    ts=row[0].isoformat() + "Z" if row[0] else "",
                    runs=int(row[1] or 0),
                    events_processed=int(row[2] or 0),
                    success_rate=float(row[3] or 0.0),
                    avg_duration_seconds=float(row[4]) if row[4] else None,
                    cost_usd=float(row[5]) if row[5] else None,
                )
                for row in cur.fetchall()
            ]

        return PipelineMetricsResponse(
            pipeline_id=pipeline_id,
            period=period,
            summary=MetricsSummary(
                total_runs=total_runs,
                successful_runs=successful_runs,
                failed_runs=failed_runs,
                success_rate=success_rate,
                total_events_processed=total_events,
                avg_duration_seconds=avg_duration,
                p95_duration_seconds=p95_duration,
                total_cost_usd=total_cost,
            ),
            timeseries=timeseries,
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

@app.get("/api/v1/pipelines/{pipeline_id}/cost", response_model=PipelineCostResponse)
def get_pipeline_cost(
    pipeline_id: str,
    period: str = "30d",
    _: dict = Depends(get_current_user),
) -> PipelineCostResponse:
    """
    Cost summary and trend for a pipeline.
    Batch jobs also include next-run cost prediction.
    """

    # ── 1. Validate period ────────────────────────────────────────────────
    PERIOD_MAP = {
        "7d":  "7 days",
        "30d": "30 days",
        "90d": "90 days",
    }
    if period not in PERIOD_MAP:
        raise HTTPException(
            status_code=422,
            detail=f"Invalid period '{period}'. Must be one of: 7d, 30d, 90d",
        )
    pg_interval = PERIOD_MAP[period]

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        # ── 2. Resolve pipeline type ──────────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT pipeline_type FROM pipelines WHERE pipeline_id = %s::uuid",
                (pipeline_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Pipeline '{pipeline_id}' not found",
            )
        pipeline_type = row[0]

        # ── 3. Actuals summary ────────────────────────────────────────────
        with db_conn.cursor() as cur:

            if pipeline_type == "streaming":
                # streaming_instance_registry:
                #   cpu_seconds (not hours), no shuffle_bytes column
                cur.execute(
                    """
                    SELECT
                        COALESCE(SUM(estimated_cost_usd), 0.0)  AS total_cost,
                        COUNT(*)                                 AS total_runs,
                        COALESCE(AVG(estimated_cost_usd), 0.0)  AS avg_cost,
                        MAX(estimated_cost_usd)                  AS max_cost
                    FROM streaming_instance_registry
                    WHERE pipeline_id = %s::uuid
                      AND started_at  >= NOW() - INTERVAL %s
                      AND estimated_cost_usd IS NOT NULL
                    """,
                    (pipeline_id, pg_interval),
                )
                s = cur.fetchone()
                actuals = CostActuals(
                    total_cost_usd=round(float(s[0] or 0), 4),
                    total_runs=int(s[1] or 0),
                    avg_cost_per_run_usd=round(float(s[2] or 0), 4),
                    max_cost_per_run_usd=round(float(s[3]), 4) if s[3] else None,
                    # streaming has no cpu_hours or shuffle — left None
                    total_cpu_hours=None,
                    total_shuffle_gb=None,
                )

            else:
                # batch_run_resource_log:
                #   cpu_hours, shuffle_bytes (convert to GB), estimated_cost_usd
                #   pipeline_id directly = batch_job.job_id = pipelines.pipeline_id
                cur.execute(
                    """
                    SELECT
                        COALESCE(SUM(estimated_cost_usd), 0.0)       AS total_cost,
                        COUNT(*)                                      AS total_runs,
                        COALESCE(AVG(estimated_cost_usd), 0.0)       AS avg_cost,
                        MAX(estimated_cost_usd)                       AS max_cost,
                        COALESCE(SUM(cpu_hours), 0.0)                AS total_cpu_hours,
                        COALESCE(SUM(shuffle_bytes) / 1e9, 0.0)     AS total_shuffle_gb
                    FROM batch_run_resource_log
                    WHERE pipeline_id = %s::uuid
                      AND started_at  >= NOW() - INTERVAL %s
                      AND estimated_cost_usd IS NOT NULL
                    """,
                    (pipeline_id, pg_interval),
                )
                s = cur.fetchone()
                actuals = CostActuals(
                    total_cost_usd=round(float(s[0] or 0), 4),
                    total_runs=int(s[1] or 0),
                    avg_cost_per_run_usd=round(float(s[2] or 0), 4),
                    max_cost_per_run_usd=round(float(s[3]), 4) if s[3] else None,
                    total_cpu_hours=round(float(s[4] or 0), 2),
                    total_shuffle_gb=round(float(s[5] or 0), 2),
                )

        # ── 4. Timeseries — one row per day ───────────────────────────────
        with db_conn.cursor() as cur:

            if pipeline_type == "streaming":
                # streaming has no cpu_hours/shuffle — return None for those
                cur.execute(
                    """
                    SELECT
                        DATE_TRUNC('day', started_at)::date           AS day,
                        COALESCE(SUM(estimated_cost_usd), 0.0)        AS cost
                    FROM streaming_instance_registry
                    WHERE pipeline_id = %s::uuid
                      AND started_at  >= NOW() - INTERVAL %s
                      AND estimated_cost_usd IS NOT NULL
                    GROUP BY 1
                    ORDER BY 1
                    """,
                    (pipeline_id, pg_interval),
                )
                timeseries = [
                    CostTimeseriesEntry(
                        date=str(r[0]),
                        cost_usd=round(float(r[1] or 0), 4),
                        cpu_hours=None,
                        shuffle_gb=None,
                    )
                    for r in cur.fetchall()
                ]

            else:
                cur.execute(
                    """
                    SELECT
                        DATE_TRUNC('day', started_at)::date            AS day,
                        COALESCE(SUM(estimated_cost_usd), 0.0)         AS cost,
                        COALESCE(SUM(cpu_hours), 0.0)                  AS cpu_hours,
                        COALESCE(SUM(shuffle_bytes) / 1e9, 0.0)       AS shuffle_gb
                    FROM batch_run_resource_log
                    WHERE pipeline_id = %s::uuid
                      AND started_at  >= NOW() - INTERVAL %s
                      AND estimated_cost_usd IS NOT NULL
                    GROUP BY 1
                    ORDER BY 1
                    """,
                    (pipeline_id, pg_interval),
                )
                timeseries = [
                    CostTimeseriesEntry(
                        date=str(r[0]),
                        cost_usd=round(float(r[1] or 0), 4),
                        cpu_hours=round(float(r[2] or 0), 2),
                        shuffle_gb=round(float(r[3] or 0), 2),
                    )
                    for r in cur.fetchall()
                ]

        # ── 5. Prediction — batch only ────────────────────────────────────
        # Uses last N runs within the period (capped at 30).
        # Confidence: high ≥10 runs | medium 5-9 | low <5
        # Note string includes machine_type + num_workers from most recent run.
        prediction: CostPrediction | None = None

        if pipeline_type == "batch":
            with db_conn.cursor() as cur:

                # Avg cost + run count from last runs in period
                cur.execute(
                    """
                    SELECT
                        COALESCE(AVG(estimated_cost_usd), 0.0)  AS avg_cost,
                        COUNT(*)                                 AS run_count
                    FROM (
                        SELECT estimated_cost_usd
                        FROM   batch_run_resource_log
                        WHERE  pipeline_id = %s::uuid
                          AND  started_at  >= NOW() - INTERVAL %s
                          AND  estimated_cost_usd IS NOT NULL
                        ORDER  BY started_at DESC
                        LIMIT  30
                    ) recent
                    """,
                    (pipeline_id, pg_interval),
                )
                p = cur.fetchone()
                avg_predicted = float(p[0] or 0)
                based_on = int(p[1] or 0)

                # Most recent run — for machine/workers note
                cur.execute(
                    """
                    SELECT machine_type, num_workers
                    FROM   batch_run_resource_log
                    WHERE  pipeline_id = %s::uuid
                      AND  estimated_cost_usd IS NOT NULL
                    ORDER  BY started_at DESC
                    LIMIT  1
                    """,
                    (pipeline_id,),
                )
                last_run = cur.fetchone()

            if based_on > 0:
                # Confidence based on how many runs we have
                if based_on >= 10:
                    confidence = "high"
                elif based_on >= 5:
                    confidence = "medium"
                else:
                    confidence = "low"

                machine = last_run[0] if last_run and last_run[0] else "unknown"
                workers = last_run[1] if last_run and last_run[1] else "unknown"

                prediction = CostPrediction(
                    next_run_est_cost_usd=round(avg_predicted, 4),
                    confidence=confidence,
                    based_on_runs=based_on,
                    model="historical_avg",
                    note=(
                        f"Estimate based on avg of last {based_on} runs "
                        f"(machine: {machine}, workers: {workers})"
                    ),
                )

        # ── 6. Return ─────────────────────────────────────────────────────
        return PipelineCostResponse(
            pipeline_id=pipeline_id,
            pipeline_type=pipeline_type,
            period=period,
            actuals=actuals,
            prediction=prediction,
            timeseries=timeseries,
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

# ---------------------------------------------------------------------------
# Google Workspace shared helpers
# ---------------------------------------------------------------------------

_WORKSPACE_CF_TIMEOUT = 540


def _resolve_workspace_runtime_config(env_id: str) -> dict[str, Any]:
    service_accounts = _resolve_control_plane_runtime_config_value(
        key="workspace_service_accounts",
        env_id=env_id,
    ) or os.getenv("WORKSPACE_SERVICE_ACCOUNTS", "")
    return {
        "extractor_url": (
            _resolve_control_plane_runtime_config_value(key="workspace_extractor_url", env_id=env_id)
            or os.getenv("WORKSPACE_EXTRACTOR_URL", "")
        ).strip(),
        "credential_ref": (
            _resolve_control_plane_runtime_config_value(key="workspace_credential_ref", env_id=env_id)
            or os.getenv("WORKSPACE_CREDENTIAL_REF", "")
        ).strip(),
        "service_accounts": [item.strip() for item in service_accounts.split(",") if item.strip()],
    }


def _extract_spreadsheet_id_from_url(url: str) -> str | None:
    """Extract spreadsheet ID from a full Google Sheets URL or return raw ID."""
    if not url:
        return None
    match = re.search(r"/spreadsheets/d/([a-zA-Z0-9_-]+)", url)
    if match:
        return match.group(1)
    if re.match(r"^[a-zA-Z0-9_-]{20,}$", url):
        return url
    return None


def _extract_folder_id_from_url(url: str) -> str | None:
    """Extract folder ID from a full Google Drive URL or return raw ID."""
    if not url:
        return None
    match = re.search(r"/folders/([a-zA-Z0-9_-]+)", url)
    if match:
        return match.group(1)
    match = re.search(r"[?&]id=([a-zA-Z0-9_-]+)", url)
    if match:
        return match.group(1)
    if re.match(r"^[a-zA-Z0-9_-]{20,}$", url):
        return url
    return None


def _call_workspace_extractor_cf(
    action_payload: dict,
    timeout: int = _WORKSPACE_CF_TIMEOUT,
    *,
    env_id: str | None = None,
) -> dict:
    """
    Calls the Google Workspace Extractor CF using an identity token.
    Cloud Functions require identity tokens — not OAuth2 access tokens.
    """
    resolved_env_id = env_id or str(action_payload.get("env_id") or "")
    cf_url = (
        _resolve_workspace_runtime_config(resolved_env_id).get("extractor_url")
        if resolved_env_id
        else os.getenv("WORKSPACE_EXTRACTOR_URL", "")
    )
    if not cf_url:
        raise HTTPException(status_code=503, detail="Workspace extractor URL is not configured")
    try:
        import google.auth.transport.requests
        import google.oauth2.id_token

        auth_req  = google.auth.transport.requests.Request()
        id_token  = google.oauth2.id_token.fetch_id_token(auth_req, cf_url)

        response = requests.post(
            url=cf_url,
            json=action_payload,
            headers={
                "Content-Type":  "application/json",
                "Authorization": f"Bearer {id_token}",
            },
            timeout=timeout,
            verify=ssl_verify,
        )
        if response.status_code not in (200, 206):
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Workspace CF error: {response.text}",
            )
        return response.json()
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Failed to call Workspace Extractor CF: {exc}",
        ) from exc


def _get_workspace_connection(db_conn, connection_id: str, db_type: str) -> tuple:
    """Fetch a Google Workspace connection row. Returns (row, env_id) or raises 404."""
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.connection_id::text, c.env_id::text, c.name, c.db_type,
                   c.spreadsheet_id, c.folder_id, c.secret_ref,
                   c.destination_id::text, c.status, c.is_validated, c.created_at,
                   bd.name AS destination_name, bd.target_project, bd.target_dataset,c.parent_bq_dataset
            FROM batch_connection_runtime c
            LEFT JOIN batch_destination bd ON c.destination_id = bd.destination_id
            WHERE c.connection_id = %s::uuid
              AND c.batch_connector_type = %s
            """,
            (connection_id, db_type.lower()),
        )
        row = cur.fetchone()
    if not row:
        raise HTTPException(
            status_code=404,
            detail=f"Connection '{connection_id}' not found or not a {db_type} connection",
        )
    return row

# ─────────────────────────────────────────────────────────────────────────
# Google Sheets Endpoints
# ─────────────────────────────────────────────────────────────────────────

@app.post("/api/v1/batch/sources/google-sheets/validate")
def validate_google_sheets_source(
    req: GoogleSheetsConnectionRequest,
    _: dict = Depends(get_current_user),
) -> dict[str, Any]:
    spreadsheet_id = _extract_spreadsheet_id_from_url(req.spreadsheet_id)
    if not spreadsheet_id:
        raise HTTPException(status_code=422, detail="Invalid Google Sheets spreadsheet ID or URL")
    try:
        result = _get_sheets_client().discover_sheets(spreadsheet_id)
    except Exception as exc:
        raise HTTPException(status_code=422, detail=f"Google Sheets validation failed: {exc}") from exc
    sheets = result.get("sheets", [])
    return {
        "valid": True,
        "spreadsheet_id": spreadsheet_id,
        "sheets_count": len(sheets),
        "sheets": sheets,
        "message": f"Successfully connected to Google Spreadsheet. Found {len(sheets)} sheet(s).",
    }



@app.post(
    "/api/v1/batch/sources/google-sheets/connectors",
    response_model=BatchGoogleSheetsConnectorResponse,
)
def create_google_sheets_connector(
    req: BatchGoogleSheetsConnectorRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchGoogleSheetsConnectorResponse:
    spreadsheet_id = _extract_spreadsheet_id_from_url(req.spreadsheet_id)
    if not spreadsheet_id:
        raise HTTPException(status_code=422, detail="Invalid Google Sheets spreadsheet ID or URL")
    runtime = _resolve_workspace_runtime_config(req.env_id)
    credential_ref = (req.credential_ref or runtime["credential_ref"] or "").strip() or None
    try:
        _get_sheets_client().discover_sheets(spreadsheet_id)
        validation_status = "valid"
    except Exception as exc:
        logger.warning("Google Sheets connector validation failed spreadsheet_id=%s: %s", spreadsheet_id, exc)
        validation_status = "invalid"
    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc)
        _lock_batch_connector_identities(
            db_conn,
            env_id=req.env_id,
            identities=[f"name:{req.name}", f"google_sheets:{spreadsheet_id}"],
        )
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT c.batch_connector_id::text, c.batch_connector_type, c.credential_ref
                FROM batch_connectors c
                LEFT JOIN batch_google_sheets_connector s
                  ON s.batch_connector_id = c.batch_connector_id
                WHERE c.env_id = %s::uuid
                  AND (
                    c.name = %s
                    OR (c.batch_connector_type = 'google_sheets' AND s.spreadsheet_id = %s)
                  )
                ORDER BY c.batch_connector_id
                """,
                (req.env_id, req.name, spreadsheet_id),
            )
            matches = cur.fetchall()
        if len(matches) > 1:
            raise HTTPException(
                status_code=409,
                detail="Connector name and spreadsheet URL identify different existing connectors",
            )
        existing = matches[0] if matches else None
        if existing and existing["batch_connector_type"] != "google_sheets":
            raise HTTPException(
                status_code=409,
                detail=f"Connector name '{req.name}' is already used by type '{existing['batch_connector_type']}'",
            )
        connector_id = existing["batch_connector_id"] if existing else str(uuid.uuid4())
        credential_ref = credential_ref or (existing["credential_ref"] if existing else None)
        with db_conn.cursor() as cur:
            if existing:
                cur.execute(
                    """
                    UPDATE batch_connectors
                    SET name = %s,
                        credential_ref = %s,
                        validation_status = %s,
                        status = 'active',
                        updated_at = %s
                    WHERE batch_connector_id = %s::uuid
                    """,
                    (req.name, credential_ref, validation_status, now, connector_id),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO batch_connectors (
                        batch_connector_id, env_id, name, batch_connector_type, credential_ref,
                        validation_status, status, created_at, updated_at, created_by
                    ) VALUES (%s::uuid, %s::uuid, %s, 'google_sheets', %s,
                              %s, 'active', %s, %s, %s)
                    """,
                    (
                        connector_id, req.env_id, req.name, credential_ref, validation_status,
                        now, now, current_user.get("email", "api"),
                    ),
                )
            cur.execute(
                """
                INSERT INTO batch_google_sheets_connector (batch_connector_id, spreadsheet_id)
                VALUES (%s::uuid, %s)
                ON CONFLICT (batch_connector_id) DO UPDATE
                SET spreadsheet_id = EXCLUDED.spreadsheet_id
                """,
                (connector_id, spreadsheet_id),
            )
        db_conn.commit()
        record = _load_batch_connector_record(db_conn, connector_id)
        return BatchGoogleSheetsConnectorResponse(
            **_batch_connector_summary(record).model_dump(),
            spreadsheet_id=spreadsheet_id,
        )
    except Exception:
        if db_conn is not None:
            db_conn.rollback()
        raise
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _legacy_create_sheets_connection(
    req: GoogleSheetsConnectionRequest,
    current_user: dict = Depends(get_current_user),
) -> GoogleSheetsConnectionResponse:
    """
    Create a new Google Sheets connection.
    
    ✨ NEW: Automatically grants Viewer permission to both service accounts.
    """
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    
    # Service accounts to auto-share with
    SERVICE_ACCOUNTS = [
        item.strip()
        for item in os.getenv("WORKSPACE_SERVICE_ACCOUNTS", "").split(",")
        if item.strip()
    ]
    
    db_conn = None
    try:
        # Step 1: Validate spreadsheet exists
        try:
            response = _get_sheets_client().discover_sheets(req.spreadsheet_id)
            is_validated = True
        except Exception as exc:
            logger.warning(f"Failed to validate spreadsheet: {exc}")
            is_validated = False
        
        # Step 2: AUTO-GRANT PERMISSIONS (NEW!)
        permission_status = "pending"
        try:
            perm_result = _get_sheets_client().grant_permissions_to_service_accounts(
                spreadsheet_id=req.spreadsheet_id,
                service_account_emails=SERVICE_ACCOUNTS,
            )
            permission_status = perm_result.get("status", "failed")
            logger.info(f"Permissions granted: {perm_result}")
        except Exception as exc:
            logger.warning(f"Failed to auto-grant permissions: {exc}")
            permission_status = "failed"
            # ⚠️ Don't fail the connection creation if permissions fail
            # User can manually share or retry
        
        # Step 3: Save to DB
        db_conn = get_db_connection()
        connection_id = str(uuid.uuid4())
        
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_connection (
                    connection_id, env_id, name, db_type,
                    spreadsheet_id, secret_ref, status, is_validated,
                    created_at,updated_at,created_by
                ) VALUES (
                    %s::uuid, 
                    (SELECT env_id FROM environments WHERE name = 'dev' LIMIT 1),
                    %s, 'GOOGLE_SHEETS',
                    %s,
                    %s,
                    'active', %s,
                    NOW(),now(), %s
                )
                RETURNING connection_id, created_at
                """,
                (
                    connection_id,
                    req.name,
                    req.spreadsheet_id,
                    os.getenv("WORKSPACE_CREDENTIAL_REF", ""),
                    is_validated,
                    current_user.get("email", "api"),
                ),
            )
            result = cur.fetchone()
        
        db_conn.commit()
        
        return GoogleSheetsConnectionResponse(
            connection_id=result[0],
            name=req.name,
            spreadsheet_id=req.spreadsheet_id,
            status="active",
            is_validated=is_validated,
            created_at=result[1],
            # ✨ NEW: Tell user if permissions were auto-granted
            notes=f"Permissions auto-granted: {permission_status}",
        )
    
    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        logger.exception(f"Failed to create Sheets connection: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn:
            release_db_connection(db_conn)




@app.get(
    "/api/v1/batch/sources/google-sheets/connectors/{batch_connector_id}/sheets",
    response_model=GoogleSheetsDiscoverSheetsResponse,
)
def discover_sheets(
    batch_connector_id: str,
    current_user: dict = Depends(get_current_user),
) -> GoogleSheetsDiscoverSheetsResponse:
    """
    Discover all sheets in a spreadsheet.
    
    Calls Sheets API DIRECTLY (no Cloud Function).
    Used in the UI to show available tabs before configuration.
    """
    try:
        db_conn = get_db_connection()
        try:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT s.spreadsheet_id
                    FROM batch_connectors c
                    JOIN batch_google_sheets_connector s
                      ON s.batch_connector_id = c.batch_connector_id
                    WHERE c.batch_connector_id = %s::uuid
                      AND c.batch_connector_type = 'google_sheets'
                    """,
                    (batch_connector_id,),
                )
                row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Google Sheets connector not found")
            spreadsheet_id = row[0]
        finally:
            release_db_connection(db_conn)
        result = _get_sheets_client().discover_sheets(spreadsheet_id)
        return GoogleSheetsDiscoverSheetsResponse(**result)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(f"Failed to discover sheets: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
 
 
@app.get(
    "/api/v1/batch/sources/google-sheets/connectors/{batch_connector_id}/sheets/{sheet_name}/columns",
    response_model=GoogleSheetsDiscoverColumnsResponse,
)
def discover_columns(
    batch_connector_id: str,
    sheet_name: str,
    header_row_offset: int = Query(
        default=-1,
        description="Row number of header (0-indexed). Use -1 for auto-detect.",
    ),
    cell_range: Optional[str] = Query(
        default=None,
        description="Optional cell range to scan (e.g., 'A1:Z100')",
    ),
    current_user: dict = Depends(get_current_user),
) -> GoogleSheetsDiscoverColumnsResponse:
    """
    Discover columns in a sheet with optional header row auto-detection.
    
    Calls Sheets API DIRECTLY (no Cloud Function).
    Analyzes the sheet data to:
    - Detect the header row
    - Infer BigQuery column names and types
    - Return a list of discovered columns
    """
    try:
        db_conn = get_db_connection()
        try:
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT s.spreadsheet_id
                    FROM batch_connectors c
                    JOIN batch_google_sheets_connector s
                      ON s.batch_connector_id = c.batch_connector_id
                    WHERE c.batch_connector_id = %s::uuid
                      AND c.batch_connector_type = 'google_sheets'
                    """,
                    (batch_connector_id,),
                )
                row = cur.fetchone()
            if not row:
                raise HTTPException(status_code=404, detail="Google Sheets connector not found")
            spreadsheet_id = row[0]
        finally:
            release_db_connection(db_conn)
        result = _get_sheets_client().get_columns(
            spreadsheet_id=spreadsheet_id,
            sheet_name=sheet_name,
            header_row_offset=header_row_offset,
            cell_range=cell_range,
        )
        return GoogleSheetsDiscoverColumnsResponse(**result)
    except HTTPException:
        raise
    except Exception as exc:
        logger.exception(f"Failed to discover columns: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
 
 


# Google Sheets — Save table config + columns

@app.post(
    "/api/v1/batch/sources/google-sheets/connections/{connection_id}/table-configs",
    response_model=GoogleSheetsTableConfigResponse,
)
def create_sheets_table_config(
    connection_id: str,
    req: GoogleSheetsTableConfigRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> GoogleSheetsTableConfigResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    # Validate INCREMENTAL has watermark column
    if req.load_type.upper() in ("INCREMENTAL",) and not req.incremental_column:
        raise HTTPException(
            status_code=400,
            detail="incremental_column is required when load_type=INCREMENTAL",
        )

    db_conn = None
    try:
        db_conn = get_db_connection()

        # Verify connection exists and get env_id
        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_SHEETS")
        env_id = row[1]

        now = datetime.now(timezone.utc)
        table_config_id = str(uuid.uuid4())

        # Staging dataset/table derivation (from old version)
        staging_dataset = req.target_staging_dataset
        staging_table   = f"{staging_dataset}_{req.target_table}"

        # Normalize load_type (from old version)
        load_type_normalized = (
            "FULL_LOAD" if req.load_type.upper() in ("FULL_LOAD", "FULL")
            else "INCREMENTAL"
        )

        # ── Fetch/ensure batch_job exists (from new version) ──────────────────
        job_response = _fetch_batch_job_response_by_pipeline_name(
            db_conn,
            env_id=env_id,
            pipeline_name="batch_gsheets_test",
        )
        if not job_response:
            raise HTTPException(
                status_code=404,
                detail="Sheets pipeline not found.",
            )
        job_id = job_response.job_id

        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_job (
                    job_id, env_id, connection_name, load_type, schedule, service_account,
                    dataflow_region, temp_bucket, subnetwork, machine_type, num_workers, max_workers,
                    dataflow_template_gcs_path, derived_dag_id_prefix, table_count,
                    small_table_threshold_bytes, auto_downgrade_enabled, active, created_by, created_at
                ) VALUES (
                    %s::uuid, %s::uuid, %s, 'FULL_LOAD', '0 2 * * *', %s,
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, true, %s, NOW()
                )
                ON CONFLICT (job_id) DO NOTHING
                """,
                (
                    job_id,
                    env_id,
                    f"Sheets Job for {connection_id}",
                    os.getenv("WORKSPACE_SERVICE_ACCOUNT", ""),
                    "asia-south1",
                    "gs://atg-event-streaming-source-code/tmp/",
                    "regions/asia-south1/subnetworks/batch-dataflow-subnet",
                    "n2-standard-4",
                    2,
                    10,
                    "gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json",
                    None,
                    0,
                    1073741824,
                    True,
                    current_user.get("email", "api"),
                ),
            )

        # ── Insert batch_table_config (merged) ────────────────────────────────
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_table_config (
                    table_config_id, job_id, connection_id, source_schema,
                    source_table, cell_range, header_row_offset,
                    load_type, incremental_column,
                    target_project, target_dataset, target_table,
                    target_staging_dataset, target_staging_table,
                    active, created_at, updated_at, created_by
                ) VALUES (
                    %s::uuid, %s::uuid, %s::uuid,
                    %s, %s, %s, %s,
                    %s, %s,
                    %s, %s, %s,
                    %s, %s,
                    TRUE, %s, %s, %s
                )
                """,
                (
                    table_config_id, job_id, connection_id, "sheets",
                    req.sheet_name, req.cell_range, req.header_row_offset,
                    load_type_normalized, req.incremental_column,
                    req.target_project, req.target_dataset, req.target_table,
                    staging_dataset, staging_table,
                    now, now,
                    current_user.get("email", "api"),
                ),
            )

            # ── Insert batch_column_configs ────────────────────────────────────
            for col in req.columns:
                cur.execute(
                    """
                    INSERT INTO batch_column_config (
                        column_config_id, table_config_id, column_name,
                        target_data_type, include, column_order, created_at, updated_at
                    ) VALUES (
                        %s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s
                    )
                    """,
                    (
                        str(uuid.uuid4()), table_config_id, col.column_name,
                        col.target_data_type, col.include, col.column_order, now, now,
                    ),
                )

        db_conn.commit()

        # ── Audit (from old version) ───────────────────────────────────────────
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="batch_table_configs",
            entity_id=table_config_id,
            action="create",
            diff={
                "sheet_name": req.sheet_name,
                "target_table": req.target_table,
                "load_type": load_type_normalized,
                "column_count": len(req.columns),
            },
            user=current_user.get("email", "api"),
        )

        response.status_code = 201
        return _get_sheets_table_config_response(db_conn, table_config_id)

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        logger.exception(f"Failed to create table config: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

def _get_sheets_table_config_response(
    db_conn, table_config_id: str
) -> GoogleSheetsTableConfigResponse:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT table_config_id::text, connection_id::text, job_id::text,
                   source_table, cell_range, header_row_offset,
                   load_type, incremental_column,
                   target_table, target_dataset, target_project,
                   target_staging_dataset, active, created_at
            FROM batch_table_config
            WHERE table_config_id = %s::uuid
            """,
            (table_config_id,),
        )
        tc = cur.fetchone()

        cur.execute(
            """
            SELECT column_config_id::text, column_name, target_data_type,
                   include, column_order
            FROM batch_column_config
            WHERE table_config_id = %s::uuid
            ORDER BY column_order
            """,
            (table_config_id,),
        )
        cols = [
            {
                "column_config_id": r[0],
                "column_name": r[1],
                "target_data_type": r[2],
                "include": r[3],
                "column_order": r[4],
            }
            for r in cur.fetchall()
        ]

    return GoogleSheetsTableConfigResponse(
        table_config_id=tc[0],
        connection_id=tc[1],
        job_id=tc[2],
        sheet_name=tc[3],
        cell_range=tc[4],
        header_row_offset=tc[5] or 0,
        load_type=tc[6],
        incremental_column=tc[7],
        target_table=tc[8],
        target_dataset=tc[9],
        target_project=tc[10],
        target_staging_dataset=tc[11],
        columns=cols,
        active=bool(tc[12]),
        created_at=tc[13],
    )


# ---------------------------------------------------------------------------
# Google Sheets — Get / list table configs
# ---------------------------------------------------------------------------

@app.get("/api/v1/batch/sources/google-sheets/connections/{connection_id}/table-configs",
)
def list_sheets_table_configs(
    connection_id: str,
    current_user: dict = Depends(get_current_user),
) -> List[GoogleSheetsTableConfigResponse]:
    """List all table configs for a Sheets connection."""
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")
    
    db_conn = None
    try:
        db_conn = get_db_connection()
        
        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT table_config_id, connection_id, source_table,
                       target_dataset, target_table, load_type,
                       incremental_column, created_at
                FROM batch_table_config
                WHERE connection_id = %s::uuid
                ORDER BY created_at DESC
                """,
                (connection_id,),
            )
            rows = cur.fetchall()
        
        results = []
        for row in rows:
            table_config_id = row[0]
            
            # Fetch columns for this table config
            with db_conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT column_name, target_data_type, include, column_order
                    FROM batch_column_config
                    WHERE table_config_id = %s::uuid
                    ORDER BY column_order
                    """,
                    (table_config_id,),
                )
                col_rows = cur.fetchall()
            
            columns = [
                GoogleSheetsColumnConfigItem(
                    column_name=c[0],
                    target_data_type=c[1],
                    include=c[2],
                    column_order=c[3],
                )
                for c in col_rows
            ]
            
            results.append(
                GoogleSheetsTableConfigResponse(
                    table_config_id=table_config_id,
                    connection_id=row[1],
                    sheet_name=row[2],
                    header_row_offset=0,  # TODO: Store in DB if needed
                    load_type=row[5],
                    incremental_col=row[6],
                    target_dataset=row[3],
                    target_table=row[4],
                    columns=columns,
                    created_at=row[7],
                )
            )
        
        return results
    
    except Exception as exc:
        logger.exception(f"Failed to list table configs: {exc}")
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn:
            release_db_connection(db_conn)
 


@app.get("/api/v1/batch/sources/google-sheets/table-configs/{table_config_id}",response_model=GoogleSheetsTableConfigResponse,)
def get_sheets_table_config(
    table_config_id: str,
    _: dict = Depends(get_current_user),
) -> GoogleSheetsTableConfigResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        return _get_sheets_table_config_response(db_conn, table_config_id)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Google Sheets — Toggle column include
# ---------------------------------------------------------------------------

@app.patch("/api/v1/batch/sources/google-sheets/table-configs/{table_config_id}/columns/{column_config_id}",)
def toggle_sheets_column(
    table_config_id: str,
    column_config_id: str,
    req: GoogleSheetsColumnToggleRequest,
    current_user: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT tc.connection_id::text, c.env_id::text
                FROM batch_table_config tc
                JOIN batch_connection_runtime c ON c.connection_id = tc.connection_id
                WHERE tc.table_config_id = %s::uuid
                """,
                (table_config_id,),
            )
            tc_row = cur.fetchone()

        if not tc_row:
            raise HTTPException(status_code=404, detail=f"Table config '{table_config_id}' not found")

        env_id = tc_row[1]

        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_column_config
                SET include = %s
                WHERE column_config_id = %s::uuid
                  AND table_config_id  = %s::uuid
                RETURNING column_name
                """,
                (req.include, column_config_id, table_config_id),
            )
            updated = cur.fetchone()

        if not updated:
            raise HTTPException(status_code=404, detail=f"Column '{column_config_id}' not found")

        db_conn.commit()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="batch_column_configs",
            entity_id=column_config_id,
            action="update",
            diff={"include": req.include, "column_name": updated[0]},
            user=current_user.get("email", "api"),
        )

        return {
            "column_config_id": column_config_id,
            "column_name": updated[0],
            "include": req.include,
        }

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Google Sheets — Delete table config (soft)
# ---------------------------------------------------------------------------

@app.delete("/api/v1/batch/sources/google-sheets/table-configs/{table_config_id}")
def delete_sheets_table_config(
    table_config_id: str,
    current_user: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()

        with db_conn.cursor() as cur:
            cur.execute(
                """
                UPDATE batch_table_config
                SET active = FALSE, updated_at = NOW()
                WHERE table_config_id = %s::uuid
                RETURNING connection_id::text
                """,
                (table_config_id,),
            )
            row = cur.fetchone()

        if not row:
            raise HTTPException(status_code=404, detail=f"Table config '{table_config_id}' not found")

        db_conn.commit()
        return {"table_config_id": table_config_id, "active": False}

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Google Sheets — Run history
# ---------------------------------------------------------------------------

@app.get("/api/v1/batch/sources/google-sheets/connections/{connection_id}/runs")
def get_sheets_run_history(
    connection_id: str,
    limit: int = Query(default=50, le=200),
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        _get_workspace_connection(db_conn, connection_id, "GOOGLE_SHEETS")

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT rl.run_log_id::text,
                       rl.table_config_id::text,
                       tc.source_table,
                       tc.target_table,
                       rl.dag_id,
                       rl.status,
                       rl.rows_extracted,
                       rl.bytes_loaded,
                       rl.duration_seconds,
                       rl.watermark_used,
                       rl.start_time,
                       rl.end_time,
                       rl.created_at,
                       rl.error_message
                FROM batch_run_log rl
                JOIN batch_table_config tc
                  ON tc.table_config_id = rl.table_config_id
                WHERE tc.connection_id = %s::uuid
                  AND rl.dag_id = 'sheets_extractor_cf'
                ORDER BY rl.created_at DESC
                LIMIT %s
                """,
                (connection_id, limit),
            )
            rows = cur.fetchall()

        runs = []
        for r in rows:
            run = {
                "run_log_id": r[0],
                "table_config_id": r[1],
                "sheet_name": r[2],
                "target_table": r[3],
                "dag_id": r[4],
                "status": r[5],
                "rows_extracted": r[6],
                "bytes_loaded": r[7],
                "duration_seconds": r[8],
                "watermark_used": r[9],
                "start_time": r[10].isoformat() if r[10] else None,
                "end_time": r[11].isoformat() if r[11] else None,
                "created_at": r[12].isoformat() if r[12] else None,
            }

            # Include error_message only for failed runs
            if r[5] and r[5].lower() == "error":
                run["error_message"] = r[13]

            runs.append(run)

        return {
            "runs": runs,
            "total": len(runs),
        }

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

# ---------------------------------------------------------------------------
# Google Drive — Connection
# ---------------------------------------------------------------------------

@app.post(
    "/api/v1/batch/sources/google-drive/connectors",
    response_model=BatchGoogleDriveConnectorResponse,
)
def create_google_drive_connector(
    req: BatchGoogleDriveConnectorRequest,
    current_user: dict = Depends(get_current_user),
) -> BatchGoogleDriveConnectorResponse:
    folder_id = _extract_folder_id_from_url(req.folder_id)
    if not folder_id:
        raise HTTPException(status_code=422, detail="Invalid Google Drive folder ID or URL")
    runtime = _resolve_workspace_runtime_config(req.env_id)
    credential_ref = (req.credential_ref or runtime["credential_ref"] or "").strip() or None
    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc)
        _lock_batch_connector_identities(
            db_conn,
            env_id=req.env_id,
            identities=[f"name:{req.name}", f"google_drive:{folder_id}"],
        )
        with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT c.batch_connector_id::text, c.batch_connector_type, c.credential_ref
                FROM batch_connectors c
                LEFT JOIN batch_google_drive_connector d
                  ON d.batch_connector_id = c.batch_connector_id
                WHERE c.env_id = %s::uuid
                  AND (
                    c.name = %s
                    OR (c.batch_connector_type = 'google_drive' AND d.folder_id = %s)
                  )
                ORDER BY c.batch_connector_id
                """,
                (req.env_id, req.name, folder_id),
            )
            matches = cur.fetchall()
        if len(matches) > 1:
            raise HTTPException(
                status_code=409,
                detail="Connector name and Drive folder URL identify different existing connectors",
            )
        existing = matches[0] if matches else None
        if existing and existing["batch_connector_type"] != "google_drive":
            raise HTTPException(
                status_code=409,
                detail=f"Connector name '{req.name}' is already used by type '{existing['batch_connector_type']}'",
            )
        connector_id = existing["batch_connector_id"] if existing else str(uuid.uuid4())
        credential_ref = credential_ref or (existing["credential_ref"] if existing else None)
        with db_conn.cursor() as cur:
            if existing:
                cur.execute(
                    """
                    UPDATE batch_connectors
                    SET name = %s,
                        credential_ref = %s,
                        validation_status = 'valid',
                        status = 'active',
                        updated_at = %s
                    WHERE batch_connector_id = %s::uuid
                    """,
                    (req.name, credential_ref, now, connector_id),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO batch_connectors (
                        batch_connector_id, env_id, name, batch_connector_type, credential_ref,
                        validation_status, status, created_at, updated_at, created_by
                    ) VALUES (%s::uuid, %s::uuid, %s, 'google_drive', %s,
                              'valid', 'active', %s, %s, %s)
                    """,
                    (
                        connector_id, req.env_id, req.name, credential_ref,
                        now, now, current_user.get("email", "api"),
                    ),
                )
            cur.execute(
                """
                INSERT INTO batch_google_drive_connector (batch_connector_id, folder_id)
                VALUES (%s::uuid, %s)
                ON CONFLICT (batch_connector_id) DO UPDATE
                SET folder_id = EXCLUDED.folder_id
                """,
                (connector_id, folder_id),
            )
        db_conn.commit()
        record = _load_batch_connector_record(db_conn, connector_id)
        return BatchGoogleDriveConnectorResponse(
            **_batch_connector_summary(record).model_dump(),
            folder_id=folder_id,
        )
    except Exception:
        if db_conn is not None:
            db_conn.rollback()
        raise
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _legacy_create_drive_connection(
    req: GoogleDriveConnectionRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> GoogleDriveConnectionResponse:

    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    folder_id = _extract_folder_id_from_url(req.folder_url)
    if not folder_id:
        raise HTTPException(status_code=400, detail="Invalid Google Drive folder URL")

    db_conn = None
    try:
        db_conn = get_db_connection()
        now = datetime.now(timezone.utc)

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT connection_id::text FROM batch_connection
                WHERE env_id = %s::uuid AND name = %s AND status = 'active'
                LIMIT 1
                """,
                (req.env_id, req.name),
            )
            existing = cur.fetchone()

        if existing:
            response.status_code = 200
            row = _get_workspace_connection(db_conn, existing[0], "GOOGLE_DRIVE")
            return _drive_connection_response_from_row(row, req.folder_url, created=False)

        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT env_id::text FROM batch_destination WHERE destination_id = %s::uuid",
                (req.destination_id,),
            )
            dest_row = cur.fetchone()
        if not dest_row:
            raise HTTPException(status_code=404, detail=f"Destination '{req.destination_id}' not found")
        if dest_row[0] != req.env_id:
            raise HTTPException(status_code=422, detail="Destination must belong to the same environment")

        connection_id = str(uuid.uuid4())
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_connection (
                    connection_id, env_id, name, db_type,
                    folder_id, secret_ref, destination_id, parent_bq_dataset,
                    connection_mode, status, is_validated,
                    created_at, updated_at, created_by
                ) VALUES (
                    %s::uuid, %s::uuid, %s, 'GOOGLE_DRIVE',
                    %s, %s, %s::uuid, %s,
                    'direct', 'active', FALSE,
                    %s, %s, %s
                )
                """,
                (
                    connection_id, req.env_id, req.name,
                    folder_id, _WORKSPACE_SECRET_REF, req.destination_id, req.parent_bq_dataset,
                    now, now, current_user.get("email", req.created_by),
                ),
            )
            
        db_conn.commit()

        with db_conn.cursor() as cur:
            cur.execute(
                "SELECT parent_bq_dataset FROM batch_connection WHERE connection_id = %s::uuid",
                (connection_id,)
            )
            verify_row = cur.fetchone()

        _audit(
            db_conn,
            env_id=req.env_id,
            entity_type="batch_connections",
            entity_id=connection_id,
            action="create",
            diff={"name": req.name, "db_type": "GOOGLE_DRIVE", "folder_id": folder_id},
            user=current_user.get("email", req.created_by),
        )


        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")
        target_project = row[12]

        if req.auto_extract:
            
            try:
                _call_workspace_extractor_cf({
                    "action":            "extract_drive",
                    "connection_id":     connection_id,
                    "folder_id":         folder_id,
                    "secret_ref":        _WORKSPACE_SECRET_REF,
                    "target_project":    row[12],  # from _get_workspace_connection
                    "parent_bq_dataset": req.parent_bq_dataset,
                    "header_row_offset": req.header_row_offset,
                 })
              


            except Exception as disc_exc:
                # Non-fatal — connection is saved, discovery can be retried
                logger.warning("Drive extract_drive failed for %s: %s", connection_id, disc_exc)

        response.status_code = 201
        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")
        return _drive_connection_response_from_row(row, req.folder_url, created=True)

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


def _drive_connection_response_from_row(
    row: tuple, folder_url: str | None = None, created: bool = True
) -> GoogleDriveConnectionResponse:
    return GoogleDriveConnectionResponse(
        connection_id=row[0],
        env_id=row[1],
        name=row[2],
        db_type=row[3],
        folder_id=row[5] or "",
        folder_url=folder_url,
        secret_ref=row[6],
        destination_id=row[7],
        parent_bq_dataset=row[14],
        destination_name=row[11],
        target_project=row[12],
        status=row[8],
        is_validated=bool(row[9]),
        created_at=row[10],
        created=created,
    )


# ---------------------------------------------------------------------------
# Google Drive — Discover folder (re-run discovery / refresh registry)
# ---------------------------------------------------------------------------

@app.post("/api/v1/batch/sources/google-drive/connections/{connection_id}/discover",response_model=GoogleDriveDiscoverFolderResponse,
)
def discover_drive_folder(
    connection_id: str,
    parent_bq_dataset: str = Query(...),
    header_row_offset: int = Query(default=0),
    _: dict = Depends(get_current_user),
) -> GoogleDriveDiscoverFolderResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")
        folder_id  = row[5]
        secret_ref = row[6]

        if not folder_id:
            raise HTTPException(status_code=422, detail="Connection has no folder_id set")

        cf_response = _call_workspace_extractor_cf({
            "action":            "discover_folder",
            "connection_id":     connection_id,
            "folder_id":         folder_id,
            "secret_ref":        secret_ref,
            "parent_bq_dataset": parent_bq_dataset,
            "header_row_offset": header_row_offset,
        }, env_id=row[1])

        return GoogleDriveDiscoverFolderResponse(
            connection_id=connection_id,
            folder_id=folder_id,
            parent_bq_dataset=cf_response.get("parent_bq_dataset", parent_bq_dataset),
            tables_to_create=cf_response.get("tables_to_create", 0),
            incompatible_files=cf_response.get("incompatible_files", []),
            mapping=cf_response.get("mapping", []),
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Google Drive — File registry (list + toggle)
# ---------------------------------------------------------------------------

@app.get("/api/v1/batch/sources/google-drive/connections/{connection_id}/files",response_model=GoogleDriveFileRegistryResponse,)
def list_drive_files(
    connection_id: str,
    _: dict = Depends(get_current_user),
) -> GoogleDriveFileRegistryResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT r.file_registry_id::text, c.connection_id::text,
                       r.drive_file_id, r.file_name, r.file_type, r.drive_parent_type,
                       NULL::text, NULL::text, r.sheet_name, r.header_row_offset,
                       r.include, r.last_row_count, r.last_bytes_written,
                       r.last_extracted_at, r.first_seen_at
                FROM drive_file_registry r
                JOIN batch_connection_runtime c
                  ON c.batch_connector_id = r.batch_connector_id
                WHERE c.connection_id = %s::uuid
                ORDER BY drive_parent_type, file_name, sheet_name
                """,
                (connection_id,),
            )
            rows = cur.fetchall()

        files = []
        for r in rows:
            file_type        = r[4]
            drive_parent_type = r[5]
            file_name        = r[3]
            sheet_name       = r[8]

            if file_type == "xlsx":
                display_name = f"{file_name} → {sheet_name}"
            elif drive_parent_type == "subfolder_file":
                # extract subfolder from bq_dataset name
                bq_dataset = r[6]
                display_name = f"{bq_dataset} / {file_name}"
            else:
                display_name = file_name

            files.append(GoogleDriveFileRegistryItem(
                file_registry_id  = r[0],
                connection_id     = r[1],
                drive_file_id     = r[2],
                file_name         = file_name,
                file_type         = file_type,
                drive_parent_type = drive_parent_type,
                bq_dataset        = r[6],
                bq_table          = r[7],
                sheet_name        = sheet_name,
                header_row_offset = r[9] or 0,
                display_name      = display_name,
                include           = bool(r[10]),
                last_row_count    = r[11],
                last_bytes_written = r[12],
                last_extracted_at = r[13],
                first_seen_at     = r[14],
            ))

        return GoogleDriveFileRegistryResponse(
            connection_id=connection_id,
            files=files,
            total=len(files),
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.patch("/api/v1/batch/sources/google-drive/connections/{connection_id}/files/{file_registry_id}",)
def update_drive_file(
    connection_id: str,
    file_registry_id: str,
    req: GoogleDriveFileDestinationPatchRequest,
    current_user: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")
        env_id = row[1]

        # Build dynamic SET clause — only update fields that were provided
        fields = {}
        if req.include is not None:
            fields["include"] = req.include
        if not fields:
            raise HTTPException(
                status_code=400,
                detail="Only include can be changed here; target mappings belong to pipeline table configuration",
            )

        set_clause = ", ".join(f"{k} = %s" for k in fields)
        values     = list(fields.values())

        with db_conn.cursor() as cur:
            cur.execute(
                f"""
                UPDATE drive_file_registry
                SET {set_clause}, updated_at = NOW()
                WHERE file_registry_id = %s::uuid
                  AND batch_connector_id = (
                    SELECT batch_connector_id
                    FROM batch_connection
                    WHERE connection_id = %s::uuid
                  )
                RETURNING file_name, sheet_name, include
                """,
                (*values, file_registry_id, connection_id),
            )
            updated = cur.fetchone()

        if not updated:
            raise HTTPException(
                status_code=404,
                detail=f"File '{file_registry_id}' not found for this connection",
            )

        db_conn.commit()
        _audit(
            db_conn,
            env_id=env_id,
            entity_type="drive_file_registry",
            entity_id=file_registry_id,
            action="update",
            diff={**fields, "file_name": updated[0], "sheet_name": updated[1]},
            user=current_user.get("email", "api"),
        )

        return {
            "file_registry_id": file_registry_id,
            "file_name":        updated[0],
            "sheet_name":       updated[1],
            "include":          updated[2],
        }

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

# ---------------------------------------------------------------------------
# Google Drive — Extract
# ---------------------------------------------------------------------------

@app.post("/api/v1/batch/sources/google-drive/connections/{connection_id}/extract",response_model=GoogleDriveExtractResponse,)
def extract_drive(
    connection_id: str,
    current_user: dict = Depends(get_current_user),
) -> GoogleDriveExtractResponse:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")
        folder_id     = row[5]
        secret_ref    = row[6]
        target_project = row[12]

        if not folder_id:
            raise HTTPException(status_code=422, detail="Connection has no folder_id set")
        if not target_project:
            raise HTTPException(status_code=422, detail="Connection has no target_project — set a destination first")

        parent_bq_dataset = row[14]
        if not parent_bq_dataset:
            raise HTTPException(
                status_code=422,
                detail="Pipeline connection mapping_config.parent_bq_dataset is required",
            )

        cf_response = _call_workspace_extractor_cf({
            "action":            "extract_drive",
            "connection_id":     connection_id,
            "folder_id":         folder_id,
            "secret_ref":        secret_ref,
            "target_project":    target_project,
            "parent_bq_dataset": parent_bq_dataset,
        }, env_id=row[1])

        return GoogleDriveExtractResponse(
            connection_id  = connection_id,
            status         = cf_response.get("status", "error"),
            tables_loaded  = cf_response.get("tables_loaded", 0),
            tables_failed  = cf_response.get("tables_failed", 0),
            total_rows     = cf_response.get("total_rows", 0),
            total_bytes    = cf_response.get("total_bytes", 0),
            loaded         = cf_response.get("loaded", []),
            failed         = cf_response.get("failed", []),
            message        = cf_response.get("message", ""),
        )

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


# ---------------------------------------------------------------------------
# Google Drive — Run history
# ---------------------------------------------------------------------------

@app.get("/api/v1/batch/sources/google-drive/connections/{connection_id}/runs")
def get_drive_run_history(
    connection_id: str,
    limit: int = Query(default=50, le=200),
    _: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        _get_workspace_connection(db_conn, connection_id, "GOOGLE_DRIVE")

        with db_conn.cursor() as cur:
            cur.execute(
                """
                SELECT run_log_id::text, table_config_id::text,
                       dag_id, status, rows_extracted, bytes_loaded,
                       duration_seconds, start_time, end_time, created_at
                FROM batch_run_log
                WHERE table_config_id = %s::uuid
                  AND dag_id = 'drive_extractor_cf'
                ORDER BY created_at DESC
                LIMIT %s
                """,
                (connection_id, limit),
            )
            rows = cur.fetchall()

        runs = [
            {
                "run_log_id":       r[0],
                "connection_id":    r[1],
                "dag_id":           r[2],
                "status":           r[3],
                "rows_extracted":   r[4],
                "bytes_loaded":     r[5],
                "duration_seconds": r[6],
                "start_time":       r[7].isoformat() if r[7] else None,
                "end_time":         r[8].isoformat() if r[8] else None,
                "created_at":       r[9].isoformat() if r[9] else None,
            }
            for r in rows
        ]
        return {"runs": runs, "total": len(runs)}

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)


@app.post(
    "/api/v1/batch/sources/google-sheets/connections/{connection_id}/extract",
)
def extract_sheets(
    connection_id: str,
    table_config_id: str = Query(..., description="table_config_id to extract"),
    load_type: str = Query(default="FULL_LOAD", description="FULL_LOAD or INCREMENTAL"),
    current_user: dict = Depends(get_current_user),
) -> dict:
    if not _has_db_connection_config():
        raise HTTPException(status_code=503, detail="Database not configured")

    db_conn = None
    try:
        db_conn = get_db_connection()
        row = _get_workspace_connection(db_conn, connection_id, "GOOGLE_SHEETS")

        cf_response = _call_workspace_extractor_cf({
            "action":           "extract",
            "table_config_id":  table_config_id,
            "load_type":        load_type,
        }, env_id=row[1])

        return {
            "connection_id":   connection_id,
            "table_config_id": table_config_id,
            "status":          cf_response.get("status"),
            "rows_extracted":  cf_response.get("rows_extracted", 0),
            "bytes_written":   cf_response.get("bytes_written", 0),
            "message":         cf_response.get("message", ""),
        }

    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)

def _legacy_create_sheets_connection_and_extract(
    req: GoogleSheetsConnectionQuickRequest,
    response: Response,
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    One-shot: create connection + discover tabs + auto-extract first tab
    with default configs (all columns, FULL_LOAD, auto table/dataset names)
    """
    spreadsheet_id = _extract_spreadsheet_id_from_url(req.spreadsheet_url)
    if not spreadsheet_id:
        raise HTTPException(status_code=400, detail="Invalid Sheets URL")

    db_conn = None
    try:
        db_conn = get_db_connection()
        
        # 1. Create connection
        connection_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_connection (
                    connection_id, env_id, name, db_type,
                    spreadsheet_id, secret_ref, destination_id,
                    connection_mode, status, is_validated,
                    created_at, updated_at, created_by
                ) VALUES (
                    %s::uuid, %s::uuid, %s, 'GOOGLE_SHEETS',
                    %s, %s, %s::uuid,
                    'direct', 'active', FALSE,
                    %s, %s, %s
                )
                """,
                (connection_id, req.env_id, req.name, spreadsheet_id,
                 _WORKSPACE_SECRET_REF, req.destination_id, now, now,
                 current_user.get("email", req.created_by)),
            )
        db_conn.commit()

        # 2. Discover tabs from CF
        cf_sheets = _call_workspace_extractor_cf({
            "action": "discover_sheets",
            "spreadsheet_id": spreadsheet_id,
            "secret_ref": _WORKSPACE_SECRET_REF,
        })
        
        sheets = cf_sheets.get("sheets", [])
        if not sheets:
            raise HTTPException(status_code=400, detail="No sheets found in spreadsheet")

        # 3. Pick first tab (or user picks via req.sheet_name if provided)
        sheet_name = req.sheet_name or sheets[0]["sheet_name"]
        
        # 4. Discover columns with defaults
        cf_cols = _call_workspace_extractor_cf({
            "action": "discover_columns",
            "spreadsheet_id": spreadsheet_id,
            "sheet_name": sheet_name,
            "header_row_offset": 0,
            "secret_ref": _WORKSPACE_SECRET_REF,
        })
        
        columns = cf_cols.get("columns", [])

        # 5. Auto-create table config with all columns included
        table_config_id = str(uuid.uuid4())
        job_id = req.job_id or str(uuid.uuid4())  # user can provide job_id or we auto-gen
        target_dataset = req.target_dataset or f"{req.name.lower()}_dataset"
        target_table = req.target_table or sheet_name
        
        with db_conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO batch_table_config (
                    table_config_id, job_id, connection_id,
                    source_schema, source_table, load_type,
                    target_project, target_dataset, target_table,
                    target_staging_dataset, target_staging_table,
                    active, created_at, updated_at, created_by
                ) VALUES (
                    %s::uuid, %s::uuid, %s::uuid,
                    'sheets', %s, 'full',
                    %s, %s, %s,
                    'work', %s,
                    TRUE, %s, %s, %s
                )
                """,
                (table_config_id, job_id, connection_id,
                 sheet_name,
                 req.target_project, target_dataset, target_table,
                 f"work_{target_table}_stg",
                 now, now, current_user.get("email", req.created_by)),
            )
            
            # Insert all columns as included
            for i, col in enumerate(columns, 1):
                cur.execute(
                    """
                    INSERT INTO batch_column_config (
                        column_config_id, table_config_id, column_name,
                        target_data_type, include, column_order, created_at
                    ) VALUES (
                        %s::uuid, %s::uuid, %s, %s, TRUE, %s, %s
                    )
                    """,
                    (str(uuid.uuid4()), table_config_id,
                     col["bq_column"],
                     col["suggested_bq_type"],
                     i, now),
                )
        db_conn.commit()

        # 6. Immediately extract
        cf_extract = _call_workspace_extractor_cf({
            "action": "extract",
            "table_config_id": table_config_id,
            "load_type": "full",
        })

        response.status_code = 201
        return {
            "connection_id": connection_id,
            "table_config_id": table_config_id,
            "sheet_name": sheet_name,
            "target_dataset": target_dataset,
            "target_table": target_table,
            "status": cf_extract.get("status"),
            "rows_extracted": cf_extract.get("rows_extracted", 0),
            "bytes_written": cf_extract.get("bytes_written", 0),
            "message": "Connection created and data loaded successfully",
        }

    except HTTPException:
        raise
    except Exception as exc:
        if db_conn:
            db_conn.rollback()
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    finally:
        if db_conn is not None:
            release_db_connection(db_conn)
