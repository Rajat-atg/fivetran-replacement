"""
Upsert helpers that persist streaming-pipeline state into the control-plane
schema after a successful Terraform + schema-apply deployment.

All public functions accept an **open** psycopg2 connection and execute SQL
inside a cursor only — they do NOT commit.  The caller (``persist_pipeline_to_db``)
owns the single transaction boundary: it calls ``db_conn.commit()`` after all
10 steps succeed, or ``db_conn.rollback()`` if any step raises.  This ensures
the database is never left in a partially-written state.

UUIDs that must be stable across re-deployments of the same project are
derived with uuid.uuid5 so the same logical entity always maps to the same
row – enabling safe ON CONFLICT DO UPDATE semantics.

Call order expected by persist_pipeline_to_db()
------------------------------------------------
1.  upsert_environment()
2.  upsert_streaming_connector()   ← once per connector (source, then each sink)
3.  upsert_pipeline()
4.  upsert_streaming_pipeline()
5.  upsert_streaming_pipeline_policy()
6.  upsert_streaming_pipeline_schedule()
7.  upsert_streaming_pipeline_scaling_policy()
8.  upsert_streaming_pipeline_sinks()
9.  upsert_streaming_pipeline_runtime()   ← needs terraform_outputs
10. insert_audit_log()
11. auto_create_job_failure_alert()        ← idempotent; ON CONFLICT DO NOTHING
"""

from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg2
import psycopg2.extras
from google.cloud import bigquery
from app.services.utils import generate_env_id

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_NS = uuid.NAMESPACE_DNS


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)  # store as naive UTC


def _stable(seed: str) -> str:
    """Return a deterministic UUID-v5 string from an arbitrary seed."""
    return str(uuid.uuid5(_NS, seed))


def stable_env_id(project_id: str, env_name: str) -> str:
    return generate_env_id(project_id, env_name)


def stable_connector_id(env_id: str, connector_name: str) -> str:
    return _stable(f"connector:{env_id}:{connector_name}")


def stable_sink_id(pipeline_id: str, connector_id: str) -> str:
    return _stable(f"sink:{pipeline_id}:{connector_id}")


# ---------------------------------------------------------------------------
# 1. environments
# ---------------------------------------------------------------------------

def upsert_environment(
    *,
    db_conn: psycopg2.extensions.connection,
    project_id: str,
    env_name: str,
    region: str,
    default_network: str | None = None,
    created_by: str,
) -> str:
    """
    Insert or update the environment row for *(project_id, env_name)*.

    Returns the env_id (stable UUID-v5).
    """
    env_id = stable_env_id(project_id, env_name)
    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO environments (
                env_id, name, gcp_project_id, region,
                default_network, created_at, created_by
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (gcp_project_id, name) DO UPDATE SET
                region          = EXCLUDED.region,
                default_network = COALESCE(EXCLUDED.default_network, environments.default_network)
            """,
            (
                env_id,
                env_name,
                project_id,
                region,
                default_network,
                now,
                created_by,
            ),
        )

    return env_id


# ---------------------------------------------------------------------------
# 2. streaming_connectors
# ---------------------------------------------------------------------------

def upsert_streaming_connector(
    *,
    db_conn: psycopg2.extensions.connection,
    env_id: str,
    name: str,
    connector_type: str,
    config: dict[str, Any],
    secret_ref: str | None = None,
    payload_encryption_mode: str | None = None,
    payload_decrypt_key_ref: str | None = None,
    payload_encrypt_key_ref: str | None = None,
    status: str = "active",
    created_by: str,
    is_validated: bool = False,
) -> str:
    """
    Upsert a connector row and return its stable connector_id.

    connector_type examples:
        "aws_sqs_source"
        "gcp_pubsub_sink"
        "gcp_bq_sink"

    is_validated is only set to TRUE via the explicit validate endpoint.
    On any config change the flag is automatically reset to FALSE.
    """
    connector_id = stable_connector_id(env_id, name)
    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_connectors (
                connector_id, env_id, name, type, config,
                secret_ref, payload_encryption_mode,
                payload_decrypt_key_ref, payload_encrypt_key_ref,
                status, created_at, updated_at, created_by, is_validated
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (connector_id) DO UPDATE SET
                type                    = EXCLUDED.type,
                config                  = EXCLUDED.config,
                secret_ref              = COALESCE(EXCLUDED.secret_ref,              streaming_connectors.secret_ref),
                payload_encryption_mode = COALESCE(EXCLUDED.payload_encryption_mode, streaming_connectors.payload_encryption_mode),
                payload_decrypt_key_ref = COALESCE(EXCLUDED.payload_decrypt_key_ref, streaming_connectors.payload_decrypt_key_ref),
                payload_encrypt_key_ref = COALESCE(EXCLUDED.payload_encrypt_key_ref, streaming_connectors.payload_encrypt_key_ref),
                status                  = EXCLUDED.status,
                updated_at              = EXCLUDED.updated_at,
                is_validated            = CASE
                    WHEN EXCLUDED.config IS DISTINCT FROM streaming_connectors.config
                    THEN FALSE
                    ELSE streaming_connectors.is_validated
                END
            """,
            (
                connector_id,
                env_id,
                name,
                connector_type,
                psycopg2.extras.Json(config),
                secret_ref,
                payload_encryption_mode,
                payload_decrypt_key_ref,
                payload_encrypt_key_ref,
                status,
                now,
                now,
                created_by,
                is_validated,
            ),
        )

    return connector_id


def update_streaming_connector_by_id(
    *,
    db_conn: psycopg2.extensions.connection,
    connector_id: str,
    connector_type: str,
    config: dict[str, Any],
    secret_ref: str | None = None,
    status: str = "active",
) -> str:
    """
    Update an existing connector by id while preserving its logical name.

    This is used by deployment persistence when a wizard draft already created
    the connector rows. It prevents deploy from creating duplicate connectors
    with generated names for the same source/sink.

    Deployment payloads only carry the runtime-critical connector fields. Merge
    them into the saved JSONB config so auxiliary keys, such as sink
    transformations, do not get dropped and cause a validated connector to be
    marked unvalidated after a redeploy.
    """
    now = _now()
    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE streaming_connectors
            SET type         = %s,
                config       = config || %s::jsonb,
                secret_ref   = COALESCE(%s, secret_ref),
                status       = %s,
                updated_at   = %s,
                is_validated = CASE
                    WHEN type IS DISTINCT FROM %s THEN FALSE
                    WHEN (config || %s::jsonb) IS DISTINCT FROM config THEN FALSE
                    WHEN COALESCE(%s, secret_ref) IS DISTINCT FROM secret_ref THEN FALSE
                    ELSE is_validated
                END
            WHERE connector_id = %s::uuid
            """,
            (
                connector_type,
                psycopg2.extras.Json(config),
                secret_ref,
                status,
                now,
                connector_type,
                psycopg2.extras.Json(config),
                secret_ref,
                connector_id,
            ),
        )
        if cur.rowcount != 1:
            raise ValueError(f"Connector '{connector_id}' was not found")
    return connector_id


# ---------------------------------------------------------------------------
# 3. pipelines  (parent / shared row)
# ---------------------------------------------------------------------------

def upsert_pipeline(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    env_id: str,
    name: str,
    contract_id: str | None = None,
    pipeline_type: str = "streaming",
    state: str = "active",
    created_by: str,
) -> str:
    """
    Upsert the shared pipelines row.  Returns pipeline_id unchanged.

    *pipeline_id* must already be a valid UUID string (generated by the
    caller via _stable_pipeline_id / existing DB lookup).
    """
    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipelines (
                pipeline_id, env_id, name, pipeline_type, contract_id,
                state, created_at, updated_at, created_by
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                name        = EXCLUDED.name,
                contract_id = COALESCE(EXCLUDED.contract_id, pipelines.contract_id),
                state      = EXCLUDED.state,
                updated_at = EXCLUDED.updated_at
            """,
            (
                pipeline_id,
                env_id,
                name,
                pipeline_type,
                contract_id,
                state,
                now,
                now,
                created_by,
            ),
        )

    return pipeline_id


# ---------------------------------------------------------------------------
# 4. streaming_pipelines  (child)
# ---------------------------------------------------------------------------

def upsert_streaming_pipeline(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    source_connector_id: str,
    data_contract_id: str | None = None,
    runtime_mode: str = "cloud_function",
) -> None:
    """
    Upsert the streaming_pipelines child row.

    The parent pipelines row **must** already exist before calling this.
    """
    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_pipelines (pipeline_id, source_connector_id, data_contract_id, runtime_mode)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                source_connector_id = EXCLUDED.source_connector_id,
                data_contract_id = COALESCE(EXCLUDED.data_contract_id, streaming_pipelines.data_contract_id),
                runtime_mode = EXCLUDED.runtime_mode
            """,
            (pipeline_id, source_connector_id, data_contract_id, runtime_mode),
        )


# ---------------------------------------------------------------------------
# 5. streaming_pipeline_policy
# ---------------------------------------------------------------------------

def upsert_streaming_pipeline_policy(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    event_id_path: list[str] | None = None,
    event_time_path: str = "$.event_time",
    dedupe_window_seconds: int = 0,
    generate_event_id: bool = True,
    event_id_strategy: str = "sha256",
) -> None:
    """
    Upsert exactly-once / dedupe policy for a streaming pipeline.

    Defaults are conservative production-safe values; callers should
    override them when the DeploymentRequest carries explicit policy fields.
    """
    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_pipeline_policy (
                pipeline_id, event_id_path,
                event_time_path, dedupe_window_seconds,
                generate_event_id, event_id_strategy
            )
            VALUES (%s, %s::text[], %s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                event_id_path         = EXCLUDED.event_id_path,
                event_time_path       = EXCLUDED.event_time_path,
                dedupe_window_seconds = EXCLUDED.dedupe_window_seconds,
                generate_event_id     = EXCLUDED.generate_event_id,
                event_id_strategy     = EXCLUDED.event_id_strategy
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


# ---------------------------------------------------------------------------
# 6. streaming_pipeline_schedule
# ---------------------------------------------------------------------------

def upsert_streaming_pipeline_schedule(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    scheduler_cron: str | None = None,
    schedule_minutes: int | None = None,
    phase_a_seconds: int = 30,
    function_timeout_seconds: int = 540,
    phase_c_seconds: int = 30,
    overlap_grace_seconds: int | None = 10,
    event_log_retention_days: int = 30,
    event_log_archive_enabled: bool = False,
    event_log_archive_table: str | None = None,
    updated_by: str = "system",
) -> None:
    """
    Upsert schedule / phase-timing / retention config for a streaming pipeline.

    Supply either *scheduler_cron* (raw cron string, e.g. ``*/25 * * * *``) or
    *schedule_minutes* directly.  When *scheduler_cron* is provided it is stored
    as-is and *schedule_minutes* is derived from it; when only *schedule_minutes*
    is given the cron column is left NULL.  At least one must be provided.

    The Cloud Function pipeline defaults to ``*/25 * * * *`` (every 25 minutes).
    """
    if scheduler_cron is not None:
        resolved_minutes = _parse_schedule_minutes(scheduler_cron)
    elif schedule_minutes is not None:
        resolved_minutes = schedule_minutes
    else:
        # Default: every 25 minutes (Cloud Function pipeline default)
        scheduler_cron = "*/25 * * * *"
        resolved_minutes = 25

    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_pipeline_schedule (
                pipeline_id, schedule_minutes, phase_a_seconds,
                function_timeout_seconds, phase_c_seconds,
                overlap_grace_seconds, event_log_retention_days,
                event_log_archive_enabled, event_log_archive_table,
                scheduler_cron, updated_at, updated_by
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                schedule_minutes          = EXCLUDED.schedule_minutes,
                phase_a_seconds           = EXCLUDED.phase_a_seconds,
                function_timeout_seconds  = EXCLUDED.function_timeout_seconds,
                phase_c_seconds           = EXCLUDED.phase_c_seconds,
                overlap_grace_seconds     = EXCLUDED.overlap_grace_seconds,
                event_log_retention_days  = EXCLUDED.event_log_retention_days,
                event_log_archive_enabled = EXCLUDED.event_log_archive_enabled,
                event_log_archive_table   = EXCLUDED.event_log_archive_table,
                scheduler_cron            = COALESCE(EXCLUDED.scheduler_cron, streaming_pipeline_schedule.scheduler_cron),
                updated_at                = EXCLUDED.updated_at,
                updated_by                = EXCLUDED.updated_by
            """,
            (
                pipeline_id,
                resolved_minutes,
                phase_a_seconds,
                function_timeout_seconds,
                phase_c_seconds,
                overlap_grace_seconds,
                event_log_retention_days,
                event_log_archive_enabled,
                event_log_archive_table,
                scheduler_cron,
                now,
                updated_by,
            ),
        )


# ---------------------------------------------------------------------------
# 7. streaming_pipeline_scaling_policy
# ---------------------------------------------------------------------------

def upsert_streaming_pipeline_scaling_policy(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    enable_pubsub: bool = True,
    enable_dataflow: bool = False,
    backlog_threshold: int | None = None,
    lag_seconds_threshold: int | None = None,
    error_rate_threshold: float | None = None,
    throughput_threshold_eps: int | None = None,
    evaluation_window_seconds: int = 300,
    updated_by: str = "system",
) -> None:
    """
    Upsert auto-scaling thresholds for a streaming pipeline.
    """
    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_pipeline_scaling_policy (
                pipeline_id, enable_pubsub, enable_dataflow,
                backlog_threshold, lag_seconds_threshold,
                error_rate_threshold, throughput_threshold_eps,
                evaluation_window_seconds, updated_at, updated_by
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                enable_pubsub             = EXCLUDED.enable_pubsub,
                enable_dataflow           = EXCLUDED.enable_dataflow,
                backlog_threshold         = EXCLUDED.backlog_threshold,
                lag_seconds_threshold     = EXCLUDED.lag_seconds_threshold,
                error_rate_threshold      = EXCLUDED.error_rate_threshold,
                throughput_threshold_eps  = EXCLUDED.throughput_threshold_eps,
                evaluation_window_seconds = EXCLUDED.evaluation_window_seconds,
                updated_at                = EXCLUDED.updated_at,
                updated_by                = EXCLUDED.updated_by
            """,
            (
                pipeline_id,
                enable_pubsub,
                enable_dataflow,
                backlog_threshold,
                lag_seconds_threshold,
                error_rate_threshold,
                throughput_threshold_eps,
                evaluation_window_seconds,
                now,
                updated_by,
            ),
        )


# ---------------------------------------------------------------------------
# 8. streaming_pipeline_sinks
# ---------------------------------------------------------------------------

def upsert_streaming_pipeline_sink(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    connector_id: str,
    sink_type: str,
    transformations: dict | None = None,
    enabled: bool = True,
    is_validated: bool | None = None,
    order_index: int = 0,
) -> str:
    """
    Upsert one sink row for *pipeline_id* + *sink_type*.

    sink_type:  "pubsub"  |  "bigquery_storage_write"

    Returns the stable sink_id.
    The unique index ``ux_streaming_pipeline_sinks_pipeline_sink_type``
    (pipeline_id, sink_type) drives the ON CONFLICT clause.
    """
    sink_id = stable_sink_id(pipeline_id, connector_id)

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_pipeline_sinks (
                sink_id, pipeline_id, connector_id,
                sink_type, transformations, enabled, is_validated, order_index
            )
            VALUES (%s, %s, %s, %s, %s::jsonb, %s, COALESCE(%s, FALSE), %s)
            ON CONFLICT (pipeline_id, connector_id) DO UPDATE SET
                sink_type        = EXCLUDED.sink_type,
                transformations  = EXCLUDED.transformations,
                enabled          = EXCLUDED.enabled,
                is_validated     = CASE
                    WHEN %s IS NULL THEN streaming_pipeline_sinks.is_validated
                    ELSE EXCLUDED.is_validated
                END,
                order_index      = EXCLUDED.order_index
            """,
            (
                sink_id,
                pipeline_id,
                connector_id,
                sink_type,
                psycopg2.extras.Json(transformations or {}),
                enabled,
                is_validated,
                order_index,
                is_validated,
            ),
        )

    return sink_id


# ---------------------------------------------------------------------------
# 9. streaming_pipeline_runtime
# ---------------------------------------------------------------------------

def upsert_streaming_pipeline_runtime(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    service_account_email: str,
    pubsub_topic: str | None = None,
    pubsub_subscription: str | None = None,
    pubsub_exactly_once_enabled: bool | None = None,
    dataflow_template_gcs_path: str | None = None,
    dataflow_job_id: str | None = None,
    dataflow_job_name: str | None = None,
    dataflow_region: str | None = None,
    dataflow_job_state: str | None = None,
    worker_machine_type: str | None = None,
    min_workers: int | None = None,
    max_workers: int | None = None,
    dataflow_subnetwork: str | None = None,
    dataflow_temp_location: str | None = None,
    dataflow_staging_location: str | None = None,
    dlq_topic: str | None = None,
    kms_key: str | None = None,
) -> None:
    """
    Upsert the resolved GCP runtime resources for a streaming pipeline.

    Call this **after** ``run_terraform()`` so terraform outputs are
    available (pub/sub topic, service-account e-mail, etc.).
    """
    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_pipeline_runtime (
                pipeline_id, pubsub_topic, pubsub_subscription,
                pubsub_exactly_once_enabled, dataflow_template_gcs_path,
                dataflow_job_id, service_account_email,
                dlq_topic, kms_key, last_deployed_at,
                dataflow_job_name, dataflow_region, dataflow_job_state,
                worker_machine_type, min_workers, max_workers,
                dataflow_subnetwork, dataflow_temp_location, dataflow_staging_location
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (pipeline_id) DO UPDATE SET
                pubsub_topic                 = COALESCE(EXCLUDED.pubsub_topic,                 streaming_pipeline_runtime.pubsub_topic),
                pubsub_subscription          = COALESCE(EXCLUDED.pubsub_subscription,          streaming_pipeline_runtime.pubsub_subscription),
                pubsub_exactly_once_enabled  = COALESCE(EXCLUDED.pubsub_exactly_once_enabled,  streaming_pipeline_runtime.pubsub_exactly_once_enabled),
                dataflow_template_gcs_path   = COALESCE(EXCLUDED.dataflow_template_gcs_path,   streaming_pipeline_runtime.dataflow_template_gcs_path),
                dataflow_job_id              = COALESCE(EXCLUDED.dataflow_job_id,              streaming_pipeline_runtime.dataflow_job_id),
                service_account_email        = EXCLUDED.service_account_email,
                dlq_topic                    = COALESCE(EXCLUDED.dlq_topic,                    streaming_pipeline_runtime.dlq_topic),
                kms_key                      = COALESCE(EXCLUDED.kms_key,                      streaming_pipeline_runtime.kms_key),
                last_deployed_at             = EXCLUDED.last_deployed_at,
                dataflow_job_name            = COALESCE(EXCLUDED.dataflow_job_name,            streaming_pipeline_runtime.dataflow_job_name),
                dataflow_region              = COALESCE(EXCLUDED.dataflow_region,              streaming_pipeline_runtime.dataflow_region),
                dataflow_job_state           = COALESCE(EXCLUDED.dataflow_job_state,           streaming_pipeline_runtime.dataflow_job_state),
                worker_machine_type          = COALESCE(EXCLUDED.worker_machine_type,          streaming_pipeline_runtime.worker_machine_type),
                min_workers                  = COALESCE(EXCLUDED.min_workers,                  streaming_pipeline_runtime.min_workers),
                max_workers                  = COALESCE(EXCLUDED.max_workers,                  streaming_pipeline_runtime.max_workers),
                dataflow_subnetwork          = COALESCE(EXCLUDED.dataflow_subnetwork,          streaming_pipeline_runtime.dataflow_subnetwork),
                dataflow_temp_location       = COALESCE(EXCLUDED.dataflow_temp_location,       streaming_pipeline_runtime.dataflow_temp_location),
                dataflow_staging_location    = COALESCE(EXCLUDED.dataflow_staging_location,    streaming_pipeline_runtime.dataflow_staging_location)
            """,
            (
                pipeline_id,
                pubsub_topic,
                pubsub_subscription,
                pubsub_exactly_once_enabled,
                dataflow_template_gcs_path,
                dataflow_job_id,
                service_account_email,
                dlq_topic,
                kms_key,
                now,
                dataflow_job_name,
                dataflow_region,
                dataflow_job_state,
                worker_machine_type,
                min_workers,
                max_workers,
                dataflow_subnetwork,
                dataflow_temp_location,
                dataflow_staging_location,
            ),
        )


# ---------------------------------------------------------------------------
# 10. audit_log
# ---------------------------------------------------------------------------

def insert_audit_log(
    *,
    db_conn: psycopg2.extensions.connection,
    env_id: str,
    deployment_id: str | None = None,
    entity_type: str,
    entity_id: str | None = None,
    entity_key: str | None = None,
    action: str,
    diff: dict[str, Any] | None = None,
    created_by: str,
) -> str:
    """
    Append one audit-log entry.  Returns the new audit_id (random UUID).
    """
    if not entity_id and not entity_key:
        raise ValueError("audit log requires entity_id or entity_key")

    audit_id = str(uuid.uuid4())
    now = _now()

    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit_log (
                audit_id, env_id, deployment_id,
                entity_type, entity_id, entity_key, action,
                diff, created_at, created_by
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                audit_id,
                env_id,
                deployment_id,
                entity_type,
                entity_id,
                entity_key,
                action,
                psycopg2.extras.Json(diff) if diff is not None else None,
                now,
                created_by,
            ),
        )

    return audit_id


# ---------------------------------------------------------------------------
# Composite helper – called once from execute_deployment()
# ---------------------------------------------------------------------------

def _parse_schedule_minutes(cron: str) -> int:
    """
    Best-effort parse of schedule_minutes from a cron expression.

    ``*/25 * * * *``  → 25
    ``*/5 * * * *``   → 5
    Falls back to 25 on any parse error.
    """
    try:
        minute_field = cron.strip().split()[0]
        if minute_field.startswith("*/"):
            return int(minute_field[2:])
    except Exception:
        pass
    return 25


def persist_pipeline_to_db(
    *,
    db_conn: psycopg2.extensions.connection,
    # ── identity ──────────────────────────────────────────────────────────
    project_id: str,
    env_name: str = "default",
    pipeline_id: str,
    pipeline_name: str,           # required — no default; callers must supply a meaningful name
    deployment_id: str,
    created_by: str,
    # ── location ──────────────────────────────────────────────────────────
    region: str,
    vpc_name: str | None = None,
    # ── source (SQS) ──────────────────────────────────────────────────────
    aws_sqs_queue_url: str,
    aws_region: str,
    runtime_mode: str = "cloud_function",
    aws_access_key_secret_id: str | None = None,
    aws_secret_access_key_secret_id: str | None = None,
    aws_oidc_role_arn: str | None = None,
    auth_method: str = "oidc",
    source_connector_id: str | None = None,
    # ── sinks ─────────────────────────────────────────────────────────────
    pubsub_topic_name: str | None = None,
    bq_project_id: str | None = None,
    bq_dataset_id: str | None = None,
    bq_table_id: str | None = None,
    pubsub_connector_id: str | None = None,
    bq_connector_id: str | None = None,
    # ── runtime (available after terraform) ───────────────────────────────
    service_account_email: str | None = None,
    dataflow_template_gcs_path: str | None = None,
    dataflow_job_id: str | None = None,
    dataflow_job_name: str | None = None,
    dataflow_region: str | None = None,
    runtime_pubsub_topic: str | None = None,
    runtime_pubsub_subscription: str | None = None,
    worker_machine_type: str | None = None,
    min_workers: int | None = None,
    max_workers: int | None = None,
    dataflow_subnetwork: str | None = None,
    dataflow_temp_location: str | None = None,
    dataflow_staging_location: str | None = None,
    dlq_topic: str | None = None,
    # ── scheduler-derived schedule ────────────────────────────────────────
    scheduler_cron: str = "*/25 * * * *",
    function_timeout_seconds: int = 540,
    # ── wizard selections (all optional) ─────────────────────────────────
    contract: dict | None = None,           # ContractConfig.dict()
    contract_id: str | None = None,
    dedupe_policy: dict | None = None,      # DedupePolicy.dict()
    dq_mappings: list[dict] | None = None,  # list[DQMappingInput.dict()]
    alert_configs: list[dict] | None = None,  # list[AlertConfigInput.dict()]
) -> dict[str, str]:
    """
    Orchestrate all inserts for one streaming pipeline deployment.

    Returns a dict of the key IDs written so callers can log / reference them:
        {
            "env_id":               "…",
            "pipeline_id":          "…",
            "source_connector_id":  "…",
            "pubsub_connector_id":  "…" | None,
            "bq_connector_id":      "…" | None,
        }
    """
    try:
        # 1. Environment
        env_id = upsert_environment(
            db_conn=db_conn,
            project_id=project_id,
            env_name=env_name,
            region=region,
            default_network=vpc_name,
            created_by=created_by,
        )

        # 2a. Source connector  (AWS SQS)
        source_config: dict[str, Any] = {
            "queue_url":   aws_sqs_queue_url,
            "aws_region":  aws_region,
            "auth_method": auth_method,
        }
        if aws_oidc_role_arn:
            source_config["aws_oidc_role_arn"] = aws_oidc_role_arn
        uses_access_key_auth = auth_method == "access_key"
        if uses_access_key_auth and aws_access_key_secret_id:
            source_config["aws_access_key_secret_id"] = aws_access_key_secret_id
        if uses_access_key_auth and aws_secret_access_key_secret_id:
            source_config["aws_secret_access_key_secret_id"] = aws_secret_access_key_secret_id

        if source_connector_id:
            source_connector_id = update_streaming_connector_by_id(
                db_conn=db_conn,
                connector_id=source_connector_id,
                connector_type="aws_sqs_source",
                config=source_config,
                secret_ref=aws_access_key_secret_id if uses_access_key_auth else None,
            )
        else:
            source_connector_name = f"sqs-{aws_sqs_queue_url.rstrip('/').split('/')[-1]}"
            source_connector_id = upsert_streaming_connector(
                db_conn=db_conn,
                env_id=env_id,
                name=source_connector_name,
                connector_type="aws_sqs_source",
                config=source_config,
                secret_ref=aws_access_key_secret_id if uses_access_key_auth else None,
                created_by=created_by,
            )

        # 2b. Pub/Sub sink connector (optional)
        if pubsub_topic_name:
            if pubsub_connector_id:
                pubsub_connector_id = update_streaming_connector_by_id(
                    db_conn=db_conn,
                    connector_id=pubsub_connector_id,
                    connector_type="gcp_pubsub_sink",
                    config={"topic": pubsub_topic_name, "project_id": project_id},
                )
            else:
                pubsub_connector_id = upsert_streaming_connector(
                    db_conn=db_conn,
                    env_id=env_id,
                    name=f"pubsub-{pubsub_topic_name}",
                    connector_type="gcp_pubsub_sink",
                    config={"topic": pubsub_topic_name, "project_id": project_id},
                    created_by=created_by,
                )

        # 2c. BigQuery sink connector (optional)
        if bq_dataset_id and bq_table_id:
            effective_bq_project = bq_project_id or project_id
            bq_config = {
                "project_id": effective_bq_project,
                "dataset_id": bq_dataset_id,
                "table_id":   bq_table_id,
            }
            if bq_connector_id:
                bq_connector_id = update_streaming_connector_by_id(
                    db_conn=db_conn,
                    connector_id=bq_connector_id,
                    connector_type="gcp_bq_sink",
                    config=bq_config,
                )
            else:
                bq_connector_id = upsert_streaming_connector(
                    db_conn=db_conn,
                    env_id=env_id,
                    name=f"bq-{effective_bq_project}.{bq_dataset_id}.{bq_table_id}",
                    connector_type="gcp_bq_sink",
                    config=bq_config,
                    created_by=created_by,
                )

        data_contract_id = contract_id
        if contract:
            data_contract_id, _ = upsert_streaming_data_contract(
                db_conn=db_conn,
                service_name=contract["service_name"],
                service_identifier_field=contract["service_identifier_field"],
                service_identifier_value=contract["service_identifier_value"],
                contract_schema=contract["contract_schema"],
                created_by=created_by,
            )

        # 3. Pipeline parent
        upsert_pipeline(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            env_id=env_id,
            name=pipeline_name,
            contract_id=data_contract_id,
            pipeline_type="streaming",
            state="active",
            created_by=created_by,
        )

        # 4. Streaming pipeline child
        upsert_streaming_pipeline(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            source_connector_id=source_connector_id,
            data_contract_id=data_contract_id,
            runtime_mode=runtime_mode,
        )

        # 5. Policy — use dedupe_policy from wizard if provided; else sensible defaults
        policy_kwargs: dict[str, Any] = {"db_conn": db_conn, "pipeline_id": pipeline_id}
        if dedupe_policy:
            if dedupe_policy.get("event_id_path"):
                eid = dedupe_policy["event_id_path"]
                policy_kwargs["event_id_path"] = eid if isinstance(eid, list) else [eid]
            if dedupe_policy.get("dedupe_id_path") is not None:
                dp = dedupe_policy["dedupe_id_path"]
                if dp:
                    policy_kwargs["event_id_path"] = dp if isinstance(dp, list) else [dp]
            if dedupe_policy.get("event_time_path"):
                policy_kwargs["event_time_path"] = dedupe_policy["event_time_path"]
            if dedupe_policy.get("dedupe_window_seconds") is not None:
                policy_kwargs["dedupe_window_seconds"] = dedupe_policy["dedupe_window_seconds"]
            if dedupe_policy.get("generate_event_id") is not None:
                policy_kwargs["generate_event_id"] = dedupe_policy["generate_event_id"]
            if dedupe_policy.get("event_id_strategy"):
                policy_kwargs["event_id_strategy"] = dedupe_policy["event_id_strategy"]
        upsert_streaming_pipeline_policy(**policy_kwargs)

        # 6. Schedule — pass raw cron so both scheduler_cron and schedule_minutes are stored
        upsert_streaming_pipeline_schedule(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            scheduler_cron=scheduler_cron,
            function_timeout_seconds=function_timeout_seconds,
            updated_by=created_by,
        )

        upsert_streaming_pipeline_scaling_policy(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            enable_pubsub=bool(pubsub_topic_name or runtime_mode == "dataflow"),
            enable_dataflow=(runtime_mode == "dataflow"),
            updated_by=created_by,
        )

        # 8. Sinks
        sink_order = 0
        if pubsub_connector_id:
            upsert_streaming_pipeline_sink(
                db_conn=db_conn,
                pipeline_id=pipeline_id,
                connector_id=pubsub_connector_id,
                sink_type="pubsub",
                enabled=True,
                order_index=sink_order,
            )
            sink_order += 1

        if bq_connector_id:
            upsert_streaming_pipeline_sink(
                db_conn=db_conn,
                pipeline_id=pipeline_id,
                connector_id=bq_connector_id,
                sink_type="bigquery_storage_write",
                enabled=True,
                order_index=sink_order,
            )

        # 9. Runtime  (service_account_email may be None if called pre-terraform;
        #    the row is upserted again with full info after terraform outputs.)
        #    pubsub_subscription is not populated here — not used for the Cloud
        #    Function pipeline yet. TODO: wire from terraform outputs when needed.
        if service_account_email:
            upsert_streaming_pipeline_runtime(
                db_conn=db_conn,
                pipeline_id=pipeline_id,
                service_account_email=service_account_email,
                pubsub_topic=runtime_pubsub_topic if runtime_mode == "dataflow" else pubsub_topic_name,
                pubsub_subscription=runtime_pubsub_subscription if runtime_mode == "dataflow" else None,
                dataflow_template_gcs_path=dataflow_template_gcs_path,
                dataflow_job_id=dataflow_job_id,
                dataflow_job_name=dataflow_job_name,
                dataflow_region=dataflow_region,
                dataflow_job_state="running" if dataflow_job_id else None,
                worker_machine_type=worker_machine_type,
                min_workers=min_workers,
                max_workers=max_workers,
                dataflow_subnetwork=dataflow_subnetwork,
                dataflow_temp_location=dataflow_temp_location,
                dataflow_staging_location=dataflow_staging_location,
                dlq_topic=dlq_topic,
            )

        # 10. Audit log
        insert_audit_log(
            db_conn=db_conn,
            env_id=env_id,
            deployment_id=deployment_id,
            entity_type="pipelines",
            entity_id=pipeline_id,
            action="deploy",
            diff={
                "source_connector_id": source_connector_id,
                "pubsub_connector_id": pubsub_connector_id,
                "bq_connector_id":     bq_connector_id,
            },
            created_by=created_by,
        )

        # 11. Auto-create a job_failure alert config (enabled=TRUE, no recipients
        #     yet — user fills in via PUT /api/v1/pipelines/{id}/alerts).
        #     ON CONFLICT DO NOTHING so re-deployments don't overwrite user edits.
        auto_create_job_failure_alert(
            db_conn=db_conn,
            pipeline_id=pipeline_id,
            created_by=created_by,
        )

        # 13. DQ rule mappings — from wizard selection (optional)
        if dq_mappings:
            upsert_dq_rule_mappings(
                db_conn=db_conn,
                pipeline_id=pipeline_id,
                mappings=dq_mappings,
                created_by=created_by,
            )

        # 14. Alert configs — from wizard selection (optional)
        #     Explicit configs from the wizard override the auto-created job_failure row.
        if alert_configs:
            upsert_alert_configs(
                db_conn=db_conn,
                pipeline_id=pipeline_id,
                alert_configs=alert_configs,
                created_by=created_by,
            )

        db_conn.commit()
        return {
            "env_id":              env_id,
            "pipeline_id":         pipeline_id,
            "source_connector_id": source_connector_id,
            "pubsub_connector_id": pubsub_connector_id or "",
            "bq_connector_id":     bq_connector_id or "",
        }

    except Exception:
        db_conn.rollback()
        raise
    
# ---------------------------------------------------------------------------
# DQ rule mappings  (dq_rule_mapping)
# ---------------------------------------------------------------------------

def upsert_dq_rule_mappings(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    mappings: list[dict],  # [{rule_id, column_name, config, enabled}]
    created_by: str,
) -> list[str]:
    """Bulk-upsert DQ rule mappings for a streaming pipeline.  Returns list of mapping_ids."""
    now = _now()
    mapping_ids: list[str] = []
    with db_conn.cursor() as cur:
        for m in mappings:
            mapping_id = _stable(f"dq_mapping:{pipeline_id}:{m['rule_id']}:{m.get('column_name', '')}")
            cur.execute(
                """
                INSERT INTO dq_rule_mapping (
                    mapping_id, rule_id, streaming_pipeline_id,
                    column_name, config, auto_generated, enabled,
                    created_at, created_by, updated_at, updated_by
                )
                VALUES (%s, %s::uuid, %s::uuid, %s, %s, FALSE, %s, %s, %s, %s, %s)
                ON CONFLICT (mapping_id) DO UPDATE SET
                    config     = EXCLUDED.config,
                    enabled    = EXCLUDED.enabled,
                    updated_at = EXCLUDED.updated_at,
                    updated_by = EXCLUDED.updated_by
                """,
                (
                    mapping_id,
                    m["rule_id"],
                    pipeline_id,
                    m.get("column_name"),
                    psycopg2.extras.Json(m.get("config", {})),
                    m.get("enabled", True),
                    now,
                    created_by,
                    now,
                    created_by,
                ),
            )
            mapping_ids.append(mapping_id)
    return mapping_ids


# ---------------------------------------------------------------------------
# Alert configs  (pipeline_alert_config)
# ---------------------------------------------------------------------------

def upsert_alert_configs(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    alert_configs: list[dict],  # [{alert_type, enabled, recipients, notification_groups, ...}]
    created_by: str,
) -> None:
    """Upsert explicit alert configs supplied in the deployment request.

    Overwrites any user-provided fields; ON CONFLICT DO UPDATE so re-deploying
    with the same alert_type updates the existing row rather than creating a
    duplicate.
    """
    now = _now()
    with db_conn.cursor() as cur:
        for ac in alert_configs:
            alert_id = str(uuid.uuid5(_NS, f"alert:{ac['alert_type']}:{pipeline_id}"))
            cur.execute(
                """
                INSERT INTO pipeline_alert_config (
                    alert_id, pipeline_id, alert_type, enabled,
                    recipients, notification_groups, slack_webhook,
                    threshold, report_cron, created_by, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (pipeline_id, alert_type) DO UPDATE SET
                    enabled             = EXCLUDED.enabled,
                    recipients          = EXCLUDED.recipients,
                    notification_groups = EXCLUDED.notification_groups,
                    slack_webhook       = COALESCE(EXCLUDED.slack_webhook, pipeline_alert_config.slack_webhook),
                    threshold           = COALESCE(EXCLUDED.threshold, pipeline_alert_config.threshold),
                    report_cron         = COALESCE(EXCLUDED.report_cron, pipeline_alert_config.report_cron),
                    updated_at          = EXCLUDED.updated_at
                """,
                (
                    alert_id,
                    pipeline_id,
                    ac["alert_type"],
                    ac.get("enabled", True),
                    psycopg2.extras.Json(ac.get("recipients", [])),
                    psycopg2.extras.Json(ac.get("notification_groups", [])),
                    ac.get("slack_webhook"),
                    psycopg2.extras.Json(ac.get("threshold", {})),
                    ac.get("report_cron"),
                    created_by,
                    now,
                ),
            )


def mark_pipeline_deleted(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
) -> bool:
    """
    Flip pipelines.state to 'deleted'.  Returns True if the row existed.
    Does NOT commit — caller owns the transaction boundary.
    """
    with db_conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pipelines
               SET state      = 'deleted',
                   updated_at = %s
             WHERE pipeline_id = %s
            RETURNING pipeline_id
            """,
            (_now(), pipeline_id),
        )
        return cur.fetchone() is not None


def auto_create_job_failure_alert(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    created_by: str,
) -> None:
    """Insert a default job_failure alert config row for a new pipeline.

    Idempotent — ON CONFLICT DO NOTHING ensures re-deployments do not
    overwrite user-configured recipients or notification groups.
    Does NOT commit — caller owns the transaction boundary.
    """
    alert_id = str(uuid.uuid5(_NS, f"alert:job_failure:{pipeline_id}"))
    now = _now()
    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline_alert_config (
                alert_id, pipeline_id, alert_type, enabled,
                recipients, notification_groups, threshold,
                created_by, updated_at
            ) VALUES (%s, %s, 'job_failure', TRUE, '[]', '[]', '{}', %s, %s)
            ON CONFLICT (pipeline_id, alert_type) DO NOTHING
            """,
            (alert_id, pipeline_id, created_by, now),
        )


# ---------------------------------------------------------------------------
# Plan B — contract sync endpoint helper
# ---------------------------------------------------------------------------

def upsert_streaming_data_contract(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str | None = None,
    service_name: str,
    service_identifier_field: str = "$.source_service",
    service_identifier_value: str | None = None,
    contract_schema: dict,
    created_by: str | None = None,
    updated_by: str = "github_actions",
) -> tuple[str, int]:
    """Upsert a data contract and return (contract_id, new_version).

    Increments version on every update so the Dataflow job's background
    poll detects the change within CONTRACT_POLL_INTERVAL_SECONDS.
    Does NOT commit — caller owns the transaction boundary.
    """
    contract_id = str(uuid.uuid5(_NS, f"contract:{service_name}"))
    now = _now()
    actor = created_by or updated_by
    identifier_value = service_identifier_value or service_name
    with db_conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO streaming_data_contracts (
                contract_id, service_name, service_identifier_field,
                service_identifier_value, contract_schema, is_active,
                version, created_at, updated_at, created_by
            ) VALUES (%s, %s, %s, %s, %s, TRUE, 1, %s, %s, %s)
            ON CONFLICT (service_name) DO UPDATE SET
                contract_schema = EXCLUDED.contract_schema,
                version         = streaming_data_contracts.version + 1,
                is_active       = TRUE,
                updated_at      = EXCLUDED.updated_at
            RETURNING contract_id, version
            """,
            (
                contract_id,
                service_name,
                service_identifier_field,
                identifier_value,
                psycopg2.extras.Json(contract_schema),
                now,
                now,
                actor,
            ),
        )
        row = cur.fetchone()
        if pipeline_id:
            cur.execute(
                """
                UPDATE pipelines
                SET contract_id = %s::uuid, updated_at = %s
                WHERE pipeline_id = %s::uuid
                """,
                (contract_id, now, pipeline_id),
            )
            cur.execute(
                """
                UPDATE streaming_pipelines
                SET data_contract_id = %s::uuid
                WHERE pipeline_id = %s::uuid
                """,
                (contract_id, pipeline_id),
            )
    return str(row[0]), row[1]


def sync_streaming_bq_schema(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    service_name: str,
    contract_id: str,
    old_version: int,
    new_version: int,
    new_schema: dict,
    bq_project: str,
    bq_dataset: str,
    bq_table: str,
) -> list[dict]:
    """Diff contract_schema against the live BQ table and ADD new columns.

    Plan B primary path — called by POST /api/v1/streaming/contracts/sync
    immediately after upsert_streaming_data_contract(). Runs BQ schema
    update synchronously so new columns exist before any events arrive.

    Returns a list of change dicts written to streaming_schema_change_log.
    Does NOT commit — caller owns the transaction boundary.
    """
    bq_client = bigquery.Client(project=bq_project)
    table_ref = f"{bq_project}.{bq_dataset}.{bq_table}"

    try:
        bq_table_obj = bq_client.get_table(table_ref)
    except Exception as exc:
        logger.error("sync_streaming_bq_schema: could not fetch BQ table %s: %s", table_ref, exc)
        return []

    existing_columns = {field.name.lower(): field.field_type for field in bq_table_obj.schema}
    new_fields = new_schema.get("fields", [])

    _type_map = {
        "string": "STRING", "integer": "INTEGER", "int": "INTEGER",
        "float": "FLOAT", "boolean": "BOOL", "bool": "BOOL",
        "timestamp": "TIMESTAMP", "date": "DATE", "bytes": "BYTES", "json": "JSON",
    }

    columns_to_add: list[bigquery.SchemaField] = []
    for field in new_fields:
        col_name = field.get("name", "").lower()
        col_type = _type_map.get(field.get("type", "string").lower(), "STRING")
        if col_name and col_name not in existing_columns:
            columns_to_add.append(bigquery.SchemaField(col_name, col_type, mode="NULLABLE"))

    bq_applied = False
    if columns_to_add:
        bq_table_obj.schema = list(bq_table_obj.schema) + columns_to_add
        try:
            bq_client.update_table(bq_table_obj, ["schema"])
            bq_applied = True
            logger.info(
                "sync_streaming_bq_schema: added %d column(s) to %s: %s",
                len(columns_to_add), table_ref, [f.name for f in columns_to_add],
            )
        except Exception as exc:
            logger.error("sync_streaming_bq_schema: BQ update_table failed: %s", exc)

    now = _now()
    changes: list[dict] = []
    new_field_names = {f.get("name", "").lower() for f in new_fields}

    for col in columns_to_add:
        changes.append({
            "column_name": col.name, "change_type": "added",
            "old_schema_type": None, "new_schema_type": col.field_type,
            "bq_alter_applied": bq_applied,
        })
    for col_name in (set(existing_columns.keys()) - new_field_names):
        if not col_name.startswith("_"):  # ignore internal BQ columns
            changes.append({
                "column_name": col_name, "change_type": "removed",
                "old_schema_type": existing_columns[col_name], "new_schema_type": None,
                "bq_alter_applied": False,
            })

    with db_conn.cursor() as cur:
        for change in changes:
            cur.execute(
                """
                INSERT INTO streaming_schema_change_log (
                    pipeline_id, service_name, contract_id,
                    old_version, new_version,
                    column_name, change_type,
                    old_schema_type, new_schema_type,
                    bq_alter_applied, detected_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    pipeline_id, service_name, contract_id,
                    old_version, new_version,
                    change["column_name"], change["change_type"],
                    change["old_schema_type"], change["new_schema_type"],
                    change["bq_alter_applied"], now,
                ),
            )

    return changes