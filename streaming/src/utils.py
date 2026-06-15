from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import google.auth
import psycopg2
from google.cloud import bigquery
from google.cloud import pubsub_v1
from google.cloud import secretmanager
from psycopg2.extras import Json, execute_values

logger = logging.getLogger(__name__)

PG_HOST = os.environ.get("PG_HOST", "").strip()
PG_DB = os.environ.get("PG_DB", "").strip()
PG_PORT = os.environ.get("PG_PORT", "5432").strip()
PG_USER = os.environ.get("PG_USER", "").strip()
PG_PASSWORD = os.environ.get("PG_PASSWORD", "").strip()
PG_PASSWORD_SECRET_ID = os.environ.get("PG_PASSWORD_SECRET_ID", "").strip()

BQ_PROJECT = ""
BQ_DATASET = ""
BQ_TABLE = ""
PUBSUB_PROJECT = ""
PUBSUB_TOPIC = ""
BQ_APPLY_FLATTENING = False  # overridden at runtime by configure_sinks()
BQ_RAW_TABLE = ""
BQ_CONTRACT_FIELD_NAMES: list[str] = []
BQ_CONTRACT_FIELDS: list[bigquery.SchemaField] = []


_db_connection = None
_bq_client = None
_secret_client = None
_pubsub_publisher = None
_raw_bq_payload_passthrough_cache: dict[str, set[str]] = {}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _default_gcp_project_id() -> str:
    try:
        _, project_id = google.auth.default()
    except Exception:
        return ""
    return str(project_id or "").strip()


def get_secret(secret_id: str, project_id: str | None = None) -> str:
    if not secret_id:
        raise ValueError("secret_id is required")
    if secret_id.startswith("projects/"):
        name = secret_id if "/versions/" in secret_id else f"{secret_id}/versions/latest"
    else:
        project = (project_id or _default_gcp_project_id()).strip()
        if not project:
            raise RuntimeError(
                "GCP project id is required for short Secret Manager ids. "
                "Use a full projects/<project>/secrets/<secret>/versions/latest reference."
            )
        name = f"projects/{project}/secrets/{secret_id}/versions/latest"
    global _secret_client
    if _secret_client is None:
        _secret_client = secretmanager.SecretManagerServiceClient()
    response = _secret_client.access_secret_version(name=name)
    return response.payload.data.decode("utf-8")


def get_db_connection():
    global _db_connection
    if _db_connection and _db_connection.closed == 0:
        return _db_connection

    db_password = PG_PASSWORD
    if not db_password and PG_PASSWORD_SECRET_ID:
        db_password = get_secret(PG_PASSWORD_SECRET_ID)
    if not PG_HOST or not PG_DB or not PG_USER or not db_password:
        raise RuntimeError("Missing DB connection settings. Required: PG_HOST, PG_DB, PG_USER, PG_PASSWORD_SECRET_ID/PG_PASSWORD")

    _db_connection = psycopg2.connect(
        host=PG_HOST,
        port=int(PG_PORT or "5432"),
        dbname=PG_DB,
        user=PG_USER,
        password=db_password,
        sslmode="require"
    )
    _db_connection.autocommit = True
    return _db_connection


def get_bq_client():
    global _bq_client
    if _bq_client is None:
        _bq_client = bigquery.Client(project=BQ_PROJECT or None)
    return _bq_client


def get_pubsub_publisher():
    global _pubsub_publisher
    if _pubsub_publisher is None:
        _pubsub_publisher = pubsub_v1.PublisherClient()
    return _pubsub_publisher


def get_platform_config_value(config_key: str) -> str:
    if not config_key:
        return ""
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT config_value
        FROM platform_config
        WHERE config_key = %s
        LIMIT 1;
        """,
        (config_key,),
    )
    row = cursor.fetchone()
    cursor.close()
    return str(row[0] or "").strip() if row else ""


def is_pubsub_configured() -> bool:
    return bool(PUBSUB_TOPIC and PUBSUB_PROJECT)


def is_bq_configured() -> bool:
    return bool(BQ_PROJECT and BQ_DATASET and BQ_TABLE)


def _as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {"true", "1", "yes", "y", "on"}:
            return True
        if normalized in {"false", "0", "no", "n", "off"}:
            return False
    return bool(value)


def normalize_topic_path(topic: str, project_id: str) -> str:
    if topic.startswith("projects/"):
        return topic
    return f"projects/{project_id}/topics/{topic}"


def test_bq_connection() -> None:
    if not is_bq_configured():
        return
    try:
        get_bq_client().get_table(f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}")
    except Exception:
        # Table may not exist yet — sync_bq_sink_table() will create it.
        # Just verify the dataset is reachable instead.
        get_bq_client().get_dataset(f"{BQ_PROJECT}.{BQ_DATASET}")


# BQ type mapping
_JSON_SCHEMA_TYPE_TO_BQ_TYPE: dict[str, str] = {
    "string":  "STRING",
    "number":  "FLOAT64",
    "integer": "INT64",
    "boolean": "BOOL",
    "object":  "JSON",
    "array":   "JSON",
}


def _build_bq_schema_from_contract(pipeline_id: str) -> list[bigquery.SchemaField]:
    """
    Fetches the active contract for this pipeline directly from
    streaming_data_contracts, then converts its JSON Schema properties
    into BigQuery SchemaField objects.
    """
    conn   = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT sdc.contract_schema
        FROM streaming_pipelines AS p
        JOIN streaming_data_contracts AS sdc
        ON p.data_contract_id = sdc.contract_id
        WHERE p.pipeline_id = %s
        AND sdc.is_active = TRUE
        LIMIT 1;
        """,
        (pipeline_id,),
    )
    row = cursor.fetchone()
    cursor.close()

    if not row or not row[0]:
        logger.warning(
            "No active contract found for pipeline_id='%s' — skipping BQ schema build.",
            pipeline_id,
        )
        return []

    schema_def = row[0]  # psycopg2 returns JSONB as a dict already

    bq_fields = []
    for field_name, field_def in (schema_def.get("properties") or {}).items():
        json_type = field_def.get("type", "string") if isinstance(field_def, dict) else "string"

        if isinstance(json_type, list):
            json_type = next((t for t in json_type if t != "null"), "string")

        bq_type = _JSON_SCHEMA_TYPE_TO_BQ_TYPE.get(json_type, "STRING")
        bq_fields.append(bigquery.SchemaField(field_name, bq_type, mode="NULLABLE"))

    for field_def in schema_def.get("fields") or []:
        field_name = field_def.get("name")
        if not field_name:
            continue
        json_type = str(field_def.get("type") or "string").lower()
        bq_type = _JSON_SCHEMA_TYPE_TO_BQ_TYPE.get(json_type, "STRING")
        bq_fields.append(bigquery.SchemaField(field_name, bq_type, mode="NULLABLE"))

    return bq_fields


def _ensure_bq_table_schema(table_ref: str, target_schema: list[bigquery.SchemaField]) -> None:
    bq_client = get_bq_client()
    try:
        live_table = bq_client.get_table(table_ref)
    except Exception as exc:
        from google.api_core.exceptions import NotFound

        if not isinstance(exc, NotFound):
            raise RuntimeError(f"BQ sink table check failed for '{table_ref}': {exc}") from exc
        bq_client.create_table(bigquery.Table(table_ref, schema=target_schema))
        logger.info(
            "BQ schema sync: created '%s' with %d field(s): %s",
            table_ref, len(target_schema), [field.name for field in target_schema],
        )
        return

    live_field_names = {field.name.lower() for field in live_table.schema}
    new_columns = [
        field for field in target_schema if field.name.lower() not in live_field_names
    ]
    if not new_columns:
        logger.info("BQ schema sync: table '%s' is up to date.", table_ref)
        return
    live_table.schema = list(live_table.schema) + new_columns
    bq_client.update_table(live_table, ["schema"])
    logger.info(
        "BQ schema sync: added %d column(s) to '%s': %s",
        len(new_columns), table_ref, [field.name for field in new_columns],
    )


def _raw_bq_schema(contract_fields: list[bigquery.SchemaField] | None = None) -> list[bigquery.SchemaField]:
    raw_schema = [
        bigquery.SchemaField("event_id", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("payload", "JSON", mode="NULLABLE"),
        bigquery.SchemaField("inserted_at", "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("inserted_by", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("event_time_path", "TIMESTAMP", mode="NULLABLE"),
    ]
    raw_field_names = {field.name.lower() for field in raw_schema}
    raw_schema.extend(
        bigquery.SchemaField(field.name, field.field_type, mode="NULLABLE")
        for field in (contract_fields or [])
        if field.name.lower() not in raw_field_names
    )
    return raw_schema


def _ensure_raw_bq_table(contract_fields: list[bigquery.SchemaField] | None = None) -> None:
    """Ensure the raw BQ sink table exists."""
    if not BQ_PROJECT or not BQ_DATASET or not BQ_RAW_TABLE:
        return

    raw_table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_RAW_TABLE}"
    _ensure_bq_table_schema(raw_table_ref, _raw_bq_schema(contract_fields))


def _raw_bq_payload_passthrough_fields(table_ref: str) -> set[str]:
    """Return existing non-raw table fields that should be filled from payload."""
    if table_ref in _raw_bq_payload_passthrough_cache:
        return _raw_bq_payload_passthrough_cache[table_ref]
    raw_fields = {"event_id", "payload", "inserted_at", "inserted_by", "event_time_path"}
    contract_fields = {field_name.lower() for field_name in BQ_CONTRACT_FIELD_NAMES}
    try:
        table = get_bq_client().get_table(table_ref)
    except Exception as exc:
        logger.warning("Could not inspect raw BQ table schema for %s: %s", table_ref, exc)
        return set()
    passthrough_fields = {
        field.name
        for field in table.schema
        if field.name.lower() not in raw_fields
        and (field.name.lower() in contract_fields or field.mode == "REQUIRED")
    }
    _raw_bq_payload_passthrough_cache[table_ref] = passthrough_fields
    return passthrough_fields


def sync_bq_sink_table(pipeline_id: str) -> None:
    """
    Ensure the configured BigQuery sink table exists.

    In raw mode, this creates the raw JSON table. In flattened mode, it creates
    or extends the configured table from the active data contract schema.
    """
    if not is_bq_configured():
        logger.warning(
            "sync_bq_sink_table: skipping because BQ sink is incomplete: project=%r dataset=%r table=%r",
            BQ_PROJECT, BQ_DATASET, BQ_TABLE,
        )
        return

    global BQ_CONTRACT_FIELD_NAMES, BQ_CONTRACT_FIELDS

    if not BQ_APPLY_FLATTENING:
        contract_schema = _build_bq_schema_from_contract(pipeline_id)
        BQ_CONTRACT_FIELDS = contract_schema
        BQ_CONTRACT_FIELD_NAMES = [field.name for field in contract_schema]
        _ensure_raw_bq_table(contract_schema)
        return

    table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
    contract_schema = _build_bq_schema_from_contract(pipeline_id)
    BQ_CONTRACT_FIELDS = contract_schema
    BQ_CONTRACT_FIELD_NAMES = [field.name for field in contract_schema]
    contract_schema.extend(
        [
            bigquery.SchemaField("inserted_at", "TIMESTAMP", mode="NULLABLE"),
            bigquery.SchemaField("inserted_by", "STRING", mode="NULLABLE"),
        ]
    )

    if not contract_schema:
        logger.warning(
            "sync_bq_sink_table: no active contract schema for pipeline_id='%s'; skipping flattened table sync.",
            pipeline_id,
        )
        return

    _ensure_bq_table_schema(table_ref, contract_schema)



def test_pubsub_connection(project_id: str | None = None, topic: str | None = None) -> None:
    effective_project = (project_id or PUBSUB_PROJECT).strip()
    effective_topic = (topic or PUBSUB_TOPIC).strip()
    if not effective_project or not effective_topic:
        return
    topic_path = normalize_topic_path(effective_topic, effective_project)
    get_pubsub_publisher().get_topic(request={"topic": topic_path})


def insert_instance_registry(
    pipeline_id: str,
    runtime_type: str = "cloud_function",
    triggered_by: str = "scheduler",
    status: str = "initializing",
) -> str:
    conn = get_db_connection()
    cursor = conn.cursor()
    instance_id = f"cf-{uuid.uuid4()}"
    cursor.execute(
        """
        INSERT INTO streaming_instance_registry (
            instance_id, pipeline_id, runtime_type, status, events_processed, failures, started_at, triggered_by
        ) VALUES (%s,%s,%s,%s,%s,%s,now(),%s);
        """,
        (instance_id, pipeline_id, runtime_type, status, 0, 0, triggered_by),
    )
    cursor.close()
    return instance_id


def update_instance_registry_status(
    instance_id: str,
    status: str,
    events_processed: int | None = None,
    failures: int | None = None,
    finalize: bool = False,
    # Resource metrics — written only when finalize=True
    cpu_seconds: float | None = None,
    memory_gb_seconds: float | None = None,
    egress_bytes: int | None = None,
    api_calls: dict | None = None,
    estimated_cost_usd: float | None = None,
    log_path: str | None = None,
) -> None:
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE streaming_instance_registry
        SET status = %s,
            events_processed = COALESCE(%s, events_processed),
            failures = COALESCE(%s, failures),
            ended_at = CASE WHEN %s THEN now() ELSE ended_at END,
            duration_seconds = CASE
                WHEN %s THEN EXTRACT(EPOCH FROM (now() - started_at))::int
                ELSE duration_seconds
            END,
            cpu_seconds        = COALESCE(%s, cpu_seconds),
            memory_gb_seconds  = COALESCE(%s, memory_gb_seconds),
            egress_bytes       = COALESCE(%s, egress_bytes),
            api_calls          = COALESCE(%s::jsonb, api_calls),
            estimated_cost_usd = COALESCE(%s, estimated_cost_usd),
            log_path           = COALESCE(%s, log_path)
        WHERE instance_id = %s;
        """,
        (
            status,
            events_processed,
            failures,
            finalize,
            finalize,
            cpu_seconds,
            memory_gb_seconds,
            egress_bytes,
            json.dumps(api_calls) if api_calls is not None else None,
            estimated_cost_usd,
            log_path,
            instance_id,
        ),
    )
    cursor.close()


def count_other_instances_by_status(pipeline_id: str, current_instance_id: str, status: str) -> int:
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT COUNT(*)
        FROM streaming_instance_registry
        WHERE pipeline_id = %s
          AND status = %s
          AND instance_id <> %s;
        """,
        (pipeline_id, status, current_instance_id),
    )
    count = int(cursor.fetchone()[0] or 0)
    cursor.close()
    return count


def insert_event_log(
    event_id: str,
    pipeline_id: str,
    payload: dict[str, Any],
    source_message_id: str | None = None,
    status: str = "processing",
    failure_type: str | None = None,
    service_name: str | None = None,
    last_error: str | None = None,
) -> None:
    conn = get_db_connection()
    cursor = conn.cursor()
    payload_hash = hashlib.sha256(
        json.dumps(payload, sort_keys=True).encode("utf-8")
    ).hexdigest()
    cursor.execute(
        """
        INSERT INTO streaming_event_log (
            event_id, pipeline_id, source_message_id, status,
            payload_hash, payload, failure_type, service_name, last_error,
            event_time, created_at, updated_at
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now(),now())
        ON CONFLICT (event_id, pipeline_id)
        DO UPDATE SET
          status = CASE
            WHEN streaming_event_log.status = 'sent' THEN 'sent'
            WHEN streaming_event_log.status = 'validation_rejected' THEN 'validation_rejected'
            ELSE EXCLUDED.status
          END,
          source_message_id = COALESCE(EXCLUDED.source_message_id, streaming_event_log.source_message_id),
          payload_hash      = EXCLUDED.payload_hash,
          payload           = EXCLUDED.payload,
          failure_type      = COALESCE(EXCLUDED.failure_type, streaming_event_log.failure_type),
          service_name      = COALESCE(EXCLUDED.service_name, streaming_event_log.service_name),
          last_error        = COALESCE(EXCLUDED.last_error,   streaming_event_log.last_error),
          event_time        = COALESCE(EXCLUDED.event_time, streaming_event_log.event_time),
          updated_at        = now();
        """,
        (
            event_id,
            pipeline_id,
            source_message_id,
            status,
            payload_hash,
            Json(payload),
            failure_type,
            service_name,
            last_error,
            payload.get("event_time") or payload.get("timestamp") or None,
        ),
    )
    cursor.close()


def update_event_log_status(
    event_id: str,
    pipeline_id: str,
    status: str,
    sink_status_pubsub: str | None = None,
    sink_status_bq: str | None = None,
    last_error: str | None = None,
    failure_type: str | None = None,
    service_name: str | None = None,
) -> None:
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE streaming_event_log
        SET status=%s,
            sink_status_pubsub=%s,
            sink_status_bq=%s,
            last_error=%s,
            failure_type=COALESCE(%s, failure_type),
            service_name=COALESCE(%s, service_name),
            updated_at=now()
        WHERE event_id=%s
          AND pipeline_id=%s;
        """,
        (status, sink_status_pubsub, sink_status_bq, last_error,
         failure_type, service_name, event_id, pipeline_id),
    )
    cursor.close()


def fetch_contracts_for_pipeline(pipeline_id: str) -> dict[str, Any]:
    """
    Load the active data contract for this pipeline into memory.

    Joins through streaming_pipelines.data_contract_id — streaming_data_contracts
    no longer has a pipeline_id column directly.

    Returns a dict keyed by service_name →
        {"schema": <dict>, "identifier_field": <str|None>, "identifier_value": <str|None>}
    Returns an empty dict when no contract is assigned or inactive — callers
    treat this as "no validation required" and pass all events through.
    Called once at startup and cached in main().
    """
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT sdc.service_name,
               sdc.contract_schema,
               sdc.service_identifier_field,
               sdc.service_identifier_value
        FROM   streaming_pipelines AS sp
        JOIN   streaming_data_contracts AS sdc
               ON sp.data_contract_id = sdc.contract_id
        WHERE  sp.pipeline_id = %s
          AND  sdc.is_active  = TRUE;
        """,
        (pipeline_id,),
    )
    rows = cursor.fetchall()
    cursor.close()

    return {
        service_name: {
            "schema":           schema,
            "identifier_field": identifier_field,
            "identifier_value": identifier_value,
        }
        for service_name, schema, identifier_field, identifier_value in rows
    }



def validate_payload_contract(
    payload: dict[str, Any],
    contracts: list[dict[str, Any]],
) -> tuple[str | None, str | None, str | None]:
    """
    Identify the service from a payload and validate it against its contract.

    Matching: iterates contracts and checks whether
        payload[identifier_field] == identifier_value
    The first match wins.

    Returns:
        (service_name, failure_type, failure_reason)
        failure_type is None when validation passed or no contracts are configured.
        failure_type = 'CONTRACT' when the payload fails validation or is unrecognised.
    """
    if not contracts:
        return None, None, None

    for contract in contracts:
        field = contract["identifier_field"]
        expected = contract["identifier_value"]
        if str(payload.get(field, "")) == str(expected):
            service_name = contract["service_name"]
            schema = contract["schema"]
            if not schema:
                return service_name, None, None
            try:
                import jsonschema
                jsonschema.validate(instance=payload, schema=schema)
            except jsonschema.ValidationError as exc:
                return service_name, "CONTRACT", exc.message
            except jsonschema.SchemaError as exc:
                return service_name, "CONTRACT", f"Invalid contract schema: {exc.message}"
            return service_name, None, None

    return None, "CONTRACT", "No matching data contract — service could not be identified"


def fetch_pipeline_runtime_config(pipeline_id: str) -> dict[str, Any]:
    """
    Load all runtime configuration for a streaming pipeline from the metadata tables.

    Queries three tables and returns a flat dict so main() can extract every
    value it needs without knowing the DB schema.

    Source connector keys (aws_sqs_source):
        aws_region, queue_url,
        aws_access_key_secret_id, aws_secret_key_secret_id,
        batch_size, wait_time_seconds, visibility_timeout,
        sink_max_retries, sink_retry_delay_seconds,
        unconfirmed_age_seconds  (int, default 60) — minimum age before an
            unconfirmed-sent event is eligible for the resend drain

    Pipeline / runtime keys:
        runtime_mode, source_type, relay_pubsub_topic, relay_pubsub_subscription,
        runtime_control_action, dataflow_job_id, dataflow_template_gcs_path

    Schedule keys:
        function_timeout_seconds, instance_check_interval_seconds, pending_batch_size

    Sink configs are nested under cfg["sinks"] keyed by connector type:
        cfg["sinks"]["gcp_bq_sink"]     → {"project_id", "dataset_id", "table_id"}
        cfg["sinks"]["gcp_pubsub_sink"] → {"topic", "project_id"}

    Raises RuntimeError when no source connector is found.
    """
    conn = get_db_connection()
    cursor = conn.cursor()

    # Source connector — joined through streaming_pipelines.source_connector_id
    cursor.execute(
        """
        SELECT c.type, c.config, sp.runtime_mode
        FROM streaming_pipelines sp
        JOIN pipelines p ON p.pipeline_id = sp.pipeline_id
        JOIN streaming_connectors c ON sp.source_connector_id = c.connector_id
        WHERE sp.pipeline_id = %s
          AND p.pipeline_type = 'streaming'
          AND LOWER(p.state) = 'active';
        """,
        (pipeline_id,),
    )
    source_row = cursor.fetchone()
    if not source_row:
        cursor.execute(
            """
            SELECT
                sp.pipeline_id::text,
                sp.source_connector_id::text,
                p.pipeline_id::text AS parent_pipeline_id,
                p.pipeline_type,
                p.state,
                c.connector_id::text,
                c.type,
                c.status
            FROM streaming_pipelines sp
            LEFT JOIN pipelines p ON p.pipeline_id = sp.pipeline_id
            LEFT JOIN streaming_connectors c ON sp.source_connector_id = c.connector_id
            WHERE sp.pipeline_id = %s;
            """,
            (pipeline_id,),
        )
        diagnostic_row = cursor.fetchone()
        cursor.close()
        if diagnostic_row:
            (
                _sp_pipeline_id,
                sp_source_connector_id,
                parent_pipeline_id,
                parent_pipeline_type,
                parent_state,
                connector_id,
                connector_type,
                connector_status,
            ) = diagnostic_row
            raise RuntimeError(
                f"No active streaming pipeline source connector found for pipeline_id={pipeline_id}. "
                "Metadata diagnostic: "
                f"streaming_pipelines.source_connector_id={sp_source_connector_id}, "
                f"pipelines.pipeline_id={parent_pipeline_id}, "
                f"pipelines.pipeline_type={parent_pipeline_type}, "
                f"pipelines.state={parent_state}, "
                f"streaming_connectors.connector_id={connector_id}, "
                f"streaming_connectors.type={connector_type}, "
                f"streaming_connectors.status={connector_status}."
            )
        raise RuntimeError(
            f"No active streaming pipeline source connector found for pipeline_id={pipeline_id}. "
            "No streaming_pipelines row exists for this pipeline_id."
        )
    source_type, source_config, runtime_mode = source_row

    # Sink connectors
    cursor.execute(
        """
        SELECT c.type, c.config, COALESCE(sps.transformations, '{}'::jsonb)
        FROM streaming_pipeline_sinks sps
        JOIN streaming_connectors c ON sps.connector_id = c.connector_id
        WHERE sps.pipeline_id = %s AND sps.enabled = TRUE
        ORDER BY sps.order_index;
        """,
        (pipeline_id,),
    )
    sink_rows = cursor.fetchall()

    # Schedule / timing
    cursor.execute(
        """
        SELECT function_timeout_seconds, instance_check_interval_seconds, pending_batch_size,
               phase_a_seconds, phase_c_seconds
        FROM streaming_pipeline_schedule
        WHERE pipeline_id = %s;
        """,
        (pipeline_id,),
    )
    schedule_row = cursor.fetchone()

    # Pipeline policy — event_id_path (TEXT[] composite event key), event_time_path
    cursor.execute(

        """
        SELECT event_id_path, event_time_path, dedupe_window_seconds
        FROM streaming_pipeline_policy
        WHERE pipeline_id = %s;
        """,
        (pipeline_id,),
    )
    policy_row = cursor.fetchone()

    cursor.execute(
        """
        SELECT pubsub_topic, pubsub_subscription,
               dataflow_job_id, dataflow_template_gcs_path, dataflow_control_action
        FROM streaming_pipeline_runtime
        WHERE pipeline_id = %s;
        """,
        (pipeline_id,),
    )
    runtime_row = cursor.fetchone()
    cursor.close()

    cfg: dict[str, Any] = dict(source_config or {})
    cfg["source_type"] = source_type
    cfg["runtime_mode"] = runtime_mode or "cloud_function"

    cfg["sinks"] = {}
    for sink_type, sink_cfg, transformations in sink_rows:
        sink_cfg = sink_cfg or {}
        transformations = transformations or sink_cfg.get("transformations") or {}
        merged_sink_cfg = {
            **sink_cfg,
            **transformations,
        }
        cfg["sinks"][sink_type] = {
            **merged_sink_cfg,
            "transformations": transformations,
            "apply_flattening": _as_bool(merged_sink_cfg.get("apply_flattening"), False),
        }

    if schedule_row:
        cfg["function_timeout_seconds"]        = schedule_row[0]
        cfg["instance_check_interval_seconds"] = schedule_row[1]
        cfg["pending_batch_size"]              = schedule_row[2]
        cfg["phase_a_seconds"]                 = schedule_row[3]
        cfg["phase_c_seconds"]                 = schedule_row[4]
    else:
        cfg.setdefault("function_timeout_seconds", 1800)
        cfg.setdefault("instance_check_interval_seconds", 5)
        cfg.setdefault("pending_batch_size", 100)
        cfg.setdefault("phase_a_seconds", 120)
        cfg.setdefault("phase_c_seconds", 60)

    if policy_row:
        cfg["event_id_path"]   = policy_row[0] or []   # TEXT[] → Python list or empty list
        cfg["event_time_path"] = policy_row[1]
        cfg["dedupe_window_seconds"] = policy_row[2]

    if runtime_row:
        # Backward-compatible config keys for the streaming function; the DB
        # canonical fields are pubsub_topic/pubsub_subscription.
        cfg["relay_pubsub_topic"] = runtime_row[0] or ""
        cfg["relay_pubsub_subscription"] = runtime_row[1] or ""
        cfg["dataflow_job_id"] = runtime_row[2] or ""
        cfg["dataflow_template_gcs_path"] = runtime_row[3] or ""
        cfg["runtime_control_action"] = runtime_row[4] or ""

    return cfg


def is_pipeline_runtime_stopped(pipeline_id: str) -> bool:
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT dataflow_control_action
        FROM streaming_pipeline_runtime
        WHERE pipeline_id = %s;
        """,
        (pipeline_id,),
    )
    row = cursor.fetchone()
    cursor.close()
    action = str(row[0] if row else "").strip().lower()
    return action in {"stop", "stopped"}


def configure_sinks(sink_configs: dict[str, dict]) -> None:
    """
    Override module-level sink globals using config loaded from streaming_pipeline_sinks.

    Called once at CF startup after fetch_pipeline_runtime_config() returns.
    This lets is_pubsub_configured() / is_bq_configured() and the insert/publish
    helpers use values from the DB rather than deployment-time env vars.
    """
    global BQ_PROJECT, BQ_DATASET, BQ_TABLE, BQ_RAW_TABLE, PUBSUB_PROJECT, PUBSUB_TOPIC 
    global _bq_client, _pubsub_publisher, BQ_APPLY_FLATTENING


    bq = sink_configs.get("gcp_bq_sink", {}) or {}
    pubsub = sink_configs.get("gcp_pubsub_sink", {}) or {}

    # Always rebuild sink globals from metadata so warm instances do not keep
    # stale env-derived values after sinks are disabled or retargeted.
    BQ_PROJECT = (bq.get("project_id") or "").strip()
    BQ_DATASET = (bq.get("dataset_id") or "").strip()
    BQ_TABLE = (bq.get("table_id") or "").strip()
    BQ_APPLY_FLATTENING = _as_bool(bq.get("apply_flattening"), False)
    BQ_RAW_TABLE = (bq.get("raw_table_id") or BQ_TABLE).strip()

    PUBSUB_PROJECT = (pubsub.get("project_id") or "").strip()
    PUBSUB_TOPIC = (pubsub.get("topic") or "").strip()

    logger.info(
        "Configured streaming sinks: bq_project=%r bq_dataset=%r bq_table=%r "
        "bq_raw_table=%r apply_flattening=%s pubsub_project=%r pubsub_topic=%r",
        BQ_PROJECT,
        BQ_DATASET,
        BQ_TABLE,
        BQ_RAW_TABLE,
        BQ_APPLY_FLATTENING,
        PUBSUB_PROJECT,
        PUBSUB_TOPIC,
    )

    # Recreate clients lazily on demand after sink target changes.
    _bq_client = None
    _pubsub_publisher = None
    _raw_bq_payload_passthrough_cache.clear()

def insert_events_to_bq(events: list[dict[str, Any]]) -> int:
    """Insert events into BigQuery. Returns total bytes written (estimated from payload size)."""
    if not events or not is_bq_configured():
        return 0

    if BQ_APPLY_FLATTENING:
        return _insert_flattened_to_bq(events)
    else:
        return _insert_raw_to_bq(events)


def _insert_flattened_to_bq(events: list[dict[str, Any]]) -> int:
    """Insert events as contract columns plus operational fields."""
    table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
    now = datetime.now(timezone.utc).isoformat()
    contract_field_names = BQ_CONTRACT_FIELD_NAMES
    rows = []

    for event in events:
        payload = event.get("payload") or {}
        row = {
            field_name: payload.get(field_name)
            for field_name in contract_field_names
            if payload.get(field_name) is not None
        } if contract_field_names else dict(payload)
        row["inserted_at"] = now
        row["inserted_by"] = "cloud_function"
        rows.append({k: v for k, v in row.items() if v is not None})

    logger.info("_insert_flattened_to_bq: table_ref=%r row_count=%d", table_ref, len(rows))
    logger.info("_insert_flattened_to_bq: sample_row=%s", json.dumps(rows[0] if rows else {}))

    errors = get_bq_client().insert_rows_json(table_ref, rows)
    if errors:
        raise RuntimeError(str(errors))

    logger.info("BQ flattened insert confirmed: table_ref=%s row_count=%d", table_ref, len(rows))
    return sum(len(json.dumps(r).encode("utf-8")) for r in rows)


def _insert_raw_to_bq(events: list[dict[str, Any]]) -> int:
    
    """Insert events as raw JSON blob into user_events table."""
    # _insert_raw_to_bq()
    _ensure_raw_bq_table(BQ_CONTRACT_FIELDS)
    table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_RAW_TABLE}"
    passthrough_fields = _raw_bq_payload_passthrough_fields(table_ref)
    now = datetime.now(timezone.utc).isoformat()

    rows = []
    for event in events:
        payload = event.get("payload") or {}
        row = {
            "event_id":    event["event_id"],
            "inserted_at": now,
            "inserted_by": "cloud_function",
            "payload":     json.dumps(payload, default=str),
            "event_time_path": event.get("event_time") or payload.get("timestamp"),
        }
        for field_name in passthrough_fields:
            if field_name in payload and payload[field_name] is not None:
                row[field_name] = payload[field_name]
        rows.append(row)

    logger.info("_insert_raw_to_bq: table_ref=%r row_count=%d", table_ref, len(rows))

    errors = get_bq_client().insert_rows_json(table_ref, rows)
    if errors:
        try:
            table = get_bq_client().get_table(table_ref)
            payload_field = next(
                (field for field in table.schema if field.name.lower() == "payload"),
                None,
            )
            logger.error(
                "BQ raw insert failed for %s; payload field schema=%s; errors=%s",
                table_ref,
                payload_field,
                errors,
            )
        except Exception as schema_exc:
            logger.warning(
                "Could not inspect BQ schema after raw insert failure for %s: %s",
                table_ref,
                schema_exc,
            )
        raise RuntimeError(str(errors))

    logger.info(
        "BQ raw insert confirmed: table_ref=%s row_count=%d",
        table_ref,
        len(rows),
    )
    return sum(len(json.dumps(r).encode("utf-8")) for r in rows)



def filter_already_sent_event_ids(pipeline_id: str, event_ids: list[str],dedupe_window_seconds: int = 3600,) -> set[str]:
    """
    Return the subset of event IDs that already have status='sent' in event_log.

    Used as a crash-recovery guard: if a previous CF run wrote to the sinks
    successfully but crashed before deleting the SQS message, the same message
    will be redelivered. Filtering on event_id prevents double delivery.
    """
    if not event_ids:
        return set()
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT event_id
        FROM streaming_event_log
        WHERE pipeline_id = %s
        AND event_id = ANY(%s)
      AND (
          status IN ('sent', 'validation_rejected')  -- ← add validation_rejected here
          OR (
              status IN ('failed', 'processing')
              AND updated_at > NOW() - make_interval(secs => %s)
          )
      )
        """,
        (pipeline_id, event_ids,dedupe_window_seconds),
    )
    rows = cursor.fetchall()
    cursor.close()
    return {row[0] for row in rows}

#added this function for dedupe check (updates the duplicate events's timestamp)
def touch_seen_duplicate_events(
    pipeline_id: str,
    event_ids: list[str],
) -> int:
    """
    Stamp updated_at = now() on events we just detected as duplicates.

    Called after filter_already_sent_dedupe_ids returns a non-empty set.
    Refreshes the dedupe window clock so repeat SQS redeliveries of the
    same message stay blocked — without changing status, sink_status,
    or any other field on the row.

    Returns the number of rows stamped.
    """
    if not event_ids:
        return 0
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE streaming_event_log
        SET    updated_at = now()
        WHERE  pipeline_id = %s
          AND  event_id   = ANY(%s);
        """,
        (pipeline_id, event_ids),
    )
    touched = cursor.rowcount
    cursor.close()
    logger.info(
        "touch_seen_duplicate_events: refreshed updated_at on %d row(s) "
        "for pipeline_id=%r",
        touched, pipeline_id,
    )
    return touched

def fetch_unconfirmed_sent_events(
    pipeline_id: str,
    limit: int = 100,
    age_threshold_seconds: int = 60,
) -> list[dict[str, Any]]:
    """
    Return events where status='sent' but no sink delivery was confirmed.

    The fingerprint is sink_status_pubsub IS NULL AND sink_status_bq IS NULL:
    - After the app-layer flip intent commit, both columns are NULL.
    - After confirmed delivery at least one column is non-null ('sent').
    - This condition is therefore unambiguous regardless of which sinks are
      configured for the pipeline.

    age_threshold_seconds prevents racing with a live CF that is currently
    writing sink_status values — only events older than the threshold are
    returned.  Default 60 s is safely above the max _send_with_retry duration.
    """
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT event_id, source_message_id, payload
        FROM streaming_event_log
        WHERE pipeline_id = %s
          AND status = 'sent'
          AND sink_status_pubsub IS NULL
          AND sink_status_bq IS NULL
          AND updated_at < NOW() - make_interval(secs => %s)
        ORDER BY created_at ASC
        LIMIT %s;
        """,
        (pipeline_id, age_threshold_seconds, limit),
    )
    rows = cursor.fetchall()
    cursor.close()
    return [
        {
            "event_id": event_id,
            "source_message_id": source_message_id,
            "payload": payload or {},
        }
        for event_id, source_message_id, payload in rows
    ]


def fetch_pending_events(pipeline_id: str, limit: int = 100) -> list[dict[str, Any]]:
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT event_id, source_message_id, payload
        FROM streaming_event_log
        WHERE pipeline_id = %s
          AND status = 'pending'
        ORDER BY created_at ASC
        LIMIT %s;
        """,
        (pipeline_id, limit),
    )
    rows = cursor.fetchall()
    cursor.close()
    events: list[dict[str, Any]] = []
    for event_id, source_message_id, payload in rows:
        events.append(
            {
                "event_id": event_id,
                "source_message_id": source_message_id,
                "payload": payload or {},
            }
        )
    return events


def mark_pending_events_sent(pipeline_id: str, event_ids: list[str]) -> None:
    if not event_ids:
        return
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE streaming_event_log
        SET status = 'sent',
            updated_at = now()
        WHERE pipeline_id = %s
          AND event_id = ANY(%s);
        """,
        (pipeline_id, event_ids),
    )
    cursor.close()

def publish_events_to_pubsub(
    events: list[dict[str, Any]],
    *,
    project_id: str | None = None,
    topic: str | None = None,
    include_relay_metadata: bool = False,
) -> int:
    """Publish events to Pub/Sub. Returns total payload bytes published."""
    effective_project = (project_id or PUBSUB_PROJECT).strip()
    effective_topic = (topic or PUBSUB_TOPIC).strip()
    if not events or not effective_project or not effective_topic:
        return 0
    publisher = get_pubsub_publisher()
    topic_path = normalize_topic_path(effective_topic, effective_project)
    futures = []
    total_bytes = 0
    for event in events:
        message = event if include_relay_metadata else event["payload"]
        data = json.dumps(message).encode("utf-8")
        total_bytes += len(data)
        futures.append(
            publisher.publish(
                topic_path,
                data=data,
                event_id=event["event_id"],
                pipeline_id=str(event.get("pipeline_id", "")),
            )
        )
    for future in futures:
        future.result(timeout=30)
    return total_bytes


def log_dq_run(
    pipeline_id: str,
    instance_id: str,
    mapping_id: str,
    service_name: str,
    rows_checked: int,
    rows_failed: int,
    pass_rate_pct: float,
    status: str,
    execution_ms: int,
    rule_results: list[dict[str, Any]],
) -> str:
    """
    Write one per-rule DQ record to dq_run_log.

    One row per (rule_mapping × service_name) per CF instance.
    status: 'passed' | 'warning' | 'failed'
    rule_results: failure sample — {failure_sample: [event_id, ...]}

    Returns the new dq_run_id.
    """
    dq_run_id = str(uuid.uuid4())
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO dq_run_log (
            dq_run_id, pipeline_id, run_id, rule_id, service_name,
            rows_checked, rows_failed, pass_rate_pct,
            status, execution_ms, rule_results, executed_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb, now());
        """,
        (
            dq_run_id,
            pipeline_id,
            instance_id,
            mapping_id,
            service_name,
            rows_checked,
            rows_failed,
            pass_rate_pct,
            status,
            execution_ms,
            json.dumps(rule_results),
        ),
    )
    cursor.close()
    return dq_run_id

def insert_rejected_event_log(
    event_id: str,
    pipeline_id: str,
    source_message_id: str,
    payload: dict,
    rejection_reason: str,
) -> None:
    """Write a validation-rejected event to streaming_event_log."""
    insert_event_log(
        event_id=event_id,
        pipeline_id=pipeline_id,
        source_message_id=source_message_id,
        payload=payload,
        status="validation_rejected",
    )
    update_event_log_status(
        event_id=event_id,
        pipeline_id=pipeline_id,
        status="validation_rejected",
        last_error=rejection_reason,
    )


def recover_timed_out_instances(pipeline_id: str, function_timeout_seconds: int) -> int:
    """
    Mark any 'running' instances that started more than function_timeout_seconds ago
    as 'shutdown'.  These are instances GCP killed at the CF timeout boundary that
    never had a chance to update their own registry row.

    Clearing them unblocks the Phase A wait loop in newly-starting instances that
    would otherwise wait indefinitely for a predecessor that is already gone.

    Returns the number of instances recovered.
    """
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE streaming_instance_registry
        SET status           = 'shutdown',
            ended_at         = COALESCE(ended_at, now()),
            duration_seconds = COALESCE(
                duration_seconds,
                EXTRACT(EPOCH FROM (now() - started_at))::int
            )
        WHERE pipeline_id = %s
          AND status      = 'running'
          AND started_at  < NOW() - make_interval(secs => %s)
        RETURNING instance_id;
        """,
        (pipeline_id, function_timeout_seconds),
    )
    recovered = cursor.fetchall()
    cursor.close()
    if recovered:
        logger.warning(
            "Recovered %d timed-out running instance(s) for pipeline %s: %s",
            len(recovered), pipeline_id, [r[0] for r in recovered],
        )
    return len(recovered)


def bulk_insert_event_log(
    events: list[dict[str, Any]],
    pipeline_id: str,
    status: str,
) -> None:
    """
    Insert multiple events into streaming_event_log in a single round-trip.

    Each event dict must have 'event_id' and 'payload'.
    Optional per-event fields: source_message_id, failure_type, service_name,
    last_error, event_time.

    Applies the same ON CONFLICT upsert logic as insert_event_log — status='sent'
    rows are never downgraded.
    """
    if not events:
        return
    conn = get_db_connection()
    cursor = conn.cursor()

    rows = []
    for event in events:
        payload = event.get("payload") or {}
        payload_hash = hashlib.sha256(
            json.dumps(payload, sort_keys=True).encode("utf-8")
        ).hexdigest()
        rows.append((
            event["event_id"],
            pipeline_id,
            event.get("source_message_id"),
            status,
            payload_hash,
            Json(payload),
            event.get("failure_type"),
            event.get("service_name"),
            event.get("last_error"),
            event.get("event_time") or payload.get("event_time") or payload.get("timestamp") or None,
        ))

    execute_values(
        cursor,
        """
        INSERT INTO streaming_event_log (
            event_id, pipeline_id, source_message_id, status,
            payload_hash, payload, failure_type, service_name, last_error,
            event_time, created_at, updated_at
        ) VALUES %s
        ON CONFLICT (event_id, pipeline_id)
        DO UPDATE SET
          status            = CASE
            WHEN streaming_event_log.status = 'sent' THEN 'sent'
            WHEN streaming_event_log.status = 'validation_rejected' THEN 'validation_rejected'
            ELSE EXCLUDED.status
          END,
          source_message_id = COALESCE(EXCLUDED.source_message_id, streaming_event_log.source_message_id),
          payload_hash      = EXCLUDED.payload_hash,
          payload           = EXCLUDED.payload,
          failure_type      = COALESCE(EXCLUDED.failure_type,  streaming_event_log.failure_type),
          service_name      = COALESCE(EXCLUDED.service_name,  streaming_event_log.service_name),
          last_error        = COALESCE(EXCLUDED.last_error,    streaming_event_log.last_error),
          event_time        = COALESCE(EXCLUDED.event_time, streaming_event_log.event_time),
          updated_at        = now()
        """,
        rows,
        template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now(),now())",
    )
    cursor.close()


def bulk_update_event_log_status(
    event_ids: list[str],
    pipeline_id: str,
    status: str,
    sink_status_pubsub: str | None = None,
    sink_status_bq: str | None = None,
    last_error: str | None = None,
    failure_type: str | None = None,
) -> None:
    """Update status (and optionally sink confirmation columns) for a batch of events
    in a single UPDATE … WHERE event_id = ANY(%s) round-trip."""
    if not event_ids:
        return
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        UPDATE streaming_event_log
        SET status             = %s,
            sink_status_pubsub = %s,
            sink_status_bq     = %s,
            last_error         = COALESCE(%s, last_error),
            failure_type       = COALESCE(%s, failure_type),
            updated_at         = now()
        WHERE pipeline_id = %s
          AND event_id    = ANY(%s);
        """,
        (status, sink_status_pubsub, sink_status_bq, last_error,
         failure_type, pipeline_id, event_ids),
    )
    cursor.close()
