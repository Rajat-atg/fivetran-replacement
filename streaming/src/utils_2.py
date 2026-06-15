import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import psycopg2
from google.cloud import bigquery
from google.cloud import pubsub_v1
from google.cloud import secretmanager
from psycopg2.extras import Json, execute_values

logger = logging.getLogger(__name__)

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "").strip()
PG_HOST = os.environ.get("PG_HOST", "").strip()
PG_DB = os.environ.get("PG_DB", "").strip()
PG_USER = os.environ.get("PG_USER", "").strip()
PG_PASSWORD = os.environ.get("PG_PASSWORD", "").strip()
PG_PASSWORD_SECRET_ID = os.environ.get("PG_PASSWORD_SECRET_ID", "").strip()

BQ_PROJECT = os.environ.get("BQ_PROJECT", "").strip() or GCP_PROJECT_ID
BQ_DATASET = os.environ.get("BQ_DATASET", "").strip()
BQ_TABLE = os.environ.get("BQ_TABLE", "").strip()
PUBSUB_PROJECT = os.environ.get("PUBSUB_PROJECT", "").strip() or GCP_PROJECT_ID
PUBSUB_TOPIC = os.environ.get("PUBSUB_TOPIC", "").strip()
BQ_APPLY_FLATTENING = False  # overridden at runtime by configure_sinks()
BQ_RAW_TABLE = os.environ.get("BQ_RAW_TABLE", "").strip() # raw table for loading unflattened data

_db_connection = None
_bq_client = None
_secret_client = None
_pubsub_publisher = None


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_secret(secret_id: str, project_id: str | None = None) -> str:
    if not secret_id:
        raise ValueError("secret_id is required")
    project = (project_id or GCP_PROJECT_ID).strip()
    if not project:
        raise RuntimeError("GCP project id is required for Secret Manager access")
    global _secret_client
    if _secret_client is None:
        _secret_client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project}/secrets/{secret_id}/versions/latest"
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
        port=5432,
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
        _bq_client = bigquery.Client(project=BQ_PROJECT or GCP_PROJECT_ID or None)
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

    return bq_fields


def sync_bq_sink_table(pipeline_id: str) -> None:
    """
    Called once at startup. Guarantees the BQ sink table exists and
    its columns match the active contract for this pipeline_id.

    Table missing → create it.
    Table exists  → add any columns present in the contract but missing in BQ.
    """

    # AFTER
    logger.info(
    "sync_bq_sink_table called: BQ_PROJECT=%r BQ_DATASET=%r BQ_TABLE=%r",BQ_PROJECT, BQ_DATASET, BQ_TABLE,)
    if not is_bq_configured():
        logger.warning(
        "sync_bq_sink_table: skipping — BQ not fully configured. "
        "BQ_PROJECT=%r BQ_DATASET=%r BQ_TABLE=%r",
        BQ_PROJECT, BQ_DATASET, BQ_TABLE,
        )
        return
    
    if not BQ_APPLY_FLATTENING:
        # Raw mode — just ensure the 3-column table exists
        _ensure_raw_bq_table()
        return

    table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
    logger.info("sync_bq_sink_table: using table_ref=%r", table_ref)

    table_ref       = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
    bq_client       = get_bq_client()
    contract_schema = _build_bq_schema_from_contract(pipeline_id)

    if not contract_schema:
        logger.warning(
            "sync_bq_sink_table: no schema built for pipeline_id='%s' — skipping.",
            pipeline_id,
        )
        return

    try:
        live_table = bq_client.get_table(table_ref)

        # Table exists --> diff column names
        live_field_names     = {field.name for field in live_table.schema}
        contract_field_names = {field.name for field in contract_schema}
        fields_to_add        = contract_field_names - live_field_names

        if not fields_to_add:
            logger.info("BQ schema sync: table '%s' is up to date.", table_ref)
            return

        new_columns       = [f for f in contract_schema if f.name in fields_to_add]
        live_table.schema = list(live_table.schema) + new_columns
        bq_client.update_table(live_table, ["schema"])

        logger.info(
            "BQ schema sync: added %d new column(s) to '%s': %s",
            len(new_columns), table_ref, [f.name for f in new_columns],
        )

    except Exception as exc:
        from google.api_core.exceptions import NotFound
        if not isinstance(exc, NotFound):
            raise RuntimeError(
                f"BQ sink table check failed for '{table_ref}': {exc}"
            ) from exc

        # Table does not exist -->ok create it
        bq_client.create_table(bigquery.Table(table_ref, schema=contract_schema))
        logger.info(
            "BQ sink table '%s' created with %d column(s): %s",
            table_ref, len(contract_schema), [f.name for f in contract_schema],
        )
def _ensure_raw_bq_table() -> None:
    """Ensure raw (non-flattened) BQ table exists with event_id, inserted_at, payload."""
    raw_table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.user_events"
    bq_client = get_bq_client()
    
    raw_schema = [
        bigquery.SchemaField("event_id",    "STRING",    mode="REQUIRED"),
        bigquery.SchemaField("inserted_at", "TIMESTAMP", mode="REQUIRED"),
        bigquery.SchemaField("payload",     "JSON",      mode="NULLABLE"),
    ]
    
    try:
        bq_client.get_table(raw_table_ref)
        logger.info("Raw BQ table '%s' already exists.", raw_table_ref)
    except Exception as exc:
        from google.api_core.exceptions import NotFound
        if not isinstance(exc, NotFound):
            raise RuntimeError(f"Raw BQ table check failed: {exc}") from exc
        bq_client.create_table(bigquery.Table(raw_table_ref, schema=raw_schema))
        logger.info("Raw BQ table '%s' created.", raw_table_ref)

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
    dedupe_id: str | None = None,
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
            event_id, dedupe_id, pipeline_id, source_message_id, status,
            payload_hash, payload, failure_type, service_name, last_error,
            created_at, updated_at
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,now(),now())
        ON CONFLICT (event_id, pipeline_id)
        DO UPDATE SET
          status = CASE
            WHEN streaming_event_log.status = 'sent' THEN 'sent'
            ELSE EXCLUDED.status
          END,
          source_message_id = COALESCE(EXCLUDED.source_message_id, streaming_event_log.source_message_id),
          payload_hash      = EXCLUDED.payload_hash,
          payload           = EXCLUDED.payload,
          failure_type      = COALESCE(EXCLUDED.failure_type, streaming_event_log.failure_type),
          service_name      = COALESCE(EXCLUDED.service_name, streaming_event_log.service_name),
          last_error        = COALESCE(EXCLUDED.last_error,   streaming_event_log.last_error),
          updated_at        = now();
        """,
        (event_id, dedupe_id, pipeline_id, source_message_id, status,
         payload_hash, Json(payload), failure_type, service_name, last_error),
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
        JOIN streaming_connectors c ON sp.source_connector_id = c.connector_id
        WHERE sp.pipeline_id = %s;
        """,
        (pipeline_id,),
    )
    source_row = cursor.fetchone()
    if not source_row:
        cursor.close()
        raise RuntimeError(
            f"No source connector found for pipeline_id={pipeline_id}. "
            "Ensure streaming_pipelines.source_connector_id is set."
        )
    source_type, source_config, runtime_mode = source_row

    # Sink connectors
    cursor.execute(
    """
    SELECT c.type, c.config, sps.apply_flattening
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

    # Pipeline policy — dedupe_id_path (TEXT[] composite key), event_id_path, event_time_path
    cursor.execute(
        """
        SELECT event_id_path, dedupe_id_path, event_time_path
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

    cfg["sinks"] = {
    sink_type: {
        **(sink_cfg or {}),
        "apply_flattening": apply_flattening,
    }
    for sink_type, sink_cfg, apply_flattening in sink_rows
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
        cfg["event_id_path"]   = policy_row[0]
        cfg["dedupe_id_path"]  = policy_row[1] or []   # TEXT[] → Python list or empty list
        cfg["event_time_path"] = policy_row[2]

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
    BQ_PROJECT = (bq.get("project_id") or GCP_PROJECT_ID).strip()
    BQ_DATASET = (bq.get("dataset_id") or "").strip()
    BQ_TABLE = (bq.get("table_id") or "").strip()
    BQ_APPLY_FLATTENING = bool(bq.get("apply_flattening", False))  
    #  configure_sinks() after BQ_TABLE =
    BQ_RAW_TABLE = (bq.get("raw_table_id") or "user_events").strip()


    PUBSUB_PROJECT = (pubsub.get("project_id") or GCP_PROJECT_ID).strip()
    PUBSUB_TOPIC = (pubsub.get("topic") or "").strip()

    # Recreate clients lazily on demand after sink target changes.
    _bq_client = None
    _pubsub_publisher = None

def insert_events_to_bq(events: list[dict[str, Any]]) -> int:
    """Insert events into BigQuery. Returns total bytes written (estimated from payload size)."""
    if not events or not is_bq_configured():
        return 0

    if BQ_APPLY_FLATTENING:
        return _insert_flattened_to_bq(events)
    else:
        return _insert_raw_to_bq(events)


def _insert_flattened_to_bq(events: list[dict[str, Any]]) -> int:
    """Insert events as individual columns into test_payload table."""
    table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}"
    rows = []

    for event in events:
        payload = event.get("payload") or {}
        row = {
            "event_id":       event["event_id"],
            "event_type":     payload.get("event_type"),
            "service_name":   payload.get("service_name"),
            "source_service": payload.get("source_service"),
            "timestamp":      payload.get("timestamp"),
            "order_id":       payload.get("order_id"),
            "customer_id":    payload.get("customer_id"),
            "status":         payload.get("status"),
            "amount":         payload.get("amount"),
            "currency":       payload.get("currency"),
            "created_at":     payload.get("created_at"),
            "updated_at":     payload.get("updated_at"),
        }
        rows.append({k: v for k, v in row.items() if v is not None})

    logger.info("_insert_flattened_to_bq: table_ref=%r row_count=%d", table_ref, len(rows))
    logger.info("_insert_flattened_to_bq: sample_row=%s", json.dumps(rows[0] if rows else {}))

    errors = get_bq_client().insert_rows_json(table_ref, rows)
    if errors:
        raise RuntimeError(str(errors))

    return sum(len(json.dumps(r).encode("utf-8")) for r in rows)


def _insert_raw_to_bq(events: list[dict[str, Any]]) -> int:
    
    """Insert events as raw JSON blob into user_events table."""
    # _insert_raw_to_bq()
    table_ref = f"{BQ_PROJECT}.{BQ_DATASET}.{BQ_RAW_TABLE}"
    now = datetime.now(timezone.utc).isoformat()

    rows = [
        {
            "event_id":    event["event_id"],
            "inserted_at": now,
            "payload":     json.dumps(event.get("payload") or {}),
        }
        for event in events
    ]

    logger.info("_insert_raw_to_bq: table_ref=%r row_count=%d", table_ref, len(rows))

    errors = get_bq_client().insert_rows_json(table_ref, rows)
    if errors:
        raise RuntimeError(str(errors))

    return sum(len(json.dumps(r).encode("utf-8")) for r in rows)


def filter_already_sent_dedupe_ids(pipeline_id: str, dedupe_ids: list[str]) -> set[str]:
    """
    Return the subset of dedupe_ids that already have status='sent' in event_log.

    Used as a crash-recovery guard: if a previous CF run wrote to the sinks
    successfully but crashed before deleting the SQS message, the same message
    will be redelivered.  Filtering on dedupe_id prevents double delivery.
    """
    if not dedupe_ids:
        return set()
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        SELECT dedupe_id
        FROM streaming_event_log
        WHERE pipeline_id = %s
          AND dedupe_id = ANY(%s)
          AND status = 'sent';
        """,
        (pipeline_id, dedupe_ids),
    )
    rows = cursor.fetchall()
    cursor.close()
    return {row[0] for row in rows}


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
        data = json.dumps(event["payload"]).encode("utf-8")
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
    mapping_id: str,
    instance_id: str,        # CF instance_id — stored as streaming_run_id
    pipeline_id: str,        # streaming_pipeline_id (denormalised scope column)
    rows_checked: int,
    rows_failed: int,
    pass_rate_pct: float,
    status: str,             # 'SUCCESS' | 'FAILURE' | 'ERROR'
    execution_ms: int,
    status_message: str | None = None,
) -> str:
    """
    Write one DQ rule execution record to dq_run_log.
 
    One row per (rule_mapping × CF instance) for streaming pipelines.
 
    Matches the v3 dq_run_log schema:
      - dq_rule_mapping_id    → mapping_id
      - streaming_pipeline_id → pipeline_id
      - streaming_run_id      → instance_id (CF instance_id)
      - status                → 'SUCCESS' | 'FAILURE' | 'ERROR'
 
    Returns the new dq_run_id.
    """
    dq_run_id = str(uuid.uuid4())
    conn = get_db_connection()
    cursor = conn.cursor()
    cursor.execute(
        """
        INSERT INTO dq_run_log (
            dq_run_id, dq_rule_mapping_id,
            streaming_pipeline_id, streaming_run_id,
            rows_checked, rows_failed, pass_rate_pct,
            status, status_message, execution_ms,
            executed_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now());
        """,
        (
            dq_run_id,
            mapping_id,
            pipeline_id,
            instance_id,
            rows_checked,
            rows_failed,
            pass_rate_pct,
            status,
            status_message,
            execution_ms,
        ),
    )
    cursor.close()
    return dq_run_id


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
    logger.info("fetch_contracts_for_pipeline: pipeline_id=%r raw_rows=%r", pipeline_id, rows)
    logger.info("fetch_contracts_for_pipeline: DB host=%r db=%r user=%r", os.environ.get("PG_HOST"), os.environ.get("PG_DB"), os.environ.get("PG_USER"))

    return {
        service_name: {
            "schema":           schema,
            "identifier_field": identifier_field,
            "identifier_value": identifier_value,
        }
        for service_name, schema, identifier_field, identifier_value in rows
    }

def insert_rejected_event_log(
    event_id: str,
    pipeline_id: str,
    source_message_id: str,
    payload: dict,
    dedupe_id: str,
    rejection_reason: str,
) -> None:
    """Write a validation-rejected event to streaming_event_log."""
    insert_event_log(
        event_id=event_id,
        pipeline_id=pipeline_id,
        source_message_id=source_message_id,
        payload=payload,
        dedupe_id=dedupe_id,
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
    Optional per-event fields: dedupe_id, source_message_id, failure_type,
    service_name, last_error.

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
            event.get("dedupe_id"),
            pipeline_id,
            event.get("source_message_id"),
            status,
            payload_hash,
            Json(payload),
            event.get("failure_type"),
            event.get("service_name"),
            event.get("last_error"),
        ))

    execute_values(
        cursor,
        """
        INSERT INTO streaming_event_log (
            event_id, dedupe_id, pipeline_id, source_message_id, status,
            payload_hash, payload, failure_type, service_name, last_error,
            created_at, updated_at
        ) VALUES %s
        ON CONFLICT (event_id, pipeline_id)
        DO UPDATE SET
          status            = CASE
            WHEN streaming_event_log.status = 'sent' THEN 'sent'
            ELSE EXCLUDED.status
          END,
          source_message_id = COALESCE(EXCLUDED.source_message_id, streaming_event_log.source_message_id),
          payload_hash      = EXCLUDED.payload_hash,
          payload           = EXCLUDED.payload,
          failure_type      = COALESCE(EXCLUDED.failure_type,  streaming_event_log.failure_type),
          service_name      = COALESCE(EXCLUDED.service_name,  streaming_event_log.service_name),
          last_error        = COALESCE(EXCLUDED.last_error,    streaming_event_log.last_error),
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
            last_error         = %s,
            failure_type       = COALESCE(%s, failure_type),
            updated_at         = now()
        WHERE pipeline_id = %s
          AND event_id    = ANY(%s);
        """,
        (status, sink_status_pubsub, sink_status_bq, last_error,
         failure_type, pipeline_id, event_ids),
    )
    cursor.close()
