import hashlib
import contextvars
import json
import logging
import os
import time
import uuid
from importlib import import_module
from collections import defaultdict
from typing import TYPE_CHECKING, Any, Optional, Tuple
# Installed in the runtime image from streaming/src/requirements.txt; some local
# Pylance environments cannot resolve the package source even when available.
import jsonschema  # type: ignore[reportMissingModuleSource]
from dotenv import load_dotenv
load_dotenv()
import boto3
import requests

from utils import (
    bulk_insert_event_log,
    bulk_update_event_log_status,
    configure_sinks,
    count_other_instances_by_status,
    fetch_contracts_for_pipeline,
    fetch_pending_events,
    fetch_pipeline_runtime_config,
    fetch_unconfirmed_sent_events,
    filter_already_sent_event_ids,
    get_db_connection,
    get_platform_config_value,
    get_secret,
    insert_event_log,
    insert_events_to_bq,
    insert_instance_registry,
    is_bq_configured,
    is_pipeline_runtime_stopped,
    is_pubsub_configured,
    mark_pending_events_sent,
    publish_events_to_pubsub,
    recover_timed_out_instances,
    sync_bq_sink_table,
    test_bq_connection,
    test_pubsub_connection,
    update_instance_registry_status,
    touch_seen_duplicate_events,   # add this line

)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

_PIPELINE_LOG_CONTEXT: contextvars.ContextVar[str] = contextvars.ContextVar(
    "pipeline_id",
    default="",
)
_DEFAULT_LOG_RECORD_FACTORY = logging.getLogRecordFactory()


def _pipeline_log_record_factory(*args, **kwargs):
    record = _DEFAULT_LOG_RECORD_FACTORY(*args, **kwargs)
    pipeline_id = _PIPELINE_LOG_CONTEXT.get("")
    if pipeline_id:
        record.pipeline_id = pipeline_id
        rendered = record.getMessage()
        if f"pipeline_id={pipeline_id}" not in rendered:
            record.msg = f"pipeline_id={pipeline_id} {rendered}"
            record.args = ()
    return record


logging.setLogRecordFactory(_pipeline_log_record_factory)

_streaming_dq_handler_cls: Any = None
_dq_import_error: Exception | None = None
for _dq_module_path in (
    "data_quality.src.dq_handlers.stream_handler",  # OG module path
    "dq_handlers.stream_handler",                    # flat CF path
    "stream_handler",                                # flattest — direct file
):
    try:
        _streaming_dq_handler_cls = import_module(_dq_module_path).StreamingDQHandler
        break
    except Exception as exc:
        _dq_import_error = exc

if _streaming_dq_handler_cls is None and _dq_import_error is not None:
    logger.warning("StreamingDQHandler not available: %s", _dq_import_error)


# Bootstrap env vars — the only ones the CF needs before connecting to the DB.
# Everything else (SQS config, sink routing, timing) is loaded from the metadata
# tables at startup via fetch_pipeline_runtime_config().
REQUIRED_ENV_VARS = [
    "PG_HOST",
    "PG_DB",
    "PG_PORT",
    "PG_USER",
    "PG_PASSWORD_SECRET_ID"
]


# Resource metering — used to populate streaming_instance_registry cost fields.
# CF_ALLOCATED_VCPUS and CF_MEMORY_MB are set by Terraform from the function's
# resource configuration; they default to the Cloud Functions gen2 minimums.
CF_ALLOCATED_VCPUS = 1.0
CF_MEMORY_MB = 256

# Cloud Functions gen2 pricing constants (USD per unit-second).
_CPU_PRICE_PER_VCPU_SECOND = 0.000018
_MEM_PRICE_PER_GB_SECOND = 0.000002


def _load_aws_credentials(access_key_secret_id: str, secret_key_secret_id: str) -> Tuple[str, str]:
    return (
        get_secret(access_key_secret_id),
        get_secret(secret_key_secret_id),
    )


_GCP_METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity"
)


def _resolve_runtime_project_id() -> str:
    return str(
        get_platform_config_value("target_project")
        or get_platform_config_value("gcp_project_id")
        or ""
    ).strip()


def _default_streaming_aws_oidc_audience() -> str:
    project_id = _resolve_runtime_project_id()
    if not project_id:
        return ""
    return f"ext-fr-event-streaming:streaming-sqs:{project_id}"


def _resolve_streaming_aws_oidc_audience() -> str:
    return str(
        get_platform_config_value("streaming-sqs-aws-oidc-audience")
        or get_platform_config_value("streaming_sqs_aws_oidc_audience")
        or _default_streaming_aws_oidc_audience()
    ).strip()


def _assume_aws_role_with_oidc(role_arn: str) -> dict:
    """Exchange GCP identity token for temporary AWS credentials via STS AssumeRoleWithWebIdentity."""
    audience = _resolve_streaming_aws_oidc_audience() or role_arn
    resp = requests.get(
        _GCP_METADATA_TOKEN_URL,
        params={"audience": audience, "format": "full"},
        headers={"Metadata-Flavor": "Google"},
        timeout=5,
    )
    resp.raise_for_status()
    gcp_id_token = resp.text.strip()

    sts = boto3.client("sts",region_name = "eu-north-1")  
    assumed = sts.assume_role_with_web_identity(
        RoleArn=role_arn,
        RoleSessionName="streaming-cf-test",
        WebIdentityToken=gcp_id_token,
    )
    return assumed["Credentials"]


def _build_sqs_client(
    aws_region: str,
    aws_auth_method: str,
    access_key_secret_id: str,
    secret_key_secret_id: str,
    aws_oidc_role_arn: str = "",
) -> Any:
    if aws_auth_method == "oidc":
        creds = _assume_aws_role_with_oidc(aws_oidc_role_arn)
        return boto3.client(
            "sqs",
            aws_access_key_id=creds["AccessKeyId"],
            aws_secret_access_key=creds["SecretAccessKey"],
            aws_session_token=creds["SessionToken"],
            region_name=aws_region,
        )
    # access_key path
    aws_access_key_id, aws_secret_access_key = _load_aws_credentials(
        access_key_secret_id, secret_key_secret_id
    )
    return boto3.client(
        "sqs",
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key,
        region_name=aws_region,
    )


def _test_sources_and_sinks(sqs_client: Any, sqs_queue_url: str) -> None:
    try:
        sqs_client.get_queue_attributes(
            QueueUrl=sqs_queue_url,
            AttributeNames=["QueueArn"],
        )
    except Exception as exc:
        raise RuntimeError(f"SQS connectivity check failed: {exc}") from exc

    if not is_pubsub_configured() and not is_bq_configured():
        raise RuntimeError(
            "No sinks configured — streaming_pipeline_sinks has no enabled rows "
            "or connector config is missing required fields (project_id/dataset_id/table_id or topic)."
        )

    if is_pubsub_configured():
        try:
            test_pubsub_connection()
        except Exception as exc:
            raise RuntimeError(f"Pub/Sub connectivity check failed: {exc}") from exc

    if is_bq_configured():
        try:
            test_bq_connection()
        except Exception as exc:
            raise RuntimeError(f"BigQuery connectivity check failed: {exc}") from exc


def _test_dataflow_relay(sqs_client: Any, sqs_queue_url: str, relay_topic: str) -> None:
    try:
        sqs_client.get_queue_attributes(
            QueueUrl=sqs_queue_url,
            AttributeNames=["QueueArn"],
        )
    except Exception as exc:
        raise RuntimeError(f"SQS connectivity check failed: {exc}") from exc

    if not relay_topic:
        raise RuntimeError("Dataflow runtime requires pubsub_topic in streaming_pipeline_runtime")

    try:
        test_pubsub_connection(project_id=_resolve_runtime_project_id(), topic=relay_topic)
    except Exception as exc:
        raise RuntimeError(f"Relay Pub/Sub connectivity check failed: {exc}") from exc


def _resolve_aws_auth_settings(cfg: dict[str, Any]) -> tuple[str, str]:
    auth_method = str(
        cfg.get("auth_method")
        or "oidc"
    ).strip().lower()
    oidc_role_arn = str(
        cfg.get("aws_oidc_role_arn")
        or get_platform_config_value("streaming-sqs-aws-oidc-role-arn")
        or get_platform_config_value("streaming_sqs_aws_oidc_role_arn")
        or get_platform_config_value("aws_oidc_role_arn")
    ).strip()
    return auth_method, oidc_role_arn

def _parse_sqs_message(
    message: dict[str, Any],
    event_id_path: list[str] | None = None,
    event_time_path: str | None = None,
) -> dict[str, Any]:
    message_id = message.get("MessageId") or ""
    body = json.loads(message["Body"])

    def _payload_value(path: str) -> Any:
        clean = path.strip()
        if clean.startswith("$."):
            clean = clean[2:]
        elif clean.startswith("$"):
            clean = clean[1:]
        cur: Any = body
        for part in [p for p in clean.split(".") if p]:
            if not isinstance(cur, dict):
                return ""
            cur = cur.get(part)
        return cur if cur is not None else ""

    event_timestamp = (
        _payload_value(event_time_path)
        if event_time_path
        else body.get("timestamp", "")
    )

    event_id = ""
    if event_id_path:
        resolved = {field: str(_payload_value(field)) for field in event_id_path if isinstance(field, str)}
        
        # logger that tells you exactly what's being resolved
        logger.info("event_id_path resolution: %s", resolved)
        
        missing = [f for f, v in resolved.items() if not v]
        if missing:
            logger.warning(
                "event_id_path fields returned empty for message_id=%s — fields: %s — "
                "payload top-level keys: %s",
                message_id, missing, list(body.keys()) if isinstance(body, dict) else "non-dict"
            )
        
        parts = list(resolved.values())
        if any(parts):
            event_id = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()

    if not event_id:
        logger.warning("Falling back to full payload hash for message_id=%s — deduplication will NOT work", message_id)
        payload_str = json.dumps(body, sort_keys=True)
        event_id = hashlib.sha256(payload_str.encode("utf-8")).hexdigest()

    return {
        "event_id": event_id,
        "source_message_id": message_id,
        "payload": body,
        "event_time": event_timestamp,
        "receipt_handle": message["ReceiptHandle"],
    }

def _send_events_to_configured_sinks(
        events: list[dict[str, Any]],
        api_calls: dict[str, int],
        egress_tracker: list[int],
) -> tuple[str | None, str | None]:
    """
    Send events to all configured sinks.

    Mutates *api_calls* and *egress_tracker* in place so the caller can
    accumulate totals across multiple batches.
    """
    pubsub_status = None
    bq_status = None

    if is_pubsub_configured():
        bytes_sent = publish_events_to_pubsub(events)
        pubsub_status = "sent"
        api_calls["pubsub_publish"] = api_calls.get("pubsub_publish", 0) + len(events)
        egress_tracker[0] += bytes_sent

    if is_bq_configured():
        bytes_sent = insert_events_to_bq(events)
        bq_status = "sent"
        api_calls["bq_storage_write_rows"] = api_calls.get("bq_storage_write_rows", 0) + len(events)
        egress_tracker[0] += bytes_sent

    return pubsub_status, bq_status


def _send_with_retry(
        events: list[dict[str, Any]],
        api_calls: dict[str, int],
        egress_tracker: list[int],
        max_retries: int = 2,
        retry_delay_seconds: float = 2.0,
) -> tuple[str | None, str | None]:
    """
    Send events to all configured sinks, retrying up to max_retries times
    on transient failures before propagating the exception.

    max_retries and retry_delay_seconds are loaded from streaming_connectors.config
    at startup and passed in by main() — they are not read from env vars.

    Raises the last exception if all attempts are exhausted — callers are
    responsible for updating streaming_event_log to "failed" at that point.
    """
    total_attempts = max_retries + 1  # 1 initial + N retries
    last_exc: Exception = RuntimeError("No send attempts made")

    for attempt in range(1, total_attempts + 1):
        try:
            return _send_events_to_configured_sinks(events, api_calls, egress_tracker)
        except Exception as exc:
            last_exc = exc
            if attempt < total_attempts:
                logger.warning(
                    "Sink write attempt %d/%d failed (%s) — retrying in %.1fs",
                    attempt, total_attempts, exc, retry_delay_seconds,
                )
                time.sleep(retry_delay_seconds)
            else:
                logger.error(
                    "Sink write failed after all %d attempt(s): %s",
                    total_attempts, exc,
                )

    raise last_exc


def _drain_unconfirmed_events(
        pipeline_id: str,
        instance_id: str,
        counters: dict[str, int],
        api_calls: dict[str, int],
        egress_tracker: list[int],
        sink_max_retries: int = 2,
        sink_retry_delay_seconds: float = 2.0,
        pending_batch_size: int = 100,
        unconfirmed_age_seconds: int = 60,
) -> None:
    """
    Resend events that are status='sent' but have no sink delivery confirmation.

    These arise from the narrow app-layer-flip crash window: the CF wrote
    status='sent' to the DB (intent commit) and then crashed before the actual
    sink write completed.  Both sink_status_pubsub and sink_status_bq are NULL
    for such events.

    On success: updates sink_status_* with actual delivery outcome.
    On failure: rolls status back to 'failed' so normal retry paths pick them up.

    The age_threshold_seconds guard prevents racing with a live CF that is
    currently writing sink_status values for events it is processing right now.
    """
    unconfirmed = fetch_unconfirmed_sent_events(
        pipeline_id,
        limit=pending_batch_size,
        age_threshold_seconds=unconfirmed_age_seconds,
    )

    if not unconfirmed:
        return

    logger.warning(
        "Found %d unconfirmed-sent event(s) (status='sent', sink_status=NULL) — resending",
        len(unconfirmed),
    )

    unconfirmed_ids = [e["event_id"] for e in unconfirmed]

    try:
        pubsub_status, bq_status = _send_with_retry(
            unconfirmed, api_calls, egress_tracker,
            max_retries=sink_max_retries,
            retry_delay_seconds=sink_retry_delay_seconds,
        )

        bulk_update_event_log_status(
            unconfirmed_ids, pipeline_id,
            status="sent",
            sink_status_pubsub=pubsub_status,
            sink_status_bq=bq_status,
        )

        counters["events_processed"] += len(unconfirmed)
        logger.info(
            "Unconfirmed-sent drain complete — resent %d event(s)",
            len(unconfirmed),
        )

    except Exception as exc:

        counters["failures"] += len(unconfirmed)

        logger.exception(
            "Unconfirmed-sent drain failed: %s — rolling back to 'failed'",
            exc,
        )

        bulk_update_event_log_status(
            unconfirmed_ids, pipeline_id,
            status="failed",
            last_error=f"Unconfirmed resend failed: {exc}",
        )

        update_instance_registry_status(
            instance_id=instance_id,
            status="running",
            events_processed=counters["events_processed"],
            failures=counters["failures"],
        )


def _run_dq_checks(
        dq_handler: Optional["StreamingDQHandler"],
        instance_id: str,
        dq_start: float,
) -> None:
    """
    Flush accumulated DQ results to dq_run_log at the end of the CF instance.

    Writes one row per (rule_mapping × service_name) combination observed
    during this instance's lifetime.
    """
    if dq_handler is None or not dq_handler.rule_cache:
        return
    try:
        ids = dq_handler.flush_to_db(instance_id=instance_id)
        logger.info("DQ: flushed %d rule-run record(s) for instance %s", len(ids), instance_id)
    except Exception as exc:
        logger.warning("DQ flush failed for instance %s: %s", instance_id, exc)


def _drain_pending_events(
        pipeline_id: str,
        instance_id: str,
        start_time: float,
        counters: dict[str, int],
        api_calls: dict[str, int],
        egress_tracker: list[int],
        contracts: dict[str, Any],
        sink_max_retries: int = 2,
        sink_retry_delay_seconds: float = 2.0,
        function_timeout_seconds: int = 1800,
        phase_c_seconds: int = 60,
        pending_batch_size: int = 100,
) -> None:
    # Run until Phase B would end — same boundary used by the main processing loop.
    phase_b_end = function_timeout_seconds - phase_c_seconds

    while time.time() - start_time < phase_b_end:

        pending_events = fetch_pending_events(
            pipeline_id,
            limit=pending_batch_size,
        )

        if not pending_events:
            return

        # Re-validate against current contracts — the contract may have changed
        # since these events were queued by a prior instance.
        valid_events, rejected_events = _validate_events(pending_events, contracts)
        if rejected_events:
            rejected_ids = [e["event_id"] for e, _ in rejected_events]
            bulk_update_event_log_status(
                rejected_ids, pipeline_id,
                status="validation_rejected",
                last_error="Re-validation failed — contract changed since event was queued",
            )
            counters["failures"] += len(rejected_events)
            logger.info("Re-validation rejected %d pending event(s)", len(rejected_events))

        if not valid_events:
            return

        try:

            event_ids = [event["event_id"] for event in valid_events]

            # App-layer flip: commit 'sent' intent to DB before sink write.
            mark_pending_events_sent(pipeline_id, event_ids)

            pubsub_status, bq_status = _send_with_retry(
                valid_events, api_calls, egress_tracker,
                max_retries=sink_max_retries,
                retry_delay_seconds=sink_retry_delay_seconds,
            )

            # Confirm delivery with actual sink outcomes.
            bulk_update_event_log_status(
                event_ids, pipeline_id,
                status="sent",
                sink_status_pubsub=pubsub_status,
                sink_status_bq=bq_status,
            )

            counters["events_processed"] += len(valid_events)

        except Exception as exc:

            counters["failures"] += len(valid_events)

            logger.exception("Pending event drain failed: %s", exc)

            bulk_update_event_log_status(
                event_ids, pipeline_id,
                status="failed",
                last_error=str(exc),
            )

            return

        update_instance_registry_status(
            instance_id=instance_id,
            status="running",
            events_processed=counters["events_processed"],
            failures=counters["failures"],
        )

def _validate_events(
    events: list[dict[str, Any]],
    contracts: dict[str, Any],
) -> tuple[list[dict[str, Any]], list[tuple[dict[str, Any], str]]]:
    """
    Validate events against their service contracts.

    Groups events by service_name so the JSON Schema validator is compiled once
    per service rather than once per event — avoids re-parsing the schema for
    every message in a high-volume batch.

    Attaches event["service_name"] on all valid events for downstream logging.

    Contracts is a dict of {service_name: contract_metadata} loaded once at startup.
    An empty contracts dict means validation is not configured for this pipeline.
    Returns (valid_events, [(rejected_event, reason), ...]).
    """
    if not contracts:
        return events, []

    valid: list[dict[str, Any]] = []
    rejected: list[tuple[dict[str, Any], str]] = []

    # Single-service pipeline shortcut: if only one contract is active, all
    # events belong to that service regardless of payload field.
    _single_service: str | None = None
    if len(contracts) == 1:
        _single_service = next(iter(contracts))

    # Pass 1 — group by service_name; catch missing / unknown service up-front.
    by_service: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in events:
        payload = event.get("payload") or {}

        if _single_service:
            service_name = _single_service
        else:
            # Multi-service: match using each contract's identifier_field/value
            service_name = None
            for svc, meta in contracts.items():
                field = (meta.get("identifier_field") or "service_name") if isinstance(meta, dict) else "service_name"
                value = (meta.get("identifier_value") or svc) if isinstance(meta, dict) else svc
                if payload.get(field) == value:
                    service_name = svc
                    break
            if service_name is None:
                rejected.append((
                    event,
                    "no_contract: could not match event to any active contract",
                ))
                continue

        if service_name not in contracts:
            rejected.append((
                event,
                f"no_contract: no active contract found for service_name='{service_name}'",
            ))
            continue
        event["service_name"] = service_name
        by_service[service_name].append(event)

    # Pass 2 — validate each service group; schema compiled once per group.
    for service_name, group in by_service.items():
        meta = contracts[service_name]
        schema = meta.get("schema") if isinstance(meta, dict) else meta
        if not schema:
            valid.extend(group)
            continue
        try:
            jsonschema.Draft7Validator.check_schema(schema)
            validator = jsonschema.Draft7Validator(schema)
        except jsonschema.SchemaError as se:
            # Malformed schema in DB — fail open so events are not silently dropped.
            logger.error(
                "Contract schema for service_name='%s' is invalid — skipping validation: %s",
                service_name, se.message,
            )
            valid.extend(group)
            continue
        for event in group:
            errors = list(validator.iter_errors(event.get("payload") or {}))
            if errors:
                ve = errors[0]
                rejected.append((
                    event,
                    f"schema_violation: {ve.message} (path: {' -> '.join(str(p) for p in ve.absolute_path)})",
                ))
            else:
                valid.append(event)

    return valid, rejected


def _handle_rejected_events(
    pipeline_id: str,
    rejected: list[tuple[dict[str, Any], str]],
    counters: dict[str, int],
    sqs_client: Any,
    sqs_queue_url: str,
) -> None:
    """
    Log rejected events to streaming_event_log (bulk insert) and delete them
    from SQS so they don't redeliver.
    """
    if not rejected:
        return

    # Annotate each event with its rejection reason before the bulk insert.
    for event, reason in rejected:
        event["last_error"]   = reason
        event["failure_type"] = "CONTRACT"
        logger.info(
            "Event %s rejected (service_name=%s): %s",
            event["event_id"],
            event.get("service_name") or (event.get("payload") or {}).get("service_name", "UNKNOWN"),
            reason,
        )

    try:
        bulk_insert_event_log(
            [e for e, _ in rejected], pipeline_id, status="validation_rejected"
        )
    except Exception as exc:
        logger.error("Failed to bulk-log %d rejected event(s): %s", len(rejected), exc)
        counters["failures"] += len(rejected)

    for event, _ in rejected:
        try:
            sqs_client.delete_message(
                QueueUrl=sqs_queue_url,
                ReceiptHandle=event["receipt_handle"],
            )
        except Exception as exc:
            logger.warning(
                "Failed to delete rejected SQS message %s: %s", event["event_id"], exc
            )

    counters["events_rejected"] = counters.get("events_rejected", 0) + len(rejected)


def _get_alert_url() -> str | None:
    """Return the alert POST URL from platform_config, or None if unavailable."""
    try:
        conn = get_db_connection()
        cur = conn.cursor()
        # Prefer the API Gateway URL; fall back to direct CF URL.
        cur.execute(
            """
            SELECT config_key, config_value
            FROM   platform_config
            WHERE  config_key IN ('api_gateway_url', 'alerting_cf_url')
            """,
        )
        rows = {row[0]: row[1] for row in cur.fetchall()}
        gw = rows.get("api_gateway_url")
        if gw:
            return f"{gw.rstrip('/')}/alerts"
        cf = rows.get("alerting_cf_url")
        return cf or None
    except Exception as exc:  # noqa: BLE001
        logger.warning("Could not resolve alert URL from platform_config: %s", exc)
        return None


def _notify_alert(payload: dict[str, Any]) -> None:
    alert_url = _get_alert_url()
    if not alert_url:
        return
    try:
        requests.post(alert_url, json=payload, timeout=5)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Alert notification failed (non-fatal): %s", exc)


def _notify_failure(
    pipeline_id: str,
    error_msg: str,
    pipeline_name: str = "",
    run_id: str = "",
) -> None:
    """Best-effort failure notification to the alerting CF — never raises."""
    payload = {
        "alert_type": "stream_failure",
        "pipeline_id": pipeline_id,
        "job_type": "streaming",
        "error_message": str(error_msg)[:2000],
    }
    if pipeline_name:
        payload["pipeline_name"] = pipeline_name
    if run_id:
        payload["run_id"] = run_id

    _notify_alert(payload)


def _extract_request_context(request: Any) -> tuple[str, str]:
    """Return (pipeline_id, trigger) from the HTTP request body."""
    payload: Any = {}
    if request is not None:
        try:
            payload = request.get_json(silent=True) or {}
        except Exception as exc:
            raise ValueError(f"Invalid JSON body: {exc}") from exc

    if not isinstance(payload, dict):
        raise ValueError("JSON body must be an object")

    pipeline_id = str(payload.get("pipeline_id") or "").strip()
    if not pipeline_id:
        raise ValueError("pipeline_id is required in the request payload")

    try:
        uuid.UUID(pipeline_id)
    except ValueError as exc:
        raise ValueError("pipeline_id must be a valid UUID") from exc

    trigger = str(payload.get("trigger") or "scheduler").strip() or "scheduler"
    return pipeline_id, trigger


def main(request):
    missing = [
        env_name
        for env_name in REQUIRED_ENV_VARS
        if not os.environ.get(env_name)
    ]

    if missing:
        logger.error("Missing required environment variables: %s", missing)
        return ("Missing env vars", 500)

    try:
        pipeline_id, trigger = _extract_request_context(request)
    except ValueError as exc:
        logger.warning("Invalid streaming trigger request: %s", exc)
        return (str(exc), 400)

    pipeline_log_token = _PIPELINE_LOG_CONTEXT.set(pipeline_id)
    logger.info("Accepted streaming trigger trigger=%s", trigger)

    # TEST HOOK: allow posting a simulated alert directly from the streaming
    # endpoint for local integration testing. Send JSON with a top-level
    # "simulate_alert" object to have the CF post the payload to alerting.
    # Example body: {"pipeline_id":"...","simulate_alert":{"alert_type":"stream_failure","error_message":"Simulated"}}
    try:
        req_json = request.get_json(silent=True) or {}
        sim = req_json.get("simulate_alert") if isinstance(req_json, dict) else None
        if sim:
            alert_payload = {
                "alert_type": sim.get("alert_type", "stream_failure"),
                "pipeline_id": pipeline_id,
                "pipeline_name": sim.get("pipeline_name", pipeline_id),
                "job_type": sim.get("job_type", "streaming"),
                "run_id": sim.get("run_id", ""),
                "error_message": sim.get("error_message", "Simulated failure from streaming endpoint"),
            }
            if sim.get("recipients"):
                alert_payload["recipients"] = sim.get("recipients")
            if sim.get("slack_webhook"):
                alert_payload["slack_webhook"] = sim.get("slack_webhook")

            _notify_alert(alert_payload)
            logger.info("Simulated alert posted: %s", alert_payload.get("alert_type"))
            return ("Simulated alert posted", 200)
    except Exception as exc:  # noqa: BLE001
        logger.warning("Simulated alert hook failed: %s", exc)

    start_time = time.time()

    counters = {"events_processed": 0, "failures": 0}
    # api_calls accumulates across the full run for streaming_instance_registry.api_calls
    api_calls: dict[str, int] = {"sqs_receive_messages": 0}
    # egress_tracker[0] is a mutable int accumulator passed into sink helpers
    egress_tracker: list[int] = [0]


    contracts: dict[str, Any] = {}
    dq_handler = None

    def _resource_metrics() -> dict:
        """Compute resource usage at the moment of finalization."""
        duration = time.time() - start_time
        cpu_s = duration * CF_ALLOCATED_VCPUS
        mem_gb_s = duration * (CF_MEMORY_MB / 1024.0)
        cost = cpu_s * _CPU_PRICE_PER_VCPU_SECOND + mem_gb_s * _MEM_PRICE_PER_GB_SECOND
        return {
            "cpu_seconds": round(cpu_s, 4),
            "memory_gb_seconds": round(mem_gb_s, 4),
            "egress_bytes": egress_tracker[0],
            "api_calls": dict(api_calls),
            "estimated_cost_usd": round(cost, 6),
        }

    instance_id: str | None = None

    try:

        # Load all runtime config from metadata — request pipeline_id + PG/GCP
        # creds are the only bootstrap inputs; everything else comes from the DB.
        cfg = fetch_pipeline_runtime_config(pipeline_id)
        configure_sinks(cfg.get("sinks", {}))
        runtime_mode = str(cfg.get("runtime_mode") or "cloud_function").strip().lower()
        source_type = str(cfg.get("source_type") or "aws_sqs_source").strip().lower()
        relay_pubsub_topic = str(cfg.get("relay_pubsub_topic") or "").strip()
        runtime_control_action = str(cfg.get("runtime_control_action") or "").strip().lower()

        if runtime_control_action in {"stop", "stopped"}:
            logger.info("Pipeline runtime is stopped by control-plane metadata; exiting without polling source")
            return ("Pipeline runtime stopped", 200)

        if source_type != "aws_sqs_source":
            raise RuntimeError(f"Unsupported source connector type: {source_type}")

        # Load contracts and DQ only for Cloud Function mode.
        if runtime_mode == "cloud_function":
            contracts = fetch_contracts_for_pipeline(pipeline_id)
            logger.info("Loaded %d active data contract(s) for pipeline", len(contracts))
            sync_bq_sink_table(pipeline_id) #added this line to ensure the BQ sink table is created and schema is up to date before processing events. Can be removed later once we are confident in the stability of the streaming pipeline and have monitoring in place for sink failures.

            if _streaming_dq_handler_cls is not None:
                try:
                    dq_handler = _streaming_dq_handler_cls(
                        pipeline_id=pipeline_id,
                        get_conn=get_db_connection,
                    )
                except Exception as dq_init_exc:
                    logger.warning("DQ handler init failed — DQ disabled for this run: %s", dq_init_exc)

        instance_id = insert_instance_registry(
            pipeline_id=pipeline_id,
            runtime_type=runtime_mode,
            triggered_by=trigger,
            status="initializing",
        )

        # Source config
        aws_region                = cfg.get("aws_region", "")
        sqs_queue_url             = cfg.get("queue_url", "")
        aws_access_key_secret_id  = cfg.get("aws_access_key_secret_id", "")
        aws_secret_key_secret_id  = cfg.get("aws_secret_access_key_secret_id", "")
        aws_auth_method, aws_oidc_role_arn = _resolve_aws_auth_settings(cfg)
        sqs_batch_size            = int(cfg.get("batch_size", 10))
        sqs_wait_time_seconds     = int(cfg.get("wait_time_seconds", 5))
        sqs_visibility_timeout    = int(cfg.get("visibility_timeout", 120))
        sink_max_retries          = int(cfg.get("sink_max_retries", 2))
        sink_retry_delay_seconds  = float(cfg.get("sink_retry_delay_seconds", 2.0))

        # Schedule / phase timing — all sourced from streaming_pipeline_schedule.
        # phase_b_end marks the latest time Phase B should still be processing;
        # the final phase_c_seconds are reserved for graceful shutdown / handoff.
        #
        #   |<-- phase_a_seconds -->|<-------- Phase B -------->|<- phase_c_seconds ->|
        #   0                                          phase_b_end        function_timeout
        function_timeout_seconds        = int(cfg.get("function_timeout_seconds", 1800))
        phase_a_seconds                 = int(cfg.get("phase_a_seconds", 120))
        phase_c_seconds                 = int(cfg.get("phase_c_seconds", 60))
        phase_b_end                     = function_timeout_seconds - phase_c_seconds
        instance_check_interval_seconds = int(cfg.get("instance_check_interval_seconds", 5))
        pending_batch_size              = int(cfg.get("pending_batch_size", 100))
        unconfirmed_age_seconds         = int(cfg.get("unconfirmed_age_seconds", 60))
        event_time_path                 = cfg.get("event_time_path")
        event_id_path = cfg.get("event_id_path") or []    #FIXED THIS PART FOR DEDUPE
        if isinstance(event_id_path, str):
            stripped = event_id_path.strip()
            if stripped.startswith('{') and stripped.endswith('}'):
                # Parse PostgreSQL array literal "{order_id,event_type}" → ["order_id", "event_type"]
                event_id_path = [v.strip() for v in stripped[1:-1].split(',') if v.strip()]
            else:
                event_id_path = [event_id_path]

        # Validate source config
        missing_source = [k for k in ("aws_region", "queue_url") if not cfg.get(k)]
        if aws_auth_method == "access_key":
            missing_source.extend(
                [
                    k
                    for k in ("aws_access_key_secret_id", "aws_secret_access_key_secret_id")
                    if not cfg.get(k)
                ]
            )
        elif aws_auth_method == "oidc" and not aws_oidc_role_arn:
            missing_source.append("aws_oidc_role_arn")
        if missing_source:
            raise RuntimeError(f"Source connector config missing required keys: {missing_source}")

        sqs = _build_sqs_client(
            aws_region,
            aws_auth_method,
            aws_access_key_secret_id,
            aws_secret_key_secret_id,
            aws_oidc_role_arn,
        )

        if runtime_mode == "dataflow":
            _test_dataflow_relay(sqs, sqs_queue_url, relay_pubsub_topic)
        else:
            _test_sources_and_sinks(sqs, sqs_queue_url)

        update_instance_registry_status(instance_id, "ready")

        # Phase A — wait for any running predecessor to finish.
        #
        # Before entering the wait loop, recover any instances whose GCP-enforced
        # timeout has passed but whose registry row is still 'running' (they were
        # killed without a chance to clean up).  This prevents the Phase A loop
        # from blocking on a predecessor that can never self-terminate.
        recover_timed_out_instances(pipeline_id, function_timeout_seconds)

        while count_other_instances_by_status(pipeline_id, instance_id, "running") > 0:

            if time.time() - start_time >= phase_a_seconds:
                # Phase A budget exhausted — self-shutdown so we don't block
                # future instances waiting in their own Phase A.
                rm = _resource_metrics()
                update_instance_registry_status(
                    instance_id, "shutdown",
                    counters["events_processed"], counters["failures"],
                    finalize=True, **rm,
                )
                return ("Shutdown while waiting", 200)

            time.sleep(instance_check_interval_seconds)

        update_instance_registry_status(instance_id, "running")

        if runtime_mode == "cloud_function":
            _drain_pending_events(
                pipeline_id,
                instance_id,
                start_time,
                counters,
                api_calls,
                egress_tracker,
                contracts=contracts,
                sink_max_retries=sink_max_retries,
                sink_retry_delay_seconds=sink_retry_delay_seconds,
                function_timeout_seconds=function_timeout_seconds,
                phase_c_seconds=phase_c_seconds,
                pending_batch_size=pending_batch_size,
            )

            _drain_unconfirmed_events(
                pipeline_id,
                instance_id,
                counters,
                api_calls,
                egress_tracker,
                sink_max_retries=sink_max_retries,
                sink_retry_delay_seconds=sink_retry_delay_seconds,
                pending_batch_size=pending_batch_size,
                unconfirmed_age_seconds=unconfirmed_age_seconds,
            )

        # Phase B — main SQS processing loop.
        # Runs until phase_b_end seconds have elapsed, leaving phase_c_seconds
        # for graceful shutdown or Phase C handoff.
        while time.time() - start_time < phase_b_end:
            if is_pipeline_runtime_stopped(pipeline_id):
                rm = _resource_metrics()
                update_instance_registry_status(
                    instance_id, "shutdown",
                    counters["events_processed"], counters["failures"],
                    finalize=True, **rm,
                )
                return ("Shutdown by runtime control", 200)

            ready_waiters = count_other_instances_by_status(
                pipeline_id, instance_id, "ready"
            )

            response = sqs.receive_message(
                QueueUrl=sqs_queue_url,
                MaxNumberOfMessages=sqs_batch_size,
                WaitTimeSeconds=sqs_wait_time_seconds,
                VisibilityTimeout=sqs_visibility_timeout,
            )
            api_calls["sqs_receive_messages"] = api_calls.get("sqs_receive_messages", 0) + 1

            messages = response.get("Messages", [])

            if not messages:
                continue

            parsed_events = []

            for msg in messages:
                try:
                    parsed_events.append(
                        _parse_sqs_message(
                            msg,
                            event_id_path=event_id_path,
                            event_time_path=event_time_path,
                        )
                    )
                except Exception as parse_exc:
                    counters["failures"] += 1
                    logger.warning("Malformed SQS message: %s", parse_exc)
                    raw_msg_id = msg.get("MessageId", str(uuid.uuid4()))
                    insert_event_log(
                        event_id=raw_msg_id,
                        pipeline_id=pipeline_id,
                        source_message_id=raw_msg_id,
                        payload={},
                        status="failed",
                        failure_type="PARSE",
                        last_error=str(parse_exc),
                    )
                    try:
                        sqs.delete_message(QueueUrl=sqs_queue_url, ReceiptHandle=msg["ReceiptHandle"])
                    except Exception:
                        pass

            if not parsed_events:
                continue

            for event in parsed_events:
                event["pipeline_id"] = pipeline_id

            # Exactly-once guard: skip events already confirmed as 'sent'.
            # The app-layer flip writes status='sent' BEFORE the sink write, so
            # any crash after that point leaves status='sent' — on SQS redeliver
            # this filter catches it regardless of whether the sink write finished.
            already_sent_event_ids = filter_already_sent_event_ids(
                pipeline_id,
                [e["event_id"] for e in parsed_events if e.get("event_id")],
                dedupe_window_seconds=int(cfg.get("dedupe_window_seconds", 3600)),

            )
            if already_sent_event_ids:
                touch_seen_duplicate_events(pipeline_id, list(already_sent_event_ids))                   # ADD this line right after the if already_sent_event_ids: check
                duplicates    = [e for e in parsed_events if e.get("event_id") in already_sent_event_ids]
                parsed_events = [e for e in parsed_events if e.get("event_id") not in already_sent_event_ids]
                for event in duplicates:
                    logger.info(
                        "Skipping already-sent event %s — deleting from SQS",
                        event["event_id"],
                    )
                    try:
                        sqs.delete_message(QueueUrl=sqs_queue_url, ReceiptHandle=event["receipt_handle"])
                    except Exception as del_exc:
                        logger.warning("Failed to delete duplicate SQS message: %s", del_exc)

            if not parsed_events:
                continue

            if runtime_mode == "dataflow":
                try:
                    for event in parsed_events:
                        event["sqs_queue_url"] = sqs_queue_url
                    publish_events_to_pubsub(
                        parsed_events,
                        project_id=_resolve_runtime_project_id(),
                        topic=relay_pubsub_topic,
                        include_relay_metadata=True,
                    )
                    api_calls["pubsub_publish"] = api_calls.get("pubsub_publish", 0) + len(parsed_events)
                    egress_tracker[0] += sum(
                        len(json.dumps(event["payload"]).encode("utf-8")) for event in parsed_events
                    )
                    counters["events_processed"] += len(parsed_events)
                    logger.info(
                        "Relayed %d event(s) to Pub/Sub for Dataflow; SQS delete is deferred until Dataflow sink confirmation",
                        len(parsed_events),
                    )
                except Exception as relay_exc:
                    counters["failures"] += len(parsed_events)
                    logger.exception("Relay publish failed: %s", relay_exc)

                update_instance_registry_status(
                    instance_id, "running",
                    counters["events_processed"], counters["failures"],
                )
                continue

            # Contract validation — groups events by service_name so the JSON
            # Schema validator is compiled once per service per batch.
            valid_events, rejected_events = _validate_events(parsed_events, contracts)

            if rejected_events:
                _handle_rejected_events(pipeline_id, rejected_events, counters, sqs, sqs_queue_url)

            parsed_events = valid_events

            if not parsed_events:
                continue

            # Phase C handoff — a successor instance is ready and waiting.
            # Save this batch as 'pending' so the successor picks it up via
            # _drain_pending_events, then shut down gracefully.
            if ready_waiters > 0:
                try:
                    bulk_insert_event_log(parsed_events, pipeline_id, status="pending")
                except Exception as exc:
                    counters["failures"] += len(parsed_events)
                    bulk_update_event_log_status(
                        [e["event_id"] for e in parsed_events], pipeline_id,
                        status="failed", last_error=str(exc),
                    )
                else:
                    for event in parsed_events:
                        try:
                            sqs.delete_message(QueueUrl=sqs_queue_url, ReceiptHandle=event["receipt_handle"])
                        except Exception as exc:
                            logger.warning("Failed to delete SQS message during Phase C handoff: %s", exc)

                rm = _resource_metrics()
                update_instance_registry_status(
                    instance_id, "shutdown",
                    counters["events_processed"], counters["failures"],
                    finalize=True, **rm,
                )
                return ("Handoff complete", 200)

            # Normal processing path.
            event_ids = [e["event_id"] for e in parsed_events]

            try:
                # Log all events as 'processing' in a single round-trip.
                bulk_insert_event_log(parsed_events, pipeline_id, status="processing")

                if dq_handler is not None:
                    try:
                        dq_handler.process_events(parsed_events)
                    except Exception as dq_exc:
                        logger.warning("DQ processing error (non-fatal): %s", dq_exc)

                # App-layer flip: commit 'sent' intent BEFORE the sink write.
                # If the CF crashes here, the dedupe filter on redeliver will see
                # status='sent' and skip the event — preventing double delivery.
                # sink_status_* are NULL until confirmed below.
                bulk_update_event_log_status(event_ids, pipeline_id, status="sent")

                pubsub_status, bq_status = _send_with_retry(
                    parsed_events, api_calls, egress_tracker,
                    max_retries=sink_max_retries,
                    retry_delay_seconds=sink_retry_delay_seconds,
                )

                # Confirm delivery — write actual sink outcomes back to DB.
                bulk_update_event_log_status(
                    event_ids, pipeline_id,
                    status="sent",
                    sink_status_pubsub=pubsub_status,
                    sink_status_bq=bq_status,
                )

                for event in parsed_events:
                    sqs.delete_message(QueueUrl=sqs_queue_url, ReceiptHandle=event["receipt_handle"])

                counters["events_processed"] += len(parsed_events)

            except Exception as sink_exc:
                counters["failures"] += len(parsed_events)
                logger.exception("Batch sink write failed: %s", sink_exc)
                # Roll back the intent: correct status='sent' to 'failed'.
                bulk_update_event_log_status(
                    event_ids, pipeline_id,
                    status="failed",
                    last_error=str(sink_exc),
                    failure_type="DELIVERY",
                )

            update_instance_registry_status(
                instance_id, "running",
                counters["events_processed"], counters["failures"],
            )

        if runtime_mode == "cloud_function":
            _run_dq_checks(dq_handler, instance_id, start_time)

        rm = _resource_metrics()
        update_instance_registry_status(
            instance_id, "shutdown",
            counters["events_processed"], counters["failures"],
            finalize=True, **rm,
        )

        return ("Run window reached", 200)

    except Exception as exc:

        if instance_id:
            rm = _resource_metrics()
            update_instance_registry_status(
                instance_id, "failed",
                counters["events_processed"], counters["failures"] + 1,
                finalize=True, **rm,
            )

        logger.exception("Fatal runtime failure: %s", exc)
        _notify_failure(
            pipeline_id,
            str(exc),
            pipeline_name=str(cfg.get("pipeline_name") or "") if isinstance(cfg, dict) else "",
            run_id=instance_id or "",
        )

        return (f"Failed: {exc}", 500)
    finally:
        _PIPELINE_LOG_CONTEXT.reset(pipeline_log_token)
