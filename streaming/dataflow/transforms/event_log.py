"""Write event outcomes to streaming_event_log.

Called after BQ write succeeds (status='sent') and after validation
rejection (status='validation_rejected').

Mirrors the upsert logic in streaming/src/utils.py:insert_event_log()
so the same streaming_event_log table is populated regardless of whether
the pipeline runs in CF mode or Dataflow mode.
"""
import logging
import uuid
from datetime import datetime
from typing import Any

import apache_beam as beam
from psycopg2.extras import Json

from utils.db import get_db_connection

logger = logging.getLogger(__name__)


def _json_safe(value: Any) -> Any:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, dict):
        return {k: _json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_json_safe(v) for v in value]
    if isinstance(value, tuple):
        return [_json_safe(v) for v in value]
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def _upsert_event_log(
    pipeline_id: str,
    service_name: str,
    source_message_id: str | None,
    status: str,
    failure_type: str | None,
    last_error: str | None,
    payload: dict[str, Any] | None = None,
) -> None:
    conn = get_db_connection()
    cur = conn.cursor()
    payload = payload or {}
    event_id = str(payload.get("event_id") or source_message_id or uuid.uuid4())
    event_time = payload.get("event_time")
    if isinstance(event_time, str):
        try:
            event_time = datetime.fromisoformat(event_time.replace("Z", "+00:00")).replace(tzinfo=None)
        except ValueError:
            event_time = None
    dq_failures = payload.get("_dq_failures") or payload.get("dq_failures") or []
    cur.execute(
        """
        INSERT INTO streaming_event_log (
            event_id, pipeline_id, service_name,
            source_message_id, status, failure_type, last_error,
            payload, event_time, dq_failures, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::text[], NOW(), NOW())
        ON CONFLICT (event_id, pipeline_id) DO UPDATE SET
            status       = CASE
                             WHEN streaming_event_log.status = 'sent' THEN 'sent'
                             ELSE EXCLUDED.status
                           END,
            source_message_id = COALESCE(EXCLUDED.source_message_id, streaming_event_log.source_message_id),
            service_name = COALESCE(EXCLUDED.service_name, streaming_event_log.service_name),
            failure_type = COALESCE(EXCLUDED.failure_type, streaming_event_log.failure_type),
            last_error   = COALESCE(EXCLUDED.last_error,   streaming_event_log.last_error),
            payload      = COALESCE(EXCLUDED.payload, streaming_event_log.payload),
            event_time   = COALESCE(EXCLUDED.event_time, streaming_event_log.event_time),
            dq_failures  = CASE
                             WHEN array_length(EXCLUDED.dq_failures, 1) IS NULL
                             THEN streaming_event_log.dq_failures
                             ELSE EXCLUDED.dq_failures
                           END,
            updated_at   = NOW()
        """,
        (
            event_id,
            pipeline_id,
            service_name,
            source_message_id,
            status,
            failure_type,
            last_error,
            Json(_json_safe(payload)),
            event_time,
            dq_failures,
        ),
    )
    cur.close()


class LogSentEventFn(beam.DoFn):
    """Log a successfully written event as status='sent'."""

    def __init__(self, pipeline_id: str, runtime_env: dict[str, str]):
        self._pipeline_id = pipeline_id
        self._runtime_env = runtime_env

    def setup(self):
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)

    def process(self, row: dict[str, Any], *args, **kwargs):
        _upsert_event_log(
            pipeline_id=self._pipeline_id,
            service_name=row.get("service_name", ""),
            source_message_id=row.get("message_id") or row.get("source_message_id"),
            status="sent",
            failure_type=None,
            last_error="DQ" if row.get("_dq_failures") else None,
            payload=row,
        )
        yield row


class LogRejectedEventFn(beam.DoFn):
    """Log a validation-rejected event as status='validation_rejected'."""

    def __init__(self, pipeline_id: str, runtime_env: dict[str, str]):
        self._pipeline_id = pipeline_id
        self._runtime_env = runtime_env

    def setup(self):
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)

    def process(self, event: dict[str, Any], *args, **kwargs):
        _upsert_event_log(
            pipeline_id=self._pipeline_id,
            service_name=event.get("_service_name", ""),
            source_message_id=None,
            status="validation_rejected",
            failure_type="CONTRACT",
            last_error=event.get("_rejection_reason"),
            payload=event,
        )
        yield event


class LogDuplicateEventFn(beam.DoFn):
    """Log a dedupe-skipped event without changing already-sent source rows."""

    def __init__(self, pipeline_id: str, runtime_env: dict[str, str]):
        self._pipeline_id = pipeline_id
        self._runtime_env = runtime_env

    def setup(self):
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)

    def process(self, event: dict[str, Any], *args, **kwargs):
        duplicate_event = dict(event)
        duplicate_event["event_id"] = (
            f"{event.get('event_id')}:duplicate:"
            f"{event.get('source_message_id') or uuid.uuid4()}"
        )
        _upsert_event_log(
            pipeline_id=self._pipeline_id,
            service_name=event.get("_service_name") or event.get("service_name", ""),
            source_message_id=event.get("message_id") or event.get("source_message_id"),
            status="duplicate",
            failure_type=None,
            last_error="duplicate_event_id",
            payload=duplicate_event,
        )
        yield event


def build_log_sent(pipeline_id: str, runtime_env: dict[str, str]) -> beam.PTransform:
    return "LogSentEvent" >> beam.ParDo(LogSentEventFn(pipeline_id, runtime_env))


def build_log_rejected(
    pipeline_id: str,
    runtime_env: dict[str, str],
    label: str = "LogRejectedEvent",
) -> beam.PTransform:
    return label >> beam.ParDo(LogRejectedEventFn(pipeline_id, runtime_env))


def build_log_duplicate(pipeline_id: str, runtime_env: dict[str, str]) -> beam.PTransform:
    return "LogDuplicateEvent" >> beam.ParDo(LogDuplicateEventFn(pipeline_id, runtime_env))
