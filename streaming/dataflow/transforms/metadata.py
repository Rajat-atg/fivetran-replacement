"""Load streaming metadata, parse Pub/Sub messages, and drop duplicates."""
import hashlib
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

import apache_beam as beam
from apache_beam import pvalue

from utils.db import get_db_connection

logger = logging.getLogger(__name__)

DUPLICATE_TAG = "duplicate"
REJECTED_TAG = "metadata_rejected"


def _get_path(payload: dict[str, Any], path: str | None) -> Any:
    if not path:
        return None
    clean = path.strip()
    if clean.startswith("$."):
        clean = clean[2:]
    elif clean.startswith("$"):
        clean = clean[1:]
    cur: Any = payload
    for part in [p for p in clean.split(".") if p]:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    return cur


def _parse_timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc)
    if isinstance(value, str) and value.strip():
        raw = value.strip()
        if raw.endswith("Z"):
            raw = f"{raw[:-1]}+00:00"
        try:
            parsed = datetime.fromisoformat(raw)
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
        except ValueError:
            logger.warning("Could not parse event timestamp %r; using worker time", value)
    return datetime.now(timezone.utc)


def _load_pipeline_metadata(pipeline_id: str) -> dict[str, Any]:
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT event_id_path, event_time_path,
                   dedupe_window_seconds, generate_event_id, event_id_strategy
            FROM streaming_pipeline_policy
            WHERE pipeline_id = %s
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()
    if not row:
        raise RuntimeError(f"No streaming_pipeline_policy row found for pipeline {pipeline_id}")
    event_id_path = row[0] or []
    if isinstance(event_id_path, str):
        event_id_path = [event_id_path]
    return {
        "event_id_path": event_id_path,
        "event_time_path": row[1],
        "dedupe_window_seconds": int(row[2] or 0),
        "generate_event_id": bool(row[3]),
        "event_id_strategy": row[4] or "",
    }


def _already_sent(
    pipeline_id: str,
    event_id: str | None,
    event_time: datetime,
    dedupe_window_seconds: int,
) -> bool:
    if not event_id or dedupe_window_seconds <= 0:
        return False
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT 1
            FROM streaming_event_log
            WHERE pipeline_id = %s
              AND event_id = %s
              AND status = 'sent'
              AND COALESCE(event_time, created_at) >= %s - (%s * INTERVAL '1 second')
              AND COALESCE(event_time, created_at) <= %s
            LIMIT 1
            """,
            (pipeline_id, event_id, event_time.replace(tzinfo=None), dedupe_window_seconds, event_time.replace(tzinfo=None)),
        )
        return cur.fetchone() is not None


class ReadMetadataAndDedupeFn(beam.DoFn):
    def __init__(self, pipeline_id: str, runtime_env: dict[str, str]):
        self._pipeline_id = pipeline_id
        self._runtime_env = runtime_env
        self._metadata: dict[str, Any] = {}

    def setup(self):
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)
        self._metadata = _load_pipeline_metadata(self._pipeline_id)
        logger.info(
            "ReadMetadata: loaded policy for pipeline %s event_id_path=%s event_time_path=%s dedupe_window_seconds=%s",
            self._pipeline_id,
            self._metadata.get("event_id_path"),
            self._metadata.get("event_time_path"),
            self._metadata.get("dedupe_window_seconds"),
        )

    def process(self, element: Any, *args, **kwargs):
        message_id = None
        data = element
        if hasattr(element, "data"):
            data = element.data
            message_id = getattr(element, "message_id", None)
            if not message_id and getattr(element, "attributes", None):
                message_id = element.attributes.get("message_id")

        try:
            decoded = json.loads(data.decode("utf-8") if isinstance(data, bytes) else data)
        except (TypeError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.warning("ReadFromPubSub: message decode failed: %s", exc)
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                {
                    "_pipeline_id": self._pipeline_id,
                    "_raw": data,
                    "_rejection_reason": f"decode_error: {exc}",
                },
            )
            return

        relay_metadata = decoded if isinstance(decoded, dict) else {}
        payload = relay_metadata.get("payload") if isinstance(relay_metadata.get("payload"), dict) else decoded
        if not isinstance(payload, dict):
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                {
                    "_pipeline_id": self._pipeline_id,
                    "_raw": decoded,
                    "_rejection_reason": "decode_error: Pub/Sub message must contain a JSON object payload",
                },
            )
            return

        event_id_parts = [
            str(_get_path(payload, path) or "")
            for path in self._metadata.get("event_id_path", [])
        ]
        if any(event_id_parts):
            event_id = hashlib.sha256("|".join(event_id_parts).encode("utf-8")).hexdigest()
        elif not self._metadata.get("generate_event_id"):
            event_id = relay_metadata.get("event_id") or message_id
        else:
            event_id = str(uuid.uuid4())

        event_time = _parse_timestamp(_get_path(payload, self._metadata.get("event_time_path")))
        event = dict(payload)
        event.update(
            {
                "event_id": str(event_id),
                "event_time": event_time.isoformat(),
                "source_message_id": relay_metadata.get("source_message_id") or message_id,
                "receipt_handle": relay_metadata.get("receipt_handle"),
                "sqs_queue_url": relay_metadata.get("sqs_queue_url"),
                "_pipeline_id": self._pipeline_id,
                "_payload": payload,
            }
        )

        if _already_sent(
            self._pipeline_id,
            str(event_id),
            event_time,
            self._metadata.get("dedupe_window_seconds", 0),
        ):
            logger.info(
                "DedupCheck: duplicate skipped pipeline=%s event_id=%s event_time=%s",
                self._pipeline_id,
                event_id,
                event_time.isoformat(),
            )
            yield pvalue.TaggedOutput(DUPLICATE_TAG, event)
            return

        logger.info("DedupCheck: event accepted pipeline=%s event_id=%s", self._pipeline_id, event_id)
        yield event


def build_metadata_and_dedupe(
    pipeline_id: str,
    runtime_env: dict[str, str],
) -> beam.PTransform:
    return (
        "ReadMetadataAndDedupCheck"
        >> beam.ParDo(ReadMetadataAndDedupeFn(pipeline_id, runtime_env)).with_outputs(
            DUPLICATE_TAG, REJECTED_TAG, main="valid"
        )
    )
