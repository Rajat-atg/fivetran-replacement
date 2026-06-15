"""Flatten/normalize event payload into a BQ-ready row dict.

Removes internal _prefixed metadata keys before writing, keeps all
contract-defined fields, and coerces types to match BQ expectations.
"""
import logging
from datetime import datetime, timezone
from typing import Any

import apache_beam as beam

from utils.db import get_db_connection

logger = logging.getLogger(__name__)

# Internal keys injected by the validate step — stripped before BQ write.
_INTERNAL_KEYS = {
    "_pipeline_id",
    "_service_name",
    "_raw",
    "_rejection_reason",
    "_payload",
    "_dq_failures",
    "_dq_last_error",
}
_BQ_OPERATIONAL_KEYS = {"source_message_id", "event_time"}
_SQS_OPERATIONAL_KEYS = {"receipt_handle", "sqs_queue_url"}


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


def _load_transformations(pipeline_id: str) -> dict[str, Any]:
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COALESCE(sps.transformations, '{}'::jsonb)
            FROM streaming_pipeline_sinks sps
            WHERE sps.pipeline_id = %s
              AND sps.enabled = TRUE
              AND sps.sink_type IN ('bigquery', 'bigquery_storage_write')
            ORDER BY sps.order_index NULLS LAST
            LIMIT 1
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()
    return row[0] if row else {}


def _load_contract_field_names(pipeline_id: str) -> list[str]:
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT sdc.contract_schema
            FROM streaming_pipelines sp
            JOIN streaming_data_contracts sdc ON sdc.contract_id = sp.data_contract_id
            WHERE sp.pipeline_id = %s
              AND sdc.is_active = TRUE
            LIMIT 1
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()
    schema = row[0] if row and row[0] else {}
    names = list((schema.get("properties") or {}).keys())
    names.extend(
        field.get("name")
        for field in schema.get("fields") or []
        if field.get("name")
    )
    return list(dict.fromkeys(names))


class FlattenEventFn(beam.DoFn):
    def __init__(self, pipeline_id: str, runtime_env: dict[str, str]):
        self._pipeline_id = pipeline_id
        self._runtime_env = runtime_env
        self._transformations: dict[str, Any] = {}
        self._contract_field_names: list[str] = []

    def setup(self):
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)
        self._transformations = _load_transformations(self._pipeline_id)
        self._contract_field_names = _load_contract_field_names(self._pipeline_id)
        logger.info(
            "FlattenEvent: loaded BigQuery transformations for pipeline %s: %s contract_fields=%s",
            self._pipeline_id,
            self._transformations,
            self._contract_field_names,
        )

    def process(self, event: dict[str, Any], *args, **kwargs):
        payload = event.get("_payload") if isinstance(event.get("_payload"), dict) else event
        apply_flattening = bool(self._transformations.get("apply_flattening", True))
        field_mappings = self._transformations.get("field_mappings") or {}

        if field_mappings:
            source_doc = {**event, "payload": payload}
            row = {
                target_name: _get_path(source_doc, source_path)
                for target_name, source_path in field_mappings.items()
            }
            row = {k: v for k, v in row.items() if v is not None}
            row["inserted_at"] = datetime.now(timezone.utc).isoformat()
            row["inserted_by"] = "dataflow"
        elif apply_flattening:
            if self._contract_field_names:
                row = {
                    field_name: payload.get(field_name)
                    for field_name in self._contract_field_names
                    if payload.get(field_name) is not None
                }
            else:
                row = {
                    k: v
                    for k, v in event.items()
                    if k not in _INTERNAL_KEYS
                    and k not in _BQ_OPERATIONAL_KEYS
                    and k not in _SQS_OPERATIONAL_KEYS
                }
            row["inserted_at"] = datetime.now(timezone.utc).isoformat()
            row["inserted_by"] = "dataflow"
        else:
            row = {
                "event_id": event.get("event_id"),
                "payload": payload,
                "inserted_at": datetime.now(timezone.utc).isoformat(),
                "inserted_by": "dataflow",
                "event_time_path": event.get("event_time"),
            }
        yield {"event": event, "row": row}


def build_flatten(pipeline_id: str, runtime_env: dict[str, str]) -> beam.PTransform:
    return "FlattenEvent" >> beam.ParDo(FlattenEventFn(pipeline_id, runtime_env))
