"""BigQuery sink that emits events only after BigQuery confirms the insert."""
import logging
from typing import Any

import apache_beam as beam
from google.cloud import bigquery

from utils.schema_sync import sync_bq_table_schema

logger = logging.getLogger(__name__)


class WriteConfirmedToBigQueryFn(beam.DoFn):
    def __init__(self, pipeline_id: str, table_ref: str, routing_field: str = None, routing_value: str = None):
        self._pipeline_id = pipeline_id
        self._table_ref = table_ref
        self._routing_field  = routing_field   # ← NEW
        self._routing_value  = routing_value   # ← NEW
        self._client = None

    def setup(self):
        self._client = bigquery.Client()
        sync_bq_table_schema(self._pipeline_id, self._table_ref)

    def process(self, item: dict[str, Any], *args, **kwargs):
        row = item["row"]
        event = item["event"]

        # ── Routing filter ───────────────────────────────────────────
        if self._routing_field and self._routing_value:
            payload = event.get("_payload") or event.get("payload") or {}
            if not isinstance(payload, dict):
                payload = {}
            actual = str(payload.get(self._routing_field, ""))
            if actual != self._routing_value:
                logger.info(
                    "WriteRowsToBigQuery: skipping event_id=%s table=%s "
                    "routing_field=%r expected=%r got=%r",
                    event.get("event_id"),
                    self._table_ref,
                    self._routing_field,
                    self._routing_value,
                    actual,
                )
                return   
        # ────────────────────────────────────────────────────────────

        errors = self._client.insert_rows_json(self._table_ref, [row])
        if errors:
            raise RuntimeError(
                f"BigQuery insert failed for event_id={event.get('event_id')}: {errors}"
            )
        logger.info(
            "WriteRowsToBigQuery: confirmed sink write for event_id=%s table=%s",
            event.get("event_id"),
            self._table_ref,
        )
        yield event


def build_write_confirmed_to_bigquery(pipeline_id: str, table_ref: str, routing_field: str = None, routing_value: str = None) -> beam.PTransform:
    return "WriteRowsToBigQuery" >> beam.ParDo(
        WriteConfirmedToBigQueryFn(pipeline_id, table_ref)
    )
