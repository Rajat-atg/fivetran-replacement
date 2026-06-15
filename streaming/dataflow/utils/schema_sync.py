"""BigQuery schema sync for Dataflow streaming sinks."""
import logging
from typing import Any

from google.cloud import bigquery
from google.api_core.exceptions import NotFound

from .db import get_db_connection

logger = logging.getLogger(__name__)

_JSON_SCHEMA_TYPE_TO_BQ_TYPE = {
    "string": "STRING",
    "integer": "INTEGER",
    "number": "FLOAT",
    "float": "FLOAT",
    "boolean": "BOOL",
    "object": "JSON",
    "array": "JSON",
    "timestamp": "TIMESTAMP",
    "date": "DATE",
}


def _contract_fields(contract_schema: dict[str, Any]) -> list[bigquery.SchemaField]:
    fields: list[bigquery.SchemaField] = []
    properties = contract_schema.get("properties") or {}
    for field_name, field_def in properties.items():
        json_type = field_def.get("type", "string") if isinstance(field_def, dict) else "string"
        if isinstance(json_type, list):
            json_type = next((t for t in json_type if t != "null"), "string")
        fields.append(
            bigquery.SchemaField(
                field_name,
                _JSON_SCHEMA_TYPE_TO_BQ_TYPE.get(str(json_type).lower(), "STRING"),
                mode="NULLABLE",
            )
        )

    for field_def in contract_schema.get("fields") or []:
        field_name = field_def.get("name")
        if not field_name:
            continue
        field_type = str(field_def.get("type") or "string").lower()
        fields.append(
            bigquery.SchemaField(
                field_name,
                _JSON_SCHEMA_TYPE_TO_BQ_TYPE.get(field_type, "STRING"),
                mode="NULLABLE",
            )
        )
    return fields


def _load_contract_schema(pipeline_id: str) -> dict[str, Any]:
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
    return row[0] if row and row[0] else {}


def _load_apply_flattening(pipeline_id: str) -> bool:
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
    transformations = row[0] if row else {}
    return bool((transformations or {}).get("apply_flattening", True))


def _target_schema(pipeline_id: str, apply_flattening: bool) -> list[bigquery.SchemaField]:
    contract_fields = _contract_fields(_load_contract_schema(pipeline_id))
    if apply_flattening:
        fields = contract_fields
        fields.extend(
            [
                bigquery.SchemaField("inserted_at", "TIMESTAMP", mode="NULLABLE"),
                bigquery.SchemaField("inserted_by", "STRING", mode="NULLABLE"),
            ]
        )
        return fields
    fields = [
        bigquery.SchemaField("event_id", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("payload", "JSON", mode="NULLABLE"),
        bigquery.SchemaField("inserted_at", "TIMESTAMP", mode="NULLABLE"),
        bigquery.SchemaField("inserted_by", "STRING", mode="NULLABLE"),
        bigquery.SchemaField("event_time_path", "TIMESTAMP", mode="NULLABLE"),
    ]
    raw_field_names = {field.name.lower() for field in fields}
    fields.extend(
        bigquery.SchemaField(field.name, field.field_type, mode="NULLABLE")
        for field in contract_fields
        if field.name.lower() not in raw_field_names
    )
    return fields


def sync_bq_table_schema(pipeline_id: str, table_ref: str) -> None:
    """Create or extend the target BQ table to match contract/config metadata."""
    bq_client = bigquery.Client()
    apply_flattening = _load_apply_flattening(pipeline_id)
    target_schema = _target_schema(pipeline_id, apply_flattening)
    if not target_schema:
        logger.warning("SchemaSync: no target schema built for pipeline=%s", pipeline_id)
        return

    try:
        table = bq_client.get_table(table_ref)
    except NotFound:
        bq_client.create_table(bigquery.Table(table_ref, schema=target_schema))
        logger.info(
            "SchemaSync: created %s with %d field(s) apply_flattening=%s",
            table_ref,
            len(target_schema),
            apply_flattening,
        )
        return

    existing = {field.name.lower() for field in table.schema}
    new_fields = [field for field in target_schema if field.name.lower() not in existing]
    if not new_fields:
        logger.info("SchemaSync: %s is up to date", table_ref)
        return
    table.schema = list(table.schema) + new_fields
    bq_client.update_table(table, ["schema"])
    logger.info(
        "SchemaSync: added %d field(s) to %s: %s",
        len(new_fields),
        table_ref,
        [field.name for field in new_fields],
    )
