from __future__ import annotations

from uuid import UUID

from app.services.inserts import (
    update_streaming_connector_by_id,
    upsert_streaming_data_contract,
    upsert_streaming_pipeline_sink,
)


class RecordingCursor:
    def __init__(self, row):
        self.row = row
        self.executed = []
        self.rowcount = 1

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchone(self):
        return self.row

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class RecordingConn:
    def __init__(self, row):
        self.cursor_obj = RecordingCursor(row)

    def cursor(self):
        return self.cursor_obj


def test_upsert_streaming_data_contract_conflicts_on_service_name():
    existing_contract_id = UUID("11111111-1111-1111-1111-111111111111")
    conn = RecordingConn((existing_contract_id, 7))

    contract_id, version = upsert_streaming_data_contract(
        db_conn=conn,
        service_name="order-service",
        service_identifier_field="$.source_service",
        service_identifier_value="order-service",
        contract_schema={"type": "object"},
        created_by="pytest@example.com",
    )

    sql, _ = conn.cursor_obj.executed[0]
    assert "ON CONFLICT (service_name) DO UPDATE" in sql
    assert "ON CONFLICT (contract_id)" not in sql
    assert contract_id == str(existing_contract_id)
    assert version == 7


def test_update_streaming_connector_by_id_merges_config_before_validation_reset():
    conn = RecordingConn(None)

    connector_id = update_streaming_connector_by_id(
        db_conn=conn,
        connector_id="22222222-2222-2222-2222-222222222222",
        connector_type="gcp_bq_sink",
        config={
            "project_id": "analytics-proj",
            "dataset_id": "events",
            "table_id": "orders",
        },
    )

    sql, params = conn.cursor_obj.executed[0]
    assert "config       = config || %s::jsonb" in sql
    assert "WHEN (config || %s::jsonb) IS DISTINCT FROM config THEN FALSE" in sql
    assert connector_id == "22222222-2222-2222-2222-222222222222"
    assert params[0] == "gcp_bq_sink"
    assert params[5] == "gcp_bq_sink"


def test_upsert_streaming_pipeline_sink_preserves_validation_when_unspecified():
    conn = RecordingConn(None)

    upsert_streaming_pipeline_sink(
        db_conn=conn,
        pipeline_id="33333333-3333-3333-3333-333333333333",
        connector_id="22222222-2222-2222-2222-222222222222",
        sink_type="bigquery_storage_write",
        enabled=True,
        order_index=0,
    )

    sql, params = conn.cursor_obj.executed[0]
    assert "WHEN %s IS NULL THEN streaming_pipeline_sinks.is_validated" in sql
    assert params[6] is None
    assert params[8] is None
