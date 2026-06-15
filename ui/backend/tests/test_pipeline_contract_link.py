from __future__ import annotations

import sys
import types

if "paramiko" not in sys.modules:
    sys.modules["paramiko"] = types.ModuleType("paramiko")

import psycopg2

for exc_name in ("IntegrityError", "OperationalError", "DatabaseError", "Error"):
    if not hasattr(psycopg2, exc_name):
        setattr(psycopg2, exc_name, Exception)

from app.main import update_pipeline
from app.models import PipelineUpdateRequest
import app.main as main_module


class RecordingCursor:
    def __init__(self, rows):
        self.rows = list(rows)
        self.executed = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))

    def fetchone(self):
        if not self.rows:
            return None
        return self.rows.pop(0)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class RecordingConn:
    def __init__(self, cursor_rows):
        self.cursor_rows = list(cursor_rows)
        self.cursors = []
        self.commits = 0
        self.rollbacks = 0

    def cursor(self):
        rows = self.cursor_rows.pop(0) if self.cursor_rows else []
        cursor = RecordingCursor(rows)
        self.cursors.append(cursor)
        return cursor

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_pipeline_patch_links_existing_contract_without_upserting_contract(monkeypatch):
    pipeline_id = "22222222-2222-2222-2222-222222222222"
    env_id = "33333333-3333-3333-3333-333333333333"
    contract_id = "11111111-1111-1111-1111-111111111111"
    conn = RecordingConn([
        [(pipeline_id, "streaming", env_id, "cloud_function")],
        [(contract_id,)],
        [],
    ])

    monkeypatch.setattr(main_module, "_has_db_connection_config", lambda: True)
    monkeypatch.setattr(main_module, "get_db_connection", lambda: conn)
    monkeypatch.setattr(main_module, "release_db_connection", lambda db_conn: None)
    monkeypatch.setattr(main_module, "_audit", lambda *args, **kwargs: None)

    response = update_pipeline(
        pipeline_id,
        PipelineUpdateRequest(contract_id=contract_id),
        current_user={"email": "pytest@example.com"},
    )

    executed_sql = "\n".join(
        str(sql)
        for cursor in conn.cursors
        for sql, _ in cursor.executed
    )
    assert "INSERT INTO streaming_data_contracts" not in executed_sql
    assert "UPDATE streaming_data_contracts" not in executed_sql
    assert "UPDATE pipelines" in executed_sql
    assert "UPDATE streaming_pipelines" in executed_sql
    assert response.updated_tables == [
        "pipelines",
        "streaming_pipelines",
        "streaming_pipeline_scaling_policy",
        "streaming_pipeline_runtime",
    ]
    assert conn.commits == 1
    assert conn.rollbacks == 0


def test_pipeline_patch_upserts_policy_scaling_and_runtime(monkeypatch):
    pipeline_id = "22222222-2222-2222-2222-222222222222"
    env_id = "33333333-3333-3333-3333-333333333333"
    conn = RecordingConn([
        [(pipeline_id, "streaming", env_id, "cloud_function")],
        [],
        [],
        [],
        [],
        [(False,)],
        [],
        [],
        [("df-worker@example.iam.gserviceaccount.com",)],
        [],
    ])

    monkeypatch.setattr(main_module, "_has_db_connection_config", lambda: True)
    monkeypatch.setattr(main_module, "get_db_connection", lambda: conn)
    monkeypatch.setattr(main_module, "release_db_connection", lambda db_conn: None)
    monkeypatch.setattr(main_module, "_audit", lambda *args, **kwargs: None)

    response = update_pipeline(
        pipeline_id,
        PipelineUpdateRequest(
            runtime_mode="dataflow",
            event_id_path=["order_id"],
            event_time_path="event_time",
            dedupe_window_seconds=3600,
            worker_machine_type="n1-standard-4",
            min_workers=2,
            max_workers=8,
        ),
        current_user={"email": "pytest@example.com"},
    )

    executed_sql = "\n".join(
        str(sql)
        for cursor in conn.cursors
        for sql, _ in cursor.executed
    )
    assert "INSERT INTO streaming_pipeline_policy" in executed_sql
    assert "INSERT INTO streaming_pipeline_scaling_policy" in executed_sql
    assert "INSERT INTO streaming_pipeline_runtime" in executed_sql
    assert "streaming_pipeline_policy" in response.updated_tables
    assert "streaming_pipeline_scaling_policy" in response.updated_tables
    assert "streaming_pipeline_runtime" in response.updated_tables
    assert conn.commits == 1
    assert conn.rollbacks == 0
