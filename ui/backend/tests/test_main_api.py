from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from fastapi.testclient import TestClient
from fastapi import Response
import psycopg2

import app.main as main_module
from app.main import app
from app.models import (
    BatchConnectionRequest,
    BatchGoogleDriveConnectorRequest,
    BatchGoogleSheetsConnectorRequest,
    BatchRdbmsConnectorRequest,
    BatchRdbmsConnectorResponse,
    DbSourceValidationRequest,
    DeploymentRequest,
)
from app.services.batch_jump_hosts import _build_cloud_init_user_data


class DummyConn:
    def close(self):
        return None


class FakeCursor:
    def __init__(self, rows):
        self._rows = list(rows)
        self.executed = []
        self.rowcount = -1

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        normalized = " ".join(str(sql).split()).upper()
        if normalized.startswith("DELETE "):
            self.rowcount = len(self._rows)

    def fetchone(self):
        if not self._rows:
            return None
        return self._rows.pop(0)

    def fetchall(self):
        rows = list(self._rows)
        self._rows.clear()
        return rows

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class FakeDbConn:
    def __init__(self, cursor_results):
        self._cursor_results = list(cursor_results)
        self.commits = 0
        self.rollbacks = 0
        self.cursors = []

    def cursor(self, *args, **kwargs):
        rows = self._cursor_results.pop(0) if self._cursor_results else []
        cursor = FakeCursor(rows)
        self.cursors.append(cursor)
        return cursor

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        return None


class FailingOnConflictCursor(FakeCursor):
    def __init__(self, rows, fail_pattern: str, update_rowcount: int = 0):
        super().__init__(rows)
        self.fail_pattern = fail_pattern
        self.update_rowcount = update_rowcount
        self.failed = False
        self.rowcount = -1

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        normalized = " ".join(str(sql).split())
        if not self.failed and self.fail_pattern in normalized:
            self.failed = True
            raise psycopg2.errors.InvalidColumnReference()
        upper_sql = normalized.upper()
        if upper_sql.startswith("UPDATE "):
            self.rowcount = self.update_rowcount
        elif upper_sql.startswith("INSERT "):
            self.rowcount = 1


class FailingOnConflictDbConn(FakeDbConn):
    def __init__(self, cursor_results, fail_pattern: str, update_rowcount: int = 0):
        super().__init__(cursor_results)
        self.fail_pattern = fail_pattern
        self.update_rowcount = update_rowcount

    def cursor(self, *args, **kwargs):
        rows = self._cursor_results.pop(0) if self._cursor_results else []
        cursor = FailingOnConflictCursor(
            rows,
            fail_pattern=self.fail_pattern,
            update_rowcount=self.update_rowcount,
        )
        self.cursors.append(cursor)
        return cursor


def _connector_record(
    *,
    connector_id: str,
    connector_type: str,
    name: str,
    credential_ref: str | None = None,
) -> dict:
    now = datetime.now(timezone.utc)
    return {
        "batch_connector_id": connector_id,
        "env_id": "a0000000-0000-0000-0000-000000000001",
        "name": name,
        "batch_connector_type": connector_type,
        "credential_ref": credential_ref,
        "validation_status": "not_validated",
        "status": "active",
        "created_at": now,
        "updated_at": now,
    }


def test_rdbms_connector_update_uses_explicit_connector_id(monkeypatch):
    connector_id = "b0000000-0000-0000-0000-000000000001"
    env_id = "a0000000-0000-0000-0000-000000000001"
    existing = {
        "batch_connector_id": connector_id,
        "batch_connector_type": "rdbms",
        "credential_ref": "projects/p/secrets/rdbms/versions/latest",
    }
    fake_db = FakeDbConn([[existing, None], []])
    response = BatchRdbmsConnectorResponse(
        **_connector_record(
            connector_id=connector_id,
            connector_type="rdbms",
            name="orders-renamed",
            credential_ref=existing["credential_ref"],
        ),
        db_type="postgres",
        jdbc_url="jdbc:postgresql://db.example.com:5432/orders",
        connection_mode="direct",
        control_plane_auth_mode="oidc_role",
    )

    monkeypatch.setattr(main_module, "get_db_connection", lambda: fake_db)
    monkeypatch.setattr(main_module, "release_db_connection", lambda conn: None)
    monkeypatch.setattr(main_module, "_resolve_gcp_project_id", lambda: "")
    monkeypatch.setattr(main_module, "_resolve_batch_jdbc_driver", lambda db_type: ("driver", "gs://driver.jar"))
    monkeypatch.setattr(main_module, "_resolve_managed_jump_bastion_id", lambda **kwargs: None)
    monkeypatch.setattr(main_module, "_resolve_batch_control_plane_role_arn", lambda value=None: value or "")
    monkeypatch.setattr(main_module, "_audit", lambda *args, **kwargs: None)
    monkeypatch.setattr(main_module, "_load_batch_connector_detail", lambda conn, value: response)

    result = main_module.create_rdbms_connector(
        BatchRdbmsConnectorRequest(
            batch_connector_id=connector_id,
            env_id=env_id,
            name="orders-renamed",
            db_type="postgres",
            jdbc_url="jdbc:postgresql://db.example.com:5432/orders",
            connection_mode="direct",
        ),
        {"email": "tester@example.com"},
    )

    assert result.batch_connector_id == connector_id
    update_sql, update_params = fake_db.cursors[1].executed[0]
    assert "UPDATE batch_connectors" in update_sql
    assert update_params[-1] == connector_id


def test_google_sheets_connector_reuses_name_or_spreadsheet_identity(monkeypatch):
    connector_id = "b0000000-0000-0000-0000-000000000002"
    env_id = "a0000000-0000-0000-0000-000000000001"
    existing = {
        "batch_connector_id": connector_id,
        "batch_connector_type": "google_sheets",
        "credential_ref": "projects/p/secrets/workspace/versions/latest",
    }
    record = _connector_record(
        connector_id=connector_id,
        connector_type="google_sheets",
        name="finance-sheet",
        credential_ref=existing["credential_ref"],
    )
    fake_db = FakeDbConn([[], [existing], [], [record]])
    sheets_client = type("SheetsClientStub", (), {"discover_sheets": lambda self, value: {"sheets": []}})()

    monkeypatch.setattr(main_module, "get_db_connection", lambda: fake_db)
    monkeypatch.setattr(main_module, "release_db_connection", lambda conn: None)
    monkeypatch.setattr(main_module, "_resolve_workspace_runtime_config", lambda env: {"credential_ref": ""})
    monkeypatch.setattr(main_module, "_get_sheets_client", lambda: sheets_client)

    result = main_module.create_google_sheets_connector(
        BatchGoogleSheetsConnectorRequest(
            env_id=env_id,
            name="finance-sheet",
            spreadsheet_id="https://docs.google.com/spreadsheets/d/abcdefghijklmnopqrstuvwxyz1234567890/edit",
        ),
        {"email": "tester@example.com"},
    )

    assert result.batch_connector_id == connector_id
    executed_sql = " ".join(sql for cursor in fake_db.cursors for sql, _ in cursor.executed)
    assert "UPDATE batch_connectors" in executed_sql
    assert "ON CONFLICT (batch_connector_id) DO UPDATE" in executed_sql


def test_google_drive_connector_reuses_name_or_folder_identity(monkeypatch):
    connector_id = "b0000000-0000-0000-0000-000000000003"
    env_id = "a0000000-0000-0000-0000-000000000001"
    existing = {
        "batch_connector_id": connector_id,
        "batch_connector_type": "google_drive",
        "credential_ref": "projects/p/secrets/workspace/versions/latest",
    }
    record = _connector_record(
        connector_id=connector_id,
        connector_type="google_drive",
        name="finance-drive",
        credential_ref=existing["credential_ref"],
    )
    fake_db = FakeDbConn([[], [existing], [], [record]])

    monkeypatch.setattr(main_module, "get_db_connection", lambda: fake_db)
    monkeypatch.setattr(main_module, "release_db_connection", lambda conn: None)
    monkeypatch.setattr(main_module, "_resolve_workspace_runtime_config", lambda env: {"credential_ref": ""})

    result = main_module.create_google_drive_connector(
        BatchGoogleDriveConnectorRequest(
            env_id=env_id,
            name="finance-drive",
            folder_id="https://drive.google.com/drive/folders/abcdefghijklmnopqrstuvwxyz1234567890",
        ),
        {"email": "tester@example.com"},
    )

    assert result.batch_connector_id == connector_id
    executed_sql = " ".join(sql for cursor in fake_db.cursors for sql, _ in cursor.executed)
    assert "UPDATE batch_connectors" in executed_sql
    assert "ON CONFLICT (batch_connector_id) DO UPDATE" in executed_sql


def test_cleanup_stale_resume_scheduler_deletes_old_scheduler(monkeypatch):
    captured = {}

    def fake_destroy_step(*, step, cmd, not_found_ok=True):
        captured["step"] = step
        captured["cmd"] = cmd
        captured["not_found_ok"] = not_found_ok
        return {"ok": True, "step": step, "cmd": cmd}

    monkeypatch.setattr(main_module, "_run_gcloud_destroy_step", fake_destroy_step)

    result = main_module._cleanup_stale_resume_scheduler(
        deployment_details={
            "project_id": "proj-123",
            "effective_location": "asia-south1",
            "scheduler": {"scheduler_job_name": "new-scheduler"},
        },
        resume_ctx={
            "scheduler_job_name": "old-scheduler",
        },
    )

    assert result["ok"] is True
    assert result["old_scheduler_job_name"] == "old-scheduler"
    assert result["new_scheduler_job_name"] == "new-scheduler"
    assert captured["step"] == "stale_scheduler_delete"
    assert captured["cmd"] == [
        "gcloud", "scheduler", "jobs", "delete", "old-scheduler",
        "--location=asia-south1", "--project=proj-123", "--quiet",
    ]


def test_cleanup_stale_resume_scheduler_skips_when_scheduler_is_reused(monkeypatch):
    def fail_destroy_step(**kwargs):
        raise AssertionError("scheduler cleanup should not run")

    monkeypatch.setattr(main_module, "_run_gcloud_destroy_step", fail_destroy_step)

    result = main_module._cleanup_stale_resume_scheduler(
        deployment_details={
            "project_id": "proj-123",
            "effective_location": "asia-south1",
            "scheduler": {"scheduler_job_name": "same-scheduler"},
        },
        resume_ctx={
            "scheduler_job_name": "same-scheduler",
        },
    )

    assert result is None


def test_health_endpoint():
    client = TestClient(app)
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_dashboard_activity_escapes_literal_like_wildcards(monkeypatch):
    fake_db = FakeDbConn([[]])
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_db)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}

    try:
        response = TestClient(app).get(
            "/api/v1/dashboard/activity",
            params={
                "limit": 25,
                "pipeline_type": "batch",
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    sql, params = fake_db.cursors[0].executed[0]
    assert "LIKE '%%failed'" in sql
    assert "LIKE '%%completed'" in sql
    assert "LIKE '%%started'" in sql
    assert params == [
        "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        "batch",
        "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        "batch",
        "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        "batch",
        "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        "batch",
        25,
    ]


def test_validate_source_sqs_endpoint(monkeypatch):
    monkeypatch.setattr(
        "app.main.validate_sqs_queue",
        lambda **kwargs: {"queue_url": "u", "queue_arn": "a", "approx_messages": "1"},
    )
    client = TestClient(app)
    response = client.post(
        "/api/v1/validate/source/sqs",
        json={
            "aws_region": "us-east-1",
            "sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
            "aws_access_key_id": "x",
            "aws_secret_access_key": "y",
        },
    )
    assert response.status_code == 200
    assert response.json()["ok"] is True


def test_batch_jump_host_cloud_init_creates_ssh_dir_before_authorized_keys():
    user_data = _build_cloud_init_user_data(username="ec2-user", public_key="ssh-rsa AAAATEST")

    assert user_data.index("mkdir -p /home/ec2-user/.ssh") < user_data.index(
        "path: /home/ec2-user/.ssh/authorized_keys"
    )
    assert "chmod 600 /home/ec2-user/.ssh/authorized_keys" in user_data


def test_rotate_jump_host_ssh_key_writes_new_secret_version(monkeypatch):
    calls = {}
    fake_db = FakeDbConn([[]])
    existing_ref = "projects/proj-123/secrets/existing-jump-key/versions/latest"

    monkeypatch.setattr(
        "app.main.generate_jump_host_ssh_keypair",
        lambda: ("PRIVATE KEY PEM", "ssh-rsa PUBLICKEY"),
    )

    def fake_upsert_secret(**kwargs):
        calls["upsert"] = kwargs

    monkeypatch.setattr("app.main.upsert_secret", fake_upsert_secret)

    secret_ref, public_key = main_module._rotate_jump_host_ssh_key(
        fake_db,
        jump_host_id="1272df12-6ebd-43a0-ae08-19f897c2f6dd",
        record={
            "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
            "name": "managed-app-db",
            "private_key_secret_ref": existing_ref,
        },
        project_id="proj-123",
    )

    assert public_key == "ssh-rsa PUBLICKEY"
    assert secret_ref == existing_ref
    assert calls["upsert"] == {
        "secret_id": "existing-jump-key",
        "value": "PRIVATE KEY PEM",
        "gcp_project_id": "proj-123",
    }
    assert fake_db.commits == 1
    assert fake_db.cursors[0].executed[0][1] == (
        existing_ref,
        "1272df12-6ebd-43a0-ae08-19f897c2f6dd",
    )


def test_create_deployment_happy_path(monkeypatch):
    def fake_resolve_secret(*, plain_value=None, secret_id=None, default_secret_id=None, **kwargs):
        return (plain_value or "resolved", secret_id or default_secret_id)

    outputs = {
        "cloudsql_private_ip": "10.1.2.3",
        "scheduler_job_name": "scheduler-a",
        "orchestrator_service_name": "orchestrator-a",
        "orchestrator_url": "https://orch",
    }

    monkeypatch.setattr("app.main._resolve_or_upsert_secret", fake_resolve_secret)
    monkeypatch.setattr("app.main.generate_runtime_tfvars", lambda req, **kwargs: {"k": "v"})
    monkeypatch.setattr("app.main.write_runtime_tfvars", lambda values, dep_id: "runtime.tfvars")
    monkeypatch.setattr("app.main.create_function_zip", lambda: None)
    monkeypatch.setattr("app.main.run_terraform", lambda path: None)
    monkeypatch.setattr("app.main.run_test_gate", lambda checkpoint: {"ok": True, "checkpoint": checkpoint})
    monkeypatch.setattr("app.main.read_terraform_output", lambda name: outputs.get(name))
    monkeypatch.setattr("app.main.get_connection", lambda **kwargs: DummyConn())
    monkeypatch.setattr("app.main.trigger_first_run_and_resume_scheduler", lambda **kwargs: None)
    monkeypatch.setattr(
        "app.main.run_post_deploy_checks",
        lambda ctx: {"ok": True, "checks": [], "failed_checks": []},
    )
    monkeypatch.setattr("app.main._record_terraform_deployment", lambda **kwargs: None)
    monkeypatch.setenv("TERRAFORM_DEPLOYER_MEMBER", "serviceAccount:tf@p1.iam.gserviceaccount.com")

    client = TestClient(app)
    response = client.post(
        "/api/v1/deployments",
        json={
            "deployment_id": "dep-123",
            "project_id": "p1",
            "region": "us-central1",
            "location": "us-central1",
            "source_bucket_name": "bucket-1",
            "aws_region": "us-east-1",
            "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
            "aws_access_key_id": "AKIA",
            "aws_secret_access_key": "SECRET",
            "created_by": "tester@example.com",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "RUNNING"
    assert body["stage"] == "QUEUED"
    assert body["details"]["requested_region"] == "us-central1"
    assert body["details"]["effective_region"] == "us-central1"


def test_redeploy_failed_streaming_deployment_uses_snapshot(monkeypatch):
    snapshot = {
        "deployment_id": "dep-123",
        "project_id": "p1",
        "region": "us-central1",
        "location": "us-central1",
        "source_bucket_name": "bucket-1",
        "aws_region": "us-east-1",
        "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
        "runtime_mode": "dataflow",
        "auth_method": "access_key",
        "aws_access_key_secret_id": "aws-key-secret",
        "aws_secret_access_key_secret_id": "aws-secret-secret",
        "bq_dataset_id": "events",
        "bq_table_id": "raw_events",
        "created_by": "original@example.com",
    }
    main_module._STATUS_STORE["dep-123"] = main_module.DeploymentStatus(
        deployment_id="dep-123",
        status="FAILED",
        stage="FAILED",
        details={"pipeline_type": "streaming", "deployment_request": snapshot},
    )
    captured = {}

    def fake_create_deployment(req):
        captured["req"] = req
        return main_module.DeploymentStatus(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="QUEUED",
            details={"created_by": req.created_by},
        )

    monkeypatch.setattr(main_module, "create_deployment", fake_create_deployment)
    monkeypatch.setattr(
        main_module,
        "get_deployment",
        lambda deployment_id: main_module._STATUS_STORE[deployment_id].model_dump(),
    )
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "redeployer@example.com"}
    try:
        response = TestClient(app).post(
            "/api/v1/deployments/dep-123/redeploy",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()
        main_module._STATUS_STORE.pop("dep-123", None)

    assert response.status_code == 200
    assert response.json()["stage"] == "QUEUED"
    assert captured["req"].deployment_id == "dep-123"
    assert captured["req"].aws_sqs_queue_url == snapshot["aws_sqs_queue_url"]
    assert captured["req"].bq_dataset_id == "events"
    assert captured["req"].aws_access_key_secret_id == "aws-key-secret"
    assert captured["req"].created_by == "redeployer@example.com"


def test_redeploy_succeeded_streaming_deployment_uses_same_deployment_and_pipeline(monkeypatch):
    snapshot = {
        "deployment_id": "dep-succeeded",
        "project_id": "p1",
        "pipeline_id": "11111111-2222-3333-4444-555555555555",
        "region": "us-central1",
        "location": "us-central1",
        "source_bucket_name": "bucket-1",
        "aws_region": "us-east-1",
        "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
        "runtime_mode": "dataflow",
        "auth_method": "oidc",
        "aws_oidc_role_arn": "arn:aws:iam::123:role/streaming",
        "bq_dataset_id": "events",
        "bq_table_id": "raw_events",
        "scheduler_job_name": "streaming-job",
        "created_by": "original@example.com",
    }
    main_module._STATUS_STORE["dep-succeeded"] = main_module.DeploymentStatus(
        deployment_id="dep-succeeded",
        status="SUCCEEDED",
        stage="COMPLETED",
        details={"pipeline_type": "streaming", "deployment_request": snapshot},
    )
    captured = {}

    def fake_create_deployment(req):
        captured["req"] = req
        return main_module.DeploymentStatus(
            deployment_id=req.deployment_id,
            status="RUNNING",
            stage="QUEUED",
            details={"pipeline_id": req.pipeline_id},
        )

    monkeypatch.setattr(main_module, "create_deployment", fake_create_deployment)
    monkeypatch.setattr(
        main_module,
        "get_deployment",
        lambda deployment_id: main_module._STATUS_STORE[deployment_id].model_dump(),
    )
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "redeployer@example.com"}
    try:
        response = TestClient(app).post(
            "/api/v1/deployments/dep-succeeded/redeploy",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()
        main_module._STATUS_STORE.pop("dep-succeeded", None)

    assert response.status_code == 200
    assert response.json()["stage"] == "QUEUED"
    assert captured["req"].deployment_id == "dep-succeeded"
    assert captured["req"].pipeline_id == "11111111-2222-3333-4444-555555555555"
    assert captured["req"].scheduler_job_name == "streaming-job"
    assert captured["req"].created_by == "redeployer@example.com"


def test_redeploy_rejects_running_deployment(monkeypatch):
    snapshot = {
        "deployment_id": "dep-running",
        "project_id": "p1",
        "region": "us-central1",
        "location": "us-central1",
        "source_bucket_name": "bucket-1",
        "aws_region": "us-east-1",
        "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
    }
    main_module._STATUS_STORE["dep-running"] = main_module.DeploymentStatus(
        deployment_id="dep-running",
        status="RUNNING",
        stage="TERRAFORM_APPLY",
        details={"pipeline_type": "streaming", "deployment_request": snapshot},
    )
    monkeypatch.setattr(
        main_module,
        "get_deployment",
        lambda deployment_id: main_module._STATUS_STORE[deployment_id].model_dump(),
    )
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        response = TestClient(app).post(
            "/api/v1/deployments/dep-running/redeploy",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()
        main_module._STATUS_STORE.pop("dep-running", None)

    assert response.status_code == 400
    assert "failed or succeeded deployments" in response.json()["detail"]


def test_redeploy_requires_deployment_request_snapshot(monkeypatch):
    main_module._STATUS_STORE["dep-missing-snapshot"] = main_module.DeploymentStatus(
        deployment_id="dep-missing-snapshot",
        status="FAILED",
        stage="FAILED",
        details={"pipeline_type": "streaming"},
    )
    monkeypatch.setattr(
        main_module,
        "get_deployment",
        lambda deployment_id: main_module._STATUS_STORE[deployment_id].model_dump(),
    )
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        response = TestClient(app).post(
            "/api/v1/deployments/dep-missing-snapshot/redeploy",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()
        main_module._STATUS_STORE.pop("dep-missing-snapshot", None)

    assert response.status_code == 400
    assert "deployment_request" in response.json()["detail"]


def test_create_deployment_uses_request_terraform_deployer_member_when_env_missing(monkeypatch):
    def fake_resolve_secret(*, plain_value=None, secret_id=None, default_secret_id=None, **kwargs):
        return (plain_value or "resolved", secret_id or default_secret_id)

    outputs = {
        "cloudsql_private_ip": "10.1.2.3",
        "scheduler_job_name": "scheduler-a",
        "orchestrator_service_name": "orchestrator-a",
        "orchestrator_url": "https://orch",
    }

    monkeypatch.setattr("app.main._resolve_or_upsert_secret", fake_resolve_secret)
    monkeypatch.setattr("app.main.generate_runtime_tfvars", lambda req, **kwargs: {"k": "v"})
    monkeypatch.setattr("app.main.write_runtime_tfvars", lambda values, dep_id: "runtime.tfvars")
    monkeypatch.setattr("app.main.create_function_zip", lambda: None)
    monkeypatch.setattr("app.main.run_terraform", lambda path: None)
    monkeypatch.setattr("app.main.run_test_gate", lambda checkpoint: {"ok": True, "checkpoint": checkpoint})
    monkeypatch.setattr("app.main.read_terraform_output", lambda name: outputs.get(name))
    monkeypatch.setattr("app.main.get_connection", lambda **kwargs: DummyConn())
    monkeypatch.setattr("app.main.trigger_first_run_and_resume_scheduler", lambda **kwargs: None)
    monkeypatch.setattr(
        "app.main.run_post_deploy_checks",
        lambda ctx: {"ok": True, "checks": [], "failed_checks": []},
    )
    monkeypatch.setattr("app.main._record_terraform_deployment", lambda **kwargs: None)
    monkeypatch.delenv("TERRAFORM_DEPLOYER_MEMBER", raising=False)

    client = TestClient(app)
    response = client.post(
        "/api/v1/deployments",
        json={
            "deployment_id": "dep-124",
            "project_id": "p1",
            "region": "us-central1",
            "location": "us-central1",
            "terraform_deployer_member": "serviceAccount:tf@p1.iam.gserviceaccount.com",
            "source_bucket_name": "bucket-1",
            "aws_region": "us-east-1",
            "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
            "aws_access_key_id": "AKIA",
            "aws_secret_access_key": "SECRET",
            "created_by": "tester@example.com",
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "RUNNING"
    assert body["stage"] == "QUEUED"
    assert body["details"]["requested_region"] == "us-central1"
    assert body["details"]["effective_region"] == "us-central1"


def test_validate_sinks_endpoint(monkeypatch):
    monkeypatch.setattr("app.main.validate_pubsub_topic", lambda project_id, topic_id: f"projects/{project_id}/topics/{topic_id}")
    monkeypatch.setattr("app.main.validate_bq_table", lambda p, d, t: f"{p}.{d}.{t}")
    client = TestClient(app)
    response = client.post(
        "/api/v1/validate/sinks",
        json={
            "pubsub": {"gcp_project_id": "p1", "topic_id": "t1"},
            "bigquery": {"bq_project_id": "p1", "dataset_id": "d1", "table_id": "t1"},
        },
    )
    assert response.status_code == 200
    assert response.json()["ok"] is True


def test_validate_source_db_accepts_plain_password(monkeypatch):
    captured = {}

    def fake_validate_db_source(**kwargs):
        captured.update(kwargs)
        return {"valid": True, "message": "ok"}

    monkeypatch.setattr("app.main._resolve_gcp_project_id", lambda *args, **kwargs: "")
    monkeypatch.setattr("app.main.validate_db_source", fake_validate_db_source)

    result = main_module.validate_source_db(
        DbSourceValidationRequest(
            env_id="a1b2c3d4-0000-0000-0000-000000000001",
            db_type="postgres",
            jdbc_url="jdbc:postgresql://127.0.0.1:5432/app_db",
            username="dbadmin",
            password="plain-secret",
            connection_mode="direct",
        ),
        _={},
    )

    assert result["valid"] is True
    assert captured["password"] == "plain-secret"
    assert captured["username"] == "dbadmin"


def test_validate_source_db_ensures_managed_jump_host_for_ssh_tunnel(monkeypatch):
    fake_db = FakeDbConn([[]])
    captured = {}

    def fake_resolve_managed_jump_bastion_id(**kwargs):
        captured.update(kwargs)
        return "jump-host-1"

    monkeypatch.setattr("app.main._resolve_gcp_project_id", lambda *args, **kwargs: "proj-123")
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_db)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr("app.main._resolve_plain_or_secret", lambda **kwargs: "secret-pass")
    monkeypatch.setattr("app.main._resolve_managed_jump_bastion_id", fake_resolve_managed_jump_bastion_id)
    monkeypatch.setattr("app.main._resolve_jump_host_cfg", lambda **kwargs: "jump-cfg")
    monkeypatch.setattr(
        "app.main.validate_db_source",
        lambda **kwargs: {"valid": True, "jump_host_cfg": kwargs["jump_host_cfg"]},
    )

    result = main_module.validate_source_db(
        DbSourceValidationRequest(
            env_id="a1b2c3d4-0000-0000-0000-000000000001",
            db_type="postgres",
            jdbc_url="jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
            username="dbadmin",
            secret_ref="batch-rds-db-password",
            connection_mode="ssh_tunnel",
            network_region="ap-south-1",
        ),
        _={},
    )

    assert result["valid"] is True
    assert result["jump_host_cfg"] == "jump-cfg"
    assert captured["env_id"] == "a1b2c3d4-0000-0000-0000-000000000001"
    assert captured["network_region"] == "ap-south-1"
    assert captured["project_id"] == "proj-123"


def test_resolve_managed_jump_host_defaults_infers_rds_defaults(monkeypatch):
    def fake_resolve_managed_jump_host_setting(**kwargs):
        if kwargs["runtime_key"] == "batch_jump_host_subnet_id":
            return "subnet-123"
        if kwargs["runtime_key"] == "batch_jump_host_security_group_id":
            return "sg-123"
        return kwargs.get("default", "") or ""

    monkeypatch.setattr(
        "app.main._resolve_managed_jump_host_setting",
        fake_resolve_managed_jump_host_setting,
    )
    monkeypatch.setattr("app.main._resolve_batch_control_plane_role_arn", lambda value=None: value or "arn:aws:iam::123456789012:role/test")

    result = main_module._resolve_managed_jump_host_defaults(
        env_id="a1b2c3d4-0000-0000-0000-000000000001",
        jdbc_url="jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
    )

    assert result["network_provider"] == "aws"
    assert result["network_region"] == "ap-south-1"
    assert result["username"] == "ec2-user"
    assert result["instance_type"] == "t3.small"


def test_resolve_managed_jump_host_defaults_falls_back_to_batch_rds_oidc_role(monkeypatch):
    batch_rds_role = "arn:aws:iam::123456789012:role/batch-rds-oidc"
    platform_values = {
        "batch_jump_host_subnet_id": "subnet-123",
        "batch_jump_host_security_group_id": "sg-123",
    }

    monkeypatch.setattr("app.main._resolve_control_plane_runtime_config_value", lambda **kwargs: "")
    monkeypatch.setattr("app.main._get_platform_config_value", lambda key: platform_values.get(key, ""))
    monkeypatch.setattr("app.main._resolve_batch_control_plane_role_arn", lambda value=None: batch_rds_role)

    result = main_module._resolve_managed_jump_host_defaults(
        env_id="a1b2c3d4-0000-0000-0000-000000000001",
        jdbc_url="jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
    )

    assert result["control_plane_role_arn"] == batch_rds_role


def test_managed_bastion_identity_ignores_database_name():
    first = main_module._build_managed_bastion_identity(
        jdbc_url="jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
        db_name="app_db",
        network_region="ap-south-1",
    )
    second = main_module._build_managed_bastion_identity(
        jdbc_url="jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/customer_db",
        db_name="customer_db",
        network_region="ap-south-1",
    )

    assert first["jump_host_name"] == second["jump_host_name"]


def test_ensure_managed_jump_host_record_reuses_by_rds_host_not_logical_name(monkeypatch):
    fake_conn = FakeDbConn([[("1272df12-6ebd-43a0-ae08-19f897c2f6dd",)]])
    loaded_record = {
        "jump_host_id": "1272df12-6ebd-43a0-ae08-19f897c2f6dd",
        "name": "managed-existing-db",
    }

    monkeypatch.setattr(
        "app.main._resolve_managed_jump_host_defaults",
        lambda **kwargs: {
            "network_provider": "aws",
            "network_region": "ap-south-1",
            "network_account_id": "",
            "control_plane_role_arn": "arn:aws:iam::123456789012:role/test",
            "username": "ec2-user",
            "instance_type": "t3.small",
            "vpc_id": "vpc-123",
            "subnet_id": "subnet-123",
            "security_group_id": "sg-123",
        },
    )
    monkeypatch.setattr("app.main.load_jump_host_record", lambda db_conn, jump_host_id: loaded_record)

    record = main_module._ensure_managed_jump_host_record(
        db_conn=fake_conn,
        env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
        jdbc_url="jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/customer_db",
        db_name="customer_db",
        project_id="proj-123",
    )

    query_params = fake_conn.cursors[0].executed[0][1]
    assert record == loaded_record
    assert "managed-customer-db" not in query_params
    assert "%targeting batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:%" in query_params


def test_ensure_managed_jump_host_reports_missing_environment(monkeypatch):
    fake_conn = FakeDbConn([[]])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/batch/jump-hosts/ensure-managed",
            headers={"Authorization": "Bearer test"},
            json={
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "db_type": "postgres",
                "jdbc_url": "jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
                "username": "dbadmin",
                "secret_ref": "batch-rds-db-password",
                "connection_mode": "ssh_tunnel",
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 422
    assert "not synced in the control-plane database" in response.json()["detail"]


def test_bootstrap_managed_jump_host_network_persists_defaults(monkeypatch):
    fake_conn = FakeDbConn([[("dev",)]])
    captured = {}

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr("app.main._resolve_batch_control_plane_role_arn", lambda value=None: value or "arn:aws:iam::123456789012:role/test")
    monkeypatch.setattr(
        "app.main._resolve_managed_jump_host_setting",
        lambda **kwargs: kwargs.get("default", "") or "",
    )
    monkeypatch.setattr(
        "app.main.bootstrap_managed_jump_host_network",
        lambda **kwargs: {
            "env_id": kwargs["env_id"],
            "network_provider": "aws",
            "network_region": kwargs["network_region"],
            "control_plane_role_arn": kwargs["control_plane_role_arn"],
            "vpc_id": kwargs["vpc_id"],
            "subnet_id": "subnet-123",
            "subnet_cidr": "10.0.10.0/27",
            "subnet_name": "extfr-batch-bastion-dev-public",
            "security_group_id": "sg-123",
            "security_group_name": "extfr-batch-bastion-dev-sg",
            "allowed_ssh_cidrs": ["10.0.0.0/24"],
            "available_ip_address_count": 27,
            "igw_id": "igw-123",
            "created_subnet": True,
            "created_security_group": True,
        },
    )
    monkeypatch.setattr(
        "app.main._upsert_platform_config_rows",
        lambda db_conn, **kwargs: captured.update(kwargs),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/batch/jump-hosts/bootstrap-managed-network",
            headers={"Authorization": "Bearer test"},
            json={
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "network_region": "ap-south-1",
                "vpc_id": "vpc-123",
                "allowed_ssh_cidrs": ["10.0.0.0/24"],
                "min_available_ip_count": 16,
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    body = response.json()
    assert body["subnet_id"] == "subnet-123"
    assert body["security_group_id"] == "sg-123"
    assert body["available_ip_address_count"] == 27
    assert "batch_jump_host_subnet_id" in body["persisted_config_keys"]
    assert captured["env_id"] == "237e1ef1-fa17-5406-ba96-37fe00509ba5"
    assert captured["values"]["batch_jump_host_subnet_id"][0] == "subnet-123"
    assert captured["values"]["batch_jump_host_security_group_id"][0] == "sg-123"
    assert fake_conn.commits >= 1


def test_bootstrap_managed_jump_host_network_falls_back_to_batch_rds_oidc_role(monkeypatch):
    fake_conn = FakeDbConn([[("dev",)]])
    batch_rds_role = "arn:aws:iam::123456789012:role/batch-rds-oidc"
    captured = {}

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr("app.main._resolve_batch_control_plane_role_arn", lambda value=None: batch_rds_role)
    monkeypatch.setattr(
        "app.main._resolve_managed_jump_host_setting",
        lambda **kwargs: kwargs.get("default", "") or "",
    )
    monkeypatch.setattr(
        "app.main.bootstrap_managed_jump_host_network",
        lambda **kwargs: captured.update(kwargs) or {
            "env_id": kwargs["env_id"],
            "network_provider": "aws",
            "network_region": kwargs["network_region"],
            "control_plane_role_arn": kwargs["control_plane_role_arn"],
            "vpc_id": kwargs["vpc_id"],
            "subnet_id": "subnet-123",
            "subnet_cidr": "10.0.10.0/27",
            "subnet_name": "extfr-batch-bastion-dev-public",
            "security_group_id": "sg-123",
            "security_group_name": "extfr-batch-bastion-dev-sg",
            "allowed_ssh_cidrs": ["10.0.0.0/24"],
            "available_ip_address_count": 27,
            "igw_id": "igw-123",
            "created_subnet": True,
            "created_security_group": True,
        },
    )
    monkeypatch.setattr("app.main._upsert_platform_config_rows", lambda *args, **kwargs: None)

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/batch/jump-hosts/bootstrap-managed-network",
            headers={"Authorization": "Bearer test"},
            json={
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "network_region": "ap-south-1",
                "vpc_id": "vpc-123",
                "allowed_ssh_cidrs": ["10.0.0.0/24"],
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert captured["control_plane_role_arn"] == batch_rds_role


def test_bootstrap_managed_jump_host_network_requires_vpc_id(monkeypatch):
    fake_conn = FakeDbConn([[("dev",)]])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr("app.main._resolve_batch_control_plane_role_arn", lambda value=None: value or "arn:aws:iam::123456789012:role/test")
    monkeypatch.setattr(
        "app.main._resolve_managed_jump_host_setting",
        lambda **kwargs: kwargs.get("default", "") or "",
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/batch/jump-hosts/bootstrap-managed-network",
            headers={"Authorization": "Bearer test"},
            json={
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "network_region": "ap-south-1",
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 422
    assert response.json()["detail"] == "Missing managed bastion VPC ID"


def test_resolve_saved_batch_connection_runtime_backfills_managed_jump_host(monkeypatch):
    fake_db = FakeDbConn([
        [(
            "conn-1",
            "a1b2c3d4-0000-0000-0000-000000000001",
            "postgres",
            "jdbc:postgresql://batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432/app_db",
            "dbadmin",
            "batch-rds-db-password",
            "ssh_tunnel",
            None,
            None,
            22,
            None,
            "aws",
            "ap-south-1",
            None,
            None,
            None,
            None,
            None,
            15,
            30,
        )],
    ])
    captured = {}

    monkeypatch.setattr("app.main._resolve_gcp_project_id", lambda *args, **kwargs: "proj-123")
    monkeypatch.setattr("app.main._resolve_plain_or_secret", lambda **kwargs: "secret-pass")
    monkeypatch.setattr(
        "app.main._resolve_managed_jump_bastion_id",
        lambda **kwargs: captured.update(kwargs) or "jump-host-1",
    )
    monkeypatch.setattr("app.main._resolve_jump_host_cfg", lambda **kwargs: "jump-cfg")

    result = main_module._resolve_saved_batch_connection_runtime(fake_db, connection_id="conn-1")

    assert result["connection_mode"] == "ssh_tunnel"
    assert result["jump_host_cfg"] == "jump-cfg"
    assert captured["connection_id"] == "conn-1"
    assert captured["network_region"] == "ap-south-1"
    assert captured["jump_bastion_id"] is None


def test_create_batch_connection_upserts_password_secret(monkeypatch):
    fake_db = FakeDbConn([
        [],
        [],
        [],
        [(False,)],
        [(
            "conn-1",
            "a1b2c3d4-0000-0000-0000-000000000001",
            "orders-rds",
            "postgres",
            "jdbc:postgresql://127.0.0.1:5432/app_db",
            "direct",
            None,
            None,
            None,
            "oidc_role",
            None,
            None,
            None,
            22,
            None,
            None,
            None,
            None,
            15,
            30,
            None,
            "active",
            False,
            datetime.now(timezone.utc),
        )],
    ])
    captured_secret = {}

    def fake_resolve_or_upsert_secret(**kwargs):
        captured_secret.update(kwargs)
        return kwargs["plain_value"], "batch-conn-secret"

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_db)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr("app.main._resolve_gcp_project_id", lambda *args, **kwargs: "proj-123")
    monkeypatch.setattr("app.main._resolve_or_upsert_secret", fake_resolve_or_upsert_secret)
    monkeypatch.setattr("app.main._resolve_batch_control_plane_role_arn", lambda value=None: value)

    response = Response()
    result = main_module.create_batch_connection(
        BatchConnectionRequest(
            env_id="a1b2c3d4-0000-0000-0000-000000000001",
            name="orders-rds",
            db_type="postgres",
            jdbc_url="jdbc:postgresql://127.0.0.1:5432/app_db",
            username="dbadmin",
            password="plain-secret",
            connection_mode="direct",
        ),
        response=response,
    )

    assert response.status_code == 201
    assert fake_db.commits == 1
    assert captured_secret["default_secret_id"].startswith("batch-orders-rds-")
    assert json.loads(captured_secret["plain_value"]) == {
        "username": "dbadmin",
        "password": "plain-secret",
    }
    update_sql, update_params = fake_db.cursors[2].executed[0]
    assert "UPDATE batch_connection" in update_sql
    assert update_params[0] == "projects/proj-123/secrets/batch-conn-secret/versions/latest"
    assert result.connection_id


def test_build_secret_version_ref_strips_components():
    assert (
        main_module._build_secret_version_ref(" proj-123 ", " batch-conn-secret ")
        == "projects/proj-123/secrets/batch-conn-secret/versions/latest"
    )


def test_ensure_bucket_endpoint(monkeypatch):
    monkeypatch.setattr(
        "app.main.ensure_source_bucket",
        lambda **kwargs: {"bucket_name": "b1", "created": True},
    )
    client = TestClient(app)
    response = client.post(
        "/api/v1/storage/buckets/ensure",
        json={"project_id": "p1", "location": "us-central1", "bucket_name": "b1", "prefix": "x"},
    )
    assert response.status_code == 200
    assert response.json()["bucket_name"] == "b1"


def test_get_project_buckets_endpoint(monkeypatch):
    monkeypatch.setattr(
        "app.main.list_project_buckets",
        lambda **kwargs: [
            {"name": "b1", "location": "US", "storage_class": "STANDARD"},
            {"name": "b2", "location": "EU", "storage_class": "NEARLINE"},
        ],
    )
    client = TestClient(app)
    response = client.get("/api/v1/storage/buckets", params={"project_id": "p1"})
    assert response.status_code == 200
    body = response.json()
    assert body["project_id"] == "p1"
    assert body["count"] == 2
    assert body["buckets"][0]["name"] == "b1"


def test_apply_schema_endpoint(monkeypatch):
    monkeypatch.setattr("app.main.get_connection", lambda **kwargs: DummyConn())
    monkeypatch.setattr("app.main.apply_control_plane_schema", lambda **kwargs: {"ok": True})
    client = TestClient(app)
    response = client.post(
        "/api/v1/schema/apply",
        json={"host": "10.1.2.3", "database": "db1", "user": "u1", "password": "p1"},
    )
    assert response.status_code == 200
    assert response.json()["ok"] is True


def test_get_deployment_endpoint(monkeypatch):
    monkeypatch.setattr("app.main.get_db_connection", lambda: DummyConn())
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main.get_deployment_by_id",
        lambda db_conn, deployment_id: {"deployment_id": deployment_id, "status": "DEPLOYED"},
    )
    client = TestClient(app)
    response = client.get("/api/v1/deployments/dep-1")
    assert response.status_code == 200
    assert response.json()["deployment_id"] == "dep-1"


def test_list_deployments_endpoint(monkeypatch):
    monkeypatch.setattr(
        "app.main._load_terraform_deployments",
        lambda: {
            "deployments": {
                "dep-1": {"project_id": "p1", "status": "SUCCEEDED"},
                "dep-2": {"project_id": "p2", "status": "SUCCEEDED"},
            },
            "latest_by_project": {"p1": "dep-1", "p2": "dep-2"},
        },
    )
    client = TestClient(app)
    response = client.get("/api/v1/deployments")
    assert response.status_code == 200
    body = response.json()
    assert body["count"] == 2
    assert body["deployments"][0]["deployment_id"] == "dep-1"
    assert body["latest_by_project"]["p1"] == "dep-1"


def test_list_deployments_endpoint_with_project_filter(monkeypatch):
    monkeypatch.setattr(
        "app.main._load_terraform_deployments",
        lambda: {
            "deployments": {
                "dep-1": {"project_id": "p1", "status": "SUCCEEDED"},
                "dep-2": {"project_id": "p2", "status": "SUCCEEDED"},
            },
            "latest_by_project": {"p1": "dep-1", "p2": "dep-2"},
        },
    )
    client = TestClient(app)
    response = client.get("/api/v1/deployments", params={"project_id": "p1"})
    assert response.status_code == 200
    body = response.json()
    assert body["count"] == 1
    assert body["deployments"][0]["project_id"] == "p1"
    assert body["latest_by_project"]["p1"] == "dep-1"


def test_rollback_deployment_endpoint(monkeypatch, tmp_path: Path):
    tfvars = tmp_path / "terraform.runtime.dep-1.tfvars"
    tfvars.write_text("deploy_pipeline=true\n", encoding="utf-8")
    monkeypatch.setattr("app.main.runtime_tfvars_path", lambda deployment_id: tfvars)
    monkeypatch.setattr(
        "app.main.run_terraform_destroy",
        lambda path: {"workspace": "pipeline", "var_file": path.name, "phases": [{"phase": "pipeline-final-cleanup", "targets": []}]},
    )
    monkeypatch.setattr("app.main._record_terraform_rollback", lambda deployment_id, rollback: None)

    client = TestClient(app)
    response = client.post("/api/v1/deployments/dep-1/rollback")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "SUCCEEDED"
    assert body["stage"] == "ROLLED_BACK"
    assert body["details"]["rollback"]["workspace"] == "pipeline"


def test_streaming_pipeline_destroy_uses_gcloud(monkeypatch):
    commands = []

    class FakeProc:
        returncode = 0
        stdout = ""
        stderr = ""

    def fake_run(cmd, check=False, capture_output=True, text=True):
        commands.append(cmd)
        return FakeProc()

    monkeypatch.setattr(main_module.subprocess, "run", fake_run)

    result = main_module._destroy_streaming_pipeline_with_gcloud({
        "project_id": "p1",
        "region": "us-central1",
        "dataflow_region": "us-central1",
        "scheduler_job_name": "streaming-poller-job",
        "dataflow_job_id": "2026-05-02_01_02_03-123",
        "dataflow_job_name": "streaming-pipeline-a",
        "pubsub_subscription": "projects/p1/subscriptions/relay-sub-pipeline-a",
        "pubsub_topic": "projects/p1/topics/relay-pipeline-a",
        "dataflow_temp_location": "gs://bucket/dataflow-temp/pipeline-a",
        "dataflow_staging_location": "gs://bucket/dataflow-staging/pipeline-a",
    })

    assert result["ok"] is True
    assert result["mode"] == "gcloud"
    assert commands == [
        ["gcloud", "scheduler", "jobs", "delete", "streaming-poller-job", "--location=us-central1", "--project=p1", "--quiet"],
        ["gcloud", "dataflow", "jobs", "drain", "2026-05-02_01_02_03-123", "--region=us-central1", "--project=p1", "--quiet"],
        ["gcloud", "pubsub", "subscriptions", "delete", "relay-sub-pipeline-a", "--project=p1", "--quiet"],
        ["gcloud", "pubsub", "topics", "delete", "relay-pipeline-a", "--project=p1", "--quiet"],
        ["gcloud", "storage", "rm", "--recursive", "gs://bucket/dataflow-temp/pipeline-a/", "--project=p1"],
        ["gcloud", "storage", "rm", "--recursive", "gs://bucket/dataflow-staging/pipeline-a/", "--project=p1"],
    ]


def test_ensure_current_environment_endpoint(monkeypatch):
    fake_conn = FakeDbConn([
        [{
            "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
            "name": "dev",
            "gcp_project_id": "atg-event-streaming-platform",
            "region": "asia-south1",
            "default_network": None,
            "created_by": "tester@example.com",
            "created_at": "2026-04-16T00:00:00",
        }],
    ])
    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post("/api/v1/environments/ensure-current", headers={"Authorization": "Bearer test"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    body = response.json()
    assert body["env_id"] == "237e1ef1-fa17-5406-ba96-37fe00509ba5"
    assert body["name"] == "dev"
    assert fake_conn.commits >= 1


def test_list_environments_reads_existing_rows_without_implicit_sync(monkeypatch):
    fake_conn = FakeDbConn([
        [{
            "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
            "name": "dev",
            "gcp_project_id": "atg-event-streaming-platform",
            "region": "asia-south1",
            "default_network": None,
            "created_by": "tester@example.com",
            "created_at": "2026-04-16T00:00:00",
            "pipeline_count": 0,
        }],
    ])
    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._sync_current_environment_metadata",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("list environments should not sync")),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.get("/api/v1/environments", headers={"Authorization": "Bearer test"})
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["environments"][0]["name"] == "dev"
    assert fake_conn.commits == 0


def test_sync_current_environment_metadata_uses_canonical_env_id_for_runtime_config(monkeypatch):
    captured = {}

    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )
    monkeypatch.setattr(
        "app.main._upsert_environment_row",
        lambda *args, **kwargs: main_module.EnvironmentResponse(
            env_id="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="tester@example.com",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._read_tfvars_value", lambda *args, **kwargs: "")
    monkeypatch.setattr("app.main._resolve_composer_dags_bucket", lambda *_args, **_kwargs: "gs://composer-dags")
    monkeypatch.setattr("app.main._resolve_composer_environment_name", lambda *_args, **_kwargs: "composer-dev")
    monkeypatch.setattr("app.main.read_terraform_output", lambda *args, **kwargs: "")
    monkeypatch.setattr(
        "app.main._upsert_control_plane_runtime_config_rows",
        lambda db_conn, **kwargs: captured.update(kwargs),
    )
    monkeypatch.setattr("app.main._upsert_platform_config_rows", lambda *args, **kwargs: None)

    response = main_module._sync_current_environment_metadata(
        db_conn=object(),
        created_by="tester@example.com",
    )

    assert response.env_id == "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    assert captured["env_id"] == "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"


def test_sync_current_environment_metadata_uses_canonical_env_id_for_platform_config(monkeypatch):
    captured = {}

    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )
    monkeypatch.setattr(
        "app.main._upsert_environment_row",
        lambda *args, **kwargs: main_module.EnvironmentResponse(
            env_id="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="tester@example.com",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._read_tfvars_value", lambda *args, **kwargs: "")
    monkeypatch.setattr("app.main._resolve_composer_dags_bucket", lambda *_args, **_kwargs: "gs://composer-dags")
    monkeypatch.setattr("app.main._resolve_composer_environment_name", lambda *_args, **_kwargs: "composer-dev")
    monkeypatch.setattr("app.main.read_terraform_output", lambda *args, **kwargs: "")
    monkeypatch.setattr("app.main._upsert_control_plane_runtime_config_rows", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        "app.main._upsert_platform_config_rows",
        lambda db_conn, **kwargs: captured.update(kwargs),
    )

    response = main_module._sync_current_environment_metadata(
        db_conn=object(),
        created_by="tester@example.com",
    )

    assert response.env_id == "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"
    assert captured["env_id"] == "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"


def test_upload_control_plane_manifest_merges_existing_entries(monkeypatch, tmp_path):
    manifest_dir = tmp_path / "manifests"
    monkeypatch.setattr("app.main.CONTROL_PLANE_MANIFESTS_DIR", manifest_dir)

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        first = client.post(
            "/api/v1/control-plane/manifests",
            headers={"Authorization": "Bearer test"},
            json={
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "gcp_project_id": "atg-event-streaming-platform",
                "terraform_outputs": {
                    "api_gateway_url": "https://gw.from.outputs.example.com",
                },
                "platform_config": {
                    "api_gateway_url": {
                        "value": "https://gw.example.com",
                        "config_type": "url",
                    }
                },
            },
        )
        second = client.post(
            "/api/v1/control-plane/manifests",
            headers={"Authorization": "Bearer test"},
            json={
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "gcp_project_id": "atg-event-streaming-platform",
                "control_plane_runtime_config": {
                    "composer_dags_bucket": {
                        "value": "gs://composer-dags",
                    }
                },
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert first.status_code == 201
    assert second.status_code == 201

    saved_files = list(manifest_dir.glob("*.json"))
    assert len(saved_files) == 1
    payload = json.loads(saved_files[0].read_text(encoding="utf-8"))
    assert payload["terraform_outputs"]["api_gateway_url"] == "https://gw.from.outputs.example.com"
    assert payload["platform_config"]["api_gateway_url"]["value"] == "https://gw.example.com"
    assert payload["control_plane_runtime_config"]["composer_dags_bucket"]["value"] == "gs://composer-dags"


def test_export_current_control_plane_manifest(monkeypatch, tmp_path):
    manifest_dir = tmp_path / "manifests"
    monkeypatch.setattr("app.main.CONTROL_PLANE_MANIFESTS_DIR", manifest_dir)
    manifest_dir.mkdir(parents=True)
    manifest_path = manifest_dir / "atg-event-streaming-platform__237e1ef1-fa17-5406-ba96-37fe00509ba5.json"
    manifest_path.write_text(
        json.dumps(
            {
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "gcp_project_id": "atg-event-streaming-platform",
                "platform_config": {
                    "batch_jump_host_vpc_id": {
                        "value": "vpc-123",
                        "config_type": "resource_id",
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    fake_conn = FakeDbConn([
        [{
            "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
            "name": "dev",
            "gcp_project_id": "atg-event-streaming-platform",
            "region": "asia-south1",
            "default_network": None,
            "created_by": "tester@example.com",
            "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
        }],
    ])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.get(
            "/api/v1/control-plane/manifests/current",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert "attachment;" in response.headers["content-disposition"]
    assert response.json()["platform_config"]["batch_jump_host_vpc_id"]["value"] == "vpc-123"


def test_export_current_control_plane_manifest_falls_back_to_metadata(monkeypatch, tmp_path):
    manifest_dir = tmp_path / "manifests"
    monkeypatch.setattr("app.main.CONTROL_PLANE_MANIFESTS_DIR", manifest_dir)
    fake_conn = FakeDbConn([
        [{
            "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
            "name": "dev",
            "gcp_project_id": "atg-event-streaming-platform",
            "region": "asia-south1",
            "default_network": None,
            "created_by": "tester@example.com",
            "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
        }],
        [{
            "config_key": "api_gateway_url",
            "config_value": "https://gw.example.com",
            "config_type": "url",
            "description": "Gateway URL",
        }],
        [{
            "config_key": "composer_dags_bucket",
            "config_value": "gs://composer-dags",
            "description": "Composer DAGs bucket",
        }],
    ])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.get(
            "/api/v1/control-plane/manifests/current",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.headers["x-control-plane-manifest-source"] == "metadata"
    body = response.json()
    assert body["source"]["generated_from"] == "metadata"
    assert body["platform_config"]["api_gateway_url"]["value"] == "https://gw.example.com"
    assert body["control_plane_runtime_config"]["composer_dags_bucket"]["value"] == "gs://composer-dags"


def test_get_pipeline_contract_returns_empty_object_when_pipeline_has_no_contract(monkeypatch):
    pipeline_id = "20e4563b-0ab2-5da3-9ba1-445abaf21cc5"
    fake_conn = FakeDbConn([
        [],
        [(1,)],
    ])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        response = TestClient(app).get(
            f"/api/v1/streaming/pipelines/{pipeline_id}/contract",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.json() == {}


def test_get_pipeline_contract_still_404s_when_pipeline_is_missing(monkeypatch):
    pipeline_id = "20e4563b-0ab2-5da3-9ba1-445abaf21cc5"
    fake_conn = FakeDbConn([
        [],
        [],
    ])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        response = TestClient(app).get(
            f"/api/v1/streaming/pipelines/{pipeline_id}/contract",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 404
    assert response.json()["detail"] == "Pipeline not found"


def test_sync_current_environment_metadata_prefers_uploaded_manifest(monkeypatch):
    captured_runtime = {}
    captured_platform = {}

    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )
    monkeypatch.setattr(
        "app.main._upsert_environment_row",
        lambda *args, **kwargs: main_module.EnvironmentResponse(
            env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="tester@example.com",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._read_tfvars_value", lambda *args, **kwargs: "")
    monkeypatch.setattr("app.main._resolve_composer_dags_bucket", lambda *_args, **_kwargs: "gs://fallback-composer")
    monkeypatch.setattr("app.main._resolve_composer_environment_name", lambda *_args, **_kwargs: "composer-fallback")
    monkeypatch.setattr("app.main.read_terraform_output", lambda *args, **kwargs: "")
    monkeypatch.setattr(
        "app.main._load_control_plane_manifest",
        lambda **kwargs: {
            "platform_config": {
                "api_gateway_url": {
                    "value": "https://gw.from.manifest.example.com",
                    "config_type": "url",
                    "description": "Gateway URL from uploaded manifest",
                },
            },
            "control_plane_runtime_config": {
                "composer_dags_bucket": {
                    "value": "gs://composer-from-manifest",
                    "description": "Composer bucket from uploaded manifest",
                },
            },
        },
    )
    monkeypatch.setattr(
        "app.main._upsert_control_plane_runtime_config_rows",
        lambda db_conn, **kwargs: captured_runtime.update(kwargs),
    )
    monkeypatch.setattr(
        "app.main._upsert_platform_config_rows",
        lambda db_conn, **kwargs: captured_platform.update(kwargs),
    )

    main_module._sync_current_environment_metadata(
        db_conn=object(),
        created_by="tester@example.com",
    )

    assert captured_runtime["values"]["composer_dags_bucket"][0] == "gs://composer-from-manifest"
    assert captured_platform["values"]["api_gateway_url"][0] == "https://gw.from.manifest.example.com"
    assert captured_platform["values"]["api_gateway_url"][2] == "Gateway URL from uploaded manifest"


def test_sync_current_environment_metadata_uses_backend_stored_terraform_outputs(monkeypatch):
    captured_runtime = {}
    captured_platform = {}

    monkeypatch.setattr(
        "app.main._resolve_current_environment_defaults",
        lambda requested_env_name=None: (
            "atg-event-streaming-platform",
            "dev",
            "asia-south1",
            "237e1ef1-fa17-5406-ba96-37fe00509ba5",
        ),
    )
    monkeypatch.setattr(
        "app.main._upsert_environment_row",
        lambda *args, **kwargs: main_module.EnvironmentResponse(
            env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="tester@example.com",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._read_tfvars_value", lambda *args, **kwargs: "")
    monkeypatch.setattr(
        "app.main.read_terraform_output",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("read_terraform_output should not be used")),
    )
    monkeypatch.setattr(
        "app.main._load_control_plane_manifest",
        lambda **kwargs: {
            "terraform_outputs": {
                "composer_dags_bucket": "gs://composer-from-backend",
                "composer_environment_name": "composer-from-backend",
                "small_extractor_cf_url": "https://small-extractor.from.backend.example.com",
                "function_http_url": "https://streaming.from.backend.example.com",
                "streaming_cf_runtime_sa_email": "streaming-rt@example.com",
                "orchestrator_runtime_sa_email": "control-plane@example.com",
                "streaming_dataflow_sa_email": "streaming-dataflow@example.com",
                "api_gateway_url": "https://gateway.from.backend.example.com",
                "alerting_cf_url": "https://alerting.from.backend.example.com",
                "streaming_dataflow_flex_template_gcs_path": "gs://templates/streaming.json",
            },
        },
    )
    monkeypatch.setattr(
        "app.main._upsert_control_plane_runtime_config_rows",
        lambda db_conn, **kwargs: captured_runtime.update(kwargs),
    )
    monkeypatch.setattr(
        "app.main._upsert_platform_config_rows",
        lambda db_conn, **kwargs: captured_platform.update(kwargs),
    )

    main_module._sync_current_environment_metadata(
        db_conn=object(),
        created_by="tester@example.com",
    )

    assert captured_runtime["values"]["composer_dags_bucket"][0] == "gs://composer-from-backend"
    assert captured_runtime["values"]["small_extractor_cf_url"][0] == "https://small-extractor.from.backend.example.com"
    assert captured_platform["values"]["streaming_cf_url"][0] == "https://streaming.from.backend.example.com"
    assert captured_platform["values"]["composer_env_name"][0] == "composer-from-backend"
    assert captured_platform["values"]["api_gateway_url"][0] == "https://gateway.from.backend.example.com"
    assert (
        captured_platform["values"]["streaming_dataflow_flex_template_gcs_path"][0]
        == "gs://templates/streaming.json"
    )


def test_upsert_platform_config_uses_current_environment_env_id(monkeypatch):
    fake_conn = FakeDbConn([
        [],
        [{
            "config_key": "streaming_cf_url",
            "config_value": "https://example.com",
            "config_type": "url",
            "description": "Main streaming Cloud Function URL",
            "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
            "updated_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
        }],
    ])
    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._sync_current_environment_metadata",
        lambda db_conn, **kwargs: main_module.EnvironmentResponse(
            env_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="api",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._upsert_platform_config_manifest_entries", lambda **kwargs: None)

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/platform-config",
            headers={"Authorization": "Bearer test"},
            json={
                "config_key": "streaming_cf_url",
                "config_value": "https://example.com",
                "config_type": "url",
                "description": "Main streaming Cloud Function URL",
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 201
    insert_sql, insert_params = fake_conn.cursors[1].executed[0]
    assert "INSERT INTO platform_config" in insert_sql
    assert insert_params[0] == "cccccccc-cccc-cccc-cccc-cccccccccccc"


def test_upsert_platform_config_normalizes_legacy_config_types(monkeypatch):
    fake_conn = FakeDbConn([
        [],
        [{
            "config_key": "batch_num_workers",
            "config_value": "2",
            "config_type": "string",
            "description": "Default worker count for batch Dataflow jobs",
            "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
            "updated_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
        }],
    ])
    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._sync_current_environment_metadata",
        lambda db_conn, **kwargs: main_module.EnvironmentResponse(
            env_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="api",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._upsert_platform_config_manifest_entries", lambda **kwargs: None)

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/platform-config",
            headers={"Authorization": "Bearer test"},
            json={
                "config_key": "batch_num_workers",
                "config_value": "2",
                "config_type": "integer",
                "description": "Default worker count for batch Dataflow jobs",
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 201
    insert_sql, insert_params = fake_conn.cursors[1].executed[0]
    assert "INSERT INTO platform_config" in insert_sql
    assert insert_params[3] == "string"


def test_list_platform_config_syncs_manifest_to_metadata_before_select(monkeypatch):
    fake_conn = FakeDbConn([
        [{
            "config_key": "api_gateway_url",
            "config_value": "https://gw.example.com",
            "config_type": "url",
            "description": "Gateway URL",
            "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
            "updated_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
        }],
    ])
    captured = {"called": False}

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._load_current_environment_metadata",
        lambda db_conn: main_module.EnvironmentResponse(
            env_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="api",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr(
        "app.main._sync_manifest_platform_config_rows",
        lambda db_conn, **kwargs: captured.update(called=True, **kwargs),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.get(
            "/api/v1/platform-config",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert captured["called"] is True
    assert captured["environment"].env_id == "cccccccc-cccc-cccc-cccc-cccccccccccc"
    assert fake_conn.commits >= 1
    assert response.json()["items"][0]["config_key"] == "api_gateway_url"


def test_bulk_upsert_platform_config_updates_manifest(monkeypatch):
    fake_conn = FakeDbConn([
        [],
        [
            {
                "config_key": "custom_a",
                "config_value": "value-a",
                "config_type": "string",
                "description": "Custom A",
                "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
                "updated_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
            },
            {
                "config_key": "custom_b",
                "config_value": "https://b.example.com",
                "config_type": "url",
                "description": "Custom B",
                "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
                "updated_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
            },
        ],
    ])
    captured_manifest = {}

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._sync_current_environment_metadata",
        lambda db_conn, **kwargs: main_module.EnvironmentResponse(
            env_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by=kwargs.get("created_by", "api"),
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr(
        "app.main._upsert_platform_config_manifest_entries",
        lambda **kwargs: captured_manifest.update(kwargs),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.post(
            "/api/v1/platform-config/bulk",
            headers={"Authorization": "Bearer test"},
            json={
                "items": [
                    {
                        "config_key": "custom_a",
                        "config_value": "value-a",
                        "config_type": "string",
                        "description": "Custom A",
                    },
                    {
                        "config_key": "custom_b",
                        "config_value": "https://b.example.com",
                        "config_type": "url",
                        "description": "Custom B",
                    },
                ]
            },
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 201
    assert response.json()["total"] == 2
    assert fake_conn.commits >= 1
    assert captured_manifest["env_id"] == "cccccccc-cccc-cccc-cccc-cccccccccccc"
    assert captured_manifest["gcp_project_id"] == "atg-event-streaming-platform"
    assert captured_manifest["updated_by"] == "tester@example.com"
    assert captured_manifest["values"]["custom_a"] == ("value-a", "string", "Custom A")
    assert captured_manifest["values"]["custom_b"] == ("https://b.example.com", "url", "Custom B")


def test_delete_platform_config_removes_row_and_invalidates_cache(monkeypatch):
    fake_conn = FakeDbConn([[("streaming_cf_url",)]])
    invalidated = {"called": False}

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._sync_current_environment_metadata",
        lambda db_conn, **kwargs: main_module.EnvironmentResponse(
            env_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="api",
            created_at="2026-04-16T00:00:00",
        ),
    )
    monkeypatch.setattr("app.main._delete_platform_config_manifest_entry", lambda **kwargs: None)
    monkeypatch.setattr(
        "app.main._invalidate_platform_config_cache",
        lambda: invalidated.update(called=True),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.delete(
            "/api/v1/platform-config/streaming_cf_url",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 200
    assert response.json() == {"config_key": "streaming_cf_url", "deleted": True}
    assert fake_conn.commits >= 1
    assert invalidated["called"] is True
    delete_sql, delete_params = fake_conn.cursors[0].executed[0]
    assert "DELETE FROM platform_config" in delete_sql
    assert delete_params == ("streaming_cf_url",)


def test_delete_platform_config_returns_404_for_missing_key(monkeypatch):
    fake_conn = FakeDbConn([[]])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr(
        "app.main._sync_current_environment_metadata",
        lambda db_conn, **kwargs: main_module.EnvironmentResponse(
            env_id="cccccccc-cccc-cccc-cccc-cccccccccccc",
            name="dev",
            gcp_project_id="atg-event-streaming-platform",
            region="asia-south1",
            default_network=None,
            pipeline_count=0,
            created_by="api",
            created_at="2026-04-16T00:00:00",
        ),
    )

    app.dependency_overrides[main_module.get_current_user] = lambda: {"email": "tester@example.com"}
    try:
        client = TestClient(app)
        response = client.delete(
            "/api/v1/platform-config/missing_key",
            headers={"Authorization": "Bearer test"},
        )
    finally:
        app.dependency_overrides.clear()

    assert response.status_code == 404
    assert "missing_key" in response.json()["detail"]
    assert fake_conn.rollbacks == 1


def test_upsert_environment_row_falls_back_when_on_conflict_constraint_missing():
    fake_conn = FailingOnConflictDbConn(
        [[
            None,
            {
                "env_id": "237e1ef1-fa17-5406-ba96-37fe00509ba5",
                "name": "dev",
                "gcp_project_id": "atg-event-streaming-platform",
                "region": "asia-south1",
                "default_network": None,
                "created_by": "tester@example.com",
                "created_at": datetime(2026, 4, 16, tzinfo=timezone.utc),
            },
        ]],
        fail_pattern="ON CONFLICT (gcp_project_id, name)",
    )

    response = main_module._upsert_environment_row(
        fake_conn,
        env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
        env_name="Dev",
        gcp_project_id="atg-event-streaming-platform",
        region="asia-south1",
        default_network=None,
        created_by="tester@example.com",
    )

    executed_sql = [sql for sql, _ in fake_conn.cursors[0].executed]
    assert any("ROLLBACK TO SAVEPOINT" in sql for sql in executed_sql)
    assert any("UPDATE environments" in sql for sql in executed_sql)
    assert any("INSERT INTO environments" in sql and "ON CONFLICT" not in sql for sql in executed_sql)
    assert response.env_id == "237e1ef1-fa17-5406-ba96-37fe00509ba5"


def test_upsert_control_plane_runtime_config_falls_back_when_on_conflict_constraint_missing():
    fake_conn = FailingOnConflictDbConn(
        [[]],
        fail_pattern="ON CONFLICT (env_id, config_key)",
        update_rowcount=0,
    )

    main_module._upsert_control_plane_runtime_config_rows(
        fake_conn,
        env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
        created_by="tester@example.com",
        values={"composer_dags_bucket": ("gs://composer-dags", "Composer bucket")},
    )

    executed_sql = [sql for sql, _ in fake_conn.cursors[0].executed]
    assert any("ROLLBACK TO SAVEPOINT" in sql for sql in executed_sql)
    assert any("UPDATE control_plane_runtime_config" in sql for sql in executed_sql)
    assert any(
        "INSERT INTO control_plane_runtime_config" in sql and "ON CONFLICT" not in sql
        for sql in executed_sql
    )


def test_upsert_platform_config_falls_back_when_on_conflict_constraint_missing():
    fake_conn = FailingOnConflictDbConn(
        [[]],
        fail_pattern="ON CONFLICT (config_key)",
        update_rowcount=0,
    )

    main_module._upsert_platform_config_rows(
        fake_conn,
        env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
        values={"streaming_cf_url": ("https://example.com", "url", "Streaming CF URL")},
    )

    executed_sql = [sql for sql, _ in fake_conn.cursors[0].executed]
    assert any("ROLLBACK TO SAVEPOINT" in sql for sql in executed_sql)
    assert any("UPDATE platform_config" in sql for sql in executed_sql)
    assert any("INSERT INTO platform_config" in sql and "ON CONFLICT" not in sql for sql in executed_sql)


def test_list_streaming_sources_escapes_like_percent(monkeypatch):
    created_at = datetime(2026, 4, 28, tzinfo=timezone.utc)
    fake_conn = FakeDbConn([
        [(
            "11111111-1111-1111-1111-111111111111",
            "orders-sqs",
            "aws_sqs_source",
            {
                "queue_url": "https://sqs.us-east-1.amazonaws.com/123/orders",
                "aws_region": "us-east-1",
                "auth_method": "oidc",
            },
            True,
            "active",
            created_at,
        )],
    ])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)

    response = main_module.list_streaming_sources(
        env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
        _={"email": "tester@example.com"},
    )

    executed_sql, params = fake_conn.cursors[0].executed[0]
    assert "LIKE '%%_source'" in executed_sql
    assert params == ("237e1ef1-fa17-5406-ba96-37fe00509ba5",)
    assert response["total"] == 1
    assert response["sources"][0]["type"] == "aws_sqs_source"


def test_list_streaming_destinations_escapes_like_percent(monkeypatch):
    created_at = datetime(2026, 4, 28, tzinfo=timezone.utc)
    fake_conn = FakeDbConn([
        [{
            "connector_id": "22222222-2222-2222-2222-222222222222",
            "name": "orders-bq",
            "type": "gcp_bq_sink",
            "config": {"project_id": "p1", "dataset_id": "d1", "table_id": "orders"},
            "is_validated": True,
            "status": "active",
            "created_at": created_at,
        }],
    ])

    monkeypatch.setattr("app.main._has_db_connection_config", lambda: True)
    monkeypatch.setattr("app.main.get_db_connection", lambda: fake_conn)
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)

    response = main_module.list_streaming_destinations(
        env_id="237e1ef1-fa17-5406-ba96-37fe00509ba5",
        type=None,
        _={"email": "tester@example.com"},
    )

    executed_sql, params = fake_conn.cursors[0].executed[0]
    assert "LIKE '%%_sink'" in executed_sql
    assert params == ("237e1ef1-fa17-5406-ba96-37fe00509ba5",)
    assert response["total"] == 1
    assert response["destinations"][0]["destination_type"] == "bigquery"


def test_rollback_deployment_missing_tfvars(monkeypatch, tmp_path: Path):
    missing_tfvars = tmp_path / "terraform.runtime.dep-missing.tfvars"
    monkeypatch.setattr("app.main.runtime_tfvars_path", lambda deployment_id: missing_tfvars)

    client = TestClient(app)
    response = client.post("/api/v1/deployments/dep-missing/rollback")
    assert response.status_code == 404
    assert "Runtime tfvars file not found" in response.json()["detail"]


def test_auto_rollback_helper_executes_when_safe(monkeypatch, tmp_path: Path):
    req = DeploymentRequest(
        deployment_id="dep-safe",
        project_id="p1",
        region="us-central1",
        location="us-central1",
        aws_region="us-east-1",
        aws_sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123/q1",
        aws_access_key_id="AKIA",
        aws_secret_access_key="SECRET",
        created_by="tester@example.com",
    )
    tfvars = tmp_path / "terraform.runtime.dep-safe.tfvars"
    tfvars.write_text("deploy_pipeline=true\n", encoding="utf-8")
    monkeypatch.setattr("app.main._get_latest_project_metadata", lambda project_id: {})
    monkeypatch.setattr("app.main.runtime_tfvars_path", lambda deployment_id: tfvars)
    monkeypatch.setattr(
        "app.main.run_terraform_destroy",
        lambda path: {"workspace": "pipeline", "var_file": path.name, "phases": []},
    )
    monkeypatch.setattr("app.main._record_terraform_rollback", lambda deployment_id, rollback: None)

    result = main_module._rollback_on_failure_if_safe(req, "boom")
    assert result["eligible"] is True
    assert result["executed"] is True
    assert result["rolled_back"] is True


def test_auto_rollback_helper_skips_when_not_safe(monkeypatch):
    req = DeploymentRequest(
        deployment_id="dep-unsafe",
        project_id="p1",
        region="us-central1",
        location="us-central1",
        aws_region="us-east-1",
        aws_sqs_queue_url="https://sqs.us-east-1.amazonaws.com/123/q1",
        aws_access_key_id="AKIA",
        aws_secret_access_key="SECRET",
        created_by="tester@example.com",
    )
    monkeypatch.setattr("app.main._get_latest_project_metadata", lambda project_id: {"deployment_id": "dep-old"})

    result = main_module._rollback_on_failure_if_safe(req, "boom")
    assert result["eligible"] is False
    assert result["executed"] is False
    assert result["rolled_back"] is False


def test_create_deployment_uses_default_region_when_ui_location_missing(monkeypatch):
    class DummyThread:
        def __init__(self, target=None, args=None, daemon=None):
            self.target = target
            self.args = args
            self.daemon = daemon

        def start(self):
            return None

    monkeypatch.setattr("app.main._get_latest_project_metadata", lambda project_id: {})
    monkeypatch.setattr("app.main._resolve_default_terraform_region", lambda: "asia-south1")
    monkeypatch.setattr("app.main.threading.Thread", DummyThread)

    client = TestClient(app)
    response = client.post(
        "/api/v1/deployments",
        json={
            "deployment_id": "dep-region-default",
            "project_id": "p1",
            "region": "",
            "location": "",
            "aws_region": "us-east-1",
            "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
            "aws_access_key_id": "AKIA",
            "aws_secret_access_key": "SECRET",
            "created_by": "tester@example.com",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["details"]["effective_region"] == "asia-south1"
    assert body["details"]["effective_location"] == "asia-south1"


def test_insert_deployment_endpoint(monkeypatch):
    monkeypatch.setattr("app.main.get_db_connection", lambda: DummyConn())
    monkeypatch.setattr("app.main.release_db_connection", lambda conn: None)
    monkeypatch.setattr("app.main.insert_deployment", lambda **kwargs: "dep-xyz")
    client = TestClient(app)
    response = client.post(
        "/api/v1/deployments/insert",
        json={
            "pipeline_id": "p1",
            "config_version": 1,
            "desired_spec_snapshot": {"k": "v"},
            "status": "DEPLOYED",
            "triggered_by": "tester@example.com",
        },
    )
    assert response.status_code == 200
    assert response.json()["deployment_id"] == "dep-xyz"


def test_stop_cloud_run_endpoint(monkeypatch):
    monkeypatch.setattr(
        "app.main.stop_cloud_run_service",
        lambda **kwargs: {"service_name": "svc", "status": "STOPPED"},
    )
    client = TestClient(app)
    response = client.post(
        "/api/v1/cloudrun/stop",
        json={"project_id": "p1", "region": "us-central1", "service_name": "svc"},
    )
    assert response.status_code == 200
    assert response.json()["ok"] is True
