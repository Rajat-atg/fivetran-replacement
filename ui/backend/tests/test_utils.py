from __future__ import annotations

from types import SimpleNamespace

from app.services import utils


def test_issue_and_read_aws_token_roundtrip():
    token = utils.issue_aws_token("aws_access_key_id", "AKIA_TEST", "signing-key")
    value = utils.read_aws_token(token, "signing-key", "aws_access_key_id")
    assert value == "AKIA_TEST"


def test_extract_sqs_queue_name():
    queue_name = utils.extract_sqs_queue_name(
        "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
    )
    assert queue_name == "my-queue"


def test_batch_job_id_includes_connector_type():
    common = (
        "a0000000-0000-0000-0000-000000000001",
        "shared-source-name",
    )
    rdbms_id = utils.generate_batch_job_id(
        *common,
        "rdbms",
        "orders",
        "FULL_LOAD",
        "@daily",
        "batch@example.iam.gserviceaccount.com",
        "us-central1",
    )
    sheets_id = utils.generate_batch_job_id(
        *common,
        "google_sheets",
        None,
        "FULL_LOAD",
        "@daily",
        "batch@example.iam.gserviceaccount.com",
        "us-central1",
    )

    assert rdbms_id != sheets_id


def test_rdbms_batch_job_id_includes_source_database():
    args = (
        "a0000000-0000-0000-0000-000000000001",
        "orders-rds",
        "rdbms",
    )
    orders_id = utils.generate_batch_job_id(
        *args,
        "orders",
        "INCREMENTAL",
        "0 2 * * *",
        "batch@example.iam.gserviceaccount.com",
        "us-central1",
    )
    billing_id = utils.generate_batch_job_id(
        *args,
        "billing",
        "INCREMENTAL",
        "0 2 * * *",
        "batch@example.iam.gserviceaccount.com",
        "us-central1",
    )

    assert orders_id != billing_id


def test_get_secret(monkeypatch):
    class FakeClient:
        def access_secret_version(self, name):
            assert "projects/p1/secrets/s1/versions/latest" == name
            return SimpleNamespace(payload=SimpleNamespace(data=b"hello"))

    monkeypatch.setattr(utils, "secret_client", FakeClient())
    assert utils.get_secret("s1", "p1") == "hello"


def test_get_secret_strips_inputs_before_building_full_path(monkeypatch):
    class FakeClient:
        def access_secret_version(self, name):
            assert "projects/p1/secrets/s1/versions/latest" == name
            return SimpleNamespace(payload=SimpleNamespace(data=b"hello"))

    monkeypatch.setattr(utils, "secret_client", FakeClient())
    assert utils.get_secret(" s1 ", " p1 ") == "hello"
