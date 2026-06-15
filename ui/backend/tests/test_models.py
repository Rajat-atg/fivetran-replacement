from __future__ import annotations

import pytest

from app.models import (
    BatchGoogleDriveConnectorRequest,
    BatchPipelineConnectionRequest,
    BatchRdbmsConnectorRequest,
    DeploymentRequest,
    SourceValidationRequest,
)


def _base_deployment_payload() -> dict:
    return {
        "deployment_id": "dep-1",
        "project_id": "my-project",
        "region": "us-central1",
        "location": "us-central1",
        "source_bucket_name": "bucket-name",
        "aws_region": "us-east-1",
        "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
        "bq_dataset_id": "stream_dataset",
        "bq_table_id": "events",
        "created_by": "tester@example.com",
        "aws_access_key_secret_id": "aws-access-key-id-secret",
        "aws_secret_access_key_secret_id": "aws-secret-key-secret",
    }


def test_source_validation_request_accepts_secret_ids():
    req = SourceValidationRequest(
        aws_region="us-east-1",
        auth_method="access_key",
        aws_access_key_secret_id="a",
        aws_secret_access_key_secret_id="b",
    )
    assert req.aws_access_key_secret_id == "a"


def test_source_validation_request_accepts_oidc_without_static_credentials():
    req = SourceValidationRequest(aws_region="us-east-1")
    assert req.auth_method == "oidc"


def test_source_validation_request_keeps_oidc_when_static_fields_are_stale():
    req = SourceValidationRequest(
        aws_region="us-east-1",
        auth_method="oidc",
        aws_access_key_secret_id="stale-key",
        aws_secret_access_key_secret_id="stale-secret",
    )
    assert req.auth_method == "oidc"


def test_source_validation_request_rejects_missing_access_key_credentials():
    with pytest.raises(ValueError):
        SourceValidationRequest(aws_region="us-east-1", auth_method="access_key")


def test_deployment_request_accepts_secret_ids_only():
    req = DeploymentRequest(**{**_base_deployment_payload(), "auth_method": "access_key"})
    assert req.aws_access_key_secret_id == "aws-access-key-id-secret"
    assert req.runtime_mode == "cloud_function"


def test_deployment_request_keeps_oidc_when_static_fields_are_stale():
    req = DeploymentRequest(
        **{
            **_base_deployment_payload(),
            "auth_method": "oidc",
            "aws_oidc_role_arn": "arn:aws:iam::123456789012:role/streaming-oidc",
        }
    )
    assert req.auth_method == "oidc"


def test_deployment_request_accepts_missing_sql_password_pair():
    payload = _base_deployment_payload()
    req = DeploymentRequest(**payload)
    assert req.sql_user_password_secret_id is None


def test_rdbms_connector_rejects_catalog_and_custom_jump_host():
    with pytest.raises(ValueError):
        BatchRdbmsConnectorRequest(
            env_id="env-1",
            name="orders",
            db_type="postgres",
            jdbc_url="jdbc:postgresql://db.example.com:5432/orders",
            jump_bastion_id="bastion-1",
            jump_host="custom.example.com",
        )


def test_rdbms_connector_accepts_explicit_update_identity():
    req = BatchRdbmsConnectorRequest(
        batch_connector_id="connector-1",
        env_id="env-1",
        name="orders-renamed",
        db_type="postgres",
        jdbc_url="jdbc:postgresql://db.example.com:5432/orders",
        connection_mode="direct",
    )
    assert req.batch_connector_id == "connector-1"


def test_pipeline_connection_defaults_mapping_config():
    req = BatchPipelineConnectionRequest(
        batch_connector_id="connector-1",
        destination_id="destination-1",
    )
    assert req.mapping_config == {}


def test_google_drive_connector_accepts_reusable_folder_identity():
    req = BatchGoogleDriveConnectorRequest(
        env_id="env-1",
        name="drive-source",
        folder_id="https://drive.google.com/drive/folders/folder-id-value-123456",
    )
    assert req.name == "drive-source"
