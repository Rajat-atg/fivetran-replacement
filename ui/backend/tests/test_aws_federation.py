from __future__ import annotations

import pytest

from app.services import aws_federation


def test_default_aws_oidc_audience_uses_project_id():
    assert (
        aws_federation.default_aws_oidc_audience("proj-123")
        == "ext-fr-event-streaming:batch-rds:proj-123"
    )


def test_resolve_aws_oidc_audience_prefers_explicit(monkeypatch):
    monkeypatch.setenv("BATCH_RDS_AWS_OIDC_AUDIENCE", "env-aud")

    assert (
        aws_federation.resolve_aws_oidc_audience(
            explicit_audience="explicit-aud",
            project_id="proj-123",
        )
        == "explicit-aud"
    )


def test_assume_role_uses_resolved_audience(monkeypatch):
    captured = {}

    def fake_fetch(audience):
        captured["audience"] = audience
        return "jwt-token"

    class FakeSts:
        def assume_role_with_web_identity(self, **kwargs):
            captured["sts_kwargs"] = kwargs
            return {
                "Credentials": {
                    "AccessKeyId": "ak",
                    "SecretAccessKey": "sk",
                    "SessionToken": "tok",
                }
            }

    monkeypatch.setattr(aws_federation, "fetch_gcp_identity_token", fake_fetch)
    monkeypatch.setattr(aws_federation.boto3, "client", lambda service: FakeSts())

    creds = aws_federation.assume_aws_role_with_oidc(
        "arn:aws:iam::123456789012:role/batch-rds",
        audience="ext-fr-event-streaming:batch-rds:proj-123",
    )

    assert creds["AccessKeyId"] == "ak"
    assert captured["audience"] == "ext-fr-event-streaming:batch-rds:proj-123"
    assert (
        captured["sts_kwargs"]["RoleArn"]
        == "arn:aws:iam::123456789012:role/batch-rds"
    )


def test_assume_role_requires_audience(monkeypatch):
    monkeypatch.delenv("BATCH_RDS_AWS_OIDC_AUDIENCE", raising=False)
    monkeypatch.delenv("AWS_OIDC_AUDIENCE", raising=False)
    monkeypatch.delenv("BACKEND_GCP_PROJECT_ID", raising=False)
    monkeypatch.delenv("GCP_PROJECT_ID", raising=False)

    with pytest.raises(ValueError, match="AWS OIDC audience could not be resolved"):
        aws_federation.assume_aws_role_with_oidc(
            "arn:aws:iam::123456789012:role/batch-rds"
        )
