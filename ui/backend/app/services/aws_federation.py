from __future__ import annotations

import base64
import json
import os

import requests
import boto3
from botocore.exceptions import BotoCoreError, ClientError

_GCP_METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts"
    "/default/identity?audience={audience}&format=full"
)


def fetch_gcp_identity_token(audience: str) -> str:
    url = _GCP_METADATA_TOKEN_URL.format(audience=audience)
    resp = requests.get(url, headers={"Metadata-Flavor": "Google"}, timeout=10)
    resp.raise_for_status()
    return resp.text.strip()


def _decode_jwt_claims_without_verification(token: str) -> dict:
    try:
        payload = token.split(".")[1]
        padded = payload + ("=" * (-len(payload) % 4))
        return json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
    except Exception:
        return {}


def default_aws_oidc_audience(project_id: str | None = None) -> str:
    resolved_project_id = (
        (project_id or "").strip()
        or os.getenv("BACKEND_GCP_PROJECT_ID", "").strip()
        or os.getenv("GCP_PROJECT_ID", "").strip()
    )
    if not resolved_project_id:
        return ""
    return f"ext-fr-event-streaming:batch-rds:{resolved_project_id}"


def resolve_aws_oidc_audience(
    *,
    explicit_audience: str | None = None,
    project_id: str | None = None,
) -> str:
    return (
        (explicit_audience or "").strip()
        or os.getenv("BATCH_RDS_AWS_OIDC_AUDIENCE", "").strip()
        or os.getenv("AWS_OIDC_AUDIENCE", "").strip()
        or default_aws_oidc_audience(project_id)
    )


def assume_aws_role_with_oidc(
    role_arn: str,
    session_name: str = "batch-connectivity",
    *,
    audience: str | None = None,
    project_id: str | None = None,
) -> dict:
    resolved_audience = resolve_aws_oidc_audience(
        explicit_audience=audience,
        project_id=project_id,
    )
    if not resolved_audience:
        raise ValueError(
            "AWS OIDC audience could not be resolved. Configure "
            "BATCH_RDS_AWS_OIDC_AUDIENCE or BACKEND_GCP_PROJECT_ID."
        )

    token = fetch_gcp_identity_token(resolved_audience)
    token_claims = _decode_jwt_claims_without_verification(token)
    sts = boto3.client("sts")
    try:
        response = sts.assume_role_with_web_identity(
            RoleArn=role_arn,
            RoleSessionName=session_name,
            WebIdentityToken=token,
        )
    except (BotoCoreError, ClientError) as exc:
        claim_summary = {
            "requested_audience": resolved_audience,
            "token_aud": token_claims.get("aud"),
            "token_azp": token_claims.get("azp"),
            "token_sub": token_claims.get("sub"),
            "token_email": token_claims.get("email"),
            "role_arn": role_arn,
        }
        raise ValueError(
            f"STS AssumeRoleWithWebIdentity failed: {exc}. "
            f"OIDC token claims: {claim_summary}"
        ) from exc
    return response["Credentials"]


def build_boto3_client(
    service_name: str,
    *,
    region_name: str,
    role_arn: str,
    audience: str | None = None,
    project_id: str | None = None,
) -> object:
    creds = assume_aws_role_with_oidc(
        role_arn,
        session_name=f"batch-{service_name}",
        audience=audience,
        project_id=project_id,
    )
    return boto3.client(
        service_name,
        region_name=region_name,
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )
