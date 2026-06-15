"""
Streaming connector validation — dispatches by connector type before saving config.

Supports two auth methods:
  access_key — static AWS access key + secret (existing connectors)
  oidc       — GCP Workload Identity Federation via sts:AssumeRoleWithWebIdentity

In OIDC mode the backend service account fetches a GCP identity token from the
metadata server and exchanges it for temporary AWS credentials via STS.  This
lets the control-plane API test connectivity without storing any AWS secrets.
"""

from __future__ import annotations

import logging

import boto3
import requests
from botocore.exceptions import BotoCoreError, ClientError

logger = logging.getLogger(__name__)

# GCP metadata server endpoint for identity tokens
_GCP_METADATA_TOKEN_URL = (
    "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts"
    "/default/identity?audience={audience}&format=full"
)


def _fetch_gcp_identity_token(audience: str) -> str:
    """Fetch a GCP OIDC identity token for the running service account."""
    url = _GCP_METADATA_TOKEN_URL.format(audience=audience)
    resp = requests.get(url, headers={"Metadata-Flavor": "Google"}, timeout=10)
    resp.raise_for_status()
    return resp.text.strip()


def _assume_aws_role_with_oidc(
    role_arn: str,
    session_name: str = "connector-validate",
    audience: str | None = None,
) -> dict:
    """Exchange a GCP identity token for temporary AWS credentials via STS.

    Returns a dict with keys: AccessKeyId, SecretAccessKey, SessionToken.
    """
    resolved_audience = (audience or "").strip() or role_arn
    try:
        id_token = _fetch_gcp_identity_token(audience=resolved_audience)
    except Exception as exc:
        raise ValueError(
            f"Failed to fetch GCP identity token for OIDC role assumption: {exc}"
        ) from exc

    sts = boto3.client("sts")
    try:
        response = sts.assume_role_with_web_identity(
            RoleArn=role_arn,
            RoleSessionName=session_name,
            WebIdentityToken=id_token,
        )
    except (BotoCoreError, ClientError) as exc:
        raise ValueError(f"STS AssumeRoleWithWebIdentity failed: {exc}") from exc

    return response["Credentials"]


def validate_sqs_connector(
    queue_url: str,
    aws_region: str,
    auth_method: str,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    aws_oidc_role_arn: str | None = None,
    aws_oidc_audience: str | None = None,
) -> dict:
    """
    Validate that the SQS queue is reachable using the provided auth method.

    Args:
        queue_url:          Full SQS queue URL.
        aws_region:         AWS region (e.g. 'us-east-1').
        auth_method:        'access_key' or 'oidc'.
        access_key_id:      Required when auth_method='access_key'.
        secret_access_key:  Required when auth_method='access_key'.
        aws_oidc_role_arn:  Required when auth_method='oidc'.

    Returns:
        {"valid": True, "queue_arn": "...", "approx_messages": "..."}

    Raises:
        ValueError with a human-readable message on validation failure.
    """
    if not queue_url:
        raise ValueError("queue_url is required")
    if not aws_region:
        raise ValueError("aws_region is required")

    if auth_method == "access_key":
        if not access_key_id or not secret_access_key:
            raise ValueError("access_key_id and secret_access_key are required for access_key auth")
        sqs = boto3.client(
            "sqs",
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name=aws_region,
        )

    elif auth_method == "oidc":
        if not aws_oidc_role_arn:
            raise ValueError("aws_oidc_role_arn is required for oidc auth")
        creds = _assume_aws_role_with_oidc(aws_oidc_role_arn, audience=aws_oidc_audience)
        sqs = boto3.client(
            "sqs",
            aws_access_key_id=creds["AccessKeyId"],
            aws_secret_access_key=creds["SecretAccessKey"],
            aws_session_token=creds["SessionToken"],
            region_name=aws_region,
        )

    else:
        raise ValueError(f"Unknown auth_method {auth_method!r}. Use 'access_key' or 'oidc'.")

    try:
        attrs = sqs.get_queue_attributes(
            QueueUrl=queue_url,
            AttributeNames=["QueueArn", "ApproximateNumberOfMessages"],
        )
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        msg = exc.response["Error"]["Message"]
        raise ValueError(f"SQS GetQueueAttributes failed ({code}): {msg}") from exc
    except BotoCoreError as exc:
        raise ValueError(f"AWS SDK error: {exc}") from exc

    return {
        "valid": True,
        "queue_arn": attrs["Attributes"].get("QueueArn"),
        "approx_messages": attrs["Attributes"].get("ApproximateNumberOfMessages"),
    }


def validate_streaming_connector_by_type(
    *,
    connector_type: str,
    config: dict,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
) -> dict:
    """Validate a streaming connector using its type-specific config shape."""
    normalized_type = (connector_type or "").strip().lower()

    if normalized_type == "aws_sqs_source":
        return validate_sqs_connector(
            queue_url=str(config.get("queue_url") or ""),
            aws_region=str(config.get("aws_region") or ""),
            auth_method=str(config.get("auth_method") or "oidc"),
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            aws_oidc_role_arn=(str(config.get("aws_oidc_role_arn") or "") or None),
            aws_oidc_audience=(str(config.get("aws_oidc_audience") or "") or None),
        )

    raise ValueError(f"Unsupported connector_type '{connector_type}' for validation")
