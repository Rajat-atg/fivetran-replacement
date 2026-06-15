"""SQS helpers for Dataflow terminal-message cleanup."""
import logging
import urllib.request
from typing import Any

import boto3
from google.cloud import secretmanager

from .db import get_db_connection

logger = logging.getLogger(__name__)


def _metadata_id_token(audience: str) -> str:
    url = (
        "http://metadata.google.internal/computeMetadata/v1/instance/"
        f"service-accounts/default/identity?audience={audience}&format=full"
    )
    request = urllib.request.Request(url, headers={"Metadata-Flavor": "Google"})
    with urllib.request.urlopen(request, timeout=5) as response:
        return response.read().decode("utf-8").strip()


def _platform_config(*keys: str) -> dict[str, str]:
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT config_key, config_value
            FROM platform_config
            WHERE config_key = ANY(%s)
            """,
            (list(keys),),
        )
        return {str(k): str(v) for k, v in cur.fetchall()}


def _secret(secret_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = secret_id if "/versions/" in secret_id else f"{secret_id}/versions/latest"
    response = client.access_secret_version(name=name)
    return response.payload.data.decode("utf-8").strip()


def _load_source_config(pipeline_id: str) -> dict[str, Any]:
    conn = get_db_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.config
            FROM streaming_pipelines sp
            JOIN streaming_pipeline_connectors spc
            ON spc.pipeline_id   = sp.pipeline_id
            AND spc.connector_role = 'source'
            AND spc.enabled        = TRUE
            JOIN streaming_connectors c
            ON c.connector_id = spc.connector_id
            WHERE sp.pipeline_id = %s
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()
    if not row:
        raise RuntimeError(f"No source connector config found for pipeline {pipeline_id}")
    return row[0] or {}


def build_sqs_client(pipeline_id: str):
    cfg = _load_source_config(pipeline_id)
    aws_region = str(cfg.get("aws_region") or "").strip()
    auth_method = str(cfg.get("auth_method") or "oidc").strip().lower()
    if auth_method == "oidc":
        platform = _platform_config(
            "streaming-sqs-aws-oidc-role-arn",
            "streaming_sqs_aws_oidc_role_arn",
            "aws_oidc_role_arn",
            "streaming-sqs-aws-oidc-audience",
            "streaming_sqs_aws_oidc_audience",
            "target_project",
            "gcp_project_id",
        )
        role_arn = str(
            cfg.get("aws_oidc_role_arn")
            or platform.get("streaming-sqs-aws-oidc-role-arn")
            or platform.get("streaming_sqs_aws_oidc_role_arn")
            or platform.get("aws_oidc_role_arn")
            or ""
        ).strip()
        audience = str(
            platform.get("streaming-sqs-aws-oidc-audience")
            or platform.get("streaming_sqs_aws_oidc_audience")
            or f"ext-fr-event-streaming:streaming-sqs:{platform.get('target_project') or platform.get('gcp_project_id') or ''}"
        ).strip()
        sts = boto3.client("sts", region_name=aws_region)
        creds = sts.assume_role_with_web_identity(
            RoleArn=role_arn,
            RoleSessionName="streaming-dataflow-sqs-delete",
            WebIdentityToken=_metadata_id_token(audience),
        )["Credentials"]
        return boto3.client(
            "sqs",
            aws_access_key_id=creds["AccessKeyId"],
            aws_secret_access_key=creds["SecretAccessKey"],
            aws_session_token=creds["SessionToken"],
            region_name=aws_region,
        )

    return boto3.client(
        "sqs",
        aws_access_key_id=_secret(str(cfg.get("access_key_secret_id") or "")),
        aws_secret_access_key=_secret(str(cfg.get("secret_key_secret_id") or "")),
        region_name=aws_region,
    )


def source_queue_url(pipeline_id: str) -> str:
    return str(_load_source_config(pipeline_id).get("queue_url") or "").strip()