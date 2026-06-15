from __future__ import annotations

import uuid
import psycopg2
from google.cloud import secretmanager
from google.api_core.exceptions import AlreadyExists
from google.api_core.exceptions import NotFound

from datetime import datetime, timedelta, timezone
from urllib.parse import unquote, urlparse

import jwt


JWT_ALGORITHM = "HS256"
_secret_client: secretmanager.SecretManagerServiceClient | None = None
secret_client: secretmanager.SecretManagerServiceClient | None = None


def _get_secret_client() -> secretmanager.SecretManagerServiceClient:
    global _secret_client, secret_client
    if secret_client is not None:
        return secret_client
    if _secret_client is None:
        _secret_client = secretmanager.SecretManagerServiceClient()
    return _secret_client


def _build_secret_version_name(secret_id: str, gcp_project_id: str, *, version: str = "latest") -> str:
    normalized_secret_id = str(secret_id or "").strip()
    if not normalized_secret_id:
        raise ValueError("secret_id is required")
    if normalized_secret_id.startswith("projects/"):
        return normalized_secret_id

    normalized_project_id = str(gcp_project_id or "").strip()
    if not normalized_project_id:
        raise ValueError("gcp_project_id is required when secret_id is not a full resource name")
    normalized_version = str(version or "").strip() or "latest"
    return f"projects/{normalized_project_id}/secrets/{normalized_secret_id}/versions/{normalized_version}"


def _build_secret_name(secret_id: str, gcp_project_id: str) -> str:
    normalized_secret_id = str(secret_id or "").strip()
    if not normalized_secret_id:
        raise ValueError("secret_id is required")
    normalized_project_id = str(gcp_project_id or "").strip()
    if not normalized_project_id:
        raise ValueError("gcp_project_id is required")
    return f"projects/{normalized_project_id}/secrets/{normalized_secret_id}"


def issue_aws_token(claim_key: str, value: str, signing_key: str, ttl_hours: int = 24) -> str:
    now = datetime.now(timezone.utc)
    payload = {
        claim_key: value,
        "iat": int(now.timestamp()),
        "exp": int((now + timedelta(hours=ttl_hours)).timestamp()),
    }
    return jwt.encode(payload, signing_key, algorithm=JWT_ALGORITHM)


def read_aws_token(token: str, signing_key: str, claim_key: str) -> str:
    payload = jwt.decode(token, signing_key, algorithms=[JWT_ALGORITHM])
    value = payload.get(claim_key)
    if not value:
        raise ValueError(f"Missing claim '{claim_key}' in token")
    return str(value)


def get_connection(
    db_host: str,
    db_name: str,
    db_user: str,
    db_password: str,
    db_port: int | str = 5432,
) -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=db_host,
        port=int(db_port),
        dbname=db_name,
        user=db_user,
        password=db_password,
        connect_timeout=15,
    )

def get_secret(secret_id: str, gcp_project_id: str) -> str:
    name = _build_secret_version_name(secret_id, gcp_project_id)
    response = _get_secret_client().access_secret_version(name=name)
    return response.payload.data.decode("UTF-8")


def upsert_secret(secret_id: str, value: str, gcp_project_id: str) -> None:
    normalized_secret_id = str(secret_id or "").strip()
    normalized_project_id = str(gcp_project_id or "").strip()
    parent = f"projects/{normalized_project_id}"
    try:
        _get_secret_client().create_secret(
            request={
                "parent": parent,
                "secret_id": normalized_secret_id,
                "secret": {"replication": {"automatic": {}}},
            }
        )
    except AlreadyExists:
        pass

    _get_secret_client().add_secret_version(
        request={
            "parent": _build_secret_name(normalized_secret_id, normalized_project_id),
            "payload": {"data": value.encode("utf-8")},
        }
    )


def delete_secret(secret_id: str, gcp_project_id: str) -> bool:
    name = _build_secret_name(secret_id, gcp_project_id)
    try:
        _get_secret_client().delete_secret(name=name)
        return True
    except NotFound:
        return False


# ---------------------------------------------------------------------------
# Deterministic ID generation
# ---------------------------------------------------------------------------
# All IDs that must survive redeployments are UUID-v5 (deterministic).
# These functions are the single source of truth — both the backend seeding
# logic and any future batch API handlers must call these instead of uuid4().
# ---------------------------------------------------------------------------

_NS = uuid.NAMESPACE_DNS


def generate_env_id(project_id: str, env_name: str) -> str:
    """Stable UUID-v5 for an environment.

    Same (project_id, env_name) always produces the same UUID, so FK
    references from pipelines and batch jobs never drift between redeployments.
    In an Okta-plugin setup, pass the environment slug extracted from the
    OIDC token (e.g. "prod", "wip") as env_name.
    """
    return str(uuid.uuid5(_NS, f"environment:{project_id}:{env_name}"))


def generate_pipeline_id(project_id: str, pipeline_prefix: str, pipeline_name: str = "default-pipeline") -> str:
    """Stable UUID-v5 for a streaming pipeline.

    Mirrors the formula in main.py:_stable_pipeline_id so both call sites
    produce identical results.
    """
    return str(uuid.uuid5(_NS, f"streaming-pipeline:{project_id}:{pipeline_prefix}:{pipeline_name}"))


def generate_connector_id(env_id: str, connector_name: str) -> str:
    """Stable UUID-v5 for a streaming connector."""
    return str(uuid.uuid5(_NS, f"connector:{env_id}:{connector_name}"))


def generate_sink_id(pipeline_id: str, sink_type: str) -> str:
    """Stable UUID-v5 for a pipeline sink.

    pipeline_id + sink_type is enforced unique by the schema index, so this
    composite key is safe. DQ rule mappings can reference this ID without
    breaking across redeployments.
    """
    return str(uuid.uuid5(_NS, f"sink:{pipeline_id}:{sink_type}"))


def generate_batch_job_id(
    env_id: str,
    connection_name: str,
    connector_type: str,
    source_database: str | None,
    load_type: str | None,
    schedule: str | None,
    service_account: str,
    dataflow_region: str,
) -> str:
    """Stable UUID-v5 for a batch job (infrastructure container).

    A batch job is keyed by environment, source connector identity,
    schedule/load defaults, and Dataflow infrastructure identity. RDBMS
    connectors additionally include the source database parsed from JDBC.

    Formula:
        seed   = "batch-job:{env_id}:{connector_type}:{connection_name}:{source_database}:{load_type}:{schedule}:{service_account}:{dataflow_region}"
        job_id = UUID-v5(NAMESPACE_DNS, seed)
    """
    normalized_connector_type = (connector_type or "").strip().lower()
    normalized_source_database = (
        (source_database or "").strip()
        if normalized_connector_type == "rdbms"
        else ""
    )
    seed = (
        f"batch-job:{env_id}:{normalized_connector_type}:{connection_name}:"
        f"{normalized_source_database}:"
        f"{load_type or ''}:{schedule or ''}:{service_account}:{dataflow_region}"
    )
    return str(uuid.uuid5(_NS, seed))


def extract_sqs_queue_name(queue_url: str) -> str:
    if not queue_url:
        raise ValueError("queue_url is required")

    parsed = urlparse(queue_url)
    queue_name = parsed.path.rstrip("/").split("/")[-1]

    if not parsed.scheme or not parsed.netloc or not queue_name:
        raise ValueError(f"Invalid SQS queue URL: {queue_url}")

    return unquote(queue_name)
