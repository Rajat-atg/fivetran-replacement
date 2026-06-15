"""PostgreSQL connection helper for the Dataflow streaming job.

Mirrors the connection pattern in streaming/src/utils.py but adapted for
long-running Dataflow workers (connection is reused across bundles, with
reconnect on stale connections).
"""
import os
import logging

import google.auth
import psycopg2

logger = logging.getLogger(__name__)

_db_connection = None


def _default_gcp_project_id() -> str:
    try:
        _, project_id = google.auth.default()
    except Exception:
        return ""
    return str(project_id or "").strip()


def _secret_version_name(secret_id: str, project_id: str | None = None) -> str:
    secret_id = str(secret_id or "").strip()
    if not secret_id:
        raise ValueError("secret_id is required")
    if secret_id.startswith("projects/"):
        return secret_id if "/versions/" in secret_id else f"{secret_id}/versions/latest"

    project = (project_id or _default_gcp_project_id()).strip()
    if not project:
        raise RuntimeError(
            "GCP project id is required for short Secret Manager ids. "
            "Use a full projects/<project>/secrets/<secret>/versions/latest reference."
        )
    return f"projects/{project}/secrets/{secret_id}/versions/latest"


def _get_secret(secret_id: str) -> str:
    from google.cloud import secretmanager
    client = secretmanager.SecretManagerServiceClient()
    response = client.access_secret_version(name=_secret_version_name(secret_id))
    return response.payload.data.decode("utf-8").strip()


def get_db_connection():
    global _db_connection
    if _db_connection and _db_connection.closed == 0:
        return _db_connection

    pg_password = os.environ.get("PG_PASSWORD", "")
    if not pg_password:
        secret_id = os.environ.get("PG_PASSWORD_SECRET_ID", "")
        if not secret_id:
            raise RuntimeError("Neither PG_PASSWORD nor PG_PASSWORD_SECRET_ID is set")
        pg_password = _get_secret(secret_id)

    pg_host = os.environ["PG_HOST"]
    pg_db = os.environ["PG_DB"]
    pg_user = os.environ["PG_USER"]

    _db_connection = psycopg2.connect(
        host=pg_host,
        port=5432,
        dbname=pg_db,
        user=pg_user,
        password=pg_password,
        sslmode="require",
    )
    _db_connection.autocommit = True
    logger.info("DB connection established (host=%s db=%s)", pg_host, pg_db)
    return _db_connection