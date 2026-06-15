import os
import psycopg2
from google.cloud import secretmanager


def _get_secret(secret_id: str, project_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(name=name).payload.data.decode("utf-8").strip()


def get_connection():
    project_id = os.environ["GCP_PROJECT_ID"]
    host     = os.environ["PG_HOST"]
    db       = os.environ["PG_DB"]
    user     = os.environ["PG_USER"]
    password_secret = os.environ.get("PG_PASSWORD_SECRET_ID", "")
    port     = int(os.environ.get("PG_PORT", "5432"))

    if password_secret:
        password = _get_secret(password_secret, project_id)
    else:
        password = os.environ["PG_PASSWORD"]

    return psycopg2.connect(
        port=port,
        host=host,
        dbname=db,
        user=user,
        password=password,
        connect_timeout=10,
        sslmode="require",
    )
