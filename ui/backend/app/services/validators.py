from __future__ import annotations

import re
import socket
from urllib.parse import urlparse

from google.cloud import bigquery, pubsub_v1
import boto3
from botocore.exceptions import ClientError
import psycopg2

from app.services.batch_db_connectivity import JumpHostConfig, open_db_connection


def validate_sqs_queue(
    aws_access_key_id: str,
    aws_secret_access_key: str,
    aws_region: str,
    sqs_queue_url: str | None = None,
    sqs_queue_name: str | None = None,
) -> dict:
    if not sqs_queue_url and not sqs_queue_name:
        raise ValueError("Provide sqs_queue_url or sqs_queue_name")

    sqs = boto3.client(
        "sqs",
        aws_access_key_id=aws_access_key_id,
        aws_secret_access_key=aws_secret_access_key,
        region_name=aws_region,
    )

    if not sqs_queue_url:
        sqs_queue_url = sqs.get_queue_url(
            QueueName=sqs_queue_name
        )["QueueUrl"]

    attrs = sqs.get_queue_attributes(
        QueueUrl=sqs_queue_url,
        AttributeNames=["QueueArn", "ApproximateNumberOfMessages"],
    )

    return {
        "queue_url": sqs_queue_url,
        "queue_arn": attrs["Attributes"].get("QueueArn"),
        "approx_messages": attrs["Attributes"].get("ApproximateNumberOfMessages"),
    }


def normalize_topic_name(project_id: str, topic_id: str) -> str:
    if topic_id.startswith("projects/"):
        return topic_id
    return f"projects/{project_id}/topics/{topic_id}"


def validate_pubsub_topic(project_id: str, topic_id: str) -> str:
    topic_name = normalize_topic_name(project_id, topic_id)
    client = pubsub_v1.PublisherClient()
    client.get_topic(request={"topic": topic_name})
    return topic_name


def validate_bq_table(project_id: str, dataset_id: str, table_id: str) -> str:
    table_ref = f"{project_id}.{dataset_id}.{table_id}"
    client = bigquery.Client(project=project_id)

    # Existence/readability check only.
    client.get_table(table_ref)

    return table_ref


def _parse_jdbc_url(jdbc_url: str) -> dict:
    """Return {host, port, database} parsed from a JDBC URL.

    Supported formats:
      jdbc:postgresql://host:5432/mydb
      jdbc:mysql://host:3306/mydb
      jdbc:sqlserver://host:1433;databaseName=mydb
    """
    jdbc_url = jdbc_url.strip()
    if not jdbc_url.lower().startswith("jdbc:"):
        raise ValueError("Not a valid JDBC URL — must start with 'jdbc:'")

    rest = jdbc_url[5:]  # strip 'jdbc:'

    if rest.lower().startswith("sqlserver://"):
        m = re.match(
            r"[Ss][Qq][Ll][Ss]erver://([^:;/]+)(?::(\d+))?(?:.*[;,]databaseName=([^;,]+))?",
            rest,
        )
        if not m:
            raise ValueError("Cannot parse SQL Server JDBC URL")
        host = m.group(1)
        port = int(m.group(2)) if m.group(2) else 1433
        database = m.group(3) or ""
    else:
        parsed = urlparse(rest)
        host = parsed.hostname or ""
        port = parsed.port or (5432 if "postgresql" in rest.lower() else 3306)
        database = parsed.path.lstrip("/") if parsed.path else ""

    if not host:
        raise ValueError("Could not extract host from JDBC URL")

    return {"host": host, "port": port, "database": database}


def validate_db_source(
    db_type: str,
    jdbc_url: str,
    username: str,
    password: str,
    db_name: str | None = None,
    connection_mode: str = "direct",
    jump_host_cfg: JumpHostConfig | None = None,
) -> dict:
    """Open a test connection to the source database and return server info.

    For postgres: full auth check via psycopg2 + schema list.
    For mysql / mssql: TCP reachability check only (no native driver available
    in the backend runtime; Dataflow handles the actual JDBC connection).

    db_name overrides the database name parsed from jdbc_url when provided.
    """
    parsed = _parse_jdbc_url(jdbc_url)
    host, port, database = parsed["host"], parsed["port"], parsed["database"]
    database = db_name or database

    if db_type == "postgres":
        try:
            with open_db_connection(
                db_type=db_type,
                jdbc_url=jdbc_url,
                username=username,
                password=password,
                db_name=database,
                connection_mode=connection_mode,
                jump_host_cfg=jump_host_cfg,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT version()")
                    server_version = (cur.fetchone() or [""])[0]
                    cur.execute(
                        "SELECT schema_name FROM information_schema.schemata "
                        "WHERE schema_name NOT IN ('pg_catalog','information_schema','pg_toast') "
                        "ORDER BY schema_name"
                    )
                    accessible_schemas = [row[0] for row in cur.fetchall()]
        except Exception as exc:
            raise ValueError(str(exc)) from exc

        return {
            "valid": True,
            "server_version": server_version,
            "accessible_schemas": accessible_schemas,
        }

    try:
        if connection_mode == "direct":
            with socket.create_connection((host, port), timeout=10):
                pass
        else:
            with open_db_connection(
                db_type="mysql" if db_type == "mysql" else db_type,
                jdbc_url=jdbc_url,
                username=username,
                password=password,
                db_name=database,
                connection_mode=connection_mode,
                jump_host_cfg=jump_host_cfg,
            ):
                pass
    except OSError as exc:
        raise ValueError(f"Cannot reach {host}:{port} — {exc}") from exc
    except Exception as exc:
        raise ValueError(str(exc)) from exc

    return {
        "valid": True,
        "server_version": None,
        "accessible_schemas": [],
    }
