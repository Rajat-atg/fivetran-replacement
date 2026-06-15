from __future__ import annotations

import os
import uuid
from datetime import datetime
from typing import Any, Optional

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
import os

load_dotenv()
GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID")

def insert_deployment(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
    config_version: int,
    desired_spec_snapshot: dict[str, Any],
    status: str,
    triggered_by: str,
) -> str:
    deployment_id = str(uuid.uuid4())
    started_at = datetime.utcnow()

    with db_conn as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO deployments (
                    deployment_id,
                    pipeline_id,
                    config_version,
                    desired_spec_snapshot,
                    status,
                    started_at,
                    triggered_by
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    deployment_id,
                    pipeline_id,
                    config_version,
                    psycopg2.extras.Json(desired_spec_snapshot),
                    status,
                    started_at,
                    triggered_by,
                ),
            )
        conn.commit()

    return deployment_id


def get_deployment_by_id(
        db_conn: psycopg2.extensions.connection, 
        deployment_id: str) -> Optional[dict[str, Any]]:
    with db_conn as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT *
                FROM deployments
                WHERE deployment_id = %s
                """,
                (deployment_id,),
            )
            row = cur.fetchone()
            return dict(row) if row else None


def upsert_deployment_status(
    *,
    db_conn: psycopg2.extensions.connection,
    deployment_id: str,
    pipeline_id: str | None,
    status: str,
    stage: str,
    triggered_by: str,
    config_version: int = 1,
    desired_spec_snapshot: dict[str, Any] | None = None,
    error_message: str | None = None,
    mark_ended: bool = False,
) -> None:
    now = datetime.utcnow()
    snapshot = desired_spec_snapshot or {}
    stage_payload = {**snapshot, "stage": stage}
    ended_at = now if mark_ended else None

    # SCD2: a deployment becomes the current version when it succeeds.
    is_new_current = status == "SUCCEEDED" and mark_ended
    effective_from = now if is_new_current else None

    with db_conn as conn:
        with conn.cursor() as cur:
            # SCD2: expire the previous current deployment for this pipeline before
            # inserting the new current one, so is_current=TRUE is unique per pipeline.
            if is_new_current and pipeline_id:
                cur.execute(
                    """
                    UPDATE deployments
                    SET is_current   = FALSE,
                        effective_to = %s
                    WHERE pipeline_id = %s
                      AND is_current  = TRUE
                      AND deployment_id != %s
                    """,
                    (now, pipeline_id, deployment_id),
                )

            cur.execute(
                """
                INSERT INTO deployments (
                    deployment_id,
                    pipeline_id,
                    config_version,
                    desired_spec_snapshot,
                    status,
                    error_message,
                    started_at,
                    ended_at,
                    triggered_by,
                    effective_from,
                    is_current
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (deployment_id) DO UPDATE SET
                    pipeline_id           = COALESCE(EXCLUDED.pipeline_id, deployments.pipeline_id),
                    config_version        = EXCLUDED.config_version,
                    desired_spec_snapshot = EXCLUDED.desired_spec_snapshot,
                    status                = EXCLUDED.status,
                    error_message         = EXCLUDED.error_message,
                    ended_at              = COALESCE(EXCLUDED.ended_at, deployments.ended_at),
                    triggered_by          = EXCLUDED.triggered_by,
                    effective_from        = COALESCE(EXCLUDED.effective_from, deployments.effective_from),
                    is_current            = CASE
                                               WHEN EXCLUDED.is_current THEN TRUE
                                               ELSE deployments.is_current
                                           END
                """,
                (
                    deployment_id,
                    pipeline_id,
                    config_version,
                    psycopg2.extras.Json(stage_payload),
                    status,
                    error_message,
                    now,
                    ended_at,
                    triggered_by,
                    effective_from,
                    is_new_current,
                ),
            )
        conn.commit()
