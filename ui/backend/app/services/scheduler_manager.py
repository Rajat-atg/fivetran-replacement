from __future__ import annotations

import logging
from typing import Any

import psycopg2
from google.api_core.exceptions import GoogleAPIError, NotFound
from google.cloud import scheduler_v1

logger = logging.getLogger("uvicorn.error")


def get_pipeline_scheduler_info(
    *,
    db_conn: psycopg2.extensions.connection,
    pipeline_id: str,
) -> dict[str, Any] | None:
    """
    Return { scheduler_job_name, region, project_id } for a pipeline_id.

    Reads scheduler_job_name from desired_spec_snapshot — tries nested
    structure first (new format), falls back to flat key (old format).

    Uses ORDER BY started_at DESC instead of is_current=TRUE because
    is_current is not yet written by the deployment flow.
    """
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                e.gcp_project_id                                                AS project_id,
                e.region                                                        AS region,
                COALESCE(
                    d.desired_spec_snapshot->'scheduler'->>'scheduler_job_name',
                    d.desired_spec_snapshot->>'scheduler_job_name'
                )                                                               AS scheduler_job_name,
                COALESCE(
                    d.desired_spec_snapshot->'scheduler'->>'scheduler_url',
                    NULL
                )                                                               AS scheduler_url
            FROM  pipelines p
            JOIN  environments e ON e.env_id = p.env_id
            LEFT  JOIN deployments d
                  ON  d.pipeline_id = p.pipeline_id::uuid
                  AND d.status      = 'SUCCEEDED'
            WHERE p.pipeline_id = %s::uuid
            ORDER BY d.started_at DESC NULLS LAST
            LIMIT 1
            """,
            (pipeline_id,),
        )
        row = cur.fetchone()

    if not row:
        return None

    project_id, region, scheduler_job_name, scheduler_url = row
    return {
        "project_id":         str(project_id or ""),
        "region":             str(region or ""),
        "scheduler_job_name": str(scheduler_job_name or ""),
        "scheduler_url":      str(scheduler_url or ""),
    }


def set_scheduler_job_paused(
    *,
    project_id: str,
    region: str,
    scheduler_job_name: str,
    paused: bool,
) -> dict[str, Any]:
    """
    Pause or resume a Cloud Scheduler job via google-cloud-scheduler v1.
    Returns { scheduler_job_name, state, paused }.
    """
    client = scheduler_v1.CloudSchedulerClient()
    job_path = client.job_path(project_id, region, scheduler_job_name)

    try:
        updated_job = client.pause_job(name=job_path) if paused \
                      else client.resume_job(name=job_path)
    except NotFound:
        raise ValueError(
            f"Scheduler job '{scheduler_job_name}' not found in "
            f"project='{project_id}' region='{region}'"
        )
    except GoogleAPIError as exc:
        raise RuntimeError(
            f"Cloud Scheduler API error for job '{scheduler_job_name}': {exc}"
        ) from exc

    state_name = scheduler_v1.Job.State(updated_job.state).name

    return {
        "scheduler_job_name": scheduler_job_name,
        "state":              state_name,
        "paused":             state_name == "PAUSED",
    }
