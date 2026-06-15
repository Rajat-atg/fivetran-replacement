"""
batch_trigger.py — On-demand single-table batch trigger service.

Flow:
  1. Call generate_dags.py --ondemand-* to write a temp DAG file.
  2. Upload DAG file to the Cloud Composer GCS DAGs bucket.
  3. Poll the Airflow REST API until the DAG is registered (Composer picks up new
     files within ~30 s on average).
  4. Trigger a DAG run and return (dag_id, dag_run_id).
  5. Provide a status-check helper that, on terminal state, cleans up the temp
     DAG from GCS and from the Airflow metadata DB.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

import requests
from google.auth.transport.requests import Request as GoogleRequest
from google.oauth2 import id_token as google_id_token

logger = logging.getLogger("uvicorn.error")

# ---------------------------------------------------------------------------
# Env-var helpers
# ---------------------------------------------------------------------------

_REPO_ROOT = Path(os.getenv("REPO_ROOT") or Path(__file__).resolve().parents[4])
_GENERATE_DAGS_SCRIPT = _REPO_ROOT / "batch" / "dag_generator" / "generate_dags.py"
_DAG_CONFIG_PATH = _REPO_ROOT / "batch" / "dag_generator" / "dag_config.json"

# Number of seconds to wait for Airflow to detect a newly uploaded DAG.
_DAG_DETECT_TIMEOUT_S = 120
_DAG_DETECT_POLL_S = 5


def _get_composer_dags_bucket() -> str:
    bucket = os.getenv("COMPOSER_DAGS_BUCKET", "").strip().rstrip("/")
    if not bucket:
        raise RuntimeError(
            "Missing COMPOSER_DAGS_BUCKET env var (e.g. gs://your-composer-bucket/dags)"
        )
    return bucket


def _get_airflow_url() -> str:
    url = os.getenv("COMPOSER_AIRFLOW_URL", "").strip().rstrip("/")
    if not url:
        raise RuntimeError(
            "Missing COMPOSER_AIRFLOW_URL env var (Composer 2 web server URL)"
        )
    return url


def _get_pg_conn_str() -> str:
    conn = os.getenv("CONTROL_PLANE_PG_URL", "").strip()
    if not conn:
        raise RuntimeError("Missing CONTROL_PLANE_PG_URL env var")
    return conn


# ---------------------------------------------------------------------------
# Airflow REST API auth (Composer 2 — OIDC)
# ---------------------------------------------------------------------------

def _airflow_headers(airflow_url: str) -> dict[str, str]:
    """Return Authorization headers for the Airflow REST API on Composer 2."""
    request = GoogleRequest()
    token = google_id_token.fetch_id_token(request, airflow_url)
    return {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }


# ---------------------------------------------------------------------------
# DAG generation
# ---------------------------------------------------------------------------

def _generate_ondemand_dag_file(
    table_config_id: str,
    load_mode: str,
    run_id: str,
    output_dir: Path,
) -> tuple[str, Path]:
    """
    Invoke generate_dags.py --ondemand-* and return (dag_id, dag_file_path).
    """
    cmd = [
        sys.executable,
        str(_GENERATE_DAGS_SCRIPT),
        "--config", str(_DAG_CONFIG_PATH),
        "--ondemand-table-config-id", table_config_id,
        "--ondemand-load-mode", load_mode,
        "--ondemand-run-id", run_id,
        "--output-dir", str(output_dir),
    ]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            f"generate_dags.py failed (rc={result.returncode}): "
            f"{result.stderr.strip() or result.stdout.strip()}"
        )

    # Parse the machine-readable line: ONDEMAND_RESULT:<dag_id>:<dag_path>
    for line in result.stdout.splitlines():
        if line.startswith("ONDEMAND_RESULT:"):
            _, dag_id, dag_path_str = line.split(":", 2)
            return dag_id.strip(), Path(dag_path_str.strip())

    raise RuntimeError(
        f"generate_dags.py did not emit ONDEMAND_RESULT marker.\n"
        f"stdout: {result.stdout[:500]}"
    )


# ---------------------------------------------------------------------------
# GCS upload / delete
# ---------------------------------------------------------------------------

def _gcs_upload(local_path: Path, gcs_uri: str, project: str) -> None:
    """Upload a file to GCS using gcloud storage cp."""
    cmd = ["gcloud", "storage", "cp", str(local_path), gcs_uri, "--project", project]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        raise RuntimeError(
            f"GCS upload failed: {result.stderr.strip() or result.stdout.strip()}"
        )


def _upload_batch_dag_dependencies(composer_dags_bucket: str, project: str) -> None:
    """Upload shared modules imported by generated batch DAGs."""
    bucket = composer_dags_bucket.strip().rstrip("/")
    dag_util_src = _REPO_ROOT / "batch" / "utilities" / "dag_util.py"
    dq_handlers_dir = _REPO_ROOT / "data_quality" / "src" / "dq_handlers"

    files_to_upload: list[tuple[Path, str]] = [(dag_util_src, f"{bucket}/dag_util.py")]
    if not dq_handlers_dir.exists():
        raise RuntimeError(
            f"DQ handlers directory not found: {dq_handlers_dir}. "
            "The backend image must include data_quality/src/dq_handlers before triggering batch DAGs."
        )
    dq_handler_sources = sorted(dq_handlers_dir.rglob("*.py"))
    if not any(src.name == "batch_handler.py" for src in dq_handler_sources):
        raise RuntimeError(f"batch_handler.py not found under {dq_handlers_dir}")
    for src in dq_handler_sources:
        rel = src.relative_to(dq_handlers_dir)
        files_to_upload.append((src, f"{bucket}/dq_handlers/{rel.as_posix()}"))

    for src, dest in files_to_upload:
        if not src.exists():
            raise RuntimeError(f"Required batch DAG dependency not found: {src}")
        _gcs_upload(src, dest, project)


def _gcs_delete(gcs_uri: str, project: str) -> None:
    """Delete a file from GCS using gcloud storage rm (best-effort)."""
    cmd = ["gcloud", "storage", "rm", gcs_uri, "--project", project]
    result = subprocess.run(cmd, capture_output=True, text=True)
    if result.returncode != 0:
        logger.warning("GCS delete failed (best-effort): %s", result.stderr.strip())


def _resolve_gcs_project() -> str:
    project = (
        os.getenv("BACKEND_GCP_PROJECT_ID")
        or os.getenv("GCP_PROJECT_ID")
        or ""
    ).strip()
    if not project:
        raise RuntimeError(
            "Missing GCP project ID. Set BACKEND_GCP_PROJECT_ID or GCP_PROJECT_ID."
        )
    return project


def _require_value(value: str | None, message: str) -> str:
    resolved = (value or "").strip().rstrip("/")
    if not resolved:
        raise RuntimeError(message)
    return resolved


# ---------------------------------------------------------------------------
# Airflow REST API helpers
# ---------------------------------------------------------------------------

def _airflow_get(airflow_url: str, path: str) -> dict[str, Any]:
    url = f"{airflow_url}/api/v1{path}"
    resp = requests.get(url, headers=_airflow_headers(airflow_url), timeout=20)
    resp.raise_for_status()
    return resp.json()


def _airflow_post(airflow_url: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
    url = f"{airflow_url}/api/v1{path}"
    resp = requests.post(
        url,
        headers=_airflow_headers(airflow_url),
        json=body,
        timeout=20,
    )
    resp.raise_for_status()
    return resp.json()


def _airflow_delete(airflow_url: str, path: str) -> None:
    url = f"{airflow_url}/api/v1{path}"
    resp = requests.delete(url, headers=_airflow_headers(airflow_url), timeout=20)
    if resp.status_code not in (200, 204, 404):
        logger.warning("Airflow DELETE %s returned %s (best-effort)", path, resp.status_code)


def _wait_for_dag_registered(dag_id: str, airflow_url: str) -> None:
    """Poll until Airflow has registered the DAG or timeout is reached."""
    deadline = time.monotonic() + _DAG_DETECT_TIMEOUT_S
    while time.monotonic() < deadline:
        try:
            _airflow_get(airflow_url, f"/dags/{dag_id}")
            logger.info("Airflow registered DAG: %s", dag_id)
            return
        except requests.HTTPError as exc:
            if exc.response is not None and exc.response.status_code == 404:
                time.sleep(_DAG_DETECT_POLL_S)
                continue
            raise
    raise TimeoutError(
        f"Airflow did not register DAG '{dag_id}' within {_DAG_DETECT_TIMEOUT_S}s"
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def trigger_ondemand_dag(
    table_config_id: str,
    load_mode: str,
    triggered_by: str,
    airflow_url: str | None = None,
    composer_dags_bucket: str | None = None,
    gcp_project_id: str | None = None,
) -> dict[str, str]:
    """
    Generate a temp on-demand DAG, upload it to Composer, and trigger a run.

    Returns:
        {
            "dag_id":     "<temp_ondemand_…>",
            "dag_run_id": "<airflow run id>",
            "run_id":     "<8-char suffix used in dag_id>",
            "gcs_uri":    "<gs://…/dag_id.py>",
        }
    """
    run_id = str(uuid.uuid4())[:8]
    airflow_url = _require_value(
        airflow_url or os.getenv("COMPOSER_AIRFLOW_URL", "").strip() or None,
        "Missing composer_airflow_url platform config or COMPOSER_AIRFLOW_URL env var",
    )
    composer_dags_bucket = _require_value(
        composer_dags_bucket or os.getenv("COMPOSER_DAGS_BUCKET", "").strip() or None,
        "Missing composer_dags_bucket platform config or COMPOSER_DAGS_BUCKET env var",
    )
    project = _require_value(
        gcp_project_id
        or os.getenv("BACKEND_GCP_PROJECT_ID", "").strip()
        or os.getenv("GCP_PROJECT_ID", "").strip()
        or None,
        "Missing target_project platform config or BACKEND_GCP_PROJECT_ID/GCP_PROJECT_ID env var",
    )

    with tempfile.TemporaryDirectory() as tmp_dir:
        dag_id, dag_file = _generate_ondemand_dag_file(
            table_config_id=table_config_id,
            load_mode=load_mode,
            run_id=run_id,
            output_dir=Path(tmp_dir),
        )

        _upload_batch_dag_dependencies(composer_dags_bucket, project)
        gcs_uri = f"{composer_dags_bucket}/{dag_file.name}"
        _gcs_upload(dag_file, gcs_uri, project)
        logger.info("Uploaded temp DAG to %s", gcs_uri)

    # Wait for Composer to parse and register the DAG
    _wait_for_dag_registered(dag_id, airflow_url)

    # Trigger a DAG run
    dag_run_body = {
        "dag_run_id": f"ondemand_{run_id}_{int(time.time())}",
        "conf": {
            "table_config_id": table_config_id,
            "load_mode": load_mode,
            "triggered_by": triggered_by,
        },
    }
    dag_run = _airflow_post(airflow_url, f"/dags/{dag_id}/dagRuns", dag_run_body)
    dag_run_id = dag_run["dag_run_id"]

    logger.info("Triggered DAG run %s / %s", dag_id, dag_run_id)
    return {
        "dag_id": dag_id,
        "dag_run_id": dag_run_id,
        "run_id": run_id,
        "gcs_uri": gcs_uri,
    }


def trigger_existing_dag(
    dag_id: str,
    *,
    triggered_by: str,
    conf: dict[str, Any] | None = None,
    dag_run_id: str | None = None,
) -> dict[str, str]:
    """Trigger an already-deployed DAG and return its Airflow run id."""
    airflow_url = _get_airflow_url()
    resolved_run_id = dag_run_id or f"bootstrap_{str(uuid.uuid4())[:8]}_{int(time.time())}"
    dag_run = _airflow_post(
        airflow_url,
        f"/dags/{dag_id}/dagRuns",
        {
            "dag_run_id": resolved_run_id,
            "conf": {
                "triggered_by": triggered_by,
                **(conf or {}),
            },
        },
    )
    return {
        "dag_id": dag_id,
        "dag_run_id": str(dag_run["dag_run_id"]),
    }


def get_ondemand_dag_status(
    dag_id: str,
    dag_run_id: str,
    gcs_uri: str,
    airflow_url: str | None = None,
    gcp_project_id: str | None = None,
) -> dict[str, Any]:
    """
    Fetch the current state of an on-demand DAG run.
    On terminal state (success / failed), clean up the temp DAG from GCS and Airflow.

    Returns:
        {
            "state":      "<queued|running|success|failed>",
            "dag_id":     "…",
            "dag_run_id": "…",
            "cleaned_up": bool,
        }
    """
    airflow_url = _require_value(
        airflow_url or os.getenv("COMPOSER_AIRFLOW_URL", "").strip() or None,
        "Missing composer_airflow_url platform config or COMPOSER_AIRFLOW_URL env var",
    )
    project = _require_value(
        gcp_project_id
        or os.getenv("BACKEND_GCP_PROJECT_ID", "").strip()
        or os.getenv("GCP_PROJECT_ID", "").strip()
        or None,
        "Missing target_project platform config or BACKEND_GCP_PROJECT_ID/GCP_PROJECT_ID env var",
    )

    dag_run = _airflow_get(airflow_url, f"/dags/{dag_id}/dagRuns/{dag_run_id}")
    state = dag_run.get("state", "unknown")

    cleaned_up = False
    terminal_states = {"success", "failed"}
    if state in terminal_states:
        # Best-effort cleanup — do not raise on failures
        try:
            _gcs_delete(gcs_uri, project)
        except Exception as exc:
            logger.warning("GCS cleanup failed: %s", exc)

        try:
            _airflow_delete(airflow_url, f"/dags/{dag_id}")
        except Exception as exc:
            logger.warning("Airflow DAG delete failed: %s", exc)

        cleaned_up = True
        logger.info("Cleaned up temp DAG %s (state=%s)", dag_id, state)

    return {
        "state": state,
        "dag_id": dag_id,
        "dag_run_id": dag_run_id,
        "cleaned_up": cleaned_up,
    }
