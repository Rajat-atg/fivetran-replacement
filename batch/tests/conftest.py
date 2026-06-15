"""
conftest.py — pytest fixtures for the batch DAG generator test suite (v2).

The fixtures connect to a running PostgreSQL control-plane DB (seeded via
docker-compose.test.yml or a locally running instance) and ensure the
generated DAG output directory is clean before each test run.

Environment variable
--------------------
  CONTROL_PLANE_PG_URL  — PostgreSQL DSN for the control-plane DB.
                          Defaults to the docker-compose test value.
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Generator

import psycopg2
import psycopg2.extras
import pytest

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
_REPO_ROOT = Path(__file__).resolve().parents[2]
_SCHEMA_SQL = _REPO_ROOT / "db" / "schema" / "control_plane_data_plane.sql"
_SEED_SQL = _REPO_ROOT / "batch" / "dag_generator" / "samples" / "seed_batch_test_data.sql"
_GENERATOR = _REPO_ROOT / "batch" / "dag_generator" / "generate_dags.py"

_DEFAULT_PG_URL = "postgresql://cp_user:cp_password@localhost:5433/control_plane"

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _pg_url() -> str:
    return os.environ.get("CONTROL_PLANE_PG_URL", _DEFAULT_PG_URL)


def _wait_for_db(dsn: str, retries: int = 20, delay: float = 2.0) -> None:
    """Block until the DB accepts connections."""
    import time
    for attempt in range(retries):
        try:
            conn = psycopg2.connect(dsn)
            conn.close()
            return
        except psycopg2.OperationalError:
            if attempt == retries - 1:
                raise
            time.sleep(delay)


# ---------------------------------------------------------------------------
# Session-scoped: DB connection + schema/seed guarantee
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def pg_dsn() -> str:
    """Return the PostgreSQL DSN and block until the DB is reachable."""
    dsn = _pg_url()
    _wait_for_db(dsn)
    return dsn


@pytest.fixture(scope="session")
def pg_conn(pg_dsn: str):
    """Return a psycopg2 connection (autocommit) to the control-plane DB."""
    conn = psycopg2.connect(pg_dsn)
    conn.autocommit = True
    yield conn
    conn.close()


@pytest.fixture(scope="session")
def seeded_db(pg_conn) -> None:
    """
    Guarantee the control-plane schema and test seed data are present.

    If the `environments` table already has the test env row this fixture is
    a no-op (idempotent for reruns).  When the row is missing it applies the
    schema DDL and seed DML — useful when running against a freshly started
    Postgres container outside of docker-compose init scripts.
    """
    cur = pg_conn.cursor()

    # Check if test env already seeded
    cur.execute(
        "SELECT 1 FROM environments WHERE env_id = 'a0000000-0000-0000-0000-000000000001'"
    )
    if cur.fetchone():
        cur.close()
        return  # already seeded

    # Apply schema
    cur.execute(_SCHEMA_SQL.read_text())

    # Apply seed
    cur.execute(_SEED_SQL.read_text())
    cur.close()


# ---------------------------------------------------------------------------
# Module-scoped: shared output directory and generator runner.
# Must be module-scoped to match the module-scoped generated_dag_files /
# dags_by_id fixtures in the test file.  tmp_path_factory (not tmp_path)
# is used because tmp_path is function-scoped only.
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def dag_output_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Return a shared temporary directory for generated DAG files."""
    return tmp_path_factory.mktemp("generated_dags")


# ---------------------------------------------------------------------------
# Helper: run the DAG generator CLI
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def run_generator(pg_dsn: str, dag_output_dir: Path, seeded_db):
    """
    Factory fixture that runs generate_dags.py with custom arguments.

    Usage inside a test::

        def test_something(run_generator, dag_output_dir):
            result = run_generator()          # generate all jobs
            result = run_generator("--dry-run")
            result = run_generator("--job-id", "c0000000-0000-0000-0000-000000000001")
    """

    def _run(*extra_args: str) -> subprocess.CompletedProcess:
        env = {
            **os.environ,
            "CONTROL_PLANE_PG_URL": pg_dsn,
            "BATCH_REPO_ROOT": str(_REPO_ROOT),
        }
        cmd = [
            sys.executable,
            str(_GENERATOR),
            "--output-dir", str(dag_output_dir),
            *extra_args,
        ]
        return subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=env,
            cwd=str(_REPO_ROOT),
        )

    return _run


# ---------------------------------------------------------------------------
# Helper: run the on-demand DAG generator (--ondemand CLI mode, v2)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def run_ondemand_generator(pg_dsn: str, seeded_db):
    """
    Factory fixture that runs generate_dags.py in --ondemand mode.

    Usage inside a test::

        def test_something(run_ondemand_generator, tmp_path):
            result, dag_id, dag_path = run_ondemand_generator(
                table_config_id="d0000000-...",
                load_mode="incremental",
                run_id="mytest",
                output_dir=tmp_path,
            )

    Returns (CompletedProcess, dag_id: str, dag_path: Path).
    dag_id and dag_path are empty string / Path(".") on failure.
    """

    def _run(
        *,
        table_config_id: str,
        load_mode: str,
        run_id: str,
        output_dir,
    ):
        env = {
            **os.environ,
            "CONTROL_PLANE_PG_URL": pg_dsn,
            "BATCH_REPO_ROOT": str(_REPO_ROOT),
        }
        cmd = [
            sys.executable,
            str(_GENERATOR),
            "--ondemand-table-config-id", table_config_id,
            "--ondemand-load-mode", load_mode,
            "--ondemand-run-id", run_id,
            "--output-dir", str(output_dir),
        ]
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            env=env,
            cwd=str(_REPO_ROOT),
        )

        dag_id = ""
        dag_path = Path(".")
        for line in result.stdout.splitlines():
            if line.startswith("ONDEMAND_RESULT:"):
                _, dag_id, dag_path_str = line.split(":", 2)
                dag_id = dag_id.strip()
                dag_path = Path(dag_path_str.strip())
                break

        return result, dag_id, dag_path

    return _run
