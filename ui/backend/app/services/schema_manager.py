from __future__ import annotations

import os
import time
from pathlib import Path

import psycopg2


def _discover_repo_root() -> Path:
    env_root = os.getenv("REPO_ROOT")
    if env_root:
        resolved = Path(env_root).expanduser().resolve()
        if not (resolved / "scripts" / "bootstrap_streaming_control_plane.sh").exists():
            raise RuntimeError(
                "Invalid REPO_ROOT: expected scripts/bootstrap_streaming_control_plane.sh under repo root"
            )
        return resolved

    current = Path(__file__).resolve()
    for candidate in [current, *current.parents]:
        if (
            (candidate / "scripts" / "bootstrap_streaming_control_plane.sh").exists()
            and (candidate / "db" / "schema").exists()
        ):
            return candidate
    raise RuntimeError("Could not discover repository root. Set REPO_ROOT explicitly.")


REPO_ROOT = _discover_repo_root()
DEFAULT_SCHEMA_PATH = REPO_ROOT / "db" / "schema" / "control_plane_data_plane.sql"


def apply_control_plane_schema(
    *,
    db_conn: psycopg2.extensions.connection | None = None,
    schema_path: Path | None = None,
    max_attempts: int = 8,
    sleep_seconds: int = 15,
) -> dict[str, object]:
    sql_path = (schema_path or DEFAULT_SCHEMA_PATH).expanduser().resolve()
    if not sql_path.exists():
        raise FileNotFoundError(f"Schema file not found: {sql_path}")

    sql = sql_path.read_text(encoding="utf-8")
    last_error: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            with db_conn.cursor() as cur:
                cur.execute(sql)
            db_conn.commit()
            return {"ok": True, "attempt": attempt, "schema_path": str(sql_path)}
        except Exception as exc:  # noqa: BLE001 - propagate final detailed error after retries
            last_error = exc
            try:
                db_conn.rollback()
            except Exception:
                pass
            if attempt < max_attempts:
                time.sleep(sleep_seconds)

    raise RuntimeError(
        f"Failed to apply schema after {max_attempts} attempts: {last_error}"
    ) from last_error
