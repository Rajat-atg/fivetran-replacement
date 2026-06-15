from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path


def _discover_backend_root() -> Path:
    current = Path(__file__).resolve()
    # .../backend/app/services/test_runner.py -> .../backend
    return current.parents[2]


BACKEND_ROOT = _discover_backend_root()


def _env_flag(name: str, default: str) -> bool:
    return os.getenv(name, default).strip().lower() in {"1", "true", "yes", "on"}


def run_test_gate(checkpoint: str) -> dict[str, str | int | bool]:
    """Run a test checkpoint command and fail-fast on non-zero exit code."""

    if not _env_flag("DEPLOYMENT_TEST_GATES_ENABLED", "true"):
        return {"ok": True, "skipped": True, "checkpoint": checkpoint}

    command_env_name = f"DEPLOYMENT_TEST_COMMAND_{checkpoint.upper()}"
    command = os.getenv(command_env_name)
    if not command:
        command = f"python3 -m pytest -m {checkpoint} -q"

    proc = subprocess.run(
        shlex.split(command),
        cwd=BACKEND_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    if proc.returncode != 0:
        output = "\n".join(
            line for line in [proc.stdout.strip(), proc.stderr.strip()] if line
        )
        raise RuntimeError(
            f"Test gate '{checkpoint}' failed with exit code {proc.returncode}. "
            f"Command: {command}. Output:\n{output}"
        )

    return {
        "ok": True,
        "skipped": False,
        "checkpoint": checkpoint,
        "command": command,
        "exit_code": proc.returncode,
    }
