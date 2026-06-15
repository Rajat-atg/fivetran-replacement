from __future__ import annotations

from types import SimpleNamespace

import pytest

from app.services.test_runner import run_test_gate


def test_run_test_gate_skipped(monkeypatch):
    monkeypatch.setenv("DEPLOYMENT_TEST_GATES_ENABLED", "false")
    result = run_test_gate("post_terraform")
    assert result["skipped"] is True


def test_run_test_gate_failure_raises(monkeypatch):
    monkeypatch.setenv("DEPLOYMENT_TEST_GATES_ENABLED", "true")
    monkeypatch.setattr(
        "app.services.test_runner.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(returncode=1, stdout="bad", stderr="boom"),
    )
    with pytest.raises(RuntimeError):
        run_test_gate("post_db_seed")
