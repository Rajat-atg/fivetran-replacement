from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest


def _repo_root() -> Path:
    current = Path(__file__).resolve()
    for candidate in (current, *current.parents):
        if (candidate / "streaming" / "src").is_dir():
            return candidate
    raise RuntimeError("Could not locate repository root containing streaming/src")


REPO_ROOT = _repo_root()
STREAMING_SRC = REPO_ROOT / "streaming" / "src"


def _load_streaming_module(module_name: str, file_name: str):
    if str(STREAMING_SRC) not in sys.path:
        sys.path.insert(0, str(STREAMING_SRC))
    if "psycopg2.extras" in sys.modules and not hasattr(sys.modules["psycopg2.extras"], "execute_values"):
        sys.modules["psycopg2.extras"].execute_values = lambda *args, **kwargs: None
    if file_name == "main.py":
        sys.modules.pop("utils", None)
    spec = importlib.util.spec_from_file_location(module_name, STREAMING_SRC / file_name)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module


class _Request:
    def __init__(self, payload):
        self._payload = payload

    def get_json(self, silent=True):
        return self._payload


def test_extract_request_context_uses_payload_pipeline_id(monkeypatch):
    module = _load_streaming_module("streaming_cf_main_request_test", "main.py")
    monkeypatch.delenv("PIPELINE_ID", raising=False)

    pipeline_id, trigger = module._extract_request_context(
        _Request(
            {
                "pipeline_id": "11111111-1111-1111-1111-111111111111",
                "trigger": "cloud-scheduler",
            }
        )
    )

    assert pipeline_id == "11111111-1111-1111-1111-111111111111"
    assert trigger == "cloud-scheduler"


def test_extract_request_context_rejects_missing_pipeline_id(monkeypatch):
    module = _load_streaming_module("streaming_cf_main_missing_test", "main.py")
    monkeypatch.delenv("PIPELINE_ID", raising=False)

    with pytest.raises(ValueError, match="pipeline_id is required"):
        module._extract_request_context(_Request({"trigger": "cloud-scheduler"}))


def test_configure_sinks_resets_warm_invocation_state(monkeypatch):
    monkeypatch.setenv("GCP_PROJECT_ID", "default-project")
    module = _load_streaming_module("streaming_cf_utils_sink_test", "utils.py")
    module.GCP_PROJECT_ID = "default-project"

    module._bq_client = object()
    module._pubsub_publisher = object()
    module.configure_sinks(
        {
            "gcp_bq_sink": {
                "project_id": "project-a",
                "dataset_id": "dataset_a",
                "table_id": "table_a",
            },
            "gcp_pubsub_sink": {
                "project_id": "project-a",
                "topic": "topic-a",
            },
        }
    )

    assert module.BQ_PROJECT == "project-a"
    assert module.BQ_DATASET == "dataset_a"
    assert module.BQ_TABLE == "table_a"
    assert module.PUBSUB_PROJECT == "project-a"
    assert module.PUBSUB_TOPIC == "topic-a"
    assert module._bq_client is None
    assert module._pubsub_publisher is None

    module._bq_client = object()
    module._pubsub_publisher = object()
    module.configure_sinks({})

    assert module.BQ_PROJECT == "default-project"
    assert module.BQ_DATASET == ""
    assert module.BQ_TABLE == ""
    assert module.PUBSUB_PROJECT == "default-project"
    assert module.PUBSUB_TOPIC == ""
    assert module._bq_client is None
    assert module._pubsub_publisher is None
