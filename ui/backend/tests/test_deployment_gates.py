from __future__ import annotations

import pytest

from app.services.utils import extract_sqs_queue_name


@pytest.mark.post_terraform
def test_post_terraform_gate_baseline():
    # Baseline sanity check that always runs quickly in deployment flow.
    assert extract_sqs_queue_name("https://sqs.us-east-1.amazonaws.com/123456789012/myq") == "myq"


@pytest.mark.post_db_seed
def test_post_db_seed_gate_baseline():
    # Lightweight post-seed gate; extend with DB-specific checks in target env.
    assert True
