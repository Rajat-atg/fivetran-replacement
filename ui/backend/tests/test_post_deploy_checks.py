from __future__ import annotations

from app.services.post_deploy_checks import CheckContext, run_post_deploy_checks


def test_run_post_deploy_checks_uses_terraform_outputs(monkeypatch):
    monkeypatch.setattr(
        "app.services.post_deploy_checks.run_permission_checks",
        lambda ctx: {"ok": True, "checks": [{"scheduler_job_name": ctx.scheduler_job_name}], "failed_checks": []},
    )

    def fake_run_json(cmd):
        if cmd[:4] == ["gcloud", "scheduler", "jobs", "describe"]:
            assert cmd[4] == "job-from-tf"
            return {"name": "job-from-tf", "state": "ENABLED"}
        if cmd[:4] == ["gcloud", "sql", "instances", "list"]:
            return [{"name": "sql-1"}]
        return {}

    monkeypatch.setattr("app.services.post_deploy_checks._run_json", fake_run_json)

    result = run_post_deploy_checks(
        CheckContext(
            project_id="p1",
            function_name="fn1",
            location="us-central1",
            scheduler_job_name="job-default",
            terraform_outputs={"scheduler_job_name": "job-from-tf"},
        )
    )
    assert result["ok"] is True


def test_dataflow_post_deploy_checks_fail_when_relay_outputs_missing(monkeypatch):
    monkeypatch.setattr(
        "app.services.post_deploy_checks.run_permission_checks",
        lambda ctx: {"ok": True, "checks": [], "failed_checks": []},
    )

    def fake_run_json(cmd):
        if cmd[:4] == ["gcloud", "sql", "instances", "list"]:
            return [{"name": "sql-1"}]
        return {}

    monkeypatch.setattr("app.services.post_deploy_checks._run_json", fake_run_json)

    result = run_post_deploy_checks(
        CheckContext(
            project_id="p1",
            function_name="fn1",
            location="us-central1",
            scheduler_enabled=False,
            runtime_mode="dataflow",
            terraform_outputs={},
        )
    )

    assert result["ok"] is False
    failed_names = {check["name"] for check in result["failed_checks"]}
    assert "dataflow_relay_outputs_present" in failed_names


def test_dataflow_post_deploy_checks_validate_relay_resources(monkeypatch):
    monkeypatch.setattr(
        "app.services.post_deploy_checks.run_permission_checks",
        lambda ctx: {"ok": True, "checks": [], "failed_checks": []},
    )
    described = []

    def fake_run_json(cmd):
        described.append(cmd)
        if cmd[:4] == ["gcloud", "pubsub", "topics", "describe"]:
            assert cmd[4] == "relay-pipeline-abc"
            return {"name": "projects/p1/topics/relay-pipeline-abc"}
        if cmd[:4] == ["gcloud", "pubsub", "subscriptions", "describe"]:
            assert cmd[4] == "relay-sub-pipeline-abc"
            return {
                "name": "projects/p1/subscriptions/relay-sub-pipeline-abc",
                "topic": "projects/p1/topics/relay-pipeline-abc",
            }
        if cmd[:4] == ["gcloud", "sql", "instances", "list"]:
            return [{"name": "sql-1"}]
        return {}

    monkeypatch.setattr("app.services.post_deploy_checks._run_json", fake_run_json)

    result = run_post_deploy_checks(
        CheckContext(
            project_id="p1",
            function_name="fn1",
            location="us-central1",
            scheduler_enabled=False,
            runtime_mode="dataflow",
            terraform_outputs={
                "relay_pubsub_topic": "projects/p1/topics/relay-pipeline-abc",
                "relay_pubsub_subscription": "projects/p1/subscriptions/relay-sub-pipeline-abc",
                "dataflow_job_id": "2026-05-03_01_02_03-123",
            },
        )
    )

    assert result["ok"] is True
    check_names = {check["name"] for check in result["checks"]}
    assert "dataflow_relay_topic_exists" in check_names
    assert "dataflow_relay_subscription_exists" in check_names
