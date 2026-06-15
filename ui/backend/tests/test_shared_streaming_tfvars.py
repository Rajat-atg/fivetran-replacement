from __future__ import annotations

from pathlib import Path
import subprocess

from app.models import DeploymentRequest
from app.services import terraform_manager


def _deployment_request(**overrides) -> DeploymentRequest:
    payload = {
        "deployment_id": "dep-123",
        "project_id": "p1",
        "pipeline_id": "11111111-2222-3333-4444-555555555555",
        "project_prefix": "p1",
        "pipeline_prefix": "p1-pipe",
        "region": "us-central1",
        "location": "us-central1",
        "terraform_deployer_member": "serviceAccount:tf@p1.iam.gserviceaccount.com",
        "function_name": "shared-streaming-fn",
        "shared_streaming_cf_url": "https://shared.example/run",
        "source_bucket_name": "source-bucket",
        "source_object_name": "artifacts/code.zip",
        "source_zip_path": "../streaming/export/code.zip",
        "aws_region": "us-east-1",
        "aws_sqs_queue_url": "https://sqs.us-east-1.amazonaws.com/123/q1",
        "runtime_mode": "cloud_function",
        "auth_method": "access_key",
        "aws_access_key_secret_id": "aws-key",
        "aws_secret_access_key_secret_id": "aws-secret",
        "sql_user_password_secret_id": "pg-password",
        "sql_instance_name": "pg",
        "sql_db_name": "db",
        "sql_user_name": "db_user",
        "scheduler_enabled": True,
        "scheduler_paused": True,
        "scheduler_cron": "*/25 * * * *",
        "scheduler_timezone": "Etc/UTC",
        "scheduler_job_name": "pipeline-scheduler",
        "created_by": "tester@example.com",
    }
    payload.update(overrides)
    return DeploymentRequest(**payload)


def test_generate_runtime_tfvars_uses_shared_streaming_function():
    values = terraform_manager.generate_runtime_tfvars(_deployment_request())

    assert values["deploy_pipeline"] is True
    assert values["deploy_streaming_function"] is False
    assert values["use_shared_streaming_function"] is True
    assert values["function_name"] == "shared-streaming-fn"
    assert values["shared_streaming_cf_url"] == "https://shared.example/run"
    assert values["streaming_scheduler_target_uri"] == "https://shared.example/run"
    assert values["pipeline_id"] == "11111111-2222-3333-4444-555555555555"
    assert values["enable_dataflow_mode"] is False


def test_generate_runtime_tfvars_uses_explicit_scheduler_target_uri():
    values = terraform_manager.generate_runtime_tfvars(
        _deployment_request(),
        scheduler_target_uri="https://gateway.example.com/streaming/poll",
    )

    assert values["streaming_scheduler_target_uri"] == "https://gateway.example.com/streaming/poll"


def test_generate_runtime_tfvars_omits_static_key_secret_ids_for_oidc():
    values = terraform_manager.generate_runtime_tfvars(
        _deployment_request(
            auth_method="oidc",
            aws_oidc_role_arn="arn:aws:iam::123456789012:role/streaming-oidc",
            aws_access_key_secret_id="stale-aws-key",
            aws_secret_access_key_secret_id="stale-aws-secret",
        )
    )

    assert values["aws_auth_method"] == "oidc"
    assert values["aws_access_key_secret_id"] is None
    assert values["aws_secret_key_secret_id"] is None


def test_workspace_for_shared_function_pipeline_is_pipeline_scoped(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(terraform_manager, "PIPELINE_WORKSPACE", "pipeline")
    tfvars = tmp_path / "terraform.runtime.dep-123.tfvars"
    tfvars.write_text(
        "\n".join(
            [
                'pipeline_id = "11111111-2222-3333-4444-555555555555"',
                "use_shared_streaming_function = true",
            ]
        ),
        encoding="utf-8",
    )

    assert terraform_manager._workspace_for_var_file(tfvars) == "pipeline-11111111222233334444555555555555"


def test_workspace_for_legacy_pipeline_uses_configured_workspace(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(terraform_manager, "PIPELINE_WORKSPACE", "pipeline")
    tfvars = tmp_path / "terraform.runtime.dep-legacy.tfvars"
    tfvars.write_text(
        "\n".join(
            [
                'pipeline_id = "11111111-2222-3333-4444-555555555555"',
                "use_shared_streaming_function = false",
            ]
        ),
        encoding="utf-8",
    )

    assert terraform_manager._workspace_for_var_file(tfvars) == "pipeline"


def test_import_existing_streaming_runtime_resources_uses_stable_pipeline_names(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(terraform_manager, "TERRAFORM_DIR", tmp_path)
    tfvars = tmp_path / "terraform.runtime.dep-123.tfvars"
    tfvars.write_text(
        "\n".join(
            [
                'project_id = "p1"',
                'location = "us-central1"',
                'pipeline_id = "f19f3d3c-1908-5a3b-8459-dd453b893cf1"',
                "deploy_pipeline = true",
                "use_shared_streaming_function = true",
                "enable_dataflow_mode = true",
                "scheduler_enabled = true",
                'scheduler_job_name = "pipeline-scheduler"',
            ]
        ),
        encoding="utf-8",
    )
    commands = []

    class FakeProc:
        def __init__(self, returncode: int):
            self.returncode = returncode
            self.stdout = ""
            self.stderr = ""

    def fake_run_cmd_capture(args, cwd=None):
        commands.append(args)
        if args[:3] == ["terraform", "state", "show"]:
            return FakeProc(1)
        return FakeProc(0)

    monkeypatch.setattr(terraform_manager, "_run_cmd_capture", fake_run_cmd_capture)

    terraform_manager._try_import_existing_streaming_runtime_resources(tfvars)

    assert [
        "terraform",
        "import",
        "-var-file=terraform.runtime.dep-123.tfvars",
        "google_pubsub_topic.relay_topic[0]",
        "projects/p1/topics/relay-pipeline-f19f3d3c19085a3b8459dd453b893cf1",
    ] in commands
    assert [
        "terraform",
        "import",
        "-var-file=terraform.runtime.dep-123.tfvars",
        "google_pubsub_subscription.relay_subscription[0]",
        "projects/p1/subscriptions/relay-sub-pipeline-f19f3d3c19085a3b8459dd453b893cf1",
    ] in commands
    assert [
        "terraform",
        "import",
        "-var-file=terraform.runtime.dep-123.tfvars",
        "google_cloud_scheduler_job.function_trigger[0]",
        "projects/p1/locations/us-central1/jobs/pipeline-scheduler",
    ] in commands


def test_import_existing_streaming_runtime_resources_skips_when_state_has_resource(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(terraform_manager, "TERRAFORM_DIR", tmp_path)
    tfvars = tmp_path / "terraform.runtime.dep-123.tfvars"
    tfvars.write_text(
        "\n".join(
            [
                'project_id = "p1"',
                'pipeline_id = "f19f3d3c-1908-5a3b-8459-dd453b893cf1"',
                "deploy_pipeline = true",
                "use_shared_streaming_function = true",
                "enable_dataflow_mode = true",
            ]
        ),
        encoding="utf-8",
    )
    commands = []

    class FakeProc:
        returncode = 0
        stdout = ""
        stderr = ""

    def fake_run_cmd_capture(args, cwd=None):
        commands.append(args)
        return FakeProc()

    monkeypatch.setattr(terraform_manager, "_run_cmd_capture", fake_run_cmd_capture)

    terraform_manager._try_import_existing_streaming_runtime_resources(tfvars)

    assert not any(args[:2] == ["terraform", "import"] for args in commands)


def test_run_terraform_imports_and_retries_streaming_runtime_conflicts(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(terraform_manager, "TERRAFORM_DIR", tmp_path)
    monkeypatch.setattr(terraform_manager, "ensure_terraform_available", lambda: "terraform")
    monkeypatch.setattr(terraform_manager, "_workspace_for_var_file", lambda var_file: "pipeline-test")
    monkeypatch.setattr(terraform_manager, "_try_import_existing_cloudsql_resources", lambda var_file: None)
    tfvars = tmp_path / "terraform.runtime.deploy-moog7gg8.tfvars"
    tfvars.write_text(
        "\n".join(
            [
                'project_id = "atg-event-streaming-platform"',
                'location = "asia-south1"',
                'pipeline_id = "f19f3d3c-1908-5a3b-8459-dd453b893cf1"',
                "deploy_pipeline = true",
                "use_shared_streaming_function = true",
                "enable_dataflow_mode = true",
                "scheduler_enabled = true",
                'scheduler_job_name = "atg-eve-str-pipe-event-streaming-platform-job-moog7gg8"',
            ]
        ),
        encoding="utf-8",
    )
    imports = []
    run_calls = []
    apply_count = 0

    def fake_import(var_file, address, import_id_candidates):
        imports.append((address, import_id_candidates[0]))
        return True

    def fake_run_terraform_cmd(args, cwd):
        run_calls.append(args)

    def fake_subprocess_run(args, cwd=None, check=False, capture_output=False, text=False):
        nonlocal apply_count
        if args[:3] == ["terraform", "workspace", "select"]:
            return subprocess.CompletedProcess(args, 0, "", "")
        if args[:3] == ["terraform", "apply", "-auto-approve"]:
            apply_count += 1
            if apply_count == 1:
                stderr = (
                    "Error: Error creating Job: googleapi: Error 409: Resource already exists\n"
                    "with google_cloud_scheduler_job.function_trigger[0]\n"
                    "Error: Error creating Topic: googleapi: Error 409: Resource already exists\n"
                    "with google_pubsub_topic.relay_topic[0]\n"
                )
                return subprocess.CompletedProcess(args, 1, "", stderr)
            return subprocess.CompletedProcess(args, 0, "", "")
        return subprocess.CompletedProcess(args, 0, "", "")

    monkeypatch.setattr(terraform_manager, "_terraform_import_if_missing", fake_import)
    monkeypatch.setattr(terraform_manager, "_run_terraform_cmd", fake_run_terraform_cmd)
    monkeypatch.setattr(terraform_manager.subprocess, "run", fake_subprocess_run)

    terraform_manager.run_terraform(tfvars)

    assert apply_count == 2
    assert run_calls.count(["terraform", "plan", "-var-file=terraform.runtime.deploy-moog7gg8.tfvars"]) == 2
    assert (
        "google_cloud_scheduler_job.function_trigger[0]",
        "projects/atg-event-streaming-platform/locations/asia-south1/jobs/atg-eve-str-pipe-event-streaming-platform-job-moog7gg8",
    ) in imports
    assert (
        "google_pubsub_topic.relay_topic[0]",
        "projects/atg-event-streaming-platform/topics/relay-pipeline-f19f3d3c19085a3b8459dd453b893cf1",
    ) in imports
