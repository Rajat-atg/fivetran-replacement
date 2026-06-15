from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import time
from pathlib import Path

from app.models import DeploymentRequest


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
        if (candidate / "scripts" / "bootstrap_streaming_control_plane.sh").exists() and (
            (candidate / "terraform").exists()
            or (candidate / "streaming" / "terraform").exists()  # legacy location
        ):
            return candidate
    raise RuntimeError("Could not discover repository root. Set REPO_ROOT explicitly.")


REPO_ROOT = _discover_repo_root()

def _resolve_terraform_dir() -> Path:
    # Prefer top-level terraform/ (current); fall back to streaming/terraform/ (legacy).
    env_override = os.getenv("TERRAFORM_ROOT", "")
    if env_override:
        return Path(env_override).expanduser().resolve()
    top_level = REPO_ROOT / "terraform"
    if top_level.exists():
        return top_level
    return (REPO_ROOT / "streaming" / "terraform").resolve()

TERRAFORM_DIR = _resolve_terraform_dir()
ZIP_SCRIPT = Path(
    os.getenv(
        "ZIP_SCRIPT_PATH",
        REPO_ROOT / "scripts" / "zip_streaming_source.sh",
    )
).expanduser().resolve()
PIPELINE_WORKSPACE = os.getenv("TERRAFORM_PIPELINE_WORKSPACE", "pipeline")


def _resolve_function_direct_vpc_egress() -> str:
    override = (os.getenv("FUNCTION_DIRECT_VPC_EGRESS") or "").strip().upper()
    allowed = {"VPC_EGRESS_PRIVATE_RANGES_ONLY", "VPC_EGRESS_ALL_TRAFFIC"}
    if override in allowed:
        return override

    env_name = (
        os.getenv("DEPLOY_ENV")
        or os.getenv("ENVIRONMENT")
        or os.getenv("RUN_MODE")
        or ""
    ).strip().lower()

    # Safe default by environment:
    # - prod: preserve explicit VPC egress control
    # - non-prod/local/default: avoid dependency on NAT for public Google APIs
    if env_name in {"prod", "production"}:
        return "VPC_EGRESS_ALL_TRAFFIC"
    return "VPC_EGRESS_PRIVATE_RANGES_ONLY"


def ensure_terraform_available() -> str:
    terraform_bin = shutil.which("terraform")
    if not terraform_bin:
        raise RuntimeError(
            "Terraform CLI not found in PATH. Install terraform and ensure it is available "
            "to the backend runtime (rebuild/redeploy backend container if needed)."
        )
    return terraform_bin


def _summarize_terraform_failure(output: str, max_chars: int = 12000) -> str:
    cleaned = re.sub(r"\x1b\[[0-9;]*m", "", output or "").strip()
    if not cleaned:
        return ""

    lines = cleaned.splitlines()
    error_indices = [idx for idx, line in enumerate(lines) if "Error:" in line]

    if error_indices:
        blocks: list[str] = []
        for idx in error_indices:
            start_idx = max(0, idx - 3)
            end_idx = min(len(lines), idx + 18)
            blocks.append("\n".join(lines[start_idx:end_idx]))
        snippet = "\n\n".join(blocks)
    else:
        # Fallback for unexpected formats: keep recent context instead of entire stream.
        snippet = "\n".join(lines[-120:])

    if len(snippet) > max_chars:
        snippet = f"{snippet[:max_chars]}\n...[truncated]..."
    return snippet


def _is_transient_oauth_transport_error(output: str) -> bool:
    normalized = (output or "").lower()
    return (
        "oauth2: cannot fetch token" in normalized
        or ("oauth2.googleapis.com/token" in normalized and "unexpected eof" in normalized)
    )


def _is_transient_iam_propagation_error(output: str) -> bool:
    normalized = (output or "").lower()
    return (
        "access to bucket gcf-v2-sources" in normalized
        and "storage object viewer permission" in normalized
    ) or (
        "permission denied" in normalized
        and "sa-fn-" in normalized
        and "storage object viewer" in normalized
    )


def _is_transient_function_operation_timeout(output: str) -> bool:
    normalized = (output or "").lower()
    return (
        "error waiting to create function" in normalized
        and "could not get operation details" in normalized
        and "deadline exceeded" in normalized
    )


def _run_terraform_cmd(args: list[str], cwd: Path) -> None:
    proc = subprocess.run(
        args,
        cwd=cwd,
        check=False,
        capture_output=True,
        text=True,
    )
    if proc.returncode == 0:
        return

    stderr = (proc.stderr or "").strip()
    stdout = (proc.stdout or "").strip()
    details = _summarize_terraform_failure(
        stderr or stdout or f"terraform exited with code {proc.returncode}"
    )
    raise RuntimeError(f"{' '.join(args)} failed: {details}")


def _run_cmd_capture(args: list[str], cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args,
        cwd=str(cwd) if cwd else None,
        check=False,
        capture_output=True,
        text=True,
    )


def _terraform_state_has(address: str) -> bool:
    proc = _run_cmd_capture(["terraform", "state", "show", address], cwd=TERRAFORM_DIR)
    return proc.returncode == 0


def _terraform_import_if_missing(var_file: Path, address: str, import_id_candidates: list[str]) -> bool:
    if _terraform_state_has(address):
        return True
    for import_id in import_id_candidates:
        proc = _run_cmd_capture(
            ["terraform", "import", f"-var-file={var_file.name}", address, import_id],
            cwd=TERRAFORM_DIR,
        )
        if proc.returncode == 0:
            return True
    return False


def _gcloud_exists(args: list[str]) -> bool:
    proc = _run_cmd_capture(args)
    return proc.returncode == 0


def _try_import_existing_cloudsql_resources(var_file: Path) -> None:
    project_id = _read_tfvars_string(var_file, "project_id")
    instance = _read_tfvars_string(var_file, "sql_instance_name")
    database = _read_tfvars_string(var_file, "sql_db_name")
    user = _read_tfvars_string(var_file, "sql_user_name")

    if not project_id or not instance:
        return

    # Always attempt instance import first; if instance does not exist, import fails quietly
    # and Terraform can create it normally.
    _terraform_import_if_missing(
        var_file,
        "google_sql_database_instance.pg[0]",
        [f"projects/{project_id}/instances/{instance}", f"{project_id}/{instance}"],
    )

    if database and _gcloud_exists(
        [
            "gcloud",
            "sql",
            "databases",
            "describe",
            database,
            "--instance",
            instance,
            "--project",
            project_id,
            "--format=value(name)",
        ]
    ):
        _terraform_import_if_missing(
            var_file,
            "google_sql_database.db[0]",
            [
                f"projects/{project_id}/instances/{instance}/databases/{database}",
                f"{project_id}/{instance}/{database}",
            ],
        )

    if user and _gcloud_exists(
        [
            "gcloud",
            "sql",
            "users",
            "list",
            "--instance",
            instance,
            "--project",
            project_id,
            "--format=value(name)",
            "--filter",
            f"name={user}",
        ]
    ):
        _terraform_import_if_missing(
            var_file,
            "google_sql_user.user[0]",
            [
                f"projects/{project_id}/instances/{instance}/users/{user}",
                f"{project_id}/{instance}/{user}",
                f"{project_id}/{instance}/{user}/%",
            ],
        )


def _streaming_pipeline_resource_name(var_file: Path) -> str:
    use_shared_function = _read_tfvars_bool(var_file, "use_shared_streaming_function")
    pipeline_id = (_read_tfvars_string(var_file, "pipeline_id") or "").strip().strip('"')
    function_name = (_read_tfvars_string(var_file, "function_name") or "").strip().strip('"')

    if use_shared_function is True and pipeline_id:
        compact_pipeline_id = re.sub(r"[^a-zA-Z0-9-]", "", pipeline_id.replace("-", ""))
        if compact_pipeline_id:
            return f"pipeline-{compact_pipeline_id[:32]}"
    return function_name


def _try_import_existing_streaming_runtime_resources(var_file: Path) -> bool:
    if _read_tfvars_bool(var_file, "deploy_pipeline") is not True:
        return False

    project_id = _read_tfvars_string(var_file, "project_id")
    if not project_id:
        return False

    imported = False
    if _read_tfvars_bool(var_file, "enable_dataflow_mode") is True:
        resource_name = _streaming_pipeline_resource_name(var_file)
        if resource_name:
            topic_name = f"relay-{resource_name}"
            subscription_name = f"relay-sub-{resource_name}"

            imported = _terraform_import_if_missing(
                var_file,
                "google_pubsub_topic.relay_topic[0]",
                [
                    f"projects/{project_id}/topics/{topic_name}",
                    f"{project_id}/{topic_name}",
                    topic_name,
                ],
            ) or imported
            imported = _terraform_import_if_missing(
                var_file,
                "google_pubsub_subscription.relay_subscription[0]",
                [
                    f"projects/{project_id}/subscriptions/{subscription_name}",
                    f"{project_id}/{subscription_name}",
                    subscription_name,
                ],
            ) or imported

    if _read_tfvars_bool(var_file, "scheduler_enabled") is True:
        scheduler_job_name = (_read_tfvars_string(var_file, "scheduler_job_name") or "").strip().strip('"')
        location = (
            _read_tfvars_string(var_file, "location")
            or _read_tfvars_string(var_file, "region")
            or ""
        ).strip().strip('"')
        if scheduler_job_name and location:
            imported = _terraform_import_if_missing(
                var_file,
                "google_cloud_scheduler_job.function_trigger[0]",
                [
                    f"projects/{project_id}/locations/{location}/jobs/{scheduler_job_name}",
                    f"{project_id}/{location}/{scheduler_job_name}",
                    scheduler_job_name,
                ],
            ) or imported

    return imported


def _is_existing_streaming_runtime_conflict(output: str) -> bool:
    normalized = (output or "").lower()
    if not (
        "already exists" in normalized
        or "alreadyexists" in normalized
        or "error 409" in normalized
    ):
        return False
    return any(
        marker in output
        for marker in (
            "google_cloud_scheduler_job.function_trigger",
            "google_pubsub_topic.relay_topic",
            "google_pubsub_subscription.relay_subscription",
        )
    )


def _read_tfvars_string(var_file: Path, key: str) -> str | None:
    if not var_file.exists():
        return None
    prefix = f"{key} = "
    for raw_line in var_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or not line.startswith(prefix):
            continue
        value = line[len(prefix):].strip()
        if not value:
            return None
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = value.strip("\"")
        if isinstance(parsed, str) and parsed.strip():
            return parsed.strip()
        if isinstance(parsed, (bool, int, float)):
            return str(parsed).lower()
    return None


def _read_tfvars_bool(var_file: Path, key: str) -> bool | None:
    value = _read_tfvars_string(var_file, key)
    if value is None:
        return None
    normalized = value.strip().strip('"').lower()
    if normalized in {"true", "1", "yes"}:
        return True
    if normalized in {"false", "0", "no"}:
        return False
    return None


def _workspace_for_var_file(var_file: Path) -> str:
    configured = PIPELINE_WORKSPACE.strip() or "pipeline"
    use_shared_function = _read_tfvars_bool(var_file, "use_shared_streaming_function")
    if use_shared_function is not True:
        return configured

    pipeline_id = (_read_tfvars_string(var_file, "pipeline_id") or "").strip().strip('"')
    compact_pipeline_id = re.sub(r"[^a-zA-Z0-9-]", "", pipeline_id.replace("-", ""))
    if compact_pipeline_id:
        return f"pipeline-{compact_pipeline_id[:32]}"
    deployment_id = var_file.stem.replace("terraform.runtime.", "")
    compact_deployment_id = re.sub(r"[^a-zA-Z0-9-]", "", deployment_id)
    return f"pipeline-{compact_deployment_id[:32]}" if compact_deployment_id else configured


def _try_import_existing_private_service_range(var_file: Path) -> bool:
    project_id = _read_tfvars_string(var_file, "project_id")
    range_name = _read_tfvars_string(var_file, "service_networking_range_name") or "google-managed-services-range"
    if not project_id or not range_name:
        return False

    resource_id = f"projects/{project_id}/global/addresses/{range_name}"
    proc = subprocess.run(
        [
            "terraform",
            "import",
            f"-var-file={var_file.name}",
            "google_compute_global_address.private_service_range[0]",
            resource_id,
        ],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    return proc.returncode == 0


def generate_runtime_tfvars(
    req: DeploymentRequest,
    *,
    dataflow_template_path: str = "",
    scheduler_target_uri: str = "",
) -> dict[str, object]:
    runtime_mode = getattr(req, "runtime_mode", "cloud_function") or "cloud_function"
    if runtime_mode == "dataflow" and not dataflow_template_path:
        raise RuntimeError(
            "Missing streaming_dataflow_flex_template_gcs_path in platform_config for runtime_mode=dataflow"
        )

    aws_auth_method = getattr(req, "auth_method", None) or "oidc"
    aws_access_key_secret_id = req.aws_access_key_secret_id if aws_auth_method == "access_key" else None
    aws_secret_key_secret_id = req.aws_secret_access_key_secret_id if aws_auth_method == "access_key" else None

    values: dict[str, object] = {
        "deploy_control_plane": False,
        "deploy_pipeline": True,
        "deploy_streaming_function": False,
        "use_shared_streaming_function": True,
        "deploy_alerting": False,
        "create_shared_network_resources": False,
        "project_id": req.project_id,
        "project_prefix": req.project_prefix,
        "pipeline_prefix": req.pipeline_prefix,
        "region": req.region,
        "location": req.location,
        "vpc_name": req.vpc_name,
        "subnet_name": req.subnet_name,
        "subnet_cidr": req.subnet_cidr,
        "terraform_deployer_member": req.terraform_deployer_member,
        "grant_orchestrator_act_as_on_function_sas": True,
        "pipeline_id": req.pipeline_id,
        "function_name": req.function_name,
        "shared_streaming_cf_url": (
            getattr(req, "shared_streaming_cf_url", None)
            or (
                f"https://{req.location}-{req.project_id}.cloudfunctions.net/{req.function_name}"
                if req.location and req.project_id and req.function_name
                else ""
            )
        ),
        "source_bucket_name": req.source_bucket_name,
        "source_object_name": req.source_object_name,
        "source_zip_path": req.source_zip_path,
        "sql_instance_name": req.sql_instance_name,
        "sql_db_name": req.sql_db_name,
        "sql_user_name": req.sql_user_name,
        "sql_user_password": req.sql_user_password,
        "sql_user_password_secret_id": req.sql_user_password_secret_id,
        "aws_region": req.aws_region,
        "aws_sqs_queue_url": req.aws_sqs_queue_url,
        "aws_access_key_secret_id": aws_access_key_secret_id,
        "aws_secret_key_secret_id": aws_secret_key_secret_id,
        "aws_auth_method": aws_auth_method,
        "aws_oidc_role_arn": getattr(req, "aws_oidc_role_arn", None) or "",
        "enable_dataflow_mode": runtime_mode == "dataflow",
        "dataflow_flex_template_gcs_path": dataflow_template_path,
        "gcp_project_id": req.project_id,
        "pubsub_project_id": req.pubsub_project_id,
        "bq_project_id": req.bq_project_id,
        "scheduler_enabled": req.scheduler_enabled,
        "scheduler_paused": req.scheduler_paused,
        "scheduler_cron": req.scheduler_cron,
        "scheduler_timezone": req.scheduler_timezone,
        "scheduler_job_name": req.scheduler_job_name,
        "streaming_scheduler_target_uri": (
            scheduler_target_uri.strip()
            or (getattr(req, "shared_streaming_cf_url", None) or "").strip()
            or (
                f"https://{req.location}-{req.project_id}.cloudfunctions.net/{req.function_name}"
                if req.location and req.project_id and req.function_name
                else ""
            )
        ),
        "function_timeout_seconds": 1800,
        "function_direct_vpc_egress": _resolve_function_direct_vpc_egress(),
        "sqs_batch_size": 10,
        "sqs_wait_time_seconds": 5,
        "sqs_visibility_timeout": 120,
        "instance_check_interval_seconds": 5,
        "pending_batch_size": 100,
        "worker_machine_type": getattr(req, "worker_machine_type", None) or "n1-standard-2",
        "min_workers": getattr(req, "min_workers", None) or 1,
        "max_workers": getattr(req, "max_workers", None) or 5,
        "cf_allocated_vcpus": float(os.getenv("CF_ALLOCATED_VCPUS", "1")),
        "cf_memory_mb": int(os.getenv("CF_MEMORY_MB", "512")),
        "cf_cpu_price_per_vcpu_sec": float(os.getenv("CF_CPU_PRICE_PER_VCPU_SEC", "0.000018")),
        "cf_mem_price_per_gb_sec": float(os.getenv("CF_MEM_PRICE_PER_GB_SEC", "0.000002")),
    }

    if req.pubsub_topic_name:
        values["pubsub_topic_name"] = req.pubsub_topic_name
    if req.bq_dataset_id:
        values["bq_dataset_id"] = req.bq_dataset_id
    if req.bq_table_id:
        values["bq_table_id"] = req.bq_table_id

    return values


def write_runtime_tfvars(values: dict[str, object], deployment_id: str) -> Path:
    target = TERRAFORM_DIR / f"terraform.runtime.{deployment_id}.tfvars"
    lines: list[str] = []
    for key, value in values.items():
        if isinstance(value, bool):
            lines.append(f"{key} = {'true' if value else 'false'}")
        elif isinstance(value, (int, float)):
            lines.append(f"{key} = {value}")
        elif isinstance(value, list):
            items = ", ".join(json.dumps(item) for item in value)
            lines.append(f"{key} = [{items}]")
        elif value is None:
            continue
        else:
            lines.append(f"{key} = {json.dumps(str(value))}")

    target.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return target


def runtime_tfvars_path(deployment_id: str) -> Path:
    return TERRAFORM_DIR / f"terraform.runtime.{deployment_id}.tfvars"


def create_function_zip() -> None:
    subprocess.run([str(ZIP_SCRIPT)], cwd=REPO_ROOT, check=True)


def run_terraform(var_file: Path) -> None:
    ensure_terraform_available()
    _run_terraform_cmd(["terraform", "init"], cwd=TERRAFORM_DIR)
    workspace = _workspace_for_var_file(var_file)
    workspace_select = subprocess.run(
        ["terraform", "workspace", "select", workspace],
        cwd=TERRAFORM_DIR,
        check=False,
    )
    if workspace_select.returncode != 0:
        _run_terraform_cmd(["terraform", "workspace", "new", workspace], cwd=TERRAFORM_DIR)
    _try_import_existing_cloudsql_resources(var_file)
    _try_import_existing_streaming_runtime_resources(var_file)
    _run_terraform_cmd(["terraform", "plan", f"-var-file={var_file.name}"], cwd=TERRAFORM_DIR)
    apply_cmd = ["terraform", "apply", "-auto-approve", f"-var-file={var_file.name}"]
    retries = 5
    imported_after_existing_conflict = False
    for attempt in range(retries + 1):
        apply_proc = subprocess.run(
            apply_cmd,
            cwd=TERRAFORM_DIR,
            check=False,
            capture_output=True,
            text=True,
        )
        if apply_proc.returncode == 0:
            return

        apply_stderr = (apply_proc.stderr or "").strip()
        apply_stdout = (apply_proc.stdout or "").strip()
        apply_output = apply_stderr or apply_stdout or ""

        normalized_apply_output = apply_output.lower()
        has_existing_range_conflict = (
            "google_compute_global_address.private_service_range" in apply_output
            and (
                "already exists" in normalized_apply_output
                or "alreadyexists" in normalized_apply_output
            )
        )
        if has_existing_range_conflict and _try_import_existing_private_service_range(var_file):
            _run_terraform_cmd(apply_cmd, cwd=TERRAFORM_DIR)
            return

        if (
            not imported_after_existing_conflict
            and _is_existing_streaming_runtime_conflict(apply_output)
            and _try_import_existing_streaming_runtime_resources(var_file)
        ):
            imported_after_existing_conflict = True
            _run_terraform_cmd(["terraform", "plan", f"-var-file={var_file.name}"], cwd=TERRAFORM_DIR)
            continue

        if attempt < retries and _is_transient_oauth_transport_error(apply_output):
            time.sleep(5 * (attempt + 1))
            continue
        if attempt < retries and _is_transient_iam_propagation_error(apply_output):
            # IAM binding propagation for newly created per-deployment build SAs
            # can take a few minutes; use longer backoff before retrying apply.
            time.sleep(30 * (attempt + 1))
            continue
        if attempt < retries and _is_transient_function_operation_timeout(apply_output):
            time.sleep(20 * (attempt + 1))
            continue

        details = _summarize_terraform_failure(
            apply_output or f"terraform apply exited with code {apply_proc.returncode}"
        )
        raise RuntimeError(f"{' '.join(apply_cmd)} failed: {details}")


def force_replace_streaming_dataflow_job(var_file: Path) -> bool:
    """Taint the pipeline-scoped Dataflow job so the next apply drains and recreates it."""
    ensure_terraform_available()
    _terraform_init_and_select_pipeline_workspace(var_file)
    address = "google_dataflow_flex_template_job.streaming_job[0]"
    state_list = subprocess.run(
        ["terraform", "state", "list", address],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    if state_list.returncode != 0 or address not in (state_list.stdout or ""):
        return False
    _run_terraform_cmd(["terraform", "taint", address], cwd=TERRAFORM_DIR)
    return True


def _terraform_init_and_select_pipeline_workspace(var_file: Path) -> str:
    ensure_terraform_available()
    subprocess.run(["terraform", "init"], cwd=TERRAFORM_DIR, check=True)
    workspace = _workspace_for_var_file(var_file)
    workspace_select = subprocess.run(
        ["terraform", "workspace", "select", workspace],
        cwd=TERRAFORM_DIR,
        check=False,
    )
    if workspace_select.returncode != 0:
        subprocess.run(
            ["terraform", "workspace", "new", workspace],
            cwd=TERRAFORM_DIR,
            check=True,
        )
    return workspace


def _detach_project_service_resources_from_state() -> None:
    """Prevent rollback destroy from disabling project APIs."""
    state_list = subprocess.run(
        ["terraform", "state", "list"],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )
    if state_list.returncode != 0:
        return

    api_resources = [
        line.strip()
        for line in (state_list.stdout or "").splitlines()
        if line.strip().startswith("google_project_service.apis[")
    ]
    if not api_resources:
        return

    subprocess.run(
        ["terraform", "state", "rm", *api_resources],
        cwd=TERRAFORM_DIR,
        check=False,
        capture_output=True,
        text=True,
    )


def _run_destroy_phase(var_file: Path, phase: str, targets: list[str]) -> dict[str, object]:
    cmd = ["terraform", "destroy", "-auto-approve", f"-var-file={var_file.name}"]
    for target in targets:
        cmd.extend(["-target", target])
    subprocess.run(cmd, cwd=TERRAFORM_DIR, check=True)
    return {"phase": phase, "targets": targets}


def run_terraform_destroy(var_file: Path) -> dict[str, object]:
    """Destroy pipeline resources in ordered phases, then run final cleanup."""

    workspace = _terraform_init_and_select_pipeline_workspace(var_file)
    _detach_project_service_resources_from_state()

    phases: list[tuple[str, list[str]]] = [
        (
            "pipeline-workloads",
            [
                "google_cloud_scheduler_job.function_trigger",
                "google_cloud_run_v2_service_iam_member.scheduler_invoker_run",
                "google_cloud_run_v2_service_iam_member.function_invoker_members",
                "google_cloudfunctions2_function.fn",
            ],
        ),
        (
            "pipeline-iam-bindings",
            [
                "google_service_account_iam_member.deployer_act_as_scheduler_invoker_sa",
                "google_service_account_iam_member.deployer_act_as_runtime_sa",
                "google_service_account_iam_member.deployer_act_as_build_sa",
                "google_service_account_iam_member.orchestrator_act_as_runtime_sa",
                "google_service_account_iam_member.orchestrator_act_as_build_sa",
                "google_project_iam_member.fn_cloudsql_client",
                "google_project_iam_member.fn_secret_accessor",
                "google_project_iam_member.fn_bq_job_user",
                "google_project_iam_member.fn_vpcaccess_user",
                "google_project_iam_member.fn_build_cloudbuild_builder",
                "google_project_iam_member.fn_build_artifactregistry_writer",
                "google_project_iam_member.fn_build_log_writer",
                "google_project_iam_member.fn_build_storage_object_viewer",
                "google_project_iam_member.scheduler_invoker_run_invoker",
                "google_pubsub_topic_iam_member.fn_pubsub_publisher",
                "google_pubsub_topic_iam_member.fn_pubsub_viewer",
                "google_bigquery_dataset_iam_member.fn_bq_data_editor",
            ],
        ),
        (
            "pipeline-artifacts",
            [
                "google_storage_bucket_object.fn_source_zip",
            ],
        ),
        (
            "pipeline-sql",
            [
                "google_sql_user.user",
                "google_sql_database.db",
                "google_sql_database_instance.pg",
            ],
        ),
        (
            "pipeline-service-networking",
            [
                "google_service_networking_connection.private_vpc_connection",
                "google_compute_global_address.private_service_range",
            ],
        ),
        (
            "pipeline-service-accounts",
            [
                "google_service_account.scheduler_invoker",
                "google_service_account.fn_runtime",
                "google_service_account.fn_build",
            ],
        ),
    ]

    executed_phases: list[dict[str, object]] = []
    for phase_name, targets in phases:
        executed_phases.append(_run_destroy_phase(var_file, phase_name, targets))

    subprocess.run(
        ["terraform", "destroy", "-auto-approve", f"-var-file={var_file.name}"],
        cwd=TERRAFORM_DIR,
        check=True,
    )
    executed_phases.append({"phase": "pipeline-final-cleanup", "targets": []})

    return {
        "workspace": workspace,
        "var_file": var_file.name,
        "phases": executed_phases,
    }


def read_terraform_output(output_name: str) -> str | None:
    ensure_terraform_available()
    cmd = ["terraform", "output", "-raw", output_name]
    proc = subprocess.run(cmd, cwd=TERRAFORM_DIR, check=False, capture_output=True, text=True)
    if proc.returncode != 0:
        return None
    value = proc.stdout.strip()
    return value or None


def trigger_first_run_and_resume_scheduler(*, scheduler_job_name: str, region: str) -> None:
    run_cmd = ["gcloud", "scheduler", "jobs", "run", scheduler_job_name, f"--location={region}"]
    resume_cmd = ["gcloud", "scheduler", "jobs", "resume", scheduler_job_name, f"--location={region}"]

    run_proc = _run_cmd_capture(run_cmd, cwd=TERRAFORM_DIR)
    if run_proc.returncode == 0:
        return

    run_stderr = (run_proc.stderr or "").strip()
    run_stdout = (run_proc.stdout or "").strip()
    run_details = run_stderr or run_stdout or f"exit code {run_proc.returncode}"

    # Common path when scheduler is intentionally created paused:
    # enable it first, then trigger the first run.
    if "Job.state must be ENABLED for RunJob" in run_details:
        resume_proc = _run_cmd_capture(resume_cmd, cwd=TERRAFORM_DIR)
        if resume_proc.returncode != 0:
            resume_stderr = (resume_proc.stderr or "").strip()
            resume_stdout = (resume_proc.stdout or "").strip()
            resume_details = resume_stderr or resume_stdout or f"exit code {resume_proc.returncode}"
            raise RuntimeError(f"{' '.join(resume_cmd)} failed: {resume_details}")

        rerun_proc = _run_cmd_capture(run_cmd, cwd=TERRAFORM_DIR)
        if rerun_proc.returncode == 0:
            return
        rerun_stderr = (rerun_proc.stderr or "").strip()
        rerun_stdout = (rerun_proc.stdout or "").strip()
        rerun_details = rerun_stderr or rerun_stdout or f"exit code {rerun_proc.returncode}"
        raise RuntimeError(f"{' '.join(run_cmd)} failed after resume: {rerun_details}")

    raise RuntimeError(f"{' '.join(run_cmd)} failed: {run_details}")
