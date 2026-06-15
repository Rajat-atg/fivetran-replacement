from __future__ import annotations

import json
import subprocess
import hashlib
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any


@dataclass
class CheckContext:
    """Input required to evaluate IAM/resource health after deployment.

    These values are normally derived from deployment request + Terraform outputs.
    """

    project_id: str
    function_name: str
    location: str
    scheduler_job_name: str = "streaming-poller-job"
    orchestrator_service_name: str = "streaming-orchestrator"
    pubsub_topic_name: str = ""
    bq_dataset_id: str = ""
    use_vpc_connector: bool = True
    scheduler_enabled: bool = True
    frontend_service_name: str = "streaming-ui"
    cloud_build_custom_sa_account_id: str = "cloud-build-custom"
    pipeline_prefix: str = "streaming"
    runtime_mode: str = "cloud_function"
    enabled_service_accounts: list[str] | None = None
    terraform_outputs: dict[str, str | None] | None = None


def _run_json(cmd: list[str]) -> dict[str, Any]:
    """Run a CLI command that returns JSON and deserialize it.

    We intentionally fail fast (`check=True`) so caller surfaces exact command
    failures (permission denied, not found, etc.) in post-deploy diagnostics.
    """

    result = subprocess.run(cmd, check=False, capture_output=True, text=True)
    if result.returncode != 0:
        stderr = (result.stderr or "").strip()
        stdout = (result.stdout or "").strip()
        details = stderr or stdout or f"exit code {result.returncode}"
        raise RuntimeError(f"{' '.join(cmd)} failed: {details}")
    text = (result.stdout or "").strip()
    return json.loads(text) if text else {}


def _load_permission_matrix() -> dict[str, Any]:
    """Load strict SA permission matrix used as validation contract."""

    matrix_path = Path(__file__).resolve().parents[1] / "config" / "permission_matrix.json"
    with matrix_path.open("r", encoding="utf-8") as f:
        return json.load(f)


def _expand(template: str, ctx: CheckContext) -> str:
    """Expand matrix templates like 'sa-{function_name}-runtime@...'

    This keeps matrix file generic and environment-agnostic.
    """

    function_name_hash12 = hashlib.md5(ctx.function_name.encode("utf-8")).hexdigest()[:12]
    orchestrator_service_name_hash10 = hashlib.md5(
        ctx.orchestrator_service_name.encode("utf-8")
    ).hexdigest()[:10]
    frontend_service_name_hash10 = hashlib.md5(
        ctx.frontend_service_name.encode("utf-8")
    ).hexdigest()[:10]

    return template.format(
        project_id=ctx.project_id,
        function_name=ctx.function_name,
        orchestrator_service_name=ctx.orchestrator_service_name,
        frontend_service_name=ctx.frontend_service_name,
        cloud_build_custom_sa_account_id=ctx.cloud_build_custom_sa_account_id,
        pipeline_prefix=ctx.pipeline_prefix,
        function_name_hash12=function_name_hash12,
        orchestrator_service_name_hash10=orchestrator_service_name_hash10,
        frontend_service_name_hash10=frontend_service_name_hash10,
    )


def _collect_project_role_bindings(project_id: str) -> dict[str, set[str]]:
    """Return project IAM policy as role -> members lookup map."""

    policy = _run_json(["gcloud", "projects", "get-iam-policy", project_id, "--format=json"])
    role_to_members: dict[str, set[str]] = {}
    for binding in policy.get("bindings", []):
        role = binding.get("role", "")
        members = set(binding.get("members", []))
        role_to_members.setdefault(role, set()).update(members)
    return role_to_members


def _collect_service_account_policy(sa_email: str, project_id: str) -> dict[str, set[str]]:
    """Return service-account IAM policy as role -> members lookup map."""

    policy = _run_json(
        [
            "gcloud",
            "iam",
            "service-accounts",
            "get-iam-policy",
            sa_email,
            f"--project={project_id}",
            "--format=json",
        ]
    )
    role_to_members: dict[str, set[str]] = {}
    for binding in policy.get("bindings", []):
        role = binding.get("role", "")
        members = set(binding.get("members", []))
        role_to_members.setdefault(role, set()).update(members)
    return role_to_members


def _collect_run_invokers(project_id: str, location: str, service_name: str) -> set[str]:
    """Return all members with `roles/run.invoker` on the target service."""

    policy = _run_json(
        [
            "gcloud",
            "run",
            "services",
            "get-iam-policy",
            service_name,
            f"--project={project_id}",
            f"--region={location}",
            "--format=json",
        ]
    )
    members: set[str] = set()
    for binding in policy.get("bindings", []):
        if binding.get("role") == "roles/run.invoker":
            members.update(binding.get("members", []))
    return members


def _describe_scheduler_job(project_id: str, location: str, job_name: str) -> dict[str, Any]:
    return _run_json(
        [
            "gcloud",
            "scheduler",
            "jobs",
            "describe",
            job_name,
            f"--location={location}",
            f"--project={project_id}",
            "--format=json",
        ]
    )


def _describe_run_service(project_id: str, location: str, service_name: str) -> dict[str, Any]:
    return _run_json(
        [
            "gcloud",
            "run",
            "services",
            "describe",
            service_name,
            f"--region={location}",
            f"--project={project_id}",
            "--format=json",
        ]
    )


def _get_project_number(project_id: str) -> str:
    details = _run_json(["gcloud", "projects", "describe", project_id, "--format=json"])
    return str(details.get("projectNumber") or "").strip()


def _normalize_url(url: str) -> str:
    return (url or "").strip().rstrip("/")


def _topic_id_from_resource_name(topic_name: str) -> str:
    topic_name = (topic_name or "").strip()
    if "/topics/" in topic_name:
        return topic_name.rsplit("/topics/", 1)[1]
    return topic_name


def _subscription_id_from_resource_name(subscription_name: str) -> str:
    subscription_name = (subscription_name or "").strip()
    if "/subscriptions/" in subscription_name:
        return subscription_name.rsplit("/subscriptions/", 1)[1]
    return subscription_name


def _collect_pubsub_topic_role_members(project_id: str, topic_name: str, role: str) -> set[str]:
    """Return all members with the given role on a Pub/Sub topic."""

    policy = _run_json(
        [
            "gcloud",
            "pubsub",
            "topics",
            "get-iam-policy",
            topic_name,
            f"--project={project_id}",
            "--format=json",
        ]
    )
    members: set[str] = set()
    for binding in policy.get("bindings", []):
        if binding.get("role") == role:
            members.update(binding.get("members", []))
    return members


def _collect_pubsub_subscription_role_members(project_id: str, subscription_name: str, role: str) -> set[str]:
    """Return all members with the given role on a Pub/Sub subscription."""

    policy = _run_json(
        [
            "gcloud",
            "pubsub",
            "subscriptions",
            "get-iam-policy",
            subscription_name,
            f"--project={project_id}",
            "--format=json",
        ]
    )
    members: set[str] = set()
    for binding in policy.get("bindings", []):
        if binding.get("role") == role:
            members.update(binding.get("members", []))
    return members


def _collect_bq_dataset_role_members(project_id: str, dataset_id: str, role: str) -> set[str]:
    """Return members that hold a specific dataset role in BigQuery.

    BigQuery dataset ACL uses role names like 'WRITER', while matrix uses
    IAM-style role ids (e.g. roles/bigquery.dataEditor). We accept both forms.
    """

    dataset = _run_json(["bq", "show", "--format=prettyjson", f"{project_id}:{dataset_id}"])
    members: set[str] = set()
    role_aliases = {role}
    if role == "roles/bigquery.dataEditor":
        role_aliases.add("WRITER")
    elif role == "roles/bigquery.dataViewer":
        role_aliases.add("READER")
    elif role == "roles/bigquery.dataOwner":
        role_aliases.add("OWNER")
    else:
        role_aliases.add(role.split("/")[-1].upper())

    for entry in dataset.get("access", []):
        entry_role = entry.get("role", "")
        if entry_role not in role_aliases:
            continue
        if "userByEmail" in entry:
            members.add(f"serviceAccount:{entry['userByEmail']}")
        if "iamMember" in entry:
            members.add(entry["iamMember"])
    return members


def run_permission_checks(ctx: CheckContext) -> dict[str, Any]:
    """Validate effective IAM bindings against strict permission matrix.

    This function produces a granular report (one row per expected binding).
    A deployment passes only if every expected binding is present.
    """

    matrix = _load_permission_matrix()
    role_bindings = _collect_project_role_bindings(ctx.project_id)
    results: list[dict[str, Any]] = []
    tf_outputs = ctx.terraform_outputs or {}
    relay_topic_name = _topic_id_from_resource_name(str(tf_outputs.get("relay_pubsub_topic") or ""))
    relay_subscription_name = _subscription_id_from_resource_name(
        str(tf_outputs.get("relay_pubsub_subscription") or "")
    )

    # Cloud Function v2 is backed by Cloud Run. Scheduler SA needs run.invoker.
    function_service_invokers = _collect_run_invokers(ctx.project_id, ctx.location, ctx.function_name)

    for sa_key, spec in matrix["service_accounts"].items():
        if ctx.enabled_service_accounts is not None and sa_key not in set(ctx.enabled_service_accounts):
            continue
        sa_email = _expand(spec["email_template"], ctx)
        member = f"serviceAccount:{sa_email}"

        # 1) Verify project-level role grants.
        for role in spec.get("project_roles", []):
            ok = member in role_bindings.get(role, set())
            results.append(
                {
                    "check": "project_role_binding",
                    "service_account": sa_key,
                    "member": member,
                    "role": role,
                    "ok": ok,
                }
            )

        # 2) Verify extra grants only needed when VPC connector path is used.
        if sa_key == "orchestrator_runtime" and ctx.use_vpc_connector:
            for role in spec.get("extra_project_roles_when_vpc_connector", []):
                ok = member in role_bindings.get(role, set())
                results.append(
                    {
                        "check": "project_role_binding",
                        "service_account": sa_key,
                        "member": member,
                        "role": role,
                        "ok": ok,
                    }
                )

        # 3) Verify service-level run.invoker requirement.
        if spec.get("run_invoker_required", False):
            has_service_level = member in function_service_invokers
            has_project_level = member in role_bindings.get("roles/run.invoker", set())
            ok = has_service_level or has_project_level
            results.append(
                {
                    "check": "run_invoker_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_service": ctx.function_name,
                    "role": "roles/run.invoker",
                    "grant_scope": "service_or_project",
                    "ok": ok,
                }
            )

        # 4) Verify Pub/Sub topic role grants when topic is provided.
        if spec.get("topic_role") and ctx.pubsub_topic_name:
            topic_members = _collect_pubsub_topic_role_members(
                ctx.project_id,
                ctx.pubsub_topic_name,
                spec["topic_role"],
            )
            ok = member in topic_members
            results.append(
                {
                    "check": "pubsub_topic_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_topic": ctx.pubsub_topic_name,
                    "role": spec["topic_role"],
                    "ok": ok,
                }
            )

        if spec.get("topic_viewer_role") and ctx.pubsub_topic_name:
            topic_viewers = _collect_pubsub_topic_role_members(
                ctx.project_id,
                ctx.pubsub_topic_name,
                spec["topic_viewer_role"],
            )
            ok = member in topic_viewers
            results.append(
                {
                    "check": "pubsub_topic_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_topic": ctx.pubsub_topic_name,
                    "role": spec["topic_viewer_role"],
                    "ok": ok,
                }
            )

        if spec.get("relay_topic_role") and relay_topic_name:
            relay_topic_members = _collect_pubsub_topic_role_members(
                ctx.project_id,
                relay_topic_name,
                spec["relay_topic_role"],
            )
            ok = member in relay_topic_members
            results.append(
                {
                    "check": "pubsub_relay_topic_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_topic": relay_topic_name,
                    "role": spec["relay_topic_role"],
                    "ok": ok,
                }
            )

        if spec.get("relay_topic_viewer_role") and relay_topic_name:
            relay_topic_viewers = _collect_pubsub_topic_role_members(
                ctx.project_id,
                relay_topic_name,
                spec["relay_topic_viewer_role"],
            )
            ok = member in relay_topic_viewers
            results.append(
                {
                    "check": "pubsub_relay_topic_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_topic": relay_topic_name,
                    "role": spec["relay_topic_viewer_role"],
                    "ok": ok,
                }
            )

        if spec.get("relay_subscription_role") and relay_subscription_name:
            relay_subscription_members = _collect_pubsub_subscription_role_members(
                ctx.project_id,
                relay_subscription_name,
                spec["relay_subscription_role"],
            )
            ok = member in relay_subscription_members
            results.append(
                {
                    "check": "pubsub_relay_subscription_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_subscription": relay_subscription_name,
                    "role": spec["relay_subscription_role"],
                    "ok": ok,
                }
            )

        # 5) Verify BigQuery dataset role when dataset is provided.
        if spec.get("dataset_role") and ctx.bq_dataset_id:
            dataset_members = _collect_bq_dataset_role_members(ctx.project_id, ctx.bq_dataset_id, spec["dataset_role"])
            ok = member in dataset_members
            results.append(
                {
                    "check": "bq_dataset_binding",
                    "service_account": sa_key,
                    "member": member,
                    "target_dataset": ctx.bq_dataset_id,
                    "role": spec["dataset_role"],
                    "ok": ok,
                }
            )

        # 6) Verify orchestrator can act-as function runtime/build SAs.
        if sa_key == "orchestrator_runtime":
            for target in spec.get("act_as_service_accounts", []):
                target_sa_email = _expand(target, ctx)
                target_member = f"serviceAccount:{sa_email}"
                target_policy = _collect_service_account_policy(target_sa_email, ctx.project_id)
                ok = target_member in target_policy.get("roles/iam.serviceAccountUser", set())
                results.append(
                    {
                        "check": "service_account_user_binding",
                        "service_account": sa_key,
                        "member": target_member,
                        "target_service_account": target_sa_email,
                        "role": "roles/iam.serviceAccountUser",
                        "ok": ok,
                    }
                )

    # Report includes both full check list and filtered failed rows for UI/debug.
    passed = all(item["ok"] for item in results)
    return {
        "ok": passed,
        "checks": results,
        "failed_checks": [item for item in results if not item["ok"]],
    }


def run_post_deploy_checks(ctx: CheckContext) -> dict[str, Any]:
    """Run broader post-deploy health checks after Terraform/app orchestration.

    Current checks:
    - strict IAM permission matrix
    - scheduler existence/state
    - Cloud SQL instance presence
    """

    checks: list[dict[str, Any]] = []
    matrix = _load_permission_matrix()

    # Prefer concrete names emitted by Terraform apply output.
    tf_outputs = ctx.terraform_outputs or {}
    resolved_ctx = replace(
        ctx,
        scheduler_job_name=tf_outputs.get("scheduler_job_name") or ctx.scheduler_job_name,
        orchestrator_service_name=tf_outputs.get("orchestrator_service_name") or ctx.orchestrator_service_name,
        frontend_service_name=tf_outputs.get("frontend_service_name") or ctx.frontend_service_name,
        cloud_build_custom_sa_account_id=tf_outputs.get("cloud_build_custom_sa_account_id")
        or ctx.cloud_build_custom_sa_account_id,
    )

    relay_resources_ok = True
    if resolved_ctx.runtime_mode == "dataflow":
        relay_topic = str(tf_outputs.get("relay_pubsub_topic") or "").strip()
        relay_subscription = str(tf_outputs.get("relay_pubsub_subscription") or "").strip()
        dataflow_job_id = str(tf_outputs.get("dataflow_job_id") or "").strip()
        dataflow_job_name = str(tf_outputs.get("dataflow_job_name") or "").strip()
        relay_topic_name = _topic_id_from_resource_name(relay_topic)
        relay_subscription_name = _subscription_id_from_resource_name(relay_subscription)

        checks.append(
            {
                "name": "dataflow_relay_outputs_present",
                "ok": bool(relay_topic and relay_subscription and (dataflow_job_id or dataflow_job_name)),
                "details": {
                    "relay_pubsub_topic": relay_topic,
                    "relay_pubsub_subscription": relay_subscription,
                    "dataflow_job_id": dataflow_job_id,
                    "dataflow_job_name": dataflow_job_name,
                },
            }
        )
        relay_resources_ok = bool(relay_topic and relay_subscription and (dataflow_job_id or dataflow_job_name))

        if relay_topic_name:
            topic_error = ""
            try:
                topic = _run_json(
                    [
                        "gcloud",
                        "pubsub",
                        "topics",
                        "describe",
                        relay_topic_name,
                        f"--project={resolved_ctx.project_id}",
                        "--format=json",
                    ]
                )
            except RuntimeError as exc:
                topic = {}
                topic_error = str(exc)
                relay_resources_ok = False
            checks.append(
                {
                    "name": "dataflow_relay_topic_exists",
                    "ok": bool(topic.get("name")),
                    "details": {"topic": relay_topic_name, "name": topic.get("name"), "error": topic_error},
                }
            )

        if relay_subscription_name:
            subscription_error = ""
            try:
                subscription = _run_json(
                    [
                        "gcloud",
                        "pubsub",
                        "subscriptions",
                        "describe",
                        relay_subscription_name,
                        f"--project={resolved_ctx.project_id}",
                        "--format=json",
                    ]
                )
            except RuntimeError as exc:
                subscription = {}
                subscription_error = str(exc)
                relay_resources_ok = False
            checks.append(
                {
                    "name": "dataflow_relay_subscription_exists",
                    "ok": bool(subscription.get("name")),
                    "details": {
                        "subscription": relay_subscription_name,
                        "name": subscription.get("name"),
                        "topic": subscription.get("topic"),
                        "error": subscription_error,
                    },
                }
            )

    # Check A: IAM correctness for all relevant service accounts.
    permission_ctx = resolved_ctx
    if resolved_ctx.runtime_mode == "dataflow" and not relay_resources_ok:
        permission_tf_outputs = dict(tf_outputs)
        permission_tf_outputs.pop("relay_pubsub_topic", None)
        permission_tf_outputs.pop("relay_pubsub_subscription", None)
        permission_ctx = replace(resolved_ctx, terraform_outputs=permission_tf_outputs)
    permission_report = run_permission_checks(permission_ctx)
    checks.append({"name": "permission_matrix", "ok": permission_report["ok"], "details": permission_report})

    # Check B: Scheduler job exists and can be inspected.
    if resolved_ctx.scheduler_enabled:
        scheduler = _describe_scheduler_job(
            resolved_ctx.project_id,
            resolved_ctx.location,
            resolved_ctx.scheduler_job_name,
        )
        checks.append(
            {
                "name": "scheduler_exists",
                "ok": bool(scheduler.get("name")),
                "details": {"name": scheduler.get("name"), "state": scheduler.get("state")},
            }
        )

        scheduler_http_target = scheduler.get("httpTarget", {}) if isinstance(scheduler, dict) else {}
        scheduler_uri = _normalize_url(str(scheduler_http_target.get("uri") or ""))
        scheduler_oidc = scheduler_http_target.get("oidcToken", {}) if isinstance(scheduler_http_target, dict) else {}
        scheduler_audience = _normalize_url(str(scheduler_oidc.get("audience") or ""))
        scheduler_sa_email = str(scheduler_oidc.get("serviceAccountEmail") or "").strip()
        expected_scheduler_sa = _expand(
            matrix["service_accounts"]["scheduler_invoker"]["email_template"],
            resolved_ctx,
        )

        run_service = _describe_run_service(
            resolved_ctx.project_id,
            resolved_ctx.location,
            resolved_ctx.function_name,
        )
        expected_function_uri = _normalize_url(str((run_service.get("status") or {}).get("url") or ""))
        expected_cloudfunctions_uri = _normalize_url(
            f"https://{resolved_ctx.location}-{resolved_ctx.project_id}.cloudfunctions.net/{resolved_ctx.function_name}"
        )
        expected_scheduler_uri = _normalize_url(
            str(resolved_ctx.terraform_outputs.get("scheduler_target_uri") or "")
        )

        checks.append(
            {
                "name": "scheduler_target_uri_matches_function",
                "ok": bool(
                    not scheduler_uri
                    or (expected_scheduler_uri and scheduler_uri == expected_scheduler_uri)
                    or scheduler_uri == expected_function_uri
                    or scheduler_uri == expected_cloudfunctions_uri
                ),
                "details": {
                    "scheduler_uri": scheduler_uri,
                    "expected_scheduler_uri": expected_scheduler_uri,
                    "expected_function_uri": expected_function_uri,
                    "expected_cloudfunctions_uri": expected_cloudfunctions_uri,
                    "skipped": not scheduler_uri,
                },
            }
        )
        checks.append(
            {
                "name": "scheduler_oidc_audience_matches_uri",
                "ok": bool(not scheduler_audience or not scheduler_uri or scheduler_audience == scheduler_uri),
                "details": {
                    "audience": scheduler_audience,
                    "uri": scheduler_uri,
                    "skipped": not scheduler_audience or not scheduler_uri,
                },
            }
        )
        checks.append(
            {
                "name": "scheduler_oidc_service_account_expected",
                "ok": bool(not scheduler_sa_email or scheduler_sa_email == expected_scheduler_sa),
                "details": {
                    "configured_service_account": scheduler_sa_email,
                    "expected_service_account": expected_scheduler_sa,
                    "skipped": not scheduler_sa_email,
                },
            }
        )

        project_number = _get_project_number(resolved_ctx.project_id)
        scheduler_service_agent_member = (
            f"serviceAccount:service-{project_number}@gcp-sa-cloudscheduler.iam.gserviceaccount.com"
        )
        scheduler_sa_policy = _collect_service_account_policy(expected_scheduler_sa, resolved_ctx.project_id)
        token_creator_members = scheduler_sa_policy.get("roles/iam.serviceAccountTokenCreator", set())
        checks.append(
            {
                "name": "scheduler_service_agent_token_creator",
                "ok": not token_creator_members or scheduler_service_agent_member in token_creator_members,
                "details": {
                    "scheduler_service_agent": scheduler_service_agent_member,
                    "target_service_account": expected_scheduler_sa,
                    "skipped": not token_creator_members,
                },
            }
        )

    # Check C: Cloud SQL instance list is non-empty (coarse sanity check).
    # This can be tightened later by checking a specific expected instance name.
    cloudsql = _run_json(
        [
            "gcloud",
            "sql",
            "instances",
            "list",
            f"--project={ctx.project_id}",
            "--format=json",
        ]
    )
    checks.append({"name": "cloudsql_instance_present", "ok": len(cloudsql) > 0, "details": {"count": len(cloudsql)}})

    # Top-level pass/fail reflects aggregate of all post-deploy checks.
    return {
        "ok": all(c["ok"] for c in checks),
        "checks": checks,
        "failed_checks": [c for c in checks if not c["ok"]],
    }
