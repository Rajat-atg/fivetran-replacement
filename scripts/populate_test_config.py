#!/usr/bin/env python3
"""
populate_test_config.py
=======================
Auto-populates tests/api/test_config.yaml with values derivable from:
  - terraform output (batch SA, JDBC driver GCS paths, Composer bucket, DB password)
  - fixed control-plane values (project, region, DB host/port/name/user)
  - GET /api/v1/environments on the running backend (env_id)

Run from the repo root after `terraform apply` has completed:

    python scripts/populate_test_config.py

Options:
    --terraform-dir DIR    Path to the terraform directory (default: ./terraform)
    --config PATH          Path to test_config.yaml (default: tests/api/test_config.yaml)
    --backend-url URL      Backend URL to query for env_id (default: http://localhost:8080)
    --no-backend           Skip the env_id lookup (fill it in manually)
    --dry-run              Print what would be written without modifying the file
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

try:
    import yaml
except ImportError:
    print("Missing dependency. Run:  pip install pyyaml")
    sys.exit(1)

try:
    import requests as _requests
    _HAS_REQUESTS = True
except ImportError:
    _HAS_REQUESTS = False

# ---------------------------------------------------------------------------
# Fixed values known from terraform.control-plane.auto.tfvars
# ---------------------------------------------------------------------------
FIXED = {
    "gcp.project_id":          "atg-event-streaming-platform",
    "gcp.region":               "asia-south1",
    "gcp.location":             "asia-south1",
    "infra.db.host":            "127.0.0.1",
    "infra.db.port":            5433,
    "infra.db.database":        "atg_eve_str_db",
    "infra.db.user":            "atg_eve_str_user",
    "infra.cloudrun.skip":      True,
    "infra.cloudrun.service_name": "orchestrator-atg-eve-str-pipe",
    "batch.connection.db_type": "postgres",
    "batch.connection.driver_class": "org.postgresql.Driver",
    "batch.connection.username": "dbadmin",
    "batch.connection.secret_ref": "batch-rds-db-password",
    "batch.connection.jdbc_url": "jdbc:postgresql://127.0.0.1:5434/batchdb",
    "batch.job.dataflow_template_gcs_path": "gs://atg-event-streaming-source-code/dataflow-templates/batch/metadata.json",
    "batch.db_validation.db_type": "postgres",
    "batch.db_validation.jdbc_url": "jdbc:postgresql://127.0.0.1:5434/batchdb",
    "batch.db_validation.username": "dbadmin",
    "batch.db_validation.secret_ref": "batch-rds-db-password",
    "aws.region":               "eu-north-1",
    "aws.sqs_queue_url":        "https://sqs.eu-north-1.amazonaws.com/905418319372/streaming-mvp-queue",
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _nested_set(d: dict, dot_path: str, value) -> None:
    """Set a value in a nested dict using dot notation."""
    keys = dot_path.split(".")
    for k in keys[:-1]:
        d = d.setdefault(k, {})
    d[keys[-1]] = value


def _nested_get(d: dict, dot_path: str, default=None):
    keys = dot_path.split(".")
    for k in keys:
        if not isinstance(d, dict):
            return default
        d = d.get(k, default)
    return d


def run_terraform_output(terraform_dir: str) -> dict:
    """Run `terraform output -json` and return the parsed dict."""
    print(f"==> Running terraform output in {terraform_dir} ...")
    try:
        result = subprocess.run(
            ["terraform", "output", "-json"],
            cwd=terraform_dir,
            capture_output=True,
            text=True,
            timeout=30,
        )
    except FileNotFoundError:
        print("    WARNING: terraform not found — skipping terraform outputs")
        return {}
    except subprocess.TimeoutExpired:
        print("    WARNING: terraform output timed out — skipping")
        return {}

    if result.returncode != 0:
        print(f"    WARNING: terraform output failed:\n{result.stderr.strip()}")
        return {}

    try:
        raw = json.loads(result.stdout)
        # Each key is {"value": ..., "sensitive": ..., "type": ...}
        return {k: v.get("value") for k, v in raw.items()}
    except json.JSONDecodeError as exc:
        print(f"    WARNING: could not parse terraform output JSON: {exc}")
        return {}


def fetch_env_id(backend_url: str, email: str, password: str) -> str | None:
    """Log in to the backend and fetch the first environment's env_id."""
    if not _HAS_REQUESTS:
        print("    WARNING: requests not installed — skipping env_id lookup")
        return None

    base = backend_url.rstrip("/")
    try:
        # Try login
        r = _requests.post(
            f"{base}/api/v1/auth/login",
            json={"email": email, "password": password},
            timeout=5,
        )
        if r.status_code != 200:
            print(f"    WARNING: login failed ({r.status_code}) — skipping env_id lookup")
            return None
        token = r.json().get("token")

        # Try GET /api/v1/environments
        r2 = _requests.get(
            f"{base}/api/v1/environments",
            headers={"Authorization": f"Bearer {token}"},
            timeout=5,
        )
        if r2.status_code == 200:
            envs = r2.json()
            if isinstance(envs, list) and envs:
                env_id = envs[0].get("env_id") or envs[0].get("id")
                if env_id:
                    print(f"    env_id from /api/v1/environments: {env_id}")
                    return env_id
            print("    WARNING: /api/v1/environments returned no environments")
        elif r2.status_code in (404, 501):
            print("    WARNING: /api/v1/environments not yet implemented — skipping env_id")
        else:
            print(f"    WARNING: /api/v1/environments returned {r2.status_code}")
    except Exception as exc:
        print(f"    WARNING: could not reach backend at {backend_url}: {exc}")
    return None


# ---------------------------------------------------------------------------
# Comment-preserving YAML patcher
# ---------------------------------------------------------------------------

def _yaml_scalar(value) -> str:
    """Format a Python value as a YAML scalar string."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if value is None:
        return "''"
    s = str(value)
    # Quote if contains special chars or is empty
    if not s or any(c in s for c in ': #{}[]|>&*!,'):
        return f'"{s}"'
    return s


def _patch_yaml_file(path: Path, updates: dict) -> None:
    """
    Update specific key values in a YAML file without touching comments,
    blank lines, or formatting.  Only works for simple scalar leaf values
    (strings, ints, bools) — not nested structures.

    For each dot_path in updates we locate the leaf key by walking the
    file line by line, tracking indentation depth to match nesting.
    """
    lines = path.read_text().splitlines(keepends=True)

    for dot_path, (_, new_value) in updates.items():
        keys = dot_path.split(".")
        depth = 0          # how many keys we've matched so far
        matched_lines: list[int] = []

        for i, line in enumerate(lines):
            stripped = line.lstrip()
            if not stripped or stripped.startswith("#"):
                continue

            indent = len(line) - len(line.lstrip())
            key_match = re.match(r'^(\s*)([^#\s][^:]*?)\s*:', line)
            if not key_match:
                continue

            line_key = key_match.group(2).strip().strip('"\'')

            # Reset depth if we've gone back to a shallower indent than expected
            if depth > 0 and indent < depth * 2:
                depth = indent // 2

            if line_key == keys[depth]:
                if depth == len(keys) - 1:
                    # Leaf — replace the value, preserve inline comment
                    comment_match = re.search(r'\s+#.*$', line)
                    comment = comment_match.group(0) if comment_match else ""
                    new_scalar = _yaml_scalar(new_value)
                    lines[i] = re.sub(
                        r'(\s*' + re.escape(line_key) + r'\s*:\s*).*?(\s*#.*)?$',
                        lambda m: f"{m.group(1)}{new_scalar}{comment}\n",
                        line,
                    )
                    depth = 0   # reset for next update
                    break
                else:
                    depth += 1

    path.write_text("".join(lines))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Populate test_config.yaml from terraform outputs.")
    parser.add_argument("--terraform-dir", default="terraform", help="Path to terraform directory")
    parser.add_argument("--config", default="tests/api/test_config.yaml")
    parser.add_argument("--backend-url", default="http://localhost:8080")
    parser.add_argument("--no-backend", action="store_true", help="Skip backend env_id lookup")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    config_path = Path(args.config)
    if not config_path.exists():
        print(f"ERROR: config file not found: {config_path}")
        sys.exit(1)

    with open(config_path) as f:
        config = yaml.safe_load(f)

    updates: dict[str, tuple] = {}   # dot_path → (old_value, new_value)

    # ── 1. Fixed values ──────────────────────────────────────────────────────
    print("==> Applying fixed control-plane values...")
    for dot_path, value in FIXED.items():
        old = _nested_get(config, dot_path)
        if old != value:
            updates[dot_path] = (old, value)

    # ── 2. Terraform outputs ─────────────────────────────────────────────────
    tf_outputs = run_terraform_output(args.terraform_dir)

    tf_mapping = {
        # terraform output key             → config dot_path
        "batch_dataflow_sa_email":         "batch.job.service_account",
        "postgres_jdbc_driver_gcs_uri":    "batch.connection.driver_jar_gcs",
        "composer_dags_bucket":            "batch.dag.composer_bucket",
        "cloudsql_private_ip":             None,   # used internally, not in config
        "sql_user_password":               "infra.db.password",
    }

    for tf_key, cfg_path in tf_mapping.items():
        if cfg_path is None:
            continue
        value = tf_outputs.get(tf_key)
        if value:
            old = _nested_get(config, cfg_path)
            if old != value:
                updates[cfg_path] = (old, value)

    # Derive temp_bucket from composer_dags_bucket if not already set
    composer_bucket = tf_outputs.get("composer_dags_bucket") or _nested_get(config, "batch.dag.composer_bucket")
    if composer_bucket:
        # e.g. gs://asia-south1-batch-airflow-env-abc123/dags  →  gs://asia-south1-batch-airflow-env-abc123/temp
        bucket_root = composer_bucket.rsplit("/dags", 1)[0]
        temp_bucket = f"{bucket_root}/temp"
        old = _nested_get(config, "batch.job.temp_bucket")
        if not old:
            updates["batch.job.temp_bucket"] = (old, temp_bucket)

    # ── 3. env_id from backend ───────────────────────────────────────────────
    if not args.no_backend:
        email = _nested_get(config, "auth.email", "dev@example.com")
        password = _nested_get(config, "auth.password", "")
        print(f"==> Querying backend at {args.backend_url} for env_id (auth: {email})...")
        env_id = fetch_env_id(args.backend_url, email, password)
        if env_id:
            old = _nested_get(config, "batch.env_id")
            if old != env_id:
                updates["batch.env_id"] = (old, env_id)

    # ── 4. Apply updates ─────────────────────────────────────────────────────
    print()
    if not updates:
        print("Nothing to update — config already up to date.")
        return

    print(f"{'DRY RUN — ' if args.dry_run else ''}Updates:")
    for dot_path, (old, new) in sorted(updates.items()):
        old_str = repr(old) if old not in (None, "", 0) else "(blank)"
        print(f"  {dot_path}")
        print(f"    {old_str}  →  {repr(new)}")

    if not args.dry_run:
        _patch_yaml_file(config_path, updates)
        print(f"\nWritten to {config_path}")

    # ── 5. Report what still needs manual input ──────────────────────────────
    print()
    print("Fields that still require manual input:")
    manual_fields = {
        "auth.email":                          "Test account email",
        "auth.password":                       "Test account password",
        "aws.access_key_id":                   "AWS access key ID",
        "aws.secret_access_key":               "AWS secret access key",
        "batch.env_id":                        "Environment UUID (auto-filled if backend running)",
        "batch.connection.name":               "Unique name for the test connection (change if 409)",
        "batch.table_config.bq_project":       "BigQuery destination project",
        "batch.table_config.merge_key":        "Primary key column for INCREMENTAL load",
        "batch.table_config.incremental_column":"Watermark column for INCREMENTAL load",
        "deployments.pipeline_id":             "Any existing pipeline UUID (or leave placeholder)",
    }
    for dot_path, description in manual_fields.items():
        current = _nested_get(config, dot_path)
        filled = current not in (None, "", 0, "a0000000-0000-0000-0000-000000000001")
        status = "OK " if filled else "   "
        print(f"  {status} {dot_path:<50} {description}")


if __name__ == "__main__":
    main()
