#!/usr/bin/env python3
"""
Batch DAG generation + deployment + trigger test script
========================================================

Picks up seeded job/table-config metadata from the control-plane DB (already
inserted via batch/dag_generator/samples/seed_batch_test_data.sql), calls the
backend API to generate DAG files, deploy them to Cloud Composer, and
optionally trigger / poll a single-table on-demand run.

Seeded job IDs (UUIDs from seed_batch_test_data.sql):
  c0000000-0000-0000-0000-000000000001  FULL_LOAD    @daily
  c0000000-0000-0000-0000-000000000002  INCREMENTAL  0 2 * * *
  c0000000-0000-0000-0000-000000000003  INCREMENTAL  0 6 * * *
  c0000000-0000-0000-0000-000000000004  FULL_LOAD    0 1 * * *

Usage
-----
  pip install requests pyyaml          # one-time

  # Generate + deploy all 4 seeded jobs, then trigger table d...0001
  python tests/api/test_batch_dag_flow.py --trigger d0000000-0000-0000-0000-000000000001

  # Generate only (no deploy, no trigger)
  python tests/api/test_batch_dag_flow.py --generate-only

  # Single job, dry-run preview (no HTTP calls)
  python tests/api/test_batch_dag_flow.py --jobs c0000000-0000-0000-0000-000000000002 --dry-run

  # Custom config path
  python tests/api/test_batch_dag_flow.py --config /path/to/test_config.yaml

Exit codes
----------
  0  all steps succeeded
  1  at least one step failed
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

try:
    import requests
    import yaml
except ImportError:
    print("Missing dependencies. Run:  pip install requests pyyaml")
    sys.exit(1)

try:
    import jwt as pyjwt
except ImportError:
    pyjwt = None

# ---------------------------------------------------------------------------
# ANSI colours
# ---------------------------------------------------------------------------
_USE_COLOR = sys.stdout.isatty()

def _c(code: str, text: str) -> str:
    return f"\033[{code}m{text}\033[0m" if _USE_COLOR else text

def green(t: str)  -> str: return _c("32", t)
def red(t: str)    -> str: return _c("31", t)
def yellow(t: str) -> str: return _c("33", t)
def cyan(t: str)   -> str: return _c("36", t)
def bold(t: str)   -> str: return _c("1",  t)
def dim(t: str)    -> str: return _c("2",  t)

# ---------------------------------------------------------------------------
# Seeded UUIDs (from seed_batch_test_data.sql)
# ---------------------------------------------------------------------------
SEEDED_JOBS = [
    {"job_id": "c0000000-0000-0000-0000-000000000001", "label": "FULL_LOAD    @daily"},
    {"job_id": "c0000000-0000-0000-0000-000000000002", "label": "INCREMENTAL  0 2 * * *"},
    {"job_id": "c0000000-0000-0000-0000-000000000003", "label": "INCREMENTAL  0 6 * * *"},
    {"job_id": "c0000000-0000-0000-0000-000000000004", "label": "FULL_LOAD    0 1 * * *"},
]

# ---------------------------------------------------------------------------
# Config helpers
# ---------------------------------------------------------------------------

def load_config(path: str) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)

def cfg(config: dict, dot_path: str, default: Any = None) -> Any:
    parts = dot_path.split(".")
    val = config
    for p in parts:
        if isinstance(val, dict):
            val = val.get(p)
        else:
            return default
    return val if val is not None else default

# ---------------------------------------------------------------------------
# HTTP helpers
# ---------------------------------------------------------------------------

class Client:
    def __init__(self, base_url: str, timeout: int = 30, verbose: bool = False):
        self.base_url = base_url.rstrip("/")
        self.timeout  = timeout
        self.verbose  = verbose
        self.token: str | None = None
        self.session  = requests.Session()

    def _headers(self) -> dict:
        h = {"Content-Type": "application/json"}
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        return h

    def _log_verbose(self, method: str, url: str, body: Any, resp: requests.Response) -> None:
        print(dim(f"  → {method} {url}"))
        if body:
            print(dim(f"  body: {json.dumps(body, indent=2)}"))
        try:
            print(dim(f"  ← {resp.status_code} {json.dumps(resp.json(), indent=2)[:800]}"))
        except Exception:
            print(dim(f"  ← {resp.status_code} (non-JSON)"))

    def request(self, method: str, path: str, body: Any = None,
                params: dict | None = None) -> requests.Response:
        url = self.base_url + path
        resp = self.session.request(
            method, url,
            headers=self.headers(),
            json=body,
            params=params,
            timeout=self.timeout,
        )
        if self.verbose:
            self._log_verbose(method, url, body, resp)
        return resp

    # expose so subclasses / tests can override
    def headers(self) -> dict:
        return self._headers()

    def get(self, path: str, params: dict | None = None) -> requests.Response:
        return self.request("GET", path, params=params)

    def post(self, path: str, body: Any = None) -> requests.Response:
        return self.request("POST", path, body=body)


def format_http_error(client: Client, method: str, path: str, resp: requests.Response) -> str:
    url = client.base_url + path
    body_preview = resp.text.strip()[:400] or "<empty response body>"
    detail = f"HTTP {resp.status_code} on {method} {url}: {body_preview}"
    if resp.status_code == 404:
        detail += (
            "  Likely cause: this backend does not implement that route yet "
            "(the docs mention it, but the running app may not expose it)."
        )
    return detail

# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

def _mint_local_test_token(email: str) -> str | None:
    secret = os.getenv("JWT_SECRET", "").strip()
    if not secret or pyjwt is None:
        return None

    now = datetime.now(timezone.utc)
    payload = {
        "sub": "local-batch-test-user",
        "email": email,
        "login_type": "password",
        "iat": now,
        "exp": now + timedelta(hours=24),
    }
    return pyjwt.encode(payload, secret, algorithm="HS256")


def authenticate(client: Client, config: dict, dry_run: bool, local: bool = False) -> bool:
    email    = cfg(config, "auth.email", "dev@example.com")
    password = cfg(config, "auth.password", "testpass123")
    name     = cfg(config, "auth.display_name", "Dev User")

    print(bold("\n── Auth ──────────────────────────────────────"))

    if dry_run:
        print(yellow("  [DRY-RUN] Would POST /api/v1/auth/signup then /api/v1/auth/login"))
        client.token = "dry-run-token"
        return True

    if local and os.getenv("BATCH_TEST_BYPASS_AUTH", "").strip() == "1":
        token = _mint_local_test_token(email)
        if token:
            client.token = token
            print(green(f"  ✓ Using local bypass token for {email}"))
            return True
        print(yellow("  ⚠  Local auth bypass requested but JWT_SECRET/PyJWT unavailable; falling back to HTTP auth"))

    # Try signup first (idempotent — 400/409 if account exists)
    resp = client.post("/api/v1/auth/signup", {
        "email": email, "password": password, "display_name": name,
    })
    if resp.status_code == 200:
        data = resp.json()
        client.token = data.get("token") or (data.get("user") or {}).get("token")
        if client.token:
            print(green(f"  ✓ Signed up as {email}"))
            return True

    # Fall back to login
    resp = client.post("/api/v1/auth/login", {"email": email, "password": password})
    if resp.status_code == 200:
        data = resp.json()
        client.token = data.get("token") or (data.get("user") or {}).get("token")
        if client.token:
            print(green(f"  ✓ Logged in as {email}"))
            return True

    print(red(f"  ✗ Auth failed — signup {resp.status_code}: {resp.text[:200]}"))
    return False

# ---------------------------------------------------------------------------
# Step: generate DAGs
# ---------------------------------------------------------------------------

def step_generate(client: Client, job_id: str, label: str,
                  dry_run: bool, api_dry_run: bool,
                  deploy: bool, composer_bucket: str, gcp_project_id: str) -> bool:
    """Call POST /api/v1/batch/dags/generate for one job."""
    tag = f"[{label}]"

    if dry_run:
        suffix = " deploy=true" if deploy else ""
        print(yellow(f"  [DRY-RUN] Would POST /api/v1/batch/dags/generate  job_id={job_id}{suffix}"))
        return True

    body: dict[str, Any] = {"job_id": job_id}
    if api_dry_run:
        body["dry_run"] = True
    elif deploy:
        body["deploy"] = True
        body["composer_dags_bucket"] = composer_bucket
        body["gcp_project_id"] = gcp_project_id

    action = "Generating + deploying DAGs" if deploy else "Generating DAGs"
    print(f"  → {action} for {tag} job_id={job_id} ...", end=" ", flush=True)
    old_timeout = client.timeout
    client.timeout = max(client.timeout, 180 if deploy else 60)
    try:
        resp = client.post("/api/v1/batch/dags/generate", body)
    finally:
        client.timeout = old_timeout

    if resp.status_code == 200:
        try:
            data = resp.json()
            files = data.get("files_written") or data.get("files") or data.get("dag_files") or []
            n = len(files) if isinstance(files, list) else "?"
            deployed = bool(data.get("deployed"))
            if deploy:
                print(green(f"✓  ({n} files generated, deployed={deployed})"))
            else:
                print(green(f"✓  ({n} files generated)"))
        except Exception:
            print(green("✓"))
        return True

    print(red(f"✗  {format_http_error(client, 'POST', '/api/v1/batch/dags/generate', resp)}"))
    return False

# ---------------------------------------------------------------------------
# Step: list DAG files
# ---------------------------------------------------------------------------

def step_list_files(client: Client, job_id: str, label: str,
                    dry_run: bool) -> list[str]:
    """
    Call GET /api/v1/batch/dags/{job_id}/files.
    Returns list of file names (for display).
    """
    tag = f"[{label}]"

    if dry_run:
        print(yellow(f"  [DRY-RUN] Would GET /api/v1/batch/dags/{job_id}/files"))
        return []

    print(f"  → Listing DAG files for {tag} ...", end=" ", flush=True)
    path = f"/api/v1/batch/dags/{job_id}/files"
    resp = client.get(path)

    if resp.status_code == 200:
        try:
            data  = resp.json()
            files = data if isinstance(data, list) else (data.get("files") or [])
            names = [
                f.get("filename") or f.get("file_name") or str(f)
                if isinstance(f, dict) else str(f)
                for f in files
            ]
            print(green(f"✓  {len(names)} file(s)"))
            for n in names:
                print(dim(f"       {n}"))
            return names
        except Exception:
            print(green("✓  (could not parse file list)"))
            return []

    if resp.status_code == 404:
        print(yellow(f"⚠  {format_http_error(client, 'GET', path, resp)}"))
        return []

    print(red(f"✗  {format_http_error(client, 'GET', path, resp)}"))
    return []

# ---------------------------------------------------------------------------
# Step: trigger on-demand run
# ---------------------------------------------------------------------------

def step_trigger(client: Client, table_config_id: str, load_mode: str,
                 triggered_by: str, dry_run: bool) -> dict | None:
    """
    POST /api/v1/batch/table-configs/{table_config_id}/trigger
    Returns the response JSON (contains run_id, dag_id, dag_run_id).
    """
    path = f"/api/v1/batch/table-configs/{table_config_id}/trigger"

    if dry_run:
        print(yellow(f"  [DRY-RUN] Would POST {path}"))
        return {}

    body = {"load_mode": load_mode, "triggered_by": triggered_by}
    print(f"  → Triggering on-demand run  table_config_id={table_config_id} ...",
          end=" ", flush=True)
    resp = client.post(path, body)

    if resp.status_code == 200:
        data = resp.json()
        run_id     = data.get("run_id", "")
        dag_id     = data.get("dag_id", "")
        dag_run_id = data.get("dag_run_id", "")
        print(green(f"✓  dag_id={dag_id}  run_id={run_id}"))
        return data

    print(red(f"✗  HTTP {resp.status_code}: {resp.text[:200]}"))
    return None

# ---------------------------------------------------------------------------
# Step: poll trigger status
# ---------------------------------------------------------------------------

TERMINAL_STATES = {"success", "failed", "error", "skipped", "upstream_failed"}

def step_poll(client: Client, table_config_id: str, run_data: dict,
              max_polls: int = 20, interval: int = 15, dry_run: bool = False) -> bool:
    """
    GET /api/v1/batch/table-configs/{table_config_id}/trigger/{run_id}/status
    Polls until a terminal state is reached or max_polls is exhausted.
    """
    run_id     = run_data.get("run_id", "")
    dag_id     = run_data.get("dag_id", "")
    dag_run_id = run_data.get("dag_run_id", "")

    if dry_run:
        print(yellow(f"  [DRY-RUN] Would poll status for run_id={run_id}"))
        return True

    if not run_id:
        print(yellow("  ⚠  No run_id in trigger response — skipping poll"))
        return True

    path   = f"/api/v1/batch/table-configs/{table_config_id}/trigger/{run_id}/status"
    gcs_uri     = run_data.get("gcs_uri", "")
    params = {"dag_id": dag_id, "dag_run_id": dag_run_id, "gcs_uri": gcs_uri}

    print(f"\n  Polling run status (up to {max_polls}× every {interval}s):")

    for attempt in range(1, max_polls + 1):
        resp = client.get(path, params=params)

        if resp.status_code != 200:
            print(red(f"  ✗  Poll {attempt}: HTTP {resp.status_code}: {resp.text[:200]}"))
            return False

        try:
            data  = resp.json()
            state = (data.get("state") or data.get("status") or "unknown").lower()
        except Exception:
            state = "unknown"

        ts = time.strftime("%H:%M:%S")
        if state in TERMINAL_STATES:
            icon = green("✓") if state == "success" else red("✗")
            print(f"  {icon}  [{ts}] Poll {attempt}: state={bold(state)}")
            return state == "success"

        print(dim(f"  ·  [{ts}] Poll {attempt}/{max_polls}: state={state} — waiting {interval}s"))
        time.sleep(interval)

    print(yellow(f"  ⚠  Max polls reached without terminal state"))
    return False

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

DEFAULT_CONFIG = str(Path(__file__).parent / "test_config.yaml")

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Generate, deploy, and test batch pipeline DAGs from seeded metadata.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("--config", default=DEFAULT_CONFIG,
                   help=f"Path to test_config.yaml  (default: {DEFAULT_CONFIG})")
    p.add_argument("--local", action="store_true",
                   help="Override base_url to http://localhost:8080 (local backend).  "
                        "Use with run_batch_dag_test_local.sh which starts uvicorn first.")
    p.add_argument("--jobs", default=None,
                   help="Comma-separated job UUIDs to process.  "
                        "Defaults to all 4 seeded UUIDs.")
    p.add_argument("--generate-only", action="store_true",
                   help="Stop after DAG generation — skip deployment and trigger.")
    p.add_argument("--api-dry-run", action="store_true",
                   help="Pass dry_run=true to the generate endpoint "
                        "(preview without writing files).")
    p.add_argument("--dry-run", action="store_true",
                   help="Preview all steps without making any HTTP calls.")
    p.add_argument("--trigger", metavar="TABLE_CONFIG_ID",
                   help="After DAG generation/deployment, trigger an on-demand run for this table_config_id.")
    p.add_argument("--trigger-mode", default="incremental",
                   choices=["incremental", "full"],
                   help="load_mode for the trigger call  (default: incremental).")
    p.add_argument("--no-poll", action="store_true",
                   help="Skip status polling after trigger.")
    p.add_argument("--poll-interval", type=int, default=15,
                   help="Seconds between poll attempts  (default: 15).")
    p.add_argument("--max-polls", type=int, default=20,
                   help="Maximum number of poll attempts  (default: 20).")
    p.add_argument("--verbose", action="store_true",
                   help="Print every HTTP request/response body.")
    return p.parse_args()


def main() -> int:
    args   = parse_args()
    config = load_config(args.config)

    base_url        = "http://localhost:8080" if args.local else cfg(config, "runner.base_url", "http://localhost:8080")
    timeout         = int(cfg(config, "runner.timeout", 120))
    composer_bucket = cfg(config, "batch.dag.composer_bucket", "")
    gcp_project_id  = cfg(config, "gcp.project_id", "")
    email           = cfg(config, "auth.email", "dev@example.com")

    client = Client(base_url, timeout=timeout, verbose=args.verbose)

    # Select jobs to process
    if args.jobs:
        job_ids = [j.strip() for j in args.jobs.split(",")]
        jobs = [
            next((s for s in SEEDED_JOBS if s["job_id"] == jid),
                 {"job_id": jid, "label": jid})
            for jid in job_ids
        ]
    else:
        jobs = SEEDED_JOBS

    print(bold(f"\n{'='*60}"))
    print(bold(" Batch DAG Flow Test"))
    print(bold(f"{'='*60}"))
    print(f"  base_url : {base_url}")
    print(f"  jobs     : {len(jobs)}")
    print(f"  deploy   : {'no (--generate-only)' if args.generate_only else 'yes (via /batch/dags/generate)'}")
    print(f"  trigger  : {args.trigger or 'none'}")
    print(f"  dry-run  : {args.dry_run}")
    print()

    # ── Auth ──────────────────────────────────────────────────────────────
    if not authenticate(client, config, args.dry_run, local=args.local):
        return 1

    failures = 0

    # ── Per-job: generate → list → deploy ─────────────────────────────────
    for job in jobs:
        job_id = job["job_id"]
        label  = job["label"]

        print(bold(f"\n── Job: {label} ──────────────────────────────────────"))

        deploy = (not args.generate_only) and bool(composer_bucket) and not args.api_dry_run
        if not args.generate_only and not composer_bucket:
            print(yellow("  ⚠  batch.dag.composer_bucket not set in config — generating without deployment"))

        ok = step_generate(
            client,
            job_id,
            label,
            args.dry_run,
            args.api_dry_run,
            deploy,
            composer_bucket,
            gcp_project_id,
        )
        if not ok:
            failures += 1
            continue

        step_list_files(client, job_id, label, args.dry_run)

    # ── Trigger + poll ────────────────────────────────────────────────────
    if args.trigger and not args.generate_only:
        print(bold(f"\n── Trigger ───────────────────────────────────────────"))
        run_data = step_trigger(
            client,
            table_config_id=args.trigger,
            load_mode=args.trigger_mode,
            triggered_by=email,
            dry_run=args.dry_run,
        )
        if run_data is None:
            failures += 1
        elif not args.no_poll and run_data:
            ok = step_poll(
                client,
                table_config_id=args.trigger,
                run_data=run_data,
                max_polls=args.max_polls,
                interval=args.poll_interval,
                dry_run=args.dry_run,
            )
            if not ok:
                failures += 1

    # ── Summary ───────────────────────────────────────────────────────────
    print(bold(f"\n{'='*60}"))
    if failures == 0:
        print(green(bold(" All steps passed.")))
    else:
        print(red(bold(f" {failures} step(s) failed.")))
    print(bold(f"{'='*60}\n"))

    return 0 if failures == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
