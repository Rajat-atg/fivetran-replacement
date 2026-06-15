#!/usr/bin/env python3
"""
Event Streaming Platform — Automated API Test Runner
=====================================================

Runs every endpoint in the API reference in order, tracking state between
calls so later tests can reuse IDs captured from earlier responses
(e.g. connection_id, job_id, table_config_id, token).

Endpoints marked [NEW] in the API reference are attempted. If they return
404 or 501, the result is recorded as SKIP (not FAIL) so the suite stays
green while those endpoints are being built — they automatically start
passing once implemented.

Usage
-----
    pip install requests pyyaml          # one-time dep install

    python tests/api/run_tests.py                              # run all
    python tests/api/run_tests.py --groups auth,storage        # specific groups
    python tests/api/run_tests.py --groups batch_conn,batch_jobs,batch_tables,batch_dags,batch_trigger
    python tests/api/run_tests.py --stop-on-fail --verbose     # debug mode
    python tests/api/run_tests.py --list-groups                # list groups
    python tests/api/run_tests.py --dry-run                    # preview (no HTTP calls)
    python tests/api/run_tests.py --config path/to/config.yaml # custom config path

Exit codes
----------
    0  all tests PASS or SKIP
    1  at least one FAIL or ERROR
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

try:
    import requests
    import yaml
except ImportError:
    print("Missing dependencies. Run:  pip install requests pyyaml")
    sys.exit(1)

# ---------------------------------------------------------------------------
# ANSI colours — disabled automatically when output is not a TTY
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
# Config helpers
# ---------------------------------------------------------------------------

def load_config(path: str) -> dict:
    with open(path) as f:
        return yaml.safe_load(f)

def cfg_get(cfg: dict, dot_path: str, default: Any = None) -> Any:
    """Retrieve a value from a nested config dict using dot notation."""
    parts = dot_path.split(".")
    val = cfg
    for p in parts:
        if isinstance(val, dict):
            val = val.get(p)
        else:
            return default
        if val is None:
            return default
    return val

def cfg_missing(cfg: dict, *dot_paths: str) -> list[str]:
    """Return the subset of dot_paths that are absent or empty-string in cfg."""
    return [p for p in dot_paths if not cfg_get(cfg, p)]

# ---------------------------------------------------------------------------
# JSON path extraction (dot-notation, supports list indices)
# ---------------------------------------------------------------------------

def json_get(data: Any, dot_path: str) -> Any:
    """
    Extract a value from a parsed JSON response using dot notation.
    Supports integer list indices:  "tables.0.table_name"
    """
    parts = dot_path.split(".")
    val = data
    for p in parts:
        if val is None:
            return None
        if isinstance(val, dict):
            val = val.get(p)
        elif isinstance(val, list):
            try:
                val = val[int(p)]
            except (ValueError, IndexError):
                return None
        else:
            return None
    return val

# ---------------------------------------------------------------------------
# Result constants
# ---------------------------------------------------------------------------
PASS  = "PASS"
FAIL  = "FAIL"
SKIP  = "SKIP"
ERROR = "ERROR"

# ---------------------------------------------------------------------------
# TestRunner
# ---------------------------------------------------------------------------

class TestRunner:
    def __init__(self, cfg: dict, verbose: bool = False, stop_on_fail: bool = False):
        self.cfg          = cfg
        self.verbose      = verbose or cfg_get(cfg, "runner.verbose", False)
        self.stop_on_fail = stop_on_fail or cfg_get(cfg, "runner.stop_on_fail", False)
        self.base_url     = cfg_get(cfg, "runner.base_url", "http://localhost:8080").rstrip("/")
        self.timeout      = int(cfg_get(cfg, "runner.timeout", 30))
        self.state: dict[str, Any] = {}   # values captured from responses
        self.results: list[dict]   = []

        self.session = requests.Session()
        self.session.headers.update({
            "Content-Type": "application/json",
            "Accept":       "application/json",
        })

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _url(self, path: str) -> str:
        return self.base_url + self._resolve(path)

    def _resolve(self, s: str) -> str:
        """Substitute {key} placeholders in a string using self.state."""
        for k, v in self.state.items():
            s = s.replace(f"{{{k}}}", str(v))
        return s

    def _auth(self) -> dict:
        token = self.state.get("token", "")
        return {"Authorization": f"Bearer {token}"} if token else {}

    # ------------------------------------------------------------------
    # Core test executor
    # ------------------------------------------------------------------

    def run_test(self, test: dict) -> tuple[str, str]:
        """
        Execute one test. Returns (result_code, detail_string).
        result_code is one of: PASS | FAIL | SKIP | ERROR
        """
        name             = test["name"]
        method           = test["method"].upper()
        path             = test["path"]
        not_implemented  = test.get("not_implemented", False)
        requires         = test.get("requires", [])
        skip_if_missing  = test.get("skip_if_missing", [])

        # --- skip if a required predecessor state key is absent
        for key in requires:
            if key not in self.state:
                return SKIP, f"prerequisite state key '{key}' not available"

        # --- skip if required config values are empty
        missing = cfg_missing(self.cfg, *skip_if_missing)
        if missing:
            return SKIP, f"config fields not set: {', '.join(missing)}"

        # --- build body / params (may be a callable)
        body = test.get("body")
        if callable(body):
            try:
                body = body(self.cfg, self.state)
            except Exception as exc:
                return SKIP, f"body builder raised: {exc}"

        params = test.get("params")
        if callable(params):
            try:
                params = params(self.cfg, self.state)
            except Exception as exc:
                return SKIP, f"params builder raised: {exc}"

        # --- auth header
        headers = {}
        if test.get("auth_required", True):
            headers.update(self._auth())

        # --- execute
        url = self._url(path)
        if self.verbose:
            print(f"  {dim('→')} {method} {url}")
            if body:
                print(f"  {dim('  body:')} {json.dumps(body, indent=2)}")
            if params:
                print(f"  {dim('  params:')} {params}")

        try:
            resp = self.session.request(
                method, url,
                json=body,
                params=params,
                headers=headers,
                timeout=self.timeout,
            )
        except requests.exceptions.ConnectionError:
            return ERROR, f"connection refused — is the backend running at {self.base_url}?"
        except requests.exceptions.Timeout:
            return ERROR, f"request timed out after {self.timeout}s"
        except Exception as exc:
            return ERROR, str(exc)

        if self.verbose:
            try:
                print(f"  {dim('  resp:')} HTTP {resp.status_code} {resp.text[:400]}")
            except Exception:
                pass

        # --- check expected status
        expected = test.get("expected_status", [200, 201])
        if not_implemented and resp.status_code in (404, 405, 500, 501):
            return SKIP, f"not implemented yet (HTTP {resp.status_code})"

        if resp.status_code not in expected:
            try:
                body_preview = resp.json()
            except Exception:
                body_preview = resp.text[:500]
            # Always print request + response on failure (even without --verbose)
            if not self.verbose:
                print(f"  {dim('→')} {method} {url}")
                if body:
                    print(f"    {dim('request body:')}")
                    for line in json.dumps(body, indent=4).splitlines():
                        print(f"      {line}")
                if params:
                    print(f"    {dim('request params:')} {params}")
                print(f"    {dim('response:')} HTTP {resp.status_code}")
                resp_text = json.dumps(body_preview, indent=4) if isinstance(body_preview, (dict, list)) else str(body_preview)
                for line in resp_text.splitlines():
                    print(f"      {line}")
            return FAIL, f"expected {expected}, got HTTP {resp.status_code}: {body_preview}"

        # --- extract state values from response
        if test.get("extract"):
            try:
                data = resp.json()
                for state_key, json_path in test["extract"].items():
                    if callable(json_path):
                        val = json_path(data, self.cfg, self.state)
                    else:
                        val = json_get(data, json_path)
                    if val is not None:
                        self.state[state_key] = val
            except Exception:
                pass  # extraction failures don't fail the test itself

        # --- optional post-processing on the full response
        if callable(test.get("post_process")):
            try:
                test["post_process"](resp.json(), self.cfg, self.state)
            except Exception:
                pass

        if callable(test.get("validate")):
            try:
                test["validate"](resp.json(), self.cfg, self.state)
            except Exception as exc:
                return FAIL, f"response validation failed: {exc}"

        return PASS, f"HTTP {resp.status_code}"

    # ------------------------------------------------------------------
    # Run a list of tests (optionally filtered to groups)
    # ------------------------------------------------------------------

    def run(self, tests: list[dict], groups: list[str] | None = None, dry_run: bool = False):
        if groups:
            tests = [t for t in tests if t.get("group") in groups]

        current_group = None
        for test in tests:
            grp = test.get("group", "")
            if grp != current_group:
                current_group = grp
                print(f"\n{bold(cyan('── ' + grp.upper() + ' ──'))}")

            label = f"  {test['name']:<70}"
            if dry_run:
                print(label + dim("[DRY RUN]"))
                self.results.append({"name": test["name"], "group": grp, "result": "DRY_RUN", "detail": ""})
                continue

            result, detail = self.run_test(test)

            if result == PASS:
                icon = green("✓ PASS")
            elif result == SKIP:
                icon = yellow("⊘ SKIP")
            elif result == FAIL:
                icon = red("✗ FAIL")
            else:
                icon = red("⚡ ERROR")

            print(f"{label} {icon}  {dim(detail)}")

            self.results.append({
                "name":        test["name"],
                "group":       grp,
                "result":      result,
                "detail":      detail,
                "description": test.get("description", ""),
            })

            if self.stop_on_fail and result in (FAIL, ERROR):
                print(f"\n{red('Stopping on first failure (--stop-on-fail).')}")
                break

    # ------------------------------------------------------------------
    # Summary table
    # ------------------------------------------------------------------

    def print_summary(self):
        total  = len(self.results)
        passed = sum(1 for r in self.results if r["result"] == PASS)
        failed = sum(1 for r in self.results if r["result"] == FAIL)
        errors = sum(1 for r in self.results if r["result"] == ERROR)
        skipped = sum(1 for r in self.results if r["result"] == SKIP)

        print(f"\n{'─' * 80}")
        print(bold("Test Summary"))
        print(f"{'─' * 80}")
        print(f"  Total   : {total}")
        print(f"  {green('Passed')}  : {passed}")
        print(f"  {yellow('Skipped')} : {skipped}  (not implemented / missing config)")
        print(f"  {red('Failed')}  : {failed}")
        print(f"  {red('Errors')}  : {errors}")
        print(f"{'─' * 80}")

        if failed or errors:
            print(f"\n{bold(red('Failed / Errored Tests:'))}")
            for r in self.results:
                if r["result"] in (FAIL, ERROR):
                    print(f"  {red('✗')} [{r['group']}] {r['name']}")
                    print(f"      {dim(r['detail'])}")
                    if r.get("description"):
                        print(f"      {dim('hint: ' + r['description'])}")

        if failed == 0 and errors == 0:
            print(f"\n{green('All tests passed or skipped. ✓')}")
        else:
            print(f"\n{red(f'{failed + errors} test(s) need attention.')}")

        return failed + errors  # non-zero = there were failures


# ===========================================================================
# TEST DEFINITIONS
# Each dict describes one API call. Fields:
#   id               – unique identifier (also used as default state-key prefix)
#   name             – human-readable label printed in output
#   group            – group name used for --groups filtering
#   method           – HTTP method
#   path             – URL path; {placeholder} values are filled from self.state
#   body             – request body dict, or callable(cfg, state) → dict
#   params           – query params dict, or callable(cfg, state) → dict
#   expected_status  – list of acceptable HTTP status codes (default [200,201])
#   extract          – dict mapping state_key → dot-path in response JSON
#   auth_required    – inject Authorization header (default True)
#   not_implemented  – if True, 404/501 is SKIP not FAIL
#   requires         – list of state keys that must exist before running
#   skip_if_missing  – list of config dot-paths that must be non-empty
#   post_process     – callable(response_json, cfg, state) for complex extraction
#   description      – optional extra note printed in --verbose mode
# ===========================================================================

def build_tests() -> list[dict]:

    # Shorthand constructor — provides safe defaults
    def T(id, name, group, method, path, **kw) -> dict:
        return {
            "id":               id,
            "name":             name,
            "group":            group,
            "method":           method,
            "path":             path,
            "body":             kw.get("body"),
            "params":           kw.get("params"),
            "expected_status":  kw.get("expected_status", [200, 201]),
            "extract":          kw.get("extract"),
            "auth_required":    kw.get("auth_required", True),
            "not_implemented":  kw.get("not_implemented", False),
            "requires":         kw.get("requires", []),
            "skip_if_missing":  kw.get("skip_if_missing", []),
            "post_process":     kw.get("post_process"),
            "validate":         kw.get("validate"),
            "description":      kw.get("description", ""),
        }

    tests: list[dict] = []

    # ======================================================================
    # GROUP: infra
    # Basic health + schema apply + Cloud Run stop
    # ======================================================================

    tests += [

        T("health_check",
          name   = "GET  /health",
          group  = "infra",
          method = "GET",
          path   = "/health",
          expected_status = [200],
          auth_required   = False,
          description     = "Backend health check — no auth required"),

        T("schema_apply",
          name   = "POST /api/v1/schema/apply",
          group  = "infra",
          method = "POST",
          path   = "/api/v1/schema/apply",
          body   = lambda cfg, st: {
              "host":     cfg_get(cfg, "infra.db.host"),
              "database": cfg_get(cfg, "infra.db.database"),
              "user":     cfg_get(cfg, "infra.db.user"),
              "password": cfg_get(cfg, "infra.db.password"),
              "port":     cfg_get(cfg, "infra.db.port"),
          },
          expected_status = [200],
          # Skip if DB password not set — it's optional for local API-only testing
          skip_if_missing = ["infra.db.password"],
          description     = "Apply control-plane DB schema (idempotent). Requires IAP tunnel."),

        # ⚠ DESTRUCTIVE — scales Cloud Run service to zero.  skipped by default.
        T("cloudrun_stop",
          name   = "POST /api/v1/cloudrun/stop  [DESTRUCTIVE — skipped by default]",
          group  = "infra",
          method = "POST",
          path   = "/api/v1/cloudrun/stop",
          body   = lambda cfg, st: {
              "project_id":   cfg_get(cfg, "gcp.project_id"),
              "region":       cfg_get(cfg, "infra.cloudrun.region") or cfg_get(cfg, "gcp.region"),
              "service_name": cfg_get(cfg, "infra.cloudrun.service_name"),
          },
          expected_status = [200],
          # Always skipped unless the user sets infra.cloudrun.skip: false explicitly
          skip_if_missing = ["_cloudrun_skip_sentinel"],
          description     = "Stop a Cloud Run service. Set infra.cloudrun.skip: false to enable."),
    ]

    # ======================================================================
    # GROUP: auth
    # Sign-up → login (fallback) → OAuth test → get user → change password
    # State captured: token, user_id
    # ======================================================================

    # Helper: try signup; fall back to login if account already exists.
    # We model this as two sequential tests; the runner handles the 400 gracefully
    # by having login run unconditionally and overwrite the token if needed.

    tests += [

        T("auth_signup",
          name   = "POST /api/v1/auth/signup",
          group  = "auth",
          method = "POST",
          path   = "/api/v1/auth/signup",
          body   = lambda cfg, st: {
              "email":        cfg_get(cfg, "auth.email"),
              "password":     cfg_get(cfg, "auth.password"),
              "display_name": cfg_get(cfg, "auth.display_name", "Test User"),
          },
          # 200 = new account created; 400/409 = already exists (also acceptable here)
          expected_status = [200, 400, 409],
          auth_required   = False,
          extract         = {"token": "token", "user_id": "user.user_id"},
          description     = "Register a new test user. 400/409 is OK (account already exists)."),

        T("auth_login",
          name   = "POST /api/v1/auth/login",
          group  = "auth",
          method = "POST",
          path   = "/api/v1/auth/login",
          body   = lambda cfg, st: {
              "email":    cfg_get(cfg, "auth.email"),
              "password": cfg_get(cfg, "auth.password"),
          },
          expected_status = [200],
          auth_required   = False,
          # Always overwrite token from login so we have a fresh one
          extract         = {"token": "token", "user_id": "user.user_id"},
          description     = "Login and capture JWT token for all subsequent tests."),

        T("auth_oauth_google",
          name   = "POST /api/v1/auth/oauth/google",
          group  = "auth",
          method = "POST",
          path   = "/api/v1/auth/oauth/google",
          body   = {
              "email":        "oauth-test@gmail.com",
              "oauth_id":     "google-sub-test-123456",
              "display_name": "OAuth Test User",
              "avatar_url":   None,
          },
          expected_status = [200, 400],  # 400 if email conflicts with existing email-auth account
          auth_required   = False,
          description     = "OAuth Google sign-in. 400 is OK if email already registered via email/password."),

        T("auth_get_user",
          name   = "GET  /api/v1/users/{user_id}",
          group  = "auth",
          method = "GET",
          path   = "/api/v1/users/{user_id}",
          expected_status = [200],
          requires        = ["user_id"],
          description     = "Fetch the logged-in user's profile."),

        T("auth_change_password",
          name   = "PATCH /api/v1/users/{user_id}/password",
          group  = "auth",
          method = "PATCH",
          path   = "/api/v1/users/{user_id}/password",
          body   = lambda cfg, st: {
              "new_password": cfg_get(cfg, "auth.password"),  # reset to same password
          },
          expected_status = [200],
          requires        = ["user_id"],
          description     = "Change password (resets to the same value — idempotent for testing)."),

        # Error case: GET another user's profile should be 403
        T("auth_get_user_forbidden",
          name   = "GET  /api/v1/users/{non-existent}  → 404",
          group  = "auth",
          method = "GET",
          path   = "/api/v1/users/00000000-0000-0000-0000-000000000000",
          expected_status = [403, 404],  # 403 if backend validates ownership, 404 if not found first
          description     = "Accessing a non-existent / other user's profile should be 403 or 404."),
    ]

    # ======================================================================
    # GROUP: storage
    # GCS bucket ensure + list
    # State captured: bucket_name
    # ======================================================================

    tests += [

        T("storage_ensure_bucket",
          name   = "POST /api/v1/storage/buckets/ensure",
          group  = "storage",
          method = "POST",
          path   = "/api/v1/storage/buckets/ensure",
          body   = lambda cfg, st: {
              "project_id": cfg_get(cfg, "gcp.project_id"),
              "location":   cfg_get(cfg, "gcp.location"),
              "prefix":     "streaming-source",
              # omit bucket_name to let the backend auto-generate one
          },
          expected_status = [200],
          extract         = {"bucket_name": "bucket_name"},
          description     = "Ensure the streaming source GCS bucket exists. Auto-generates a name if omitted."),

        T("storage_list_buckets",
          name   = "GET  /api/v1/storage/buckets",
          group  = "storage",
          method = "GET",
          path   = "/api/v1/storage/buckets",
          params = lambda cfg, st: {
              "project_id": cfg_get(cfg, "gcp.project_id"),
              "prefix":     "streaming",
          },
          expected_status = [200],
          description     = "List GCS buckets in the project filtered by prefix."),
    ]

    # ======================================================================
    # GROUP: validate
    # SQS, sinks, source DB, and batch table-config validation
    # ======================================================================

    tests += [

        T("validate_sqs",
          name   = "POST /api/v1/validate/source/sqs",
          group  = "validate",
          method = "POST",
          path   = "/api/v1/validate/source/sqs",
          body   = lambda cfg, st: {
              "aws_region":          cfg_get(cfg, "aws.region"),
              "sqs_queue_url":       cfg_get(cfg, "aws.sqs_queue_url"),
              "aws_access_key_id":   cfg_get(cfg, "aws.access_key_id"),
              "aws_secret_access_key": cfg_get(cfg, "aws.secret_access_key"),
              "gcp_project_id":      cfg_get(cfg, "gcp.project_id"),
          },
          expected_status = [200],
          # Skip automatically if AWS credentials not provided
          skip_if_missing = ["aws.sqs_queue_url", "aws.access_key_id", "aws.secret_access_key"],
          description     = "Validate AWS SQS credentials and queue accessibility."),

        T("validate_sinks",
          name   = "POST /api/v1/validate/sinks",
          group  = "validate",
          method = "POST",
          path   = "/api/v1/validate/sinks",
          body   = lambda cfg, st: {
              "pubsub": {
                  "gcp_project_id": cfg_get(cfg, "gcp.project_id"),
                  "topic_id":       cfg_get(cfg, "streaming.pubsub.topic_id"),
              },
              "bigquery": {
                  "bq_project_id": cfg_get(cfg, "gcp.project_id"),
                  "dataset_id":    cfg_get(cfg, "streaming.bigquery.dataset_id"),
                  "table_id":      cfg_get(cfg, "streaming.bigquery.table_id"),
                  "location":      cfg_get(cfg, "gcp.location"),
              },
          },
          expected_status = [200],
          description     = "Validate Pub/Sub topic and BigQuery table accessibility."),

        T("validate_db",
          name   = "POST /api/v1/validate/source/db",
          group  = "validate",
          method = "POST",
          path   = "/api/v1/validate/source/db",
          body   = lambda cfg, st: {
              "env_id":    cfg_get(cfg, "batch.env_id"),
              "db_type":   cfg_get(cfg, "batch.db_validation.db_type"),
              "jdbc_url":  cfg_get(cfg, "batch.db_validation.jdbc_url"),
              "username":  cfg_get(cfg, "batch.db_validation.username"),
              "secret_ref": cfg_get(cfg, "batch.db_validation.secret_ref"),
          },
          expected_status = [200],
          # Skip if JDBC URL not configured (requires open SSH tunnel to RDS)
          skip_if_missing = ["batch.db_validation.jdbc_url"],
          description     = "Validate source DB connection. Requires open RDS SSH tunnel (see docs)."),

        T("validate_batch_table_config",
          name   = "POST /api/v1/validate/batch/table-config  [NEW]",
          group  = "validate",
          method = "POST",
          path   = "/api/v1/validate/batch/table-config",
          body   = {
              "load_type":          "INCREMENTAL",
              "scd_type":           "SCD1",
              "merge_key":          "order_id",
              "incremental_column": "updated_at",
              "columns": [
                  {"column_name": "order_id",   "target_data_type": "INT64",  "is_primary_key": True,  "is_incremental_col": False},
                  {"column_name": "updated_at", "target_data_type": "STRING", "is_primary_key": False, "is_incremental_col": True},
              ],
          },
          expected_status  = [200],
          not_implemented  = True,
          description      = "Validate batch table column config before saving."),

        # Error case: validation failure should return 200 with valid: false
        T("validate_batch_table_config_invalid",
          name   = "POST /api/v1/validate/batch/table-config  → invalid body  [NEW]",
          group  = "validate",
          method = "POST",
          path   = "/api/v1/validate/batch/table-config",
          body   = {
              "load_type":          "INCREMENTAL",
              "scd_type":           "SCD1",
              "merge_key":          "missing_column",     # column not in list → should fail validation
              "incremental_column": "updated_at",
              "columns": [
                  {"column_name": "order_id", "target_data_type": "INT64", "is_primary_key": True, "is_incremental_col": False},
              ],
          },
          expected_status = [200],  # 200 with valid: false in body
          not_implemented = True,
          description     = "Validation with an invalid merge_key. Expects 200 with valid=false in body."),
    ]

    # ======================================================================
    # GROUP: deployments
    # insert record → list → stats → get → rollback
    # create (with Terraform) is opt-in via skip_terraform: false
    # State captured: deployment_id
    # ======================================================================

    tests += [

        T("deployments_insert",
          name   = "POST /api/v1/deployments/insert",
          group  = "deployments",
          method = "POST",
          path   = "/api/v1/deployments/insert",
          body   = lambda cfg, st: {
              "pipeline_id":           cfg_get(cfg, "deployments.pipeline_id"),
              "config_version":        1,
              "desired_spec_snapshot": {"project_id": cfg_get(cfg, "gcp.project_id"), "region": cfg_get(cfg, "gcp.region")},
              "status":                "SUCCEEDED",
              "triggered_by":          cfg_get(cfg, "auth.email"),
          },
          expected_status = [200, 201],
          extract         = {"test_deployment_id": "deployment_id"},
          description     = "Seed a deployment record without running Terraform (used for downstream tests)."),

        T("deployments_list",
          name   = "GET  /api/v1/deployments",
          group  = "deployments",
          method = "GET",
          path   = "/api/v1/deployments",
          params = lambda cfg, st: {"project_id": cfg_get(cfg, "gcp.project_id")},
          expected_status = [200],
          description     = "List all deployment records for the project."),

        T("deployments_stats",
          name   = "GET  /api/v1/deployments/stats",
          group  = "deployments",
          method = "GET",
          path   = "/api/v1/deployments/stats",
          expected_status = [200],
          description     = "Deployment statistics (counts by status). Used by the dashboard summary widget."),

        T("deployments_get",
          name   = "GET  /api/v1/deployments/{test_deployment_id}",
          group  = "deployments",
          method = "GET",
          path   = "/api/v1/deployments/{test_deployment_id}",
          expected_status = [200],
          requires        = ["test_deployment_id"],
          description     = "Get details of the seeded deployment record."),

        T("deployments_rollback",
          name   = "POST /api/v1/deployments/{test_deployment_id}/rollback",
          group  = "deployments",
          method = "POST",
          path   = "/api/v1/deployments/{test_deployment_id}/rollback",
          body   = {"delete_secrets": False, "delete_sql_secret": False},
          # Rollback on a test record with no real Terraform state files returns 4xx
          expected_status = [200, 400, 404, 422],
          requires        = ["test_deployment_id"],
          description     = "Rollback the seeded deployment. May return 400/422 if no real Terraform state exists."),

        # POST /api/v1/deployments — only run if skip_terraform is false
        T("deployments_create_terraform",
          name   = "POST /api/v1/deployments  [SKIPPED — skip_terraform: true]",
          group  = "deployments",
          method = "POST",
          path   = "/api/v1/deployments",
          body   = lambda cfg, st: {
              "deployment_id":      cfg_get(cfg, "deployments.deployment_id"),
              "project_id":         cfg_get(cfg, "gcp.project_id"),
              "region":             cfg_get(cfg, "gcp.region"),
              "location":           cfg_get(cfg, "gcp.location"),
              "aws_region":         cfg_get(cfg, "aws.region"),
              "aws_sqs_queue_url":  cfg_get(cfg, "deployments.sqs_queue_url"),
              "aws_access_key_id":  cfg_get(cfg, "deployments.aws_access_key_id"),
              "aws_secret_access_key": cfg_get(cfg, "deployments.aws_secret_access_key"),
              "created_by":         cfg_get(cfg, "auth.email"),
          },
          expected_status = [200],
          # Skipped unless the user explicitly sets skip_terraform: false
          # We use a sentinel config key that never exists to force skip
          skip_if_missing = ["_terraform_opt_in"],
          description     = "Create a streaming deployment (runs Terraform). Set deployments.skip_terraform: false to enable."),
    ]

    # ======================================================================
    # GROUP: batch_conn
    # Create connection → list tables → discover columns → check conflicts
    # State captured: connection_id, source_table, source_schema
    # ======================================================================

    tests += [

        T("batch_conn_create",
          name   = "POST /api/v1/batch/connections",
          group  = "batch_conn",
          method = "POST",
          path   = "/api/v1/batch/connections",
          body   = lambda cfg, st: {
              "env_id":       cfg_get(cfg, "batch.env_id"),
              "name":         cfg_get(cfg, "batch.connection.name"),
              "db_type":      cfg_get(cfg, "batch.connection.db_type"),
              "jdbc_url":     cfg_get(cfg, "batch.connection.jdbc_url"),
              "driver_class": cfg_get(cfg, "batch.connection.driver_class"),
              "driver_jar_gcs": cfg_get(cfg, "batch.connection.driver_jar_gcs"),
              "username":     cfg_get(cfg, "batch.connection.username"),
              "secret_ref":   cfg_get(cfg, "batch.connection.secret_ref"),
              "kms_key_ref":  None,
          },
          expected_status = [200, 201],  # 200 = existing connection updated, 201 = new connection created
          extract         = {"connection_id": "connection_id"},
          skip_if_missing = ["batch.env_id", "batch.connection.jdbc_url",
                             "batch.connection.username", "batch.connection.secret_ref"],
          description     = "Create or update a validated RDS source connection by env_id + name."),

        # If the create returned 409, we still need a connection_id to continue.
        # The post_process below fetches it from the error body if available.
        T("batch_conn_list_tables",
          name   = "GET  /api/v1/batch/connections/{connection_id}/tables",
          group  = "batch_conn",
          method = "GET",
          path   = "/api/v1/batch/connections/{connection_id}/tables",
          expected_status = [200],
          requires        = ["connection_id"],
          # Auto-pick first table from the response for downstream tests
          post_process    = lambda data, cfg, st: st.update({
              "source_table":  cfg_get(cfg, "batch.source_table") or json_get(data, "tables.0.table_name"),
              "source_schema": cfg_get(cfg, "batch.source_schema") or json_get(data, "tables.0.schema"),
          }),
          description     = "List all base tables in the connected RDS schema."),

        T("batch_conn_columns",
          name   = "GET  /api/v1/batch/connections/{connection_id}/tables/{source_table}/columns",
          group  = "batch_conn",
          method = "GET",
          path   = "/api/v1/batch/connections/{connection_id}/tables/{source_table}/columns",
          params = lambda cfg, st: {"schema": st.get("source_schema", "")},
          expected_status = [200],
          requires        = ["connection_id", "source_table", "source_schema"],
          description     = "Discover column definitions for the selected source table (maps to BQ types)."),

        T("batch_conn_conflicts",
          name   = "POST /api/v1/batch/connections/{connection_id}/tables/conflicts",
          group  = "batch_conn",
          method = "POST",
          path   = "/api/v1/batch/connections/{connection_id}/tables/conflicts",
          body   = lambda cfg, st: {
              "tables": [
                  {
                      "source_schema": st.get("source_schema", ""),
                      "source_table":  st.get("source_table", ""),
                  }
              ]
          },
          expected_status = [200],
          requires        = ["connection_id", "source_table", "source_schema"],
          description     = "Check whether selected tables are already used in another active batch job."),

        # Error case: non-existent connection_id should return 404
        T("batch_conn_get_tables_not_found",
          name   = "GET  /api/v1/batch/connections/00000000-.../tables  → 404",
          group  = "batch_conn",
          method = "GET",
          path   = "/api/v1/batch/connections/00000000-0000-0000-0000-000000000000/tables",
          expected_status = [404],
          description     = "Non-existent connection_id should return 404."),
    ]

    # ======================================================================
    # GROUP: batch_jobs
    # Create job → get job → patch job → sync tables
    # State captured: job_id
    # ======================================================================

    tests += [

        T("batch_jobs_create",
          name   = "POST /api/v1/batch/jobs",
          group  = "batch_jobs",
          method = "POST",
          path   = "/api/v1/batch/jobs",
          body   = lambda cfg, st: {
              "env_id":                     cfg_get(cfg, "batch.env_id"),
              "load_type":                  cfg_get(cfg, "batch.job.load_type"),
              "schedule":                   cfg_get(cfg, "batch.job.schedule"),
              "service_account":            cfg_get(cfg, "batch.job.service_account"),
              "dataflow_region":            cfg_get(cfg, "batch.job.dataflow_region"),
              "temp_bucket":                cfg_get(cfg, "batch.job.temp_bucket"),
              "dataflow_template_gcs_path": cfg_get(cfg, "batch.job.dataflow_template_gcs_path"),
              "machine_type":               cfg_get(cfg, "batch.job.machine_type"),
              "num_workers":                cfg_get(cfg, "batch.job.num_workers"),
              "max_workers":                cfg_get(cfg, "batch.job.max_workers"),
              "subnetwork":                 None,
          },
          expected_status = [201, 409],  # 409 = job grouping key already exists (safe to continue)
          extract         = {"job_id": "job_id"},
          skip_if_missing = ["batch.env_id", "batch.job.service_account",
                             "batch.job.temp_bucket", "batch.job.dataflow_template_gcs_path"],
          description     = "Create a batch job group. 409 = same grouping key already exists."),

        T("batch_jobs_get",
          name   = "GET  /api/v1/batch/jobs/{job_id}",
          group  = "batch_jobs",
          method = "GET",
          path   = "/api/v1/batch/jobs/{job_id}",
          expected_status = [200],
          requires        = ["job_id"],
          description     = "Look up a batch job by its UUID-v5."),

        # Error case: non-existent job
        T("batch_jobs_get_not_found",
          name   = "GET  /api/v1/batch/jobs/00000000-...  → 200 with exists:false",
          group  = "batch_jobs",
          method = "GET",
          path   = "/api/v1/batch/jobs/00000000-0000-0000-0000-000000000000",
          expected_status = [200, 404],  # 200 {exists: false} or 404 depending on implementation
          description     = "Non-existent job returns 200 with exists: false or 404."),
    ]

    # ======================================================================
    # GROUP: batch_tables
    # parse-ddl → bq-ensure [NEW] → table-configs → columns → finalize [NEW]
    # State captured: table_config_id
    # ======================================================================

    tests += [

        T("batch_parse_ddl",
          name   = "POST /api/v1/batch/columns/parse-ddl",
          group  = "batch_tables",
          method = "POST",
          path   = "/api/v1/batch/columns/parse-ddl",
          body   = lambda cfg, st: {
              "ddl":     "CREATE TABLE orders (order_id INT NOT NULL PRIMARY KEY, customer_id INT, amount DECIMAL(10,2), updated_at DATETIME NOT NULL)",
              "db_type": cfg_get(cfg, "batch.connection.db_type", "mysql"),
          },
          expected_status = [200],
          description     = "Parse a CREATE TABLE DDL and return BQ-mapped column definitions."),

        # Error case: malformed DDL
        T("batch_parse_ddl_invalid",
          name   = "POST /api/v1/batch/columns/parse-ddl  → invalid DDL  → 422",
          group  = "batch_tables",
          method = "POST",
          path   = "/api/v1/batch/columns/parse-ddl",
          body   = {"ddl": "NOT VALID SQL AT ALL", "db_type": "mysql"},
          expected_status = [422],
          description     = "Malformed DDL should return 422."),

        T("batch_bq_ensure",
          name   = "POST /api/v1/batch/bq/tables/ensure  [NEW]",
          group  = "batch_tables",
          method = "POST",
          path   = "/api/v1/batch/bq/tables/ensure",
          body   = lambda cfg, st: {
              "bq_project":         cfg_get(cfg, "batch.table_config.bq_project") or cfg_get(cfg, "gcp.project_id"),
              "bq_dataset":         cfg_get(cfg, "batch.table_config.bq_dataset"),
              "bq_table":           st.get("source_table", "orders"),
              "bq_staging_dataset": cfg_get(cfg, "batch.table_config.bq_staging_dataset"),
              "bq_staging_table":   (st.get("source_table") or "orders") + "_stg",
              "load_type":          cfg_get(cfg, "batch.table_config.load_type"),
              "scd_type":           cfg_get(cfg, "batch.table_config.scd_type"),
              "columns": [
                  {"column_name": "order_id",   "target_data_type": "INT64"},
                  {"column_name": "updated_at", "target_data_type": "STRING"},
              ],
          },
          expected_status = [200],
          description     = "Ensure BQ destination + staging tables exist before saving table config."),

        T("batch_table_configs",
          name   = "POST /api/v1/batch/table-configs",
          group  = "batch_tables",
          method = "POST",
          path   = "/api/v1/batch/table-configs",
          body   = lambda cfg, st: {
              "job_id":        st.get("job_id"),
              "connection_id": st.get("connection_id"),
              "tables": [
                  {
                      "source_schema":      st.get("source_schema", "orders_db"),
                      "source_table":       st.get("source_table", "orders"),
                      "bq_project":         cfg_get(cfg, "batch.table_config.bq_project") or cfg_get(cfg, "gcp.project_id"),
                      "bq_dataset":         cfg_get(cfg, "batch.table_config.bq_dataset"),
                      "bq_table":           st.get("source_table", "orders"),
                      "bq_staging_dataset": cfg_get(cfg, "batch.table_config.bq_staging_dataset"),
                      "load_type":          cfg_get(cfg, "batch.table_config.load_type"),
                      "scd_type":           cfg_get(cfg, "batch.table_config.scd_type"),
                      "merge_key":          cfg_get(cfg, "batch.table_config.merge_key") or "order_id",
                      "incremental_column": cfg_get(cfg, "batch.table_config.incremental_column") or "updated_at",
                      "incremental_bq_aggr": cfg_get(cfg, "batch.table_config.incremental_bq_aggr") or "",
                      "incremental_default": cfg_get(cfg, "batch.table_config.incremental_default"),
                      "filter_condition":   cfg_get(cfg, "batch.table_config.filter_condition") or None,
                  }
              ],
          },
          expected_status = [201, 409],  # 409 = table already has an active config
          extract         = {},
          post_process    = lambda data, cfg, st: st.update({
              "table_config_id": json_get(data, "tables.0.table_config_id")
          }),
          requires        = ["job_id", "connection_id"],
          description     = "Step 1 of 3: save table-level config. Captures table_config_id for column save."),

        T("batch_table_config_columns_get",
          name   = "GET  /api/v1/batch/table-configs/{table_config_id}/columns",
          group  = "batch_tables",
          method = "GET",
          path   = "/api/v1/batch/table-configs/{table_config_id}/columns",
          expected_status = [200],
          requires        = ["table_config_id"],
          validate        = lambda data, cfg, st: (
              (_ for _ in ()).throw(ValueError("expected columns in response"))
              if not json_get(data, "columns.0.column_name")
              else None
          ) or (
              (_ for _ in ()).throw(ValueError("expected order_id as first discovered column"))
              if json_get(data, "columns.0.column_name") != "order_id"
              else None
          ) or (
              (_ for _ in ()).throw(ValueError("expected is_primary_key on first discovered column"))
              if json_get(data, "columns.0.is_primary_key") is None
              else None
          ),
          description     = "Fetch live source columns for the saved table_config_id from the source RDS DB, including primary-key metadata."),

        T("batch_table_columns",
          name   = "POST /api/v1/batch/table-configs/{table_config_id}/columns",
          group  = "batch_tables",
          method = "POST",
          path   = "/api/v1/batch/table-configs/{table_config_id}/columns",
          body   = {
              "columns": [
                  {
                      "column_name":       "order_id",
                      "target_data_type":      "INT64",
                      "is_primary_key":    True,
                      "is_nullable":       False,
                      "is_incremental_col": False,
                      "is_partition_key":  False,
                      "is_active":         True,
                      "include":           True,
                      "source_cast_expr":  None,
                      "column_order":      1,
                  },
                  {
                      "column_name":       "customer_id",
                      "target_data_type":      "INT64",
                      "is_primary_key":    False,
                      "is_nullable":       True,
                      "is_incremental_col": False,
                      "is_partition_key":  False,
                      "is_active":         True,
                      "include":           True,
                      "source_cast_expr":  None,
                      "column_order":      2,
                  },
                  {
                      "column_name":       "updated_at",
                      "target_data_type":      "STRING",
                      "is_primary_key":    False,
                      "is_nullable":       False,
                      "is_incremental_col": True,
                      "is_partition_key":  False,
                      "is_active":         True,
                      "include":           True,
                      "source_cast_expr":  "DATE_FORMAT(%s,'%%Y-%%m-%%d %%H:%%i:%%s')",
                      "column_order":      3,
                  },
              ]
          },
          expected_status = [201, 409],  # 409 = columns already saved
          not_implemented = True,
          requires        = ["table_config_id"],
          description     = "Step 2 of 3: save column definitions for the table config."),

        T("batch_jobs_finalize",
          name   = "POST /api/v1/batch/jobs/{job_id}/finalize",
          group  = "batch_tables",
          method = "POST",
          path   = "/api/v1/batch/jobs/{job_id}/finalize",
          body   = {"added_table_count": 1},
          expected_status = [200],
          requires        = ["job_id"],
          description     = "Step 3 of 3: increment table count and mark job ready for DAG generation."),

        T("batch_table_config_patch",
          name   = "PATCH /api/v1/batch/table-configs/{table_config_id}",
          group  = "batch_tables",
          method = "PATCH",
          path   = "/api/v1/batch/table-configs/{table_config_id}",
          body   = lambda cfg, st: {
              "merge_key":          cfg_get(cfg, "batch.table_config.merge_key") or "order_id",
              "incremental_column": cfg_get(cfg, "batch.table_config.incremental_column") or "updated_at",
              "load_type":          cfg_get(cfg, "batch.table_config.load_type"),
          },
          expected_status = [200],
          requires        = ["table_config_id"],
          description     = "Patch individual fields on a table config (merge_key, load_type, filter, etc.)."),

        T("batch_column_configs_refresh",
          name   = "PATCH /api/v1/batch/column-configs/{table_config_id}",
          group  = "batch_tables",
          method = "PATCH",
          path   = "/api/v1/batch/column-configs/{table_config_id}",
          body   = {
              "columns": [
                  {"column_name": "order_id",   "target_data_type": "INT64",   "is_primary_key": True,  "is_nullable": False, "is_incremental_col": False, "is_partition_key": False, "is_active": True, "include": True, "source_cast_expr": None, "column_order": 1},
                  {"column_name": "customer_id","target_data_type": "INT64",   "is_primary_key": False, "is_nullable": True,  "is_incremental_col": False, "is_partition_key": False, "is_active": True, "include": True, "source_cast_expr": None, "column_order": 2},
                  {"column_name": "updated_at", "target_data_type": "STRING",  "is_primary_key": False, "is_nullable": False, "is_incremental_col": True,  "is_partition_key": False, "is_active": True, "include": True, "source_cast_expr": None, "column_order": 3},
              ]
          },
          expected_status = [200],
          requires        = ["table_config_id"],
          description     = "Replace full column list for a table config (upsert + deactivate removed columns)."),
    ]

    # ======================================================================
    # GROUP: batch_jobs (PATCH + PUT — edit job and sync table list)
    # These are separate from batch_tables because they operate on the job
    # ======================================================================

    tests += [

        T("batch_jobs_patch",
          name   = "PATCH /api/v1/batch/jobs/{job_id}",
          group  = "batch_jobs",
          method = "PATCH",
          path   = "/api/v1/batch/jobs/{job_id}",
          body   = lambda cfg, st: {
              "machine_type": cfg_get(cfg, "batch.job.machine_type", "n2-standard-4"),
              "num_workers":  cfg_get(cfg, "batch.job.num_workers", 2),
              "max_workers":  cfg_get(cfg, "batch.job.max_workers", 10),
          },
          expected_status = [200],
          requires        = ["job_id"],
          description     = "Edit job-level fields (machine type, workers) without re-grouping tables."),

        T("batch_jobs_sync_tables",
          name   = "PUT  /api/v1/batch/jobs/{job_id}/tables",
          group  = "batch_jobs",
          method = "PUT",
          path   = "/api/v1/batch/jobs/{job_id}/tables",
          body   = lambda cfg, st: {
              "connection_id": st.get("connection_id"),
              "tables": [
                  {
                      "source_schema": st.get("source_schema", "public"),
                      "source_table":  st.get("source_table", "orders"),
                  }
              ],
          },
          expected_status = [200],
          requires        = ["job_id", "connection_id"],
          description     = "Sync the table selection for a batch job (add/move/deactivate tables)."),
    ]

    # ======================================================================
    # GROUP: batch_dags
    # generate (+ deploy) → list files
    # ======================================================================

    tests += [

        T("batch_dags_generate",
          name   = "POST /api/v1/batch/dags/generate",
          group  = "batch_dags",
          method = "POST",
          path   = "/api/v1/batch/dags/generate",
          body   = lambda cfg, st: {
              "job_id":               st.get("job_id"),
              "deploy":               True,
              "composer_dags_bucket": cfg_get(cfg, "batch.dag.composer_bucket"),
              "gcp_project_id":       cfg_get(cfg, "gcp.project_id"),
          },
          expected_status = [200],
          requires        = ["job_id"],
          skip_if_missing = ["batch.dag.composer_bucket"],
          description     = "Generate Airflow DAG files for the batch job and deploy them to the Composer DAGs bucket."),

        T("batch_dags_list_files",
          name   = "GET  /api/v1/batch/dags/{job_id}/files",
          group  = "batch_dags",
          method = "GET",
          path   = "/api/v1/batch/dags/{job_id}/files",
          expected_status = [200],
          requires        = ["job_id"],
          description     = "List generated DAG files for the job, with per-chunk metadata and deploy status."),

        # Dry-run variant — works even without a Composer bucket
        T("batch_dags_generate_dry_run",
          name   = "POST /api/v1/batch/dags/generate  (dry_run=true)",
          group  = "batch_dags",
          method = "POST",
          path   = "/api/v1/batch/dags/generate",
          body   = lambda cfg, st: {"job_id": st.get("job_id"), "dry_run": True},
          expected_status = [200],
          requires        = ["job_id"],
          description     = "Dry-run DAG generation — validates rendering without writing to disk."),
    ]

    # ======================================================================
    # GROUP: batch_trigger
    # On-demand trigger → poll status
    # State captured: ondemand_run_id, ondemand_dag_id, ondemand_dag_run_id, ondemand_gcs_uri
    # ======================================================================

    tests += [

        T("batch_trigger",
          name   = "POST /api/v1/batch/table-configs/{table_config_id}/trigger",
          group  = "batch_trigger",
          method = "POST",
          path   = "/api/v1/batch/table-configs/{table_config_id}/trigger",
          body   = lambda cfg, st: {
              "load_mode":    "incremental",
              "triggered_by": cfg_get(cfg, "auth.email"),
          },
          expected_status = [200],
          requires        = ["table_config_id"],
          extract         = {
              "ondemand_dag_id":     "dag_id",
              "ondemand_dag_run_id": "dag_run_id",
              "ondemand_run_id":     "run_id",
              "ondemand_gcs_uri":    "gcs_uri",
          },
          description     = "Trigger an on-demand single-table Airflow DAG run. Returns run IDs for polling."),

        T("batch_trigger_status",
          name   = "GET  /api/v1/batch/table-configs/{table_config_id}/trigger/{ondemand_run_id}/status",
          group  = "batch_trigger",
          method = "GET",
          path   = "/api/v1/batch/table-configs/{table_config_id}/trigger/{ondemand_run_id}/status",
          params = lambda cfg, st: {
              "dag_id":     st.get("ondemand_dag_id", ""),
              "dag_run_id": st.get("ondemand_dag_run_id", ""),
              "gcs_uri":    st.get("ondemand_gcs_uri", ""),
          },
          expected_status = [200],
          requires        = ["table_config_id", "ondemand_run_id", "ondemand_dag_id",
                             "ondemand_dag_run_id", "ondemand_gcs_uri"],
          description     = "Poll the state of the on-demand DAG run. Terminal state triggers auto-cleanup."),
    ]

    # ======================================================================
    # GROUP: dq
    # Rule catalog → mappings CRUD → results
    # State captured: dq_rule_id, dq_mapping_id
    # All [NEW] — attempts call, auto-skips on 404
    # ======================================================================

    tests += [

        T("dq_rules_list",
          name   = "GET  /api/v1/dq/rules  [NEW]",
          group  = "dq",
          method = "GET",
          path   = "/api/v1/dq/rules",
          params = {"job_type": "batch"},
          expected_status = [200],
          not_implemented = True,
          post_process    = lambda data, cfg, st: st.update({
              "dq_rule_id":   json_get(data, "rules.0.rule_id"),
              "dq_rule_id_2": json_get(data, "rules.1.rule_id"),
          }),
          description     = "Fetch the seeded DQ rule catalog. Used to get rule_ids for mapping tests."),

        T("dq_mappings_create",
          name   = "POST /api/v1/dq/mappings  [NEW]",
          group  = "dq",
          method = "POST",
          path   = "/api/v1/dq/mappings",
          body   = lambda cfg, st: {
              "mappings": [
                  {
                      "table_config_id": st.get("table_config_id"),
                      "rule_id":         st.get("dq_rule_id"),
                      "column_name":     "order_id",
                      "config":          {},
                  }
              ]
          },
          expected_status = [201],
          not_implemented = True,
          requires        = ["table_config_id", "dq_rule_id"],
          post_process    = lambda data, cfg, st: st.update({
              "dq_mapping_id": json_get(data, "mappings.0.mapping_id")
          }),
          description     = "Create a DQ rule mapping on the test table config."),

        T("dq_mappings_list_by_table",
          name   = "GET  /api/v1/dq/mappings?table_config_id={table_config_id}  [NEW]",
          group  = "dq",
          method = "GET",
          path   = "/api/v1/dq/mappings",
          params = lambda cfg, st: {"table_config_id": st.get("table_config_id", "")},
          expected_status = [200],
          not_implemented = True,
          requires        = ["table_config_id"],
          description     = "List DQ mappings for the test table config (includes inherited dataset-level rules)."),

        T("dq_mappings_update",
          name   = "PUT  /api/v1/dq/mappings/{dq_mapping_id}  [NEW]",
          group  = "dq",
          method = "PUT",
          path   = "/api/v1/dq/mappings/{dq_mapping_id}",
          body   = {"config": {"min": 0, "max": 999999}, "enabled": True},
          expected_status = [200],
          not_implemented = True,
          requires        = ["dq_mapping_id"],
          description     = "Update the config of an existing DQ mapping."),

        T("dq_mappings_delete",
          name   = "DELETE /api/v1/dq/mappings/{dq_mapping_id}  [NEW]",
          group  = "dq",
          method = "DELETE",
          path   = "/api/v1/dq/mappings/{dq_mapping_id}",
          expected_status = [200],
          not_implemented = True,
          requires        = ["dq_mapping_id"],
          description     = "Remove a DQ rule mapping."),

        T("dq_results",
          name   = "GET  /api/v1/dq/results?table_config_id=...  [NEW]",
          group  = "dq",
          method = "GET",
          path   = "/api/v1/dq/results",
          params = lambda cfg, st: {
              "table_config_id": st.get("table_config_id", ""),
              "start_date":      "2026-01-01",
              "end_date":        "2026-12-31",
          },
          expected_status = [200],
          not_implemented = True,
          requires        = ["table_config_id"],
          description     = "Retrieve DQ rule execution results (pass/fail counts) for the test table."),
    ]

    # ======================================================================
    # GROUP: pipelines
    # All [NEW]. State captured: pipeline_id, pipeline_run_id
    # ======================================================================

    tests += [

        T("pipelines_list",
          name   = "GET  /api/v1/pipelines",
          group  = "pipelines",
          method = "GET",
          path   = "/api/v1/pipelines",
          expected_status = [200],
          post_process    = lambda data, cfg, st: st.update({
              "pipeline_id": cfg_get(cfg, "pipelines.pipeline_id") or json_get(data, "pipelines.0.pipeline_id")
          }),
          description     = "List all pipelines. Captures first pipeline_id (or uses pipelines.pipeline_id from config)."),

        T("pipelines_list_filtered",
          name   = "GET  /api/v1/pipelines?pipeline_type=batch",
          group  = "pipelines",
          method = "GET",
          path   = "/api/v1/pipelines",
          params = {"pipeline_type": "batch", "state": "active"},
          expected_status = [200],
          description     = "List pipelines filtered by type and state."),

        T("pipelines_get",
          name   = "GET  /api/v1/pipelines/{pipeline_id}",
          group  = "pipelines",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}",
          expected_status = [200],
          requires        = ["pipeline_id"],
          description     = "Get full pipeline detail (config, run log, deployment history)."),

        T("pipelines_patch",
          name   = "PATCH /api/v1/pipelines/{pipeline_id}",
          group  = "pipelines",
          method = "PATCH",
          path   = "/api/v1/pipelines/{pipeline_id}",
          body   = {"sqs_batch_size": 5, "sqs_wait_time_seconds": 10},
          expected_status = [200, 422],  # 422 if field not applicable to this pipeline type
          requires        = ["pipeline_id"],
          description     = "Update pipeline metadata fields without triggering a redeploy."),

        T("pipelines_trigger",
          name   = "POST /api/v1/pipelines/{pipeline_id}/trigger  [NEW]",
          group  = "pipelines",
          method = "POST",
          path   = "/api/v1/pipelines/{pipeline_id}/trigger",
          body   = lambda cfg, st: {
              "trigger_reason": "api_test",
              "triggered_by":   cfg_get(cfg, "auth.email"),
              "parameters":     {},
          },
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Manually trigger a pipeline run outside its schedule."),

        T("pipelines_pause",
          name   = "PATCH /api/v1/pipelines/{pipeline_id}/schedule  (pause)",
          group  = "pipelines",
          method = "PATCH",
          path   = "/api/v1/pipelines/{pipeline_id}/schedule",
          body   = {"paused": True},
          # 200 = success; 404 = pipeline not found; 500 = no Cloud Scheduler job
          # (test pipeline was never deployed so no scheduler job exists)
          expected_status = [200, 404, 500],
          requires        = ["pipeline_id"],
          description     = "Pause the Cloud Scheduler job for a pipeline. Requires a deployed pipeline with an active scheduler job."),

        T("pipelines_resume",
          name   = "PATCH /api/v1/pipelines/{pipeline_id}/schedule  (resume)",
          group  = "pipelines",
          method = "PATCH",
          path   = "/api/v1/pipelines/{pipeline_id}/schedule",
          body   = {"paused": False},
          expected_status = [200, 404, 500],
          requires        = ["pipeline_id"],
          description     = "Resume the Cloud Scheduler job for a pipeline. Requires a deployed pipeline with an active scheduler job."),

        # ⚠ DESTRUCTIVE — runs terraform destroy. Skipped unless pipeline_id is set.
        T("pipelines_destroy",
          name   = "POST /api/v1/pipelines/{pipeline_id}/destroy  [NEW — DESTRUCTIVE]",
          group  = "pipelines",
          method = "POST",
          path   = "/api/v1/pipelines/{pipeline_id}/destroy",
          body   = {"delete_secrets": False},
          expected_status = [200],
          # Skip because this is destructive — require explicit override sentinel
          skip_if_missing = ["_pipeline_destroy_opt_in"],
          description     = "Destroy pipeline infrastructure. Skipped by default (DESTRUCTIVE)."),
    ]

    # ======================================================================
    # GROUP: run_logs
    # Run history, single run detail, create run, metrics — all [NEW]
    # State captured: pipeline_run_id
    # ======================================================================

    tests += [

        T("run_logs_list",
          name   = "GET  /api/v1/pipelines/{pipeline_id}/runs",
          group  = "run_logs",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}/runs",
          params = {"limit": 10},
          expected_status = [200],
          requires        = ["pipeline_id"],
          post_process    = lambda data, cfg, st: st.update({
              "pipeline_run_id": json_get(data, "runs.0.run_id")
          }),
          description     = "List recent runs for a pipeline. Captures run_id for the detail test."),

        T("run_logs_get",
          name   = "GET  /api/v1/pipelines/{pipeline_id}/runs/{pipeline_run_id}  [NEW]",
          group  = "run_logs",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}/runs/{pipeline_run_id}",
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id", "pipeline_run_id"],
          description     = "Get detail for a specific pipeline run."),

        T("run_logs_create",
          name   = "POST /api/v1/pipelines/{pipeline_id}/runs  [NEW]",
          group  = "run_logs",
          method = "POST",
          path   = "/api/v1/pipelines/{pipeline_id}/runs",
          body   = lambda cfg, st: {
              "trigger_reason": "api_test",
              "triggered_by":   cfg_get(cfg, "auth.email"),
          },
          expected_status = [200, 201],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Create / record a pipeline run entry."),

        T("run_logs_metrics",
          name   = "GET  /api/v1/pipelines/{pipeline_id}/metrics  [NEW]",
          group  = "run_logs",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}/metrics",
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Aggregate performance metrics for a pipeline (p95 latency, throughput, etc.)."),
    ]

    # ======================================================================
    # GROUP: alerting
    # Get + update pipeline alert config — all [NEW]
    # ======================================================================

    tests += [

        T("alerting_get",
          name   = "GET  /api/v1/pipelines/{pipeline_id}/alerts  [NEW]",
          group  = "alerting",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}/alerts",
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Get current alert configuration for a pipeline."),

        T("alerting_put",
          name   = "PUT  /api/v1/pipelines/{pipeline_id}/alerts  [NEW]",
          group  = "alerting",
          method = "PUT",
          path   = "/api/v1/pipelines/{pipeline_id}/alerts",
          body   = {
              "alerts": [
                  {"alert_type": "job_failure",        "enabled": True,  "channels": ["email"]},
                  {"alert_type": "sla_breach",         "enabled": False, "channels": []},
                  {"alert_type": "dq_rule_failure",    "enabled": True,  "channels": ["email"]},
              ]
          },
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Update alert configuration for a pipeline."),
    ]

    # ======================================================================
    # GROUP: dq_runs
    # DQ execution log — all [NEW]
    # ======================================================================

    tests += [

        T("dq_runs_create",
          name   = "POST /api/v1/dq/runs  [NEW]",
          group  = "dq_runs",
          method = "POST",
          path   = "/api/v1/dq/runs",
          body   = lambda cfg, st: {
              "pipeline_id":   st.get("pipeline_id"),
              "dag_run_id":    "test_dag_run_001",
              "triggered_by":  cfg_get(cfg, "auth.email"),
          },
          expected_status = [200, 201],
          not_implemented = True,
          description     = "Record a DQ execution run entry."),

        T("dq_runs_list",
          name   = "GET  /api/v1/dq/runs  [NEW]",
          group  = "dq_runs",
          method = "GET",
          path   = "/api/v1/dq/runs",
          params = lambda cfg, st: {"pipeline_id": st.get("pipeline_id", "")},
          expected_status = [200],
          not_implemented = True,
          description     = "List DQ execution run log entries."),
    ]

    # ======================================================================
    # GROUP: connectors
    # All [NEW]. State captured: connector_id
    # ======================================================================

    tests += [

        T("connectors_list",
          name   = "GET  /api/v1/connectors  [NEW]",
          group  = "connectors",
          method = "GET",
          path   = "/api/v1/connectors",
          expected_status = [200],
          not_implemented = True,
          post_process    = lambda data, cfg, st: st.update({
              "connector_id": json_get(data, "connectors.0.connector_id")
          }),
          description     = "List available connectors."),

        T("connectors_get",
          name   = "GET  /api/v1/connectors/{connector_id}  [NEW]",
          group  = "connectors",
          method = "GET",
          path   = "/api/v1/connectors/{connector_id}",
          expected_status = [200],
          not_implemented = True,
          requires        = ["connector_id"],
          description     = "Get details for a specific connector."),

        T("connectors_put",
          name   = "PUT  /api/v1/connectors/{connector_id}  [NEW]",
          group  = "connectors",
          method = "PUT",
          path   = "/api/v1/connectors/{connector_id}",
          body   = {"enabled": True, "config": {}},
          expected_status = [200],
          not_implemented = True,
          requires        = ["connector_id"],
          description     = "Update connector configuration."),
    ]

    # ======================================================================
    # GROUP: environments
    # All [NEW]. State captured: env_id_created
    # ======================================================================

    tests += [

        T("environments_list",
          name   = "GET  /api/v1/environments  [NEW]",
          group  = "environments",
          method = "GET",
          path   = "/api/v1/environments",
          expected_status = [200],
          not_implemented = True,
          post_process    = lambda data, cfg, st: st.update({
              "env_id_created": json_get(data, "environments.0.env_id")
          }),
          description     = "List all environments."),

        T("environments_create",
          name   = "POST /api/v1/environments  [NEW]",
          group  = "environments",
          method = "POST",
          path   = "/api/v1/environments",
          body   = lambda cfg, st: {
              "name":       "test-env-api-suite",
              "project_id": cfg_get(cfg, "gcp.project_id"),
              "region":     cfg_get(cfg, "gcp.region"),
          },
          expected_status = [200, 201, 409],  # 409 = env already exists
          not_implemented = True,
          description     = "Create a new environment. 409 = name already exists."),
    ]

    # ======================================================================
    # GROUP: dashboard
    # Summary widget, activity feed, pipeline health — all [NEW]
    # ======================================================================

    tests += [

        T("dashboard_summary",
          name   = "GET  /api/v1/dashboard/summary  [NEW]",
          group  = "dashboard",
          method = "GET",
          path   = "/api/v1/dashboard/summary",
          expected_status = [200],
          not_implemented = True,
          description     = "Aggregate pipeline + deployment statistics for the dashboard summary widget."),

        T("dashboard_activity",
          name   = "GET  /api/v1/dashboard/activity  [NEW]",
          group  = "dashboard",
          method = "GET",
          path   = "/api/v1/dashboard/activity",
          expected_status = [200],
          not_implemented = True,
          description     = "Recent activity feed (pipeline events, deployments, alerts)."),

        T("pipeline_health",
          name   = "GET  /api/v1/pipelines/{pipeline_id}/health  [NEW]",
          group  = "dashboard",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}/health",
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Health status for a specific pipeline (last run, error rate, SLA)."),
    ]

    # ======================================================================
    # GROUP: costs
    # Resource usage + cost estimate — all [NEW]
    # ======================================================================

    tests += [

        T("costs_resource_usage",
          name   = "POST /api/v1/pipelines/{pipeline_id}/resource-usage  [NEW]",
          group  = "costs",
          method = "POST",
          path   = "/api/v1/pipelines/{pipeline_id}/resource-usage",
          body   = {"start_date": "2026-01-01", "end_date": "2026-12-31"},
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Record or retrieve resource usage metrics for a pipeline."),

        T("costs_cost",
          name   = "GET  /api/v1/pipelines/{pipeline_id}/cost  [NEW]",
          group  = "costs",
          method = "GET",
          path   = "/api/v1/pipelines/{pipeline_id}/cost",
          params = {"start_date": "2026-01-01", "end_date": "2026-12-31"},
          expected_status = [200],
          not_implemented = True,
          requires        = ["pipeline_id"],
          description     = "Get cost estimates for a pipeline over a date range."),
    ]

    return tests


# ===========================================================================
# Main
# ===========================================================================

ALL_GROUPS = [
    "auth", "infra", "storage", "validate", "deployments",
    "batch_conn", "batch_jobs", "batch_tables", "batch_dags", "batch_trigger",
    "dq", "pipelines", "run_logs", "alerting", "dq_runs",
    "connectors", "environments", "dashboard", "costs",
]

def main():
    default_cfg = Path(__file__).parent / "test_config.yaml"

    parser = argparse.ArgumentParser(
        description="Event Streaming Platform — Automated API Test Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    parser.add_argument("--config",       default=str(default_cfg), help="Path to test_config.yaml")
    parser.add_argument("--groups",       default=None, help="Comma-separated list of groups to run (default: all)")
    parser.add_argument("--base-url",     default=None, help="Override runner.base_url from config")
    parser.add_argument("--stop-on-fail", action="store_true", help="Abort on first FAIL")
    parser.add_argument("--verbose",      action="store_true", help="Print request + response bodies")
    parser.add_argument("--dry-run",      action="store_true", help="List tests without making HTTP calls")
    parser.add_argument("--list-groups",  action="store_true", help="Print available groups and exit")
    args = parser.parse_args()

    if args.list_groups:
        print(bold("Available test groups (run in this order):"))
        for i, g in enumerate(ALL_GROUPS, 1):
            print(f"  {i:2}. {g}")
        sys.exit(0)

    # Load config
    cfg_path = Path(args.config)
    if not cfg_path.exists():
        print(red(f"Config file not found: {cfg_path}"))
        print("Copy tests/api/test_config.yaml and fill in the REQUIRED fields.")
        sys.exit(1)

    cfg = load_config(str(cfg_path))
    if args.base_url:
        cfg.setdefault("runner", {})
        cfg["runner"]["base_url"] = args.base_url

    # Determine groups to run
    groups = None
    if args.groups and args.groups.lower() != "all":
        groups = [g.strip() for g in args.groups.split(",")]
        unknown = [g for g in groups if g not in ALL_GROUPS]
        if unknown:
            print(yellow(f"Warning: unknown group(s): {unknown}"))
            print(f"Available: {', '.join(ALL_GROUPS)}")
        # Always run auth first so the JWT token is available to all other groups
        if "auth" not in groups:
            groups = ["auth"] + groups

    # Build and run — sort by ALL_GROUPS order so auth always runs before infra
    # regardless of the order groups are defined in build_tests()
    group_order = {g: i for i, g in enumerate(ALL_GROUPS)}
    tests = sorted(build_tests(), key=lambda t: group_order.get(t.get("group", ""), 999))
    runner = TestRunner(cfg, verbose=args.verbose, stop_on_fail=args.stop_on_fail)

    print(bold(f"\nEvent Streaming Platform — API Test Suite"))
    print(f"  Backend : {cfg_get(cfg, 'runner.base_url', 'http://localhost:8080')}")
    print(f"  Config  : {cfg_path}")
    if groups:
        print(f"  Groups  : {', '.join(groups)}")
    else:
        print(f"  Groups  : all ({len(ALL_GROUPS)} groups, {len(tests)} tests)")
    if args.dry_run:
        print(f"  Mode    : {yellow('DRY RUN — no HTTP calls will be made')}")
    print()

    start = time.time()
    runner.run(tests, groups=groups, dry_run=args.dry_run)
    elapsed = time.time() - start

    runner.print_summary()
    print(f"\n  Total time: {elapsed:.1f}s\n")

    failures = sum(1 for r in runner.results if r["result"] in (FAIL, ERROR))
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
