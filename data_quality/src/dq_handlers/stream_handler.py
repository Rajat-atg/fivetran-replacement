from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

import psycopg2
import requests

logger = logging.getLogger(__name__)


def _resolve_alert_url(get_conn: Callable[[], Any]) -> str | None:
    try:
        conn = get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT config_key, config_value
                FROM platform_config
                WHERE config_key IN ('api_gateway_url', 'alerting_cf_url')
                """
            )
            rows = {row[0]: row[1] for row in cur.fetchall()}
        api_gateway_url = rows.get("api_gateway_url")
        if api_gateway_url:
            return f"{api_gateway_url.rstrip('/')}/alerts"
        return rows.get("alerting_cf_url")
    except Exception as exc:
        logger.warning("Could not resolve DQ alert URL: %s", exc)
        return None


def _notify_dq_failure(
    get_conn: Callable[[], Any],
    pipeline_id: str,
    run_id: str,
    rule_name: str,
    pass_rate: float,
    rows_failed: int,
    failure_sample: list[str],
) -> None:
    alert_url = _resolve_alert_url(get_conn)
    if not alert_url:
        return

    payload = {
        "alert_type": "dq_failure_rate",
        "pipeline_id": pipeline_id,
        "job_type": "dq",
        "run_id": run_id,
        "error_message": (
            f"DQ rule '{rule_name}' pass_rate={pass_rate:.2f}% failed_rows={rows_failed} "
            f"failure_sample={failure_sample}"
        ),
    }
    try:
        requests.post(alert_url, json=payload, timeout=5)
    except Exception as exc:
        logger.warning("DQ alert notification failed (non-fatal): %s", exc)


class StreamingDQHandler:
    """
    Streaming Data Quality Handler

    Responsibilities:
    -----------------
    1. Load active DQ rules for the pipeline from Postgres at startup (once).
    2. Evaluate each incoming event against every applicable rule.
    3. Accumulate per-(rule_mapping × service_name) pass/fail counts across the
       CF instance lifetime.
    4. At instance shutdown, flush one dq_run_log row per accumulated entry.

    Integration:
    ------------
    - Created once in main() before the SQS processing loop.
    - process_event(event) called for every valid event (after contract validation).
    - flush_to_db(instance_id) called at the end of the CF instance (in _run_dq_checks).
    """

    _FAILURE_SAMPLE_MAX = 20

    def __init__(self, pipeline_id: str, get_conn: Callable, dq_phase: str | None = None):
        """
        Args:
            pipeline_id: UUID of the streaming pipeline.
            get_conn:    Zero-argument callable that returns an open psycopg2 connection.
                         Must be the same factory used by the rest of the CF (e.g. utils.get_db_connection).
            dq_phase:    Optional filter — 'pre_load' or 'post_load'. When None (default),
                         all enabled rules for the pipeline are loaded. CF callers omit this
                         and load all rules; Dataflow callers pass 'pre_load' explicitly.
        """
        self.pipeline_id = pipeline_id
        self._get_conn = get_conn
        self._dq_phase = dq_phase

        # mapping_id -> accumulation dict
        self._accumulator: dict[str, dict[str, Any]] = {}

        self.rule_cache = self._load_rules(dq_phase=dq_phase)
        logger.info(
            "StreamingDQHandler: loaded %d rule(s) for pipeline %s (dq_phase=%s)",
            len(self.rule_cache), pipeline_id, dq_phase or "all",
        )

    # ------------------------------------------------------------------ #
    # RULE LOADING (Postgres)
    # ------------------------------------------------------------------ #

    def _load_rules(self, dq_phase: str | None = None) -> list[dict[str, Any]]:
        """Load enabled rules for the pipeline from dq_rule_mapping + dq_rule_catalog.

        Args:
            dq_phase: When provided, filter to only 'pre_load' or 'post_load' rules.
                      When None, all enabled rules are returned (CF backward-compatible behaviour).
        """
        conn = self._get_conn()
        query = """
            SELECT
                m.mapping_id,
                m.rule_id      AS catalog_rule_id,
                m.column_name,
                m.config,
                r.rule_name,
                r.rule_fn_name,
                r.rule_level,
                m.dq_phase
            FROM dq_rule_mapping m
            JOIN dq_rule_catalog r ON m.rule_id = r.rule_id
            WHERE m.streaming_pipeline_id = %s
              AND m.enabled = TRUE
        """
        params: list = [self.pipeline_id]
        if dq_phase is not None:
            query += " AND m.dq_phase = %s"
            params.append(dq_phase)

        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

        return [
            {
                "mapping_id":      str(row[0]),
                "catalog_rule_id": str(row[1]),
                "column_name":     row[2],
                "config":          row[3] or {},
                "rule_name":       row[4],
                "rule_fn_name":    row[5],
                "rule_level":      row[6] or "column",
                "dq_phase":        row[7],
            }
            for row in rows
        ]

    # ------------------------------------------------------------------ #
    # RULE EVALUATION
    # ------------------------------------------------------------------ #

    def _evaluate_rule(self, rule: dict[str, Any], payload: dict[str, Any]) -> bool:
        """Evaluate a single rule against one event payload. Returns True if passed."""
        try:
            from streaming.dq_rules import DQRules
        except ImportError:
            logger.warning("DQRules not importable — treating rule as passed")
            return True

        method_name = rule.get("rule_fn_name")
        if not method_name:
            logger.warning("No rule_fn_name for rule '%s' — treating as failed", rule["rule_name"])
            return False
        rule_func = getattr(DQRules, method_name, None)
        if not callable(rule_func):
            logger.warning("No DQRules method '%s' for rule '%s' — treating as failed", method_name, rule["rule_name"])
            return False

        try:
            rule_level = rule["rule_level"].lower()
            if rule_level.startswith("column"):
                value = payload.get(rule["column_name"])
                return bool(rule_func(value, rule["config"]))
            else:
                return bool(rule_func(payload, rule["config"]))
        except Exception as exc:
            logger.debug("Rule '%s' raised during evaluation: %s", rule["rule_name"], exc)
            return False

    # ------------------------------------------------------------------ #
    # ACCUMULATION
    # ------------------------------------------------------------------ #

    def process_event(self, event: dict[str, Any]) -> list[str]:
        """
        Evaluate all cached rules on a single event and accumulate results.

        The event dict must have a 'service_name' key (set by _validate_events
        in main.py) and an 'event_id' key for the failure sample.
        """
        service_name = event.get("service_name") or ""
        event_id = event.get("event_id") or ""
        failed_rules: list[str] = []
        payload = event["payload"] if "payload" in event else event

        for rule in self.rule_cache:
            mapping_id = rule["mapping_id"]

            if mapping_id not in self._accumulator:
                self._accumulator[mapping_id] = {
                    "mapping_id":     mapping_id,
                    "rule_name":      rule["rule_name"],
                    "rows_checked":   0,
                    "rows_failed":    0,
                    "failure_sample": [],
                }

            entry = self._accumulator[mapping_id]
            entry["rows_checked"] += 1

            passed = self._evaluate_rule(rule, payload)
            if not passed:
                failed_rules.append(rule["rule_name"])
                entry["rows_failed"] += 1
                if len(entry["failure_sample"]) < self._FAILURE_SAMPLE_MAX:
                    entry["failure_sample"].append(event_id)

        if failed_rules:
            pipeline_id = event.get("pipeline_id") or self.pipeline_id
            self._write_dq_failures(event_id, pipeline_id, failed_rules)

    
    def _write_dq_failures(self,event_id: str, pipeline_id: str, failed_rules: list[str], ) -> None:
        try:
            conn = self._get_conn()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE streaming_event_log
                    SET dq_failures = %s,
                    last_error  = 'DQ',
                    failure_type = 'DQ',
                    updated_at  = now()
                    WHERE event_id    = %s
                    AND pipeline_id = %s;
                    """,
                    (failed_rules, event_id, pipeline_id),
                )
            logger.info(
            "DQ failures written for event %s: %s", event_id, failed_rules
            )
        except Exception as exc:
            logger.warning("Failed to write DQ failures for event %s: %s", event_id, exc)
    
    


    def process_events(self, events: list[dict[str, Any]]) -> None:
        """Evaluate all cached rules on a batch of events."""
        for event in events:
            self.process_event(event)

    # ------------------------------------------------------------------ #
    # FLUSH TO POSTGRES
    # ------------------------------------------------------------------ #

    def flush_to_db(self, instance_id: str) -> list[str]:
        """
        Write one dq_run_log row per accumulated rule_mapping entry.

        Should be called once at the end of the CF instance lifetime.
        Returns the list of newly inserted dq_run_ids.
        """
        if not self._accumulator:
            return []

        conn = self._get_conn()
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        dq_run_ids: list[str] = []

        for mapping_id, entry in self._accumulator.items():
            rows_checked = entry["rows_checked"]
            rows_failed  = entry["rows_failed"]
            pass_rate = (
                round(100.0 * (rows_checked - rows_failed) / rows_checked, 2)
                if rows_checked > 0 else 100.0
            )
            if rows_failed == 0:
                status = "SUCCESS"
            elif pass_rate >= 90.0:
                status = "WARNING"
            else:
                status = "FAILURE"

            dq_run_id = str(uuid.uuid4())
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO dq_run_log (
                        dq_run_id, dq_rule_mapping_id,
                        streaming_pipeline_id, streaming_run_id,
                        rows_checked, rows_failed, pass_rate_pct,
                        status, status_message,
                        executed_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        dq_run_id,
                        mapping_id,
                        self.pipeline_id,
                        instance_id,
                        rows_checked,
                        rows_failed,
                        pass_rate,
                        status,
                        json.dumps({"failure_sample": entry["failure_sample"]}) if entry["failure_sample"] else None,
                        now,
                    ),
                )
            conn.commit()
            dq_run_ids.append(dq_run_id)
            logger.info(
                "DQ flush: mapping=%s checked=%d failed=%d status=%s",
                mapping_id, rows_checked, rows_failed, status,
            )

            if status in {"WARNING", "FAILURE"}:
                _notify_dq_failure(
                    self._get_conn,
                    self.pipeline_id,
                    instance_id,
                    entry["rule_name"],
                    pass_rate,
                    rows_failed,
                    entry["failure_sample"],
                )

        self._accumulator.clear()
        return dq_run_ids