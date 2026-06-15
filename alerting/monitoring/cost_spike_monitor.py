#!/usr/bin/env python3
"""
cost_spike_monitor.py — Monitor for pipelines with cost spike exceeding multiplier threshold.

Reads threshold from pipeline_alert_config.threshold.cost_multiplier
Compares current hour cost to baseline (previous 23 hours average)
Only sends alert if current_hourly_rate > baseline_hourly_avg * multiplier.

Exit codes:
  0 — OK (alert condition not met, or dry-run)
  2 — Alert sent successfully
  1 — Error

Usage:
  python cost_spike_monitor.py --pipeline-id <uuid> [--dry-run] [--alert-url <url>]
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Optional, Tuple

import psycopg
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)


# ==================================================================================
# Database Connection
# ==================================================================================

def _get_db_connection():
    """Create a PostgreSQL connection from environment variables."""
    try:
        return psycopg.connect(
            host=os.environ.get("PG_HOST", "127.0.0.1"),
            port=int(os.environ.get("PG_PORT", "5433")),
            dbname=os.environ.get("PG_DB", "atg_eve_str_db"),  # Fixed: database -> dbname
            user=os.environ.get("PG_USER", "atg_eve_str_user"),
            password=os.environ.get("PG_PASSWORD", "Rkd6KhI9B#T0wNC+f1_=YA!shgQfosa6"),
            connect_timeout=10,
        )
    except psycopg.OperationalError as e:
        logger.error("Failed to connect to database: %s", e)
        raise


def _get_mock_alert_config():
    """Return mock alert config for local testing."""
    return {
        "threshold": {"cost_multiplier": 2.0},
        "recipients": ["sai.goli@atgeirsolutions.com"],
        "notification_groups": [],
        "slack_webhook": "https://hooks.slack.com/services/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",
        "enabled": True,
    }


def _get_mock_cost_data():
    """Return mock cost data for local testing (current, baseline tuples)."""
    return (0.50, 0.20)  # current=$0.50/hr, baseline=$0.20/hr → 2.5x multiplier


# ==================================================================================
# Platform Config Resolution
# ==================================================================================

def _get_alert_url(conn) -> Optional[str]:
    """Resolve alerting endpoint from platform_config."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT config_key, config_value
                FROM platform_config
                WHERE config_key IN ('api_gateway_url', 'alerting_cf_url')
                ORDER BY config_key DESC
                """
            )
            rows = {row[0]: row[1] for row in cur.fetchall()}
            return rows.get("alerting_cf_url") or rows.get("api_gateway_url")
    except Exception as e:
        logger.error("Failed to resolve alert URL from platform_config: %s", e)
        return None


# ==================================================================================
# Alert Config Lookups
# ==================================================================================

def _lookup_alert_config(pipeline_id: str, alert_type: str, conn):
    """Read pipeline_alert_config for a given pipeline and alert type."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT threshold, recipients, notification_groups, slack_webhook, enabled
                FROM pipeline_alert_config
                WHERE pipeline_id = %(pipeline_id)s
                  AND alert_type = %(alert_type)s
                """,
                {"pipeline_id": pipeline_id, "alert_type": alert_type}
            )
            row = cur.fetchone()
            if not row:
                logger.warning(
                    "No alert config found for pipeline_id=%s alert_type=%s",
                    pipeline_id, alert_type
                )
                return None

            threshold, recipients, notification_groups, slack_webhook, enabled = row
            if not enabled:
                logger.info(
                    "Alert disabled for pipeline_id=%s alert_type=%s",
                    pipeline_id, alert_type
                )
                return None

            return {
                "threshold": threshold or {},
                "recipients": recipients or [],
                "notification_groups": notification_groups or [],
                "slack_webhook": slack_webhook,
                "enabled": enabled,
            }
    except Exception as e:
        logger.error("Failed to lookup alert config: %s", e)
        return None


def _resolve_recipients(config: dict) -> list:
    """Extract email recipients from alert config."""
    recipients = list(config.get("recipients") or [])
    notification_groups = config.get("notification_groups") or []

    for group in notification_groups:
        if isinstance(group, dict):
            recipients.extend(group.get("emails") or [])

    return list(set(recipients))  # Deduplicate


# ==================================================================================
# Cost Metrics Query
# ==================================================================================

def _get_cost_metrics(pipeline_id: str, conn) -> Tuple[float, float]:
    """
    Query cost metrics for pipeline.

    Returns:
      (current_hour_cost, baseline_hourly_avg)

    current_hour_cost: Sum of estimated_cost_usd in last 1 hour
    baseline_hourly_avg: Average hourly cost over previous 23 hours
    """
    try:
        with conn.cursor() as cur:
            # Current hour cost
            cur.execute(
                """
                SELECT COALESCE(SUM(estimated_cost_usd), 0)
                FROM streaming_instance_registry
                WHERE pipeline_id = %(pipeline_id)s
                  AND started_at >= NOW() - INTERVAL '1 hour'
                """,
                {"pipeline_id": pipeline_id}
            )
            current_hour_cost = float(cur.fetchone()[0] or 0)

            # Baseline: previous 23 hours sum, divided by 23 to get hourly average
            cur.execute(
                """
                SELECT COALESCE(SUM(estimated_cost_usd), 0)
                FROM streaming_instance_registry
                WHERE pipeline_id = %(pipeline_id)s
                  AND started_at >= NOW() - INTERVAL '24 hours'
                  AND started_at < NOW() - INTERVAL '1 hour'
                """,
                {"pipeline_id": pipeline_id}
            )
            baseline_sum = float(cur.fetchone()[0] or 0)
            baseline_hourly = baseline_sum / 23.0 if baseline_sum > 0 else 0

            return current_hour_cost, baseline_hourly
    except Exception as e:
        logger.error("Failed to query cost metrics: %s", e)
        raise


# ==================================================================================
# Alert Posting
# ==================================================================================

def _post_alert(
    pipeline_id: str,
    alert_url: str,
    payload: dict,
    dry_run: bool = False,
) -> bool:
    """POST alert to alerting endpoint."""
    if dry_run:
        logger.info("DRY-RUN: Would POST alert to %s", alert_url)
        logger.info("DRY-RUN: Payload: %s", json.dumps(payload, indent=2))
        return True

    try:
        response = requests.post(alert_url, json=payload, timeout=10)
        response.raise_for_status()
        logger.info("Alert posted successfully to %s", alert_url)
        return True
    except Exception as e:
        logger.error("Failed to POST alert to %s: %s", alert_url, e)
        return False


# ==================================================================================
# Main Monitor Logic
# ==================================================================================

def monitor_cost_spike(
    pipeline_id: str,
    dry_run: bool = False,
    alert_url: Optional[str] = None,
    mock_data: bool = False,
) -> int:
    """
    Monitor for cost spike exceeding multiplier threshold.

    Returns:
      0 — Alert condition NOT met (no alert sent)
      2 — Alert condition MET and sent successfully
      1 — Error occurred
    """
    conn = None
    try:
        if not mock_data:
            conn = _get_db_connection()
            # Resolve alert URL
            if not alert_url:
                alert_url = _get_alert_url(conn)
            if not alert_url:
                logger.error("No alerting endpoint configured; cannot send alert")
                return 1
            # Read alert config
            config = _lookup_alert_config(pipeline_id, "cost_spike", conn)
            if config is None:
                return 0  # No config or disabled
            # Query cost metrics
            current_cost, baseline_cost = _get_cost_metrics(pipeline_id, conn)
        else:
            # Mock mode: use hardcoded test data
            logger.info("[MOCK MODE] Using test data")
            if not alert_url:
                alert_url = "http://localhost:8081"
            config = _get_mock_alert_config()
            current_cost, baseline_cost = _get_mock_cost_data()

        threshold_config = config.get("threshold", {})
        multiplier = float(threshold_config.get("cost_multiplier", 2.0))

        logger.info(
            "Checking: pipeline_id=%s, multiplier=%.1f",
            pipeline_id, multiplier
        )
        logger.info(
            "Current hour cost: $%.6f, baseline hourly: $%.6f, multiplier: %.1f",
            current_cost, baseline_cost, multiplier
        )

        # Calculate threshold
        threshold = baseline_cost * multiplier if baseline_cost > 0 else 0

        # Trigger alert only if current cost exceeds threshold
        if current_cost <= threshold:
            logger.info(
                "Alert condition NOT met: cost within threshold ($%.6f <= $%.6f)",
                current_cost, threshold
            )
            return 0

        logger.info("Alert condition MET: cost spike detected")

        # Build alert payload
        recipients = _resolve_recipients(config)
        payload = {
            "alert_type": "cost_spike",
            "pipeline_id": pipeline_id,
            "job_type": "monitoring",
            "error_message": (
                f"Cost spike: ${current_cost:.6f}/hr > ${baseline_cost:.6f}/hr baseline "
                f"* {multiplier} multiplier (threshold: ${threshold:.6f}/hr)"
            ),
            "run_id": f"monitor-cost-{datetime.now(timezone.utc).isoformat()}",
            "recipients": recipients,
        }
        if config.get("slack_webhook"):
            payload["slack_webhook"] = config["slack_webhook"]

        # Print payload in dry-run or mock mode
        if dry_run or mock_data:
            print("\n" + "="*80)
            print("ALERT PAYLOAD (would be POSTed to: {})".format(alert_url))
            print("="*80)
            print(json.dumps(payload, indent=2))
            print("="*80 + "\n")

        # POST alert
        if _post_alert(pipeline_id, alert_url, payload, dry_run):
            logger.info("Alert posted successfully for pipeline_id=%s", pipeline_id)
            return 2
        else:
            logger.error("Failed to post alert for pipeline_id=%s", pipeline_id)
            return 1

    except Exception as e:
        logger.exception("Unhandled error in monitor_cost_spike: %s", e)
        return 1
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


# ==================================================================================
# CLI Entry Point
# ==================================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Monitor for cost spike exceeding multiplier threshold"
    )
    parser.add_argument(
        "--pipeline-id",
        required=True,
        help="Pipeline UUID to monitor",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print alert payload without POST",
    )
    parser.add_argument(
        "--alert-url",
        help="Override alerting endpoint URL",
    )
    parser.add_argument(
        "--mock-data",
        action="store_true",
        help="Use mock data (no database required) — useful for local testing",
    )

    args = parser.parse_args()

    exit_code = monitor_cost_spike(
        pipeline_id=args.pipeline_id,
        dry_run=args.dry_run,
        alert_url=args.alert_url,
        mock_data=args.mock_data,
    )
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
