#!/usr/bin/env python3
"""
no_events_monitor.py — Monitor for pipelines with no events received in threshold window.

Reads threshold from pipeline_alert_config.threshold.no_events_window_minutes
Only sends alert if count == 0 for that window.

Exit codes:
  0 — OK (alert condition not met, or dry-run)
  2 — Alert sent successfully
  1 — Error

Usage:
  python no_events_monitor.py --pipeline-id <uuid> [--dry-run] [--alert-url <url>]
"""

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from typing import Optional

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
        "threshold": {"no_events_window_minutes": 30},
        "recipients": ["sai.goli@atgeirsolutions.com"],
        "notification_groups": [],
        "slack_webhook": "https://hooks.slack.com/services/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",
        "enabled": True,
    }


def _get_mock_event_count():
    """Return mock event count for local testing (0 = trigger alert)."""
    return 0  # This will trigger the alert condition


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
# Event Count Query
# ==================================================================================

def _get_event_count(pipeline_id: str, window_minutes: int, conn) -> int:
    """Query event count in the past N minutes."""
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COUNT(1)
                FROM streaming_event_log
                WHERE pipeline_id = %(pipeline_id)s
                  AND event_time >= NOW() - INTERVAL '1 minute' * %(minutes)s
                """,
                {"pipeline_id": pipeline_id, "minutes": window_minutes}
            )
            row = cur.fetchone()
            return row[0] if row else 0
    except Exception as e:
        logger.error("Failed to query event count: %s", e)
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
        # Added verify=False here to bypass the SSL error
        response = requests.post(alert_url, json=payload, timeout=10, verify=False)
        response.raise_for_status()
        logger.info("Alert posted successfully to %s", alert_url)
        return True
    except Exception as e:
        logger.error("Failed to POST alert to %s: %s", alert_url, e)
        return False

# ==================================================================================
# Main Monitor Logic
# ==================================================================================

def monitor_no_events(
    pipeline_id: str,
    dry_run: bool = False,
    alert_url: Optional[str] = None,
    mock_data: bool = False,
) -> int:
    """
    Monitor for no events in threshold window.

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
                print("=============dataurl", alert_url)
            if not alert_url:
                logger.error("No alerting endpoint configured; cannot send alert")
                return 1
            
            # Read alert config
            config = _lookup_alert_config(pipeline_id, "no_events", conn)
            if config is None:
                return 0  # No config or disabled
            
            # FIXED: Extract window_minutes from config BEFORE executing the count query
            threshold_config = config.get("threshold", {})
            window_minutes = int(threshold_config.get("no_events_window_minutes", 30))

            # Query event count using the resolved window_minutes
            event_count = _get_event_count(pipeline_id, window_minutes, conn)
        else:
            # Mock mode: use hardcoded test data
            logger.info("[MOCK MODE] Using test data")
            if not alert_url:
                alert_url = "http://localhost:8081"
            config = _get_mock_alert_config()
            event_count = _get_mock_event_count()

            threshold_config = config.get("threshold", {})
            window_minutes = int(threshold_config.get("no_events_window_minutes", 30))

        logger.info(
            "Checking: pipeline_id=%s, threshold=%d minutes",
            pipeline_id, window_minutes
        )
        logger.info("Event count in last %d minutes: %d", window_minutes, event_count)

        # Trigger alert only if count == 0
        if event_count > 0:
            logger.info(
                "Alert condition NOT met: received %d event(s) in last %d minutes (threshold: 0)",
                event_count, window_minutes
            )
            return 0

        logger.info("Alert condition MET: no events in %d minutes", window_minutes)

        # Build alert payload
        recipients = _resolve_recipients(config)
        payload = {
            "alert_type": "no_events",
            "pipeline_id": pipeline_id,
            "job_type": "monitoring",
            "error_message": f"No events received for {window_minutes} minutes",
            "run_id": f"monitor-no-events-{datetime.now(timezone.utc).isoformat()}",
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
        logger.exception("Unhandled error in monitor_no_events: %s", e)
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
        description="Monitor for no events received in pipeline alert window"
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

    exit_code = monitor_no_events(
        pipeline_id=args.pipeline_id,
        dry_run=args.dry_run,
        alert_url=args.alert_url,
        mock_data=args.mock_data,
    )
    sys.exit(exit_code)


if __name__ == "__main__":
    main()