"""Slack sender — non-fatal webhook delivery for alerting."""

from __future__ import annotations

import logging
from typing import Optional

import requests

logger = logging.getLogger(__name__)

SLACK_TIMEOUT_SECONDS = 10


def send_slack_alert(
    webhook_url: str,
    text: str,
    *,
    pipeline_name: Optional[str] = None,
    alert_type: Optional[str] = None,
    error_message: Optional[str] = None,
    run_id: Optional[str] = None,
    job_type: Optional[str] = None,
) -> bool:
    """
    Post a message to a Slack Incoming Webhook URL.

    Returns True if Slack notification was sent successfully, False otherwise.
    Failures are non-fatal — errors are logged but do not propagate.

    Args:
        webhook_url: Full Slack webhook URL (e.g. https://hooks.slack.com/services/...)
        text: Main message text to post
        pipeline_name: Human-readable pipeline name (optional, for formatting)
        alert_type: Alert type like job_failure, batch_failure, dq_failure (optional)
        error_message: Error details to include (optional)
        run_id: Runtime correlation ID (optional)
        job_type: streaming | batch | dq (optional)
    """
    if not webhook_url:
        logger.warning("send_slack_alert called with empty webhook_url — skipping")
        return False

    if not text:
        logger.warning("send_slack_alert called with empty text — skipping")
        return False

    try:
        # Build formatted Slack message with blocks for better display
        blocks = _build_slack_blocks(
            text=text,
            pipeline_name=pipeline_name,
            alert_type=alert_type,
            error_message=error_message,
            run_id=run_id,
            job_type=job_type,
        )

        response = requests.post(
            webhook_url,
            json={"text": text, "blocks": blocks},
            headers={"Content-Type": "application/json"},
            timeout=SLACK_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        logger.info(
            "Slack alert sent successfully (webhook=%s..., text=%r)",
            webhook_url[:40],
            text[:50],
        )
        return True

    except requests.exceptions.Timeout:
        logger.error(
            "Slack webhook timed out after %ds — webhook=%s...",
            SLACK_TIMEOUT_SECONDS,
            webhook_url[:40],
        )
        return False

    except requests.exceptions.HTTPError as exc:
        logger.error(
            "Slack webhook returned HTTP error %s — webhook=%s..., response=%s",
            exc.response.status_code if exc.response else "unknown",
            webhook_url[:40],
            exc.response.text[:200] if exc.response else "none",
        )
        return False

    except requests.exceptions.RequestException as exc:
        logger.error(
            "Failed to send Slack notification — webhook=%s..., error=%s",
            webhook_url[:40],
            exc,
        )
        return False

    except Exception as exc:
        # Catch all unexpected errors — do not let Slack failures break upstream
        logger.exception(
            "Unexpected error sending Slack notification — webhook=%s..., error=%s",
            webhook_url[:40],
            exc,
        )
        return False


def _build_slack_blocks(
    *,
    text: str,
    pipeline_name: Optional[str] = None,
    alert_type: Optional[str] = None,
    error_message: Optional[str] = None,
    run_id: Optional[str] = None,
    job_type: Optional[str] = None,
) -> list[dict]:
    """Build Slack Block Kit formatted blocks for richer display."""
    blocks = []

    # Header section
    alert_emoji = _alert_emoji_for_type(alert_type)
    header_text = f"{alert_emoji} *{text}*" if text else f"{alert_emoji} Alert"
    blocks.append(
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": header_text,
            },
        }
    )

    # Context fields
    fields = []
    if pipeline_name:
        fields.append(
            {"type": "mrkdwn", "text": f"*Pipeline:*\n{pipeline_name}"}
        )
    if job_type:
        fields.append(
            {"type": "mrkdwn", "text": f"*Job Type:*\n{job_type}"}
        )
    if run_id:
        fields.append(
            {"type": "mrkdwn", "text": f"*Run ID:*\n{run_id}"}
        )
    if alert_type:
        fields.append(
            {"type": "mrkdwn", "text": f"*Alert Type:*\n{alert_type}"}
        )

    if fields:
        blocks.append(
            {
                "type": "section",
                "fields": fields,
            }
        )

    # Error message if provided
    if error_message:
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f"*Error Details:*\n```{error_message[:500]}```",
                },
            }
        )

    # Divider
    blocks.append({"type": "divider"})

    # Timestamp footer
    from datetime import datetime, timezone

    timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    blocks.append(
        {
            "type": "context",
            "elements": [
                {
                    "type": "mrkdwn",
                    "text": f"Sent from ATG Event Streaming Platform at {timestamp}",
                }
            ],
        }
    )

    return blocks


def _alert_emoji_for_type(alert_type: Optional[str]) -> str:
    """Return appropriate emoji for alert type."""
    mapping = {
        "job_failure": ":red_circle:",
        "batch_failure": ":warning:",
        "stream_failure": ":large_blue_circle:",
        "dq_failure_rate": ":large_yellow_circle:",
        "no_events": ":bell:",
        "lag_threshold": ":clock3:",
        "cost_spike": ":money_with_wings:",
        "daily_summary": ":calendar:",
    }
    return mapping.get(alert_type or "", ":bell:")


def send_daily_summary_slack(
    webhook_url: str,
    pipeline_name: str,
    *,
    job_type: str = "batch",
    invocations: int = 0,
    total_events: int = 0,
    failures: int = 0,
    cpu_seconds: float = 0,
    memory_gb_seconds: float = 0,
    cost_usd: float = 0,
    status: str = "OK",
) -> bool:
    """
    Send a daily summary notification to Slack for batch or streaming pipelines.

    Returns True on success, False on failure.
    """
    if not webhook_url:
        logger.warning("send_daily_summary_slack called with empty webhook_url")
        return False

    try:
        status_emoji = ":white_check_mark:" if failures == 0 else ":red_circle:"
        label = "Streaming" if job_type == "streaming" else "Batch"
        blocks = [
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": f":calendar: *Daily {label} Pipeline Summary — {pipeline_name}*",
                },
            },
            {"type": "divider"},
            {
                "type": "section",
                "fields": [
                    {"type": "mrkdwn", "text": f"*Status:*\n{status_emoji} {status}"},
                    {"type": "mrkdwn", "text": f"*Invocations:*\n{invocations}"},
                    {"type": "mrkdwn", "text": f"*Total Events:*\n{total_events:,}"},
                    {"type": "mrkdwn", "text": f"*Failures:*\n{failures}"},
                    {"type": "mrkdwn", "text": f"*CPU Time:*\n{cpu_seconds:.2f}s"},
                    {"type": "mrkdwn", "text": f"*Memory:*\n{memory_gb_seconds:.4f} GB·s"},
                    {"type": "mrkdwn", "text": f"*Est. Cost:*\n${cost_usd:.6f}"},
                ],
            },
        ]

        response = requests.post(
            webhook_url,
            json={"text": f"Daily Summary — {pipeline_name}", "blocks": blocks},
            headers={"Content-Type": "application/json"},
            timeout=SLACK_TIMEOUT_SECONDS,
        )
        response.raise_for_status()
        logger.info("Daily summary Slack sent for pipeline=%s", pipeline_name)
        return True

    except Exception as exc:
        logger.warning("Failed to send daily summary Slack for pipeline=%s: %s", pipeline_name, exc)
        return False