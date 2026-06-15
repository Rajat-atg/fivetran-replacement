import os
import logging
from datetime import datetime, timezone, timedelta
from pathlib import Path

import functions_framework

from db import get_connection
from emailer import send_email
from evaluators import get_streaming_summary, get_batch_summary, get_dq_summary
from notification_groups import resolve_recipients
from slack_sender import send_slack_alert

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

TEMPLATES_DIR = Path(__file__).parent / "templates"


def _render(template_name: str, **kwargs) -> str:
    content = (TEMPLATES_DIR / template_name).read_text()
    for key, value in kwargs.items():
        content = content.replace(f"{{{key}}}", str(value) if value is not None else "")
    return content


# Human-readable labels used in both email subjects and Slack messages.
_ALERT_LABELS: dict[str, str] = {
    "job_failure":    "Job Failure",
    "batch_failure":  "Batch Pipeline Failure",
    "stream_failure": "Streaming Pipeline Failure",
    "dq_failure_rate": "Data Quality Failure",
    "no_events":      "No Events Detected",
    "lag_threshold":  "Lag Threshold Exceeded",
    "cost_spike":     "Cost Spike Detected",
    "daily_summary":  "Daily Pipeline Summary",
    "schema_drift":   "Batch Source Schema Drift",
}

# Dedicated HTML template per alert type.
_ALERT_TEMPLATES: dict[str, str] = {
    "job_failure":    "job_failure.html",
    "batch_failure":  "batch_failure.html",
    "stream_failure": "stream_failure.html",
    "dq_failure_rate": "dq_failure_rate.html",
    "no_events":      "no_events.html",
    "lag_threshold":  "lag_threshold.html",
    "cost_spike":     "cost_spike.html",
    "schema_drift":   "schema_drift.html",
}


def _template_for_alert(alert_type: str, job_type: str) -> str:
    """Return the template file name for a given alert type and job type."""
    return _ALERT_TEMPLATES.get(alert_type, "job_failure.html")


# ---------------------------------------------------------------------------
# HTTP entrypoint
# ---------------------------------------------------------------------------

@functions_framework.http
def main(request):
    try:
        data = request.get_json(silent=True) or {}
        alert_type = data.get("alert_type", "")

        if alert_type == "daily_summary":
            _handle_daily_summary()
            return {"status": "ok", "message": "Daily summary sent"}, 200

        elif alert_type in ("job_failure", "batch_failure", "dq_failure_rate", "stream_failure","no_events","lag_threshold","cost_spike","schema_drift"):
            _handle_failure_alert(data)
            return {"status": "ok"}, 200

        else:
            return {"error": f"Unknown alert_type: {repr(alert_type)}"}, 400

    except Exception as exc:
        logger.exception("Unhandled error in alerting CF")
        return {"error": str(exc)}, 500


# ---------------------------------------------------------------------------
# Failure alert handler
# ---------------------------------------------------------------------------

def _handle_failure_alert(data: dict) -> None:
    pipeline_id   = data.get("pipeline_id", "")
    pipeline_name = data.get("pipeline_name", pipeline_id)
    job_type      = data.get("job_type", "")
    error_message = data.get("error_message", "(no error message provided)")
    run_id        = data.get("run_id", "—")
    alert_time    = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    alert_type    = data.get("alert_type", "job_failure")
    severity      = data.get("severity", "warning")
    drift_summary = data.get("drift_summary", error_message)

    conn = None
    try:
        conn = get_connection()

        # Resolve email recipients (from payload, notification groups, or DB fallback)
        recipients = resolve_recipients(
            recipients=data.get("recipients"),
            notification_groups=data.get("notification_groups"),
            pipeline_id=pipeline_id,
            alert_type=alert_type,
            conn=conn,
        )

        # Fall back to pipeline_alert_config if no recipients in payload.
        if not recipients and pipeline_id:
            recipients = _lookup_alert_recipients(pipeline_id, alert_type, conn=conn)

        # Lookup Slack webhook from DB
        slack_webhook = data.get("slack_webhook")
        if not slack_webhook and pipeline_id:
            slack_webhook = _lookup_slack_webhook(pipeline_id, alert_type, conn=conn)

    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass

    # Resolve a single human-readable label used for both email + Slack
    type_label = _ALERT_LABELS.get(alert_type, alert_type)

    # Send email if recipients found
    if recipients:
        subject = f"[ALERT] {type_label} — {pipeline_name} -- {pipeline_id}"
        body = _render(
            _template_for_alert(alert_type, job_type),
            pipeline_name=pipeline_name,
            pipeline_id=pipeline_id,
            job_type=job_type,
            run_id=run_id,
            alert_time=alert_time,
            error_message=error_message,
            severity=severity,
            drift_summary=drift_summary,
        )
        try:
            send_email(recipients, subject, body)
            logger.info("Failure alert email sent for pipeline=%s to %s", pipeline_id, recipients)
        except Exception as exc:
            logger.error("Failed to send failure alert email for pipeline=%s: %s", pipeline_id, exc)
    else:
        logger.warning(
            "No email recipients resolved for alert_type=%s pipeline_id=%s",
            alert_type, pipeline_id,
        )

    # Send Slack notification if webhook found
    if slack_webhook:

        slack_text = f"[ALERT] {type_label} — {pipeline_name}"  # type_label already resolved above
        success = send_slack_alert(
            webhook_url=slack_webhook,
            text=slack_text,
            pipeline_name=pipeline_name,
            alert_type=alert_type,
            error_message=error_message,
            run_id=run_id,
            job_type=job_type,
        )
        if success:
            logger.info("Failure alert Slack sent for pipeline=%s", pipeline_id)
        else:
            logger.warning("Failed to send Slack notification for pipeline=%s", pipeline_id)
    else:
        logger.debug("No Slack webhook configured for pipeline_id=%s alert_type=%s", pipeline_id, alert_type)


# ---------------------------------------------------------------------------
# Daily summary handler
# ---------------------------------------------------------------------------

def _handle_daily_summary() -> None:
    now = datetime.now(timezone.utc)
    window_end   = now.replace(hour=9, minute=0, second=0, microsecond=0)
    window_start = window_end - timedelta(days=1)

    streaming_rows = get_streaming_summary(window_start, window_end)
    batch_rows     = get_batch_summary(window_start, window_end)
    dq_rows        = get_dq_summary(window_start, window_end)

    streaming_table = _render_streaming_table(streaming_rows)
    batch_table     = _render_batch_table(batch_rows)
    dq_table        = _render_dq_table(dq_rows)

    # Send email summary
    recipients = _lookup_summary_recipients()
    if recipients:
        subject = f"Daily Pipeline Summary — {window_end.strftime('%Y-%m-%d')} (9AM UTC window)"
        body = _render(
            "daily_summary.html",
            window_start=window_start.strftime("%Y-%m-%d %H:%M"),
            window_end=window_end.strftime("%Y-%m-%d %H:%M"),
            streaming_table=streaming_table,
            batch_table=batch_table,
            dq_table=dq_table,
        )
        try:
            send_email(recipients, subject, body)
            logger.info("Daily summary email sent to %s", recipients)
        except Exception as exc:
            logger.error("Failed to send daily summary email: %s", exc)
    else:
        logger.warning("No recipients configured for daily_summary email — skipping")

    # Send per-pipeline Slack notifications for pipelines with webhook configured
    _send_daily_summary_slacks(streaming_rows, "streaming")
    _send_daily_summary_slacks(batch_rows, "batch")
    _send_daily_summary_slacks(dq_rows, "dq")


def _send_daily_summary_slacks(rows: list[dict], job_type: str) -> None:
    """Send daily summary Slack notifications to each pipeline with a configured webhook."""
    if not rows:
        return

    conn = None
    try:
        conn = get_connection()
        for row in rows:
            pipeline_id = row.get("pipeline_id") or row.get("job_id")
            if not pipeline_id:
                continue

            webhook = _lookup_slack_webhook(pipeline_id, "daily_summary", conn=conn)
            if not webhook:
                continue

            pipeline_name = row.get("pipeline_name") or pipeline_id

            # Import here to avoid circular issues
            from slack_sender import send_daily_summary_slack as _send_batch_slack

# --- MAP TO EXACT SQL ALIASES FROM EVALUATORS ---
            if job_type == "streaming":
                invocations  = row.get("invocations", 0)
                total_events = row.get("total_events", 0)
                failures     = row.get("total_failures", 0)
                has_failed   = (row.get("failed_invocations") or 0) > 0
                
            elif job_type == "batch":
                invocations  = row.get("runs", 0)
                total_events = row.get("total_rows_extracted", 0)
                failures     = row.get("failed_runs", 0)
                has_failed   = (row.get("failed_runs") or 0) > 0
                
            elif job_type == "dq":
                invocations  = row.get("dq_runs", 0)
                total_events = row.get("total_rules", 0)
                failures     = row.get("failed_rules", 0)
                # A DQ pipeline is considered "failed" if there are failed runs OR pass rate < 95%
                pass_rate    = float(row.get("avg_pass_rate_pct") or 100)
                has_failed   = (row.get("failed_runs") or 0) > 0 or pass_rate < 95

            success = _send_batch_slack(
                webhook_url=webhook,
                pipeline_name=pipeline_name,
                job_type=job_type,
                invocations=invocations,
                total_events=total_events,
                failures=failures,
                cpu_seconds=row.get("total_cpu_seconds", 0) or row.get("total_cpu_hours", 0) * 3600,
                memory_gb_seconds=row.get("total_memory_gb_seconds", 0) or row.get("total_memory_gb_hours", 0) * 3600,
                cost_usd=row.get("total_cost_usd", 0),
                status="Failed" if has_failed else "OK",
            )
            
            if success:
                logger.info("Daily summary Slack sent for pipeline=%s job_type=%s", pipeline_name, job_type)
            else:
                logger.warning("Failed to send daily summary Slack for pipeline=%s job_type=%s", pipeline_name, job_type)

    except Exception as exc:
        logger.error("Error sending daily summary Slack notifications: %s", exc)
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


# ---------------------------------------------------------------------------
# HTML table builders
# ---------------------------------------------------------------------------

def _status_badge(ok: bool, warn: bool = False) -> str:
    if warn:
        return '<span class="warn">⚠ Warning</span>'
    return '<span class="ok">✓ OK</span>' if ok else '<span class="fail">✗ Failed</span>'


def _render_streaming_table(rows: list[dict]) -> str:
    if not rows:
        return '<p class="none">No streaming activity in this window.</p>'
    header = (
        "<tr><th>Pipeline</th><th>Invocations</th><th>Events</th>"
        "<th>Failures</th><th>CPU (s)</th><th>Memory (GB·s)</th>"
        "<th>Est. Cost (USD)</th><th>Status</th></tr>"
    )
    body_rows = ""
    for r in rows:
        failed = (r.get("failed_invocations") or 0) > 0
        status = _status_badge(not failed)
        body_rows += (
            f"<tr>"
            f"<td>{r.get('pipeline_name') or r.get('pipeline_id')}</td>"
            f"<td>{r.get('invocations', 0)}</td>"
            f"<td>{int(r.get('total_events') or 0):,}</td>"
            f"<td>{int(r.get('total_failures') or 0):,}</td>"
            f"<td>{float(r.get('total_cpu_seconds') or 0):.2f}</td>"
            f"<td>{float(r.get('total_memory_gb_seconds') or 0):.4f}</td>"
            f"<td>{float(r.get('total_cost_usd') or 0):.6f}</td>"
            f"<td>{status}</td>"
            f"</tr>"
        )
    return f"<table>{header}{body_rows}</table>"


def _render_batch_table(rows: list[dict]) -> str:
    if not rows:
        return '<p class="none">No batch activity in this window.</p>'
    header = (
        "<tr><th>Job</th><th>Runs</th><th>Rows Extracted</th><th>Rows Upserted</th>"
        "<th>CPU (hr)</th><th>Memory (GB·hr)</th><th>Est. Cost (USD)</th>"
        "<th>Failed</th><th>Status</th></tr>"
    )
    body_rows = ""
    for r in rows:
        failed = (r.get("failed_runs") or 0) > 0
        status = _status_badge(not failed)
        body_rows += (
            f"<tr>"
            f"<td>{r.get('job_name') or r.get('job_id')}</td>"
            f"<td>{r.get('runs', 0)}</td>"
            f"<td>{int(r.get('total_rows_extracted') or 0):,}</td>"
            f"<td>{int(r.get('total_rows_upserted') or 0):,}</td>"
            f"<td>{float(r.get('total_cpu_hours') or 0):.4f}</td>"
            f"<td>{float(r.get('total_memory_gb_hours') or 0):.4f}</td>"
            f"<td>{float(r.get('total_cost_usd') or 0):.6f}</td>"
            f"<td>{r.get('failed_runs', 0)}</td>"
            f"<td>{status}</td>"
            f"</tr>"
        )
    return f"<table>{header}{body_rows}</table>"


def _render_dq_table(rows: list[dict]) -> str:
    if not rows:
        return '<p class="none">No DQ checks in this window.</p>'
    header = "<tr><th>Pipeline</th><th>DQ Runs</th><th>Rules Evaluated</th><th>Passed</th><th>Failed</th><th>Avg Pass Rate</th><th>Status</th></tr>"
    body_rows = ""
    for r in rows:
        pass_rate = float(r.get("avg_pass_rate_pct") or 100)
        failed = (r.get("failed_runs") or 0) > 0 or pass_rate < 95
        warn   = not failed and pass_rate < 99
        status = _status_badge(not failed and not warn, warn=warn)
        body_rows += (
            f"<tr>"
            f"<td>{r.get('pipeline_name') or r.get('pipeline_id')}</td>"
            f"<td>{r.get('dq_runs', 0)}</td>"
            f"<td>{r.get('total_rules', 0)}</td>"
            f"<td>{r.get('passed_rules', 0)}</td>"
            f"<td>{r.get('failed_rules', 0)}</td>"
            f"<td>{pass_rate:.1f}%</td>"
            f"<td>{status}</td>"
            f"</tr>"
        )
    return f"<table>{header}{body_rows}</table>"


# ---------------------------------------------------------------------------
# DB lookups
# ---------------------------------------------------------------------------

def _lookup_alert_recipients(
    pipeline_id: str, alert_type: str, *, conn=None
) -> list[str]:
    """Read direct recipients and notification group emails from pipeline_alert_config."""
    sql = """
        SELECT jsonb_array_elements_text(recipients) AS email
        FROM   pipeline_alert_config
        WHERE  pipeline_id = %(pipeline_id)s
          AND  alert_type  = %(alert_type)s
          AND  enabled     = TRUE
        UNION
        SELECT jsonb_array_elements_text(grp->'emails') AS email
        FROM   pipeline_alert_config,
               jsonb_array_elements(notification_groups) AS grp
        WHERE  pipeline_id = %(pipeline_id)s
          AND  alert_type  = %(alert_type)s
          AND  enabled     = TRUE
    """
    params = {"pipeline_id": pipeline_id, "alert_type": alert_type}
    _close_after = conn is None
    try:
        if conn is None:
            conn = get_connection()
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return [row[0] for row in cur.fetchall() if row[0]]
    except Exception as e:
        logger.error("Failed to lookup alert recipients: %s", e)
        return []
    finally:
        if _close_after and conn:
            try:
                conn.close()
            except Exception:
                pass


def _lookup_slack_webhook(
    pipeline_id: str, alert_type: str, *, conn=None
) -> str | None:
    """Read slack_webhook from pipeline_alert_config for a given pipeline and alert type."""
    sql = """
        SELECT slack_webhook
        FROM   pipeline_alert_config
        WHERE  pipeline_id = %(pipeline_id)s
          AND  alert_type  = %(alert_type)s
          AND  enabled     = TRUE
          AND  slack_webhook IS NOT NULL
          AND  slack_webhook <> ''
    """
    params = {"pipeline_id": pipeline_id, "alert_type": alert_type}
    _close_after = conn is None
    try:
        if conn is None:
            conn = get_connection()
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            return row[0] if row else None
    except Exception as e:
        logger.error("Failed to lookup Slack webhook: %s", e)
        return None
    finally:
        if _close_after and conn:
            try:
                conn.close()
            except Exception:
                pass


def _lookup_summary_recipients() -> list[str]:
    sql = """
        SELECT DISTINCT jsonb_array_elements_text(recipients) AS email
        FROM   pipeline_alert_config
        WHERE  alert_type = 'daily_summary' AND enabled = TRUE
        UNION
        SELECT DISTINCT jsonb_array_elements_text(grp->'emails') AS email
        FROM   pipeline_alert_config,
               jsonb_array_elements(notification_groups) AS grp
        WHERE  alert_type = 'daily_summary' AND enabled = TRUE
    """
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute(sql)
            return [row[0] for row in cur.fetchall() if row[0]]
    except Exception as e:
        logger.error("Failed to lookup summary recipients: %s", e)
        return []
    finally:
        try:
            conn.close()
        except Exception:
            pass
