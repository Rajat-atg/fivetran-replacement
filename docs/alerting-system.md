# Alerting System

## Overview

The alerting system is a Gen2 HTTP Cloud Function that handles:

1. failure alerts raised by streaming, batch, or DQ runtimes
2. a scheduled daily summary email

The function currently sends email via SMTP. Alert configuration also stores a `slack_webhook` per alert, but the runtime does not yet post to Slack. Slack is therefore configuration-ready in the API and UI model, not fully active in the alerting function yet.

---

## Runtime Topology

```text
Streaming CF / Composer / DQ runtime
              |
              | POST /alerts
              v
        API Gateway (optional)
              |
              v
      alerting Cloud Function
         |               |
         |               +--> Cloud SQL (read alert config, daily-summary data)
         |
         +--> SMTP relay --> email recipients

Cloud Scheduler (daily summary)
      |
      +--> POST /alerts { "alert_type": "daily_summary" }
```

### Invocation Path

- Without API Gateway:
  the caller invokes the alerting Cloud Function URL directly
- With API Gateway:
  the stable route is `POST /alerts` on the gateway hostname
- The bootstrap now deploys alerting in two phases:
  1. create/update the Cloud Function
  2. create the daily-summary Cloud Scheduler job using the resolved target URL

This avoids Terraform trying to create the scheduler before the function URL exists.

---

## What The Function Handles Today

From [main.py](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/alerting/src/main.py):

- `daily_summary`
- `job_failure`
- `batch_failure`
- `dq_failure`

If any other `alert_type` is sent to the function today, it returns `400`.

Important distinction:

- the control-plane alert config API supports alert types such as `dq_failure_rate`, `no_events`, `lag_threshold`, and `cost_spike`
- the current alerting function does not yet evaluate or emit those alert types on its own

Those alert types are data-model and UI/API ready, but not fully implemented end-to-end in the current function runtime.

---

## Request Formats

### Failure Alert Request

```json
{
  "alert_type": "job_failure",
  "pipeline_id": "abc-123",
  "pipeline_name": "payments-streaming",
  "job_type": "streaming",
  "error_message": "SQS connection timed out after 30s",
  "run_id": "inst-xyz-456",
  "recipients": ["ops@company.com"],
  "notification_groups": ["ops-team"]
}
```

Fields:

- `alert_type`: `job_failure` | `batch_failure` | `dq_failure`
- `pipeline_id`: pipeline UUID
- `pipeline_name`: human-readable pipeline name
- `job_type`: `streaming` | `batch` | `dq`
- `error_message`: alert body text
- `run_id`: optional runtime correlation id
- `recipients`: optional direct email addresses
- `notification_groups`: optional named groups to resolve from DB

Resolution order:

1. direct `recipients` from the request
2. `notification_groups` from the request, resolved via `pipeline_alert_config.notification_groups`
3. fallback lookup from `pipeline_alert_config` for the pipeline and alert type

### Daily Summary Request

```json
{
  "alert_type": "daily_summary"
}
```

The function computes the reporting window automatically:

- `window_end`: today at 09:00 UTC
- `window_start`: previous day at 09:00 UTC

---

## Data Sources

The alerting function reads:

- `pipeline_alert_config`
- `streaming_instance_registry`
- `batch_run_log`
- `dq_run_log`

It is read-only against the metadata database.

---

## Notification Model

### Email

Email is the only active delivery channel in the current function code.

SMTP credentials are read from Secret Manager using the env vars defined in [alerting.tf](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/terraform/alerting.tf):

- `SMTP_HOST_SECRET_ID`
- `SMTP_USER_SECRET_ID`
- `SMTP_PASSWORD_SECRET_ID`
- `ALERT_FROM_EMAIL`

The mailer implementation is in [emailer.py](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/alerting/src/emailer.py).

Current behavior:

- STARTTLS on port `587`
- login is attempted only if both SMTP user and password are present
- recipients are sent in one outbound email per alert execution

### Notification Groups

Notification groups are DB-driven, not hardcoded.

Current source:

- [notification_groups.py](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/alerting/src/notification_groups.py)

Group membership is read from `pipeline_alert_config.notification_groups`, which stores JSON like:

```json
[
  {
    "name": "ops-team",
    "emails": ["ops@example.com", "oncall@example.com"]
  }
]
```

### Slack

The alert config API and schema support a `slack_webhook` field per alert configuration.

Current state:

- `GET /api/v1/pipelines/{pipeline_id}/alerts` returns `slack_webhook`
- `PUT /api/v1/pipelines/{pipeline_id}/alerts` accepts `slack_webhook`
- the DB persists `pipeline_alert_config.slack_webhook`
- the current alerting Cloud Function does not yet post to Slack

So Slack integration is partially implemented:

- configuration storage: yes
- UI/API contract: yes
- runtime delivery: not yet

### Recommended Slack Integration Path

To complete Slack delivery cleanly:

1. add a small Slack sender module in `alerting/src/`
2. for failure alerts, post a concise message with:
   - pipeline name
   - alert type
   - job type
   - run id
   - error message
3. for daily summaries, either:
   - send a compact summary message with top-level counts, or
   - send a link to the email/report destination rather than mirroring full HTML
4. treat Slack failures as non-fatal, the same way email send failures should not break upstream runtimes

Suggested payload shape for Slack messages:

```json
{
  "text": "[ALERT] Job Failure - payments-streaming\nrun_id=inst-xyz-456\nSQS connection timed out after 30s"
}
```

Operational guidance:

- do not store raw Slack webhooks in code or Terraform
- persist them through the alert config API or move them to Secret Manager if you want stronger secret handling
- if the same webhook is reused across many pipelines, consider storing a named Slack destination and referencing it instead of duplicating full URLs

---

## Alert Configuration API

The control plane exposes:

- `GET /api/v1/pipelines/{pipeline_id}/alerts`
- `PUT /api/v1/pipelines/{pipeline_id}/alerts`

The API currently supports:

- `job_failure`
- `daily_summary`
- `dq_failure_rate`
- `no_events`
- `lag_threshold`
- `cost_spike`

A sample config returned by the API may look like:

```json
{
  "alerts": [
    {
      "alert_type": "job_failure",
      "enabled": true,
      "recipients": ["ops@example.com"],
      "notification_groups": [
        { "name": "Data Platform Team", "emails": ["dp-team@example.com"] }
      ],
      "slack_webhook": "https://hooks.slack.com/services/...",
      "threshold": {}
    }
  ]
}
```

Runtime note:

- `job_failure` and `daily_summary` are the most complete current path
- the other types need evaluator/runtime completion before they are truly active

---

## Terraform And Deployment

Alerting infrastructure is defined in [alerting.tf](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/terraform/alerting.tf).

Key variables:

- `deploy_alerting`
- `alerting_function_name`
- `alerting_source_zip_path`
- `alerting_source_object_name`
- `alerting_from_email`
- `alerting_smtp_host_secret_id`
- `alerting_smtp_user_secret_id`
- `alerting_smtp_password_secret_id`
- `alerting_scheduler_cron`
- `alerting_scheduler_enabled`
- `alerting_scheduler_target_uri`

With API Gateway enabled:

- Scheduler target can be the gateway route `/alerts`

Without API Gateway:

- Scheduler target is the direct alerting Cloud Function URL

The bootstrap script now sets scheduler creation up in two phases so the URI is known before the scheduler job is created.

---

## Bootstrap SMTP Input

The bootstrap flow for alerting is in [bootstrap_streaming_control_plane.sh](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/scripts/bootstrap_streaming_control_plane.sh).

You can now provide new SMTP values at runtime.

Supported input paths:

- Gmail App Password
- Google Workspace SMTP Relay
- Custom SMTP Provider

When you choose to create or update SMTP secrets, the script now prompts for:

- SMTP host
- SMTP user / sender address
- SMTP password
- Secret ids to write/update

This means you are no longer limited to reusing old secret ids with old values, and you are no longer forced to use only the baked-in relay host values.

---

## Code Layout

```text
alerting/
  src/
    main.py
    emailer.py
    db.py
    evaluators.py
    notification_groups.py
    templates/
      job_failure.html
      daily_summary.html
```

Primary files:

- [main.py](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/alerting/src/main.py)
- [emailer.py](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/alerting/src/emailer.py)
- [notification_groups.py](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/alerting/src/notification_groups.py)

---

## Current Gaps

- Slack delivery is not yet implemented in the alerting Cloud Function
- advanced alert types in the config API are not yet fully evaluated and dispatched by the runtime
- there is no cooldown, suppression, or deduplication layer yet
- SMTP is the only active transport today
