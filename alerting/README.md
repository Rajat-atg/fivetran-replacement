# Alerting Cloud Function

A Google Cloud Function (HTTP trigger) that handles **all pipeline alert notifications** — sending both **Email** and **Slack** messages for 8 distinct alert types.

---

## Alert Types Covered

| # | `alert_type` | Email | Slack | Description |
|---|---|:---:|:---:|---|
| 1 | `job_failure` | ✅ | ✅ | General pipeline job failure |
| 2 | `batch_failure` | ✅ | ✅ | Batch pipeline run failed |
| 3 | `stream_failure` | ✅ | ✅ | Streaming pipeline failed |
| 4 | `dq_failure_rate` | ✅ | ✅ | Data quality pass-rate dropped below threshold |
| 5 | `no_events` | ✅ | ✅ | Pipeline received no events in expected window |
| 6 | `lag_threshold` | ✅ | ✅ | Consumer lag exceeded configured threshold |
| 7 | `cost_spike` | ✅ | ✅ | Pipeline cost spiked beyond baseline |
| 8 | `daily_summary` | ✅ | ✅ | Daily rollup of all streaming, batch & DQ metrics |

---

## Project Structure

```
alerting/
├── requirements.txt           # Top-level pip requirements
└── src/
    ├── main.py                # Cloud Function entrypoint — routes all alert types
    ├── emailer.py             # SMTP email sender
    ├── slack_sender.py        # Slack Incoming Webhook sender (Block Kit formatted)
    ├── evaluators.py          # DB queries for daily_summary (streaming, batch, DQ)
    ├── notification_groups.py # Resolves recipients from payload / DB groups
    ├── db.py                  # PostgreSQL connection helper
    ├── requirements.txt       # Runtime pip requirements
    ├── .env                   # Local environment variables (not committed)
    ├── .env.example           # Template for .env
    └── templates/             # HTML email templates (one per alert type)
        ├── job_failure.html
        ├── batch_failure.html
        ├── stream_failure.html
        ├── dq_failure_rate.html
        ├── no_events.html
        ├── lag_threshold.html
        ├── cost_spike.html
        └── daily_summary.html
```

---

## Local Setup

### 1. Create virtual environment & install dependencies

```bash
cd alerting/src
python -m venv ../venv
..\venv\Scripts\activate        # Windows
# source ../venv/bin/activate   # macOS/Linux

pip install -r requirements.txt
```

### 2. Configure environment variables

Copy the example file and fill in your values:

```bash
cp .env.example .env
```

Key variables in `.env`:

```ini
# Email (SMTP)
ALERT_FROM_EMAIL=you@example.com
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USER=you@example.com
SMTP_PASSWORD=your-app-password

# PostgreSQL (for recipient & webhook lookup)
PG_HOST=your-db-host
PG_DB=atg_eve_str_db
PG_USER=atg_eve_str_user
PG_PASSWORD=your-db-password

# Optional: GCP Secret Manager
# GCP_PROJECT_ID=your-gcp-project
# SMTP_PASSWORD_SECRET_ID=smtp-password-secret
# PG_PASSWORD_SECRET_ID=pg-password-secret
```

### 3. Start the Cloud Function locally

```bash
cd alerting/src
functions-framework --target main --port 8080
```

---

## How Notifications Are Routed

### Email Recipients
Resolved in priority order:
1. `recipients` field in the JSON payload (array of email strings)
2. `notification_groups` field in the JSON payload (group names → DB lookup)
3. `pipeline_alert_config` table in DB — matched on `pipeline_id` + `alert_type`

### Slack Webhook
Resolved in priority order:
1. `slack_webhook` field in the JSON payload
2. `pipeline_alert_config` table in DB — matched on `pipeline_id` + `alert_type`

### DB Table: `pipeline_alert_config`

| Column | Type | Description |
|--------|------|-------------|
| `pipeline_id` | text | Pipeline identifier |
| `alert_type` | text | One of the 8 alert types above |
| `enabled` | boolean | Must be `TRUE` for the row to be used |
| `recipients` | jsonb | `["email1@x.com", "email2@x.com"]` |
| `notification_groups` | jsonb | `[{"emails": ["a@x.com"]}]` |
| `slack_webhook` | text | Full Slack Incoming Webhook URL |

---

## Testing Each Alert (One by One)

Run the function locally first (`functions-framework --target main --port 8080`), then use the curl commands below.  
Replace `you@example.com` and the Slack webhook URL with real values.

### 1. `job_failure`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "job_failure",
    "pipeline_id": "pipe-001",
    "pipeline_name": "Orders Feed",
    "job_type": "streaming",
    "run_id": "run-001",
    "error_message": "NullPointerException at row 42",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 2. `batch_failure`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "batch_failure",
    "pipeline_id": "batch-001",
    "pipeline_name": "Daily Batch Job",
    "job_type": "batch",
    "run_id": "run-002",
    "error_message": "DB connection timeout after 30s",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 3. `stream_failure`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "stream_failure",
    "pipeline_id": "stream-001",
    "pipeline_name": "Kafka Consumer",
    "job_type": "streaming",
    "run_id": "run-003",
    "error_message": "Kafka broker unreachable at broker:9092",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 4. `dq_failure_rate`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "dq_failure_rate",
    "pipeline_id": "pipe-001",
    "pipeline_name": "Orders Feed",
    "job_type": "dq",
    "run_id": "run-004",
    "error_message": "Pass rate dropped to 82% — threshold is 95%",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 5. `no_events`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "no_events",
    "pipeline_id": "pipe-001",
    "pipeline_name": "Orders Feed",
    "job_type": "streaming",
    "run_id": "run-005",
    "error_message": "No events received in the last 30 minutes",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 6. `lag_threshold`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "lag_threshold",
    "pipeline_id": "pipe-001",
    "pipeline_name": "Orders Feed",
    "job_type": "streaming",
    "run_id": "run-006",
    "error_message": "Consumer lag: 150,000 messages (threshold: 10,000)",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 7. `cost_spike`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{
    "alert_type": "cost_spike",
    "pipeline_id": "pipe-001",
    "pipeline_name": "Orders Feed",
    "job_type": "streaming",
    "run_id": "run-007",
    "error_message": "Estimated cost $45.20 vs baseline $5.00 (+804%)",
    "recipients": ["you@example.com"],
    "slack_webhook": "https://hooks.slack.com/services/XXX/YYY/ZZZ"
  }'
```

### 8. `daily_summary`
```bash
curl -X POST http://localhost:8080 \
  -H "Content-Type: application/json" \
  -d '{"alert_type": "daily_summary"}'
```
> Recipients for `daily_summary` are resolved from `pipeline_alert_config` where `alert_type = 'daily_summary'` and `enabled = TRUE`. Slack notifications are sent per-pipeline if a webhook is configured for that pipeline.

---

## Email Template Colour Reference

| Alert Type | Header Colour | Meaning |
|-----------|--------------|---------|
| `job_failure` | 🔴 `#c0392b` | Critical failure |
| `batch_failure` | 🔴 `#c0392b` | Critical failure |
| `stream_failure` | 🔵 `#2471a3` | Streaming-specific |
| `dq_failure_rate` | 🟡 `#d4800a` | Data quality warning |
| `no_events` | 🟣 `#6c3483` | Silence / missing data |
| `lag_threshold` | 🔵 `#1a5276` | Throughput / lag |
| `cost_spike` | 🟢 `#1e8449` | Cost / budget |
| `daily_summary` | ⚫ `#2c3e50` | Informational rollup |

---

## Slack Block Kit

All Slack messages use **Block Kit** formatting with:
- **Header** — alert emoji + bold alert title
- **Fields** — Pipeline, Job Type, Run ID, Alert Type
- **Error Details** — monospace code block (truncated at 500 chars)
- **Footer** — timestamp from ATG Event Streaming Platform

### Slack Emoji per Alert Type

| Alert Type | Emoji |
|-----------|-------|
| `job_failure` | 🔴 `:red_circle:` |
| `batch_failure` | ⚠️ `:warning:` |
| `stream_failure` | 🔵 `:large_blue_circle:` |
| `dq_failure_rate` | 🟡 `:large_yellow_circle:` |
| `no_events` | 🔔 `:bell:` |
| `lag_threshold` | 🕒 `:clock3:` |
| `cost_spike` | 💸 `:money_with_wings:` |
| `daily_summary` | 📅 `:calendar:` |

---

## Deployment

Deploy to Google Cloud Functions:

```bash
gcloud functions deploy alerting-cf \
  --gen2 \
  --runtime python311 \
  --trigger-http \
  --entry-point main \
  --source alerting/src \
  --region us-central1 \
  --set-env-vars GCP_PROJECT_ID=your-project-id \
  --allow-unauthenticated
```

---

## Dependencies

```
functions-framework==3.*
psycopg2-binary==2.9.*
google-cloud-secret-manager==2.*
requests>=2.31
python-dotenv>=1.0
```

## we can run locally alert folder 

inside Src folder we can able to run

python -m functions_framework --target main --debug --port 8081