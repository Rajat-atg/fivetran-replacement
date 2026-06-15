# Alerting SMTP Setup Guide

The alerting Cloud Function sends email via SMTP. This guide covers setup for both environments.

---

## Option A — Gmail App Password (personal / dev / testing)

Use this when the sender address is a personal Gmail or a Google Workspace account you control directly.

### Prerequisites

- A Gmail or Google Workspace account
- **2-Step Verification must be enabled** on that account

### Steps

#### 1. Enable 2-Step Verification (if not already on)

1. Go to [myaccount.google.com/security](https://myaccount.google.com/security)
2. Under "How you sign in to Google", click **2-Step Verification**
3. Follow the prompts to turn it on

#### 2. Generate an App Password

1. Go to [myaccount.google.com/apppasswords](https://myaccount.google.com/apppasswords)
   - If you don't see this page, 2-Step Verification is not active — complete step 1 first
2. In the "App name" field, type any label (e.g. `alerting-cf`) and click **Create**
3. Google shows a **16-character password** (e.g. `abcd efgh ijkl mnop`)
4. Copy it **without spaces** — the actual password is 16 characters with no spaces

#### 3. Store credentials in Secret Manager

```bash
# SMTP host
echo -n "smtp.gmail.com" | gcloud secrets versions add atg-eve-str-alerting-smtp-host \
  --project=atg-event-streaming-platform \
  --data-file=-

# SMTP user — the Gmail address you generated the App Password for
echo -n "you@gmail.com" | gcloud secrets versions add atg-eve-str-alerting-smtp-user \
  --project=atg-event-streaming-platform \
  --data-file=-

# SMTP password — paste the 16-char App Password without spaces
echo -n "abcdefghijklmnop" | gcloud secrets versions add atg-eve-str-alerting-smtp-password \
  --project=atg-event-streaming-platform \
  --data-file=-
```

#### 4. Verify the password length

```bash
gcloud secrets versions access latest \
  --secret=atg-eve-str-alerting-smtp-password \
  --project=atg-event-streaming-platform | wc -c
# Must print 17 (16 characters + newline). Anything else means it was stored incorrectly.
```

### Notes

- If you change your Google account password or toggle 2-Step Verification off and back on, all App Passwords are **automatically revoked** — generate a new one and update the secret
- The CF always reads `versions/latest` from Secret Manager — no redeployment needed after updating a secret version
- The `ALERT_FROM_EMAIL` env var in the CF controls the From address — it should match or be the same account as the SMTP user to avoid delivery issues

---

## Option B — Google Workspace SMTP Relay (production / client)

Use this when sending from an org-owned domain (e.g. `alerts@clientdomain.com`). Requires Google Workspace admin access.

### Prerequisites

- Google Workspace subscription for the sending domain
- Admin access to the Google Workspace Admin Console

### Steps

#### 1. Enable SMTP relay in Google Workspace Admin Console

1. Sign in to [admin.google.com](https://admin.google.com) as a Workspace admin
2. Navigate to **Apps → Google Workspace → Gmail → Routing**
3. Scroll to **SMTP relay service** and click **Configure** (or **Add another rule**)
4. Set the following:
   - **Allowed senders**: `Only addresses in my domains` (recommended) or `Any addresses`
   - **Authentication**: tick **Require SMTP Authentication**
   - **Encryption**: tick **Require TLS encryption**
5. Click **Save**

#### 2. Create a dedicated sender account (recommended)

Create a Google Workspace account specifically for outbound alerts, e.g. `alerts@clientdomain.com`. This keeps alert emails separate from personal inboxes and makes it easy to audit.

#### 3. Generate an App Password for the sender account

Follow the same steps as Option A (steps 1–2) but logged in as the sender account (`alerts@clientdomain.com`).

#### 4. Store credentials in Secret Manager

```bash
# SMTP host — Google Workspace relay
echo -n "smtp-relay.gmail.com" | gcloud secrets versions add atg-eve-str-alerting-smtp-host \
  --project=atg-event-streaming-platform \
  --data-file=-

# SMTP user — the Workspace sender address
echo -n "alerts@clientdomain.com" | gcloud secrets versions add atg-eve-str-alerting-smtp-user \
  --project=atg-event-streaming-platform \
  --data-file=-

# SMTP password — App Password for the sender account
echo -n "abcdefghijklmnop" | gcloud secrets versions add atg-eve-str-alerting-smtp-password \
  --project=atg-event-streaming-platform \
  --data-file=-
```

#### 5. Update ALERT_FROM_EMAIL

The `ALERT_FROM_EMAIL` environment variable on the alerting CF must match the authenticated sender address. Update it by redeploying via option 9 in the bootstrap script with the correct from-email value.

### Notes

- The relay only accepts mail from addresses within your Workspace domain — the SMTP user and `ALERT_FROM_EMAIL` must both be `@clientdomain.com`
- If the Workspace admin has restricted relay to specific IP ranges, Cloud Functions outbound IPs must be allowed — using the VPC connector + Cloud NAT with a static IP is the recommended approach
- App Passwords on Workspace accounts follow the same revocation rules as personal Gmail

---

## Switching between options

To switch from Option A to Option B (or vice versa), update all three secrets with the new values:

```bash
echo -n "<new-host>"     | gcloud secrets versions add atg-eve-str-alerting-smtp-host     --project=atg-event-streaming-platform --data-file=-
echo -n "<new-user>"     | gcloud secrets versions add atg-eve-str-alerting-smtp-user     --project=atg-event-streaming-platform --data-file=-
echo -n "<new-password>" | gcloud secrets versions add atg-eve-str-alerting-smtp-password --project=atg-event-streaming-platform --data-file=-
```

Then redeploy the alerting CF via option 9 to update `ALERT_FROM_EMAIL` if the sender address changed.

---

## Troubleshooting

| Error | Cause | Fix |
|---|---|---|
| `535 5.7.8 Username and Password not accepted` | Wrong password, or 2FA off, or App Password revoked | Regenerate App Password and update the secret |
| `534 5.7.9 Application-specific password required` | Using account password instead of App Password | Generate an App Password at myaccount.google.com/apppasswords |
| `550 5.7.1 Relay access denied` | Workspace relay not enabled or sender not in allowed domain | Enable SMTP relay in Admin Console; verify sender address is in the domain |
| `535` after password change | Changing account password revokes all App Passwords | Generate a new App Password |
| Email delivered to spam | SPF/DKIM not configured for domain | Ask Workspace admin to verify SPF and DKIM records for the sending domain |
