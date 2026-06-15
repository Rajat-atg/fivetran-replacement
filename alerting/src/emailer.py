import os
import smtplib
import logging
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from google.cloud import secretmanager

logger = logging.getLogger(__name__)


def _get_secret(secret_id: str, project_id: str) -> str:
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(name=name).payload.data.decode("utf-8").strip()


def _smtp_credentials() -> tuple[str, int, str, str]:
    project_id = os.environ["GCP_PROJECT_ID"]

    host_secret = os.environ.get("SMTP_HOST_SECRET_ID", "")
    user_secret = os.environ.get("SMTP_USER_SECRET_ID", "")
    pass_secret = os.environ.get("SMTP_PASSWORD_SECRET_ID", "")

    host = _get_secret(host_secret, project_id) if host_secret else os.environ.get("SMTP_HOST", "smtp-relay.gmail.com")
    port = int(os.environ.get("SMTP_PORT", "587"))
    user = _get_secret(user_secret, project_id) if user_secret else os.environ.get("SMTP_USER", "")
    password = _get_secret(pass_secret, project_id) if pass_secret else os.environ.get("SMTP_PASSWORD", "")

    return host, port, user, password


def send_email(to: list[str], subject: str, html_body: str) -> None:
    """
    Send an HTML email to one or more recipients via SMTP.
    Raises on failure — callers decide whether to swallow the error.
    """
    if not to:
        logger.warning("send_email called with empty recipient list — skipping.")
        return

    from_addr = os.environ.get("ALERT_FROM_EMAIL", "noreply@company.com")
    host, port, user, password = _smtp_credentials()

    msg = MIMEMultipart("alternative")
    msg["Subject"] = subject
    msg["From"]    = from_addr
    msg["To"]      = ", ".join(to)
    # Plain text fallback — shown by clients that don't render HTML.
    # Must be attached before HTML so HTML takes priority.
    plain = "This email contains an HTML report. Please view it in an HTML-capable email client."
    msg.attach(MIMEText(plain, "plain"))
    msg.attach(MIMEText(html_body, "html"))

    with smtplib.SMTP(host, port, timeout=15) as server:
        server.ehlo()
        server.starttls()
        server.ehlo()
        if user and password:
            server.login(user, password)
        server.sendmail(from_addr, to, msg.as_string())

    logger.info("Email sent: subject=%r to=%s", subject, to)
