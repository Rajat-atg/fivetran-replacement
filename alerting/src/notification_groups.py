"""Notification group resolver — DB-driven.

Group membership is stored in ``pipeline_alert_config.notification_groups``
as a JSONB array of ``{"name": "<group>", "emails": ["addr@example.com", ...]}``
objects.  This module resolves named groups to email lists by reading that
column instead of a hardcoded dictionary.

Callers that only have inline email addresses (no named groups) can use
``resolve_recipients`` without a DB connection — the ``conn`` parameter is
optional and only needed when ``notification_groups`` is non-empty.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


def _emails_from_group_objects(
    group_names: list[str],
    pipeline_id: str,
    alert_type: str,
    conn: Any,
) -> list[str]:
    """Look up emails for named groups from pipeline_alert_config (DB).

    ``pipeline_alert_config.notification_groups`` stores a JSONB array of
    ``{"name": "...", "emails": ["addr@example.com"]}`` objects per pipeline.
    """
    if not group_names or not conn:
        return []
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT jsonb_array_elements_text(
                           jsonb_array_elements(notification_groups) -> 'emails'
                       ) AS email
                FROM   pipeline_alert_config
                WHERE  pipeline_id = %s
                  AND  alert_type  = %s
                  AND  enabled     = TRUE
                """,
                (pipeline_id, alert_type),
            )
            all_emails = [row[0] for row in cur.fetchall() if row[0]]

        # Filter to only the requested group names.
        # To do this we need the group name alongside the emails; re-query with
        # group name filter.
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    grp->>'name'                                          AS group_name,
                    jsonb_array_elements_text(grp->'emails')              AS email
                FROM   pipeline_alert_config,
                       jsonb_array_elements(notification_groups) AS grp
                WHERE  pipeline_id = %s
                  AND  alert_type  = %s
                  AND  enabled     = TRUE
                  AND  grp->>'name' = ANY(%s)
                """,
                (pipeline_id, alert_type, group_names),
            )
            return [row[1] for row in cur.fetchall() if row[1]]
    except Exception as exc:  # noqa: BLE001
        logger.warning(
            "Could not resolve notification groups from DB "
            "(pipeline_id=%s alert_type=%s): %s",
            pipeline_id, alert_type, exc,
        )
        return []


def resolve_recipients(
    recipients: list[str] | None,
    notification_groups: list[str] | None,
    pipeline_id: str = "",
    alert_type: str = "",
    conn: Any = None,
) -> list[str]:
    """Return a deduplicated flat list of email addresses.

    Parameters
    ----------
    recipients:
        Direct email addresses from the alert payload.
    notification_groups:
        Named groups whose membership should be resolved from
        ``pipeline_alert_config``.  Requires ``pipeline_id``, ``alert_type``,
        and a live ``conn`` to be effective.
    pipeline_id:
        Pipeline UUID — needed only when ``notification_groups`` is non-empty.
    alert_type:
        Alert type string — needed only when ``notification_groups`` is non-empty.
    conn:
        Open psycopg2 connection — needed only when ``notification_groups`` is
        non-empty.
    """
    emails: set[str] = set()

    for email in (recipients or []):
        if email:
            emails.add(email.strip())

    if notification_groups:
        for email in _emails_from_group_objects(
            list(notification_groups), pipeline_id, alert_type, conn
        ):
            if email:
                emails.add(email.strip())

    return sorted(emails)
