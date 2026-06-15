from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import Optional

import jwt
import psycopg2.extensions
from passlib.context import CryptContext
from app.services.utils import get_secret

_pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

_JWT_ALGORITHM = "HS256"
_JWT_EXPIRY_HOURS = int(os.environ.get("JWT_EXPIRY_HOURS", "24"))

def _jwt_secret() -> str:
    secret_id = os.environ.get("JWT_SECRET_SECRET_ID", "")
    if secret_id:
        gcp_project_id = os.environ.get("BACKEND_GCP_PROJECT_ID", "")
        return get_secret(secret_id, gcp_project_id)
    secret = os.environ.get("JWT_SECRET", "")
    if not secret:
        raise RuntimeError("Neither JWT_SECRET_SECRET_ID nor JWT_SECRET env var is set")
    return secret


def create_access_token(user_id: str, email: str, login_type: str) -> tuple[str, int]:
    """Return (encoded_jwt, expires_in_seconds)."""
    expires_in = _JWT_EXPIRY_HOURS * 3600
    now = datetime.now(timezone.utc)
    payload = {
        "sub": user_id,
        "email": email,
        "login_type": login_type,
        "iat": now,
        "exp": now + timedelta(seconds=expires_in),
    }
    token = jwt.encode(payload, _jwt_secret(), algorithm=_JWT_ALGORITHM)
    return token, expires_in


def decode_access_token(token: str) -> dict:
    """Decode and validate a JWT. Raises jwt.InvalidTokenError on failure."""
    return jwt.decode(token, _jwt_secret(), algorithms=[_JWT_ALGORITHM])

# Columns returned on public-facing responses (no credentials).
_PUBLIC_COLS = (
    "user_id", "login_type", "email", "display_name", "avatar_url",
    "is_active", "last_login_at", "created_at", "updated_at", "okta_policy_id",
)

# All columns — used internally for login verification (includes password_hash / oauth_id).
_FULL_COLS = (
    "user_id", "login_type", "email", "password_hash", "oauth_id",
    "display_name", "avatar_url", "is_active", "last_login_at",
    "created_at", "updated_at", "okta_policy_id",
)


def hash_password(plain: str) -> str:
    return _pwd_context.hash(plain)


def verify_password(plain: str, hashed: str) -> bool:
    return _pwd_context.verify(plain, hashed)


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def _to_public(row) -> dict:
    return dict(zip(_PUBLIC_COLS, row))


def _to_full(row) -> dict:
    return dict(zip(_FULL_COLS, row))


# ---------------------------------------------------------------------------
# Write operations
# ---------------------------------------------------------------------------

def create_password_user(
    conn: psycopg2.extensions.connection,
    email: str,
    password_hash: str,
    display_name: Optional[str] = None,
) -> dict:
    """Insert a new password-based user. Returns public user dict."""
    user_id = str(uuid.uuid4())
    now = _now()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO login_info
              (user_id, login_type, email, password_hash, display_name,
               is_active, created_at, updated_at)
            VALUES (%s, 'password', %s, %s, %s, TRUE, %s, %s)
            RETURNING user_id, login_type, email, display_name, avatar_url,
                      is_active, last_login_at, created_at, updated_at
            """,
            (user_id, email, password_hash, display_name, now, now),
        )
        row = cur.fetchone()
    conn.commit()
    return _to_public(row)


def upsert_oauth_user(
    conn: psycopg2.extensions.connection,
    email: str,
    oauth_id: str,
    display_name: Optional[str] = None,
    avatar_url: Optional[str] = None,
) -> dict:
    """Create or update a Google OAuth user and stamp last_login_at.

    On subsequent logins, display_name and avatar_url are refreshed from
    the OAuth provider profile if provided (COALESCE keeps the existing
    value when the caller passes None).
    """
    now = _now()
    with conn.cursor() as cur:
        # Update path — existing OAuth user.
        cur.execute(
            """
            UPDATE login_info
            SET display_name  = COALESCE(%s, display_name),
                avatar_url    = COALESCE(%s, avatar_url),
                last_login_at = %s,
                updated_at    = %s
            WHERE oauth_id = %s AND login_type = 'google_oauth'
            RETURNING user_id, login_type, email, display_name, avatar_url,
                      is_active, last_login_at, created_at, updated_at
            """,
            (display_name, avatar_url, now, now, oauth_id),
        )
        row = cur.fetchone()

        # Insert path — first OAuth login for this account.
        if row is None:
            user_id = str(uuid.uuid4())
            cur.execute(
                """
                INSERT INTO login_info
                  (user_id, login_type, email, oauth_id, display_name, avatar_url,
                   is_active, last_login_at, created_at, updated_at)
                VALUES (%s, 'google_oauth', %s, %s, %s, %s, TRUE, %s, %s, %s)
                RETURNING user_id, login_type, email, display_name, avatar_url,
                          is_active, last_login_at, created_at, updated_at
                """,
                (user_id, email, oauth_id, display_name, avatar_url, now, now, now),
            )
            row = cur.fetchone()
    conn.commit()
    return _to_public(row)


def upsert_okta_user(
    conn: psycopg2.extensions.connection,
    email: str,
    okta_sub: str,
    display_name: Optional[str] = None,
    okta_policy_id: Optional[str] = None,
) -> dict:
    """Create or update an Okta OIDC user and stamp last_login_at."""
    now = _now()
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE login_info
            SET display_name  = COALESCE(%s, display_name),
                okta_policy_id = COALESCE(%s::uuid, okta_policy_id),
                last_login_at = %s,
                updated_at    = %s
            WHERE oauth_id = %s AND login_type = 'okta'
            RETURNING user_id, login_type, email, display_name, avatar_url,
                      is_active, last_login_at, created_at, updated_at, okta_policy_id::text
            """,
            (display_name, okta_policy_id, now, now, okta_sub),
        )
        row = cur.fetchone()
        if row is None:
            user_id = str(uuid.uuid4())
            cur.execute(
                """
                INSERT INTO login_info
                  (user_id, login_type, email, oauth_id, okta_policy_id, display_name,
                   is_active, last_login_at, created_at, updated_at)
                VALUES (%s, 'okta', %s, %s, %s::uuid, %s, TRUE, %s, %s, %s)
                RETURNING user_id, login_type, email, display_name, avatar_url,
                          is_active, last_login_at, created_at, updated_at, okta_policy_id::text
                """,
                (user_id, email, okta_sub, okta_policy_id, display_name, now, now, now),
            )
            row = cur.fetchone()
    conn.commit()
    return _to_public(row)


def update_last_login(
    conn: psycopg2.extensions.connection,
    user_id: str,
) -> None:
    now = _now()
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE login_info SET last_login_at = %s, updated_at = %s WHERE user_id = %s",
            (now, now, user_id),
        )
    conn.commit()


def update_password(
    conn: psycopg2.extensions.connection,
    user_id: str,
    new_password_hash: str,
) -> None:
    now = _now()
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE login_info
            SET password_hash = %s, updated_at = %s
            WHERE user_id = %s AND login_type = 'password'
            """,
            (new_password_hash, now, user_id),
        )
    conn.commit()


# ---------------------------------------------------------------------------
# Read operations
# ---------------------------------------------------------------------------

def get_user_by_id(
    conn: psycopg2.extensions.connection,
    user_id: str,
) -> Optional[dict]:
    """Return public user dict (no credentials) or None."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT user_id, login_type, email, display_name, avatar_url,
                   is_active, last_login_at, created_at, updated_at, okta_policy_id::text
            FROM login_info WHERE user_id = %s
            """,
            (user_id,),
        )
        row = cur.fetchone()
    return _to_public(row) if row else None


def get_user_by_email_for_auth(
    conn: psycopg2.extensions.connection,
    email: str,
) -> Optional[dict]:
    """Return full dict including password_hash/oauth_id — for login checks only.
    Never expose the return value directly to API callers.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT user_id, login_type, email, password_hash, oauth_id,
                   display_name, avatar_url, is_active, last_login_at,
                   created_at, updated_at, okta_policy_id::text
            FROM login_info WHERE email = %s
            """,
            (email,),
        )
        row = cur.fetchone()
    return _to_full(row) if row else None


def get_user_by_oauth_id_for_auth(
    conn: psycopg2.extensions.connection,
    oauth_id: str,
) -> Optional[dict]:
    """Return full dict for OAuth lookups — for internal use only."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT user_id, login_type, email, password_hash, oauth_id,
                   display_name, avatar_url, is_active, last_login_at,
                   created_at, updated_at, okta_policy_id::text
            FROM login_info WHERE oauth_id = %s
            """,
            (oauth_id,),
        )
        row = cur.fetchone()
    return _to_full(row) if row else None
