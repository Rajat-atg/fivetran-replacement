# Auth & Login Service

Covers the `login_info` database table, the `login_service` module, and the five
HTTP endpoints that handle user registration, login, and account management.

---

## Contents

1. [Overview](#overview)
2. [Database Schema](#database-schema)
3. [Service Layer](#service-layer)
4. [Pydantic Models](#pydantic-models)
5. [API Endpoints](#api-endpoints)
6. [Error Reference](#error-reference)
7. [Environment & Dependencies](#environment--dependencies)

---

## Overview

Two login flows are supported:

| Flow | Identifier | Credential |
|------|-----------|-----------|
| **Password** | email | bcrypt-hashed password |
| **Google OAuth** | email + Google `sub` (oauth_id) | none stored |

A single `login_info` table in the shared PostgreSQL instance stores both.
The `login_type` column and a `CHECK` constraint enforce that the two flows
are mutually exclusive — a password user can never have an `oauth_id` and
vice versa.

### Authentication flow

The frontend never connects to the database. All credential verification
happens inside the backend. After a successful login the backend issues a
short-lived **JWT** that the frontend stores and attaches to every subsequent
request:

```
1. Frontend  →  POST /auth/login  (or /auth/signup, /auth/oauth/google)
2. Backend   →  verifies credentials against DB
3. Backend   →  returns { token, token_type, expires_in, user }
4. Frontend  →  stores token (memory or localStorage)
5. Frontend  →  subsequent requests include header:
                  Authorization: Bearer <token>
6. Backend   →  validates JWT signature + expiry (no DB hit)
7. Backend   →  serves or rejects the request
```

The JWT is signed with `HS256` using `JWT_SECRET` (set at runtime). It
carries `sub` (user_id), `email`, `login_type`, `iat`, and `exp`. Because
the signature is verified cryptographically, the backend never needs to
query the database to authenticate a request.

The five API endpoints sit under two prefixes:

```
POST   /api/v1/auth/signup                 create a password account  → returns token
POST   /api/v1/auth/login                  verify email + password    → returns token
POST   /api/v1/auth/oauth/google           create/update OAuth user   → returns token

GET    /api/v1/users/{user_id}             fetch profile  [requires valid JWT]
PATCH  /api/v1/users/{user_id}/password    change password [requires JWT, own account only]
```

---

## Database Schema

**File:** `ui/backend/schema/control_plane_data_plane.sql`

```sql
CREATE TABLE IF NOT EXISTS login_info (
  user_id       UUID        PRIMARY KEY,
  login_type    TEXT        NOT NULL CHECK (login_type IN ('password', 'google_oauth')),
  email         TEXT        NOT NULL,
  password_hash TEXT,                         -- NULL for OAuth users
  oauth_id      TEXT,                         -- NULL for password users (Google sub)
  display_name  TEXT,
  avatar_url    TEXT,                         -- populated from Google OAuth profile
  is_active     BOOLEAN     NOT NULL DEFAULT TRUE,
  last_login_at TIMESTAMP,
  created_at    TIMESTAMP   NOT NULL,
  updated_at    TIMESTAMP   NOT NULL,

  CONSTRAINT chk_login_type_fields CHECK (
    (login_type = 'password'     AND password_hash IS NOT NULL AND oauth_id IS NULL) OR
    (login_type = 'google_oauth' AND oauth_id      IS NOT NULL AND password_hash IS NULL)
  )
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_login_info_email
  ON login_info (email);

CREATE UNIQUE INDEX IF NOT EXISTS ux_login_info_oauth_id
  ON login_info (oauth_id) WHERE oauth_id IS NOT NULL;
```

### Column reference

| Column | Type | Nullable | Description |
|--------|------|----------|-------------|
| `user_id` | UUID | No | Primary key. Generated in Python via `uuid.uuid4()`. |
| `login_type` | TEXT | No | `'password'` or `'google_oauth'`. |
| `email` | TEXT | No | Must be unique across all users regardless of login type. |
| `password_hash` | TEXT | Yes | bcrypt hash (passlib). Present only when `login_type = 'password'`. |
| `oauth_id` | TEXT | Yes | Google `sub` claim — the stable, unique identifier Google assigns to each user. Present only when `login_type = 'google_oauth'`. |
| `display_name` | TEXT | Yes | User's display name. Set at signup or pulled from the OAuth profile. |
| `avatar_url` | TEXT | Yes | Profile picture URL. Populated from Google OAuth, null for password users unless set separately. |
| `is_active` | BOOLEAN | No | Soft-disable flag. Disabled users (`false`) are rejected at login. |
| `last_login_at` | TIMESTAMP | Yes | UTC timestamp of the last successful login. Updated on every login. |
| `created_at` | TIMESTAMP | No | UTC timestamp of account creation. |
| `updated_at` | TIMESTAMP | No | UTC timestamp of the last modification. |

### Indexes

| Index | Columns | Notes |
|-------|---------|-------|
| `ux_login_info_email` | `email` | Enforces global email uniqueness. |
| `ux_login_info_oauth_id` | `oauth_id WHERE oauth_id IS NOT NULL` | Partial index — only OAuth rows have an `oauth_id`. Prevents the same Google account being registered twice. |

---

## Service Layer

**File:** `ui/backend/app/services/login_service.py`

All functions accept a `psycopg2` connection as their first argument,
matching the rest of the codebase. Functions that write data commit the
transaction before returning.

### JWT helpers

```python
create_access_token(user_id, email, login_type) -> tuple[str, int]
```
Returns `(encoded_jwt, expires_in_seconds)`. Reads `JWT_SECRET` and
`JWT_EXPIRY_HOURS` (default 24) from environment. Raises `RuntimeError` if
`JWT_SECRET` is not set.

---

```python
decode_access_token(token: str) -> dict
```
Decodes and validates a JWT. Raises `jwt.InvalidTokenError` (or
`jwt.ExpiredSignatureError`) on failure — callers should catch these and
return `HTTP 401`.

Decoded payload keys:

| Key | Description |
|-----|-------------|
| `sub` | `user_id` (UUID string) |
| `email` | User's email |
| `login_type` | `"password"` or `"google_oauth"` |
| `iat` | Issued-at timestamp |
| `exp` | Expiry timestamp |

---

### FastAPI dependency

```python
get_current_user(token: str = Depends(_bearer_token)) -> dict
```
Inject into any endpoint that requires authentication:

```python
@app.get("/api/v1/something")
def my_endpoint(current_user: dict = Depends(get_current_user)):
    user_id = current_user["sub"]
    ...
```

If only the gate matters and the payload is not needed, use `_`:

```python
def my_endpoint(_: dict = Depends(get_current_user)):
```

Returns `HTTP 401` with `"Token expired"` or `"Invalid token"` if the JWT
fails validation. Returns `HTTP 401` with `"Invalid Authorization header"` if
the header is missing or not in `Bearer <token>` form.

---

### Password helpers

```python
hash_password(plain: str) -> str
```
Returns a bcrypt hash using passlib's `CryptContext`. Safe to store directly
in `password_hash`.

```python
verify_password(plain: str, hashed: str) -> bool
```
Returns `True` when `plain` matches the stored bcrypt hash. Used during login.
Timing-safe — passlib handles the constant-time comparison internally.

---

### Write functions

```python
create_password_user(
    conn, email, password_hash, display_name=None
) -> dict
```
Inserts a new `login_type = 'password'` row. `user_id` is generated here.
Raises `psycopg2.IntegrityError` if `email` already exists — callers should
check first with `get_user_by_email_for_auth` and return HTTP 409 before
reaching this.

Returns a **public** dict (no `password_hash`, no `oauth_id`).

---

```python
upsert_oauth_user(
    conn, email, oauth_id, display_name=None, avatar_url=None
) -> dict
```
Handles both first-time OAuth login (INSERT) and subsequent logins (UPDATE).

- **UPDATE path** — finds the row by `oauth_id` and updates
  `display_name`, `avatar_url` (via `COALESCE`, so passing `None` keeps the
  existing value), `last_login_at`, and `updated_at`.
- **INSERT path** — creates a new `login_type = 'google_oauth'` row when no
  match is found by `oauth_id`.

Returns a **public** dict.

---

```python
update_last_login(conn, user_id: str) -> None
```
Sets `last_login_at = NOW()` and `updated_at = NOW()` for the given user.
Called automatically during `POST /auth/login` and inside `upsert_oauth_user`.

---

```python
update_password(conn, user_id: str, new_password_hash: str) -> None
```
Replaces `password_hash` for a `login_type = 'password'` row. The `WHERE`
clause includes `login_type = 'password'` as a safety guard so the update
silently no-ops on OAuth users (endpoint layer rejects them with HTTP 400
before this is reached).

---

### Read functions

```python
get_user_by_id(conn, user_id: str) -> dict | None
```
Returns a public dict (no credentials) for a given `user_id`, or `None`.
Safe to pass directly to API response serialisation.

---

```python
get_user_by_email_for_auth(conn, email: str) -> dict | None
```
Returns a **full** dict including `password_hash` and `oauth_id`. The
`_for_auth` suffix signals that this function is for internal authentication
logic only. **Never** return its output directly to an API caller.

---

```python
get_user_by_oauth_id_for_auth(conn, oauth_id: str) -> dict | None
```
Returns a **full** dict for an OAuth lookup. Same usage rules as
`get_user_by_email_for_auth`.

---

## Pydantic Models

**File:** `ui/backend/app/models.py`

### Request models

#### `SignupRequest`
```json
{
  "email": "alice@example.com",
  "password": "s3cr3t!",
  "display_name": "Alice"          // optional
}
```

#### `LoginRequest`
```json
{
  "email": "alice@example.com",
  "password": "s3cr3t!"
}
```

#### `OAuthLoginRequest`
```json
{
  "email": "alice@example.com",
  "oauth_id": "109837462910384756",   // Google sub claim
  "display_name": "Alice",            // optional
  "avatar_url": "https://..."         // optional
}
```

#### `UpdatePasswordRequest`
```json
{
  "new_password": "n3wP@ss!"
}
```

### Response models

#### `AuthResponse`

Returned by `/auth/signup`, `/auth/login`, and `/auth/oauth/google`.

| Field | Type | Description |
|-------|------|-------------|
| `token` | string | Signed JWT — include in `Authorization: Bearer <token>` on all subsequent requests |
| `token_type` | string | Always `"bearer"` |
| `expires_in` | integer | Seconds until the token expires (default 86400 = 24 h) |
| `user` | `LoginInfoResponse` | Public user profile |

#### `LoginInfoResponse`

Embedded in `AuthResponse` and returned standalone by `GET /users/{user_id}`.
**Never includes `password_hash` or `oauth_id`.**

| Field | Type | Notes |
|-------|------|-------|
| `user_id` | string (UUID) | Primary key |
| `login_type` | string | `"password"` or `"google_oauth"` |
| `email` | string | |
| `display_name` | string \| null | |
| `avatar_url` | string \| null | |
| `is_active` | boolean | |
| `last_login_at` | datetime \| null | UTC, null until first login for password users |
| `created_at` | datetime | UTC |
| `updated_at` | datetime | UTC |

---

## API Endpoints

Base path: `/api/v1`

All endpoints require a configured database connection. If the backend has no
DB env vars set, they return `503 Service Unavailable`.

---

### `POST /auth/signup`

Create a new password-based account.

**Request body:** `SignupRequest`

**Success:** `200` with `AuthResponse`

**Errors:**

| Status | Condition |
|--------|-----------|
| 409 | Email already registered (any login type) |
| 503 | DB not configured |
| 500 | Unexpected server error |

**Example:**
```bash
curl -X POST http://localhost:8080/api/v1/auth/signup \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"s3cr3t!","display_name":"Alice"}'
```

```json
{
  "user_id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "login_type": "password",
  "email": "alice@example.com",
  "display_name": "Alice",
  "avatar_url": null,
  "is_active": true,
  "last_login_at": null,
  "created_at": "2025-03-16T10:00:00",
  "updated_at": "2025-03-16T10:00:00"
}
```

---

### `POST /auth/login`

Authenticate a password-based user.

**Request body:** `LoginRequest`

**Success:** `200` with `AuthResponse`. `last_login_at` is updated before
the response is returned.

**Errors:**

| Status | Condition |
|--------|-----------|
| 401 | Email not found, account is an OAuth account, or password incorrect |
| 403 | Account is disabled (`is_active = false`) |
| 503 | DB not configured |
| 500 | Unexpected server error |

Note: both "email not found" and "wrong password" return `401` with the same
`"Invalid credentials"` message — this avoids leaking whether an email is
registered.

**Example:**
```bash
curl -X POST http://localhost:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"s3cr3t!"}'
```

---

### `POST /auth/oauth/google`

Create or update a Google OAuth account.

Call this endpoint after completing the Google OAuth flow on the frontend.
Pass the user info returned by Google's userinfo endpoint.

**Request body:** `OAuthLoginRequest`

**Success:** `200` with `AuthResponse`.

Behaviour:
- If `oauth_id` exists in the DB → updates `display_name`, `avatar_url`,
  `last_login_at`.
- If `oauth_id` does not exist → creates a new `login_type = 'google_oauth'`
  row.

`display_name` and `avatar_url` use `COALESCE`, so passing `null` preserves
the stored value (useful when Google doesn't return a profile picture).

**Errors:**

| Status | Condition |
|--------|-----------|
| 503 | DB not configured |
| 500 | Unexpected server error (e.g. duplicate email from a different OAuth account) |

**Example:**
```bash
curl -X POST http://localhost:8080/api/v1/auth/oauth/google \
  -H "Content-Type: application/json" \
  -d '{
    "email": "alice@gmail.com",
    "oauth_id": "109837462910384756",
    "display_name": "Alice Smith",
    "avatar_url": "https://lh3.googleusercontent.com/..."
  }'
```

---

### `GET /users/{user_id}`

Fetch a user's public profile by `user_id`.

**Path parameter:** `user_id` — UUID string

**Success:** `200` with `LoginInfoResponse`

**Errors:**

| Status | Condition |
|--------|-----------|
| 404 | No user with that `user_id` |
| 503 | DB not configured |
| 500 | Unexpected server error |

**Example:**
```bash
curl http://localhost:8080/api/v1/users/3fa85f64-5717-4562-b3fc-2c963f66afa6
```

---

### `PATCH /users/{user_id}/password`

Change the password for a password-based account.

**Path parameter:** `user_id` — UUID string

**Request body:** `UpdatePasswordRequest`

**Success:** `200`
```json
{ "ok": true }
```

**Errors:**

| Status | Condition |
|--------|-----------|
| 400 | Account is an OAuth account (`login_type = 'google_oauth'`) |
| 404 | No user with that `user_id` |
| 503 | DB not configured |
| 500 | Unexpected server error |

Note: this endpoint does not verify the current password. Add an
authentication/authorisation layer (e.g. JWT middleware) before exposing this
to untrusted callers.

**Example:**
```bash
curl -X PATCH \
  http://localhost:8080/api/v1/users/3fa85f64-5717-4562-b3fc-2c963f66afa6/password \
  -H "Content-Type: application/json" \
  -d '{"new_password":"n3wP@ss!"}'
```

---

## Error Reference

| HTTP Status | Meaning |
|-------------|---------|
| 200 | OK |
| 409 | Conflict — email already registered |
| 401 | Unauthenticated — wrong credentials |
| 403 | Forbidden — account disabled |
| 400 | Bad request — e.g. trying to change password on an OAuth account |
| 404 | Not found — unknown `user_id` |
| 503 | Service unavailable — DB connection not configured |
| 500 | Internal server error — inspect backend logs |

---

## Environment & Dependencies

### Python dependency

`passlib[bcrypt]==1.7.4` is required for password hashing. It is listed in
`ui/backend/requirements.txt` and installed during the Docker image build.

### JWT environment variables

Set on the **backend** container at runtime. The frontend never sees these.

| Variable | Default | Description |
|----------|---------|-------------|
| `JWT_SECRET` | — | **Required.** Secret key used to sign and verify tokens. Use a long random string (≥ 32 chars). Never commit this value. |
| `JWT_EXPIRY_HOURS` | `24` | Token lifetime in hours. Baked into the Dockerfile as a default; override at runtime. |

Generate a suitable secret:
```bash
openssl rand -hex 32
```

In Cloud Run, set `JWT_SECRET` as a Secret Manager secret and mount it as an
env var (same pattern as DB credentials in `control_plane.tf`).

### Database connection

The **frontend** (React/Nginx) never connects to the database. Only the
**backend** container needs DB credentials, injected at runtime via:

| Variable | Used when |
|----------|-----------|
| `DB_HOST` | Direct connection (local / Docker) |
| `DB_NAME` | Direct connection |
| `DB_USER` | Direct connection |
| `DB_PASSWORD` | Direct connection |
| `DB_HOST_SECRET_ID` | Production — backend reads from GCP Secret Manager |
| `DB_NAME_SECRET_ID` | Production |
| `DB_USER_SECRET_ID` | Production |
| `DB_PASSWORD_SECRET_ID` | Production |

In production these are set automatically by Terraform (`terraform/control_plane.tf`
and `secrets.tf`). The `*_SECRET_ID` vars point to the secrets populated by
`google_secret_manager_secret_version` resources in `secrets.tf`.

The `login_info` table is created by applying the schema SQL:
```
POST /api/v1/schema/apply
```
or by running it directly against the database. The schema is idempotent
(`CREATE TABLE IF NOT EXISTS`, `CREATE UNIQUE INDEX IF NOT EXISTS`), so it is
safe to apply repeatedly.
