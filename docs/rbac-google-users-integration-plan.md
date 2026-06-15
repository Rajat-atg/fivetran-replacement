# SCIM + Google Directory API — Group-Based RBAC for Google Users

> **What this document covers:** Two connected pieces:
> 1. **SCIM provisioning** — Okta groups are synced to Google Workspace automatically
> 2. **Directory API at login** — when a Google user logs in, the backend fetches their Google Workspace group membership and runs the same DB-based role check that Okta users go through
>
> The end result: Google users get the same `admin` / `editor` / `viewer` role resolution as Okta users, driven by the same `okta_group_policy` table, with no duplicate logic and no GCP IAM changes required.

---

## How the Two Pieces Fit Together

```
SCIM (one-time setup, runs continuously in background)
─────────────────────────────────────────────────────
Okta Admin Console
  You manage groups and members here — one place only
        │
        │  SCIM (real-time, automatic)
        ▼
Google Workspace
  Groups appear here automatically, matching Okta exactly
  e.g. ext-fr-platform-admin@yourcompany.com


Directory API (runs at every Google login)
──────────────────────────────────────────
Google User logs in via OAuth
        │
        │  backend calls Directory API with user's email
        ▼
Google Workspace Directory
  Returns: which groups this user belongs to
        │
        │  same as Okta groups[] claim
        ▼
okta_group_policy table (your DB)
  SELECT role WHERE okta_group_name IN (user's groups)
        │
        ▼
Role resolved → embedded in platform JWT
  admin | editor | viewer
```

Because SCIM keeps Okta and Google Workspace groups in sync, the groups the Directory API returns for a Google user will always match what Okta would have put in the `groups[]` claim — they are the same groups, just read from a different source.

---

## Part 1 — SCIM: Syncing Okta Groups to Google Workspace

This is a one-time admin console configuration. No code changes required.

### Prerequisites

| What | Where |
|---|---|
| Okta Admin Console access | `yourcompany.okta.com/admin` |
| Google Workspace Admin access | `admin.google.com` |
| GCP project access (for service account) | `console.cloud.google.com` |

---

### Step 1 — Create a Google Workspace Service Account for Okta

Okta needs a service account that has permission to create and manage groups in Google Workspace on its behalf.

1. Go to [GCP Console](https://console.cloud.google.com) → **IAM & Admin → Service Accounts**
2. Click **Create Service Account**
   - Name: `okta-scim-provisioner`
   - Description: `Used by Okta to sync groups to Google Workspace`
3. Click **Create and Continue** — skip role assignment — click **Done**
4. Click into the service account → **Keys tab → Add Key → Create new key → JSON**
5. Download the JSON key file and store it securely
6. Note the service account email: `okta-scim-provisioner@your-project.iam.gserviceaccount.com`

---

### Step 2 — Grant Domain-Wide Delegation

The service account needs permission to act on behalf of your Google Workspace domain.

**In GCP Console:**
1. Click into your service account → **Advanced Settings**
2. Find **Domain-wide delegation** → click **Enable G Suite Domain-wide Delegation**
3. Note the **Client ID** (numeric, e.g. `112233445566778899`)

**In Google Workspace Admin Console (`admin.google.com`):**
1. Navigate to **Security → Access and data control → API controls**
2. Click **Manage Domain Wide Delegation → Add new**
3. Enter:
   - Client ID: the numeric ID from above
   - OAuth scopes:
     ```
     https://www.googleapis.com/auth/admin.directory.group
     https://www.googleapis.com/auth/admin.directory.group.member
     https://www.googleapis.com/auth/admin.directory.user
     ```
4. Click **Authorize**

---

### Step 3 — Add Google Workspace as a Provisioning App in Okta

1. Go to **Okta Admin Console → Applications → Browse App Catalog**
2. Search for **Google Workspace** → click **Add Integration**
3. In the setup wizard → **Provisioning tab** → click **Configure API Integration**
4. Upload the JSON key file from Step 1
5. Enter your Google Workspace admin email
6. Click **Test API Credentials** — confirm green success
7. Click **Save**

---

### Step 4 — Enable Group Push in Okta

1. In the Google Workspace app in Okta → go to the **Push Groups** tab
2. Click **Push Groups → Find groups by name**
3. Search for your platform groups (e.g. `ext-fr-platform-`)
4. For each group:
   - Select the group
   - Choose **Create Group** (or **Link Group** if it already exists in Google Workspace)
5. Click **Save**

Okta immediately pushes the selected groups to Google Workspace. Verify by going to `admin.google.com` → **Directory → Groups** — your groups should appear.

---

### Step 5 — Verify SCIM Sync

Test that group membership propagates end-to-end before moving on.

**Test — group sync is working:**
1. Add a test user to `ext-fr-platform-editors` in Okta
2. Wait ~1 minute
3. Go to Google Workspace Admin → Groups → `ext-fr-platform-editors@yourcompany.com`
4. Confirm the test user appears as a member

**Test — removal propagates:**
1. Remove the test user from the group in Okta
2. Wait ~1 minute
3. Confirm they are removed from the Google Workspace group

Once this is working, SCIM runs continuously with no further action. Group membership managed in Okta is always reflected in Google Workspace automatically.

---

## Part 2 — Directory API: Reading Groups at Google Login

Now that groups exist in Google Workspace and stay in sync with Okta, the backend can read a Google user's group membership at login time — exactly like reading the `groups[]` claim from an Okta ID token.

### How It Replaces the Okta Groups Claim

| Okta login | Google login |
|---|---|
| ID token contains `groups: ["ext-fr-platform-admin", ...]` | ID token contains no groups |
| Backend reads `groups[]` from token | Backend calls Directory API with user's email |
| `_resolve_okta_role(conn, groups)` | `_resolve_okta_role(conn, groups)` — same call |
| Role embedded in platform JWT | Role embedded in platform JWT — same result |

The `_resolve_okta_role` function and the `okta_group_policy` table are completely unchanged. The only difference is where the group list comes from.

---

### Step 1 — Extend Service Account Scopes for Read Access

The `okta-scim-provisioner` service account from Part 1 already has domain-wide delegation. You only need to add one more read-only scope for the Directory API lookup.

In Google Workspace Admin → **Security → API controls → Domain Wide Delegation**, find your existing entry for `okta-scim-provisioner` and add:

```
https://www.googleapis.com/auth/admin.directory.group.member.readonly
```

> **Why read-only?** SCIM uses write scopes to manage groups. The login-time lookup only needs to read which groups a user belongs to. Using the narrowest scope is good practice.

Alternatively, if you prefer a dedicated service account for this purpose (recommended for separation of concerns):

1. Create a new service account: `platform-directory-reader`
2. Enable domain-wide delegation on it
3. Authorize it in Google Workspace Admin with only the read-only scope above

---

### Step 2 — Install the Google Client Library

```bash
pip install google-auth google-api-python-client
```

---

### Step 3 — Add `_get_google_groups` Helper

Add this helper near your other auth helpers in `main.py` (around the `_resolve_okta_role` section):

```python
from google.oauth2 import service_account
from googleapiclient.discovery import build

_GOOGLE_SA_KEY_PATH = os.environ.get("GOOGLE_SA_KEY_PATH", "/secrets/google-sa-key.json")
_GOOGLE_ADMIN_EMAIL = os.environ.get("GOOGLE_ADMIN_EMAIL", "admin@yourcompany.com")

def _get_google_groups(user_email: str) -> list[str]:
    """
    Fetches the Google Workspace groups a user belongs to via the Directory API.
    Returns a list of group email addresses (e.g. ["ext-fr-platform-admin@yourcompany.com"]).
    
    This is the Google equivalent of reading the groups[] claim from an Okta ID token.
    The returned list is passed directly to _resolve_okta_role() for DB-based role resolution.
    
    Returns [] on any error — caller will default to viewer via _resolve_okta_role.
    """
    try:
        creds = service_account.Credentials.from_service_account_file(
            _GOOGLE_SA_KEY_PATH,
            scopes=["https://www.googleapis.com/auth/admin.directory.group.member.readonly"],
        )
        # Domain-wide delegation — impersonate a Workspace admin to read directory data
        creds = creds.with_subject(_GOOGLE_ADMIN_EMAIL)

        service = build("admin", "directory_v1", credentials=creds)
        result = service.groups().list(userKey=user_email).execute()

        groups = result.get("groups", [])
        return [g["email"] for g in groups]   # e.g. "ext-fr-platform-admin@yourcompany.com"

    except Exception as exc:
        # Log but do not raise — a Directory API failure should not block login
        # User will receive viewer (least privilege) via _resolve_okta_role([])
        print(f"[WARN] Directory API lookup failed for {user_email}: {exc}")
        return []
```

---

### Step 4 — Update `oauth_google` Callback

This is the only change to existing login logic. Find the `oauth_google` callback in `main.py`. Currently it calls `_build_auth_response(user, role="viewer")` unconditionally. Replace that line:

```python
# BEFORE — Google users always got viewer
return _build_auth_response(user, role="viewer")

# AFTER — fetch groups from Directory API, resolve role via DB
google_groups = _get_google_groups(user["email"])
role = _resolve_okta_role(conn, google_groups)
return _build_auth_response(user, role=role)
```

No other changes. `_resolve_okta_role` and `_build_auth_response` are unchanged.

---

### Step 5 — Align Group Name Format in `okta_group_policy`

The Directory API returns group objects with two name fields:

| Field | Example value |
|---|---|
| `email` | `ext-fr-platform-admin@yourcompany.com` |
| `name` | `ext-fr-platform-admin` |

Your `okta_group_policy` table currently stores short names like `ext-fr-platform-admin` (matching the Okta claim format).

**Option A — Keep short names, use `g["name"]` from Directory API:**

```python
# In _get_google_groups, return display names instead of emails
return [g["name"] for g in groups]
```

Works cleanly if your Okta groups claim also uses the short name format. Check by decoding a test Okta login token at `jwt.io` and confirming the format in the `groups[]` array.

**Option B — Migrate to full email format, use `g["email"]`:**

```python
# Keep the default implementation as written above
return [g["email"] for g in groups]
```

Then update your seed data:

```sql
-- Update existing rows to use full email format
UPDATE okta_group_policy
SET okta_group_name = okta_group_name || '@yourcompany.com'
WHERE okta_group_name NOT LIKE '%@%';
```

And update the Okta groups claim filter in the Okta Admin Console to emit full email addresses.

> **Recommendation:** Use Option A (short names) unless your Okta groups claim already uses the full email format. It requires no DB migration and no Okta reconfiguration.

---

### Step 6 — Environment Variables

Add to your Cloud Run service (or `.env` for local dev):

```bash
GOOGLE_SA_KEY_PATH=/secrets/google-sa-key.json   # path to service account JSON key
GOOGLE_ADMIN_EMAIL=admin@yourcompany.com          # Workspace admin to impersonate
```

For Cloud Run, store the service account JSON as a Secret Manager secret and mount it at the path above.

---

### Step 7 — Verify End-to-End

**Test 1 — Group resolution works for a Google user:**
1. Ensure test user is in `ext-fr-platform-editors` in Okta (SCIM will have synced this to Google Workspace)
2. Have the test user log in via Google OAuth
3. Decode the returned platform JWT at `jwt.io`
4. Confirm `role: "editor"` is present

**Test 2 — No group match defaults to viewer:**
1. Have a Google user with no matching groups log in
2. Confirm `role: "viewer"` in the returned JWT

**Test 3 — Directory API failure is safe:**
1. Temporarily point `GOOGLE_SA_KEY_PATH` to a nonexistent file
2. Log in as a Google user
3. Confirm login succeeds with `role: "viewer"` (no 500 error)
4. Restore the correct path

**Test 4 — Removing from group takes effect on next login:**
1. Remove test user from `ext-fr-platform-editors` in Okta
2. Wait ~1 minute for SCIM sync
3. Have the user log in again
4. Confirm `role: "viewer"` in the new JWT

---

## Summary: What Changes and What Stays the Same

| Component | Changed? | Notes |
|---|---|---|
| `okta_group_policy` table | ❌ No change | Same table, same rows, same logic |
| `_resolve_okta_role()` | ❌ No change | Called identically for both Okta and Google users |
| `_build_auth_response()` | ❌ No change | |
| `require_role()` dependency | ❌ No change | |
| Okta login flow | ❌ No change | Still reads groups from ID token claim |
| `oauth_google` callback | ✅ Two lines added | Fetch groups via Directory API, pass to `_resolve_okta_role` |
| GCP IAM | ❌ No change | Directory API is read-only, no resource bindings needed |
| Frontend | ❌ No change | Already stores and uses `role` from `AuthResponse` |

---

## Ongoing Maintenance

After this setup, managing access for both Okta and Google users is done entirely in Okta.

| Action in Okta | What happens |
|---|---|
| Add user to `ext-fr-platform-admin` | On next login (Okta or Google), user gets `admin` role in platform JWT |
| Remove user from a group | On next login, role is re-resolved — downgraded or defaulted to `viewer` |
| Add a new platform group | Push via Okta **Push Groups** tab → add row to `okta_group_policy` |
| User leaves the org (deprovisioned in Okta) | Removed from all Okta groups → removed from Google Workspace groups via SCIM → no longer resolves any role |

> **Note on JWT TTL:** Role is embedded at login time. If a user's group membership changes in Okta, they must re-login for the new role to take effect. With a 24h JWT TTL, the maximum lag is 24 hours. If this is a concern, consider reducing the JWT TTL or adding a per-request group re-check.
