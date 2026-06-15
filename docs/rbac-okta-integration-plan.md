# RBAC Integration Plan

> **Status:** Design ready, implementation pending Okta branch merge
> **Scope:** RBAC integration and access design on top of the incoming Okta auth/group extraction changes
> **Estimated effort after merge:** 3-4 days backend + 1-2 days frontend
> **Primary blockers:** Merge/import Okta branch, final Okta group-to-role matrix, final admin-only vs developer action split

---

## 1. Purpose

This document defines how RBAC should work in the platform once the Okta-related authentication and group extraction changes are brought in from the other branch.

This document does **not** re-specify raw Okta login setup. It describes:

- the v1 role model
- how effective access is resolved per environment
- how the backend enforces authorization
- how the frontend handles view/edit access in the UI
- how to future-proof the design for domain-specific developer access

Implementation should begin only after the Okta branch is merged or imported.

---

## 2. Current Foundation

| Component | Current state |
|-----------|---------------|
| `okta_group_policy` table | Already exists and is environment-scoped via `env_id` |
| Okta auth flow | Expected to come from the other branch |
| JWT auth infrastructure | Already exists in the backend |
| Protected endpoint pattern | Endpoints already use authenticated dependencies |
| Environment selector in UI | Already exists and should become the RBAC context switch |

The existing schema gives us the right starting point for v1 RBAC because role mapping is already scoped by `env_id`.

---

## 3. V1 Access Model

RBAC should use two layers:

1. **Role**
   Determines what class of actions the user can perform.
2. **Scope**
   Determines where those actions are valid.

For v1, scope is environment-specific. Future scope expansion will add domain-specific resource ownership constraints.

### 3.1 V1 Roles

| Role | Description | Expected access |
|------|-------------|-----------------|
| `admin` | Full platform control | All read/write/destructive actions, RBAC management, environment/platform administration |
| `developer` | Day-to-day operational editor | Create/update operational resources in allowed scope, but no RBAC management and no admin-only high-risk actions |
| `analyst` | Read-only operational user | Read dashboards, runs, DQ state, alerts, metadata, but cannot mutate resources |

### 3.2 Role normalization

If the imported Okta branch still emits or stores `editor` / `viewer`, normalize those values at the backend boundary:

- `editor` -> `developer`
- `viewer` -> `analyst`

The platform-facing contract should use only:

- `admin`
- `developer`
- `analyst`

This avoids leaking old terminology into frontend logic and future authorization rules.

### 3.3 Default behavior

- If no matching policy row exists, fall back to least privilege
- Non-Okta users should default to least privilege unless an explicit override mechanism is added later
- Environment-specific access should be treated as authoritative over any global assumption made at login time

---

## 4. Backend Authorization Design

### 4.1 Core principle

The backend remains the source of truth for authorization.

The JWT can still carry a role-like value for compatibility, but authorization should not stop at "role in token". Effective access must be resolved for the currently selected environment.

### 4.2 Source of truth

For v1, role resolution should use `okta_group_policy.env_id` as the source of truth:

- principal membership comes from Okta groups
- environment context comes from selected `env_id`
- effective role is resolved against policy rows for that environment

This supports cases like:

- same user is `admin` in one environment
- same user is `developer` in another
- same user is `analyst` in production but `developer` in development

### 4.3 Effective access contract

Keep `AuthResponse.role` for compatibility, but introduce an explicit environment-scoped access contract:

`GET /api/v1/auth/access?env_id=<uuid>`

Recommended response shape:

```json
{
  "env_id": "uuid",
  "role": "developer",
  "capabilities": [
    "pipeline.read",
    "pipeline.write",
    "batch.read",
    "batch.write",
    "dq.read",
    "dq.write",
    "alerts.read",
    "alerts.write",
    "env.read"
  ],
  "scopes": {
    "domains": []
  }
}
```

### 4.4 Capability model

Use capabilities as the backend-to-frontend authorization contract.

Examples:

- Read capabilities:
  - `pipeline.read`
  - `batch.read`
  - `dq.read`
  - `alerts.read`
  - `env.read`
- Write capabilities:
  - `pipeline.write`
  - `batch.write`
  - `dq.write`
  - `alerts.write`
- Admin-only capabilities:
  - `pipeline.destroy`
  - `env.manage`
  - `rbac.manage`
  - `platform.manage`

This gives the frontend a stable interface and prevents UI logic from being scattered across raw role-name comparisons.

### 4.5 Enforcement

All write and destructive endpoints must enforce authorization server-side even if the UI is already gated.

That means:

- frontend hiding/disabling controls is only a usability layer
- backend capability/role checks remain mandatory
- unauthorized writes must return `403`

### 4.6 Login-time behavior

Login-time auth still matters, but should be used carefully:

- authentication happens at login
- JWT issuance still occurs at login
- `AuthResponse.role` can remain for compatibility and initial UX
- effective access for a selected environment must be resolved separately, not assumed globally

This avoids coupling the entire system to a single flat role chosen at login.

---

## 5. Frontend and UI Access Model

### 5.1 How view/edit access should work in the UI

UI access should be capability-driven.

- **View access** comes from read capabilities
- **Edit access** comes from write or admin capabilities
- the same page can be visible to multiple roles
- controls inside the page change based on capabilities

This is the correct model for pages that mix read-only information with optional edit actions.

### 5.2 Frontend flow

The frontend should:

1. store auth token and user data as it does today
2. fetch environments after login
3. treat the selected environment as the active RBAC context
4. request effective access for that environment
5. render UI based on returned capabilities

Recommended flow:

```text
Login succeeds
  -> token/user stored
  -> environments fetched
  -> user selects or defaults to an environment
  -> frontend calls GET /api/v1/auth/access?env_id=<uuid>
  -> frontend stores effective role + capabilities for that environment
  -> pages/buttons/forms render from capabilities
```

### 5.3 UI behavior for unauthorized actions

Default UI behavior:

- keep unauthorized actions visible
- render them disabled
- show a short explanation of what access is required

Examples:

- "You need developer access in this environment"
- "Admin access required"

This approach is preferred because it:

- makes available functionality discoverable
- explains why an action is blocked
- avoids confusing "missing button" behavior

For v1, destructive and admin-only actions should follow the same disabled-with-explanation pattern unless product later decides some of them should be hidden.

### 5.4 Expected UI behavior by role

| UI surface | Admin | Developer | Analyst |
|------------|-------|-----------|---------|
| View dashboards/runs/DQ/alerts | Yes | Yes | Yes |
| Create/update pipelines and batch resources | Yes | Yes | No |
| Edit DQ mappings and alerts | Yes | Yes | No |
| Trigger operational actions | Yes | Yes | No |
| Destroy pipelines/resources | Yes | Limited or No, based on final policy | No |
| Manage RBAC policies | Yes | No | No |
| Manage platform/env settings | Yes | No | No |

Final distinctions for borderline operations should be confirmed before implementation, but the model above is the working default.

---

## 6. Future-Proofing for Domain-Specific Developer Access

### 6.1 Goal

In the future, developers from one business or data domain should not be allowed to edit resources owned by another domain.

This should be modeled as **scope**, not as a proliferation of role names.

### 6.2 Recommended future model

Keep roles coarse:

- `admin`
- `developer`
- `analyst`

Add scope bindings:

- `principal -> env_id -> role`
- `principal -> env_id -> allowed_domains[]`

Where `domain` represents resource ownership, for example:

- `finance`
- `sales`
- `customer360`

Authorization then becomes:

- does the user have the required capability?
- is the target resource within the user's allowed scope?

### 6.3 Expected behavior in the future model

- `admin`: unrestricted within allowed environment
- `developer`: may mutate only resources whose `domain_key` is in `allowed_domains`
- `analyst`: read-only regardless of domain

### 6.4 Design rules to preserve now

To avoid rework later:

- do not create role names like `finance_developer`
- do not encode domain as the primary RBAC concept in Okta role names
- do not split permissions by product area unless that becomes a separate requirement later
- keep authorization checks in the form of capability + scope

### 6.5 What we do not need to implement now

For v1, we do **not** need to:

- add domain restrictions to every endpoint
- add domain columns to every table immediately
- finalize domain taxonomy

What we do need now is an authorization shape that can support domain scope later without redesigning the RBAC model.

---

## 7. Suggested Implementation Direction After Okta Merge

### 7.1 Backend

- retain login-time JWT issuance
- normalize any incoming `editor` / `viewer` values to `developer` / `analyst`
- keep `AuthResponse.role` for compatibility
- add environment-aware access resolution backed by `okta_group_policy`
- expose `GET /api/v1/auth/access?env_id=<uuid>`
- enforce write/destructive access server-side

### 7.2 Frontend

- continue storing token and user info
- fetch effective access after environment selection
- centralize capability checks in one auth/access utility or store
- gate UI using capabilities instead of scattered raw role checks
- leave unauthorized controls visible but disabled with explanation

### 7.3 Seed policy data

Once the final Okta matrix is available, seed `okta_group_policy` using exact group names from Okta for each environment.

The important design point is that policy remains environment-scoped.

---

## 8. Test Scenarios

| Scenario | Expected result |
|----------|-----------------|
| Admin resolves in selected environment | Access response returns `admin` with full capabilities |
| Developer resolves in selected environment | Access response returns write capabilities but not RBAC/platform admin capabilities |
| Analyst resolves in selected environment | Read capabilities only; no mutation capabilities |
| Same user switches environments | Effective access changes based on selected `env_id` |
| Analyst sees mutation UI | Controls are visible but disabled with explanation |
| Unauthorized action attempted from UI or API | Backend returns `403` |
| No matching policy row | Least-privilege role and capabilities are returned |
| Future domain scenario | Developer allowed for one domain cannot edit another domain's resource in the same environment |

Also confirm that any UI-disabled action aligns with actual backend enforcement.

---

## 9. Blockers and Open Decisions

1. The Okta branch still needs to be merged or imported before RBAC implementation starts.
2. Final Okta group-to-role matrix is required for each environment.
3. Final decision is required on which borderline operations are `admin`-only versus allowed for `developer`.
4. Domain scoping is a future design extension only and is not part of v1 implementation.

These are the only meaningful blockers for implementation. Group extraction should be treated as part of the incoming Okta branch, not as a separate missing design item in this document.

---

## 10. Assumptions

- `okta_group_policy` remains environment-scoped and is the correct v1 foundation
- the environment selector is the active RBAC context switch in the UI
- domain scoping is design-only for now and should not force immediate schema churn
- once the Okta branch is merged, this document becomes the implementation guide for RBAC on top of it
