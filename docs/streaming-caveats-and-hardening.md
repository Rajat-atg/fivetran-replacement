# Streaming Tool Caveats And Hardening Backlog

## Scope
This document tracks current limitations, risks, and missing pieces in the streaming deployment/control-plane toolchain, with prioritized hardening items.

## P0 (High Priority)

### 1) Orchestrator public exposure by default
- Current state:
  - `allow_unauthenticated_orchestrator = true` is used as default in active flows.
- Risk:
  - Backend APIs are internet-reachable if URL is known.
- Hardening:
  - Move default to authenticated access.
  - Enforce service-to-service identity (OIDC/IAP/LB pattern).
  - Keep temporary public mode as explicit opt-in flag.

### 2) Secret access and IAM blast radius
- Current state:
  - Runtime/deployer roles include broad Secret Manager permissions in some paths.
- Risk:
  - Excess privileges increase impact of token leakage or compromise.
- Hardening:
  - Reduce to least-privilege IAM per service account.
  - Separate “create/update secret” rights from runtime “access secret” rights.
  - Add IAM conformance checks before deploy.

### 3) Deployment state consistency across Cloud Run instances
- Current state:
  - Status uses in-memory cache plus DB/file fallback.
- Risk:
  - Polling can read inconsistent state across instances/restarts.
- Hardening:
  - Make DB the source of truth for deployment status.
  - Keep in-memory store as cache only.
  - Add strict status state machine validations.

### 4) Partial rollback risk
- Current state:
  - Rollback is phase-based/best-effort.
- Risk:
  - Orphaned resources, bindings, secrets, and artifacts may remain.
- Hardening:
  - Add rollback reconciliation summary with non-zero exit on leftovers.
  - Add explicit cleanup for deployment-scoped secrets/artifacts.
  - Add retry/backoff for transient destroy failures.

### 5) Shared Terraform workspace coupling
- Current state:
  - Deployments may share workspace/state.
- Risk:
  - One failed/partial apply can affect subsequent deployments.
- Hardening:
  - Prefer isolated workspace per deployment/environment.
  - Add locking/conflict guard to prevent concurrent applies in same scope.

## P1 (Medium Priority)

### 6) Resource naming drift and service sprawl
- Current state:
  - Safety renames can append suffixes and leave multiple similar services.
- Risk:
  - Harder operations, stale services, wrong URL selection.
- Hardening:
  - Tighten “reuse vs rotate” policy and reason reporting.
  - Add cleanup workflow for rotated/stale service names.
  - Persist canonical service name mapping.

### 7) Secret lifecycle inconsistency
- Current state:
  - Some secrets are created during deploy; others only referenced; cleanup optional.
- Risk:
  - Missing secrets cause runtime failures; stale secrets accumulate.
- Hardening:
  - Formalize secret contract per stage (create/use/delete).
  - Validate required secrets preflight.
  - Add controlled deletion flags for rollback/destroy.

### 8) Local vs Cloud Run DB connectivity divergence
- Current state:
  - Private IP in cloud path; optional public IP fallback for local mode.
- Risk:
  - Environment-specific failures and potential unintended DB exposure.
- Hardening:
  - Standardize local connectivity via Cloud SQL Auth Proxy where possible.
  - Gate public IP mode behind explicit env + warning logs.

### 9) Build artifact/bucket accumulation
- Current state:
  - Cloud Build buckets and artifact repos can retain many temporary files.
- Risk:
  - Unnecessary storage cost and operational clutter.
- Hardening:
  - Add lifecycle policies/retention rules.
  - Add non-destructive cleanup command with preview.

### 10) Error surfacing and observability gaps
- Current state:
  - Failures mostly visible in logs; limited structured progress telemetry.
- Risk:
  - Hard to diagnose long deploys/failures quickly.
- Hardening:
  - Add structured progress events and phase timings.
  - Emit deployment correlation IDs in all logs.
  - Add health/debug endpoints for deployment diagnostics.

## P2 (Lower Priority)

### 11) Validation coverage and guardrails
- Current state:
  - Validation exists but does not cover every drift and runtime edge case.
- Risk:
  - Late-stage failures (name constraints, subnet mismatch, permission gaps).
- Hardening:
  - Expand preflight checks (IAM, VPC/subnet, secret existence, region alignment).
  - Add stricter schema for config/defaults inputs.

### 12) Test-depth gaps
- Current state:
  - Test gates exist but do not fully exercise rollback/auth/multi-instance paths.
- Risk:
  - Regressions in critical operational scenarios.
- Hardening:
  - Add integration tests for deploy lifecycle and rollback phases.
  - Add auth/CORS/ingress matrix tests.
  - Add migration tests for naming/default-resolution logic.

### 13) Concurrency controls at API level
- Current state:
  - No strict one-active-deployment guard per project/pipeline.
- Risk:
  - Race conditions on shared DB/state/resources.
- Hardening:
  - Add project/pipeline deployment mutex (DB-based lock).
  - Reject or queue concurrent deployment requests.

## Recommended execution order
1. P0-1, P0-2, P0-3 (security + correctness foundation).
2. P0-4, P0-5 (reliability/isolation).
3. P1-6 to P1-10 (operability and consistency).
4. P2 items for quality/performance hardening.

