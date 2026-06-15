# Next Steps: UI Pipeline Edit + UI Terraform Destroy

> ⚠️ **Planned — not yet implemented.** This document describes the intended design for future features. Nothing described here exists in the codebase today.

## Goal
Define how to implement two capabilities safely:
1. Edit an existing pipeline from UI.
2. Trigger Terraform destroy from UI.

This document is implementation-focused and aligned with the current codebase.

## Short Answer: Pipeline Name vs Pipeline ID
Yes, selecting by `pipeline_name` is better UX than exposing raw `pipeline_id`.
Use both:
- `pipeline_name`: human-facing selector/search key in UI.
- `pipeline_id`: immutable backend primary key for all writes and destructive actions.

Reason:
- Names are easier for users.
- IDs prevent ambiguity and race conditions.
- Existing schema already supports unique names per environment (`ux_pipelines_env_name`).

## Current State (Important Baseline)
1. Deployments are initiated through `POST /api/v1/deployments`.
2. Manual destroy exists as rollback endpoint: `POST /api/v1/deployments/{deployment_id}/rollback`.
3. Rollback/destroy depends on runtime tfvars file `terraform.runtime.{deployment_id}.tfvars`.
4. Pipeline seeding currently hard-codes `pipeline_name = "default-pipeline"` in `db_seed.py`.
5. UI currently does not have pipeline listing/edit/destroy views; deploy flow creates a new deployment and polls status.

## Feature 1: Edit Existing Pipeline Through UI

## Target UX
1. User opens "Pipelines" page.
2. User sees searchable list: `pipeline_name`, source, sinks, status, last deployment, region.
3. User clicks a pipeline and chooses `Edit`.
4. Form is prefilled with existing spec.
5. User updates config and submits.
6. Backend validates + creates a new deployment revision for the same pipeline.

## Data and API Design
1. Add pipeline read APIs:
- `GET /api/v1/pipelines?project_id=<id>&env=default`
- `GET /api/v1/pipelines/{pipeline_id}`

2. Add pipeline update/deploy API:
- `POST /api/v1/pipelines/{pipeline_id}/deploy`
- Request body: same shape as deployment payload for mutable fields (source/sinks/scheduler/etc), plus `expected_config_version`.

3. Keep existing `POST /api/v1/deployments` for create/new flows.

4. Add `pipeline_name` support in request models:
- Add optional `pipeline_name` to `DeploymentRequest`.
- Validate uniqueness per environment before create.

5. Versioning and concurrency:
- Increment `deployments.config_version` each successful edit.
- Require `expected_config_version`; reject with `409` if stale.

## Backend Implementation Plan
1. Update seed logic to stop forcing `default-pipeline`:
- In `app/services/db_seed.py`, replace hard-coded name with payload value.
- Extend `SeedInput` with `pipeline_name`.

2. Resolve pipeline identity in deploy orchestration:
- In `app/main.py`, for edit path load pipeline by `pipeline_id` and reuse that id.
- For create path, generate pipeline id and save requested `pipeline_name`.

3. Add pipeline query service:
- New file: `app/services/pipeline_service.py`.
- Queries from `pipelines`, `pipeline_sinks`, `connectors`, latest `deployments` row.

4. Add endpoints in `app/main.py`:
- list pipelines
- get pipeline by id
- deploy updated pipeline by id

5. Persist richer deployment metadata:
- Extend `_record_terraform_deployment()` metadata with `pipeline_id` and `pipeline_name`.
- This helps dashboard and destroy workflows.

6. Backward compatibility:
- If `pipeline_name` absent, default to existing behavior (`default-pipeline`) for old clients.

## Frontend Implementation Plan
1. New page: `frontend/src/features/pipeline/pages/PipelinesPage.jsx`.
2. Add routes and sidebar entry for "Pipelines".
3. Show table/list with:
- pipeline name
- source summary
- sink summary
- last deployment status/time
- actions: `Edit`, `Destroy`

4. Edit flow:
- Load existing pipeline via `GET /api/v1/pipelines/{id}`.
- Prefill existing Source/Sink/Deploy forms.
- Submit to `POST /api/v1/pipelines/{id}/deploy`.

5. Keep ID hidden:
- UI displays name and optional short id suffix.
- All API actions still send `pipeline_id`.

## Feature 2: Terraform Destroy from UI

## Target UX
1. User chooses pipeline.
2. User clicks `Destroy`.
3. Confirmation modal shows exact resources and impact.
4. User types confirmation text (for example: `DESTROY <pipeline_name>`).
5. UI triggers destroy and streams stage updates.
6. Final state shown as success/failure with cleanup report.

## Backend API Design
Preferred new endpoint (pipeline-centric):
- `POST /api/v1/pipelines/{pipeline_id}/destroy`

Request:
- `project_id`
- `delete_secrets` (bool)
- `delete_sql_secret` (bool)
- `delete_control_plane_rows` (bool, optional)
- `triggered_by`

Response:
- `destroy_id`
- `status`
- `stage`

Status endpoint:
- Reuse `GET /api/v1/deployments/{id}` or add `GET /api/v1/destroys/{destroy_id}`.

## Backend Destroy Flow
1. Resolve latest deployment for target pipeline with available tfvars.
2. Acquire lock (project + pipeline) to prevent concurrent deploy/destroy.
3. Pause scheduler job before destroy attempt.
4. Run `run_terraform_destroy(tfvars_path)`.
5. Optional secret cleanup.
6. Optional DB cleanup:
- mark pipeline state as `deleted` or remove rows depending on policy.
7. Persist audit record in `audit_log`.
8. Return staged status to UI.

## Important Safety Controls
1. Require explicit confirmation phrase from UI.
2. Reject destroy if another deployment is running.
3. Log actor (`triggered_by`) and timestamp.
4. Enforce IAM checks before starting destroy.
5. Keep destroy non-interactive (`terraform destroy -auto-approve` already used in backend service).

## Terraform State and Metadata Hardening
Destroy from UI is only reliable if deployment metadata always has enough info.
Add these fields to persisted deployment metadata if missing:
- `pipeline_id`
- `pipeline_name`
- `tfvars_path`
- `workspace`
- `function_name`
- `scheduler_job_name`

This removes ambiguity when multiple deployments exist in one project.

## Suggested Delivery Plan
1. Phase 1: Backend read APIs + pipeline_name support in seed/deploy.
2. Phase 2: UI pipeline list + edit flow.
3. Phase 3: Pipeline-scoped destroy endpoint + UI destroy modal.
4. Phase 4: Concurrency/version guards + audit/report polish.

## Test Plan
1. Create two pipelines with distinct names in one project.
2. Edit only one pipeline; verify the other is unchanged.
3. Attempt stale edit with old `expected_config_version`; expect `409`.
4. Destroy one pipeline; verify:
- scheduler removed
- function removed
- IAM bindings removed
- optional secrets cleanup result reported
5. Verify dashboard reflects updated deployment/destroy history.

## Suggested Code Touchpoints
Backend:
- `extraction/src/streaming/backend/app/models.py`
- `extraction/src/streaming/backend/app/main.py`
- `extraction/src/streaming/backend/app/services/db_seed.py`
- `extraction/src/streaming/backend/app/services/deployment_upserts.py`
- `extraction/src/streaming/backend/app/services/terraform_manager.py`
- `extraction/src/streaming/backend/schema/control_plane_data_plane.sql`

Frontend:
- `extraction/src/streaming/frontend/src/utils/constants.js`
- `extraction/src/streaming/frontend/src/routes/AppRoutes.jsx`
- `extraction/src/streaming/frontend/src/components/layout/SideBar.jsx`
- `extraction/src/streaming/frontend/src/features/pipeline/pages/DeployPage.jsx`
- `extraction/src/streaming/frontend/src/features/pipeline/pipelineSlice.js`
- `extraction/src/streaming/frontend/src/features/dashboard/pages/DashboardPage.jsx`

## Final Recommendation
- Use `pipeline_name` for discovery and operator workflows.
- Use `pipeline_id` for all backend mutations.
- Implement destroy as a pipeline-scoped operation, not raw deployment-id-only UX.
