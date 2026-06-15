# ext_fr_event_streaming

Streaming deployment framework for AWS SQS -> GCP pipeline with:
- Control plane: Cloud Run backend (`orchestrator-*`) + UI (`ui-*`)
- Pipeline runtime: Cloud Function + Cloud Scheduler + Cloud SQL + IAM wiring

## Start Here (Client Operator Flow)

Use this exact flow for a new client/operator:

1. Clone repo
   ```bash
   git clone <repo-url>
   cd ext_fr_event_streaming
   ```
2. Confirm local tooling and permissions
   - Must be able to install/use: `gcloud`, `terraform`, `python3`, `jq`
   - Full checklist: `docs/streaming-bootstrap-prerequisites.md`
3. Authenticate with Terraform deployer service account
   ```bash
   export GOOGLE_APPLICATION_CREDENTIALS=/path/to/terraform-deployer-key.json
   gcloud auth activate-service-account --key-file="$GOOGLE_APPLICATION_CREDENTIALS"
   gcloud config set project <PROJECT_ID>
   ```
4. Run bootstrap in root directory
   ```bash
   bash ./scripts/bootstrap_streaming_control_plane.sh
   ```
5. In bootstrap menu, choose **Option 1** (Create/Update control plane + deploy UI)

This is the recommended and supported entrypoint for deployments.

## What Bootstrap Handles

- Preflight checks for required tools
- Python venv/dependency setup for streaming modules
- GCP auth context reuse
- Terraform workspace + tfvars flow for control plane
- Optional backend/frontend image build and Cloud Run deployment
- Optional fully interactive approval mode for Option 1
- Optional Composer, small-extractor, and shared Dataflow worker provisioning during Option 1

## Verify Deployment

After Option 1 completes:

1. Check Cloud Run services:
   ```bash
   gcloud run services list --region <REGION> --project <PROJECT_ID>
   ```
2. Check orchestrator health:
   ```bash
   curl https://<orchestrator-url>/health
   ```
3. Open frontend URL from bootstrap output and test login/deployment page.

## Common Operator Pitfalls

- `403` / IAM failures during deploy:
  - verify roles in `docs/streaming-bootstrap-prerequisites.md`
- UI deploy fails with generic Terraform output:
  - check orchestrator logs and failed function revision logs
- Scheduler gets `403 unauthenticated`:
  - check scheduler OIDC config and `run.invoker` on target function service

## Destroy / Cleanup

Use bootstrap menu options for cleanup to avoid partial drift:
- Option 4: control-plane destroy
- Option 5: full destroy (pipeline + control plane)

Avoid manual ad-hoc deletes unless you are doing targeted recovery.

## Detailed Docs

- Bootstrap prerequisites and IAM: `docs/streaming-bootstrap-prerequisites.md`
- Main streaming guide: `extraction/src/streaming/README.md`
- Backend guide: `extraction/src/streaming/backend/README.md`
- Frontend guide: `extraction/src/streaming/frontend/README.md`
- Terraform deep-dive: `docs/terraform.md`
