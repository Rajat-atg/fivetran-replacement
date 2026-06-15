# UI Deployment Implementation Strategy

This document describes the practical deployment approach for UI-triggered Cloud Function deployments.

## Objective

When a user clicks **Deploy** in the UI, the backend should package the latest function source and run Terraform so deployed infrastructure and code stay in sync.

## Practical Approach

1. Collect deployment input from UI
- Project/environment inputs (project ID, region, topic, dataset, secret IDs, etc.)
- Service account credential reference (or securely stored key)
- Function source content/config (if editable from UI)

2. Materialize source files on backend
- Write/update files under a working source directory (`streaming/src/`).
- Ensure required files exist:
  - `main.py` (or file configured as `function_source_file`)
  - `requirements.txt` (if external Python packages are needed)

3. Build zip artifact at runtime
- Run `./scripts/zip_streaming_source.sh` from repo root (available at `ZIP_SCRIPT_PATH=/app/scripts/zip_streaming_source.sh` inside the backend container).
- Zip only folder contents (not parent folder).
- Output to `export/code.zip` (configured via `source_zip_path` in tfvars).

4. Generate Terraform variable file
- Create `terraform.tfvars` for that deployment request.
- Include all required values:
  - infra settings
  - function settings (`function_entry_point`, `function_source_file`)
  - source artifact path (`source_zip_path`)
  - deployer identity (`terraform_deployer_member`)

5. Authenticate and run Terraform
- Set authentication context (`GOOGLE_APPLICATION_CREDENTIALS` or equivalent).
- Run:
  - `terraform init`
  - `terraform plan -var-file=terraform.tfvars`
  - `terraform apply -var-file=terraform.tfvars`

6. Stream status back to UI
- Show stage-level status:
  - file generation
  - zip creation
  - plan
  - apply
- Return resource outputs and errors to the UI.

## Why Zip at Runtime

- Ensures deployed code is exactly what the user submitted.
- Avoids stale pre-zipped artifacts.
- Makes updates deterministic: new code -> new zip -> new deployed revision.

## Failure Handling

- Validate source directory and required files before zipping.
- Fail fast on zip/build errors with actionable messages.
- On Terraform failure, return captured stderr/log links and preserve artifact for debugging.

## Security Notes

- Do not commit generated `terraform.tfvars` or service account keys.
- Keep credentials in secure storage and inject only for job runtime.
- Limit IAM roles for deployer and runtime/build service accounts to least privilege.
