# Cloud Function Source Packaging Guide

This guide explains how to structure the Cloud Function source code zip used by Terraform.

## Source Location (Current Repo Standard)

In this repository, keep Cloud Function source code under:
- `extraction/src/streaming/src`

Expected baseline files in that folder:
- `extraction/src/streaming/src/main.py`
- `extraction/src/streaming/src/requirements.txt`

Relevant Terraform inputs:
- `function_source_file`: source file inside the zip (default: `main.py`)
- `function_entry_point`: function name in that source file (default: `main`)
- `source_zip_path`: local zip path uploaded by Terraform

## Required Structure

For Python runtime (`python312`), Cloud Functions expects:
- A source file containing your handler (`main.py` by default)
- Optional `requirements.txt` for third-party dependencies

Example minimal layout before zipping:

```text
extraction/src/streaming/src/
  main.py
  requirements.txt
```

Example `main.py`:

```python
def main(request):
    return "ok", 200
```

The handler name `main` must match `function_entry_point = "main"`.

## Using Multiple Files

Yes, multiple files are supported. Put all modules in the same source root and import them normally.

Example layout:

```text
extraction/src/streaming/src/
  main.py
  requirements.txt
  app/
    __init__.py
    processor.py
  clients/
    __init__.py
    sqs_client.py
```

Example `main.py`:

```python
from app.processor import process

def main(request):
    return process(request)
```

## Third-Party Libraries

Add non-built-in packages to `requirements.txt` at zip root.

Example `requirements.txt`:

```text
boto3==1.36.26
psycopg2-binary==2.9.10
google-cloud-secret-manager==2.24.0
```

Cloud Build installs these dependencies during deployment.

Notes:
- Pin versions for repeatable builds.
- Prefer wheels available for Linux to avoid build failures.

## Create Zip Correctly

Zip contents must be at archive root (not nested under an extra top folder unless `function_source_file` includes that path).

From inside source folder:

```bash
cd extraction/src/streaming/src
zip -r ../code.zip .
```

If Terraform uses:
- `function_source_file = "main.py"`
- `function_entry_point = "main"`

then `code.zip` must include `main.py` at root.

## Repo Helper Script

This repo includes a helper script to create the zip from repo root:

```bash
./scripts/zip_streaming_source.sh
```

Defaults:
- Source directory: `extraction/src/streaming/src`
- Output directory: `extraction/src/streaming/export`
- Archive name: `code.zip`

Custom arguments:

```bash
./scripts/zip_streaming_source.sh <source_path> <output_dir> <archive_name>
```

Example:

```bash
./scripts/zip_streaming_source.sh extraction/src/streaming/src extraction/src/streaming/export my_fn.zip
```

## Common Failure Cases

- Error: `missing main.py and GOOGLE_FUNCTION_SOURCE not specified`
  - Cause: zip does not contain expected source file.
  - Fix: add `main.py` at root or set `function_source_file` to actual file path.

- Entry point not found
  - Cause: `function_entry_point` does not match function name in source file.
  - Fix: align function name and Terraform variable.

- Import/module errors
  - Cause: missing package/module files or dependency not in `requirements.txt`.
  - Fix: include all modules and pin required packages.

## Mapping to Current Terraform

Current stack sets `GOOGLE_FUNCTION_SOURCE` via `function_source_file` in `function.tf`.

Typical values in `terraform.tfvars`:

```hcl
runtime              = "python312"
function_source_file = "main.py"
function_entry_point = "main"
source_zip_path      = "../export/code.zip"
source_object_name   = "artifacts/code.zip"
```
