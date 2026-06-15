#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GENERATOR="$ROOT_DIR/docs/generate_client_deployment_runbook.py"

if [ ! -f "$GENERATOR" ]; then
  echo "Client deployment runbook generator not found: $GENERATOR" >&2
  exit 1
fi

if ! python3 -c "import docx" >/dev/null 2>&1; then
  echo "Missing Python dependency: python-docx" >&2
  echo "Install it with: python3 -m pip install python-docx" >&2
  exit 1
fi

python3 "$GENERATOR"
