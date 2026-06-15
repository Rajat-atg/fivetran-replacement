#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SOURCE_PATH="${1:-streaming/src}"
OUTPUT_DIR="${2:-streaming/export}"
ARCHIVE_NAME="${3:-code.zip}"

python3 - "$ROOT_DIR" "$SOURCE_PATH" "$OUTPUT_DIR" "$ARCHIVE_NAME" <<'PY'
import sys
import zipfile
from pathlib import Path

root_dir = Path(sys.argv[1])
source_arg = sys.argv[2]
output_arg = sys.argv[3]
archive_name = sys.argv[4]


def resolve_path(value: str) -> Path:
    path = Path(value).expanduser()
    return path if path.is_absolute() else (root_dir / path)


source_dir = resolve_path(source_arg)
output_dir = resolve_path(output_arg)

if not source_dir.exists():
    print(f"ERROR: source directory not found: {source_dir}", file=sys.stderr)
    sys.exit(1)

output_dir.mkdir(parents=True, exist_ok=True)
archive_path = output_dir / archive_name

# Skip virtual-env and cache directories
SKIP_DIRS = {".venv", "venv", "__pycache__", ".git", "node_modules"}
SKIP_FILES = {"utils_2.py", "utils_3.py"}

with zipfile.ZipFile(archive_path, "w", zipfile.ZIP_DEFLATED) as zf:
    # Primary source directory (streaming/src)
    for file_path in sorted(source_dir.rglob("*")):
        if not file_path.is_file():
            continue
        if file_path.name in SKIP_FILES:
            continue
        if any(part in SKIP_DIRS for part in file_path.relative_to(source_dir).parts):
            continue
        arcname = file_path.relative_to(source_dir)
        zf.write(file_path, arcname)

    # DQ handlers — included at dq_handlers/ so the CF can import them as
    # `from dq_handlers.stream_handler import StreamingDQHandler`.
    dq_handlers_dir = root_dir / "data_quality" / "src" / "dq_handlers"
    if dq_handlers_dir.exists():
        for file_path in sorted(dq_handlers_dir.rglob("*")):
            if not file_path.is_file():
                continue
            if any(part in SKIP_DIRS for part in file_path.relative_to(dq_handlers_dir).parts):
                continue
            arcname = Path("dq_handlers") / file_path.relative_to(dq_handlers_dir)
            zf.write(file_path, arcname)
    else:
        print(f"WARNING: DQ handlers directory not found at {dq_handlers_dir}", file=sys.stderr)

    # DQ rule implementations imported by dq_handlers.stream_handler as
    # `from streaming.dq_rules import DQRules`.
    dq_streaming_dir = root_dir / "data_quality" / "src" / "streaming"
    if dq_streaming_dir.exists():
        zf.writestr("streaming/__init__.py", "")
        for file_path in sorted(dq_streaming_dir.rglob("*")):
            if not file_path.is_file():
                continue
            if any(part in SKIP_DIRS for part in file_path.relative_to(dq_streaming_dir).parts):
                continue
            arcname = Path("streaming") / file_path.relative_to(dq_streaming_dir)
            zf.write(file_path, arcname)
    else:
        print(f"WARNING: DQ streaming rules directory not found at {dq_streaming_dir}", file=sys.stderr)

print(f"Created zip: {archive_path}")
PY
