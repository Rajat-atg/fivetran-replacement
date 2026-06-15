#!/usr/bin/env python3
"""
Render BigQuery stored procedure templates and deploy them.

Usage:
    python3 scripts/render_sp_templates.py \
        --project-id <bq-project> \
        --dq-dataset DataQuality \
        [--output-dir /tmp]

Each *.sql.tmpl file in data_quality/src/batch/ is rendered by replacing
{project_id} and {dq_dataset} with the provided values, written to
<output_dir>/<name>_rendered.sql, and deployed via `bq query`.
"""

import argparse
import subprocess
import sys
from pathlib import Path

TEMPLATE_DIR = Path(__file__).parent.parent / "data_quality" / "src" / "batch"


def ensure_dataset(project_id: str, dq_dataset: str) -> None:
    show_cmd = ["bq", "show", "--format=none", f"{project_id}:{dq_dataset}"]
    show_result = subprocess.run(show_cmd, capture_output=True, text=True)
    if show_result.returncode == 0:
        return

    print(f"Dataset {project_id}.{dq_dataset} not found. Creating it ...")
    mk_cmd = ["bq", "mk", "--dataset", "--project_id", project_id, f"{project_id}:{dq_dataset}"]
    mk_result = subprocess.run(mk_cmd, capture_output=True, text=True)
    if mk_result.returncode != 0:
        stderr = (mk_result.stderr or "").strip()
        stdout = (mk_result.stdout or "").strip()
        details = stderr or stdout or "unknown error"
        print(
            f"  ERROR creating dataset {project_id}.{dq_dataset}:\n{details}",
            file=sys.stderr,
        )
        sys.exit(mk_result.returncode)
    print(f"  Created dataset {project_id}.{dq_dataset}")


def render_and_deploy(project_id: str, dq_dataset: str, output_dir: Path, dry_run: bool) -> None:
    templates = sorted(TEMPLATE_DIR.glob("*.sql.tmpl"))
    if not templates:
        print(f"No .sql.tmpl files found in {TEMPLATE_DIR}")
        sys.exit(1)

    if not dry_run:
        ensure_dataset(project_id, dq_dataset)

    for tmpl_path in templates:
        rendered_name = tmpl_path.stem + "_rendered.sql"
        rendered_path = output_dir / rendered_name

        raw = tmpl_path.read_text()
        rendered = raw.replace("{project_id}", project_id).replace("{dq_dataset}", dq_dataset)
        rendered_path.write_text(rendered)
        print(f"Rendered {tmpl_path.name} → {rendered_path}")

        if dry_run:
            print(f"  [dry-run] skipping bq query for {rendered_name}")
            continue

        print(f"  Deploying {rendered_name} to {project_id}.{dq_dataset} ...")
        result = subprocess.run(
            ["bq", "query", "--use_legacy_sql=false", "--project_id", project_id],
            input=rendered_path.read_text(),
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            stderr = (result.stderr or "").strip()
            stdout = (result.stdout or "").strip()
            details = stderr or stdout or "unknown error"
            print(f"  ERROR deploying {rendered_name}:\n{details}", file=sys.stderr)
            sys.exit(result.returncode)
        print(f"  OK")


def main() -> None:
    parser = argparse.ArgumentParser(description="Render and deploy BQ SP templates")
    parser.add_argument("--project-id", required=True, help="GCP project ID for BigQuery")
    parser.add_argument("--dq-dataset", default="DataQuality", help="BQ dataset where SPs live")
    parser.add_argument("--output-dir", default="/tmp", help="Directory for rendered SQL files")
    parser.add_argument("--dry-run", action="store_true", help="Render only; skip bq query deploy")
    args = parser.parse_args()

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    render_and_deploy(args.project_id, args.dq_dataset, output_dir, args.dry_run)


if __name__ == "__main__":
    main()
