#!/usr/bin/env python3
"""Generate the metadata tables runbook DOCX from the control-plane schema."""

from __future__ import annotations

import json
import re
import zipfile
from dataclasses import dataclass, field
from pathlib import Path

from docx import Document
from docx.enum.section import WD_ORIENT
from docx.enum.text import WD_BREAK
from docx.shared import Inches, Pt


ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "db/schema/control_plane_data_plane.sql"
SEED_PATH = ROOT / "batch/dag_generator/samples/seed_batch_test_data.sql"
OUTPUT_PATH = ROOT / "docs/runbooks/metadata-tables.docx"


TABLE_GROUPS: dict[str, list[str]] = {
    "Shared / Control Plane": [
        "environments",
        "pipelines",
        "cp_deployments",
        "deployments",
        "audit_log",
        "login_info",
    ],
    "Streaming": [
        "streaming_connectors",
        "streaming_pipelines",
        "streaming_pipeline_policy",
        "streaming_pipeline_schedule",
        "streaming_pipeline_scaling_policy",
        "streaming_pipeline_sinks",
        "streaming_pipeline_runtime",
        "streaming_transforms",
        "streaming_data_contracts",
        "streaming_schema_change_log",
    ],
    "Batch": [
        "batch_destination",
        "batch_jump_host",
        "batch_connection",
        "batch_job",
        "batch_table_config",
        "batch_column_config",
        "batch_schema_change_log",
        "batch_run_log",
        "batch_target_state",
        "batch_type_map",
        "batch_run_resource_log",
    ],
    "Data Quality": [
        "dq_rule_catalog",
        "dq_rule_mapping",
        "dq_run_log",
    ],
    "Alerting": [
        "pipeline_alert_config",
    ],
    "Platform Config and RBAC": [
        "control_plane_runtime_config",
        "platform_config",
        "okta_group_policy",
        "rbac_permissions",
    ],
    "Runtime / Operational Logs and State": [
        "streaming_event_log",
        "streaming_instance_registry",
        "batch_run_log",
        "batch_target_state",
        "batch_run_resource_log",
        "dq_run_log",
        "deployments",
        "audit_log",
    ],
}


TABLE_NOTES: dict[str, tuple[str, str]] = {
    "environments": (
        "Environment catalog for dev, stage, prod, or other isolated operating contexts.",
        "Created during bootstrap or environment setup before any pipeline metadata is saved.",
    ),
    "pipelines": (
        "Shared parent record for every streaming and batch pipeline.",
        "Created by backend pipeline creation flows; type-specific rows use the same UUID.",
    ),
    "streaming_connectors": (
        "Reusable streaming source and sink connector definitions.",
        "Created and validated by streaming source/sink setup APIs and updated when connector config changes.",
    ),
    "streaming_pipelines": (
        "Streaming-specific child row for a pipeline.",
        "Created when a streaming pipeline is saved or deployed.",
    ),
    "streaming_pipeline_policy": (
        "Event identity, dedupe, and exactly-once policy for streaming processing.",
        "Created from wizard defaults or dedupe policy updates.",
    ),
    "streaming_pipeline_schedule": (
        "Streaming polling cadence, phase timing, event-log retention, and runtime polling knobs.",
        "Created during deploy and patched when schedule or runtime tuning changes.",
    ),
    "streaming_pipeline_scaling_policy": (
        "Thresholds and worker sizing used to decide and tune Pub/Sub/Dataflow streaming runtime.",
        "Created during deploy and updated by scaling policy APIs.",
    ),
    "streaming_pipeline_sinks": (
        "Sink bindings for a streaming pipeline, such as BigQuery or Pub/Sub.",
        "Created from the sink step and validation flow.",
    ),
    "streaming_pipeline_runtime": (
        "Resolved deployed runtime resources for streaming pipelines.",
        "Upserted after Terraform/deployment steps and updated by runtime control actions.",
    ),
    "streaming_transforms": (
        "Optional transform definitions available to streaming pipelines.",
        "Created by transform-management flows when transformation support is used.",
    ),
    "cp_deployments": (
        "Control-plane infrastructure deployment history for bootstrap and destroy decisions.",
        "Written by bootstrap/control-plane provisioning scripts.",
    ),
    "deployments": (
        "SCD2-style deployment history for streaming and batch pipeline specs.",
        "Inserted when deployments start and updated when they succeed, fail, or are superseded.",
    ),
    "okta_group_policy": (
        "Maps Okta JWT group names to platform roles in an environment.",
        "Managed by admin/RBAC setup and read during authentication.",
    ),
    "audit_log": (
        "Configuration and operational audit trail across pipeline types.",
        "Written by backend APIs whenever important entities are created, updated, deleted, deployed, or paused.",
    ),
    "login_info": (
        "User identity and authentication profile table.",
        "Written by signup/login flows and updated after successful authentication.",
    ),
    "streaming_event_log": (
        "Per-event streaming processing status and failure detail.",
        "Written by Cloud Function or Dataflow streaming runtimes as events are processed.",
    ),
    "streaming_instance_registry": (
        "Streaming runtime invocation/job metrics and estimated cost records.",
        "Written by streaming runtime processes after or during execution.",
    ),
    "streaming_data_contracts": (
        "Service-level JSON Schema contracts used to validate messages from shared streaming queues.",
        "Created and versioned by streaming contract setup/update flows.",
    ),
    "batch_destination": (
        "Reusable target destination metadata for batch loads.",
        "Created and validated by batch destination setup APIs.",
    ),
    "batch_jump_host": (
        "Reusable bastion/jump-host metadata for private source database access.",
        "Created by managed bastion provisioning or admin setup flows.",
    ),
    "batch_connection": (
        "Reusable source RDBMS connection metadata for batch ingestion.",
        "Created by batch source setup and reset to unvalidated when credentials or network settings change.",
    ),
    "control_plane_runtime_config": (
        "Environment-scoped runtime settings consumed by batch, streaming, DQ, and alerting services.",
        "Populated during bootstrap/deploy and patched by platform administration flows.",
    ),
    "batch_job": (
        "Batch-specific pipeline child and DAG generation unit.",
        "Created by batch job finalize/upsert flows; read by DAG generation.",
    ),
    "batch_table_config": (
        "Per-source-table batch load configuration and BigQuery routing metadata.",
        "Created from table selection/confirmation flows and patched by table configuration APIs.",
    ),
    "batch_column_config": (
        "Per-column metadata used to build SELECT lists, BigQuery schemas, merges, and DQ bindings.",
        "Created by column discovery and updated by column configuration or schema drift flows.",
    ),
    "batch_schema_change_log": (
        "Audit log of batch schema drift detected during schema sync.",
        "Written by generated Airflow DAG tasks during schema comparison.",
    ),
    "streaming_schema_change_log": (
        "Audit log of streaming contract/schema drift.",
        "Written by Dataflow drift detection or backend contract-sync flows.",
    ),
    "batch_run_log": (
        "Per-task Airflow execution audit for batch pipelines.",
        "Written by DAG utility functions during generated DAG execution.",
    ),
    "batch_target_state": (
        "Current operational state for each BigQuery batch target table.",
        "Updated by Airflow tasks that acquire/release write locks and record bootstrap readiness.",
    ),
    "batch_type_map": (
        "Seeded source database type to warehouse type mapping catalog.",
        "Seeded before table discovery and used whenever source columns are mapped to BigQuery types.",
    ),
    "dq_rule_catalog": (
        "Seeded catalog of available data-quality rule types.",
        "Seeded before users can bind DQ rules to streaming pipelines or batch tables.",
    ),
    "dq_rule_mapping": (
        "User-defined binding between a DQ rule and one streaming pipeline or batch table.",
        "Created from DQ configuration UI/API and read by DQ handlers.",
    ),
    "dq_run_log": (
        "Execution history for each DQ rule run.",
        "Written by Python DQ handlers after rule execution.",
    ),
    "pipeline_alert_config": (
        "Per-pipeline alert rules and notification targets.",
        "Created during deploy for default job-failure alerts and updated by alert settings APIs.",
    ),
    "batch_run_resource_log": (
        "Post-run Dataflow resource metrics for batch jobs.",
        "Written by Airflow after reading Dataflow Monitoring API metrics.",
    ),
    "platform_config": (
        "Deployment-time platform resource references from Terraform/bootstrap outputs.",
        "Populated by bootstrap scripts and read by backend/UI/runtime services.",
    ),
    "rbac_permissions": (
        "Seeded role-to-capability matrix used by backend authorization and UI feature gating.",
        "Seeded before RBAC checks are enforced and updated when capabilities change.",
    ),
}


EXAMPLE_OVERRIDES: dict[str, dict[str, str]] = {
    "environments": {
        "env_id": "11111111-1111-1111-1111-111111111111",
        "name": "prod",
        "gcp_project_id": "atg-events-prod",
        "region": "us-central1",
        "default_network": "projects/atg-events-prod/global/networks/platform-vpc",
    },
    "pipelines": {
        "name": "orders-streaming-prod",
        "pipeline_type": "streaming",
        "state": "active",
    },
    "streaming_connectors": {
        "type": "aws_sqs_source",
        "config": json.dumps(
            {
                "queue_url": "https://sqs.us-east-1.amazonaws.com/123456789012/orders",
                "aws_region": "us-east-1",
                "batch_size": 10,
            }
        ),
        "secret_ref": "projects/atg-events-prod/secrets/aws-sqs-orders",
        "payload_encryption_mode": "kms_encrypted",
        "status": "active",
    },
    "streaming_data_contracts": {
        "service_name": "order-service",
        "service_identifier_field": "source_service",
        "service_identifier_value": "ORDER",
        "contract_schema": json.dumps(
            {
                "type": "object",
                "required": ["order_id", "created_at"],
                "properties": {"order_id": {"type": "string"}},
            }
        ),
    },
    "batch_connection": {
        "db_type": "postgres",
        "jdbc_url": "jdbc:postgresql://orders-db.example.internal:5432/app",
        "driver_class": "org.postgresql.Driver",
        "driver_jar_gcs": "gs://atg-events-artifacts/batch/drivers/postgresql-42.7.3.jar",
        "secret_ref": "projects/atg-events-prod/secrets/orders-rds-credentials",
        "connection_mode": "ssh_tunnel",
        "control_plane_role_arn": "arn:aws:iam::123456789012:role/extfr-batch-control-plane",
    },
    "batch_table_config": {
        "source_schema": "orders_db",
        "source_table": "orders",
        "target_project": "atg-events-prod",
        "target_dataset": "orders_db",
        "target_table": "orders",
        "target_staging_dataset": "orders_db_stg",
        "load_type": "INCREMENTAL",
        "scd_type": "SCD1",
        "merge_key": "order_id",
        "incremental_column": "updated_at",
        "incremental_bq_aggr": "FORMAT_TIMESTAMP('%Y%m%d%H%M%S', MAX(updated_at))",
        "incremental_default": "19700101000000",
        "filter_condition": "status != 'deleted'",
        "schedule": "0 2 * * *",
        "expected_data_size": "large",
    },
    "batch_column_config": {
        "column_name": "order_id",
        "target_data_type": "STRING",
        "source_cast_expr": "TO_CHAR(%s,'YYYY-MM-DD HH24:MI:SS')",
    },
    "batch_type_map": {
        "source_db_type": "postgres",
        "source_data_type": "TIMESTAMP",
        "bq_data_type": "TIMESTAMP",
        "bq_staging_data_type": "STRING",
    },
    "dq_rule_catalog": {
        "rule_name": "Not Null",
        "rule_level": "column",
        "rule_fn_name": "not_null",
        "stored_procedure_name": "SpColumnValuesNullCheck",
        "config_schema": '{"type":"object","properties":{},"additionalProperties":false}',
        "job_type": "both",
    },
    "dq_rule_mapping": {
        "column_name": "order_id",
        "config": '{"columns":["order_id"]}',
        "dq_phase": "post_load",
    },
    "pipeline_alert_config": {
        "alert_type": "job_failure",
        "recipients": '["ops@example.com"]',
        "notification_groups": '[{"name":"Data Ops","emails":["ops@example.com"]}]',
        "threshold": '{"failure_rate_pct":10}',
        "report_cron": "0 8 * * *",
    },
    "platform_config": {
        "config_key": "api_gateway_url",
        "config_value": "https://api-gateway.example.com",
        "config_type": "url",
    },
    "control_plane_runtime_config": {
        "config_key": "composer_dags_bucket",
        "config_value": "gs://atg-events-prod-composer-dags",
    },
    "rbac_permissions": {
        "role": "developer",
        "capability": "pipeline.write",
        "scopes": "[]",
    },
}


@dataclass
class Column:
    name: str
    data_type: str
    raw: str
    inline_comment: str = ""


@dataclass
class TableDef:
    name: str
    body: str
    columns: list[Column] = field(default_factory=list)
    constraints: list[str] = field(default_factory=list)
    indexes: list[str] = field(default_factory=list)
    table_comment: str = ""
    column_comments: dict[str, str] = field(default_factory=dict)


def clean_sql_text(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip()).strip(" '")


def split_top_level(body: str) -> list[str]:
    parts: list[str] = []
    current: list[str] = []
    depth = 0
    in_single = False
    i = 0
    while i < len(body):
        ch = body[i]
        nxt = body[i + 1] if i + 1 < len(body) else ""
        if ch == "'" and not (in_single and nxt == "'"):
            in_single = not in_single
        elif ch == "'" and in_single and nxt == "'":
            current.append(ch)
            current.append(nxt)
            i += 2
            continue
        elif not in_single:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
            elif ch == "," and depth == 0:
                item = "".join(current).strip()
                if item:
                    parts.append(item)
                current = []
                i += 1
                continue
        current.append(ch)
        i += 1
    item = "".join(current).strip()
    if item:
        parts.append(item)
    return parts


def find_matching_paren(sql: str, open_index: int) -> int:
    depth = 0
    in_single = False
    i = open_index
    while i < len(sql):
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < len(sql) else ""
        if ch == "'" and not (in_single and nxt == "'"):
            in_single = not in_single
        elif ch == "'" and in_single and nxt == "'":
            i += 2
            continue
        elif not in_single:
            if ch == "(":
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0:
                    return i
        i += 1
    raise ValueError("No matching parenthesis found")


def parse_comment_value(sql: str, start: int) -> tuple[str, int]:
    is_index = sql.find(" IS ", start) + 4
    while is_index < len(sql) and sql[is_index].isspace():
        is_index += 1
    if sql.startswith("$$", is_index):
        end = sql.find("$$", is_index + 2)
        value = sql[is_index + 2 : end]
        semi = sql.find(";", end + 2)
        return clean_sql_text(value), semi + 1
    if sql[is_index] == "'":
        i = is_index + 1
        chars: list[str] = []
        while i < len(sql):
            if sql[i] == "'":
                if i + 1 < len(sql) and sql[i + 1] == "'":
                    chars.append("'")
                    i += 2
                    continue
                semi = sql.find(";", i)
                return clean_sql_text("".join(chars)), semi + 1
            chars.append(sql[i])
            i += 1
    semi = sql.find(";", is_index)
    return clean_sql_text(sql[is_index:semi]), semi + 1


def parse_comments(sql: str) -> tuple[dict[str, str], dict[tuple[str, str], str]]:
    table_comments: dict[str, str] = {}
    column_comments: dict[tuple[str, str], str] = {}
    table_pat = re.compile(r"COMMENT\s+ON\s+TABLE\s+([a-zA-Z_][\w]*)\s+IS\s+", re.IGNORECASE)
    column_pat = re.compile(
        r"COMMENT\s+ON\s+COLUMN\s+([a-zA-Z_][\w]*)\.([a-zA-Z_][\w]*)\s+IS\s+",
        re.IGNORECASE,
    )
    for match in table_pat.finditer(sql):
        value, _ = parse_comment_value(sql, match.start())
        table_comments[match.group(1)] = value
    for match in column_pat.finditer(sql):
        value, _ = parse_comment_value(sql, match.start())
        column_comments[(match.group(1), match.group(2))] = value
    return table_comments, column_comments


def parse_schema(sql: str) -> list[TableDef]:
    table_comments, column_comments = parse_comments(sql)
    table_pat = re.compile(
        r"CREATE\s+TABLE(?:\s+IF\s+NOT\s+EXISTS)?\s+([a-zA-Z_][\w]*)\s*\(",
        re.IGNORECASE,
    )
    tables: list[TableDef] = []
    for match in table_pat.finditer(sql):
        name = match.group(1)
        open_index = sql.find("(", match.end() - 1)
        close_index = find_matching_paren(sql, open_index)
        body = sql[open_index + 1 : close_index]
        table = TableDef(name=name, body=body)
        table.table_comment = table_comments.get(name, "")
        for (table_name, col_name), comment in column_comments.items():
            if table_name == name:
                table.column_comments[col_name] = comment
        for item in split_top_level(body):
            raw_item = re.sub(r"\s+", " ", item.strip())
            upper = raw_item.upper()
            if upper.startswith(("CONSTRAINT ", "PRIMARY KEY", "UNIQUE ", "CHECK ", "FOREIGN KEY")):
                table.constraints.append(raw_item)
                continue
            if " " not in raw_item:
                continue
            name_part, rest = raw_item.split(None, 1)
            col_name = name_part.strip('"')
            data_type = extract_type(rest)
            inline_comment = ""
            if "--" in raw_item:
                raw_item, inline_comment = raw_item.split("--", 1)
                inline_comment = clean_sql_text(inline_comment)
            table.columns.append(Column(col_name, data_type, raw_item.strip(), inline_comment))
        tables.append(table)

    for index_sql in re.finditer(
        r"CREATE\s+(?:UNIQUE\s+)?INDEX(?:\s+IF\s+NOT\s+EXISTS)?\s+[a-zA-Z_][\w]*\s+ON\s+([a-zA-Z_][\w]*)\s*\([^)]+\)(?:\s+WHERE\s+[^;]+)?;",
        sql,
        re.IGNORECASE | re.DOTALL,
    ):
        table_name = index_sql.group(1)
        for table in tables:
            if table.name == table_name:
                table.indexes.append(re.sub(r"\s+", " ", index_sql.group(0).strip()))
                break
    return tables


def extract_type(rest: str) -> str:
    keywords = [
        "PRIMARY",
        "NOT",
        "NULL",
        "DEFAULT",
        "REFERENCES",
        "CHECK",
        "UNIQUE",
        "CONSTRAINT",
        "COLLATE",
    ]
    tokens = rest.replace("\n", " ").split()
    collected: list[str] = []
    depth = 0
    for token in tokens:
        upper = token.upper()
        if depth == 0 and upper in keywords:
            break
        collected.append(token.rstrip(","))
        depth += token.count("(") - token.count(")")
    return " ".join(collected)


def extract_seed_sql(seed_sql: str, table_names: list[str]) -> str:
    blocks: list[str] = []
    for table_name in table_names:
        match = re.search(rf"INSERT\s+INTO\s+{re.escape(table_name)}\b", seed_sql, re.IGNORECASE)
        if not match:
            raise ValueError(f"Seed insert not found for {table_name}")
        end = seed_sql.find(";\n", match.start())
        if end == -1:
            end = seed_sql.find(";", match.start())
        block = seed_sql[match.start() : end + 1].strip()
        blocks.append(block)
    return "\n\n".join(blocks)


def primary_key(table: TableDef) -> str:
    cols = [c.name for c in table.columns if "PRIMARY KEY" in c.raw.upper()]
    for cons in table.constraints:
        match = re.search(r"PRIMARY\s+KEY\s*\(([^)]+)\)", cons, re.IGNORECASE)
        if match:
            cols.extend([x.strip() for x in match.group(1).split(",")])
    return ", ".join(dict.fromkeys(cols)) or "None declared in this table definition"


def foreign_keys(table: TableDef) -> str:
    refs: list[str] = []
    for col in table.columns:
        match = re.search(r"REFERENCES\s+([a-zA-Z_][\w]*)\s*\(([^)]+)\)", col.raw, re.IGNORECASE)
        if match:
            refs.append(f"{col.name} -> {match.group(1)}({match.group(2)})")
    for cons in table.constraints:
        if "REFERENCES" in cons.upper():
            refs.append(cons)
    return "; ".join(refs) if refs else "None"


def required_default(col: Column) -> str:
    raw_upper = col.raw.upper()
    parts: list[str] = []
    if "PRIMARY KEY" in raw_upper:
        parts.append("Primary key")
    elif "NOT NULL" in raw_upper:
        parts.append("Required")
    else:
        parts.append("Nullable")
    default = re.search(r"\bDEFAULT\s+(.+?)(?:\s+REFERENCES|\s+CHECK|\s+PRIMARY|\s+NOT\s+NULL|$)", col.raw, re.IGNORECASE)
    if default:
        parts.append(f"default {default.group(1).strip()}")
    return "; ".join(parts)


def describe_column(table: TableDef, col: Column) -> str:
    if col.name in table.column_comments:
        return table.column_comments[col.name]
    if col.inline_comment:
        return col.inline_comment
    name = col.name
    if name.endswith("_id"):
        return "Identifier for this row or a related entity."
    if name.endswith("_at"):
        return "Timestamp used for lifecycle, audit, or runtime correlation."
    if name.endswith("_by"):
        return "User or system principal responsible for the change."
    if name.endswith("_status") or name == "status":
        return "Current status value for workflow, validation, or runtime state."
    if name.endswith("_config") or name == "config":
        return "Structured JSON configuration consumed by the owning subsystem."
    if name.endswith("_name") or name == "name":
        return "Human-readable or stable resource name."
    if name.endswith("_type") or name == "type":
        return "Categorizes the row for validation and runtime behavior."
    if name.startswith("is_") or name.startswith("enable_") or name.endswith("_enabled") or name == "active":
        return "Boolean flag controlling whether the feature or row is active."
    if "error" in name:
        return "Error detail captured for troubleshooting."
    if "cost" in name:
        return "Estimated cost metric for reporting and prediction."
    if "bytes" in name:
        return "Byte count used for metrics, routing, or cost estimation."
    if "rows" in name:
        return "Row count metric captured during discovery, load, or validation."
    return "Metadata value used by the owning subsystem."


def example_for(table: TableDef, col: Column) -> str:
    overrides = EXAMPLE_OVERRIDES.get(table.name, {})
    if col.name in overrides:
        return overrides[col.name]
    name = col.name
    type_upper = col.data_type.upper()
    if name.endswith("_id") or "UUID" in type_upper:
        return "11111111-1111-1111-1111-111111111111"
    if name.endswith("_at") or "TIMESTAMP" in type_upper:
        return "2026-04-29 10:15:00"
    if name.endswith("_by") or name in {"created_by", "updated_by", "triggered_by"}:
        return "system"
    if "BOOL" in type_upper or "BOOLEAN" in type_upper or name.startswith("is_") or name.startswith("enable_"):
        return "true"
    if "INT" in type_upper or "SERIAL" in type_upper:
        return "10"
    if "DOUBLE" in type_upper or "NUMERIC" in type_upper:
        return "12.5"
    if "JSONB" in type_upper:
        return "{}"
    if name == "email" or name.endswith("_email"):
        return "service-account@atg-events-prod.iam.gserviceaccount.com"
    if "cron" in name or name == "schedule":
        return "0 2 * * *"
    if "region" in name:
        return "us-central1"
    if "project" in name:
        return "atg-events-prod"
    if "bucket" in name:
        return "gs://atg-events-prod-artifacts"
    if "arn" in name:
        return "arn:aws:iam::123456789012:role/example-role"
    if "url" in name:
        return "https://example.com/resource"
    if "dataset" in name:
        return "orders_db"
    if "table" in name:
        return "orders"
    if "schema" in name:
        return "orders_db"
    if "state" in name:
        return "active"
    return "example_value"


def add_code_block(document: Document, text: str) -> None:
    paragraph = document.add_paragraph()
    paragraph.style = "No Spacing"
    run = paragraph.add_run(text)
    run.font.name = "Courier New"
    run.font.size = Pt(8)


def add_table_rows(document: Document, table_def: TableDef) -> None:
    table = document.add_table(rows=1, cols=5)
    table.style = "Table Grid"
    headers = ["Column", "SQL type", "Required / default", "Description", "Example"]
    for idx, header in enumerate(headers):
        table.rows[0].cells[idx].text = header
    for col in table_def.columns:
        cells = table.add_row().cells
        cells[0].text = col.name
        cells[1].text = col.data_type
        cells[2].text = required_default(col)
        cells[3].text = describe_column(table_def, col)
        cells[4].text = example_for(table_def, col)


def add_table_section(document: Document, table_def: TableDef) -> None:
    document.add_heading(table_def.name, level=3)
    purpose, population = TABLE_NOTES.get(
        table_def.name,
        (
            table_def.table_comment or "Metadata table used by the control plane.",
            "Populated by the owning backend, runtime, or administration workflow.",
        ),
    )
    document.add_paragraph(f"Purpose: {table_def.table_comment or purpose}")
    document.add_paragraph(f"How it is populated or updated: {population}")
    document.add_paragraph(f"Primary key: {primary_key(table_def)}")
    document.add_paragraph(f"Foreign keys: {foreign_keys(table_def)}")
    if table_def.indexes:
        document.add_paragraph("Indexes and uniqueness:")
        for idx in table_def.indexes:
            document.add_paragraph(idx, style="List Bullet")
    if table_def.constraints:
        document.add_paragraph("Table constraints:")
        for constraint in table_def.constraints:
            document.add_paragraph(constraint, style="List Bullet")
    add_table_rows(document, table_def)


def build_docx(tables: list[TableDef], seed_sql: str) -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    document = Document()
    section = document.sections[0]
    section.orientation = WD_ORIENT.LANDSCAPE
    section.page_width, section.page_height = section.page_height, section.page_width
    section.left_margin = Inches(0.45)
    section.right_margin = Inches(0.45)
    section.top_margin = Inches(0.45)
    section.bottom_margin = Inches(0.45)

    styles = document.styles
    styles["Normal"].font.name = "Arial"
    styles["Normal"].font.size = Pt(9)

    document.add_heading("Metadata Tables Runbook", level=0)
    document.add_paragraph(
        "Detailed reference for the control-plane metadata schema. The source of truth is "
        "db/schema/control_plane_data_plane.sql. Seed SQL is copied from the current shared "
        "catalog inserts in batch/dag_generator/samples/seed_batch_test_data.sql."
    )

    document.add_heading("Required Seed Data", level=1)
    document.add_paragraph(
        "Insert these shared catalog rows before normal pipeline configuration or runtime use. "
        "batch_type_map is required for source-to-target type discovery, dq_rule_catalog is "
        "required before DQ rule bindings can be created, and rbac_permissions is required by "
        "authorization and UI capability checks. Demo/test environment, connection, job, table, "
        "and column rows are intentionally excluded."
    )
    add_code_block(document, seed_sql)

    document.add_heading("Metadata Model Overview", level=1)
    overview_items = [
        "environments scope all pipeline and platform metadata.",
        "pipelines is the shared parent for streaming and batch pipelines.",
        "streaming_pipelines and batch_job extend pipelines with type-specific metadata.",
        "Connector, destination, policy, schedule, table, column, DQ, alert, and runtime tables make the platform metadata-driven.",
        "Operational tables capture deployment history, audit events, run logs, schema drift, write locks, resource usage, and DQ outcomes.",
    ]
    for item in overview_items:
        document.add_paragraph(item, style="List Bullet")

    document.add_heading("Table Reference", level=1)
    table_map = {table.name: table for table in tables}
    added: set[str] = set()
    for group, names in TABLE_GROUPS.items():
        document.add_heading(group, level=2)
        for name in names:
            table = table_map.get(name)
            if table and name not in added:
                add_table_section(document, table)
                added.add(name)
    remaining = [table for table in tables if table.name not in added]
    if remaining:
        document.add_heading("Other Schema Tables", level=2)
        for table in remaining:
            add_table_section(document, table)

    document.add_paragraph().add_run().add_break(WD_BREAK.PAGE)
    document.add_heading("Coverage Check", level=1)
    document.add_paragraph(
        f"Documented {len(tables)} CREATE TABLE definitions from {SCHEMA_PATH.relative_to(ROOT)}."
    )
    document.add_paragraph(", ".join(table.name for table in tables))

    document.save(OUTPUT_PATH)


def validate_docx(tables: list[TableDef], seed_tables: list[str]) -> None:
    if not OUTPUT_PATH.exists():
        raise SystemExit(f"Missing output: {OUTPUT_PATH}")
    with zipfile.ZipFile(OUTPUT_PATH) as zf:
        xml = zf.read("word/document.xml").decode("utf-8")
    missing_tables = [table.name for table in tables if table.name not in xml]
    missing_seed = [name for name in seed_tables if name not in xml]
    if missing_tables:
        raise SystemExit(f"Missing table names in DOCX: {missing_tables}")
    if missing_seed:
        raise SystemExit(f"Missing seed table names in DOCX: {missing_seed}")


def main() -> None:
    schema_sql = SCHEMA_PATH.read_text()
    seed_file_sql = SEED_PATH.read_text()
    seed_tables = ["batch_type_map", "dq_rule_catalog", "rbac_permissions"]
    tables = parse_schema(schema_sql)
    seed_sql = extract_seed_sql(seed_file_sql, seed_tables)
    build_docx(tables, seed_sql)
    validate_docx(tables, seed_tables)
    print(f"Wrote {OUTPUT_PATH}")
    print(f"Documented {len(tables)} tables.")


if __name__ == "__main__":
    main()
