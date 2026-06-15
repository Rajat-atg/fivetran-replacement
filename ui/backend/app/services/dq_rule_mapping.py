# import os
# from dotenv import load_dotenv
# from typing import Dict, List
# import psycopg2
# import psycopg2.extras
# import uuid

# load_dotenv()

# # Read BigQuery project from .env
# BQ_PROJECT = os.getenv("GCP_PROJECT_ID")


# def validate_target(mapping: Dict):
#     """
#     Ensures exactly one target scope is set.
#     """

#     targets = [
#         mapping.get("pipeline_id"),
#         mapping.get("table_config_id"),
#         mapping.get("dataset_id"),
#     ]

#     if sum(x is not None for x in targets) != 1:
#         raise ValueError(
#             "Exactly one of pipeline_id, table_config_id, dataset_id must be set"
#         )


# def validate_config_schema(rule_schema: Dict, config: Dict):
#     """
#     Validates config against rule config_schema.
#     """

#     if not rule_schema and config:
#         raise ValueError("Config must be empty for this rule")

#     for key in config:
#         if key not in rule_schema:
#             raise ValueError(f"Invalid config key: {key}")


# def create_dq_mappings(
#     *,
#     db_conn: psycopg2.extensions.connection,
#     mappings: List[Dict],
# ) -> Dict:

#     results = []

#     with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:

#         for mapping in mappings:

#             validate_target(mapping)

#             # Determine scope
#             pipeline_id = mapping.get("pipeline_id")
#             table_config_id = mapping.get("table_config_id")

#             dataset_id = mapping.get("dataset_id")

#             bq_project = None
#             bq_dataset = None

#             column_name = mapping.get("column_name")

#             if dataset_id:
#                 bq_project = BQ_PROJECT
#                 bq_dataset = dataset_id
#                 column_name = None   # dataset rules cannot have column_name

#             # Fetch rule metadata
#             cur.execute(
#                 """
#                 SELECT rule_name, config_schema
#                 FROM dq_rule_catalog
#                 WHERE rule_id = %s
#                 """,
#                 (mapping["rule_id"],),
#             )

#             rule = cur.fetchone()

#             if not rule:
#                 raise ValueError("Invalid rule_id")

#             validate_config_schema(rule["config_schema"] or {}, mapping["config"])

#             mapping_id = str(uuid.uuid4())

#             cur.execute(
#                 """
#                 INSERT INTO dq_rule_mapping
#                 (
#                     mapping_id,
#                     pipeline_id,
#                     table_config_id,
#                     bq_project,
#                     bq_dataset,
#                     column_name,
#                     rule_id,
#                     config,
#                     enabled,
#                     created_at,
#                     created_by,
#                     updated_at,
#                     updated_by
#                 )
#                 VALUES (%s,%s,%s,%s,%s,%s,%s,%s,TRUE,NOW(),'system',NOW(),'system')
#                 RETURNING mapping_id
#                 """,
#                 (
#                     mapping_id,
#                     pipeline_id,
#                     table_config_id,
#                     bq_project,
#                     bq_dataset,
#                     column_name,
#                     mapping["rule_id"],
#                     psycopg2.extras.Json(mapping["config"]),
#                 ),
#             )

#             results.append(
#                 {
#                     "mapping_id": mapping_id,
#                     "rule_code": rule["rule_name"],
#                     "column_name": column_name,
#                     "config": mapping["config"],
#                     "enabled": True,
#                 }
#             )

#     db_conn.commit()

#     return {
#         "saved": len(results),
#         "mappings": results,
#     }

from typing import Dict, List
import psycopg2
import psycopg2.extras
import uuid


def validate_target(mapping: Dict):
    """
    Ensures exactly one target scope is set (streaming pipeline XOR batch table).
    """

    targets = [
        mapping.get("pipeline_id"),
        mapping.get("table_config_id"),
    ]

    if sum(x is not None for x in targets) != 1:
        raise ValueError(
            "Exactly one of pipeline_id or table_config_id must be set"
        )


def validate_config_schema(rule_schema: Dict, config: Dict):
    """
    Validates config against rule config_schema.
    """

    if not rule_schema and config:
        raise ValueError("Config must be empty for this rule")

    for key in config:
        if key not in rule_schema:
            raise ValueError(f"Invalid config key: {key}")


def create_dq_mappings(
    *,
    db_conn: psycopg2.extensions.connection,
    mappings: List[Dict],
) -> Dict:

    results = []

    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:

        for mapping in mappings:

            validate_target(mapping)

            # Determine scope
            streaming_pipeline_id = mapping.get("pipeline_id")
            table_config_id = mapping.get("table_config_id")

            column_name = mapping.get("column_name")
            column_config_id = mapping.get("column_config_id")
            auto_generated = bool(mapping.get("auto_generated", False))

            # Fetch rule metadata
            cur.execute(
                """
                SELECT rule_name, config_schema
                FROM dq_rule_catalog
                WHERE rule_id = %s
                """,
                (mapping["rule_id"],),
            )

            rule = cur.fetchone()

            if not rule:
                raise ValueError("Invalid rule_id")

            validate_config_schema(rule["config_schema"] or {}, mapping.get("config") or {})

            mapping_id = str(uuid.uuid4())

            cur.execute(
                """
                INSERT INTO dq_rule_mapping
                (
                    mapping_id,
                    streaming_pipeline_id,
                    table_config_id,
                    column_name,
                    column_config_id,
                    rule_id,
                    config,
                    auto_generated,
                    enabled,
                    created_at,
                    created_by,
                    updated_at,
                    updated_by
                )
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,TRUE,NOW(),'system',NOW(),'system')
                RETURNING mapping_id
                """,
                (
                    mapping_id,
                    streaming_pipeline_id,
                    table_config_id,
                    column_name,
                    column_config_id,
                    mapping["rule_id"],
                    psycopg2.extras.Json(mapping.get("config") or {}),
                    auto_generated,
                ),
            )

            results.append(
                {
                    "mapping_id": mapping_id,
                    "rule_name": rule["rule_name"],
                    "column_name": column_name,
                    "config": mapping.get("config") or {},
                    "auto_generated": auto_generated,
                    "enabled": True,
                }
            )

    db_conn.commit()

    return {
        "saved": len(results),
        "mappings": results,
    }