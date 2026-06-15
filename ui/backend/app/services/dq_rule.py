# List Data Quality Rules
from typing import Optional, List, Dict
import psycopg2
import psycopg2.extras


def format_rule_name(rule_code: str) -> str:
    return rule_code.replace("_", " ").title()


def get_dq_rules(
    *,
    db_conn: psycopg2.extensions.connection,
    job_type: Optional[str] = None,
) -> List[Dict]:

    base_query = """
        SELECT 
            rule_id,
            rule_name,
            rule_level,
            description,
            job_type,
            config_schema
        FROM dq_rule_catalog
    """

    params = []

    # Dynamic filter for job type
    if job_type:
        base_query += " WHERE job_type = %s"
        params.append(job_type.upper())

    with db_conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(base_query, params)
        rows = cur.fetchall()

    rules = []

    for row in rows:
        rule_code = row["rule_name"]

        rules.append({
            "rule_id": str(row["rule_id"]),
            "rule_code": rule_code,
            "rule_name": format_rule_name(rule_code),
            "rule_level": row["rule_level"],
            "description": row["description"],
            "job_type": row["job_type"].lower(),
            "config_schema": row["config_schema"] or {}
        })

    return rules