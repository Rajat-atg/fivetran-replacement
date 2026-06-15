import uuid
import json
import os
import time as _time
from typing import List, Dict

import psycopg2
import psycopg2.extras
from google.cloud import bigquery


class BatchDQHandler:
    """
    Batch Data Quality Handler

    Responsibilities:
    -----------------
    1. Load DQ rules for a table from Postgres (psycopg2)
    2. Fetch table metadata from Postgres
    3. Execute BQ stored procedures — SPs compute and return results via OUT params
    4. Write dq_run_log rows to Postgres (BQ SPs no longer log to BQ)

    Notes:
    ------
    - DQ rule violations (FAILURE status) are logged but do NOT raise.
    - Infrastructure/runtime errors DO raise so the Airflow task fails.
    """

    def __init__(self, pg_conn_str: str):
        self.pg_conn_str = pg_conn_str
        self.bq_client = bigquery.Client()

        # BQ dataset where SPs live — resolved at runtime as
        # {project}.{dq_dataset}.{sp_name}. Airflow does not provide env vars
        # reliably, so platform_config is the source of truth.
        platform_config = self._load_platform_config(
            "target_project",
            "bq_project",
            "bq_dq_dataset",
        )
        self.project = (
            platform_config.get("target_project")
            or platform_config.get("bq_project")
            or os.getenv("DQ_PROJECT")
        )
        if not self.project:
            raise ValueError(
                "DQ BigQuery project is not configured. Set platform_config.target_project "
                "(or legacy platform_config.bq_project)."
            )

        self.dq_dataset = (
            platform_config.get("bq_dq_dataset")
            or os.getenv("DQ_DATASET")
            or "DataQuality"
        )

    def _load_platform_config(self, *keys: str) -> Dict[str, str]:
        """Load selected platform_config values from Postgres."""
        if not keys:
            return {}
        conn = psycopg2.connect(self.pg_conn_str)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT config_key, config_value
                    FROM platform_config
                    WHERE config_key = ANY(%s)
                    """,
                    (list(keys),),
                )
                return {
                    str(key): str(value).strip()
                    for key, value in cur.fetchall()
                    if value is not None and str(value).strip()
                }
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # RULE LOADING (Postgres)
    # ------------------------------------------------------------------ #

    def _load_rules(self, table_config_id: str) -> List[Dict]:
        """Load all enabled DQ rules for a batch table from Postgres."""
        conn = psycopg2.connect(self.pg_conn_str)
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT
                        m.mapping_id,
                        m.config,
                        m.column_config_id,
                        c.rule_name,
                        c.rule_level,
                        c.stored_procedure_name
                    FROM dq_rule_mapping m
                    JOIN dq_rule_catalog c ON m.rule_id = c.rule_id
                    WHERE m.enabled = TRUE
                      AND m.table_config_id = %s::uuid
                    """,
                    (table_config_id,),
                )
                return [dict(row) for row in cur.fetchall()]
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # TABLE METADATA (Postgres)
    # ------------------------------------------------------------------ #

    def _get_table_metadata(self, table_config_id: str) -> Dict:
        """Fetch table metadata required by DQ SPs from Postgres."""
        conn = psycopg2.connect(self.pg_conn_str)
        try:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(
                    """
                    SELECT
                        bq_project  AS project_id,
                        bq_dataset  AS database_name,
                        table_name
                    FROM batch_table_config
                    WHERE table_config_id = %s::uuid
                    """,
                    (table_config_id,),
                )
                row = cur.fetchone()
                if not row:
                    raise ValueError(f"No table metadata found for table_config_id={table_config_id}")
                return dict(row)
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # SP EXECUTION (BigQuery scripting with OUT params)
    # ------------------------------------------------------------------ #

    def _execute_rule(
        self,
        rule: Dict,
        table_config_id: str,
        dag_run_id: str,
        table_metadata: Dict,
    ) -> Dict:
        """
        Execute a BQ stored procedure and return the OUT param results.

        The SP signature is:
            SpName(v_parameters STRING, OUT o_status, OUT o_rows_checked, ...)

        The SP only computes; this method logs results to Postgres afterwards.
        """
        sp_fn_name = rule.get("stored_procedure_name")
        if not sp_fn_name:
            raise ValueError(
                f"stored_procedure_name missing for rule '{rule.get('rule_name')}'"
            )

        sp_full = f"`{self.project}.{self.dq_dataset}.{sp_fn_name}`"

        # Merge table metadata + rule config into parameters JSON
        params = {**table_metadata, **rule.get("config", {})}
        # Escape single quotes for safe SQL embedding
        v_params_json = json.dumps(params).replace("'", "''")

        script = f"""
        DECLARE o_status       STRING  DEFAULT NULL;
        DECLARE o_rows_checked INT64   DEFAULT NULL;
        DECLARE o_rows_failed  INT64   DEFAULT NULL;
        DECLARE o_pass_rate    FLOAT64 DEFAULT NULL;
        DECLARE o_status_msg   STRING  DEFAULT NULL;
        DECLARE o_execution_ms INT64   DEFAULT NULL;
        DECLARE o_view_name    STRING  DEFAULT NULL;

        CALL {sp_full}(
            '{v_params_json}',
            o_status,
            o_rows_checked,
            o_rows_failed,
            o_pass_rate,
            o_status_msg,
            o_execution_ms,
            o_view_name
        );

        SELECT
            o_status        AS status,
            o_rows_checked  AS rows_checked,
            o_rows_failed   AS rows_failed,
            o_pass_rate     AS pass_rate_pct,
            o_status_msg    AS status_message,
            o_execution_ms  AS execution_ms,
            o_view_name     AS view_name;
        """

        job = self.bq_client.query(script)
        rows = list(job.result())

        if not rows:
            return {
                "status": "ERROR",
                "status_message": "SP returned no result rows",
                "rows_checked": None,
                "rows_failed": None,
                "pass_rate_pct": None,
                "execution_ms": None,
                "view_name": None,
            }

        return dict(rows[0])

    # ------------------------------------------------------------------ #
    # POSTGRES LOGGING
    # ------------------------------------------------------------------ #

    def _log_dq_run_to_postgres(
        self,
        dq_rule_mapping_id: str,
        table_config_id: str,
        dag_run_id: str,
        sp_result: Dict,
    ) -> None:
        """Write one dq_run_log row to Postgres for a completed rule execution."""
        dq_run_id = str(uuid.uuid4())
        conn = psycopg2.connect(self.pg_conn_str)
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO dq_run_log (
                        dq_run_id, dq_rule_mapping_id,
                        table_config_id,
                        dag_run_id,
                        rows_checked, rows_failed, pass_rate_pct,
                        status, status_message, execution_ms, view_name,
                        executed_at
                    ) VALUES (
                        %s::uuid, %s::uuid,
                        %s::uuid,
                        %s,
                        %s, %s, %s,
                        %s, %s, %s, %s,
                        NOW()
                    )
                    """,
                    (
                        dq_run_id,
                        dq_rule_mapping_id,
                        table_config_id,
                        dag_run_id,
                        sp_result.get("rows_checked"),
                        sp_result.get("rows_failed"),
                        sp_result.get("pass_rate_pct"),
                        sp_result.get("status", "ERROR"),
                        sp_result.get("status_message"),
                        sp_result.get("execution_ms"),
                        sp_result.get("view_name"),
                    ),
                )
            conn.commit()
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # MAIN ENTRYPOINT
    # ------------------------------------------------------------------ #

    def run(self, table_config_id: str, dag_run_id: str) -> list[dict]:
        """
        Execute all enabled DQ rules for a batch table.

        DQ rule violations (FAILURE status) are logged to Postgres but do NOT raise.
        Infrastructure/runtime errors DO raise so the Airflow task fails cleanly.

        Args:
            table_config_id: UUID of the batch_table_config row.
            dag_run_id:      Airflow dag_run_id for correlation.

        Returns:
            List of per-rule result summaries.
        """
        rules = self._load_rules(table_config_id)
        if not rules:
            print(f"[BatchDQHandler] No DQ rules for table_config_id={table_config_id}")
            return []

        table_metadata = self._get_table_metadata(table_config_id)
        results = []

        for rule in rules:
            sp_fn = rule.get("stored_procedure_name")
            if not sp_fn:
                print(
                    f"[BatchDQHandler] Skipping rule '{rule.get('rule_name')}' "
                    f"— no stored_procedure_name (streaming-only rule)"
                )
                continue

            t0 = int(_time.time() * 1000)
            try:
                sp_result = self._execute_rule(
                    rule=rule,
                    table_config_id=table_config_id,
                    dag_run_id=dag_run_id,
                    table_metadata=table_metadata,
                )
            except Exception as exc:
                # Infrastructure/runtime error — log ERROR and re-raise
                err_result = {
                    "status": "ERROR",
                    "status_message": str(exc),
                    "rows_checked": None,
                    "rows_failed": None,
                    "pass_rate_pct": None,
                    "execution_ms": int(_time.time() * 1000) - t0,
                    "view_name": None,
                }
                try:
                    self._log_dq_run_to_postgres(
                        dq_rule_mapping_id=rule["mapping_id"],
                        table_config_id=table_config_id,
                        dag_run_id=dag_run_id,
                        sp_result=err_result,
                    )
                except Exception:
                    pass  # Best-effort; don't mask the original error
                raise  # Re-raise → Airflow task fails

            # Log SUCCESS or FAILURE to Postgres (violations don't raise)
            self._log_dq_run_to_postgres(
                dq_rule_mapping_id=rule["mapping_id"],
                table_config_id=table_config_id,
                dag_run_id=dag_run_id,
                sp_result=sp_result,
            )

            results.append({
                "mapping_id": rule["mapping_id"],
                "rule_name":  rule.get("rule_name"),
                "status":     sp_result.get("status"),
            })

        return results
