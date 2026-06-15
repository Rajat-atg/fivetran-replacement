"""Post-load DQ background runner for the Dataflow streaming job.

Periodically executes BQ stored procedures for post_load rules mapped to
this streaming pipeline and logs results to dq_run_log using
streaming_pipeline_id + streaming_run_id (Dataflow job ID).

Design mirrors ContractCache (utils/contracts.py):
  - start() → initial run (best-effort) + background daemon thread
  - stop()  → signal thread to stop + one final run on shutdown

Rules loaded:
  dq_rule_mapping WHERE streaming_pipeline_id = ? AND dq_phase = 'post_load'
    AND enabled = TRUE AND stored_procedure_name IS NOT NULL
    AND job_type IN ('batch', 'both')

SP invocation is identical to BatchDQHandler._execute_rule():
  CALL {dq_project}.{dq_dataset}.{sp_fn}('{params_json}', OUT ...)
  params_json = {project_id, database_name (=bq_dataset), table_name} + rule config

Column targeting:
  - Single-column rules:   column_name is set in dq_rule_mapping
  - Composite-key rules:   column_name = NULL; {"columns": [...]} stored in config
  Both cases pass the full rule config into params_json — the SP receives
  whatever it needs (single column name or a columns array).

Why a new class rather than modifying BatchDQHandler:
  BatchDQHandler always writes table_config_id + dag_run_id to dq_run_log.
  Streaming post-load must write streaming_pipeline_id + streaming_run_id.
  Keeping them separate preserves the clean XOR invariant in dq_run_log.
"""
import json
import logging
import os
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import psycopg2.extras
from google.cloud import bigquery

from .db import get_db_connection

logger = logging.getLogger(__name__)

POST_DQ_INTERVAL_SECONDS = int(os.environ.get("POST_DQ_INTERVAL_SECONDS", "300"))


class StreamingPostLoadDQRunner:
    """Background thread that periodically executes BQ SPs for post_load DQ rules."""

    def __init__(
        self,
        pipeline_id: str,
        job_id: str,
        bq_project: str,
        bq_dataset: str,
        bq_table: str,
        get_conn: Optional[Callable] = None,
    ):
        """
        Args:
            pipeline_id: UUID of the streaming pipeline.
            job_id:      Dataflow job ID — used as streaming_run_id in dq_run_log.
            bq_project:  GCP project hosting the BQ target table.
            bq_dataset:  BQ dataset for the target table.
            bq_table:    BQ table name — passed to SPs so they know what to check.
            get_conn:    Zero-argument callable returning an open psycopg2 connection.
                         Defaults to utils.db.get_db_connection.
        """
        self._pipeline_id = pipeline_id
        self._job_id = job_id
        self._bq_project = bq_project
        self._bq_dataset = bq_dataset
        self._bq_table = bq_table
        self._get_conn = get_conn or get_db_connection

        # DQ project/dataset may differ from the pipeline's BQ project (e.g. centralised DQ)
        self._dq_project = os.environ.get("DQ_PROJECT", bq_project)
        self._dq_dataset = os.environ.get("DQ_DATASET", "DataQuality")

        self._bq_client: Optional[bigquery.Client] = None
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Run once immediately (best-effort), then start background poll thread."""
        try:
            self._run_once()
        except Exception:
            logger.exception("Post-load DQ: initial run failed (non-fatal)")

        self._thread = threading.Thread(
            target=self._poll_loop,
            daemon=True,
            name="post-dq-poll",
        )
        self._thread.start()
        logger.info(
            "Post-load DQ poll thread started (interval=%ds) for pipeline %s",
            POST_DQ_INTERVAL_SECONDS, self._pipeline_id,
        )

    def stop(self) -> None:
        """Signal background thread to stop, then perform one final DQ run."""
        self._stop_event.set()
        try:
            self._run_once()
        except Exception:
            logger.exception("Post-load DQ: final run on shutdown failed (non-fatal)")

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _get_bq_client(self) -> bigquery.Client:
        if self._bq_client is None:
            self._bq_client = bigquery.Client(project=self._bq_project)
        return self._bq_client

    def _poll_loop(self) -> None:
        while not self._stop_event.wait(POST_DQ_INTERVAL_SECONDS):
            try:
                self._run_once()
            except Exception:
                logger.exception("Post-load DQ poll iteration failed — will retry")

    def _run_once(self) -> None:
        """Load post_load rules and execute each SP."""
        rules = self._load_rules()
        if not rules:
            return

        table_metadata = {
            "project_id":    self._bq_project,
            "database_name": self._bq_dataset,
            "table_name":    self._bq_table,
        }

        for rule in rules:
            sp_fn = rule.get("stored_procedure_name")
            if not sp_fn:
                continue

            try:
                sp_result = self._execute_sp(sp_fn, rule.get("config") or {}, table_metadata)
            except Exception as exc:
                sp_result = {
                    "status": "ERROR",
                    "status_message": str(exc),
                    "rows_checked": None,
                    "rows_failed": None,
                    "pass_rate_pct": None,
                    "execution_ms": None,
                    "view_name": None,
                }
                logger.error(
                    "Post-load DQ SP '%s' failed for pipeline %s: %s",
                    sp_fn, self._pipeline_id, exc,
                )

            self._log_to_postgres(rule["mapping_id"], sp_result)

    # ------------------------------------------------------------------
    # Rule loading
    # ------------------------------------------------------------------

    def _load_rules(self) -> list[dict[str, Any]]:
        """Load post_load rules for this pipeline.

        Selects rules where:
          - streaming_pipeline_id = pipeline_id
          - dq_phase = 'post_load'
          - enabled = TRUE
          - stored_procedure_name IS NOT NULL (SP execution path only)
          - job_type IN ('batch', 'both')  — catalog-level gate
        """
        conn = self._get_conn()
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    m.mapping_id::text,
                    m.config,
                    r.rule_name,
                    r.stored_procedure_name
                FROM dq_rule_mapping m
                JOIN dq_rule_catalog r ON m.rule_id = r.rule_id
                WHERE m.streaming_pipeline_id = %s
                  AND m.dq_phase = 'post_load'
                  AND m.enabled = TRUE
                  AND r.stored_procedure_name IS NOT NULL
                  AND r.job_type IN ('batch', 'both')
                """,
                (self._pipeline_id,),
            )
            return [dict(row) for row in cur.fetchall()]

    # ------------------------------------------------------------------
    # SP execution — mirrors BatchDQHandler._execute_rule()
    # ------------------------------------------------------------------

    def _execute_sp(
        self,
        sp_fn_name: str,
        rule_config: dict,
        table_metadata: dict,
    ) -> dict[str, Any]:
        """Execute a BQ stored procedure and return OUT param results.

        SP signature (identical to batch path):
            SpName(v_parameters STRING,
                   OUT o_status, OUT o_rows_checked, OUT o_rows_failed,
                   OUT o_pass_rate, OUT o_status_msg, OUT o_execution_ms, OUT o_view_name)

        For composite-key uniqueness rules, rule_config contains {"columns": [...]} which
        is merged into params_json so the SP receives the full column set.
        """
        sp_full = f"`{self._dq_project}.{self._dq_dataset}.{sp_fn_name}`"
        params = {**table_metadata, **rule_config}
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
            o_status, o_rows_checked, o_rows_failed,
            o_pass_rate, o_status_msg, o_execution_ms, o_view_name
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

        bq = self._get_bq_client()
        job = bq.query(script)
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

    # ------------------------------------------------------------------
    # Postgres logging — streaming-scoped (streaming_pipeline_id, not table_config_id)
    # ------------------------------------------------------------------

    def _log_to_postgres(self, mapping_id: str, sp_result: dict[str, Any]) -> None:
        """Write one dq_run_log row scoped to streaming_pipeline_id.

        Uses streaming_pipeline_id + streaming_run_id (Dataflow job ID).
        This is the key difference from BatchDQHandler._log_dq_run_to_postgres()
        which writes table_config_id + dag_run_id.
        """
        dq_run_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        conn = self._get_conn()
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO dq_run_log (
                    dq_run_id, dq_rule_mapping_id,
                    streaming_pipeline_id, streaming_run_id,
                    rows_checked, rows_failed, pass_rate_pct,
                    status, status_message, execution_ms, view_name,
                    executed_at
                ) VALUES (
                    %s::uuid, %s::uuid,
                    %s::uuid, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s,
                    %s
                )
                """,
                (
                    dq_run_id,
                    mapping_id,
                    self._pipeline_id,
                    self._job_id,
                    sp_result.get("rows_checked"),
                    sp_result.get("rows_failed"),
                    sp_result.get("pass_rate_pct"),
                    sp_result.get("status", "ERROR"),
                    sp_result.get("status_message"),
                    sp_result.get("execution_ms"),
                    sp_result.get("view_name"),
                    now,
                ),
            )
        logger.info(
            "Post-load DQ logged: mapping=%s status=%s rows_checked=%s pipeline=%s",
            mapping_id, sp_result.get("status"),
            sp_result.get("rows_checked"), self._pipeline_id,
        )
