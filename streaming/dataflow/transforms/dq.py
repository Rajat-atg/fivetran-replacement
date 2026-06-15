"""Pre-load DQ DoFn for the Dataflow streaming job.

Delegates entirely to StreamingDQHandler from the shared DQ library
(data_quality/src/dq_handlers/stream_handler.py) to evaluate per-record
rules (dq_phase='pre_load') before BQ write.

Key design decisions:
setup()         — called once per worker process; imports StreamingDQHandler
                    with dq_phase='pre_load' so only pre-load rules are loaded.
                    Deferred import is required because the Dataflow worker
                    classpath is assembled after serialisation.
process()       — calls handler.process_event() per event; non-fatal on error.
finish_bundle() — calls handler.flush_to_db() at bundle boundaries to write
                    accumulated pass/fail counts to dq_run_log. This gives bounded
                    latency on DQ writes without a DB round-trip per record.

The job_id (Dataflow job ID) is passed as streaming_run_id in dq_run_log, which
is consistent with the schema comment and mirrors how CF passes its instance_id.

Post-load DQ (full-table BQ SP execution) is handled separately by
StreamingPostLoadDQRunner in utils/post_dq.py.
"""
import logging
import os
from typing import Any

import apache_beam as beam

from utils.db import get_db_connection
from utils.post_dq import StreamingPostLoadDQRunner

logger = logging.getLogger(__name__)


def _register_instance(pipeline_id: str, job_id: str) -> None:
    conn = get_db_connection()
    cur = conn.cursor()
    instance_id = f"df-{job_id}"
    cur.execute(
        """
        INSERT INTO streaming_instance_registry (
            instance_id, pipeline_id, runtime_type,
            status, events_processed, failures, started_at, triggered_by
        ) VALUES (%s, %s, 'dataflow', 'running', 0, 0, NOW(), 'dataflow_job')
        ON CONFLICT (instance_id) DO UPDATE SET
            status     = 'running',
            started_at = NOW()
        """,
        (instance_id, pipeline_id),
    )
    cur.close()


def _deregister_instance(job_id: str) -> None:
    conn = get_db_connection()
    cur = conn.cursor()
    cur.execute(
        """
        UPDATE streaming_instance_registry
        SET    status = 'draining', ended_at = NOW()
        WHERE  instance_id = %s
        """,
        (f"df-{job_id}",),
    )
    cur.close()


class RunDQFn(beam.DoFn):
    def __init__(
        self,
        pipeline_id: str,
        bq_project: str,
        bq_dataset: str,
        bq_table: str,
        runtime_env: dict[str, str],
    ):
        self._pipeline_id = pipeline_id
        self._bq_project = bq_project
        self._bq_dataset = bq_dataset
        self._bq_table = bq_table
        self._runtime_env = runtime_env
        self._job_id = ""
        self._handler = None
        self._post_dq_runner = None

    def setup(self):
        """Initialise StreamingDQHandler once per worker process."""
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)
        self._job_id = os.environ.get("DATAFLOW_JOB_ID", "")
        try:
            import sys
            dq_path = os.path.join(os.path.dirname(__file__), '..', '..', '..', '..', 'data_quality', 'src')
            dq_path = os.path.abspath(dq_path)

            if dq_path not in sys.path:
                sys.path.insert(0, dq_path)
            from dq_handlers.stream_handler import StreamingDQHandler

            self._handler = StreamingDQHandler(
                pipeline_id=self._pipeline_id,
                get_conn=get_db_connection,
                dq_phase="pre_load",
            )
            logger.info(
                "RunDQFn: loaded %d pre_load rule(s) for pipeline %s",
                len(self._handler.rule_cache), self._pipeline_id,
            )
        except Exception as exc:
            logger.warning(
                "RunDQFn: failed to initialise StreamingDQHandler — DQ disabled: %s", exc
            )
            self._handler = None

        if self._job_id:
            try:
                _register_instance(self._pipeline_id, self._job_id)
                logger.info(
                    "RunDQFn: registered Dataflow instance df-%s for pipeline %s",
                    self._job_id,
                    self._pipeline_id,
                )
            except Exception as exc:
                logger.warning("RunDQFn: instance registry update failed: %s", exc)

        try:
            self._post_dq_runner = StreamingPostLoadDQRunner(
                pipeline_id=self._pipeline_id,
                job_id=self._job_id or "unknown",
                bq_project=self._bq_project,
                bq_dataset=self._bq_dataset,
                bq_table=self._bq_table,
            )
            self._post_dq_runner.start()
        except Exception as exc:
            logger.warning("RunDQFn: failed to start post-load DQ runner: %s", exc)

    def teardown(self):
        if self._post_dq_runner:
            self._post_dq_runner.stop()
        if self._job_id:
            try:
                _deregister_instance(self._job_id)
            except Exception as exc:
                logger.warning("RunDQFn: instance deregistry update failed: %s", exc)

    def process(self, event: dict[str, Any], *args, **kwargs):
        if self._handler and self._handler.rule_cache:
            try:

                logger.info("DQ process: event keys=%s event_id=%s pipeline_id=%s", 
                       list(event.keys()), 
                       event.get("event_id"),
                       event.get("pipeline_id"))
                
                failed_rules = self._handler.process_event(event) or []
                event["_dq_failures"] = failed_rules
                if failed_rules:
                    event["_dq_last_error"] = "DQ"
                    logger.info(
                        "DQ pre-load failure: pipeline=%s event_id=%s failed_rules=%s",
                        self._pipeline_id,
                        event.get("event_id"),
                        failed_rules,
                    )
            except Exception as exc:
                logger.warning("DQ pre-load process_event failed (non-fatal): %s", exc)
                event["_dq_failures"] = []
        yield event

    def finish_bundle(self):
        """Flush accumulated DQ counts to dq_run_log at each bundle boundary."""
        if self._handler and self._handler._accumulator:
            try:
                ids = self._handler.flush_to_db(instance_id=self._job_id)
                if ids:
                    logger.info(
                        "DQ pre-load flush: wrote %d dq_run_log row(s) for pipeline %s",
                        len(ids), self._pipeline_id,
                    )
            except Exception as exc:
                logger.warning("DQ pre-load flush_to_db failed (non-fatal): %s", exc)


def build_dq(
    pipeline_id: str,
    bq_project: str,
    bq_dataset: str,
    bq_table: str,
    runtime_env: dict[str, str],
) -> beam.PTransform:
    return "RunDQ" >> beam.ParDo(
        RunDQFn(pipeline_id, bq_project, bq_dataset, bq_table, runtime_env)
    )