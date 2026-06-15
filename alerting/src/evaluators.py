"""
Daily summary evaluators — query the DB for all job outcomes within the
given UTC window and return structured summary dicts.
"""
import logging
from datetime import datetime
from db import get_connection

logger = logging.getLogger(__name__)


def get_streaming_summary(window_start: datetime, window_end: datetime) -> list[dict]:
    """
    Returns one row per pipeline that had at least one invocation in the window.
    Includes resource consumption from streaming_instance_registry.
    """
    sql = """
        SELECT
            r.pipeline_id,
            pip.name                                            AS pipeline_name,
            COUNT(*)                                            AS invocations,
            SUM(r.events_processed)                             AS total_events,
            SUM(r.failures)                                     AS total_failures,
            ROUND(SUM(r.cpu_seconds)::numeric, 2)               AS total_cpu_seconds,
            ROUND(SUM(r.memory_gb_seconds)::numeric, 4)         AS total_memory_gb_seconds,
            ROUND(SUM(r.estimated_cost_usd)::numeric, 6)        AS total_cost_usd,
            COUNT(*) FILTER (WHERE r.status = 'failed')         AS failed_invocations,
            MAX(r.ended_at)                                     AS last_ended_at
        FROM streaming_instance_registry r
        -- streaming_pipelines has no name; join the parent pipelines table
        LEFT JOIN pipelines pip ON pip.pipeline_id = r.pipeline_id
        WHERE r.started_at >= %(start)s
          AND r.started_at <  %(end)s
        GROUP BY r.pipeline_id, pip.name
        ORDER BY pip.name;
    """
    return _query(sql, {"start": window_start, "end": window_end})


def get_batch_summary(window_start: datetime, window_end: datetime) -> list[dict]:
    """
    Returns one row per batch job that had at least one run in the window.
    Joins batch_run_resource_log for CPU, memory, and cost data.
    """
    sql = """
        SELECT
            j.job_id,
            pip.name                                                AS job_name,
            COUNT(DISTINCT r.run_log_id)                            AS runs,
            SUM(r.rows_extracted)                                   AS total_rows_extracted,
            SUM(r.rows_upserted)                                    AS total_rows_upserted,
            COUNT(*) FILTER (WHERE r.status = 'failed')             AS failed_runs,
            COUNT(*) FILTER (WHERE r.status = 'success')            AS success_runs,
            MAX(r.end_time)                                         AS last_end_time,
            STRING_AGG(r.error_message, ' | ')
                FILTER (WHERE r.error_message IS NOT NULL)          AS error_messages,
            ROUND(SUM(rl.cpu_hours)::numeric, 4)                    AS total_cpu_hours,
            ROUND(SUM(rl.memory_gb_hours)::numeric, 4)              AS total_memory_gb_hours,
            SUM(rl.shuffle_bytes)                                   AS total_shuffle_bytes,
            ROUND(SUM(rl.estimated_cost_usd)::numeric, 6)           AS total_cost_usd
        FROM batch_run_log r
        -- batch_run_log has table_config_id, not job_id — join through batch_table_config
        LEFT JOIN batch_table_config tc  ON tc.table_config_id = r.table_config_id
        LEFT JOIN batch_job j            ON j.job_id           = tc.job_id
        -- batch_job has no job_name; name lives in the parent pipelines table
        LEFT JOIN pipelines pip          ON pip.pipeline_id    = j.job_id
        LEFT JOIN batch_run_resource_log rl ON rl.run_log_id   = r.run_log_id
        WHERE r.start_time >= %(start)s
          AND r.start_time <  %(end)s
        GROUP BY j.job_id, pip.name
        ORDER BY pip.name;
    """
    return _query(sql, {"start": window_start, "end": window_end})


def get_dq_summary(window_start: datetime, window_end: datetime) -> list[dict]:
    """
    Returns one row per pipeline/job that had DQ checks in the window.
    Handles both streaming (streaming_pipeline_id) and batch (table_config_id) scope.
    """
    sql = """
        SELECT
            -- dq_run_log uses streaming_pipeline_id, not pipeline_id
            COALESCE(d.streaming_pipeline_id::text, tc.job_id::text)  AS pipeline_id,
            COALESCE(pip_s.name, pip_b.name)                          AS pipeline_name,
            COUNT(*)                                                   AS dq_runs,
            -- dq_run_log has rows_checked/rows_failed, not rules_evaluated/passed/failed
            SUM(d.rows_checked)                                        AS total_rules,
            SUM(d.rows_checked - COALESCE(d.rows_failed, 0))          AS passed_rules,
            SUM(COALESCE(d.rows_failed, 0))                            AS failed_rules,
            ROUND(AVG(d.pass_rate_pct)::numeric, 2)                    AS avg_pass_rate_pct,
            COUNT(*) FILTER (WHERE d.status = 'FAILURE')               AS failed_runs,
            MAX(d.executed_at)                                         AS last_executed_at
        FROM dq_run_log d
        -- Streaming scope: join pipelines via streaming_pipeline_id
        LEFT JOIN pipelines pip_s ON pip_s.pipeline_id = d.streaming_pipeline_id
        -- Batch scope: resolve job_id via table_config, then up to pipelines
        LEFT JOIN batch_table_config tc  ON tc.table_config_id = d.table_config_id
        LEFT JOIN pipelines pip_b        ON pip_b.pipeline_id  = tc.job_id
        WHERE d.executed_at >= %(start)s
          AND d.executed_at <  %(end)s
        GROUP BY
            COALESCE(d.streaming_pipeline_id::text, tc.job_id::text),
            COALESCE(pip_s.name, pip_b.name)
        ORDER BY pipeline_name;
    """
    return _query(sql, {"start": window_start, "end": window_end})


def get_summary_recipients(notification_groups: list[str]) -> list[str]:
    """
    Looks up pipeline_alert_config for daily_summary alert type and returns
    all configured recipients.
    """
    sql = """
        SELECT DISTINCT jsonb_array_elements_text(recipients) AS email
        FROM pipeline_alert_config
        WHERE alert_type = 'daily_summary'
          AND enabled = TRUE          -- column is 'enabled', not 'is_active'
        UNION
        SELECT DISTINCT jsonb_array_elements_text(grp->'emails') AS email
        FROM pipeline_alert_config,
             jsonb_array_elements(notification_groups) AS grp
        WHERE alert_type = 'daily_summary'
          AND enabled = TRUE;
    """
    rows = _query(sql, {})
    return [r["email"] for r in rows if r.get("email")]


def _query(sql: str, params: dict) -> list[dict]:
    try:
        conn = get_connection()
        with conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [desc[0] for desc in cur.description]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
    except Exception as e:
        logger.error("DB query failed: %s", e)
        return []
    finally:
        try:
            conn.close()
        except Exception:
            pass