import json

from batch.utilities import dag_util


def _schema() -> str:
    return json.dumps(
        [
            {"name": "order_id", "type": "STRING"},
            {"name": "customer_id", "type": "STRING"},
            {"name": "total_amount", "type": "NUMERIC"},
            {"name": "order_date", "type": "DATE"},
            {"name": "updated_at", "type": "DATETIME"},
        ]
    )


def test_scd1_merge_casts_numeric_and_time_like_target_columns():
    sql = dag_util.get_merge_query(
        "project-id",
        "app_db.orders",
        "app_db_stg.orders_stg",
        "order_id",
        _schema(),
    )

    assert "`TOTAL_AMOUNT` = CAST(S.`TOTAL_AMOUNT` AS NUMERIC)" in sql
    assert "CAST(S.`TOTAL_AMOUNT` AS NUMERIC)" in sql
    assert "`ORDER_DATE` = CAST(S.`ORDER_DATE` AS DATE)" in sql
    assert "`UPDATED_AT` = CAST(S.`UPDATED_AT` AS DATETIME)" in sql


def test_full_load_casts_staging_values_to_target_columns(monkeypatch):
    queries: list[str] = []
    monkeypatch.setattr(dag_util, "_bq_client", lambda _svc_acct: object())
    monkeypatch.setattr(dag_util, "_run_query", lambda _client, sql: queries.append(sql))

    dag_util.truncate_and_load_from_staging(
        bq_prj_name="project-id",
        target_dataset="app_db",
        target_table="orders",
        target_staging_dataset="app_db_stg",
        target_staging_table="orders_stg",
        svc_acct="batch-worker@example.iam.gserviceaccount.com",
        table_schema=_schema(),
    )

    insert_sql = queries[1]
    assert "CAST(S.`TOTAL_AMOUNT` AS NUMERIC)" in insert_sql
    assert "CAST(S.`ORDER_DATE` AS DATE)" in insert_sql
    assert "CAST(S.`UPDATED_AT` AS DATETIME)" in insert_sql


def test_scd2_merge_casts_numeric_target_columns():
    merge_sql, insert_sql = dag_util.get_scd2_merge_queries(
        "project-id",
        "app_db.orders",
        "app_db_stg.orders_stg",
        "order_id",
        _schema(),
        "effective_from",
        "effective_to",
        "is_current",
        "is_active",
    )

    assert "CAST(S.`TOTAL_AMOUNT` AS NUMERIC)" in merge_sql
    assert "CAST(S.`TOTAL_AMOUNT` AS NUMERIC)" in insert_sql
