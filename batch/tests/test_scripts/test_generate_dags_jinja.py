from jinja2 import Environment

from batch.dag_generator import generate_dags
from batch.dag_generator.generate_dags import _managed_bastion_xcom_value


def test_managed_bastion_xcom_expression_is_valid_jinja():
    expr = _managed_bastion_xcom_value(
        "d0000000-0000-0000-0000-000000000004",
        "jump_host",
    )

    Environment().from_string(expr)
    assert expr.startswith("{{ ")
    assert expr.endswith(" }}")


def test_managed_bastion_dependency_gates_extract_not_target_lock():
    rendered = generate_dags._DEPENDENCY_INC_SCD1_LARGE.format(
        table_slug="app_db_orders",
        bastion_dependency_line="ensure_managed_bastions >> app_db_orders_extract",
    )

    assert "start >> app_db_orders_target_guard_acquire" in rendered
    assert "ensure_managed_bastions >> app_db_orders_extract" in rendered
    assert "ensure_managed_bastions >> app_db_orders_target_guard_acquire" not in rendered


def test_batch_group_key_includes_connector_type_and_rdbms_database():
    row = {
        "batch_connector_type": "rdbms",
        "connection_name": "orders-source",
        "jdbc_url": "jdbc:postgresql://db.example:5432/orders",
        "load_type": "FULL_LOAD",
        "effective_schedule": "@daily",
    }

    assert generate_dags._batch_table_group_key(row) == (
        "rdbms",
        "orders-source",
        "orders",
        "FULL_LOAD",
        "@daily",
    )


def test_non_rdbms_group_key_does_not_invent_source_database():
    row = {
        "batch_connector_type": "google_sheets",
        "connection_name": "finance-sheet",
        "jdbc_url": None,
        "load_type": "FULL_LOAD",
        "effective_schedule": "0 6 * * *",
    }

    assert generate_dags._batch_table_group_key(row) == (
        "google_sheets",
        "finance-sheet",
        "",
        "FULL_LOAD",
        "0 6 * * *",
    )
