from batch.schema_evolution import (
    ConfiguredColumn,
    ConfiguredObject,
    SchemaEvolutionMode,
    SourceColumn,
    SourceObject,
    build_decision_matrix,
    find_normalization_collisions,
    resolve_schema_evolution_mode,
)
from batch.dag_generator.generate_dags import _batch_table_group_key


def test_connector_defaults_and_sheets_restriction():
    assert resolve_schema_evolution_mode("rdbms", None) == SchemaEvolutionMode.FIXED
    assert (
        resolve_schema_evolution_mode("google_sheets", None)
        == SchemaEvolutionMode.AUTO_COLUMNS_ONLY
    )
    assert (
        resolve_schema_evolution_mode("google_drive", None)
        == SchemaEvolutionMode.AUTO_OBJECTS_AND_COLUMNS
    )
    try:
        resolve_schema_evolution_mode(
            "google_sheets", SchemaEvolutionMode.AUTO_OBJECTS_AND_COLUMNS
        )
    except ValueError:
        pass
    else:
        raise AssertionError("Google Sheets must reject object auto-onboarding")


def test_additive_column_is_included_but_type_and_removal_are_non_destructive():
    actions = build_decision_matrix(
        connector_type="rdbms",
        mode="AUTO_COLUMNS_ONLY",
        discovered_objects=[
            SourceObject(
                "public.orders",
                "orders",
                (
                    SourceColumn("id", "INT64"),
                    SourceColumn("amount", "FLOAT64"),
                    SourceColumn("created at", "TIMESTAMP"),
                ),
            )
        ],
        configured_objects=[
            ConfiguredObject(
                "cfg",
                "public.orders",
                "orders",
                (
                    ConfiguredColumn("id", "STRING", key=True),
                    ConfiguredColumn("legacy", "STRING", required=True),
                ),
            )
        ],
    )
    by_change = {action.change_type: action for action in actions}
    assert by_change["column_added"].action == "add_included_column"
    assert by_change["type_changed"].action == "retain_configured_type"
    assert by_change["column_removed"].action == "retain_configuration"
    assert by_change["column_removed"].severity == "critical"


def test_normalization_collision_is_critical():
    assert find_normalization_collisions(["Order ID", "order-id"], kind="column") == {
        "order_id": ["Order ID", "order-id"]
    }


def test_every_dag_group_dimension_changes_identity():
    base = {
        "env_id": "env-a",
        "destination_region": "asia-south1",
        "batch_connector_type": "rdbms",
        "jdbc_url": "jdbc:postgresql://host:5432/source_db",
        "effective_schedule": "0 2 * * *",
        "load_type": "FULL_LOAD",
    }
    base_key = _batch_table_group_key(base)
    variants = [
        {**base, "env_id": "env-b"},
        {**base, "destination_region": "us-central1"},
        {**base, "batch_connector_type": "google_drive", "jdbc_url": None},
        {**base, "jdbc_url": "jdbc:postgresql://host:5432/other_db"},
        {**base, "effective_schedule": "0 3 * * *"},
        {**base, "load_type": "INCREMENTAL"},
    ]
    assert all(_batch_table_group_key(variant) != base_key for variant in variants)


def test_connector_name_and_pipeline_do_not_split_shared_group():
    common = {
        "env_id": "env-a",
        "destination_region": "asia-south1",
        "batch_connector_type": "google_sheets",
        "jdbc_url": None,
        "effective_schedule": "@daily",
        "load_type": "FULL_LOAD",
    }
    assert _batch_table_group_key(
        {**common, "connection_name": "finance", "job_id": "pipeline-a"}
    ) == _batch_table_group_key(
        {**common, "connection_name": "sales", "job_id": "pipeline-b"}
    )
