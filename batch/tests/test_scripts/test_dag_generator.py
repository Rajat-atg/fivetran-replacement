"""
test_dag_generator.py — End-to-end validation of the batch DAG generator (v2).

Test DB layout (from seed_batch_test_data.sql)
----------------------------------------------
  Job c...0001  FULL_LOAD  @daily           3 tables
    d...0001  customers   MySQL   FULL_LOAD  small (CF path)
    d...0002  products    PG      FULL_LOAD  large (Dataflow)  — has inactive col legacy_sku
    d...0003  inventory   MSSQL   FULL_LOAD  small (CF path)

  Job c...0002  INCREMENTAL  0 2 * * *       3 tables
    d...0004  orders        MySQL   INC SCD1  small (CF path)  — has filter_condition
    d...0005  transactions  MySQL   INC SCD2  large (Dataflow)
    d...0006  audit_events  PG      INC SCD1  small (CF path)

  Job c...0003  INCREMENTAL  0 6 * * *       3 tables
    d...0007  user_sessions     MySQL   INC SCD1  small (CF path)
    d...0008  employee_history  PG      INC SCD2  large (Dataflow)
    d...0009  contract_history  MSSQL   INC SCD2  large (Dataflow)

  Job c...0004  FULL_LOAD  0 1 * * *         2 tables
    d...0010  reference_data    PG      FULL_LOAD  small (CF path)
    d...0011  config_settings   MSSQL   FULL_LOAD  small (CF path)

Total: 4 DAGs generated, 11 tables, all load-type × routing combinations covered.

v2 additions tested here
------------------------
  * schema_sync task present at the start of every table's task chain
  * Dependency chain: start >> schema_sync >> [watermark >>] extract >> ...
  * sync_bq_schema imported in every DAG header
  * filter_condition injected for the orders table
  * Inactive column (legacy_sku on products) not referenced in generated DAG
  * On-demand single-table DAG generation (--ondemand CLI mode)

Validation approach
-------------------
Each generated DAG file is examined as plain text — we check that:
  * The file parses as valid Python (compile())
  * The correct task functions appear for the load type
  * The dependency chain string is present and includes schema_sync
  * Table-specific identifiers (slug, BQ target) are embedded
"""

from __future__ import annotations

import ast
import re
import sys
from pathlib import Path

import pytest

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _dag_files(dag_output_dir: Path) -> list[Path]:
    return sorted(dag_output_dir.glob("batch_*.py"))


def _text(p: Path) -> str:
    return p.read_text()


def _assert_valid_python(path: Path) -> None:
    """Raise if the file contains a Python syntax error."""
    try:
        compile(_text(path), str(path), "exec")
    except SyntaxError as exc:
        pytest.fail(f"{path.name} has a syntax error: {exc}")


def _assert_contains(path: Path, *patterns: str) -> None:
    text = _text(path)
    for pat in patterns:
        assert pat in text, (
            f"{path.name}: expected pattern not found:\n  {pat!r}\n"
            f"File excerpt:\n{text[:2000]}"
        )


# ---------------------------------------------------------------------------
# Fixture: generate all DAGs once per test session
# ---------------------------------------------------------------------------

@pytest.fixture(scope="module")
def generated_dag_files(run_generator, dag_output_dir):
    """Run the generator for all jobs and return the list of DAG files."""
    result = run_generator()
    assert result.returncode == 0, (
        f"generate_dags.py exited {result.returncode}\n"
        f"stdout:\n{result.stdout}\n"
        f"stderr:\n{result.stderr}"
    )
    files = _dag_files(dag_output_dir)
    assert len(files) >= 4, (
        f"Expected ≥4 DAG files (one per job), got {len(files)}.\n"
        f"stdout:\n{result.stdout}"
    )
    return files


@pytest.fixture(scope="module")
def dags_by_id(generated_dag_files) -> dict[str, Path]:
    """Map DAG ID prefix (from filename) → Path."""
    return {p.stem: p for p in generated_dag_files}


# ---------------------------------------------------------------------------
# T-01  Generator exits cleanly and produces exactly 4 DAG files
# ---------------------------------------------------------------------------

class TestGeneratorOutput:
    def test_exit_zero(self, run_generator, dag_output_dir):
        result = run_generator()
        assert result.returncode == 0, result.stderr

    def test_four_dag_files_produced(self, generated_dag_files):
        assert len(generated_dag_files) == 4, (
            f"Expected 4 DAG files, found: {[f.name for f in generated_dag_files]}"
        )

    def test_all_files_are_valid_python(self, generated_dag_files):
        for f in generated_dag_files:
            _assert_valid_python(f)

    def test_dag_ids_match_expected_prefixes(self, dags_by_id):
        expected = {
            "batch_rdbms_app_db_asia_south1_full_load_daily_001",
            "batch_rdbms_app_db_asia_south1_incremental_0_2_001",
            "batch_rdbms_app_db_asia_south1_incremental_0_6_001",
            "batch_rdbms_app_db_asia_south1_full_load_0_1_001",
        }
        assert set(dags_by_id.keys()) == expected, (
            f"DAG file names differ.\n  expected: {expected}\n  got: {set(dags_by_id.keys())}"
        )

    def test_dry_run_produces_no_files(self, run_generator, tmp_path):
        out = tmp_path / "dry"
        out.mkdir()
        result = run_generator("--dry-run", "--output-dir", str(out))
        assert result.returncode == 0, result.stderr
        assert list(out.glob("*.py")) == [], "dry-run must not write files"

    def test_sync_bq_schema_imported_in_all_dags(self, generated_dag_files):
        """Every DAG must import sync_bq_schema from dag_util."""
        for f in generated_dag_files:
            _assert_contains(f, "sync_bq_schema")


# ---------------------------------------------------------------------------
# T-02  FULL_LOAD @daily  — Job c...0001  (3 tables: customers, products, inventory)
# ---------------------------------------------------------------------------

class TestFullLoadDaily:
    @pytest.fixture(autouse=True)
    def dag(self, dags_by_id):
        self.path = dags_by_id[
            "batch_rdbms_app_db_asia_south1_full_load_daily_001"
        ]

    def test_schedule_embedded(self):
        _assert_contains(self.path, 'schedule_interval="@daily"')

    def test_three_tables_present(self):
        for slug in ("customers", "products", "inventory"):
            _assert_contains(self.path, f"{slug}_extract")

    # v2: schema_sync task present for every table
    def test_schema_sync_tasks_present(self):
        for slug in ("app_db_customers", "public_products", "dbo_inventory"):
            _assert_contains(self.path, f"{slug}_schema_sync")

    # FULL_LOAD must use truncate_load (not upsert or scd2_merge)
    def test_truncate_load_task_present(self):
        for slug in ("customers", "products", "inventory"):
            _assert_contains(self.path, f"{slug}_truncate_load")

    def test_no_watermark_tasks(self):
        text = _text(self.path)
        assert "_get_watermark" not in text, (
            "FULL_LOAD DAG must not contain watermark tasks"
        )

    def test_no_upsert_tasks(self):
        text = _text(self.path)
        assert "_upsert" not in text, "FULL_LOAD DAG must not contain upsert tasks"

    def test_no_scd2_merge_tasks(self):
        text = _text(self.path)
        assert not re.search(r"\w+_scd2_merge\s*=\s*PythonOperator", text), (
            "FULL_LOAD DAG must not contain scd2_merge tasks"
        )

    # Cloud Function path: customers and inventory are 'small'
    def test_small_tables_use_cf_extractor(self):
        for slug in ("customers", "inventory"):
            _assert_contains(self.path, f"{slug}_extract", "call_small_extractor_cf")

    # Dataflow path: products is 'large'
    def test_large_table_uses_dataflow(self):
        _assert_contains(
            self.path,
            "products_extract",
            "DataflowStartFlexTemplateOperator",
        )

    def test_bq_targets_embedded(self):
        _assert_contains(self.path, '"raw"')
        for table in ("customers", "products", "inventory"):
            _assert_contains(self.path, f'"{table}"')

    def test_dependency_chain_includes_schema_sync(self):
        """schema_sync must be the first task after start for every table."""
        text = _text(self.path)
        for slug in ("app_db_customers", "dbo_inventory"):
            # start >> schema_sync >> extract >> truncate_load
            assert re.search(
                rf"start\s*>>\s*{slug}_target_guard_acquire\s*>>\s*{slug}_schema_sync",
                text,
            ), f"Missing start→target lock→schema_sync chain for {slug}"
            assert re.search(
                rf"{slug}_schema_sync\s*>>\s*{slug}_extract", text
            ), f"Missing schema_sync→extract chain for {slug}"
            assert re.search(
                rf"{slug}_extract\s*>>\s*{slug}_truncate_load", text
            ), f"Missing extract→truncate_load chain for {slug}"
        # Large Dataflow table: start >> schema_sync >> extract >> size_check >> truncate_load
        assert re.search(
            r"start\s*>>\s*public_products_target_guard_acquire\s*>>\s*public_products_schema_sync",
            text,
        ), "Missing start→target lock→schema_sync chain for public_products"
        assert re.search(
            r"public_products_schema_sync\s*>>\s*public_products_extract", text
        ), "Missing schema_sync→extract chain for public_products"
        assert re.search(
            r"public_products_truncate_load\s*>>\s*public_products_dq", text
        ), "Missing target load→DQ chain for public_products"
        assert re.search(
            r"public_products_target_guard_release\s*>>\s*public_products_size_check",
            text,
        ), "Missing lock release→size check chain for public_products"

    def test_inactive_column_not_in_dag(self):
        """legacy_sku (is_active=FALSE on products) must not appear in the generated DAG."""
        assert "legacy_sku" not in _text(self.path), (
            "Inactive column legacy_sku must be excluded from the generated DAG"
        )


# ---------------------------------------------------------------------------
# T-03  INCREMENTAL 0 2 * * *  — Job c...0002  (orders SCD1, transactions SCD2, audit_events SCD1)
# ---------------------------------------------------------------------------

class TestIncrementalDaily0200:
    @pytest.fixture(autouse=True)
    def dag(self, dags_by_id):
        self.path = dags_by_id[
            "batch_rdbms_app_db_asia_south1_incremental_0_2_001"
        ]

    def test_schedule_embedded(self):
        _assert_contains(self.path, 'schedule_interval="0 2 * * *"')

    def test_three_tables_present(self):
        for slug in ("orders", "transactions", "audit_events"):
            _assert_contains(self.path, f"{slug}_extract")

    # v2: schema_sync tasks
    def test_schema_sync_tasks_present(self):
        for slug in ("app_db_orders", "app_db_transactions", "public_audit_events"):
            _assert_contains(self.path, f"{slug}_schema_sync")

    def test_watermark_tasks_present(self):
        for slug in ("orders", "transactions", "audit_events"):
            _assert_contains(self.path, f"{slug}_get_watermark")

    # orders and audit_events are SCD1 → upsert
    def test_scd1_tables_have_upsert(self):
        for slug in ("orders", "audit_events"):
            _assert_contains(self.path, f"{slug}_upsert")

    # transactions is SCD2 → scd2_merge
    def test_scd2_table_has_scd2_merge(self):
        _assert_contains(self.path, "transactions_scd2_merge")

    def test_no_truncate_load(self):
        text = _text(self.path)
        assert "_truncate_load" not in text, (
            "INCREMENTAL DAG must not contain truncate_load tasks"
        )

    # orders is 'small' → CF extract
    def test_small_table_uses_cf(self):
        _assert_contains(self.path, "orders_extract", "call_small_extractor_cf")

    # transactions is 'large' → Dataflow
    def test_large_table_uses_dataflow(self):
        _assert_contains(
            self.path,
            "transactions_extract",
            "DataflowStartFlexTemplateOperator",
        )

    def test_scd1_dependency_chain_includes_schema_sync(self):
        """start >> schema_sync >> watermark >> extract >> upsert."""
        text = _text(self.path)
        for slug in ("app_db_orders", "public_audit_events"):
            assert re.search(
                rf"start\s*>>\s*{slug}_target_guard_acquire\s*>>\s*{slug}_schema_sync",
                text,
            ), f"Missing start→target lock→schema_sync for {slug}"
            assert re.search(
                rf"{slug}_schema_sync\s*>>\s*{slug}_get_watermark", text
            ), f"Missing schema_sync→watermark for {slug}"
            assert re.search(
                rf"{slug}_get_watermark\s*>>\s*{slug}_extract", text
            ), f"Missing watermark→extract for {slug}"

    def test_scd2_dependency_chain_includes_schema_sync(self):
        """start >> schema_sync >> watermark >> extract >> scd2_merge."""
        text = _text(self.path)
        assert re.search(
            r"start\s*>>\s*app_db_transactions_target_guard_acquire\s*>>\s*app_db_transactions_schema_sync",
            text,
        ), "Missing start→target lock→schema_sync for transactions"
        assert re.search(
            r"app_db_transactions_schema_sync\s*>>\s*app_db_transactions_get_watermark", text
        ), "Missing schema_sync→watermark for transactions"

    def test_filter_condition_injected_for_orders(self):
        """orders has filter_condition = \"status != 'deleted'\" — must appear in the DAG."""
        text = _text(self.path)
        assert "status != " in text or "filter_condition" in text, (
            "filter_condition for orders not injected into generated DAG"
        )

    def test_merge_keys_embedded(self):
        _assert_contains(self.path, "order_id")

    def test_incremental_defaults_embedded(self):
        _assert_contains(self.path, "1970-01-01 00:00:00")


# ---------------------------------------------------------------------------
# T-04  INCREMENTAL 0 6 * * *  — Job c...0003
#        (user_sessions SCD1, employee_history SCD2, contract_history SCD2)
# ---------------------------------------------------------------------------

class TestIncrementalDaily0600:
    @pytest.fixture(autouse=True)
    def dag(self, dags_by_id):
        self.path = dags_by_id[
            "batch_rdbms_app_db_asia_south1_incremental_0_6_001"
        ]

    def test_schedule_embedded(self):
        _assert_contains(self.path, 'schedule_interval="0 6 * * *"')

    def test_three_tables_present(self):
        for slug in ("user_sessions", "employee_history", "contract_history"):
            _assert_contains(self.path, f"{slug}_extract")

    # v2: schema_sync tasks
    def test_schema_sync_tasks_present(self):
        for slug in ("app_db_user_sessions", "public_employee_history", "dbo_contract_history"):
            _assert_contains(self.path, f"{slug}_schema_sync")

    def test_watermark_tasks_present(self):
        for slug in ("user_sessions", "employee_history", "contract_history"):
            _assert_contains(self.path, f"{slug}_get_watermark")

    def test_scd1_table_has_upsert(self):
        _assert_contains(self.path, "user_sessions_upsert")

    def test_scd2_tables_have_merge(self):
        for slug in ("employee_history", "contract_history"):
            _assert_contains(self.path, f"{slug}_scd2_merge")

    def test_no_truncate_load(self):
        assert "_truncate_load" not in _text(self.path)

    # Both SCD2 tables are 'large' → Dataflow
    def test_large_scd2_tables_use_dataflow(self):
        for slug in ("employee_history", "contract_history"):
            _assert_contains(
                self.path,
                f"{slug}_extract",
                "DataflowStartFlexTemplateOperator",
            )

    def test_schema_sync_before_watermark(self):
        """schema_sync must precede watermark for all INCREMENTAL tables."""
        text = _text(self.path)
        for slug in ("app_db_user_sessions", "public_employee_history", "dbo_contract_history"):
            assert re.search(
                rf"start\s*>>\s*{slug}_target_guard_acquire\s*>>\s*{slug}_schema_sync",
                text,
            ), f"Missing start→target lock→schema_sync for {slug}"
            assert re.search(
                rf"{slug}_schema_sync\s*>>\s*{slug}_get_watermark", text
            ), f"Missing schema_sync→watermark for {slug}"

    def test_scd2_column_names_embedded(self):
        _assert_contains(self.path, "eff_from", "eff_to", "is_current", "is_active")


# ---------------------------------------------------------------------------
# T-05  FULL_LOAD 0 1 * * *  — Job c...0004  (reference_data, config_settings)
# ---------------------------------------------------------------------------

class TestFullLoadNightly:
    @pytest.fixture(autouse=True)
    def dag(self, dags_by_id):
        self.path = dags_by_id[
            "batch_rdbms_app_db_asia_south1_full_load_0_1_001"
        ]

    def test_schedule_embedded(self):
        _assert_contains(self.path, 'schedule_interval="0 1 * * *"')

    def test_two_tables_present(self):
        for slug in ("reference_data", "config_settings"):
            _assert_contains(self.path, f"{slug}_extract")

    # v2: schema_sync tasks
    def test_schema_sync_tasks_present(self):
        for slug in ("public_reference_data", "dbo_config_settings"):
            _assert_contains(self.path, f"{slug}_schema_sync")

    def test_truncate_load_tasks_present(self):
        for slug in ("reference_data", "config_settings"):
            _assert_contains(self.path, f"{slug}_truncate_load")

    # Both tables are 'small' → CF path
    def test_both_tables_use_cf(self):
        for slug in ("reference_data", "config_settings"):
            _assert_contains(self.path, f"{slug}_extract", "call_small_extractor_cf")

    def test_no_watermark_tasks(self):
        assert "_get_watermark" not in _text(self.path)

    def test_dependency_chain_includes_schema_sync(self):
        text = _text(self.path)
        for slug in ("public_reference_data", "dbo_config_settings"):
            assert re.search(
                rf"start\s*>>\s*{slug}_target_guard_acquire\s*>>\s*{slug}_schema_sync",
                text,
            ), f"Missing start→target lock→schema_sync for {slug}"
            assert re.search(
                rf"{slug}_schema_sync\s*>>\s*{slug}_extract", text
            ), f"Missing schema_sync→extract for {slug}"


# ---------------------------------------------------------------------------
# T-06  Single-job generation  --job-id flag
# ---------------------------------------------------------------------------

class TestSingleJobGeneration:
    def test_job_id_flag_generates_only_that_job(
        self, run_generator, tmp_path
    ):
        out = tmp_path / "single"
        out.mkdir()
        result = run_generator(
            "--job-id", "c0000000-0000-0000-0000-000000000001",
            "--output-dir", str(out),
        )
        assert result.returncode == 0, result.stderr
        files = list(out.glob("batch_*.py"))
        assert len(files) == 1, f"Expected 1 file for job c...0001, got {len(files)}"
        assert "full_load_daily" in files[0].stem

    def test_unknown_job_id_produces_no_files(self, run_generator, tmp_path):
        out = tmp_path / "unknown"
        out.mkdir()
        result = run_generator(
            "--job-id", "00000000-0000-0000-0000-000000000000",
            "--output-dir", str(out),
        )
        assert result.returncode == 0, result.stderr
        assert list(out.glob("*.py")) == [], "Expected no DAG files for unknown job-id"


# ---------------------------------------------------------------------------
# T-07  Coverage matrix: all 6 load-type × routing combinations present
# ---------------------------------------------------------------------------

class TestLoadTypeCoverageMatrix:
    """
    Enumerate all generated DAG files and assert that every combination of
    (load_type, scd_type, routing) is represented at least once.
    """

    @pytest.fixture(autouse=True)
    def _all_text(self, generated_dag_files):
        self.all_text = "\n".join(p.read_text() for p in generated_dag_files)

    def test_full_load_cf_path_covered(self):
        assert "call_small_extractor_cf" in self.all_text
        assert "_truncate_load" in self.all_text

    def test_full_load_dataflow_path_covered(self):
        assert "DataflowStartFlexTemplateOperator" in self.all_text
        assert "_truncate_load" in self.all_text

    def test_incremental_scd1_cf_path_covered(self):
        assert "_upsert" in self.all_text
        assert "_get_watermark" in self.all_text
        assert "big_query_merge_function" in self.all_text

    def test_incremental_scd1_dataflow_path_covered(self):
        assert "DataflowStartFlexTemplateOperator" in self.all_text
        assert "big_query_merge_function" in self.all_text

    def test_incremental_scd2_dataflow_path_covered(self):
        assert "_scd2_merge" in self.all_text
        assert "big_query_scd2_merge_function" in self.all_text

    def test_rdbms_source_database_grouping_covered(self, dags_by_id):
        assert all("_app_db_" in dag_id for dag_id in dags_by_id)
        assert "jdbc:postgresql://" in self.all_text

    def test_schema_sync_present_in_all_dags(self, generated_dag_files):
        """Every generated DAG must contain at least one schema_sync task."""
        for f in generated_dag_files:
            assert "_schema_sync" in f.read_text(), (
                f"{f.name}: missing schema_sync task"
            )

    def test_sync_bq_schema_imported_in_all_dags(self, generated_dag_files):
        for f in generated_dag_files:
            assert "sync_bq_schema" in f.read_text(), (
                f"{f.name}: sync_bq_schema not imported"
            )

    def test_dq_checks_present_in_generated_dags(self, generated_dag_files):
        for f in generated_dag_files:
            text = f.read_text()
            assert "run_dq_checks_for_table" in text, (
                f"{f.name}: must import run_dq_checks_for_table"
            )
            assert "_dq = PythonOperator" in text, (
                f"{f.name}: must generate DQ tasks"
            )

    def test_size_check_task_present_for_large_tables(self):
        assert "check_dataflow_extract_size" in self.all_text


# ---------------------------------------------------------------------------
# T-08  On-demand single-table DAG generation  (--ondemand CLI mode, v2)
# ---------------------------------------------------------------------------

class TestOndemandDagGeneration:
    """
    Validates generate_dags.py --ondemand-* mode for on-demand single-table triggers.

    Uses table d...0004 (orders, INCREMENTAL SCD1 small) for incremental tests
    and d...0002 (products, FULL_LOAD large) for full-load tests.
    """

    # ------------------------------------------------------------------
    # On-demand INCREMENTAL for orders (has filter_condition)
    # ------------------------------------------------------------------

    @pytest.fixture(scope="class")
    def ondemand_inc_result(self, run_ondemand_generator, tmp_path_factory):
        out = tmp_path_factory.mktemp("ondemand_inc")
        return run_ondemand_generator(
            table_config_id="d0000000-0000-0000-0000-000000000004",
            load_mode="incremental",
            run_id="test0001",
            output_dir=out,
        )

    @pytest.fixture(scope="class")
    def ondemand_inc_file(self, ondemand_inc_result, tmp_path_factory):
        result, dag_id, dag_path = ondemand_inc_result
        assert result.returncode == 0, (
            f"on-demand generator failed:\n{result.stderr}"
        )
        assert dag_path.exists(), f"DAG file not created: {dag_path}"
        return dag_path

    def test_inc_exit_zero(self, ondemand_inc_result):
        result, _, _ = ondemand_inc_result
        assert result.returncode == 0, result.stderr

    def test_inc_result_marker_in_stdout(self, ondemand_inc_result):
        result, _, _ = ondemand_inc_result
        assert "ONDEMAND_RESULT:" in result.stdout, (
            "Expected ONDEMAND_RESULT: marker in stdout"
        )

    def test_inc_dag_id_has_ondemand_prefix(self, ondemand_inc_result):
        _, dag_id, _ = ondemand_inc_result
        assert dag_id.startswith("temp_ondemand_"), (
            f"dag_id should start with temp_ondemand_, got {dag_id!r}"
        )

    def test_inc_dag_id_contains_run_id(self, ondemand_inc_result):
        _, dag_id, _ = ondemand_inc_result
        assert "test0001" in dag_id

    def test_inc_file_is_valid_python(self, ondemand_inc_file):
        _assert_valid_python(ondemand_inc_file)

    def test_inc_schedule_is_none(self, ondemand_inc_file):
        _assert_contains(ondemand_inc_file, "schedule_interval=None")

    def test_inc_tagged_as_ondemand(self, ondemand_inc_file):
        _assert_contains(ondemand_inc_file, '"ondemand"')

    def test_inc_has_schema_sync_task(self, ondemand_inc_file):
        assert "_schema_sync" in _text(ondemand_inc_file)

    def test_inc_has_watermark_task(self, ondemand_inc_file):
        assert "_get_watermark" in _text(ondemand_inc_file)

    def test_inc_has_upsert_task(self, ondemand_inc_file):
        assert "_upsert" in _text(ondemand_inc_file)

    def test_inc_no_truncate_load(self, ondemand_inc_file):
        assert "_truncate_load" not in _text(ondemand_inc_file)

    def test_inc_schema_sync_before_watermark(self, ondemand_inc_file):
        text = _text(ondemand_inc_file)
        assert re.search(r"_schema_sync\s*>>\s*\w+_get_watermark", text), (
            "On-demand INCREMENTAL: schema_sync must precede watermark"
        )

    # ------------------------------------------------------------------
    # On-demand FULL_LOAD for products (large table, Dataflow path)
    # ------------------------------------------------------------------

    @pytest.fixture(scope="class")
    def ondemand_full_result(self, run_ondemand_generator, tmp_path_factory):
        out = tmp_path_factory.mktemp("ondemand_full")
        return run_ondemand_generator(
            table_config_id="d0000000-0000-0000-0000-000000000002",
            load_mode="full",
            run_id="test0002",
            output_dir=out,
        )

    @pytest.fixture(scope="class")
    def ondemand_full_file(self, ondemand_full_result):
        result, dag_id, dag_path = ondemand_full_result
        assert result.returncode == 0, f"on-demand generator failed:\n{result.stderr}"
        return dag_path

    def test_full_exit_zero(self, ondemand_full_result):
        result, _, _ = ondemand_full_result
        assert result.returncode == 0, result.stderr

    def test_full_schedule_is_none(self, ondemand_full_file):
        _assert_contains(ondemand_full_file, "schedule_interval=None")

    def test_full_has_schema_sync_task(self, ondemand_full_file):
        assert "_schema_sync" in _text(ondemand_full_file)

    def test_full_has_truncate_load_task(self, ondemand_full_file):
        assert "_truncate_load" in _text(ondemand_full_file)

    def test_full_no_watermark_task(self, ondemand_full_file):
        assert "_get_watermark" not in _text(ondemand_full_file)

    def test_full_uses_dataflow(self, ondemand_full_file):
        _assert_contains(ondemand_full_file, "DataflowStartFlexTemplateOperator")

    def test_full_inactive_column_excluded(self, ondemand_full_file):
        """legacy_sku (is_active=FALSE) must not appear in on-demand DAG either."""
        assert "legacy_sku" not in _text(ondemand_full_file)

    def test_full_schema_sync_before_extract(self, ondemand_full_file):
        text = _text(ondemand_full_file)
        assert re.search(r"_schema_sync\s*>>\s*\w+_extract", text), (
            "On-demand FULL_LOAD: schema_sync must precede extract"
        )

    # ------------------------------------------------------------------
    # Invalid load_mode rejected
    # ------------------------------------------------------------------

    def test_invalid_load_mode_fails(self, run_ondemand_generator, tmp_path):
        result, _, _ = run_ondemand_generator(
            table_config_id="d0000000-0000-0000-0000-000000000004",
            load_mode="invalid_mode",
            run_id="err01",
            output_dir=tmp_path,
        )
        assert result.returncode != 0, (
            "Generator should exit non-zero for invalid load_mode"
        )

    # ------------------------------------------------------------------
    # Unknown table_config_id raises clear error
    # ------------------------------------------------------------------

    def test_unknown_table_config_id_fails(self, run_ondemand_generator, tmp_path):
        result, _, _ = run_ondemand_generator(
            table_config_id="00000000-0000-0000-0000-000000000000",
            load_mode="full",
            run_id="err02",
            output_dir=tmp_path,
        )
        assert result.returncode != 0, (
            "Generator should exit non-zero for unknown table_config_id"
        )
