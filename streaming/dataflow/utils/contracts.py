"""Contract cache with background version-poll for the Dataflow streaming job.

Plan A — Dataflow-owned schema drift detection (always-on fallback):

A background thread polls streaming_data_contracts every POLL_INTERVAL_SECONDS.
On a version increment it:
  1. Reloads contract_schema into the in-memory validation cache.
  2. Fetches the live BQ table schema.
  3. Diffs new contract fields vs BQ columns.
  4. Calls bq_client.update_table() to add new nullable columns.
  5. Writes additive changes to streaming_schema_change_log.

Plan B (GitHub Actions primary trigger) also increments the contract version;
the poll here then reloads the validation cache. If Plan B already ran BQ ALTER
before this poll fires, bq_alter_applied=true rows are already in the change log
and this path skips redundant BQ updates.
"""
import logging
import os
import threading
import time
from typing import Optional

from google.cloud import bigquery

from .db import get_db_connection

logger = logging.getLogger(__name__)

POLL_INTERVAL_SECONDS = int(os.environ.get("CONTRACT_POLL_INTERVAL_SECONDS", "60"))
CONTRACT_FAILURE_REFRESH_SECONDS = int(
    os.environ.get("CONTRACT_FAILURE_REFRESH_SECONDS", "300")
)


class ContractCache:
    """Thread-safe cache of active data contracts for a pipeline."""

    def __init__(self, pipeline_id: str, bq_project: str, bq_dataset: str, bq_table: str):
        self._pipeline_id = pipeline_id
        self._bq_project = bq_project
        self._bq_dataset = bq_dataset
        self._bq_table = bq_table
        self._lock = threading.Lock()
        self._contracts: dict[str, dict] = {}   # service_name → contract row
        self._versions: dict[str, int] = {}      # service_name → last seen version
        self._bq_client: Optional[bigquery.Client] = None
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._last_failure_refresh_at = 0.0

    # ------------------------------------------------------------------
    # Public API used by Beam transforms
    # ------------------------------------------------------------------

    def start(self) -> None:
        """Load contracts once synchronously, then start background poll."""
        self._reload_contracts(initial=True)
        self._thread = threading.Thread(target=self._poll_loop, daemon=True, name="contract-poll")
        self._thread.start()
        logger.info("Contract poll thread started (interval=%ds)", POLL_INTERVAL_SECONDS)

    def stop(self) -> None:
        self._stop_event.set()

    def get_contract(self, service_name: str) -> Optional[dict]:
        with self._lock:
            return self._contracts.get(service_name)

    def all_contracts(self) -> dict[str, dict]:
        with self._lock:
            return dict(self._contracts)

    def refresh_after_validation_failure(self, window_seconds: int | None = None) -> bool:
        """Reload contracts once when validation starts failing inside a throttle window."""
        throttle_seconds = (
            int(window_seconds)
            if window_seconds is not None and int(window_seconds) > 0
            else CONTRACT_FAILURE_REFRESH_SECONDS
        )
        now = time.monotonic()
        if self._last_failure_refresh_at and now - self._last_failure_refresh_at < throttle_seconds:
            return False
        self._last_failure_refresh_at = now
        logger.info(
            "Contract validation failure detected; refreshing streaming_data_contracts metadata for pipeline %s",
            self._pipeline_id,
        )
        self._reload_contracts(initial=False, force=True)
        return True

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_bq_client(self) -> bigquery.Client:
        if self._bq_client is None:
            self._bq_client = bigquery.Client(project=self._bq_project)
        return self._bq_client

    def _poll_loop(self) -> None:
        while not self._stop_event.wait(POLL_INTERVAL_SECONDS):
            try:
                self._reload_contracts(initial=False)
            except Exception:
                logger.exception("Contract poll iteration failed — will retry")

    def _reload_contracts(self, initial: bool, force: bool = False) -> None:
        conn = get_db_connection()
        cur = conn.cursor()
        cur.execute(
            """
            SELECT contract_id, service_name, version, contract_schema
            FROM   streaming_pipelines AS sp
            JOIN   streaming_data_contracts AS sdc
                   ON sp.data_contract_id = sdc.contract_id
            WHERE  sp.pipeline_id = %s
              AND  sdc.is_active = TRUE
            """,
            (self._pipeline_id,),
        )
        rows = cur.fetchall()
        cur.close()

        for contract_id, service_name, version, contract_schema in rows:
            prev_version = self._versions.get(service_name)
            if initial or force or (prev_version is not None and version != prev_version):
                if not initial:
                    logger.info(
                        "Contract version changed for %s: %s → %s",
                        service_name, prev_version, version,
                    )
                    if prev_version is not None and version != prev_version:
                        self._sync_bq_schema(contract_id, service_name, version, prev_version, contract_schema)
                with self._lock:
                    self._contracts[service_name] = {
                        "contract_id": str(contract_id),
                        "service_name": service_name,
                        "version": version,
                        "contract_schema": contract_schema,
                    }
                self._versions[service_name] = version
            elif prev_version is None:
                with self._lock:
                    self._contracts[service_name] = {
                        "contract_id": str(contract_id),
                        "service_name": service_name,
                        "version": version,
                        "contract_schema": contract_schema,
                    }
                self._versions[service_name] = version

    def _sync_bq_schema(
        self,
        contract_id,
        service_name: str,
        new_version: int,
        old_version: int,
        new_schema: dict,
    ) -> None:
        """Diff contract_schema vs live BQ schema and apply ADD COLUMN for new fields."""
        bq = self._get_bq_client()
        table_ref = f"{self._bq_project}.{self._bq_dataset}.{self._bq_table}"
        try:
            bq_table = bq.get_table(table_ref)
        except Exception:
            logger.exception("Could not fetch BQ table %s for schema sync", table_ref)
            return

        existing_columns = {field.name.lower() for field in bq_table.schema}
        new_fields = new_schema.get("fields", [])

        # BQ type mapping from contract field types
        _type_map = {
            "string": "STRING",
            "integer": "INTEGER",
            "int": "INTEGER",
            "float": "FLOAT",
            "boolean": "BOOL",
            "bool": "BOOL",
            "timestamp": "TIMESTAMP",
            "date": "DATE",
            "bytes": "BYTES",
            "json": "JSON",
        }

        columns_added: list[bigquery.SchemaField] = []
        for field in new_fields:
            col_name = field.get("name", "").lower()
            col_type = _type_map.get(field.get("type", "string").lower(), "STRING")
            if col_name and col_name not in existing_columns:
                columns_added.append(
                    bigquery.SchemaField(col_name, col_type, mode="NULLABLE")
                )

        if columns_added:
            updated_schema = list(bq_table.schema) + columns_added
            bq_table.schema = updated_schema
            try:
                bq.update_table(bq_table, ["schema"])
                logger.info(
                    "BQ schema updated for %s — added %d column(s): %s",
                    table_ref,
                    len(columns_added),
                    [f.name for f in columns_added],
                )
            except Exception:
                logger.exception("BQ update_table failed for %s", table_ref)

        changes = []
        for col in columns_added:
            changes.append(("added", col.name, None, col.field_type, True))

        self._write_change_log(contract_id, service_name, old_version, new_version, changes)

    def _write_change_log(
        self,
        contract_id,
        service_name: str,
        old_version: int,
        new_version: int,
        changes: list[tuple],
    ) -> None:
        if not changes:
            return
        conn = get_db_connection()
        cur = conn.cursor()
        for change_type, col_name, old_type, new_type, bq_applied in changes:
            cur.execute(
                """
                INSERT INTO streaming_schema_change_log (
                    pipeline_id, service_name, contract_id,
                    old_version, new_version,
                    column_name, change_type,
                    old_schema_type, new_schema_type,
                    bq_alter_applied, detected_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                """,
                (
                    self._pipeline_id, service_name, str(contract_id),
                    old_version, new_version,
                    col_name, change_type,
                    old_type, new_type,
                    bq_applied,
                ),
            )
        cur.close()
        logger.info(
            "Wrote %d schema change log row(s) for pipeline %s service %s",
            len(changes), self._pipeline_id, service_name,
        )
