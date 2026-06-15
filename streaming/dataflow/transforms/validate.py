"""Contract validation DoFn.

Reads the per-message service_name attribute, looks up the active contract from
the shared ContractCache, and validates the event payload fields.

Outputs:
  - main output: validated event dict (with _service_name, _pipeline_id injected)
  - side output tagged 'rejected': events that failed contract validation
"""
import json
import logging
import os
from typing import Any

import apache_beam as beam
from apache_beam import pvalue

logger = logging.getLogger(__name__)

REJECTED_TAG = "rejected"


class ValidateContractFn(beam.DoFn):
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
        self._contract_cache = None
        self._contract_failure_refresh_seconds = None

    def setup(self):
        from utils.contracts import ContractCache
        from utils.runtime_env import configure_runtime_env

        configure_runtime_env(**self._runtime_env)

        self._contract_cache = ContractCache(
            pipeline_id=self._pipeline_id,
            bq_project=self._bq_project,
            bq_dataset=self._bq_dataset,
            bq_table=self._bq_table,
        )
        self._contract_cache.start()
        self._contract_failure_refresh_seconds = self._load_contract_failure_refresh_seconds()

    def _load_contract_failure_refresh_seconds(self) -> int:
        from utils.db import get_db_connection

        fallback = int(os.environ.get("CONTRACT_FAILURE_REFRESH_SECONDS", "300"))
        try:
            conn = get_db_connection()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT config_value
                    FROM platform_config
                    WHERE config_key IN (
                      'streaming_contract_failure_refresh_seconds',
                      'contract_failure_refresh_seconds'
                    )
                    ORDER BY CASE
                      WHEN config_key = 'streaming_contract_failure_refresh_seconds' THEN 0
                      ELSE 1
                    END
                    LIMIT 1
                    """
                )
                row = cur.fetchone()
            if row and row[0]:
                return int(row[0])
        except Exception as exc:
            logger.warning(
                "ValidateContract: could not load contract refresh window from platform_config; using fallback %ss: %s",
                fallback,
                exc,
            )
        return fallback

    def teardown(self):
        if self._contract_cache:
            self._contract_cache.stop()

    def process(self, element: Any, *args, **kwargs):
        if isinstance(element, dict):
            event = element
        else:
            try:
                event = json.loads(element.decode("utf-8") if isinstance(element, bytes) else element)
            except (TypeError, json.JSONDecodeError, UnicodeDecodeError) as exc:
                logger.warning("ValidateContract: could not decode message: %s", exc)
                yield pvalue.TaggedOutput(
                    REJECTED_TAG,
                    {
                        "_pipeline_id": self._pipeline_id,
                        "_raw": element,
                        "_rejection_reason": f"decode_error: {exc}",
                    },
                )
                return

        service_name = event.get("service_name") or event.get("_service_name", "")
        contract = self._contract_cache.get_contract(service_name) if self._contract_cache else None

        if contract is None:
            if self._contract_cache and self._contract_cache.refresh_after_validation_failure(
                self._contract_failure_refresh_seconds
            ):
                contract = self._contract_cache.get_contract(service_name)
            if contract is not None:
                logger.info(
                    "ValidateContract: contract found after metadata refresh for service=%s; retrying event_id=%s",
                    service_name,
                    event.get("event_id"),
                )
            else:
                logger.warning(
                    "ValidateContract: no active contract for service=%s event_id=%s",
                    service_name,
                    event.get("event_id"),
                )
        if contract is None:
            rejected = dict(event)
            rejected.update(
                {
                    "_pipeline_id": self._pipeline_id,
                    "_service_name": service_name,
                    "_raw": event,
                    "_rejection_reason": f"no_contract_for_service: {service_name}",
                }
            )
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                rejected,
            )
            return

        schema = contract.get("contract_schema", {})
        required_fields = [
            f["name"] for f in schema.get("fields", []) if f.get("required", False)
        ]
        missing = [f for f in required_fields if f not in event]

        if missing:
            if self._contract_cache and self._contract_cache.refresh_after_validation_failure(
                self._contract_failure_refresh_seconds
            ):
                refreshed_contract = self._contract_cache.get_contract(service_name)
                refreshed_schema = (refreshed_contract or {}).get("contract_schema", {})
                refreshed_required = [
                    f["name"] for f in refreshed_schema.get("fields", []) if f.get("required", False)
                ]
                missing = [f for f in refreshed_required if f not in event]
                if not missing:
                    logger.info(
                        "ValidateContract: event_id=%s passed after contract metadata refresh",
                        event.get("event_id"),
                    )
                    event["_pipeline_id"] = self._pipeline_id
                    event["_service_name"] = service_name
                    yield event
                    return
            logger.warning(
                "ValidateContract: contract failure event_id=%s service=%s missing=%s",
                event.get("event_id"),
                service_name,
                missing,
            )
            rejected = dict(event)
            rejected.update(
                {
                    "_pipeline_id": self._pipeline_id,
                    "_service_name": service_name,
                    "_raw": event,
                    "_rejection_reason": f"missing_required_fields: {missing}",
                }
            )
            yield pvalue.TaggedOutput(
                REJECTED_TAG,
                rejected,
            )
            return

        event["_pipeline_id"] = self._pipeline_id
        event["_service_name"] = service_name
        yield event


def build_validate(
    pipeline_id: str,
    bq_project: str,
    bq_dataset: str,
    bq_table: str,
    runtime_env: dict[str, str],
) -> beam.PTransform:
    return (
        "ValidateContract"
        >> beam.ParDo(
            ValidateContractFn(pipeline_id, bq_project, bq_dataset, bq_table, runtime_env)
        ).with_outputs(REJECTED_TAG, main="valid")
    )
