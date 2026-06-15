"""Delete SQS messages after Dataflow reaches a terminal outcome."""
import logging
import os
from typing import Any

import apache_beam as beam

from utils.sqs import build_sqs_client, source_queue_url

logger = logging.getLogger(__name__)


class DeleteSqsMessageFn(beam.DoFn):
    def __init__(self, pipeline_id: str, runtime_env: dict[str, str], outcome: str):
        self._pipeline_id = pipeline_id
        self._runtime_env = runtime_env
        self._outcome = outcome
        self._sqs = None
        self._queue_url = ""
        self._local_testing = os.environ.get("LOCAL_TESTING", "").lower() == "true"


    def setup(self):
        from utils.runtime_env import configure_runtime_env
        configure_runtime_env(**self._runtime_env)


        if self._local_testing:
            logger.info("DeleteSqsMessage: LOCAL_TESTING=true, skipping SQS client setup")
            return

        self._sqs = build_sqs_client(self._pipeline_id)
        self._queue_url = source_queue_url(self._pipeline_id)

    def process(self, event: dict[str, Any], *args, **kwargs):

        if self._local_testing:
            logger.info(
                "DeleteSqsMessage: LOCAL_TESTING=true, skipping SQS delete for outcome=%s event_id=%s",
                self._outcome,
                event.get("event_id"),
            )
            yield event
            return
        
        receipt_handle = event.get("receipt_handle")
        queue_url = event.get("sqs_queue_url") or self._queue_url
        if not receipt_handle:
            logger.warning(
                "DeleteSqsMessage: no receipt_handle for outcome=%s event_id=%s",
                self._outcome,
                event.get("event_id"),
            )
            yield event
            return
        self._sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=receipt_handle)
        logger.info(
            "DeleteSqsMessage: deleted SQS message for outcome=%s event_id=%s",
            self._outcome,
            event.get("event_id"),
        )
        yield event


def build_delete_sqs_message(
    pipeline_id: str,
    runtime_env: dict[str, str],
    outcome: str,
) -> beam.PTransform:
    return f"DeleteSqsAfter{outcome}" >> beam.ParDo(
        DeleteSqsMessageFn(pipeline_id, runtime_env, outcome)
    )