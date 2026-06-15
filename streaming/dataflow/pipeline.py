"""Dataflow Flex Template entrypoint for streaming SQS→BQ ingestion.

Flow:
  Pub/Sub relay subscription
    → ReadMetadataAndDedupCheck
    → parse raw bytes / enrich event identity from metadata
    → skip duplicates already sent inside event-time dedupe window
    → ValidateContract (side output: rejected)
    → RunDQ (pre-load: per-record Python DQ, flushed at bundle boundaries)
    → FlattenEvent
    → WriteToBigQuery
    → LogSentEvent

  rejected side output → LogRejectedEvent (no BQ write)

Background threads (started by worker DoFn setup/teardown):
  ContractCache         — polls streaming_data_contracts every 60s; reloads
                          validation schema and syncs BQ columns on version change.
  StreamingPostLoadDQRunner — executes BQ SPs for post_load DQ rules every 300s;
                          logs results to dq_run_log with streaming_pipeline_id.

Instance registry: on startup this job inserts a row with
  instance_id = df-{dataflow_job_id}
  runtime_type = 'dataflow'
and updates it to 'draining' on pipeline shutdown.
"""
import argparse
import logging
import os
os.environ["PG_SSLMODE"] = "disable"
import apache_beam as beam
from apache_beam.io.gcp import pubsub as beam_pubsub
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from transforms.validate import build_validate, REJECTED_TAG
from transforms.dq import build_dq
from transforms.flatten import build_flatten
from transforms.bq_sink import build_write_confirmed_to_bigquery, WriteConfirmedToBigQueryFn
from transforms.event_log import build_log_sent, build_log_rejected, build_log_duplicate
from transforms.sqs_delete import build_delete_sqs_message
from transforms.metadata import (
    build_metadata_and_dedupe,
    DUPLICATE_TAG,
    REJECTED_TAG as METADATA_REJECTED_TAG,
)
from utils.destinations import load_bq_destinations
from utils.db import get_db_connection
from utils.runtime_env import configure_runtime_env


logger = logging.getLogger(__name__)


def run(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("--pipeline_id",          required=True)
    parser.add_argument("--subscription",         required=True,
                        help="Full Pub/Sub subscription path (projects/…/subscriptions/…)")
    parser.add_argument("--project_id",           required=True)
    parser.add_argument("--pg_host",              required=True)
    parser.add_argument("--pg_db",                required=True)
    parser.add_argument("--pg_user",              required=True)
    parser.add_argument("--pg_password_secret_id", required=True)
    parser.add_argument("--pg_port",              default="5432")
    parser.add_argument("--dq_project",           default="")
    parser.add_argument("--dq_dataset",           default="DataQuality")
    parser.add_argument("--contract_failure_refresh_seconds", default="300")
    known_args, pipeline_args = parser.parse_known_args(argv)

    pipeline_id  = known_args.pipeline_id
    subscription = known_args.subscription
    bq_project   = known_args.project_id

    configure_runtime_env(
        pg_host=known_args.pg_host,
        pg_db=known_args.pg_db,
        pg_user=known_args.pg_user,
        pg_password_secret_id=known_args.pg_password_secret_id,
        dq_project=known_args.dq_project or known_args.project_id,
        dq_dataset=known_args.dq_dataset or "DataQuality",
        pg_port=known_args.pg_port,
        contract_failure_refresh_seconds=known_args.contract_failure_refresh_seconds,
    )
    bq_destinations = load_bq_destinations(pipeline_id)
    if not bq_destinations:
        raise RuntimeError(f"No enabled BQ destinations found for pipeline {pipeline_id}")
    logger.info(
        "Loaded %d BQ destination(s): %s",
        len(bq_destinations),
        [d["table_ref"] for d in bq_destinations],
    )
    # Use first destination for validate/dq (contract schema sync)
    primary = bq_destinations[0]
    primary_dataset = primary["table_ref"].split(".")[1]
    primary_table   = primary["table_ref"].split(".")[2]

    runtime_env = {
        "pg_host": known_args.pg_host,
        "pg_db": known_args.pg_db,
        "pg_user": known_args.pg_user,
        "pg_password_secret_id": known_args.pg_password_secret_id,
        "dq_project": known_args.dq_project or bq_project,
        "dq_dataset": known_args.dq_dataset or "DataQuality",
        "pg_port": known_args.pg_port if hasattr(known_args, "pg_port") else "5432",
        "contract_failure_refresh_seconds": known_args.contract_failure_refresh_seconds,
    }

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as p:
        raw = (
            p
            | "ReadFromPubSub" >> beam_pubsub.ReadFromPubSub(
                subscription=subscription,
                with_attributes=True,
            )
        )

        metadata_checked = raw | build_metadata_and_dedupe(pipeline_id, runtime_env)

        validated = metadata_checked.valid | build_validate(
            pipeline_id,
            bq_project,
            primary_dataset,
            primary_table,
            runtime_env,
        )

        dq_checked = (
            validated.valid
            | build_dq(pipeline_id, bq_project, primary_dataset, primary_table, runtime_env)
        )

        write_ready = (
            dq_checked
            | build_flatten(pipeline_id, runtime_env)
        )


        for dest in bq_destinations:
            table_ref  = dest["table_ref"]
            routing_field = dest.get("routing_field", "")   #NEW
            routing_value = dest.get("routing_value", "")   #NEW
            safe_label = table_ref.replace(".", "_")
            sent = (
                write_ready
                | f"WriteRowsToBigQuery_{safe_label}" >> beam.ParDo(
                    WriteConfirmedToBigQueryFn(pipeline_id, table_ref,routing_field=routing_field,routing_value=routing_value,)
                )
            )
            sent_logged = (
                sent
                | f"LogSentEvent_{safe_label}" >> build_log_sent(pipeline_id, runtime_env)
            )
            _ = (
                sent_logged
                | f"DeleteSqsAfterSent_{safe_label}" >> build_delete_sqs_message(
                    pipeline_id, runtime_env, f"Sent_{safe_label}"
                )
            )

        contract_rejected = validated[REJECTED_TAG] | build_log_rejected(
            pipeline_id, runtime_env, label="LogContractRejectedEvent"
        )
        _ = contract_rejected | build_delete_sqs_message(pipeline_id, runtime_env, "Rejected")

        metadata_rejected = metadata_checked[METADATA_REJECTED_TAG] | build_log_rejected(
            pipeline_id, runtime_env, label="LogMetadataRejectedEvent"
        )
        _ = metadata_rejected | build_delete_sqs_message(
            pipeline_id, runtime_env, "MetadataRejected"
        )

        duplicates = metadata_checked[DUPLICATE_TAG] | build_log_duplicate(pipeline_id, runtime_env)
        _ = duplicates | build_delete_sqs_message(pipeline_id, runtime_env, "Duplicate")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()