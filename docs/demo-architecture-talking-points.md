# Demo Architecture Talking Points

This document is for tomorrow's demo. It is intentionally presentation-oriented rather than implementation-deep.

## 1. Opening Summary

The framework is an in-house data movement platform with one shared control plane and two runtime modes:

- streaming from AWS SQS into GCP
- batch from relational databases into BigQuery

The key architectural idea is that the UI and backend do not just collect config. They manage normalized metadata that directly drives deployment, runtime execution, DQ, and operational visibility, so the operating model is through the control plane rather than direct table edits.

## 2. Core Story To Tell

### Shared control plane

- React frontend + FastAPI backend + PostgreSQL metadata store
- same control plane governs both streaming and batch
- one shared `pipelines` model supports unified listing, deployment history, and operations

### Streaming

- deploy once through Terraform
- runtime is a Cloud Function that loads config from PostgreSQL
- SQS events are contract-validated and DQ-checked before sink delivery
- overlap is controlled through instance tracking, pending-event draining, and dedupe-based exactly-once handling at the application layer
- outputs go to Pub/Sub and/or BigQuery
- every run is logged for troubleshooting and cost visibility

### Batch

- users configure sources, tables, columns, load strategy, and schedule through the backend
- metadata is persisted in PostgreSQL
- DAG generator converts metadata into Airflow DAGs
- runtime uses Composer plus Dataflow, with a small-table optimization path
- BigQuery schema sync, merge/load, size-based routing, and DQ are part of the pipeline flow

## 3. Strong Points To Emphasize

1. Metadata-driven architecture
The biggest value is that the framework generates and runs pipelines from stored metadata instead of manual per-pipeline code.

2. Unified control plane
Streaming and batch are different runtimes, but they share authentication, deployment history, pipeline inventory, DQ concepts, and operational APIs.

3. Operational traceability
Deployments, run logs, DQ logs, event logs, and alert configuration are all modeled in the schema.

4. Extensibility
The schema already has room for transforms, scaling policy, dataset-scoped DQ, and alert configuration, so the design is broader than the currently enabled happy path.

5. Practical runtime design
Batch supports schema sync and routing decisions. Streaming has overlap handling, retry behavior, dedupe protection, and event-state recovery logic.

## 4. Suggested Demo Flow

1. Start with the problem statement.
This replaces fragmented ingestion operations with one control plane for streaming and batch.

2. Show the control-plane model.
Mention UI, backend, PostgreSQL metadata, Terraform orchestration.

3. Walk through streaming.
Configuration -> deploy -> Cloud Function runtime -> contracts/DQ -> overlap and dedupe handling -> Pub/Sub/BigQuery -> logs.

4. Walk through batch.
Connection -> metadata -> DAG generation -> Composer/Dataflow -> schema sync -> BigQuery merge -> DQ -> run log.

5. Close with observability and operations.
Unified pipeline views, deployment history, scheduler control, destroy path, and alerting.

## 5. Questions I Think We Should Align On Before The Demo

These are the main implementation/positioning gaps I found while reading the code:

1. Streaming contract identification
The schema supports configurable service-identifier fields and values, but the current main runtime path validates by `payload.service_name`. Should I present service identification as current behavior or as the intended generalized design?

2. Batch DQ positioning
Batch DQ is clearly integrated, but the implementation mixes PostgreSQL control-plane metadata with BigQuery stored-procedure execution assumptions. Should we present batch DQ as production-ready, or as integrated but still being hardened?

3. Canonical documentation story
The repo has both base architecture docs and `*-v2.md` docs, and some of the v2 content is more aspirational than implemented. For the demo, should we treat the newly updated base docs as the canonical current-state reference?

4. Small-table extractor emphasis
The optimization path exists and is real, but it is not the main batch story. Do you want this called out as a major differentiator, or only as an implementation optimization if asked?

## 6. Safe Language For The Demo

When you want to stay accurate without overcommitting:

- "The framework is metadata-driven today, with some schema-forward hooks already in place for the next set of runtime features."
- "The current implementation is strongest in control-plane structure, deployment flow, and operational logging."
- "Contracts and DQ are already integrated; the remaining work is about hardening and standardizing a few execution paths."
- "Batch and streaming share the same platform model even though their runtimes are intentionally different."
- "Users manage pipeline metadata through the UI and backend APIs; direct table updates are not the intended operating model."
