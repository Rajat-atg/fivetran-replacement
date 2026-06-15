# Next Version Framework Plan

> Planned roadmap. This document captures framework-level improvements for the next version and does not describe behavior that is fully implemented today.

## Batch Dataflow Scaling

### Parallel JDBC Partitioned Reads

Current state:

The custom batch Dataflow template uses a single-reader pattern. `ReadJdbcRows` runs the configured source query from one `DoFn` instance and streams row dictionaries into `WriteToBigQuery`.

This is acceptable for correctness, early production validation, and moderate source tables. It keeps the RDS/bastion path simple and avoids introducing source-specific partitioning assumptions too early.

Limitation:

This is not a parallel JDBC partitioned read. Very large tables will be bounded by one source query, one database cursor, one SSH tunnel, and one worker-side reader. Increasing Dataflow worker count can still help downstream file-load and BigQuery write stages, but it does not parallelize source extraction.

Next-version direction:

- Add metadata for source partitioning strategy per table.
- Support primary-key or numeric-range partitioned extraction.
- Support timestamp-window partitioning for incremental tables where appropriate.
- Generate multiple bounded query shards from table metadata and source statistics.
- Run shards in parallel while preserving one staging-table output contract.
- Keep the current single-reader mode as the fallback for small tables, unsupported key types, or sources where parallel reads would overload the source database.

Open design questions:

- How should users declare partition columns: explicit column selection, primary-key inference, or source statistics discovery?
- Should the framework estimate split counts from row counts, byte estimates, or observed historical extraction throughput?
- What concurrency limits should be enforced per source connection and per bastion host?
- How should failed shards be retried and audited independently?
- Should split planning happen in Airflow before launch or inside the Dataflow template at runtime?
