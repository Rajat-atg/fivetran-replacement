# Event Log Table Next Steps

## Summary

Update `streaming_event_log` for the new `event_id` configuration model across Cloud Function and Dataflow modes. The table should keep `event_id` as the hashed dedupe key, keep `event_time` as the canonical extracted event timestamp, and add `event_key_values JSONB` so reconciliation can see the original key values used to build the hash.

This document is a planning document only. It does not change runtime code or database schema by itself.

## Schema Direction

`streaming_event_log.event_time` remains the canonical timestamp column. It stores the timestamp value extracted from `streaming_pipeline_policy.event_time_path`.

`event_time_path` remains policy configuration only. Do not add an `event_time_path` column to `streaming_event_log`, and do not write the configured path string into `event_time`.

Add `event_key_values JSONB` to preserve the unhashed event-id components used for reconciliation:

```sql
ALTER TABLE streaming_event_log
  ADD COLUMN IF NOT EXISTS event_key_values JSONB;
```

Add a GIN index for reconciliation lookups:

```sql
CREATE INDEX IF NOT EXISTS ix_streaming_event_log_event_key_values
  ON streaming_event_log USING GIN (event_key_values);
```

Keep the existing sent-window index for dedupe-window checks:

```sql
CREATE INDEX IF NOT EXISTS ix_streaming_event_log_sent_event_window
  ON streaming_event_log (pipeline_id, event_id, event_time)
  WHERE status = 'sent';
```

Add or update schema comments:

```sql
COMMENT ON COLUMN streaming_event_log.event_time IS
  'Timestamp extracted from streaming_pipeline_policy.event_time_path; used by streaming dedupe-window checks.';

COMMENT ON COLUMN streaming_event_log.event_key_values IS
  'Unhashed values extracted from streaming_pipeline_policy.event_id_path; used for reconciliation.';
```

## Event Time Behavior

Cloud Function mode must extract `event_time` from the configured `event_time_path`, not hard-code `timestamp`.

Dataflow mode must extract `event_time` from the same `event_time_path`.

Both modes should use the same JSON-path semantics:

- `$.field`
- `$field`
- `field`
- `field.nested`

If `event_time_path` is configured and resolves to a valid timestamp, write that timestamp value to `streaming_event_log.event_time`.

If `event_time_path` is absent or resolves empty, fall back to payload `timestamp` for backward compatibility.

If the extracted value cannot be parsed as a timestamp:

- Do not fail the event only because timestamp parsing failed.
- Do not write the configured path string to `event_time`.
- In Cloud Function event-log writes, store `NULL` unless a valid fallback timestamp is available.
- In Dataflow dedupe-window checks, use worker/current time only as the comparison fallback when needed.

Raw BigQuery sink behavior is out of scope for this change. Its existing `event_time_path` column currently stores the extracted timestamp value, but it should not drive `streaming_event_log`.

## Event ID And Reconciliation Behavior

`streaming_event_log.event_id` remains a single hashed string and remains the dedupe key:

```sql
PRIMARY KEY (event_id, pipeline_id)
```

For configured `event_id_path`, extract all configured fields from the payload in order. Compute `event_id` from the ordered extracted values using the configured/default hash strategy.

Store the unhashed extracted values in `event_key_values`, keyed by the configured paths exactly as stored in `streaming_pipeline_policy.event_id_path`.

Example policy:

```json
["$.account_id", "$.order_id", "$.line_id"]
```

Example `event_key_values`:

```json
{
  "$.account_id": "A1",
  "$.order_id": "O9",
  "$.line_id": "L3"
}
```

If no configured event-id values are present:

- If `generate_event_id=true`, generate an event id using the configured/default strategy.
- If `generate_event_id=false`, fall back to relay/message id.

`event_key_values` is for observability and reconciliation only. Uniqueness and dedupe remain based on `(event_id, pipeline_id)`.

## Runtime Changes

Cloud Function mode:

- Load the full policy config: `event_id_path`, `event_time_path`, `dedupe_window_seconds`, `generate_event_id`, and `event_id_strategy`.
- Update SQS parsing to return `event_id`, `event_key_values`, `event_time`, `source_message_id`, `payload`, and receipt metadata.
- Pass `event_key_values` and extracted `event_time` into `insert_event_log` and `bulk_insert_event_log`.
- Ensure pending-event drain and replay preserve `event_time` and `event_key_values` from the event-log row.

Dataflow mode:

- Update the metadata transform to attach `event_key_values` and extracted `event_time`.
- Keep dedupe-window checks based on `event_id` plus `event_time`.
- Update event-log upsert SQL to insert/update `event_key_values` and `event_time`.
- Ensure Dataflow and Cloud Function produce the same `event_id`, `event_key_values`, and `event_time` for the same payload and policy.

## Upsert Rules

On `ON CONFLICT (event_id, pipeline_id)`:

- Never downgrade rows already marked `sent`.
- Update `event_time` only when the incoming extracted timestamp is present.
- Update `event_key_values` only when incoming key values are present.
- Preserve existing `source_message_id`, `failure_type`, `service_name`, and `last_error` when incoming values are null.

## Reconciliation Queries

Query by one key value:

```sql
SELECT *
FROM streaming_event_log
WHERE pipeline_id = $1
  AND event_key_values @> '{"$.order_id": "O9"}'::jsonb;
```

Query by composite key:

```sql
SELECT *
FROM streaming_event_log
WHERE pipeline_id = $1
  AND event_key_values @> '{"$.account_id": "A1", "$.order_id": "O9"}'::jsonb;
```

Query by event time and a key value:

```sql
SELECT *
FROM streaming_event_log
WHERE pipeline_id = $1
  AND event_time >= $2
  AND event_time < $3
  AND event_key_values @> '{"$.order_id": "O9"}'::jsonb;
```

## Test Plan

Cloud Function parsing:

- Single-column `event_id_path`.
- Multi-column `event_id_path`.
- Nested and `$.`-prefixed paths.
- Missing key fields.
- `event_time_path` extraction.
- Fallback to payload `timestamp`.
- Invalid timestamp handling.

Dataflow metadata extraction:

- Same cases as Cloud Function parsing.
- Matching `event_id`, `event_key_values`, and `event_time` for identical payload and policy.

Event-log insert/upsert:

- Writes `event_id`, `event_time`, and `event_key_values`.
- Preserves `sent` status on conflict.
- Updates `event_time` and `event_key_values` only when incoming values are present.

Schema idempotency:

- `event_time TIMESTAMP` exists.
- `event_key_values JSONB` exists.
- `ix_streaming_event_log_sent_event_window` exists.
- `ix_streaming_event_log_event_key_values` exists.

Reconciliation:

- Query by a single `event_key_values` entry using `@>`.
- Query by multiple `event_key_values` entries using `@>`.
- Query by event-time range plus key value.

## Assumptions

- `event_time_path` is policy/config only and must not be added to `streaming_event_log`.
- `event_time` in `streaming_event_log` always means the extracted timestamp value, never the configured path string.
- `event_key_values` stores the actual values used to generate the hashed `event_id`.
- Raw BigQuery column cleanup for the misleading `event_time_path` name is a separate change.
