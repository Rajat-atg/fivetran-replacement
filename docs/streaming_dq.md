📘 Streaming Data Quality Framework Documentation

1. Objective
Ensure that only high-quality, validated events are published to Pub/Sub by applying real-time, configurable data quality (DQ) checks on streaming data.

2. Architecture Overview

SQS (Event Source)
      ↓
Python Consumer (DQ Engine)
      ↓
 ┌───────────────┬───────────────┐
 ↓                               ↓
PASS                          FAIL
 ↓                               ↓
Pub/Sub                     DLQ / Error Topic


3. Core Design Principles

✅ 1. Metadata-Driven

All rules are configured in DB tables (no hardcoding)


✅ 2. Separation of Concerns
Layer	Responsibility
dq_rules	Rule definitions (WHAT)
dq_rule_mapping	Rule application (WHERE + HOW)
Python DQ Engine	Rule execution
Pipeline	Data movement
✅ 3. Pre-Configured Execution

Rules are selected BEFORE pipeline execution via UI
→ Stored in mapping table
→ Loaded at service startup


4. Metadata Tables

🔸 4.1 dq_rules (MASTER TABLE)

✅ DDL

CREATE TABLE dq_rules (
  rule_id INT64,
  rule_name STRING,
  rule_type STRING,
  rule_description STRING,
  execution_type STRING,   -- STREAM / BATCH / BOTH
  severity STRING,         -- LOW / MEDIUM / HIGH
  is_active BOOL,
  created_at TIMESTAMP
);


✅ Sample Data

rule_id | rule_name        | rule_type | rule_description                 | execution_type | severity | is_active | created_at
-------------------------------------------------------------------------------------------------------------------------------------------
1       | not_null_check   | NOT_NULL  | Field must not be null           | BOTH           | HIGH     | TRUE      | 2026-03-01 10:00:00
2       | range_check      | RANGE     | Value must be within range       | BOTH           | HIGH     | TRUE      | 2026-03-01 10:00:00
3       | email_check      | EMAIL     | Valid email format               | STREAM         | MEDIUM   | TRUE      | 2026-03-01 10:00:00
4       | phone_check      | PHONE     | Valid phone format               | STREAM         | MEDIUM   | TRUE      | 2026-03-01 10:00:00
5       | age_check        | AGE       | Age within acceptable limits     | STREAM         | LOW      | TRUE      | 2026-03-01 10:00:00


🔸 4.2 dq_rule_mapping (APPLICATION TABLE)

✅ DDL

CREATE TABLE dq_rule_mapping (
  mapping_id INT64,
  rule_id INT64,

  streaming_pipeline_id STRING,        -- identifies streaming pipeline
  entity_mapping STRING,     -- event type

  project_id STRING,
  dataset_name STRING,
  table_name STRING,

  column_names ARRAY<STRING>,  -- [] = table-level rule
  rule_params JSON,            -- ONLY validation params

  is_active BOOL,
  created_by STRING,
  created_at TIMESTAMP
);


✅ Sample Data

mapping_id | rule_id | streaming_pipeline_id     | entity_mapping | project_id | dataset_name | table_name | column_names       | rule_params                 | is_active | created_by | created_at
-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------
1          | 1       | orders_pipeline | orders         | proj1      | sales        | orders     | ["order_id"]       | {}                          | TRUE      | user1      | 2026-03-01
2          | 1       | orders_pipeline | orders         | proj1      | sales        | orders     | ["customer_id"]    | {}                          | TRUE      | user1      | 2026-03-01
3          | 2       | orders_pipeline | orders         | proj1      | sales        | orders     | ["amount"]         | {"min":0,"max":10000}       | TRUE      | user1      | 2026-03-01
4          | 3       | user_pipeline   | users          | proj1      | sales        | users      | ["email"]          | {}                          | TRUE      | user2      | 2026-03-01
5          | 4       | user_pipeline   | users          | proj1      | sales        | users      | ["phone"]          | {}                          | TRUE      | user2      | 2026-03-01
6          | 5       | user_pipeline   | users          | proj1      | sales        | users      | ["age"]            | {"min_age":18,"max_age":60} | TRUE      | user2      | 2026-03-01


5. Key Concepts

✅ streaming_pipeline_id
* Identifies pipeline 
* Fixed during runtime

✅ entity_mapping
* Derived from event payload (e.g., event_type)
* Used to fetch rules

✅ column_names
* Column-level rules → ["amount"]
* Multi-column → ["start_date","end_date"]
* Table-level → []

✅ rule_params

Contains ONLY validation inputs

Examples:

{"min": 0, "max": 1000}
{"min_age": 18, "max_age": 60}
{}


6. Rule Lifecycle

Step 1: User Configuration (UI)
User selects:
- entity_mapping
- rule_id
- columns
- parameters


Step 2: Mapping Table Update

Data inserted into dq_rule_mapping


Step 3: Pipeline Deployment
Terraform provisions:
* SQS consumer
* Python DQ service
* Pub/Sub topic

7. Rule Preloading (Startup Phase)

✅ Query

SELECT 
  m.pipeline_id,
  m.entity_mapping,
  m.column_names,
  m.rule_params,
  r.rule_type,
  r.severity
FROM dq_rule_mapping m
JOIN dq_rules r
  ON m.rule_id = r.rule_id
WHERE m.pipeline_id = 'orders_pipeline'
  AND m.is_active = TRUE
  AND r.is_active = TRUE
  AND r.execution_type IN ('STREAM','BOTH');


✅ Cache

RULE_CACHE = {
  ("orders_pipeline", "orders"): [
    {
      "rule_type": "NOT_NULL",
      "columns": ["order_id"],
      "params": {},
      "severity": "HIGH"
    },
    {
      "rule_type": "RANGE",
      "columns": ["amount"],
      "params": {"min": 0, "max": 1000},
      "severity": "HIGH"
    }
  ]
}


8. Streaming Execution Flow


    1. Event pulled from SQS
    2. Parse payload
    3. Identify entity_mapping

    4. Fetch rules from CACHE using:
        (pipeline_id, entity_mapping)

    5. For each rule:
        → Get rule_type
        → Get columns
        → Get params
        → Resolve Python method
        → Execute rule

    6. Aggregate results

    7. Decision:
        PASS → Publish to Pub/Sub
        FAIL → Send to DLQ

    8. Log results


    9. Python Rule Execution Model

✅ Rule Registry

RULE_REGISTRY = {
    "NOT_NULL": DQRules.not_null,
    "RANGE": DQRules.range_check,
    "EMAIL": DQRules.email_check,
    "PHONE": DQRules.phone_check,
    "AGE": DQRules.age_check
}


✅ Execution Patterns
Rule Type	Input
Column-level	value

value = payload.get(column)
result = rule_fn(value, params)

Rule Type	Input
Multi-column	payload

result = rule_fn(payload, params)


10. Decision Strategy

✅ Strict Mode

Any failure → reject event


✅ Severity-Based

HIGH → reject
LOW → log only


11. Error Handling

Failed Events
* Sent to DLQ
* Logged for debugging

Example

{
  "payload": {...},
  "failed_rules": ["RANGE","EMAIL"]
}


12. Performance Strategy

* Rules preloaded into memory
* No DB calls per event
* Cache by (pipeline_id, entity_mapping)

13. Limitations

Streaming cannot handle:
* duplicates across dataset
* aggregates
* cross-row checks

Solution

Handled via batch DQ in BigQuery


14. Final Architecture Insight

dq_rules        → reusable definitions
dq_rule_mapping → pipeline-specific application
Python engine   → execution


15. Final Mental Model

Design Time:
    User selects rules → stored in mapping table

Runtime:
    Rules loaded into cache → applied per event


16. One-Line Summary

A metadata-driven streaming DQ system where user-configured rules are preloaded and executed in real time on each event before publishing clean data to Pub/Sub

📘 Batch Data Quality Framework

Objective
Ensure data quality on events already landed in BigQuery target tables by executing configurable, rule-based DQ checks post-ingestion.

Architecture Overview

Streaming Pipeline Execution
         ↓
  Target BQ Table (data landed)
         ↓
  User Configures Rules (UI)
         ↓
  dq_rule_mapping (config stored)
         ↓
  Stored Procedure (DQ Engine)
         ↓
  dq_run_log (results + logs stored)

Batch Execution Flow
Step 1 — Data Ingestion
Streaming pipeline executes and stores event data into the target BigQuery table.

Step 2 — Rule Configuration (UI)
User selects:

Target table / column

DQ rule from catalog

Required parameters specific to the rule

Step 3 — Config Persistence
Rule configuration (rule, table, column, parameters, etc.) is stored in dq_rule_mapping.

Step 4 — Rule Execution
On user-triggered execute, a backend Stored Procedure picks the config from dq_rule_mapping and executes the selected rule against the target table.

Step 5 — Logging
Execution results and detailed logs are stored in dq_run_log