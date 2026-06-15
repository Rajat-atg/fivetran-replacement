# Monthly Cost Estimate

> Date: April 25, 2026  
> Scope: GCP-only PAYG USD estimate for the ingestion framework. BigQuery target table storage is excluded.

This estimate models the framework that exists in this repository:

- Batch pipelines run through Cloud Composer. Large tables use the Dataflow JDBC Flex Template; small tables can use the small-extractor Cloud Function below the default 1 GiB threshold.
- Streaming pipelines run either in Cloud Function mode or Dataflow mode. Dataflow mode uses a relay Cloud Function, an internal Pub/Sub topic/subscription, and one dedicated always-on Dataflow streaming job per pipeline.
- Europe deployment is modeled as UK `europe-west2`, Germany `europe-west3`, and a 50/50 blended Europe view.

The numbers are planning estimates, not a billing quote. Exact billing should be refreshed from the Google Cloud Pricing Calculator or SKU export before a purchase or budget commitment.

## Pricing Basis

| Component | Base rate used | Notes |
|---|---:|---|
| Dataflow batch vCPU | $0.056 / vCPU-hour | Public Dataflow worker pricing basis. |
| Dataflow batch memory | $0.003557 / GiB-hour | Public Dataflow worker pricing basis. |
| Dataflow batch shuffle/data processed | $0.011 / GiB | Used as an approximate processing/shuffle line item. |
| Dataflow streaming vCPU | $0.069 / vCPU-hour | Higher streaming worker rate used for Europe planning. |
| Dataflow streaming memory | $0.003557 / GiB-hour | Public Dataflow worker pricing basis. |
| Pub/Sub relay traffic | $80 / TiB | Publish plus pull at $40/TiB each, for Dataflow relay mode only. |
| BigQuery operational SQL | $6.25 / TiB scanned | Models merge/DQ/query work only. Target table storage is excluded. |
| Cloud Run / Cloud Functions Gen2 | $0.000024 / vCPU-second, $0.0000025 / GiB-second | Simplified Tier 2 planning rate. |
| Cloud Composer 2 small environment | $335 / month | Planning estimate for a small Composer 2 environment. |
| Cloud SQL control-plane DB | $125 / month | Planning estimate for `db-custom-1-3840` plus small disk/backup overhead. |
| Serverless VPC Access connector | $15 / month | Planning estimate for the control-plane connector. |
| Cloud NAT for batch Dataflow egress | $0.0014 / VM-hour, $0.045 / GiB processed, $0.005 / IP-hour | Public NAT used when Dataflow reaches public bastions for RDS SSH tunnels. |
| Cloud Run UI/API baseline | $10 / month | Low-traffic backend and frontend baseline. |
| GCS, Artifact Registry, Secret Manager, logs | $25 / month | Framework artifact and metadata overhead. |
| Cloud Scheduler | $0.10 / job-month above three free jobs | Applied in streaming unit calculations. |

Sources to refresh before final budgeting:

- Dataflow: <https://cloud.google.com/dataflow/pricing>
- Cloud Composer: <https://cloud.google.com/composer/pricing>
- Cloud Run and Cloud Functions Gen2 basis: <https://cloud.google.com/run/pricing>
- Cloud SQL: <https://cloud.google.com/sql/pricing>
- Pub/Sub: <https://cloud.google.com/pubsub/pricing>
- Cloud Scheduler: <https://cloud.google.com/scheduler/pricing>
- Serverless VPC Access: <https://cloud.google.com/vpc/pricing>
- Cloud NAT: <https://cloud.google.com/nat/pricing>

## Fixed Platform Cost

These costs exist before workload volume is considered. The UK and Germany columns are kept separate for planning, but use the same base rate card here.

| Fixed component | UK monthly | Germany monthly | Blended monthly | Included? |
|---|---:|---:|---:|---|
| Cloud Composer 2 small environment | $335 | $335 | $335 | Yes |
| Cloud SQL PostgreSQL control-plane DB | $125 | $125 | $125 | Yes |
| Serverless VPC Access connector | $15 | $15 | $15 | Yes |
| Cloud NAT static IP baseline | $4 | $4 | $4 | Yes |
| Cloud Run backend and frontend baseline | $10 | $10 | $10 | Yes |
| GCS, Artifact Registry, Secret Manager, logging | $25 | $25 | $25 | Yes |
| Cloud Scheduler baseline | $1 | $1 | $1 | Yes |
| BigQuery target table storage | $0 | $0 | $0 | Excluded by design |
| **Fixed platform subtotal** | **$515** | **$515** | **$515** |  |

Formula:

```text
fixed_platform_monthly =
  composer + cloud_sql + vpc_connector + cloud_run_baseline
  + cloud_nat_static_ip + artifact_storage_secrets_logs
  + scheduler_baseline
```

## Batch Workload Cost

Assumptions:

- 30 scheduled runs per month.
- 80% of jobs are incremental SCD1; 20% are modeled as heavier full/SCD2-style jobs.
- 70% of batch jobs use Dataflow; 30% use the small-extractor Cloud Function.
- Dataflow default is `n2-standard-4`, 2 workers, max 10.
- Dataflow startup/runtime baseline is 15 minutes per Dataflow table run, plus throughput time.
- Cloud NAT is included for Dataflow-to-public-bastion SSH tunnel egress. Variable NAT cost is based on Dataflow worker-hours plus Dataflow-path GiB processed. The static NAT IP is counted in fixed platform cost.
- BigQuery operational SQL scan multiplier is 2.2x monthly ingested data for merge and DQ work.
- Target table storage is excluded.

Per-worker batch Dataflow rate:

```text
n2-standard-4 worker_hour =
  (4 vCPU * $0.056) + (16 GiB * $0.003557)
  = $0.280912 / worker-hour
```

Batch formulas:

```text
dataflow_tables = total_tables * 70%
dataflow_gb = monthly_batch_gb * 70%
small_extractor_gb = monthly_batch_gb * 30%

dataflow_worker_hours =
  dataflow_tables * 30 runs * 2 workers
  * (0.25 startup_hours + ((dataflow_gb / dataflow_tables / 30) / 20 GB_per_hour))

dataflow_compute_cost = dataflow_worker_hours * $0.280912
dataflow_processing_cost = dataflow_gb * $0.011
cloud_nat_variable_cost =
  (dataflow_worker_hours * $0.0014) + (dataflow_gb * $0.045)
bigquery_operational_sql_cost = (monthly_batch_gb / 1024) * 2.2 * $6.25
small_extractor_cost =
  small_extractor_tables * 30 runs * 0.05 hours * CF_hour_rate
  + (small_extractor_gb / 50 GB_per_hour) * CF_hour_rate

batch_monthly_cost =
  dataflow_compute_cost + dataflow_processing_cost
  + cloud_nat_variable_cost + bigquery_operational_sql_cost
  + small_extractor_cost
```

| Batch band | Monthly data | Example tables | Dataflow worker-hours | Dataflow compute | Dataflow processing | Cloud NAT variable | BQ operational SQL | Small extractor | **Batch monthly** | **Cost / GB** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| GB-small | 10 GB | 10 | 106 | $30 | $0 | $0 | $0 | $0 | **$30** | $3.05 |
| GB-medium | 100 GB | 25 | 270 | $76 | $1 | $4 | $1 | $1 | **$83** | $0.83 |
| Large GB | 500 GB | 75 | 823 | $231 | $4 | $17 | $7 | $4 | **$263** | $0.53 |
| 1 TB | 1,024 GB | 150 | 1,647 | $463 | $8 | $35 | $14 | $7 | **$527** | $0.51 |
| Few TB | 3,072 GB | 300 | 3,365 | $945 | $24 | $101 | $41 | $15 | **$1,126** | $0.37 |

Batch sensitivity:

| Batch band | Low duration | Base duration | High duration |
|---|---:|---:|---:|
| GB-small | $16 | $30 | $52 |
| GB-medium | $41 | $79 | $136 |
| Large GB | $129 | $245 | $419 |
| 1 TB | $261 | $491 | $838 |
| Few TB | $556 | $1,025 | $1,728 |

Sensitivity formula:

```text
low = non_compute_cost + (dataflow_compute_cost * 0.50)
base = non_compute_cost + dataflow_compute_cost
high = non_compute_cost + (dataflow_compute_cost * 1.75)
```

## Streaming Workload Cost

Assumptions:

- 40% of streaming pipelines use Dataflow mode.
- 60% use Cloud Function mode.
- Dataflow mode uses one dedicated always-on streaming Dataflow job per pipeline.
- Streaming Dataflow worker default is `n1-standard-2`, modeled as 2 vCPU and 7.5 GiB memory.
- Dataflow mode relay Pub/Sub is charged for publish plus pull traffic.
- Cloud Scheduler is one job per pipeline, with three free jobs per billing account not relied on for large portfolios.

Per-pipeline Dataflow streaming baseline:

```text
n1-standard-2 streaming_worker_hour =
  (2 vCPU * $0.069) + (7.5 GiB * $0.003557)
  = $0.1646775 / hour

one always-on Dataflow streaming pipeline =
  $0.1646775 * 730 hours
  = $120.21 / month
```

Streaming formulas:

```text
dataflow_pipelines = total_streaming_pipelines * 40%
cloud_function_pipelines = total_streaming_pipelines * 60%
dataflow_gb = monthly_streaming_gb * 40%
cloud_function_gb = monthly_streaming_gb * 60%

streaming_dataflow_baseline =
  dataflow_pipelines * $120.21

relay_pubsub_cost =
  (dataflow_gb / 1024) * $80

cloud_function_runtime_cost =
  scheduled_invocations + volume_processing_time

streaming_monthly_cost =
  streaming_dataflow_baseline + relay_pubsub_cost
  + cloud_function_runtime_cost + scheduler_jobs
```

| Streaming band | Monthly ingress | Example pipelines | Dataflow pipelines | Dataflow always-on | Relay Pub/Sub | Cloud Function mode | Scheduler | **Streaming monthly** | **Cost / GB** |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| GB-small | 10 GB | 2 | 0.8 | $96 | $0 | $0 | $0 | **$97** | $9.66 |
| GB-medium | 100 GB | 5 | 2.0 | $240 | $3 | $1 | $0 | **$244** | $2.44 |
| 1 TB | 1,024 GB | 10 | 4.0 | $481 | $32 | $3 | $1 | **$517** | $0.50 |
| Few TB | 3,072 GB | 25 | 10.0 | $1,202 | $96 | $10 | $2 | **$1,310** | $0.43 |

Streaming sensitivity:

| Streaming band | Low utilization | Base utilization | High utilization |
|---|---:|---:|---:|
| GB-small | $49 | $97 | $169 |
| GB-medium | $124 | $244 | $425 |
| 1 TB | $277 | $517 | $878 |
| Few TB | $709 | $1,310 | $2,212 |

Sensitivity formula:

```text
low = non_dataflow_cost + (dataflow_always_on_cost * 0.50)
base = non_dataflow_cost + dataflow_always_on_cost
high = non_dataflow_cost + (dataflow_always_on_cost * 1.75)
```

The streaming Dataflow baseline is the main cost driver because every Dataflow-mode pipeline runs a dedicated job all month, even when event volume is low.

## Unit Economics

| Unit | Monthly cost | Notes |
|---|---:|---|
| Fixed framework platform | $511 / month | One control-plane deployment. |
| Batch GB-small archetype | $30 / month | 10 GB, 10 tables, daily. Startup dominates. |
| Batch 1 TB archetype | $491 / month | 150 tables, daily, 70% Dataflow. |
| Batch few-TB archetype | $1,025 / month | 300 tables, daily, 70% Dataflow. |
| One Dataflow-mode streaming pipeline | $120 / month | Always-on `n1-standard-2` baseline only. |
| One Cloud Function-mode streaming pipeline | Usually <$5 / month | Depends on schedule frequency and payload volume. |
| Streaming 1 TB archetype | $517 / month | 10 pipelines, 40% Dataflow. |
| Streaming few-TB archetype | $1,310 / month | 25 pipelines, 40% Dataflow. |

## Portfolio Scenarios

These totals add fixed platform cost once, then add batch and streaming workload costs.

| Portfolio | Batch data/month | Streaming data/month | Batch tables | Streaming pipelines | UK total | Germany total | 50/50 Europe blended |
|---|---:|---:|---:|---:|---:|---:|---:|
| Small | 100 GB | 100 GB | 25 | 5 | $834 | $834 | **$834** |
| Medium | 500 GB | 1 TB | 75 | 10 | $1,273 | $1,273 | **$1,273** |
| Large | 1 TB | 3 TB | 150 | 25 | $2,312 | $2,312 | **$2,312** |
| Few-TB | 3 TB | 3 TB | 300 | 25 | $2,846 | $2,846 | **$2,846** |

Portfolio formula:

```text
portfolio_total =
  fixed_platform_monthly
  + batch_workload_monthly
  + streaming_workload_monthly
```

## Factors That Move Cost

| Factor | Cost impact | Why it matters |
|---|---|---|
| Streaming Dataflow pipeline count | High | Dedicated always-on jobs dominate streaming cost. |
| Batch table count | High at small data sizes | Dataflow startup overhead repeats per table per daily run. |
| Batch worker type and worker count | High | `n2-standard-4` with 2 workers is the default baseline. |
| Dataflow-mode percentage | High | Batch and streaming both become materially cheaper when smaller workloads avoid Dataflow. |
| Full/SCD2 share | Medium | Heavier merges scan more BigQuery data and run longer. |
| Daily vs intraday batch frequency | High | More runs multiply Dataflow startup and worker-hours. |
| Cloud NAT traffic and worker count | Medium | Public-bastion RDS extraction pays NAT gateway VM-hour and per-GiB processing charges. |
| BigQuery DQ/merge scan volume | Medium | Storage is excluded, but operational SQL scan cost remains. |
| Region | Medium | UK and Germany should be refreshed from exact SKUs before budget approval. |

## Exclusions And Assumptions

- BigQuery target table storage is excluded because it is expected to be common across ingestion frameworks.
- Source-system costs are excluded, including AWS RDS, AWS SQS, source bastions, and cross-cloud egress.
- Cloud NAT gateway/IP/processing cost for public-bastion Dataflow egress is included. Other network egress charges are excluded unless implicitly covered by framework service estimates.
- Support plans, taxes, committed-use discounts, enterprise discounts, free-tier credits, and invoice-level adjustments are excluded.
- The estimate assumes one control plane. Multiple isolated control planes should multiply the fixed platform subtotal.
- The estimate assumes batch and streaming share the same control-plane services.
- The estimate does not include developer/test environments unless they run the same GCP resources continuously.

## Recommendations

- Treat Dataflow-mode streaming as the first optimization target. Grouped streaming Dataflow jobs would reduce the always-on per-pipeline baseline.
- Keep small batch tables on the small-extractor path where possible. For small daily tables, Dataflow startup overhead can exceed actual data processing cost.
- Review table grouping and schedule consolidation before production rollout. Fewer daily Dataflow starts materially reduces batch cost.
- Export actual Dataflow worker-hours, BigQuery scanned bytes, and Cloud Function runtime into `batch_run_resource_log` and streaming runtime metrics, then replace these planning assumptions after the first month of real runs.
