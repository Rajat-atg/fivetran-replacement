# Streaming Throughput Estimate

> Date: May 4, 2026  
> Scope: Planning estimate for data accepted and processed by the streaming pipeline.

This document models the streaming framework that exists in this repository:

- Cloud Function mode reads AWS SQS, validates contracts, runs pre-load DQ, writes enabled sinks, and records event/runtime telemetry in PostgreSQL.
- Dataflow mode uses the Cloud Function as an SQS-to-Pub/Sub relay. Dataflow then continuously drains the relay Pub/Sub subscription and writes BigQuery, event logs, and DQ results.
- Dataflow autoscaling increases downstream Pub/Sub-to-BigQuery processing capacity during spikes, but the scheduled relay Cloud Function still controls how quickly SQS data is accepted into GCP.

Unless a table says otherwise, throughput numbers are for one streaming pipeline connected to one source queue.

The numbers below are planning estimates, not benchmark results. Real throughput must be validated with representative payloads, contracts, DQ rules, BigQuery behavior, and PostgreSQL logging volume.

## Framework Defaults

| Area | Default | Source / note |
|---|---:|---|
| Average event payload | 10 KB | Planning assumption for all MB/sec conversions. |
| Standard per-event processing time | 8 ms CPU/event | Planning assumption for contract validation plus pre-load DQ. |
| SQS `batch_size` | 10 | SQS `MaxNumberOfMessages`; AWS caps this at 10. |
| SQS `wait_time_seconds` | 5 sec | Long-poll wait time. |
| SQS `visibility_timeout` | 120 sec | Redelivery window for messages not deleted. |
| Scheduler cron | `*/25 * * * *` | Default deployment cadence. |
| Function timeout persisted by deployment | 540 sec | Used by current backend insert path. |
| Function timeout Terraform fallback | 1,800 sec | Used if runtime tfvars are applied directly. |
| Phase A | 30 sec | Overlap check / predecessor wait budget. |
| Phase C | 30 sec | Shutdown / handoff budget. |
| Active processing window | 480 sec | `540 - 30 - 30`. |
| Cloud Function resources | 1 vCPU, 512 MB | Metering defaults and Terraform `available_memory = "512M"`. |
| Function max instances | 3 | Current Terraform setting. Single-active-instance logic still prevents parallel processing per pipeline. |
| Dataflow default worker | `n1-standard-2` | 2 vCPU, 7.5 GB memory. |
| Dataflow autoscaling | min 1, max 5 workers | Current default worker floor and ceiling. |

## Throughput Model

Cloud Function mode and Dataflow mode have different bottlenecks.

In Cloud Function mode, the same function invocation accepts SQS data and performs validation, DQ, sink writes, and event logging. Increasing SQS polling settings helps only until CPU, memory, sink, or PostgreSQL logging becomes the bottleneck.

In Dataflow mode, the function accepts SQS data and publishes it to the relay Pub/Sub topic. Dataflow consumes Pub/Sub continuously. This separates the acceptance bottleneck from downstream processing, which lets Dataflow autoscaling absorb Pub/Sub backlog during spikes.

Planning formulas:

```text
active_processing_seconds =
  function_timeout_seconds - phase_a_seconds - phase_c_seconds

sqs_receive_cycles_per_invocation =
  active_processing_seconds / wait_time_seconds

max_events_accepted_per_invocation =
  sqs_receive_cycles_per_invocation * batch_size

accepted_events_per_second =
  max_events_accepted_per_invocation / scheduler_interval_seconds

accepted_mb_per_second =
  accepted_events_per_second * average_event_kb / 1024

per_event_processing_ms =
  contract_validation_ms + pre_load_dq_ms + transform_ms + log_overhead_ms

processing_capacity_events_per_second =
  allocated_vcpu * (1000 / per_event_processing_ms)

effective_cloud_function_events_per_second =
  min(sqs_acceptance_events_per_second, processing_capacity_events_per_second)

dataflow_min_compute_vcpu =
  min_workers * worker_vcpu

dataflow_max_compute_vcpu =
  max_workers * worker_vcpu

dataflow_min_processing_events_per_second =
  dataflow_min_compute_vcpu * (1000 / per_event_processing_ms)

dataflow_max_processing_events_per_second =
  dataflow_max_compute_vcpu * (1000 / per_event_processing_ms)

autoscaling_capacity_multiplier =
  max_workers / min_workers

extra_max_throughput_from_autoscaling =
  base_dataflow_throughput * (autoscaling_capacity_multiplier - 1)
```

Important concurrency guardrail:

```text
sustainable_events_per_second_with_single_active_instance =
  (batch_size / wait_time_seconds)
  * (active_processing_seconds / function_timeout_seconds)
```

The current function code checks for another running instance of the same pipeline. If a predecessor is still running, the new invocation waits during Phase A and can shut down without processing. For Cloud Function mode, the scheduler remains fixed at 25 minutes for overlap handling around provisioning and shutdown. That scheduling guard does not add event-processing duration; it only controls when the next invocation is allowed to start.

With the current deployment defaults:

```text
active_processing_seconds = 540 - 30 - 30 = 480 seconds
default max events per invocation = (480 / 5) * 10 = 960 events
default max data per invocation = 960 * 10 KB = 9.375 MB
single-active-instance sustainable rate = (10 / 5) * (480 / 540) = 1.78 events/sec
single-active-instance sustainable data rate = 1.78 * 10 / 1024 = 0.017 MB/sec
```

## Actual Throughput Scenarios

These tables convert the formulas into concrete numbers using the current framework defaults and a 10 KB event. Cloud Function mode uses the fixed 25-minute scheduler interval required for overlap handling. The scheduler interval is not counted as event-processing time.

### SQS acceptance by configuration

| Scenario | Scheduler | `batch_size` | `wait_time_seconds` | Events per invocation | Formula accepted eps | Single-active cap eps | Practical accepted eps | Practical MB/sec | Practical GB/day | Practical GB/month |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Conservative polling | 25 min | 5 | 5 | 480 | 0.32 | 0.89 | 0.32 | 0.003 | 0.26 | 7.91 |
| Default low frequency | 25 min | 10 | 5 | 960 | 0.64 | 1.78 | 0.64 | 0.006 | 0.53 | 15.82 |
| Slow long-poll | 25 min | 10 | 10 | 480 | 0.32 | 0.89 | 0.32 | 0.003 | 0.26 | 7.91 |
| Fast polling | 25 min | 10 | 1 | 4,800 | 3.20 | 8.89 | 3.20 | 0.031 | 2.64 | 79.10 |
| Max SQS receive frequency | 25 min | 10 | 0.5 | 9,600 | 6.40 | 17.78 | 6.40 | 0.063 | 5.27 | 158.20 |

Interpretation:

- With the current defaults, one pipeline accepts about 0.64 events/sec, or about 15.82 GB/month at 10 KB/event.
- Keeping the 25-minute scheduler and moving to `batch_size=10`, `wait_time_seconds=1` raises practical accepted throughput to about 3.20 events/sec, or about 79.10 GB/month.
- Scheduler duration does not add event-processing time; only the active processing window and SQS receive loop control how many messages are processed per invocation.

### Cloud Function mode processed throughput

In Cloud Function mode, processed throughput is:

```text
processed_eps =
  min(practical_accepted_eps, compute_capacity_eps, sink_capacity_eps, event_log_capacity_eps)
```

The table below includes the validation/DQ compute factor. It does not cap for sink or PostgreSQL capacity because those must be measured.

| Scenario | CF vCPU | Per-event profile | Practical accepted eps | Compute capacity eps | Processed eps before sink/log caps | Processed MB/sec | Processed GB/month |
|---|---:|---|---:|---:|---:|---:|---:|
| Default low frequency | 1 | Light, 3 ms/event | 0.64 | 333 | 0.64 | 0.006 | 15.82 |
| Default low frequency | 1 | Standard, 8 ms/event | 0.64 | 125 | 0.64 | 0.006 | 15.82 |
| Default low frequency | 1 | Heavy, 30 ms/event | 0.64 | 33 | 0.64 | 0.006 | 15.82 |
| Fast polling | 1 | Standard, 8 ms/event | 3.20 | 125 | 3.20 | 0.031 | 79.10 |
| Fast polling | 1 | Heavy, 30 ms/event | 3.20 | 33 | 3.20 | 0.031 | 79.10 |
| Fast polling | 2 | Heavy, 30 ms/event | 3.20 | 67 | 3.20 | 0.031 | 79.10 |
| Max SQS receive frequency | 4 | Heavy, 30 ms/event | 6.40 | 133 | 6.40 | 0.063 | 158.20 |

For the current single-pipeline runtime, SQS acceptance is the bottleneck in these Cloud Function scenarios. Heavier validation and DQ become the bottleneck only when aggregate accepted input rises above compute capacity, such as multiple pipelines sharing the same function pattern, a future parallel-acceptance design, or significantly lower per-event source wait time outside the current single-active guardrail.

### Dataflow mode end-to-end scenarios

In Dataflow mode, use two rates:

```text
relay_acceptance_eps =
  practical SQS-to-Pub/Sub acceptance rate

downstream_processing_eps =
  Dataflow validation/DQ/transform/log processing capacity

end_to_end_eps =
  min(relay_acceptance_eps, downstream_processing_eps)
```

| Scenario | Relay config | Dataflow config | Per-event profile | Relay accepted eps | Dataflow min eps | Dataflow max eps | End-to-end at min workers | End-to-end at max workers | Max downstream headroom |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| Default relay + default Dataflow | 25 min, batch 10, wait 5 | `n1-standard-2`, 1 to 5 workers | Standard | 0.64 | 250 | 1,250 | 0.64 eps / 0.006 MBps | 0.64 eps / 0.006 MBps | 1,249.36 eps |
| Fast relay + default Dataflow | 25 min, batch 10, wait 1 | `n1-standard-2`, 1 to 5 workers | Standard | 3.20 | 250 | 1,250 | 3.20 eps / 0.031 MBps | 3.20 eps / 0.031 MBps | 1,246.80 eps |
| Fast relay + default Dataflow, heavy DQ | 25 min, batch 10, wait 1 | `n1-standard-2`, 1 to 5 workers | Heavy | 3.20 | 67 | 333 | 3.20 eps / 0.031 MBps | 3.20 eps / 0.031 MBps | 330.13 eps |
| Fast relay + medium Dataflow | 25 min, batch 10, wait 1 | `n1-standard-4`, 2 to 10 workers | Standard | 3.20 | 1,000 | 5,000 | 3.20 eps / 0.031 MBps | 3.20 eps / 0.031 MBps | 4,996.80 eps |
| Fast relay + large Dataflow | 25 min, batch 10, wait 1 | `n1-standard-8`, 4 to 20 workers | Standard | 3.20 | 4,000 | 20,000 | 3.20 eps / 0.031 MBps | 3.20 eps / 0.031 MBps | 19,996.80 eps |

For one current-framework pipeline, the relay Cloud Function usually caps end-to-end throughput before Dataflow compute does. Dataflow autoscaling still matters for spikes after data reaches Pub/Sub, for heavier validation/DQ workloads, and for future or portfolio-level designs where aggregate relay acceptance can exceed the min-worker processing rate.

## Per-Event Validation and DQ Time

SQS polling determines how many events can be accepted. Contract validation, DQ checks, transformations, sink writes, and logging determine how many accepted events can actually be processed. This document models the CPU-heavy portion as `per_event_processing_ms`.

In Cloud Function mode, this time is spent inside the Cloud Function before events are written to sinks. In Dataflow mode, the relay function does minimal processing, then Dataflow workers spend time on validation, DQ, flattening, BigQuery writes, and event logging. Post-load DQ in Dataflow also adds periodic BigQuery stored-procedure work, so it should be measured separately during load tests.

Planning profiles:

| Workload profile | Contract validation | Pre-load DQ | Transform/log overhead | Total per-event CPU | Capacity per vCPU |
|---|---:|---:|---:|---:|---:|
| Light | 1 ms | 1 ms | 1 ms | 3 ms | 333 eps |
| Standard | 3 ms | 3 ms | 2 ms | 8 ms | 125 eps |
| Heavy | 10 ms | 15 ms | 5 ms | 30 ms | 33 eps |

The effective processing rate is the lower of source acceptance and compute processing:

```text
effective_events_per_second =
  min(source_acceptance_events_per_second, compute_processing_events_per_second)
```

For the current 1 vCPU Cloud Function default:

| Workload profile | Compute capacity | MB/sec at 10 KB/event | When it matters |
|---|---:|---:|---|
| Light | 333 eps | 3.26 MBps | Usually above SQS acceptance; source polling is likely the bottleneck. |
| Standard | 125 eps | 1.22 MBps | Above default acceptance; can matter with lower `wait_time_seconds` and frequent schedules. |
| Heavy | 33 eps | 0.33 MBps | Can bottleneck high-frequency polling or large DQ rule sets. |

Example with the fixed 25-minute scheduler, `batch_size=10`, and `wait_time_seconds=1`:

```text
source_acceptance_events_per_second = 3.20 eps
light effective current-framework rate = min(3.20, 333) = 3.20 eps
standard effective current-framework rate = min(3.20, 125) = 3.20 eps
heavy effective current-framework rate = min(3.20, 33) = 3.20 eps
```

This is why validation and DQ timing must be included in load tests. Once per-event CPU time exceeds the source acceptance rate, larger compute or Dataflow scaling is required to increase processed throughput.

## Cloud Function Acceptance Sensitivity

These tables show accepted events/sec and MB/sec with the fixed 25-minute scheduler. They are useful for comparing `batch_size` and `wait_time_seconds` changes without changing the overlap-handling schedule.

Assumptions:

- `function_timeout_seconds = 540`
- `phase_a_seconds = 30`
- `phase_c_seconds = 30`
- `active_processing_seconds = 480`
- average event size = 10 KB

### 25-minute schedule

`scheduler_cron = */25 * * * *`, `scheduler_interval_seconds = 1,500`

| `wait_time_seconds` | `batch_size=1` | `batch_size=5` | `batch_size=10` |
|---:|---:|---:|---:|
| 1 | 0.32 eps / 0.003 MBps | 1.60 eps / 0.016 MBps | 3.20 eps / 0.031 MBps |
| 5 | 0.06 eps / 0.001 MBps | 0.32 eps / 0.003 MBps | 0.64 eps / 0.006 MBps |
| 10 | 0.03 eps / 0.000 MBps | 0.16 eps / 0.002 MBps | 0.32 eps / 0.003 MBps |

## Cloud Function Compute Bands

| Band | Compute | Light profile | Standard profile | Heavy profile | Practical bottleneck |
|---|---:|---:|---:|---:|---|
| Small / current default | 1 vCPU, 512 MB | 333 eps | 125 eps | 33 eps | Sink latency and PostgreSQL event logging usually dominate before raw CPU at default polling. |
| Medium | 2 vCPU, 1 GiB | 667 eps | 250 eps | 67 eps | Requires Terraform/function resource changes; SQS batch size remains capped at 10. |
| Large | 4 vCPU, 2 GiB | 1,333 eps | 500 eps | 133 eps | Still single-active per pipeline unless the runtime concurrency model changes. |

Cloud Function sizing does not change SQS `MaxNumberOfMessages`. It gives each invocation more CPU and memory to process each batch faster and reduces the chance that validation, DQ, sink writes, or event-log updates consume the whole active window.

## Dataflow Autoscaling

Dataflow mode starts the job with:

```text
num_workers = min_workers
max_workers = max_workers
machine_type = worker_machine_type
```

Autoscaling comes into effect when Dataflow observes backlog, lag, or worker utilization pressure. In this framework, the primary backlog signal is the relay Pub/Sub subscription. When the relay Cloud Function publishes faster than the current workers can process, Pub/Sub backlog grows and Dataflow can add workers up to `max_workers`. After backlog and utilization drop, Dataflow can scale back down.

Autoscaling helps after events have reached Pub/Sub. It does not make the relay Cloud Function read SQS faster. If SQS acceptance is below Dataflow capacity, Dataflow will stay underutilized. If relay acceptance exceeds Dataflow max capacity, Pub/Sub backlog continues to grow until worker size/count increases or input rate falls.

### Autoscaling capacity

| Band | Worker type | Worker sizing | vCPU range | Memory range | Max multiplier | Extra theoretical downstream throughput |
|---|---|---:|---:|---:|---:|---:|
| Default | `n1-standard-2` | min 1, max 5 | 2 to 10 | 7.5 to 37.5 GB | 5x | +400% over min-worker baseline |
| Medium | `n1-standard-4` | min 2, max 10 | 8 to 40 | 30 to 150 GB | 5x | +400% over min-worker baseline |
| Large | `n1-standard-8` | min 4, max 20 | 32 to 160 | 120 to 600 GB | 5x | +400% over min-worker baseline |

The max multiplier is theoretical and assumes the pipeline scales close to linearly with workers. Real throughput can flatten earlier because of BigQuery write limits, PostgreSQL event-log writes, contract/DQ CPU time, network latency, or hot keys in transformed output.

### Spike example

Let `X` be the measured downstream Dataflow throughput at `min_workers`.

```text
base_dataflow_throughput = X events/sec
max_workers = 5 * min_workers
theoretical_max_dataflow_throughput = 5X events/sec
extra_theoretical_throughput = 4X events/sec
```

For 10 KB events:

```text
X events/sec = X * 10 / 1024 MB/sec
5X events/sec = 5 * X * 10 / 1024 MB/sec
4X extra events/sec = 4 * X * 10 / 1024 MB/sec
```

Example with a measured baseline of 1,000 events/sec at `min_workers`:

| Metric | Events/sec | MB/sec at 10 KB/event |
|---|---:|---:|
| Baseline at `min_workers` | 1,000 | 9.77 |
| Theoretical max at `5x` workers | 5,000 | 48.83 |
| Extra autoscaling headroom | 4,000 | 39.06 |

This example is only a conversion model. The actual value of `X` must come from a load test.

## Dataflow Downstream Capacity Bands

| Band | Worker type | Min workers | Max workers | Light profile | Standard profile | Heavy profile |
|---|---|---:|---:|---:|---:|---:|
| Default | `n1-standard-2` | 1 | 5 | 667 to 3,333 eps | 250 to 1,250 eps | 67 to 333 eps |
| Medium | `n1-standard-4` | 2 | 10 | 2,667 to 13,333 eps | 1,000 to 5,000 eps | 267 to 1,333 eps |
| Large | `n1-standard-8` | 4 | 20 | 10,667 to 53,333 eps | 4,000 to 20,000 eps | 1,067 to 5,333 eps |

At 10 KB/event, convert eps to MB/sec with:

```text
MB/sec = events_per_second * 10 / 1024
```

For the standard profile:

| Band | Min downstream MB/sec | Max downstream MB/sec | Extra autoscaling headroom |
|---|---:|---:|---:|
| Default | 2.44 MBps | 12.21 MBps | +9.77 MBps |
| Medium | 9.77 MBps | 48.83 MBps | +39.06 MBps |
| Large | 39.06 MBps | 195.31 MBps | +156.25 MBps |

These are CPU-capacity estimates for validation, DQ, transforms, and logging. They are not measured end-to-end Dataflow throughput. BigQuery, PostgreSQL, network, or post-load DQ can reduce the effective rate.

## Combined Interpretation

| Condition | What happens | Recommended action |
|---|---|---|
| Relay acceptance is below Dataflow min capacity | Dataflow workers wait idle or run lightly loaded. | Keep default worker sizing; tune SQS receive settings for throughput. |
| Relay acceptance is above Dataflow min capacity and below Dataflow max capacity | Pub/Sub backlog may grow temporarily, then autoscaling adds workers and drains the spike. | Use Dataflow mode; monitor Pub/Sub backlog, Dataflow worker count, and BigQuery errors. |
| Relay acceptance is above Dataflow max capacity | Pub/Sub backlog grows until the spike ends or capacity is raised. | Increase `max_workers`, choose larger `worker_machine_type`, reduce DQ/logging bottlenecks, or lower input rate. |
| Per-event validation/DQ time exceeds available compute | SQS or Pub/Sub backlog grows even if polling is configured aggressively. | Reduce DQ runtime, add workers, increase worker size, or move heavier checks to post-load paths. |
| SQS backlog grows while Pub/Sub backlog stays low | Cloud Function relay acceptance is the bottleneck. | Increase polling frequency carefully, lower `wait_time_seconds`, use `batch_size=10`, or adjust the single-active-instance design. |
| Pub/Sub backlog grows while SQS backlog falls | Dataflow or downstream sinks are the bottleneck. | Increase Dataflow autoscaling range or worker size; verify BigQuery and PostgreSQL capacity. |

## Configuration Guidance

| Goal | Configuration direction | Constraint |
|---|---|---|
| Accept more SQS data per invocation | Raise `batch_size` to 10 and lower `wait_time_seconds`. | `batch_size` cannot exceed 10 for SQS receive calls. |
| Preserve Cloud Function overlap handling | Keep `scheduler_cron` at `*/25 * * * *`. | Scheduler duration is not event-processing time. |
| Process larger spikes after relay | Increase `max_workers` in Dataflow mode. | Only helps after events are in relay Pub/Sub. |
| Increase downstream per-worker capacity | Use larger `worker_machine_type`. | Startup resource needs increase. |
| Handle heavier contract/DQ logic | Increase vCPU, reduce rule complexity, or use Dataflow mode. | DQ rule runtime is workload-specific and must be measured. |
| Avoid timeout handoff issues | Keep `function_timeout_seconds`, `phase_a_seconds`, and `phase_c_seconds` aligned. | The active window must leave enough time for shutdown and duplicate prevention. |
| Retry pending work efficiently | Tune `pending_batch_size`. | Very large batches increase memory and sink-write failure blast radius. |

## Load Test Checklist

Before using these numbers as production SLOs, run a load test that records:

- average and p95 event size
- contract validation milliseconds per event
- pre-load DQ milliseconds per event
- transform and event-log milliseconds per event
- SQS messages received/sec and deleted/sec
- Cloud Function duration, CPU, memory, and invocation overlap behavior
- Pub/Sub publish rate and relay subscription backlog
- Dataflow worker count, system lag, throughput, and autoscaling timing
- BigQuery write errors and latency
- PostgreSQL `streaming_event_log` write latency and table growth
- DQ rule count, DQ runtime, and rejected-event percentage

## Key Takeaways

- `batch_size`, `wait_time_seconds`, and the active processing window determine how much data the Cloud Function can accept from SQS in each run.
- Contract validation, pre-load DQ, transforms, and event logging determine whether accepted events can be processed at that rate.
- Scheduler stays fixed at 25 minutes for Cloud Function overlap handling and is not counted as event-processing time.
- Dataflow autoscaling provides downstream spike headroom after messages are relayed into Pub/Sub.
- With the default Dataflow range of 1 to 5 `n1-standard-2` workers, the theoretical downstream compute multiplier is 5x, or +400% above the min-worker baseline.
- Exact max throughput requires load testing; this document provides the sizing model and configuration levers.

## 100-Queue Portfolio Throughput Scenarios

This section models 100 source queues as 100 streaming pipelines. It assumes each queue has normally distributed event frequency and payload size, clipped to practical bounds. Payload size is capped at 1 MB, even though 1 MB events should be treated as an extreme case for this framework.

These are throughput-only planning numbers. They show how many events can be processed per second with low, medium, and heavy configuration modes for Cloud Function and Dataflow runtimes.

Distribution assumptions:

| Workload mode | Queues | Payload distribution | p95 payload | Frequency distribution | p95 frequency / queue | Total avg eps | Avg ingress MB/sec | Avg ingress GB/month |
|---|---:|---|---:|---|---:|---:|---:|---:|
| Low | 100 | Normal mean 10 KB, stddev 5 KB, clipped 1 KB to 1 MB | 18 KB | Normal mean 0.01 eps, stddev 0.005 eps, clipped at 0 | 0.018 eps | 1 eps | 0.010 | 25 GB |
| Medium | 100 | Normal mean 50 KB, stddev 25 KB, clipped 1 KB to 1 MB | 91 KB | Normal mean 0.10 eps, stddev 0.05 eps, clipped at 0 | 0.182 eps | 10 eps | 0.488 | 1,253 GB |
| Heavy | 100 | Normal mean 200 KB, stddev 150 KB, clipped 1 KB to 1 MB | 447 KB | Normal mean 0.50 eps, stddev 0.25 eps, clipped at 0 | 0.911 eps | 50 eps | 9.766 | 25,063 GB |

Cloud Function mode throughput assumptions:

- One Cloud Function polling runtime per pipeline.
- Scheduler is fixed at 25 minutes for each pipeline.
- Per-pipeline accepted eps is based on the 480-second active processing window.
- Processed eps is capped by both source acceptance and validation/DQ compute capacity.

| Runtime | Workload mode | Queues | Function config | SQS config | Per-event profile | Per-queue accepted eps | Per-queue compute eps | Per-queue processed eps | 100-queue processed eps | Aggregate MB/sec | Aggregate GB/month |
|---|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|
| Cloud Function | Low | 100 | 1 vCPU, 512 MB | 25 min, batch 5, wait 10 | Light, 3 ms/event | 0.16 | 333 | 0.16 | 16 | 0.156 | 401 |
| Cloud Function | Medium | 100 | 2 vCPU, 1 GiB | 25 min, batch 10, wait 5 | Standard, 8 ms/event | 0.64 | 250 | 0.64 | 64 | 3.125 | 8,020 |
| Cloud Function | Heavy | 100 | 4 vCPU, 2 GiB | 25 min, batch 10, wait 1 | Heavy, 30 ms/event | 3.20 | 133 | 3.20 | 320 | 62.500 | 160,400 |

Dataflow mode throughput assumptions:

- One relay Cloud Function, relay Pub/Sub topic/subscription, and dedicated Dataflow streaming job per pipeline.
- Relay Cloud Function scheduler is fixed at 25 minutes.
- End-to-end eps is the lower of relay accepted eps and Dataflow downstream processing eps.
- `Dataflow max eps` shows downstream processing capacity after autoscaling reaches `max_workers`; it does not increase relay acceptance by itself.

| Runtime | Workload mode | Queues | Relay SQS config | Dataflow config | Per-event profile | Per-queue relay eps | Per-queue Dataflow min eps | Per-queue Dataflow max eps | Per-queue end-to-end eps | 100-queue end-to-end eps | Aggregate MB/sec | Aggregate GB/month |
|---|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| Dataflow | Low | 100 | 25 min, batch 5, wait 10 | `n1-standard-2`, min 1, max 5 | Light, 3 ms/event | 0.16 | 667 | 3,333 | 0.16 | 16 | 0.156 | 401 |
| Dataflow | Medium | 100 | 25 min, batch 10, wait 5 | `n1-standard-4`, min 2, max 10 | Standard, 8 ms/event | 0.64 | 1,000 | 5,000 | 0.64 | 64 | 3.125 | 8,020 |
| Dataflow | Heavy | 100 | 25 min, batch 10, wait 1 | `n1-standard-8`, min 4, max 20 | Heavy, 30 ms/event | 3.20 | 1,067 | 5,333 | 3.20 | 320 | 62.500 | 160,400 |

Portfolio interpretation:

- With 100 queues and the current fixed 25-minute scheduler model, source relay/acceptance is the limiting factor in all three workload modes.
- Dataflow autoscaling gives very large downstream headroom, but it does not raise the SQS-to-Pub/Sub relay eps unless the relay design or SQS receive configuration also changes.
- Cloud Function mode and Dataflow mode show the same end-to-end eps in this table because both are constrained by the same per-queue SQS acceptance model.
- Dataflow becomes throughput-relevant when aggregate relay input exceeds min-worker downstream capacity, or when source queues are grouped into fewer higher-throughput relay paths.
