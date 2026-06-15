# Streaming Relay Scaling Options

> Date: May 4, 2026  
> Scope: Analysis of Cloud Function relay scaling options for AWS SQS -> Pub/Sub -> Dataflow streaming pipelines.

This document compares two ways to increase SQS acceptance throughput before data reaches Dataflow:

- **Option A: Shared function pool scaling** — split shared Cloud Functions by runtime and scale Cloud Function instances horizontally.
- **Option B: Parallel workers inside one Cloud Function invocation** — run multiple in-process polling workers that read the same SQS queue and publish to the same relay Pub/Sub topic.

Recommended direction:

- Implement **Option B first for Dataflow relay throughput**.
- Add a minimal **Option A baseline with two shared functions** for runtime isolation.
- Treat larger shared function pools as a later fleet-scaling feature after metrics show sustained environment-level pressure.

## Current State

The current streaming framework has two runtime modes:

- Cloud Function mode reads SQS, validates contracts, runs pre-load DQ, writes configured sinks, and records telemetry in PostgreSQL.
- Dataflow mode uses the Cloud Function as a thin SQS-to-Pub/Sub relay. Dataflow drains the relay subscription and handles validation, DQ, BigQuery writes, and event logging.

Current relay constraints:

- The shared streaming Cloud Function is reused by pipeline schedulers.
- `max_instance_count` is hard-coded to `3` in Terraform.
- The Phase B SQS relay loop is single-threaded.
- Dataflow autoscaling helps only after messages reach Pub/Sub; for Dataflow mode, the SQS-to-Pub/Sub relay is the first throughput bottleneck.

Related documents:

- [Streaming Throughput Estimate](streaming-throughput-estimate.md)
- [Dataflow Streaming Mode Design](dataflow-streaming-integration.md)
- [Dataflow Streaming Grouping Design](dataflow-streaming-grouping-design.md)

## Option A: Shared Function Pool Scaling

This option scales by creating separate shared Cloud Function services and allowing each service to autoscale to more instances.

The first useful split is by runtime:

- `streaming-dataflow-relay-fn` for Dataflow relay pipelines.
- `streaming-cloud-function-runtime-fn` for full Cloud Function runtime pipelines.

This prevents Dataflow relay spikes from consuming all capacity for pipelines that still run validation, DQ, sink writes, and event logging inside Cloud Functions.

Recommended baseline:

- 2 shared functions per environment.
- request concurrency set to `1` for CPU/memory isolation between invocations.
- configurable `max_instance_count`, replacing the hard-coded value.
- per-pipeline scheduler routes to the function assigned by runtime mode.

Larger pools are useful only when many pipelines are hot at the same time. A pool of 5 shared functions with `max_instance_count=100` can provide up to 500 isolated in-flight invocations only when request concurrency is `1`. It does not automatically reserve one instance per pipeline. The control plane must assign pipelines to pools and enforce slot limits.

Option A is best for environment-level capacity and failure-domain isolation. It is not the fastest way to increase throughput for one hot SQS queue, because a single scheduled invocation can still run a single-threaded relay loop unless combined with Option B or multiple relay invocations per pipeline.

## Option B: Parallel Workers Inside One Invocation

This option scales one Cloud Function invocation internally by running multiple worker threads. Each worker polls the same SQS queue, publishes received events to the pipeline relay Pub/Sub topic, waits for publish confirmation, and deletes successfully published messages from SQS.

This is a good fit for Dataflow mode because the relay path is mostly I/O-bound:

- SQS `ReceiveMessage`
- Pub/Sub publish and confirmation
- SQS delete

Recommended initial configuration:

- `parallel_workers_per_invocation = 1` by default.
- use `4` or `8` workers for medium/high backlog Dataflow pipelines.
- keep request concurrency at `1` so one invocation owns the instance CPU/memory.
- use `batch_size=10`; SQS receive is capped at 10 messages per call.
- use `wait_time_seconds=1..5`, depending on latency/cost tradeoff.
- use `delete_message_batch` instead of deleting each message individually.

Option B is best for increasing throughput for one hot pipeline without adding more Cloud Function services or changing scheduler topology. It should initially be limited to `runtime_mode=dataflow`. Applying it to Cloud Function mode would multiply validation, DQ, sink, and PostgreSQL pressure inside the function runtime and should be treated as a separate optimization.

## SQS Correctness

Parallel consumers can safely poll the same standard SQS queue, but the system must be designed for at-least-once delivery.

Normal behavior:

- When one worker receives a message, SQS makes that message temporarily invisible to other consumers for the visibility timeout.
- Other workers normally receive different visible messages.
- After the worker finishes processing, it deletes the message using the receipt handle.

Important caveats:

- Standard SQS queues can still deliver duplicates.
- A message can reappear if the visibility timeout expires before publish and delete complete.
- A message can reappear if Pub/Sub publish succeeds but SQS delete fails.
- Pub/Sub publish confirmation must happen before SQS delete.
- Dataflow-side dedupe remains mandatory before final BigQuery/event-log confirmation.

For Dataflow mode, dedupe should use the configured `dedupe_id` when present, falling back to `source_message_id` or another stable event identity. The relay must preserve these identifiers when publishing to Pub/Sub.

## Side-By-Side Comparison

| Area | Option A: Shared function pool | Option B: Parallel workers in one invocation |
|---|---|---|
| Primary bottleneck addressed | Environment-level invocation capacity | Per-pipeline SQS acceptance |
| Throughput gain for one hot queue | Low unless multiple invocations are allowed | High, bounded by worker count and function resources |
| Throughput gain for many pipelines | High | Medium; each active invocation can do more work |
| Implementation complexity | Medium to high due to pool assignment and routing | Medium; mostly relay-loop refactor and metrics |
| Correctness risk | Medium if slot assignment is wrong | Medium; requires thread-safe counters and careful delete handling |
| Cost behavior | More instances and possibly more services | Larger function instances and more API calls per invocation |
| Operational burden | Higher; pool lifecycle and assignments | Lower; fewer deployment topology changes |
| Blast radius | Lower with runtime-separated pools | One hot invocation can consume its instance resources |
| Best fit for Dataflow mode | Good for fleet isolation | Best first throughput lever |
| Best fit for Cloud Function mode | Good for isolation | Not recommended initially |

## Recommended Strategy By Scale

### Small Scale / Default

Use the simplest stable topology:

- 2 shared functions per environment:
  - one for Dataflow relay
  - one for Cloud Function runtime
- request concurrency `1`
- Dataflow relay `parallel_workers_per_invocation = 1`
- Dataflow worker settings remain at current defaults unless Pub/Sub backlog proves downstream pressure

This gives runtime isolation without introducing a large function fleet.

### Medium Scale / High Backlog Per Pipeline

Keep the two-function baseline and increase per-invocation relay parallelism:

- Dataflow relay workers per invocation: `4` or `8`
- SQS `batch_size=10`
- SQS `wait_time_seconds=1..5`
- use `delete_message_batch`
- monitor SQS oldest-message age and Pub/Sub publish latency

This is the recommended first production scaling step for a hot Dataflow pipeline.

### High Scale / Many Hot Pipelines

Scale both per-pipeline and environment-level capacity:

- keep runtime-separated shared functions
- raise configurable function `max_instance_count`
- allow multiple Dataflow relay invocations per pipeline with slot limits
- keep per-invocation worker count bounded by CPU, memory, and Pub/Sub publish latency
- track per-pipeline and per-pool utilization

At this scale, the control plane should prevent one pipeline from consuming all shared capacity.

### Very High Scale / Isolation Required

Use dedicated runtime capacity for hot or regulated pipelines:

- assign hot pipelines to dedicated relay functions or Cloud Run services
- consider a managed relay service if Cloud Function timeout and scheduler semantics become limiting
- scale Dataflow workers only after Pub/Sub backlog and Dataflow system lag show downstream pressure

This mode is appropriate when strict latency, predictable capacity, or blast-radius isolation matters more than shared-runtime efficiency.

## Decision Matrix

Prefer **parallel workers inside one invocation** when:

- one pipeline has a large SQS backlog
- relay work is mostly I/O-bound
- the function has enough CPU and memory
- quick throughput gain is needed with minimal deployment topology change
- the pipeline uses Dataflow mode

Prefer **shared function pool scaling** when:

- many pipelines are active at the same time
- Dataflow relay traffic must not interfere with Cloud Function runtime traffic
- environment-level capacity is the bottleneck
- pool-level assignment, isolation, and capacity controls are needed

Prefer **dedicated function or service** when:

- one pipeline can starve shared capacity
- strict latency or isolation is required
- per-pipeline traffic is predictably high
- the workload requires independent scaling and rollback

## Performance Model

For Dataflow relay mode, approximate active-invocation relay throughput as:

```text
relay_eps =
  min(
    parallel_workers_per_invocation * sqs_batch_size / receive_cycle_seconds,
    pubsub_publish_capacity_eps,
    sqs_delete_capacity_eps,
    function_cpu_memory_network_capacity_eps,
    downstream_dataflow_capacity_eps
  )
```

With sustained backlog and `batch_size=10`:

| Worker count | Approximate active relay EPS at 1 sec receive cycle | Approximate active relay EPS at 5 sec receive cycle |
|---:|---:|---:|
| 1 | 10 | 2 |
| 2 | 20 | 4 |
| 4 | 40 | 8 |
| 8 | 80 | 16 |
| 16 | 160 | 32 |

These are planning estimates, not benchmark results. Real throughput depends on Pub/Sub publish latency, SQS delete latency, payload size, function CPU/memory, network behavior, and downstream Dataflow capacity.

## Test And Benchmark Plan

Benchmark worker counts:

- `1`
- `2`
- `4`
- `8`
- `16`

Benchmark instance counts separately:

- `1`
- `5`
- `20`
- `100`

Capture these metrics:

- SQS receive EPS
- Pub/Sub publish EPS
- SQS delete latency
- duplicate/redelivery count
- Cloud Function CPU and memory
- Pub/Sub subscription backlog
- Dataflow system lag
- BigQuery write errors
- PostgreSQL event-log latency

Failure tests:

- Pub/Sub publish fails before SQS delete
- SQS delete fails after Pub/Sub publish
- visibility timeout expires during processing
- duplicate SQS delivery reaches Dataflow
- one hot pipeline runs alongside several low-volume pipelines

Acceptance criteria:

- no message loss during relay failures
- duplicates are suppressed before final BigQuery confirmation
- relay throughput increases as workers increase until a measured bottleneck appears
- Dataflow worker scaling is changed only when Pub/Sub backlog or Dataflow lag requires it

## Recommendation

Use a hybrid sequence:

1. Split the shared streaming function into two runtime-specific functions for baseline isolation.
2. Make function max instances configurable and set request concurrency to `1`.
3. Add Dataflow-only `parallel_workers_per_invocation`.
4. Benchmark `4` and `8` worker configurations before allowing higher values.
5. Add per-pipeline slot limits only after multiple invocations per pipeline are introduced.
6. Add larger shared function pools only after metrics show sustained pressure across many pipelines.

This keeps the first implementation focused on the actual Dataflow-mode bottleneck: SQS-to-Pub/Sub relay acceptance. It also avoids prematurely operating a pool of many shared Cloud Functions before there is evidence that environment-level function capacity is the limiting factor.

## Assumptions

- This document is analytical only; it does not prescribe immediate schema or runtime changes.
- The source is a standard SQS queue unless a pipeline is explicitly configured otherwise.
- Dataflow mode remains the first target for relay parallelism.
- Initial environment capacity should be 2 shared Cloud Functions, not a pool of 5.
- A pool of 5 shared functions is justified only after sustained metrics show many pipelines competing for shared runtime capacity.
