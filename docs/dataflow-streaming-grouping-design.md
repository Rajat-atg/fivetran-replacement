# Dataflow Streaming Grouping Design

**Date:** 2026-04-07  
**Scope:** Advanced design for shared or grouped Dataflow jobs where multiple SQS queues can be handled by fewer Dataflow streaming jobs.

---

## 1. Purpose

This document is separate from the v1 Dataflow mode design.

Its purpose is to describe the **more complex grouped-job architecture** where:

- Dataflow remains the runtime
- one job may handle multiple pipelines
- the backend dynamically decides whether to attach a pipeline to an existing group, create a new group, or place it in dedicated mode

This design is intentionally separated because it is materially more complex than the v1 dedicated-job approach.

Related document:

- [docs/dataflow-streaming-integration.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/dataflow-streaming-integration.md)

---

## 2. Grouping Goals

The grouped design exists to reduce steady-state Dataflow cost without giving up operational safety.

Primary goals:

- reduce always-on worker baseline
- share worker pools across lower-volume queues
- preserve the ability to isolate high-volume queues
- keep one shared control plane

Primary risks:

- noisier failure domain
- more orchestration complexity
- harder placement and rebalancing logic
- harder rollback compared to dedicated jobs

---

## 3. Topology

Grouped topology introduces three execution shapes:

1. **Standard group**
   - one Dataflow job processes multiple pipelines

2. **Dedicated group**
   - one Dataflow job processes one pipeline

3. **Consolidated low-volume pool**
   - optional variant of standard group for very small pipelines

For a given pipeline in Dataflow mode, the backend decides whether to:

- attach to an existing standard group
- create a new standard group
- create or use a dedicated group

---

## 4. Metadata Model

Suggested additional metadata beyond the v1 design:

- `dataflow_job_group`
  - `group_id`
  - `env_id`
  - `group_mode` (`standard`, `dedicated`)
  - `region`
  - `status`
  - `template_path`
  - `service_account`
  - `max_pipelines_per_group`
  - `target_eps_per_group`
  - `max_estimated_cpu_per_group`
  - `last_rebalanced_at`

- `dataflow_job_group_member`
  - `group_id`
  - `pipeline_id`
  - `assigned_at`
  - `assigned_by`
  - `membership_status`

- runtime metrics model
  - per-group throughput
  - per-group backlog
  - per-pipeline throughput inside each group
  - per-group error rate

`eps` means **events per second**.

---

## 5. Group Assignment Logic

### 5.1 Placement policy

When a pipeline is created in `runtime_mode=dataflow`, the backend should choose one of:

1. attach to existing standard group
2. create new standard group
3. create or assign dedicated group

Compatibility checks should include:

- same environment
- same region
- compatible AWS auth method
- compatible network posture
- active job state
- queue count under limit
- projected throughput under limit

Brief definitions:

- **Compatible AWS auth method** means the grouped pipelines use the same AWS access pattern, such as OIDC role assumption or static access keys.
- **Compatible network posture** means the grouped pipelines share the same practical connectivity and security boundary, such as region access pattern, trust relationship, egress path, allowlist expectation, and isolation need.

### 5.2 Placement pseudocode

```python
def assign_dataflow_group(pipeline, request, repo):
    if request.runtime_mode != "dataflow":
        return None

    if request.dataflow_group_mode == "dedicated":
        return repo.ensure_dedicated_group(
            env_id=pipeline.env_id,
            pipeline_id=pipeline.pipeline_id,
            region=request.region,
        )

    candidates = repo.list_active_standard_groups(
        env_id=pipeline.env_id,
        region=request.region,
    )

    compatible = [
        group for group in candidates
        if is_group_compatible(group, pipeline, request)
    ]

    ranked = sorted(
        compatible,
        key=lambda group: score_group_fit(group, pipeline, request),
    )

    for group in ranked:
        projected = project_group_load(group, pipeline)
        if projected.queue_count <= group.max_pipelines_per_group \
           and projected.estimated_eps <= group.target_eps_per_group \
           and projected.estimated_cpu <= group.max_estimated_cpu_per_group:
            repo.attach_pipeline_to_group(pipeline.pipeline_id, group.group_id)
            return group

    return repo.create_standard_group_and_attach(
        env_id=pipeline.env_id,
        pipeline_id=pipeline.pipeline_id,
        region=request.region,
    )
```

### 5.3 Scoring helpers

```python
def is_group_compatible(group, pipeline, request):
    return (
        group.status == "active"
        and group.group_mode == "standard"
        and group.region == request.region
        and group.auth_method == request.auth_method
    )


def score_group_fit(group, pipeline, request):
    metrics = group.current_metrics
    return (
        metrics.worker_utilization * 5
        + metrics.backlog_seconds * 3
        + metrics.queue_count * 2
        + metrics.failure_rate * 10
    )


def project_group_load(group, pipeline):
    return ProjectedLoad(
        queue_count=group.current_metrics.queue_count + 1,
        estimated_eps=group.current_metrics.estimated_eps + pipeline.expected_eps,
        estimated_cpu=group.current_metrics.estimated_cpu + pipeline.estimated_cpu,
    )
```

This is intentionally heuristic. The v1 requirement for a grouped design is not a perfect optimizer. It is a stable and explainable placement policy.

---

## 6. What "Attach To Group" Means

Attaching a pipeline to a group is not just a metadata write. The backend should:

1. persist the pipeline-to-group mapping
2. update group membership metadata
3. update the Dataflow job membership input
4. roll, refresh, or relaunch the Dataflow job if required
5. update runtime tables
6. record deployment and audit history

Two implementation patterns:

### 6.1 Manifest-driven group job

- one Dataflow job reads group membership from a manifest or control table
- attaching a pipeline updates the manifest and signals workers to refresh

Pros:

- less restart churn
- smoother membership changes

Cons:

- more runtime complexity
- more sophisticated control channel

### 6.2 Static launch arguments

- one Dataflow job starts with a fixed list of member pipelines
- any membership change requires drain and relaunch

Pros:

- simpler runtime logic

Cons:

- more disruptive operationally
- more frequent drain/restart cycles

Recommended grouped-design preference:

- manifest-driven if feasible

---

## 7. Rebalancing Logic

Grouping should be dynamic in code, but conservative in operation.

The system should not reshuffle pipelines continuously.

Recommended inputs:

- rolling EPS
- p95 latency
- backlog growth
- worker utilization
- failure rate
- BigQuery write pressure
- queue count per group

### 7.1 Overload and inefficiency actions

1. scale within the same group
2. promote one noisy pipeline to dedicated
3. split one overloaded group into two groups
4. consolidate underutilized groups

### 7.2 Rebalance pseudocode

```python
def evaluate_group_rebalance(group):
    m = group.current_metrics

    if m.worker_utilization > 0.80 and m.backlog_seconds > 120:
        dominant = find_dominant_pipeline(group)
        if dominant and dominant.share_of_group_eps > 0.50:
            return RebalanceAction(
                action="promote_to_dedicated",
                pipeline_id=dominant.pipeline_id,
            )
        return RebalanceAction(action="split_group")

    if m.worker_utilization < 0.20 and m.queue_count <= 3:
        return RebalanceAction(action="consider_consolidation")

    return RebalanceAction(action="no_change")
```

### 7.3 Safe rearrangement workflow

1. choose rebalance action
2. create target group if needed
3. drain or update source job safely
4. attach pipeline to target group
5. relaunch or refresh affected jobs
6. validate lag, inserts, and error rate
7. finalize the move only after validation

This must be an orchestration workflow, not ad hoc SQL updates.

---

## 8. Dedicated Mode Request

The creator can be allowed to request dedicated Dataflow execution instead of grouped execution.

Recommended behavior:

- default selection: grouped
- advanced option: dedicated
- backend may reject or require approval based on cost or policy

Reasons to allow dedicated:

- known high-volume queue
- strict isolation requirement
- regulated workload
- latency-sensitive workload

Recommended request model:

- UI sends intent such as `dataflow_group_mode = dedicated`
- backend evaluates:
  - whether dedicated is allowed
  - whether quotas allow it
  - whether the request should require approval

---

## 9. Effort Estimate

Estimated effort: **high**

Work areas:

- metadata design for group and membership
- placement engine
- attach/create/split/promote/consolidate flows
- job refresh or relaunch handling
- metrics model for per-group and per-pipeline decisions
- operational UI or admin API surface
- rollback and recovery logic for group moves

Relative comparison:

- compared to the v1 dedicated-job design, this is materially more complex in backend orchestration and operations
- runtime processing logic is only moderately more complex; orchestration is the main difficulty

---

## 10. Recommendation

For immediate implementation:

- use the v1 dedicated-job design in [docs/dataflow-streaming-integration.md](/Users/chinskuriakose/Documents/GitHub/ext_fr_event_streaming/docs/dataflow-streaming-integration.md)

For later optimization:

- revisit this grouped design after real traffic, cost, and reliability metrics are available

This sequencing gives the team:

- faster delivery
- simpler rollout
- better observability of true load
- better evidence for whether grouping is worth the complexity
