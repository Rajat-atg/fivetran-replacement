import axiosInstance from "./axiosInstance";

// ── Alert Types ──────────────────────────────────────────────────────────────
export const ALERT_TYPES = [
  {
    value: "job_failure",
    label: "Job Failure",
    description: "A run ends with status = failed",
    severity: "critical",
  },
  {
    value: "dq_failure_rate",
    label: "DQ Failure Rate",
    description: "DQ pass rate drops below threshold",
    severity: "warning",
  },
  {
    value: "no_events",
    label: "No Events",
    description: "events_processed = 0 for N consecutive runs",
    severity: "warning",
  },
  {
    value: "lag_threshold",
    label: "Lag Threshold",
    description: "Processing lag exceeds threshold seconds",
    severity: "warning",
  },
  {
    value: "cost_spike",
    label: "Cost Spike",
    description: "Estimated cost for a single run exceeds threshold",
    severity: "info",
  },
  {
    value: "daily_summary",
    label: "Daily Summary",
    description: "Daily summary email sent at 09:00 UTC",
    severity: "info",
  },
  {
    value: "batch_failure",
    label: "Batch Failure",
    description: "A batch run ends with status = failed",
    severity: "critical",
  },
];

export const ALERT_SEVERITY = {
  job_failure: "critical",
  batch_failure: "critical",
  dq_failure_rate: "warning",
  no_events: "warning",
  lag_threshold: "warning",
  cost_spike: "info",
  daily_summary: "info",
};

export const ALERT_TYPE_LABELS = Object.fromEntries(
  ALERT_TYPES.map((t) => [t.value, t.label])
);

// ── API Calls ────────────────────────────────────────────────────────────────

/**
 * GET /api/v1/pipelines/{pipeline_id}/alerts
 * Returns the full alert configuration for a pipeline.
 */
export const getPipelineAlerts = async (pipelineId) => {
  const { data } = await axiosInstance.get(`/pipelines/${pipelineId}/alerts`);
  return data;
};

/**
 * PUT /api/v1/pipelines/{pipeline_id}/alerts
 * Replaces the full alert config for a pipeline.
 */
export const putPipelineAlerts = async (pipelineId, alerts) => {
  const { data } = await axiosInstance.put(`/pipelines/${pipelineId}/alerts`, {
    alerts,
  });
  return data;
};

/**
 * GET /api/v1/pipelines
 * Returns all pipelines — used to build the alert dashboard.
 */
export const getAllPipelines = async (params = {}) => {
  const { data } = await axiosInstance.get("/pipelines", { params });
  return data?.pipelines || [];
};

/**
 * Fetches alerts for all pipelines and returns a flat list of alerts
 * enriched with pipeline name and type.
 */
export const getAllPipelineAlerts = async () => {
  const pipelines = await getAllPipelines();

  const results = await Promise.allSettled(
    pipelines.map(async (pipeline) => {
      const res = await getPipelineAlerts(pipeline.pipeline_id);
      return (res.alerts || []).map((alert) => ({
        ...alert,
        pipeline_id: pipeline.pipeline_id,
        pipeline_name: pipeline.name,
        pipeline_type: pipeline.pipeline_type,
        pipeline_state: pipeline.state,
      }));
    })
  );

  return results
    .filter((r) => r.status === "fulfilled")
    .flatMap((r) => r.value);
};
