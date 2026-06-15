const compact = (value) => String(value || "").trim();

const getProjectId = (pipeline) => compact(
  pipeline?.gcp_project_id ||
  pipeline?.project_id ||
  pipeline?.bq_project_id ||
  pipeline?.target_project
);

const getRegion = (pipeline) => compact(
  pipeline?.dataflow_region ||
  pipeline?.location ||
  pipeline?.region
);

const getPipelineId = (pipeline) => compact(
  pipeline?.pipeline_id ||
  pipeline?.id
);

const encodeLogsQuery = (query) =>
  encodeURIComponent(query)
    .replace(/\(/g, "%28")
    .replace(/\)/g, "%29");

export const isDataflowRuntime = (pipeline) =>
  compact(pipeline?.runtime_mode || "cloud_function").toLowerCase() === "dataflow";

export const buildRelayLogsUrl = (pipeline) => {
  const projectId = getProjectId(pipeline);
  const pipelineId = getPipelineId(pipeline);
  const functionName = compact(
    pipeline?.shared_function_name ||
    pipeline?.function_name
  );

  if (!projectId || !pipelineId) return "";

  const filters = [
    'resource.type="cloud_run_revision"',
    functionName ? `resource.labels.service_name="${functionName}"` : "",
    "(",
    `jsonPayload.pipeline_id="${pipelineId}"`,
    `OR jsonPayload.message:"${pipelineId}"`,
    `OR textPayload:"${pipelineId}"`,
    ")",
  ].filter(Boolean);

  return `https://console.cloud.google.com/logs/query;query=${encodeLogsQuery(filters.join("\n"))};duration=P7D?project=${encodeURIComponent(projectId)}`;
};

export const buildDataflowLogsUrl = (pipeline) => {
  const projectId = getProjectId(pipeline);
  const region = getRegion(pipeline);
  const jobId = compact(pipeline?.dataflow_job_id);

  if (!projectId || !region || !jobId || !isDataflowRuntime(pipeline)) return "";

  return `https://console.cloud.google.com/dataflow/jobs/${encodeURIComponent(region)}/${encodeURIComponent(jobId)};logs?project=${encodeURIComponent(projectId)}`;
};

export const getPipelineLogLinks = (pipeline) => ({
  relay: buildRelayLogsUrl(pipeline),
  dataflow: buildDataflowLogsUrl(pipeline),
});
