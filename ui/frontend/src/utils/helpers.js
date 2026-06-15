// ─── SQS URL helpers ─────────────────────────────────────────
export const deriveSqsUrl = (region, accountId, queueName) => {
  if (!region || !accountId || !queueName) return "";
  return `https://sqs.${region}.amazonaws.com/${accountId}/${queueName}`;
};

export const parseSqsUrl = (url) => {
  try {
    const u = new URL(url);
    const parts = u.pathname.split("/").filter(Boolean);
    const region = u.hostname.split(".")[1];
    return { region, accountId: parts[0], queueName: parts[1] };
  } catch {
    return null;
  }
};

// ─── GCP resource helpers ─────────────────────────────────────
export const buildTopicPath = (projectId, topicId) => {
  if (!projectId || !topicId) return "";
  if (topicId.startsWith("projects/")) return topicId;
  return `projects/${projectId}/topics/${topicId}`;
};

export const buildBqRef = (projectId, datasetId, tableId) => {
  const parts = [projectId, datasetId, tableId].filter(Boolean);
  return parts.join(".");
};

// ─── String helpers ───────────────────────────────────────────
export const truncate = (str, max = 48) =>
  str && str.length > max ? str.slice(0, max) + "…" : str;

export const capitalize = (str) =>
  str ? str[0].toUpperCase() + str.slice(1) : "";

// ─── ID Resolution ─────────────────────────────────────────────
export const resolvePipelineId = (pipeline) =>
  pipeline?.pipeline_id || pipeline?.deployment_id || pipeline?.id || null;

export const resolveConnectionId = (connector) =>
  connector?.connection_id || connector?.id || null;

// ─── Error Handling ────────────────────────────────────────────
export const extractApiError = (error, fallback = "An error occurred.") =>
  error?.response?.data?.detail || error?.message || fallback;

// ─── Formatting ────────────────────────────────────────────────
export const formatNumber = (value) =>
  Number(value || 0).toLocaleString();

export const formatCurrency = (value) =>
  `$${Number(value || 0).toLocaleString(undefined, {
    maximumFractionDigits: 2,
    minimumFractionDigits: Number(value || 0) > 0 ? 2 : 0,
  })}`;

export const formatDateTime = (value) => {
  if (!value) return "No timestamp";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "No timestamp";
  return date.toLocaleString(undefined, {
    month: "short",
    day: "numeric",
    hour: "numeric",
    minute: "2-digit",
  });
};

export const formatBytes = (bytes) => {
  if (bytes >= 1e12) return `${(bytes / 1e12).toFixed(1)} TB`;
  if (bytes >= 1e9) return `${(bytes / 1e9).toFixed(1)} GB`;
  if (bytes >= 1e6) return `${(bytes / 1e6).toFixed(1)} MB`;
  return `${(bytes / 1e3).toFixed(1)} KB`;
};

export const formatLoadType = (type) =>
  String(type || "").charAt(0).toUpperCase() + String(type || "").slice(1);

// ─── Payload Builders ──────────────────────────────────────────
export const buildDestinationPayload = (connector) => ({
  destination_id: connector.destination_id,
  name: connector.destination_name,
  target_project: connector.target_project,
  target_region: connector.target_region,
  use_source_schema_names: connector.use_source_schema_names,
  target_dataset: connector.target_dataset,
  target_staging_dataset: connector.target_staging_dataset,
});

// ─── Connector Helpers ─────────────────────────────────────────
export const formatStreamingConnectorType = (connector) => {
  const sinkType = connector.sink_type || "";
  if (connector.type === "aws_sqs_source") return "AWS SQS Source";
  if (sinkType === "pubsub" || connector.type === "gcp_pubsub_sink")
    return "Pub/Sub Sink";
  if (
    sinkType === "bigquery_storage_write" ||
    sinkType === "bigquery" ||
    connector.type?.includes("bq")
  )
    return "BigQuery Sink";
  return String(connector.type || "Streaming Connector").replace(/_/g, " ");
};

export const hasConnectorMetadata = (connector) =>
  Number(connector?.tables || 0) > 0 &&
  Number(connector?.activeJobs || 0) > 0;

// ─── Activity Helpers ──────────────────────────────────────────
export const formatActivityLabel = (type) =>
  String(type || "activity")
    .replace(/_/g, " ")
    .replace(/\b\w/g, (char) => char.toUpperCase());

export const getActivityPipelineType = (item) => {
  const explicitType = String(item.pipelineType || "").toLowerCase();
  if (explicitType === "batch") return "batch";
  if (explicitType === "streaming" || explicitType === "stream")
    return "stream";

  const activityType = String(item.type || "").toLowerCase();
  if (activityType.includes("batch")) return "batch";
  if (activityType.includes("stream") || activityType === "deployment")
    return "stream";

  return null;
};
