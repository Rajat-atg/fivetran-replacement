const ACRONYMS = new Map([
  ["aws", "AWS"],
  ["gcp", "GCP"],
  ["sqs", "SQS"],
  ["db", "DB"],
  ["bq", "BigQuery"],
  ["bigquery", "BigQuery"],
  ["pubsub", "PubSub"],
  ["pub/sub", "PubSub"],
  ["mysql", "MySQL"],
  ["postgres", "PostgreSQL"],
  ["postgresql", "PostgreSQL"],
  ["mssql", "MSSQL"],
  ["sqlserver", "SQLServer"],
  ["s3", "S3"],
]);

const shortResourceName = (value, maxWords = 3) => {
  const text = String(value || "").trim();
  if (!text) return "";

  const withoutProtocol = text
    .replace(/^jdbc:[^:]+:\/\//i, "")
    .replace(/^https?:\/\//i, "")
    .replace(/^projects\/[^/]+\/topics\//i, "");

  const parts = withoutProtocol.split(/[/?#]/).filter(Boolean);
  const lastPart = parts[parts.length - 1] || withoutProtocol;
  const cleaned = lastPart.replace(/\.[^.]+$/, "");
  const words = cleaned.split(/[^a-z0-9]+/i).filter(Boolean);
  return words.slice(0, maxWords).join(" ");
};

const camelSegment = (value, fallback = "") => {
  const text = String(value || fallback || "").trim();
  if (!text) return "";

  return text
    .split(/[^a-z0-9/]+/i)
    .filter(Boolean)
    .map((word) => {
      const normalized = word.toLowerCase();
      if (ACRONYMS.has(normalized)) return ACRONYMS.get(normalized);
      return normalized.charAt(0).toUpperCase() + normalized.slice(1);
    })
    .join(" ");
};

const cloudForDestinationType = (destinationType) => {
  const normalized = String(destinationType || "").trim().toLowerCase();
  if (normalized === "s3") return "AWS";
  if (normalized === "snowflake") return "Snowflake";
  return "GCP";
};

export const environmentName = (environment, fallback = "env") => (
  environment?.name
  || environment?.env_name
  || environment?.environment_name
  || fallback
);

export const queueNameFromUrl = (queueUrl) => {
  const parts = String(queueUrl || "").trim().split("/");
  return parts[parts.length - 1] || "";
};

export const logicalName = (...segments) => {
  const cleaned = segments
    .map((segment) => camelSegment(segment))
    .filter(Boolean);
  return cleaned.join(" ") || "Pipeline Resource";
};

export const streamingSourceName = ({ environment, queueUrl, queueName }) => (
  logicalName(environmentName(environment), "AWS", "SQS", shortResourceName(queueName || queueNameFromUrl(queueUrl)))
);

export const streamingPubSubSinkName = ({ environment, topic }) => (
  logicalName(environmentName(environment), "GCP", "PubSub", shortResourceName(topic))
);

export const streamingBigQuerySinkName = ({ environment, dataset, table }) => (
  logicalName(environmentName(environment), "GCP", "BigQuery", shortResourceName(table || dataset))
);

export const batchConnectionName = ({ environment, dbType, database }) => (
  logicalName(environmentName(environment), "AWS", dbType || "DB", shortResourceName(database))
);

export const batchDestinationName = ({ environment, destinationType, project, dataset }) => (
  logicalName(
    environmentName(environment),
    cloudForDestinationType(destinationType),
    destinationType || "Destination",
    shortResourceName(dataset || project),
  )
);
