// ─── AWS Validators ───────────────────────────────────────────
export const isValidAwsAccessKey = (key) =>
  /^[A-Z0-9]{16,32}$/.test(key);

export const isValidAwsRegion = (region) =>
  /^[a-z]{2}-[a-z]+-\d$/.test(region);

export const isValidSqsUrl = (url) => {
  try {
    const u = new URL(url);
    return u.hostname.includes("sqs.") && u.hostname.includes(".amazonaws.com");
  } catch {
    return false;
  }
};

export const isValidAwsAccountId = (id) => /^\d{12}$/.test(id);

// ─── GCP Validators ───────────────────────────────────────────
export const isValidGcpProjectId = (id) =>
  /^[a-z][a-z0-9-]{4,28}[a-z0-9]$/.test(id);

export const isValidBqDatasetId = (id) =>
  /^[a-zA-Z0-9_]{1,1024}$/.test(id);

// ─── Source config validation ─────────────────────────────────
export const validateSourceConfig = (config) => {
  const errors = [];
  if ((config.auth_method || "oidc") !== "oidc") {
    if (!config.aws_access_key_id) errors.push("Access Key ID is required");
    if (!config.aws_secret_access_key) errors.push("Secret Access Key is required");
  }
  if (!config.region)               errors.push("AWS Region is required");

  if (config.use_queue_url) {
    if (!config.queue_url)          errors.push("Queue URL is required");
    else if (!isValidSqsUrl(config.queue_url)) errors.push("Invalid SQS Queue URL format");
  } else {
    if (!config.queue_name)         errors.push("Queue Name is required");
    if (!config.account_id)         errors.push("AWS Account ID is required");
    else if (!isValidAwsAccountId(config.account_id)) errors.push("Account ID must be 12 digits");
  }

  return errors;
};

// ─── Sink config validation ────────────────────────────────────
export const validateSinkConfig = (sinkType, config) => {
  const errors = [];
  if (sinkType === "pubsub") {
    if (!config.gcp_project_id) errors.push("GCP Project ID is required");
    if (!config.topic_id)       errors.push("Topic ID is required");
  } else if (sinkType === "bq") {
    if (!config.bq_project_id)  errors.push("BQ Project ID is required");
    if (!config.dataset_id)     errors.push("Dataset ID is required");
  }
  return errors;
};
