// ─── Routes ─────────────────────────────────────────────────
export const ROUTES = {
  LOGIN: "/login",
  SIGNUP: "/signup",
  PIPELINE_SELECT: "/pipeline/select",
  SOURCE_SELECT: "/pipeline/source-select",
  CONNECTOR_SELECT: "/pipeline/connector-select",
  SINK_CONNECTOR_SELECT: "/pipeline/sink-connector-select",
  SOURCE: "/pipeline/source",
  SINK: "/pipeline/sink",
  SINK_SELECT: "/pipeline/sink-select",
  CONTRACT_DEDUPE: "/pipeline/contract-dedupe",
  REVIEW: "/pipeline/review",
  DEPLOY: "/pipeline/deploy",
  DASHBOARD: "/dashboard",
  OVERVIEW: "/overview",
  SYSTEM_ADMIN: "/system/admin",
  AUDIT: "/audit",

  // Streaming overview sub-pages
  STREAMING_SOURCES: "/streaming/sources",
  STREAMING_SINKS: "/streaming/sinks",

  // Batch Pipeline wizard
  BATCH_SOURCE:       "/pipeline/batch/source",
  BATCH_TABLES:       "/pipeline/batch/tables",
  BATCH_SETTINGS:     "/pipeline/batch/settings",
  BATCH_COLUMNS:      "/pipeline/batch/columns",
  BATCH_CONFIRM:      "/pipeline/batch/confirm",
  BATCH_CONNECTION_SELECT: "/pipeline/batch/connection-select",

  // Batch overview sub-pages
  BATCH_DASHBOARD:    "/batch/dashboard",
  BATCH_OVERVIEW:     "/batch/overview",
  BATCH_CONNECTORS:   "/batch/connectors",
  BATCH_CONNECTIONS:  "/batch/connections",
  BATCH_DESTINATIONS_PAGE: "/batch/destinations",
  BATCH_DESTINATION:  "/batch/destination",
  BATCH_CONNECTOR_LIST: "/pipeline/batch/connectors",
  BATCH_DESTINATION_SELECT: "/pipeline/batch/destination-select",
  
  // Batch Jobs Management
  BATCH_JOBS:         "/batch/jobs",
  BATCH_JOB_DETAIL:   "/batch/jobs/:jobId",
  BATCH_JOB_EDIT:     "/batch/jobs/:jobId/edit",

  // Alerts
  ALERTS:             "/alerts",
  ALERTS_ACTIVE:      "/alerts?tab=active",
  ALERTS_CRITICAL:    "/alerts?tab=critical",
  ALERTS_RULES:       "/alerts?tab=rules",
};

// ─── Pipeline Steps ──────────────────────────────────────────
export const PIPELINE_STEPS = [
  { key: "source", label: "Source", icon: "📦", route: ROUTES.SOURCE },
  { key: "sink", label: "Sink", icon: "🎯", route: ROUTES.SINK },
  { key: "contract", label: "Processing", icon: "📋", route: ROUTES.CONTRACT_DEDUPE },
  { key: "review", label: "Review", icon: "✓", route: ROUTES.REVIEW },
  { key: "deploy", label: "Deploy", icon: "🚀", route: ROUTES.DEPLOY },
];

// ─── Batch Pipeline Steps ─────────────────────────────────────
export const BATCH_PIPELINE_STEPS = [
  { key: "connectors",   label: "Connector",   icon: "🔗", route: ROUTES.BATCH_CONNECTOR_LIST },
  { key: "source",       label: "Connection",  icon: "🔌", route: ROUTES.BATCH_SOURCE },
  { key: "destination",  label: "Destination", icon: "🎯", route: ROUTES.BATCH_DESTINATION_SELECT },
  { key: "tables",       label: "Tables",      icon: "🗂️", route: ROUTES.BATCH_TABLES },
  { key: "columns",      label: "Columns",     icon: "📋", route: ROUTES.BATCH_COLUMNS },
  { key: "confirm",      label: "Confirm",     icon: "🚀", route: ROUTES.BATCH_CONFIRM },
];

// ─── Source Types ─────────────────────────────────────────────
export const SOURCE_TYPES = {
  SQS: { id: "sqs", name: "Amazon SQS", icon: "aws", status: "active" },
  KAFKA: { id: "kafka", name: "Apache Kafka", icon: "kafka", status: "coming_soon" },
  PUBSUB: { id: "pubsub_src", name: "Google Pub/Sub", icon: "gcp", status: "coming_soon" },
  KINESIS: { id: "kinesis", name: "AWS Kinesis", icon: "aws", status: "coming_soon" },
  RABBITMQ: { id: "rabbitmq", name: "RabbitMQ", icon: "rabbit", status: "coming_soon" },
};

// ─── Sink Types ───────────────────────────────────────────────
export const SINK_TYPES = {
  PUBSUB: { id: "pubsub", name: "Google Pub/Sub", icon: "gcp", status: "active" },
  BQ: { id: "bq", name: "BigQuery", icon: "gcp", status: "active" },
  GCS: { id: "gcs", name: "Cloud Storage", icon: "gcp", status: "coming_soon" },
};

// ─── AWS Regions ──────────────────────────────────────────────
export const AWS_REGIONS = [
  "eu-west-2",    // UK - London
  "ap-south-1",   // India - Mumbai
  "eu-central-1", // Germany - Frankfurt
  "eu-north-1",   // Europe (Stockholm)
];

// ─── GCP Locations ────────────────────────────────────────────
export const GCP_LOCATIONS = [
  "us-central1", "us-east1", "us-east4", "us-west1", "us-west2",
  "europe-west1", "europe-west2", "europe-west3", "europe-west4",
  "asia-east1", "asia-east2", "asia-northeast1", "asia-southeast1","asia-south1",
  "US", "EU",
];

// ─── API Endpoints ────────────────────────────────────────────
export const API_ENDPOINTS = {
  AUTH: {
    GOOGLE_LOGIN: "/auth/oauth/google",
    GOOGLE_REDIRECT: "/auth/google/redirect",
    SA_VALIDATE: "/auth/service-account/validate",
    VALIDATE_SESSION: "/auth/validate",
    SIGNUP: "/auth/signup",
    LOGIN: "/auth/login",
    LOGOUT: "/auth/logout",
  },
  RBAC: {
    CAPABILITIES: "/rbac/capabilities",
    MY_CAPABILITIES: "/rbac/me/capabilities",
    ROLES: "/rbac/roles",
    PERMISSIONS: "/rbac/permissions",
  },
  PLATFORM: {
    CONFIG: "/platform-config",
    CONFIG_BULK: "/platform-config/bulk",
    CONFIG_ITEM: (key) => `/platform-config/${encodeURIComponent(key)}`,
  },
  CONTROL_PLANE: {
    MANIFESTS: "/control-plane/manifests",
    CURRENT_MANIFEST: "/control-plane/manifests/current",
    RUNTIME_CONFIG: "/control-plane/runtime-config",
    RUNTIME_CONFIG_BULK: "/control-plane/runtime-config/bulk",
  },
  AUDIT: {
    LIST: "/audit-logs",
  },
  SOURCE: {
    // TEST_SQS: "/validate/source/sqs",
    TEST_SQS: "/streaming/connectors/validate",
  },
  SINK: {
    TEST_SINK: "/validate/sinks",
  },
  PIPELINE: {
    DEPLOY: "/deployments",
    GET_BY_ID: (id) => `/pipelines/${id}`,
    STATUS: "/pipeline/status/:id",
    LIST: "/pipelines",
    HEALTH: (id) => `/pipelines/${id}/health`,
    METRICS: (id) => `/pipelines/${id}/metrics`,
    COST: (id) => `/pipelines/${id}/cost`,
    RUNTIME: (id) => `/pipelines/${id}/runtime`,
    DESTROY: (id) => `/pipelines/${id}/destroy`,
  },
  DASHBOARD: {
    SUMMARY: "/dashboard/summary",
    ACTIVITY: "/dashboard/activity",
  },
  DEPLOYMENTS: {
    INSERT: "/deployments/insert",
    GET_BY_ID: (id) => `/deployments/${id}`,
    STATUS: (id) => `/deployments/${id}/status`,
    DEPLOY: "/deployments",
    LIST: "/deployments",
    STATS: "/deployments/stats",
    ROLLBACK: (id) => `/deployments/${id}/rollback`,
    REDEPLOY: (id) => `/deployments/${id}/redeploy`,
  },
  STORAGE: {
    BUCKETS: "/storage/buckets",
  },
  STREAMING: {
    DASHBOARD: "/streaming/dashboard",
    CONTRACTS_CATALOG: "/streaming/contracts/catalog",
    CONTRACT_BY_SERVICE: (serviceName) => `/streaming/contracts/catalog/${serviceName}`,
    PIPELINE_CONTRACT: (id) => `/streaming/pipelines/${id}/contract`,
    CONNECTOR: (id) => `/connectors/${id}`,
    VALIDATE_CONNECTOR: (id) => `/streaming/connectors/${id}/validate`,
    CREATE_SOURCE: "/streaming/sources",
    SOURCES: "/streaming/sources",
    DESTINATIONS: "/streaming/destinations",
    CREATE_SINK: "/streaming/pipeline-sinks",
    UPSERT_DRAFT_PIPELINE: "/streaming/pipelines/draft",
  },
  ENVIRONMENTS: {
    LIST: "/environments",
    CREATE: "/environments",
    ENSURE_CURRENT: "/environments/ensure-current",
  },
  BATCH: {
    VALIDATE_SOURCE_DB:  "/validate/source/db",
    VALIDATE_SOURCE_SQS: "/validate/source/sqs",
    ENSURE_MANAGED_JUMP_HOST: "/batch/jump-hosts/ensure-managed",
    GET_JUMP_HOST:       (id) => `/batch/jump-hosts/${id}`,
    CONNECTOR_TYPES:      "/batch/connector-types",
    CONNECTORS:           "/batch/connectors",
    RDBMS_CONNECTORS:     "/batch/sources/rdbms/connectors",
    GOOGLE_SHEETS_CONNECTORS: "/batch/sources/google-sheets/connectors",
    GOOGLE_DRIVE_CONNECTORS: "/batch/sources/google-drive/connectors",
    LIST_CONNECTIONS:    "/batch/connections",
    DASHBOARD:           "/batch/dashboard",
    CONNECTOR:            (id) => `/batch/connectors/${id}`,
    VALIDATE_RDBMS_CONNECTOR: (id) => `/batch/sources/rdbms/connectors/${id}/validate`,
    LIST_TABLES:          (id) => `/batch/sources/rdbms/connectors/${id}/tables`,
    CHECK_TABLE_CONFLICTS: (id) => `/batch/sources/rdbms/connectors/${id}/tables/conflicts`,
    DISCOVER_COLUMNS:     (id, tbl) => `/batch/sources/rdbms/connectors/${id}/tables/${tbl}/columns`,
    SHEETS:               (id) => `/batch/sources/google-sheets/connectors/${id}/sheets`,
    SHEET_COLUMNS:        (id, sheet) => `/batch/sources/google-sheets/connectors/${id}/sheets/${sheet}/columns`,
    PIPELINE_CONNECTION:  (id) => `/batch/pipelines/${id}/connection`,
    PARSE_DDL:           "/batch/columns/parse-ddl",
    VALIDATE_TABLE_CONFIG: "/validate/batch/table-config",
    ENSURE_BQ_TABLES:    "/batch/bq/tables/ensure",
    DQ_CATALOG:          "/dq/rules",
    SAVE_PIPELINE:       "/batch/pipelines",
    // ── New Batch Jobs API ─────────────────────────────────────
    JOBS:                "/batch/jobs",
    GET_JOB:             (id) => `/batch/jobs/${id}`,
    UPDATE_JOB:          (id) => `/batch/jobs/${id}`,
    JOB_TABLES:          (id) => `/batch/jobs/${id}/tables`,
    FINALIZE_JOB:        (id) => `/batch/jobs/${id}/finalize`,
    SYNC_JOB_TABLES:     (id) => `/batch/jobs/${id}/tables`,
    GENERATE_DAGS:       "/batch/dags/generate",
    TRIGGER_TABLE:       (id) => `/batch/table-configs/${id}/trigger`,
    TRIGGER_CONNECTION:  (id) => `/batch/pipelines/${id}/trigger`,
    REFRESH_TABLE_SCHEMA: (id) => `/batch/table-configs/${id}/refresh-schema`,
    DESTINATIONS:        "/batch/destinations",
    DESTINATION:         (id) => `/batch/destinations/${id}`,
    SAVE_TABLE_COLUMNS_BULK: "/batch/table-configs/columns",
  },
};

// ─── Audit Log Entities ──────────────────────────────────────
export const AUDIT_ENTITY_TYPES = [
  "pipelines",
  "connectors",
  "streaming_pipeline_sinks",
  "batch_connections",
  "batch_destinations",
  "batch_jobs",
  "batch_table_configs",
  "dq_mappings",
  "platform_config",
  "environments",
  "control_plane_manifests",
];

export const AUDIT_ENTITY_OPTIONS = AUDIT_ENTITY_TYPES.map((value) => ({
  label: value,
  value,
}));

// ─── Storage Keys ─────────────────────────────────────────────
export const STORAGE_KEYS = {
  AUTH_TOKEN: "auth_token",
  AUTH_TOKEN_TYPE: "auth_token_type",
  AUTH_EXPIRES_IN: "auth_expires_in",
  AUTH_EXPIRES_AT: "auth_expires_at",
  AUTH_USER: "auth_user",
  PIPELINE_DRAFT: "pipeline_draft",
  CURRENT_ENVIRONMENT_BOOTSTRAPPED: "current_environment_bootstrapped",
  RBAC_CAPABILITIES: "rbac_capabilities",
  BATCH_CONNECTION_ID: "batch_connection_id",
  BATCH_RDS_CONNECTION_DRAFT: "batch_rds_connection_draft",
  SELECTED_ENVIRONMENT_ID: "selected_environment_id",
};

// ─── Misc ─────────────────────────────────────────────────────
export const APP_NAME = "DataBridge";
export const APP_VERSION = "1.0.0";
