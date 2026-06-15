import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS as EP } from "../utils/constants";
import { getCurrentEnvironmentId } from "../utils/environmentUtils";

// ─────────────────────────────────────────────────────────────────────────────
// MOCK MODE — set to false to hit the real backend
// ─────────────────────────────────────────────────────────────────────────────
const MOCK_MODE = false;

const delay = (ms = 900) => new Promise((r) => setTimeout(r, ms));

// ── Dummy data ────────────────────────────────────────────────────────────────

const DUMMY_TABLES = [
  { name: "customers",      schema: "public", estimated_rows: 184320 },
  { name: "orders",         schema: "public", estimated_rows: 2104891 },
  { name: "order_items",    schema: "public", estimated_rows: 6803445 },
  { name: "products",       schema: "public", estimated_rows: 12500 },
  { name: "inventory",      schema: "public", estimated_rows: 48900 },
  { name: "employees",      schema: "hr",     estimated_rows: 3200 },
  { name: "departments",    schema: "hr",     estimated_rows: 45 },
  { name: "audit_log",      schema: "logs",   estimated_rows: 9120000 },
  { name: "transactions",   schema: "finance",estimated_rows: 5430000 },
  { name: "payments",       schema: "finance",estimated_rows: 1870000 },
];

const DUMMY_COLUMNS = {
  customers: [
    { name: "customer_id",   data_type: "BIGINT",       nullable: false },
    { name: "email",         data_type: "VARCHAR(255)",  nullable: false },
    { name: "full_name",     data_type: "VARCHAR(255)",  nullable: true  },
    { name: "phone",         data_type: "VARCHAR(20)",   nullable: true  },
    { name: "country_code",  data_type: "CHAR(2)",       nullable: true  },
    { name: "created_at",    data_type: "TIMESTAMP",     nullable: false },
    { name: "updated_at",    data_type: "TIMESTAMP",     nullable: true  },
    { name: "is_active",     data_type: "BOOLEAN",       nullable: false },
  ],
  orders: [
    { name: "order_id",      data_type: "BIGINT",        nullable: false },
    { name: "customer_id",   data_type: "BIGINT",        nullable: false },
    { name: "status",        data_type: "VARCHAR(50)",   nullable: false },
    { name: "total_amount",  data_type: "NUMERIC(12,2)", nullable: false },
    { name: "currency",      data_type: "CHAR(3)",       nullable: false },
    { name: "ordered_at",    data_type: "TIMESTAMP",     nullable: false },
    { name: "shipped_at",    data_type: "TIMESTAMP",     nullable: true  },
    { name: "note",          data_type: "TEXT",          nullable: true  },
  ],
  order_items: [
    { name: "item_id",       data_type: "BIGINT",        nullable: false },
    { name: "order_id",      data_type: "BIGINT",        nullable: false },
    { name: "product_id",    data_type: "BIGINT",        nullable: false },
    { name: "quantity",      data_type: "INTEGER",       nullable: false },
    { name: "unit_price",    data_type: "NUMERIC(10,2)", nullable: false },
    { name: "discount",      data_type: "NUMERIC(5,2)",  nullable: true  },
  ],
  products: [
    { name: "product_id",    data_type: "BIGINT",        nullable: false },
    { name: "sku",           data_type: "VARCHAR(64)",   nullable: false },
    { name: "name",          data_type: "VARCHAR(255)",  nullable: false },
    { name: "category",      data_type: "VARCHAR(100)",  nullable: true  },
    { name: "price",         data_type: "NUMERIC(10,2)", nullable: false },
    { name: "stock",         data_type: "INTEGER",       nullable: false },
    { name: "updated_at",    data_type: "TIMESTAMP",     nullable: true  },
  ],
  inventory: [
    { name: "inventory_id",  data_type: "BIGINT",        nullable: false },
    { name: "product_id",    data_type: "BIGINT",        nullable: false },
    { name: "warehouse",     data_type: "VARCHAR(100)",  nullable: false },
    { name: "quantity",      data_type: "INTEGER",       nullable: false },
    { name: "updated_at",    data_type: "TIMESTAMP",     nullable: false },
  ],
};

// Default columns for tables not in DUMMY_COLUMNS
const defaultCols = (tableName) => [
  { name: `${tableName}_id`, data_type: "BIGINT",      nullable: false },
  { name: "created_at",      data_type: "TIMESTAMP",   nullable: false },
  { name: "updated_at",      data_type: "TIMESTAMP",   nullable: true  },
  { name: "status",          data_type: "VARCHAR(50)", nullable: true  },
];

const DUMMY_DQ_CATALOG = {
  rules: [
    {
      rule_id: "00000000-0000-0000-0000-000000000001",
      rule_code: "Not Null",
      rule_name: "Not Null",
      description: "Fails if the target column contains any NULL values.",
      job_type: "both",
      config_schema: { type: "object", properties: {}, additionalProperties: false },
    },
    {
      rule_id: "00000000-0000-0000-0000-000000000002",
      rule_code: "Range Check",
      rule_name: "Range Check",
      description: "Fails if the target column value falls outside [min, max].",
      job_type: "both",
      config_schema: {
        type: "object",
        required: ["min", "max"],
        properties: { max: { type: "number" }, min: { type: "number" } },
      },
    },
    {
      rule_id: "00000000-0000-0000-0000-000000000003",
      rule_code: "Regex Match",
      rule_name: "Regex Match",
      description: "Fails if the target column value does not match the given regex pattern.",
      job_type: "both",
      config_schema: {
        type: "object",
        required: ["pattern"],
        properties: { pattern: { type: "string" } },
      },
    },
    {
      rule_id: "00000000-0000-0000-0000-000000000004",
      rule_code: "Uniqueness",
      rule_name: "Uniqueness",
      description: "Fails if the target column contains duplicate values within the loaded batch.",
      job_type: "batch",
      config_schema: { type: "object", properties: {}, additionalProperties: false },
    },
    {
      rule_id: "00000000-0000-0000-0000-000000000005",
      rule_code: "Row Count",
      rule_name: "Row Count",
      description: "Fails if the number of rows loaded falls below min_rows.",
      job_type: "batch",
      config_schema: {
        type: "object",
        required: ["min_rows"],
        properties: { min_rows: { type: "integer", minimum: 0 } },
      },
    },
    {
      rule_id: "00000000-0000-0000-0000-000000000006",
      rule_code: "Custom SQL",
      rule_name: "Custom Sql",
      description: "Runs a user-supplied SQL expression that must return zero failing rows.",
      job_type: "both",
      config_schema: {
        type: "object",
        required: ["sql"],
        properties: { sql: { type: "string" } },
      },
    },
  ],
};

// ── Mock implementations ───────────────────────────────────────────────────────

const mock = {
  validateSourceDb: async () => {
    await delay(1200);
    return { success: true, message: "Connection validated successfully via SSH tunnel." };
  },
  validateSourceSqs: async (p) => {
    await delay(1200);
    const region = p?.aws_region || "us-east-1";
    const url    = p?.sqs_queue_url || "";
    const queueName = url.split("/").pop() || "my-queue";
    const accountId = url.split("/").slice(-2, -1)[0] || "123456789012";
    return {
      valid: true,
      queue_arn: `arn:aws:sqs:${region}:${accountId}:${queueName}`,
      message: "SQS queue reachable and IAM permissions confirmed",
    };
  },
  saveConnection: async () => {
    await delay(900);
    return {
      connection_id: `conn_${Date.now()}`,
      message: "Connection saved.",
      masked_password: "__SAVED__",   // backend returns this to signal password is stored
    };
  },
  listTables: async () => {
    await delay(1000);
    return DUMMY_TABLES;
  },
  checkConflicts: async (_, tableNames) => {
    await delay(1100);
    // Simulate 1 conflict on the first table if >2 tables selected
    const conflicts = {};
    tableNames.forEach((t, i) => {
      conflicts[t] = i === 0 && tableNames.length > 2
        ? ["Table already exists in target BQ dataset with a different schema (column 'phone' is NULL in source, NOT NULL in target)."]
        : [];
    });
    return { conflicts };
  },
  discoverColumns: async (_, tableName, schema, jobId) => {
    await delay(700);
    return { columns: DUMMY_COLUMNS[tableName] || defaultCols(tableName) };
  },
  parseDdl: async (ddl) => {
    await delay(800);
    // Parse naive CREATE TABLE DDL
    const colRegex = /^\s{2,}(\w+)\s+([\w()]+(?:,\s*\d+)?)/gm;
    const cols = [];
    let m;
    while ((m = colRegex.exec(ddl)) !== null) {
      if (!["CREATE", "TABLE", "PRIMARY", "UNIQUE", "INDEX", "KEY", "CONSTRAINT"].includes(m[1].toUpperCase())) {
        cols.push({ name: m[1], data_type: m[2].toUpperCase(), nullable: true });
      }
    }
    if (cols.length === 0) {
      cols.push({ name: "id", data_type: "BIGINT", nullable: false });
    }
    return { columns: cols };
  },
  validateTableConfig: async () => {
    await delay(1000);
    return { success: true, message: "All table configurations are valid." };
  },
  ensureBqTables: async () => {
    await delay(1400);
    return { success: true, message: "BigQuery tables created / verified successfully." };
  },
  fetchDqCatalog: async () => {
    await delay(600);
    return DUMMY_DQ_CATALOG;
  },
  saveBatchPipeline: async () => {
    await delay(1800);
    return {
      success: true,
      message: "Pipeline configuration saved and DAGs generated successfully.",
      pipeline_id: `batch_${Date.now()}`,
      dag_urls: [
        "gs://your-bucket/dags/batch_pipeline_customers.py",
        "gs://your-bucket/dags/batch_pipeline_orders.py",
      ],
    };
  },
};

// ── Public API ─────────────────────────────────────────────────────────────────
// When MOCK_MODE=false all functions hit the real backend via axiosInstance.

const B = EP.BATCH;

export const validateSourceDb      = MOCK_MODE ? mock.validateSourceDb
  : (p) => axiosInstance.post(B.VALIDATE_SOURCE_DB, p).then((r) => r.data);

export const ensureManagedJumpHost = MOCK_MODE ? mock.validateSourceDb
  : (p) => axiosInstance.post(B.ENSURE_MANAGED_JUMP_HOST, p).then((r) => r.data);

export const getBatchJumpHost = MOCK_MODE ? mock.validateSourceDb
  : (id) => axiosInstance.get(B.GET_JUMP_HOST(id)).then((r) => r.data);


export const validateSourceSqs     = MOCK_MODE ? mock.validateSourceSqs
  : (p) => axiosInstance.post(B.VALIDATE_SOURCE_SQS, p).then((r) => r.data);

export const saveConnection        = MOCK_MODE ? mock.saveConnection
  : (p) => {
      const connectorType = String(p.batch_connector_type || p.db_type || "").toLowerCase();
      if (connectorType === "google_sheets") {
        return axiosInstance.post(B.GOOGLE_SHEETS_CONNECTORS, p).then((r) => r.data);
      }
      if (connectorType === "google_drive") {
        return axiosInstance.post(B.GOOGLE_DRIVE_CONNECTORS, p).then((r) => r.data);
      }
      return axiosInstance.post(B.RDBMS_CONNECTORS, p).then((r) => r.data);
    };

export const getBatchConnectorTypes = () =>
  axiosInstance.get(B.CONNECTOR_TYPES).then((r) => r.data);

export const getBatchConnectors = (envId = null, connectorType = null) => {
  const env_id = envId || getCurrentEnvironmentId();
  const params = { env_id };
  if (connectorType) params.batch_connector_type = connectorType;
  return axiosInstance.get(B.CONNECTORS, { params }).then((r) => r.data);
};

export const deleteBatchConnector = (batchConnectorId) =>
  axiosInstance.delete(B.CONNECTOR(batchConnectorId)).then((r) => r.data);

export const getBatchConnector = (batchConnectorId) =>
  axiosInstance.get(B.CONNECTOR(batchConnectorId)).then((r) => r.data);

export const validateRdbmsConnector = (batchConnectorId) =>
  axiosInstance.post(B.VALIDATE_RDBMS_CONNECTOR(batchConnectorId)).then((r) => r.data);

export const putBatchPipelineConnection = (pipelineId, payload) =>
  axiosInstance.put(B.PIPELINE_CONNECTION(pipelineId), payload).then((r) => r.data);

export const getBatchPipelineConnection = (pipelineId) =>
  axiosInstance.get(B.PIPELINE_CONNECTION(pipelineId)).then((r) => r.data);

export const deleteBatchPipelineConnection = (pipelineId) =>
  axiosInstance.delete(B.PIPELINE_CONNECTION(pipelineId)).then((r) => r.data);

export const listTables            = MOCK_MODE ? mock.listTables
  : (id) => axiosInstance.get(B.LIST_TABLES(id)).then((r) => r.data);

export const checkConflicts        = MOCK_MODE ? mock.checkConflicts
  : (id, tables) => axiosInstance
      .post(B.CHECK_TABLE_CONFLICTS(id), {
        tables: tables.map((table) => {
          if (typeof table !== "string") return table;
          const separator = table.indexOf(".");
          return separator === -1
            ? { source_schema: "", source_table: table }
            : {
                source_schema: table.slice(0, separator),
                source_table: table.slice(separator + 1),
              };
        }),
      })
      .then((r) => r.data);

export const discoverColumns       = MOCK_MODE ? mock.discoverColumns
  : (id, tbl, schema, jobId) => {
      const params = { schema };
      if (jobId) params.job_id = jobId;
      return axiosInstance.get(B.DISCOVER_COLUMNS(id, tbl), { params }).then((r) => r.data);
    };

export const parseDdl              = MOCK_MODE ? mock.parseDdl
  : (ddl, dbType = "postgres") => axiosInstance.post(B.PARSE_DDL, { ddl, db_type: dbType }).then((r) => r.data);

export const validateTableConfig   = MOCK_MODE ? mock.validateTableConfig
  : (p) => axiosInstance.post(B.VALIDATE_TABLE_CONFIG, p).then((r) => r.data);

export const ensureBqTables        = MOCK_MODE ? mock.ensureBqTables
  : (p) => axiosInstance.post(B.ENSURE_BQ_TABLES, p).then((r) => r.data);

export const fetchDqCatalog        = MOCK_MODE ? mock.fetchDqCatalog
  : () => axiosInstance.get(B.DQ_CATALOG).then((r) => r.data);

export const saveBatchPipeline     = MOCK_MODE ? mock.saveBatchPipeline
  : (p) => axiosInstance.post(B.SAVE_PIPELINE, p).then((r) => r.data);

// ── New Batch Jobs API ─────────────────────────────────────────────────────────

/**
 * POST /api/v1/batch/jobs
 * Session-based batch job creation with table assignments.
 * Request: { tables: [BatchJobSessionTableItem], service_account?, dataflow_region?, ... }
 * Returns: { jobs: [BatchJobSyncResult], table_assignments: [BatchJobTableAssignmentResult],
 *            created_jobs, reused_jobs, added_tables, moved_tables, updated_tables, 
 *            deactivated_tables, archived_job_ids, dags_regenerated, dags_deployed }
 */
export const createBatchJobSession = MOCK_MODE
  ? async (p) => {
      await delay(1200);
      const jobId = `job_${Date.now()}`;
      return {
        jobs: p.tables.map(t => ({
          job_id: jobId,
          env_id: t.env_id,
          connection_name: t.connection_name,
          load_type: t.load_type,
          schedule: t.schedule,
          derived_dag_id_prefix: `batch_${t.connection_name.toLowerCase().replace(/[^a-z0-9]+/g, '_')}`,
          created: true,
          table_count: 1,
        })),
        table_assignments: p.tables.map(t => ({
          env_id: t.env_id,
          connection_name: t.connection_name,
          connection_id: `conn_${Date.now()}`,
          job_id: jobId,
          table_config_id: `tc_${Date.now()}`,
          source_schema: t.source_schema,
          source_table: t.source_table,
          load_type: t.load_type,
          schedule: t.schedule,
          selected: t.selected,
          action: 'added',
        })),
        created_jobs: 1,
        reused_jobs: 0,
        added_tables: p.tables.length,
        moved_tables: 0,
        updated_tables: 0,
        deactivated_tables: 0,
        archived_job_ids: [],
        dags_regenerated: [],
        dags_deployed: false,
      };
    }
  : (p) => axiosInstance.post(B.JOBS, p).then((r) => r.data);

/**
 * DEPRECATED: Use createBatchJobSession instead
 * Legacy single-job creation endpoint (kept for backward compatibility)
 */
export const createBatchJob = createBatchJobSession;

/**
 * GET /api/v1/batch/jobs
 * Get list of batch jobs.
 */
export const getBatchJobs = MOCK_MODE
  ? async (envId = null) => {
      await delay(500);
      return [];
    }
  : (envId = null) => {
      const environmentId = envId || getCurrentEnvironmentId();
      const url = environmentId ? `${B.JOBS}?env_id=${environmentId}` : B.JOBS;
      return axiosInstance.get(url).then(r => r.data);
    };

/**
 * GET /api/v1/batch/jobs/{job_id}
 * Look up a batch job by its deterministic UUID-v5.
 * Returns { exists: bool, job: { job_id, env_id, load_type, schedule, 
 *           service_account, dataflow_region, derived_dag_id_prefix, 
 *           table_count, active } | null }
 */
export const getBatchJob = MOCK_MODE
  ? async (jobId) => {
      await delay(500);
      return { exists: false, job: null };
    }
  : (jobId) => axiosInstance.get(B.GET_JOB(jobId)).then((r) => r.data);

/**
 * GET /api/v1/batch/jobs/{job_id}/tables
 * Get all tables configured for a specific batch job.
 * Returns { tables: [...] }
 */
export const getBatchJobTables = async (jobId) => {
  const { data } = await axiosInstance.get(EP.BATCH.JOB_TABLES(jobId));
  return data;
};

/**
 * PATCH /api/v1/batch/jobs/{job_id}
 * Update configuration for an existing batch job.
 * Supports direct field updates, schedule/grouping-key migration, and table-level config updates.
 * Returns { job_id, updated_fields, migrated_job_id, tables_migrated, 
 *           tables_skipped_no_change, tables_config_updated, archived_job_ids, 
 *           dags_regenerated, dags_deployed }
 */
export const updateBatchJob = MOCK_MODE
  ? async (jobId, p) => {
      await delay(1000);
      return {
        job_id: jobId,
        updated_fields: Object.keys(p).filter(k => !k.startsWith('table_') && !k.startsWith('gcp_')),
        migrated_job_id: null,
        tables_migrated: 0,
        tables_skipped_no_change: 0,
        tables_config_updated: p.table_updates?.length || 0,
        archived_job_ids: [],
        dags_regenerated: [`batch_job_${jobId.slice(0, 8)}`],
        dags_deployed: !!p.composer_dags_bucket,
      };
    }
  : (jobId, p) => axiosInstance.patch(B.UPDATE_JOB(jobId), p).then((r) => r.data);

/**
 * PUT /api/v1/batch/jobs/{job_id}/tables
 * Synchronize the selected source tables for one batch job and one connection.
 * Returns { job_id, added_tables, moved_tables, updated_tables, deactivated_tables,
 *           updated_columns, archived_job_ids, dags_regenerated, dags_deployed }
 */
export const syncJobTables = MOCK_MODE
  ? async (jobId, p) => {
      await delay(1400);
      return {
        job_id: jobId,
        added_tables: p.tables?.length || 0,
        moved_tables: 0,
        updated_tables: 0,
        deactivated_tables: 0,
        updated_columns: (p.tables || []).reduce((acc, t) => acc + (t.columns?.length || 0), 0),
        archived_job_ids: [],
        dags_regenerated: [`batch_job_${jobId.slice(0, 8)}`],
        dags_deployed: !!p.composer_dags_bucket,
      };
    }
  : (jobId, p) => axiosInstance.put(B.SYNC_JOB_TABLES(jobId), p).then((r) => r.data);

/**
 * POST /api/v1/batch/jobs/{job_id}/finalize
 * Increment batch_job.table_count and mark the job ready for DAG generation.
 * Returns { job_id, dag_id_prefix, total_table_count, estimated_chunks }
 */
export const finalizeJob = MOCK_MODE
  ? async (jobId, p) => {
      await delay(600);
      return {
        job_id: jobId,
        dag_id_prefix: `batch_job_${jobId.slice(0, 8)}`,
        total_table_count: p.added_table_count || 1,
        estimated_chunks: 1,
      };
    }
  : (jobId, p) => axiosInstance.post(B.FINALIZE_JOB(jobId), p).then((r) => r.data);

/**
 * POST /api/v1/batch/dags/generate
 * Trigger DAG file generation for a batch job and optionally deploy to Composer.
 * Returns { ok, dag_ids, files_written, job_count, dry_run, deployed, errors }
 */
export const generateDags = MOCK_MODE
  ? async (p) => {
      await delay(1600);
      const prefix = p.dag_id || `batch_job_${(p.job_id || "unknown").slice(0, 8)}`;
      return {
        ok: true,
        dag_ids: [`${prefix}_001`],
        files_written: [`/repo/batch/dags/generated/${prefix}_001.py`],
        job_count: 1,
        dry_run: false,
        deployed: !!p.deploy,
        errors: [],
      };
    }
  : (p) => axiosInstance.post(B.GENERATE_DAGS, p).then((r) => r.data);

export const getBatchDashboard = async (envId = null) => {
  const environmentId = envId || getCurrentEnvironmentId();
  if (!environmentId) {
    return { connectors: [], jobs: [], stats: { total: 0, running: 0, failed: 0, succeeded: 0, rows_synced_today: 0 } };
  }
  const response = await axiosInstance.get(`${B.DASHBOARD}?env_id=${environmentId}`);
  return response.data;
};

export const updateDeploymentActivity = (deploymentId, payload) =>
  axiosInstance.post(EP.DEPLOYMENTS.STATUS(deploymentId), payload).then((r) => r.data);

export const getDeploymentActivity = (deploymentId) =>
  axiosInstance.get(EP.DEPLOYMENTS.GET_BY_ID(deploymentId)).then((r) => r.data);

export const triggerBatchTable = (tableConfigId, payload) =>
  axiosInstance.post(B.TRIGGER_TABLE(tableConfigId), payload).then((r) => r.data);

export const triggerBatchConnection = (connectionId, payload) =>
  axiosInstance.post(B.TRIGGER_CONNECTION(connectionId), payload).then((r) => r.data);

export const refreshBatchTableSchema = (tableConfigId) =>
  axiosInstance.post(B.REFRESH_TABLE_SCHEMA(tableConfigId)).then((r) => r.data);

export const getBatchConnections = async (envId = null) => {
  const environmentId = envId || getCurrentEnvironmentId();
  
  if (MOCK_MODE) {
    await delay(800);
    return {
      connections: [
        { 
          connection_id: "conn_1", 
          name: "risk_case_service_daily", 
          db_type: "MySQL", 
          jdbc_url: "jdbc:mysql://prod-db.example.com:3306/risk_db",
          status: "active",
          is_validated: true,
          created_at: "2026-03-15T10:00:00Z" 
        },
        { 
          connection_id: "conn_2", 
          name: "membership_svc", 
          db_type: "PostgreSQL", 
          jdbc_url: "jdbc:postgresql://prod-db.example.com:5432/member_db",
          status: "active",
          is_validated: false,
          created_at: "2026-03-10T14:30:00Z" 
        },
        { 
          connection_id: "conn_3", 
          name: "accounting_subscription_svc", 
          db_type: "Aurora MySQL", 
          jdbc_url: "jdbc:mysql://aurora-cluster.example.com:3306/accounting",
          status: "active",
          is_validated: true,
          created_at: "2026-02-20T09:15:00Z" 
        },
        { 
          connection_id: "conn_4", 
          name: "identity_verification_gateway", 
          db_type: "Aurora Postgres", 
          jdbc_url: "jdbc:postgresql://aurora-pg.example.com:5432/identity",
          status: "paused",
          is_validated: false,
          created_at: "2026-01-05T16:45:00Z" 
        },
        { 
          connection_id: "conn_5", 
          name: "installation_tracking_svc", 
          db_type: "MySQL", 
          jdbc_url: "jdbc:mysql://tracking-db.example.com:3306/install_db",
          status: "active",
          is_validated: true,
          created_at: "2025-12-01T11:20:00Z" 
        },
      ]
    };
  }
  
  const url = environmentId ? `${B.LIST_CONNECTIONS}?env_id=${environmentId}` : B.LIST_CONNECTIONS;
  const response = await axiosInstance.get(url);
  return {
    ...response.data,
    connections: (response.data.connections || []).map((binding) => {
      const connector = binding.connector || {};
      const connectorType = connector.batch_connector_type || binding.batch_connector_type || "";
      return {
        ...binding,
        name: connector.name || binding.name,
        env_id: connector.env_id || binding.env_id,
        db_type: connectorType,
        batch_connector_type: connectorType,
        status: connector.status || binding.status,
        is_validated: connector.validation_status === "valid",
        created_at: connector.created_at || binding.created_at,
      };
    }),
  };
};

export const validateBatchConnection = MOCK_MODE
  ? async (connectionId) => {
      await delay(1500);
      return {
        connection_id: connectionId,
        is_validated: true,
        success: true,
        message: "Connection validated successfully"
      };
    }
  : (connectionId) => validateRdbmsConnector(connectionId);

export const deleteBatchConnection = MOCK_MODE
  ? async (connectionId) => {
      await delay(600);
      return {
        connection_id: connectionId,
        deleted: true,
        status: "inactive",
      };
    }
  : (connectionId) => deleteBatchConnector(connectionId);

export const getDestinations = MOCK_MODE
  ? async () => {
      await delay(600);
      const envId = getCurrentEnvironmentId() || "a0000000-0000-0000-0000-000000000001";
      return {
        destinations: [
          { 
            destination_id: "eu_bs_prod", 
            name: "eu_bs_prod", 
            destination_type: "BigQuery",
            target_project: "example-gcp-prod",
            target_dataset: "production_data",
            target_staging_dataset: "production_data_stg",
            target_config: { location: "asia-south1" },
            env_id: envId,
            status: "active",
            is_validated: true,
            created_at: "2026-03-15T10:00:00Z"
          },
          { 
            destination_id: "eu_bs_wip", 
            name: "eu_bs_wip", 
            destination_type: "BigQuery",
            target_project: "example-gcp-stg",
            target_dataset: "staging_data",
            target_staging_dataset: "staging_data_stg",
            target_config: { location: "asia-south1" },
            env_id: envId,
            status: "active",
            is_validated: false,
            created_at: "2026-02-20T09:15:00Z"
          },
        ],
        total: 2
      };
    }
  : (envId = null) => {
      const environmentId = envId || getCurrentEnvironmentId();
      const url = environmentId ? `${B.DESTINATIONS}?env_id=${environmentId}` : B.DESTINATIONS;
      return axiosInstance.get(url).then((r) => r.data);
    };

export const createDestination = MOCK_MODE
  ? async (p) => {
      await delay(800);
      return { ...p, status: 'prod', created: true, created_at: new Date().toISOString() };
    }
  : (p) => axiosInstance.post(B.DESTINATIONS, p).then((r) => r.data);

export const updateDestination = MOCK_MODE
  ? async (destinationId, p) => {
      await delay(800);
      return { ...p, destination_id: destinationId, status: "active", created_at: new Date().toISOString() };
    }
  : (destinationId, p) => axiosInstance.patch(B.DESTINATION(destinationId), p).then((r) => r.data);

export const patchConnectionDestination = MOCK_MODE
  ? async (connectionId, destinationId) => {
      await delay(600);
      return {
        connection_id: connectionId,
        destination_id: destinationId,
        message: "Connection destination updated successfully"
      };
    }
  : (batchConnectorId, destinationId) => Promise.resolve({
      batch_connector_id: batchConnectorId,
      destination_id: destinationId,
    });

/**
 * POST /api/v1/batch/table-configs/columns
 * Bulk save column configurations for multiple table configs
 * Request: { tables: [{ table_config_id: string, columns: [ColumnConfigItem] }] }
 * Returns: { tables: [BulkSaveColumnsResult], saved_tables: number, saved_columns: number }
 */
export const saveBatchTableColumnsBlk = MOCK_MODE
  ? async (payload) => {
      await delay(800);
      const totalColumns = payload.tables.reduce((sum, table) => sum + table.columns.length, 0);
      return {
        tables: payload.tables.map(table => ({
          table_config_id: table.table_config_id,
          saved_columns: table.columns.length,
        })),
        saved_tables: payload.tables.length,
        saved_columns: totalColumns,
      };
    }
  : (payload) => axiosInstance.post(B.SAVE_TABLE_COLUMNS_BULK, payload).then((r) => r.data);
