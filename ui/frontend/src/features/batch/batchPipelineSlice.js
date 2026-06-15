import { createSlice } from "@reduxjs/toolkit";

const parseJdbcUrlParts = (jdbcUrl) => {
  if (!jdbcUrl) return {};
  const match = String(jdbcUrl).match(/^jdbc:[^:]+:\/\/([^:/]+)(?::(\d+))?\/([^?]+)/);
  if (!match) return {};
  return {
    hostname: match[1] || "",
    port: match[2] || "",
    database: match[3] || "",
  };
};

const hydrateSavedConnectionState = (state, savedConnection) => {
  const connection = savedConnection || {};
  const connector = connection.connector || {};
  const connectorId =
    connection.batch_connector_id ||
    connector.batch_connector_id ||
    connection.connection_id ||
    connection.id ||
    null;
  const jdbcParts = parseJdbcUrlParts(connection.jdbc_url);

  state.connection = {
    ...state.connection,
    batch_connector_id: connectorId,
    connection_id: connectorId,
    env_id: connection.env_id || connector.env_id || state.connection.env_id,
    name: connection.name || connector.name || state.connection.name,
    dbType:
      connection.db_type ||
      connection.batch_connector_type ||
      connector.batch_connector_type ||
      connection.type ||
      state.connection.dbType,
    connection_mode: connection.connection_mode || state.connection.connection_mode || "direct",
    hostname: connection.hostname || jdbcParts.hostname || state.connection.hostname,
    port: connection.port || jdbcParts.port || state.connection.port,
    database: connection.database || jdbcParts.database || state.connection.database,
    username: connection.username || state.connection.username,
    jdbc_url_override: connection.jdbc_url || state.connection.jdbc_url_override,
    secret_ref: connection.secret_ref || state.connection.secret_ref,
    destination_id: connection.destination_id || state.connection.destination_id,
    network_provider: connection.network_provider ?? state.connection.network_provider,
    network_region: connection.network_region ?? state.connection.network_region,
    network_account_id: connection.network_account_id ?? state.connection.network_account_id,
    control_plane_auth_mode: connection.control_plane_auth_mode || state.connection.control_plane_auth_mode || "oidc_role",
    control_plane_role_arn: connection.control_plane_role_arn ?? state.connection.control_plane_role_arn,
    jump_bastion_id: connection.jump_bastion_id ?? state.connection.jump_bastion_id,
    ssh_host: connection.jump_host ?? connection.ssh_host ?? state.connection.ssh_host,
    ssh_port: connection.jump_port ?? connection.ssh_port ?? state.connection.ssh_port,
    ssh_username: connection.jump_user ?? connection.ssh_username ?? state.connection.ssh_username,
    ssh_key_secret_ref: connection.jump_private_key_secret_ref ?? connection.ssh_key_secret_ref ?? state.connection.ssh_key_secret_ref,
    tunnel_target_host_override: connection.tunnel_target_host_override ?? state.connection.tunnel_target_host_override,
    tunnel_target_port_override: connection.tunnel_target_port_override ?? state.connection.tunnel_target_port_override,
    tunnel_connect_timeout_sec: connection.tunnel_connect_timeout_sec || state.connection.tunnel_connect_timeout_sec || 15,
    tunnel_keepalive_sec: connection.tunnel_keepalive_sec || state.connection.tunnel_keepalive_sec || 30,
    is_validated: connection.is_validated ?? state.connection.is_validated ?? false,
  };

  if (connection.env_id) {
    state.jobSettings.env_id = connection.env_id;
  }

  if (connection.destination_id) {
    state.selectedDestination = {
      destination_id: connection.destination_id,
      name: connection.destination_name,
      target_project: connection.target_project,
      target_region: connection.target_region,
      use_source_schema_names: connection.use_source_schema_names,
      target_dataset: connection.target_dataset,
      target_staging_dataset: connection.target_staging_dataset,
    };
    state.jobSettings.target_project = connection.target_project || state.jobSettings.target_project;
    state.jobSettings.gcp_project_id = connection.target_project || state.jobSettings.gcp_project_id;
    state.jobSettings.target_region = connection.target_region || state.jobSettings.target_region || "asia-south1";
    state.jobSettings.use_source_schema_names = connection.use_source_schema_names !== false;
    state.jobSettings.target_dataset = connection.target_dataset || "";
    state.jobSettings.target_staging_dataset = connection.target_staging_dataset || "";
  }
};

const initialState = {
  // Wizard navigation
  currentStep: "connectors", // source | tables | settings | columns | dq | confirm
  isConnectionOnlyMode: false, // Flag to indicate if we're only creating a connection (not a full pipeline)
  connectionSource: null, // "wizard" | "connections-page" - tracks where connection creation/edit was initiated

  // Step 1 — Source Connection
  sourceType: "db",         // "db" | "sqs"
  connection: {
    // RDS JDBC fields
    env_id:            "",       // uuid of the environment (will be set from environments slice)
    name:              "",       // human-readable connection name
    dbType:            "mysql",  // mysql | postgres | mssql
    connection_mode:   "direct", // "direct" | "ssh_tunnel"
    hostname:          "",
    port:              3306,
    database:          "",
    jdbc_url_override: "",       // if set, sent verbatim instead of auto-built
    username:          "",
    secret_ref:        "",       // GCP Secret Manager ref for DB password
    batch_connector_id: localStorage.getItem("batch_connector_id") || null,
    connection_id:     localStorage.getItem("batch_connector_id") || null,
    destination_id:    null,     // Selected destination ID
    // Network and auth configuration (optional)
    network_provider:  null,     // "aws" | "gcp" | "azure"
    network_region:    null,     // e.g., "us-east-1"
    network_account_id: null,    // Cloud account/project ID
    control_plane_auth_mode: "oidc_role", // "oidc_role"
    control_plane_role_arn: null, // IAM role ARN for control plane auth
    // SSH Tunnel fields (used when connection_mode is "ssh_tunnel")
    jump_bastion_id:   null,     // UUID of managed jump host from catalog
    ssh_host:          "",       // Custom SSH host (if not using catalog)
    ssh_port:          22,       // SSH port
    ssh_username:      "",       // SSH username
    ssh_key_secret_ref: "",      // GCP Secret Manager ref for SSH private key
    tunnel_target_host_override: null, // Override target host for tunnel
    tunnel_target_port_override: null, // Override target port for tunnel
    tunnel_connect_timeout_sec: 15,    // SSH connection timeout
    tunnel_keepalive_sec: 30,          // SSH keepalive interval
    is_validated: false,
  },
  // SQS credentials
  sqsCredentials: {
    aws_region:              "us-east-1",
    sqs_queue_url:           "",
    aws_access_key_id:       "",
    aws_secret_access_key:   "",
    gcp_project_id:          "",
  },
  validateStatus: "idle",     // idle | loading | success | error
  validateMessage: "",
  validatePhase: null,
  validateJumpHostSummary: null,
  validateSqsStatus:  "idle", // idle | loading | success | error
  validateSqsMessage: "",
  validateSqsQueueArn: "",
  saveConnStatus: "idle",   // idle | loading | success | error
  saveConnMessage: "",
  saveConnIsValidated: false, 

  // Destination selection
  destinations: [],         // Available destinations
  destinationsStatus: "idle", // idle | loading | success | error
  selectedDestination: null,  // Selected destination object
  patchDestinationStatus: "idle", // idle | loading | success | error
  patchDestinationMessage: "", 

  // Step 2 — Table Selection
  tables: [],               // [{ name, schema, estimated_rows, ...}]
  tablesStatus: "idle",     // idle | loading | success | error
  selectedTables: [],       // array of table name strings
  conflicts: {},            // { tableName: [conflict msgs] }
  conflictStatus: "idle",   // idle | loading | success | error

  // Step 3 — Job Settings
  jobSettings: {
    load_type: "INCREMENTAL",             // FULL_LOAD | INCREMENTAL
    schedule: "0 2 * * *",                // cron
    scd_type: 1,                          // 1 | 2
    target_project: "",                   // GCP project for selected destination
    target_region: "asia-south1",
    use_source_schema_names: true,
    target_dataset: "",
    target_staging_dataset: "",
    service_account: "",
    dataflow_region: "asia-south1",
    dataflow_machine_type: "n1-standard-4",
    // ── New fields required by POST /batch/jobs ─────────────────
    env_id: "",                           // Environment UUID (will be set from environments slice)
    temp_bucket: "",                      // resolved from platform_config when blank
    dataflow_template_gcs_path: "",       // resolved from platform_config when blank
    machine_type: "n2-standard-4",
    num_workers: 2,
    max_workers: 10,
    auto_downgrade_enabled: true,
    subnetwork: "",
    composer_dags_bucket: "",             // gs://composer-env/dags
    gcp_project_id: "",
  },
  // Load config per schema/table
  schemaLoadTypes: {},
  tableLoadTypes: {},
  schemaScdTypes: {},     // { [schema]: 1 }
  tableScdTypes: {},      // { [tableName]: 1 }
  schemaCronSchedules: {},// { [schema]: "0 2 * * *" }
  tableCronSchedules: {}, // { [tableName]: "0 2 * * *" }
  schemaTargetDatasets: {}, // { [schema]: "target_dataset" }
  schemaUseSourceDatasets: {}, // { [schema]: true }
  tableExpectedDataSizes: {}, // { [tableName]: "large" | "small" }
  
  // Per-table custom WHERE filter: { [tableName]: "col > 0" }
  tableFilters: {},

  // Step 4 — Column Discovery
  // columns: { [tableName]: [{ name, data_type, nullable, ... }] }
  columns: {},
  columnsStatus: {},          // { [tableName]: "idle"|"loading"|"success"|"error" }
  // columnMeta: { [tableName]: { pk: [], not_null: [], partition_key: null, watermark: null, dest_type: {}, row_dq: {} } }
  columnMeta: {},
  validateConfigStatus: "idle",
  validateConfigMessage: "",
  ensureBqStatus: "idle",
  ensureBqMessage: "",

  // Step 5 — DQ Rules
  dqCatalog: [],              // [{ id, name, description, category, params_schema, ...}]
  dqCatalogStatus: "idle",
  // tableDqRules: { [tableName]: [ruleId...] }
  tableDqRules: {},
  // rowDqRuleConfigs: { [tableName]: { [colName]: { [ruleId]: { param: value } } } }
  rowDqRuleConfigs: {},
  // tableDqRuleConfigs: { [tableName]: { [ruleId]: { param: value } } }
  tableDqRuleConfigs: {},

  // Step 6 — Confirm & Save (3-step save sequence)
  jobId: null,                // set after POST /batch/jobs
  dagIdPrefix: null,          // derived from job creation / finalize
  confirmStep: 0,             // 0=idle, 1=creating job, 2=saving columns, 3=generating dags
  confirmStatus: "idle",      // idle | loading | success | error
  confirmMessage: "",
  columnsSaveStatus: "idle",  // idle | loading | success | error
  columnsSaveMessage: "",
  finalizeStatus: "idle",     // idle | loading | success | error
  finalizeMessage: "",
  dagGenStatus: "idle",       // idle | loading | success | error
  dagGenMessage: "",
  dagIds: [],
  savedPipelineId: null,
  dagUrls: [],
};

const batchPipelineSlice = createSlice({
  name: "batchPipeline",
  initialState,
  reducers: {
    // ── Navigation ────────────────────────────────────────────
    setStep(state, action) {
      state.currentStep = action.payload;
    },
    setConnectionOnlyMode(state, action) {
      state.isConnectionOnlyMode = action.payload;
    },
    setConnectionSource(state, action) {
      state.connectionSource = action.payload; // "wizard" | "connections-page"
    },

    // ── Step 1: Connection ────────────────────────────────────
    setSourceType(state, action) {
      state.sourceType = action.payload; // "db" | "sqs"
    },
    updateConnection(state, action) {
      state.connection = { ...state.connection, ...action.payload };
    },
    hydrateSavedConnection(state, action) {
      hydrateSavedConnectionState(state, action.payload);
      state.saveConnIsValidated = !!action.payload?.is_validated;
      state.validateStatus = action.payload?.is_validated ? "success" : "idle";
      state.validateMessage = action.payload?.is_validated ? "Saved connection is validated." : "";
    },
    setEnvironmentId(state, action) {
      const envId = action.payload;
      state.connection.env_id = envId;
      state.jobSettings.env_id = envId;
    },
    updateSqsCredentials(state, action) {
      state.sqsCredentials = { ...state.sqsCredentials, ...action.payload };
    },
    setValidateStatus(state, action) {
      state.validateStatus = action.payload.status;
      state.validateMessage = action.payload.message || "";
      state.validatePhase = action.payload.phase || null;
      state.validateJumpHostSummary = action.payload.jump_host_summary || null;
    },
    setValidateSqsStatus(state, action) {
      state.validateSqsStatus   = action.payload.status;
      state.validateSqsMessage  = action.payload.message || "";
      state.validateSqsQueueArn = action.payload.queue_arn || "";
    },
    setSaveConnStatus(state, action) {
      state.saveConnStatus = action.payload.status;
      state.saveConnMessage = action.payload.message || "";
      if (action.payload.connection_id) {
        state.connection.connection_id = action.payload.connection_id;
      }
      if (action.payload.is_validated !== undefined) {
        state.saveConnIsValidated = action.payload.is_validated;  // ← add
      }
    },

    // ── Destination Selection ─────────────────────────────────
    setDestinations(state, action) {
      state.destinations = action.payload;
      state.destinationsStatus = "success";
    },
    setDestinationsStatus(state, action) {
      state.destinationsStatus = action.payload;
    },
    setSelectedDestination(state, action) {
      state.selectedDestination = action.payload;
      if (action.payload) {
        state.connection.destination_id = action.payload.destination_id;
        state.jobSettings.target_project = action.payload.target_project || "";
        state.jobSettings.target_region = action.payload.target_region || "asia-south1";
        state.jobSettings.use_source_schema_names = action.payload.use_source_schema_names !== false;
        state.jobSettings.target_dataset = action.payload.target_dataset || "";
        state.jobSettings.target_staging_dataset = action.payload.target_staging_dataset || "";
        state.schemaTargetDatasets = {};
        state.schemaUseSourceDatasets = {};
      }
    },
    setPatchDestinationStatus(state, action) {
      state.patchDestinationStatus = action.payload.status;
      state.patchDestinationMessage = action.payload.message || "";
    },

    // ── Step 2: Tables ────────────────────────────────────────
    setTables(state, action) {
      state.tables = action.payload;
      state.tablesStatus = "success";
    },
    setTablesStatus(state, action) {
      state.tablesStatus = action.payload;
    },
    toggleTable(state, action) {
      const name = action.payload;
      const idx = state.selectedTables.indexOf(name);
      if (idx === -1) {
        state.selectedTables.push(name);
        // init column meta placeholder
        if (!state.columnMeta[name]) {
          state.columnMeta[name] = { pk: [], not_null: [], partition_key: null, watermark: null, dest_type: {}, row_dq: {} };
        }
        if (!state.tableDqRules[name]) {
          state.tableDqRules[name] = [];
        }
        if (!state.tableFilters[name]) {
          state.tableFilters[name] = "";
        }
        if (!state.tableExpectedDataSizes[name]) {
          state.tableExpectedDataSizes[name] = "large";
        }
      } else {
        state.selectedTables.splice(idx, 1);
      }
    },
    selectAllTables(state) {
      state.selectedTables = state.tables.map((t) => t.name || t);
      state.selectedTables.forEach((name) => {
        if (!state.columnMeta[name]) {
          state.columnMeta[name] = { pk: [], not_null: [], partition_key: null, watermark: null, dest_type: {}, row_dq: {} };
        }
        if (!state.tableDqRules[name]) state.tableDqRules[name] = [];
        if (!state.tableFilters[name]) state.tableFilters[name] = "";
        if (!state.tableExpectedDataSizes[name]) state.tableExpectedDataSizes[name] = "large";
      });
    },
    clearTableSelection(state) {
      state.selectedTables = [];
    },
    startConnectionTableEdit(state, action) {
      const connection = action.payload || {};

      state.currentStep = "tables";
      state.isConnectionOnlyMode = false;
      state.connectionSource = "dashboard";
      hydrateSavedConnectionState(state, connection);
      state.saveConnIsValidated = !!connection.is_validated;
      state.validateStatus = connection.is_validated ? "success" : "idle";
      state.validateMessage = connection.is_validated ? "Saved connection is validated." : "";
      state.tables = [];
      state.tablesStatus = "idle";
      state.selectedTables = [];
      state.conflicts = {};
      state.conflictStatus = "idle";
    },
    hydrateConnectionTables(state, action) {
      const tables = action.payload || [];
      state.tables = tables;
      state.tablesStatus = "success";
      state.selectedTables = tables
        .filter((table) => table.selected || table.selected_in_job)
        .map((table) => table.name || table.table_name || table);

      tables.forEach((table) => {
        const name = table.name || table.table_name || table;
        if (table.existing_load_type) {
          state.tableLoadTypes[name] = String(table.existing_load_type)
            .split(",")
            .map((item) => item.trim())
            .filter(Boolean);
        }
        if (table.existing_schedule) {
          state.tableCronSchedules[name] = String(table.existing_schedule).split(",")[0].trim();
        }
        if ((table.selected || table.selected_in_job) && !state.columnMeta[name]) {
          state.columnMeta[name] = { pk: [], not_null: [], partition_key: null, watermark: null, dest_type: {}, row_dq: {} };
        }
        if ((table.selected || table.selected_in_job) && !state.tableDqRules[name]) {
          state.tableDqRules[name] = [];
        }
        if ((table.selected || table.selected_in_job) && !state.tableFilters[name]) {
          state.tableFilters[name] = "";
        }
        if (table.expected_data_size || table.expectedDataSize) {
          const value = String(table.expected_data_size || table.expectedDataSize).toLowerCase();
          state.tableExpectedDataSizes[name] = value === "small" ? "small" : "large";
        } else if ((table.selected || table.selected_in_job) && !state.tableExpectedDataSizes[name]) {
          state.tableExpectedDataSizes[name] = "large";
        }
      });
    },
    setConflicts(state, action) {
      state.conflicts = action.payload;
      state.conflictStatus = "success";
    },
    setConflictStatus(state, action) {
      state.conflictStatus = action.payload;
    },

    // ── Step 3: Job Settings ──────────────────────────────────
    updateJobSettings(state, action) {
      state.jobSettings = { ...state.jobSettings, ...action.payload };
    },
    setSchemaLoadTypes(state, action) {
      const { schema, loadTypes, tableNames } = action.payload;
      if (loadTypes !== undefined) state.schemaLoadTypes[schema] = loadTypes;
      if (tableNames && loadTypes !== undefined) {
        tableNames.forEach(t => {
          state.tableLoadTypes[t] = [...loadTypes];
        });
      }
    },
    setTableLoadTypes(state, action) {
      const { tableName, loadTypes } = action.payload;
      state.tableLoadTypes[tableName] = loadTypes;
    },
    setSchemaScdType(state, action) {
      const { schema, scdType, tableNames } = action.payload;
      state.schemaScdTypes[schema] = scdType;
      if (tableNames) {
        tableNames.forEach(t => {
          state.tableScdTypes[t] = scdType;
        });
      }
    },
    setTableScdType(state, action) {
      const { tableName, scdType } = action.payload;
      state.tableScdTypes[tableName] = scdType;
    },
    setSchemaCronSchedule(state, action) {
      const { schema, cronSchedule, tableNames } = action.payload;
      state.schemaCronSchedules[schema] = cronSchedule;
      if (tableNames) {
        tableNames.forEach(t => {
          state.tableCronSchedules[t] = cronSchedule;
        });
      }
    },
    setTableCronSchedule(state, action) {
      const { tableName, cronSchedule } = action.payload;
      state.tableCronSchedules[tableName] = cronSchedule;
    },
    initializeSchemaTargets(state, action) {
      const { schemas = [], useSourceSchemaNames = true } = action.payload || {};
      schemas.forEach((schema) => {
        if (state.schemaUseSourceDatasets[schema] === undefined) {
          state.schemaUseSourceDatasets[schema] = useSourceSchemaNames !== false;
        }
        if (!state.schemaTargetDatasets[schema]) {
          state.schemaTargetDatasets[schema] = schema;
        }
      });
    },
    setSchemaUseSourceDataset(state, action) {
      const { schema, useSource } = action.payload;
      state.schemaUseSourceDatasets[schema] = useSource !== false;
      if (!state.schemaTargetDatasets[schema]) {
        state.schemaTargetDatasets[schema] = schema;
      }
    },
    setSchemaTargetDataset(state, action) {
      const { schema, targetDataset } = action.payload;
      state.schemaTargetDatasets[schema] = targetDataset;
    },
    setTableFilter(state, action) {
      const { tableName, filter } = action.payload;
      state.tableFilters[tableName] = filter;
    },
    setTableExpectedDataSize(state, action) {
      const { tableName, expectedDataSize } = action.payload;
      state.tableExpectedDataSizes[tableName] = expectedDataSize === "small" ? "small" : "large";
    },

    // ── Step 4: Columns ───────────────────────────────────────
    setColumns(state, action) {
      const { tableName, columns } = action.payload;
      state.columns[tableName] = columns;
      state.columnsStatus[tableName] = "success";
      // Init meta if not present
      if (!state.columnMeta[tableName]) {
        state.columnMeta[tableName] = { pk: [], not_null: [], partition_key: null, watermark: null, dest_type: {}, row_dq: {} };
      }
    },
    setColumnsStatus(state, action) {
      const { tableName, status } = action.payload;
      state.columnsStatus[tableName] = status;
    },
    setColumnMeta(state, action) {
      const { tableName, meta } = action.payload;
      state.columnMeta[tableName] = { ...state.columnMeta[tableName], ...meta };
    },
    toggleColumnPk(state, action) {
      const { tableName, colName } = action.payload;
      const meta = state.columnMeta[tableName];
      if (!meta) return;
      const idx = meta.pk.indexOf(colName);
      if (idx === -1) meta.pk.push(colName);
      else meta.pk.splice(idx, 1);
    },
    toggleColumnNotNull(state, action) {
      const { tableName, colName } = action.payload;
      const meta = state.columnMeta[tableName];
      if (!meta) return;
      const idx = meta.not_null.indexOf(colName);
      if (idx === -1) meta.not_null.push(colName);
      else meta.not_null.splice(idx, 1);
    },
    setPartitionKey(state, action) {
      const { tableName, colName } = action.payload;
      if (state.columnMeta[tableName]) {
        state.columnMeta[tableName].partition_key = colName;
      }
    },
    setWatermarkColumn(state, action) {
      const { tableName, colName } = action.payload;
      if (state.columnMeta[tableName]) {
        state.columnMeta[tableName].watermark = colName;
      }
    },
    setDestinationType(state, action) {
      const { tableName, colName, destType } = action.payload;
      if (state.columnMeta[tableName]) {
        if (!state.columnMeta[tableName].dest_type) state.columnMeta[tableName].dest_type = {};
        state.columnMeta[tableName].dest_type[colName] = destType;
      }
    },
    toggleRowDqRule(state, action) {
      const { tableName, colName, ruleId } = action.payload;
      if (state.columnMeta[tableName]) {
        if (!state.columnMeta[tableName].row_dq) state.columnMeta[tableName].row_dq = {};
        const colRules = state.columnMeta[tableName].row_dq[colName] || [];
        const idx = colRules.indexOf(ruleId);
        if (idx === -1) {
          state.columnMeta[tableName].row_dq[colName] = [...colRules, ruleId];
        } else {
          state.columnMeta[tableName].row_dq[colName] = colRules.filter(r => r !== ruleId);
        }
      }
    },
    setValidateConfigStatus(state, action) {
      state.validateConfigStatus = action.payload.status;
      state.validateConfigMessage = action.payload.message || "";
    },
    setEnsureBqStatus(state, action) {
      state.ensureBqStatus = action.payload.status;
      state.ensureBqMessage = action.payload.message || "";
    },

    // ── Step 5: DQ Rules ──────────────────────────────────────
    setDqCatalog(state, action) {
      state.dqCatalog = action.payload;
      state.dqCatalogStatus = "success";
    },
    setDqCatalogStatus(state, action) {
      state.dqCatalogStatus = action.payload;
    },
    toggleTableDqRule(state, action) {
      const { tableName, ruleId } = action.payload;
      if (!state.tableDqRules[tableName]) state.tableDqRules[tableName] = [];
      const idx = state.tableDqRules[tableName].indexOf(ruleId);
      if (idx === -1) state.tableDqRules[tableName].push(ruleId);
      else state.tableDqRules[tableName].splice(idx, 1);
    },
    setRowDqRuleConfig(state, action) {
      const { tableName, colName, ruleId, config } = action.payload;
      if (!state.rowDqRuleConfigs[tableName]) state.rowDqRuleConfigs[tableName] = {};
      if (!state.rowDqRuleConfigs[tableName][colName]) state.rowDqRuleConfigs[tableName][colName] = {};
      state.rowDqRuleConfigs[tableName][colName][ruleId] = config;
    },
    setTableDqRuleConfig(state, action) {
      const { tableName, ruleId, config } = action.payload;
      if (!state.tableDqRuleConfigs[tableName]) state.tableDqRuleConfigs[tableName] = {};
      state.tableDqRuleConfigs[tableName][ruleId] = config;
    },

    // ── Step 6: Confirm (3-step save sequence) ────────────────
    setJobId(state, action) {
      state.jobId       = action.payload.job_id;
      state.dagIdPrefix = action.payload.dag_id_prefix || action.payload.derived_dag_id_prefix || null;
    },
    setConfirmStep(state, action) {
      state.confirmStep = action.payload;
    },
    setConfirmStatus(state, action) {
      state.confirmStatus = action.payload.status;
      state.confirmMessage = action.payload.message || "";
      if (action.payload.pipeline_id) state.savedPipelineId = action.payload.pipeline_id;
      if (action.payload.dag_urls)    state.dagUrls = action.payload.dag_urls;
    },
    setColumnsSaveStatus(state, action) {
      state.columnsSaveStatus = action.payload.status;
      state.columnsSaveMessage = action.payload.message || "";
    },
    setFinalizeStatus(state, action) {
      state.finalizeStatus  = action.payload.status;
      state.finalizeMessage = action.payload.message || "";
      if (action.payload.dag_id_prefix) state.dagIdPrefix = action.payload.dag_id_prefix;
    },
    setDagGenStatus(state, action) {
      state.dagGenStatus  = action.payload.status;
      state.dagGenMessage = action.payload.message || "";
      if (action.payload.dag_ids) state.dagIds = action.payload.dag_ids;
    },

    resetConnection(state) {
      // Reset connection-related state while preserving environment
      const envId = state.connection.env_id;
      state.connection = {
        ...initialState.connection,
        env_id: envId, // Preserve environment ID
      };
      state.validateStatus = "idle";
      state.validateMessage = "";
      state.validatePhase = null;
      state.validateJumpHostSummary = null;
      state.saveConnStatus = "idle";
      state.saveConnMessage = "";
      state.saveConnIsValidated = false;
      state.selectedDestination = null;
      state.destinationsStatus = "idle";
      state.patchDestinationStatus = "idle";
      state.patchDestinationMessage = "";
      // Clear connection_id from localStorage
      localStorage.removeItem("batch_connection_id");
      localStorage.removeItem("batch_connector_id");
    },
    resetBatch() {
      return initialState;
    },
  },
});

export const {
  setStep,
  setConnectionOnlyMode,
  setConnectionSource,
  setSourceType,
  updateConnection,
  hydrateSavedConnection,
  setEnvironmentId,
  updateSqsCredentials,
  setValidateStatus,
  setValidateSqsStatus,
  setSaveConnStatus,
  setDestinations,
  setDestinationsStatus,
  setSelectedDestination,
  setPatchDestinationStatus,
  setTables,
  setTablesStatus,
  toggleTable,
  selectAllTables,
  clearTableSelection,
  startConnectionTableEdit,
  hydrateConnectionTables,
  setConflicts,
  setConflictStatus,
  updateJobSettings,
  setSchemaLoadTypes,
  setTableLoadTypes,
  setSchemaScdType,
  setTableScdType,
  setSchemaCronSchedule,
  setTableCronSchedule,
  initializeSchemaTargets,
  setSchemaUseSourceDataset,
  setSchemaTargetDataset,
  setTableFilter,
  setTableExpectedDataSize,
  setColumns,
  setColumnsStatus,
  setColumnMeta,
  toggleColumnPk,
  toggleColumnNotNull,
  setPartitionKey,
  setWatermarkColumn,
  setValidateConfigStatus,
  setEnsureBqStatus,
  setDqCatalog,
  setDqCatalogStatus,
  toggleTableDqRule,
  setRowDqRuleConfig,
  setTableDqRuleConfig,
  setDestinationType,
  toggleRowDqRule,
  setJobId,
  setConfirmStep,
  setConfirmStatus,
  setColumnsSaveStatus,
  setFinalizeStatus,
  setDagGenStatus,
  resetConnection,
  resetBatch,
} = batchPipelineSlice.actions;

// ── Selectors ─────────────────────────────────────────────────
export const selectBatchStep         = (s) => s.batchPipeline.currentStep;
export const selectIsConnectionOnlyMode = (s) => s.batchPipeline.isConnectionOnlyMode;
export const selectConnectionSource  = (s) => s.batchPipeline.connectionSource;
export const selectSourceType        = (s) => s.batchPipeline.sourceType;
export const selectBatchConnection   = (s) => s.batchPipeline.connection;
export const selectSaveConnIsValidated = (s) => s.batchPipeline.saveConnIsValidated;
export const selectSqsCredentials    = (s) => s.batchPipeline.sqsCredentials;
export const selectValidateStatus    = (s) => s.batchPipeline.validateStatus;
export const selectValidateMessage   = (s) => s.batchPipeline.validateMessage;
export const selectValidatePhase     = (s) => s.batchPipeline.validatePhase;
export const selectValidateJumpHostSummary = (s) => s.batchPipeline.validateJumpHostSummary;
export const selectValidateSqsStatus = (s) => s.batchPipeline.validateSqsStatus;
export const selectValidateSqsMsg    = (s) => s.batchPipeline.validateSqsMessage;
export const selectValidateSqsArn    = (s) => s.batchPipeline.validateSqsQueueArn;
export const selectSaveConnStatus    = (s) => s.batchPipeline.saveConnStatus;
export const selectDestinations     = (s) => s.batchPipeline.destinations;
export const selectDestinationsStatus = (s) => s.batchPipeline.destinationsStatus;
export const selectSelectedDestination = (s) => s.batchPipeline.selectedDestination;
export const selectPatchDestinationStatus = (s) => s.batchPipeline.patchDestinationStatus;
export const selectPatchDestinationMessage = (s) => s.batchPipeline.patchDestinationMessage;
export const selectTables            = (s) => s.batchPipeline.tables;
export const selectTablesStatus      = (s) => s.batchPipeline.tablesStatus;
export const selectSelectedTables    = (s) => s.batchPipeline.selectedTables;
export const selectConflicts         = (s) => s.batchPipeline.conflicts;
export const selectConflictStatus    = (s) => s.batchPipeline.conflictStatus;
export const selectJobSettings       = (s) => s.batchPipeline.jobSettings;
export const selectSchemaLoadTypes   = (s) => s.batchPipeline.schemaLoadTypes;
export const selectTableLoadTypes    = (s) => s.batchPipeline.tableLoadTypes;
export const selectSchemaScdTypes    = (s) => s.batchPipeline.schemaScdTypes;
export const selectTableScdTypes     = (s) => s.batchPipeline.tableScdTypes;
export const selectSchemaCronSchedules    = (s) => s.batchPipeline.schemaCronSchedules;
export const selectTableCronSchedules     = (s) => s.batchPipeline.tableCronSchedules;
export const selectSchemaTargetDatasets   = (s) => s.batchPipeline.schemaTargetDatasets;
export const selectSchemaUseSourceDatasets = (s) => s.batchPipeline.schemaUseSourceDatasets;
export const selectTableFilters      = (s) => s.batchPipeline.tableFilters;
export const selectTableExpectedDataSizes = (s) => s.batchPipeline.tableExpectedDataSizes;
export const selectColumns           = (s) => s.batchPipeline.columns;
export const selectColumnsStatus     = (s) => s.batchPipeline.columnsStatus;
export const selectColumnMeta        = (s) => s.batchPipeline.columnMeta;
export const selectValidateConfigStatus = (s) => s.batchPipeline.validateConfigStatus;
export const selectValidateConfigMsg = (s) => s.batchPipeline.validateConfigMessage;
export const selectEnsureBqStatus    = (s) => s.batchPipeline.ensureBqStatus;
export const selectDqCatalog         = (s) => s.batchPipeline.dqCatalog;
export const selectDqCatalogStatus   = (s) => s.batchPipeline.dqCatalogStatus;
export const selectTableDqRules      = (s) => s.batchPipeline.tableDqRules;
export const selectRowDqRuleConfigs  = (s) => s.batchPipeline.rowDqRuleConfigs;
export const selectTableDqRuleConfigs = (s) => s.batchPipeline.tableDqRuleConfigs;
export const selectJobId             = (s) => s.batchPipeline.jobId;
export const selectDagIdPrefix       = (s) => s.batchPipeline.dagIdPrefix;
export const selectConfirmStep       = (s) => s.batchPipeline.confirmStep;
export const selectConfirmStatus     = (s) => s.batchPipeline.confirmStatus;
export const selectConfirmMessage    = (s) => s.batchPipeline.confirmMessage;
export const selectColumnsSaveStatus = (s) => s.batchPipeline.columnsSaveStatus;
export const selectColumnsSaveMessage = (s) => s.batchPipeline.columnsSaveMessage;
export const selectFinalizeStatus    = (s) => s.batchPipeline.finalizeStatus;
export const selectFinalizeMessage   = (s) => s.batchPipeline.finalizeMessage;
export const selectDagGenStatus      = (s) => s.batchPipeline.dagGenStatus;
export const selectDagGenMessage     = (s) => s.batchPipeline.dagGenMessage;
export const selectDagIds            = (s) => s.batchPipeline.dagIds;
export const selectSavedPipelineId   = (s) => s.batchPipeline.savedPipelineId;
export const selectDagUrls           = (s) => s.batchPipeline.dagUrls;

export default batchPipelineSlice.reducer;
