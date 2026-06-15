import React, { useEffect, useState, useMemo } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useLocation, useNavigate } from "react-router-dom";
import {
  setJobId,
  setConfirmStep,
  setConfirmStatus,
  setColumnsSaveStatus,
  setDagGenStatus,
  resetBatch,
  setDqCatalog,
  setDqCatalogStatus,
  updateJobSettings,
  selectFinalizeStatus,
  selectFinalizeMessage,
  selectSavedPipelineId,
} from "../batchPipelineSlice";
import {
  selectBatchConnection,
  selectSelectedTables,
  selectJobSettings,
  selectTableFilters,
  selectColumnMeta,
  selectTableDqRules,
  selectDqCatalog,
  selectColumns,
  selectJobId,
  selectDagIdPrefix,
  selectConfirmStep,
  selectConfirmStatus,
  selectConfirmMessage,
  selectColumnsSaveStatus,
  selectColumnsSaveMessage,
  selectDagGenStatus,
  selectDagGenMessage,
  selectDagIds,
  selectSelectedDestination,
  selectTables,
  selectSchemaLoadTypes,
  selectTableLoadTypes,
  selectSchemaScdTypes,
  selectTableScdTypes,
  selectSchemaCronSchedules,
  selectTableCronSchedules,
  selectSchemaTargetDatasets,
  selectSchemaUseSourceDatasets,
  selectTableExpectedDataSizes,
} from "@/store/selectors";
import {
  createBatchJobSession,
  ensureBqTables,
  fetchDqCatalog,
  generateDags,
  getDeploymentActivity,
  saveBatchTableColumnsBlk,
  updateDeploymentActivity,
} from "@/services/batchApi";
import { listControlPlaneRuntimeConfig, listPlatformConfig } from "@/services/platformConfigApi";
import { AppButton } from "@/components/ui";
import BatchStepBar from "../components/BatchStepBar";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import "./BatchConfirmPage.css";

// ── Sub-components ────────────────────────────────────────────────────────────

const Section = ({ title, children }) => (
  <div className="batch-card" style={{ padding: "1.25rem 1.5rem" }}>
    <p className="batch-card-title">{title}</p>
    {children}
  </div>
);

const KV = ({ label, value }) => (
  <div className="batch-review-kv">
    <span className="batch-review-label">{label}</span>
    <span className="batch-review-value">{value || <em style={{ color: "rgba(255,255,255,0.25)" }}>—</em>}</span>
  </div>
);

const FALLBACK_DQ_RULE_NAMES = {
  "00000000-0000-0000-0000-000000000001": "Not Null",
  "00000000-0000-0000-0000-000000000002": "Range Check",
  "00000000-0000-0000-0000-000000000003": "Regex Match",
  "00000000-0000-0000-0000-000000000004": "Uniqueness",
  "00000000-0000-0000-0000-000000000005": "Row Count",
  "00000000-0000-0000-0000-000000000006": "Custom Sql",
};

const normalizeDqRule = (rule) => ({
  ...rule,
  id: rule.rule_id || rule.id,
  name: rule.rule_name || rule.name || rule.rule_code || rule.id || rule.rule_id,
  rule_code: rule.rule_code || rule.name || rule.rule_name,
});

// Progress step indicator
const SAVE_STEPS = [
  { num: 1, label: "Create Jobs",    icon: "🗂️" },
  { num: 2, label: "Save Columns",   icon: "📋" },
  { num: 3, label: "Generate DAGs",  icon: "⚡" },
];

const SaveProgress = ({ currentStep, confirmStatus, columnsStatus, dagGenStatus }) => {
  const getStepState = (num) => {
    if (num === 1) {
      if (currentStep > 1) return "done";
      if (currentStep === 1) return confirmStatus === "error" ? "error" : "active";
      return "pending";
    }
    if (num === 2) {
      if (currentStep > 2) return "done";
      if (currentStep === 2) return columnsStatus === "error" ? "error" : "active";
      return "pending";
    }
    if (num === 3) {
      if (dagGenStatus === "success") return "done";
      if (currentStep === 3) return dagGenStatus === "error" ? "error" : "active";
      return "pending";
    }
    return "pending";
  };

  return (
    <div style={{
      display: "flex", alignItems: "center", gap: "0",
      padding: "1.25rem 1.5rem",
      background: "rgba(255,255,255,0.03)",
      borderRadius: "10px",
      border: "1px solid rgba(255,255,255,0.07)",
      marginBottom: "1rem",
      overflowX: "auto",
    }}>
      {SAVE_STEPS.map((step, i) => {
        const state = getStepState(step.num);
        const color = state === "done" ? "#34a853" : state === "active" ? "#1a73e8" : state === "error" ? "#ea4335" : "rgba(255,255,255,0.2)";
        return (
          <React.Fragment key={step.num}>
            <div style={{ display: "flex", flexDirection: "column", alignItems: "center", minWidth: 90 }}>
              <div style={{
                width: 36, height: 36, borderRadius: "50%",
                border: `2px solid ${color}`,
                background: state === "done" ? `${color}20` : state === "active" ? `${color}15` : "transparent",
                display: "flex", alignItems: "center", justifyContent: "center",
                fontSize: state === "done" ? "1rem" : "0.85rem",
                color,
                transition: "all 0.3s ease",
                position: "relative",
              }}>
                {state === "active" ? <span className="batch-spinner" style={{ width: 16, height: 16, borderWidth: 2, borderColor: `${color} transparent transparent transparent` }} /> :
                 state === "done" ? "✓" :
                 state === "error" ? "✕" :
                 step.num}
              </div>
              <span style={{ fontSize: "0.72rem", marginTop: "0.4rem", color, fontWeight: state === "active" ? 600 : 400 }}>
                {step.icon} {step.label}
              </span>
            </div>
            {i < SAVE_STEPS.length - 1 && (
              <div style={{
                flex: 1, height: 2, minWidth: 24,
                background: getStepState(step.num + 1) === "pending" ? "rgba(255,255,255,0.08)" : "#34a853",
                margin: "0 4px",
                marginBottom: 20,
                transition: "background 0.4s ease",
              }} />
            )}
          </React.Fragment>
        );
      })}
    </div>
  );
};

const configItemsToMap = (response) => {
  const items = Array.isArray(response?.items) ? response.items : [];
  return items.reduce((acc, item) => {
    if (item?.config_key) acc[item.config_key] = item.config_value || "";
    return acc;
  }, {});
};

const firstConfigValue = (...values) => values.find((value) => String(value || "").trim()) || "";

const optionalInt = (value, fallback = null) => {
  const parsed = Number.parseInt(value, 10);
  return Number.isFinite(parsed) ? parsed : fallback;
};

// ── Main component ────────────────────────────────────────────────────────────

const BatchConfirmPage = () => {
  const dispatch      = useDispatch();
  const navigate      = useNavigate();
  const location      = useLocation();
  const query         = new URLSearchParams(location.search);
  const resumeDeploymentId = query.get("deployment_id");
  const resumeJobId = query.get("job_id");
  const [deploymentId] = useState(() => resumeDeploymentId || `batch-deploy-${Date.now().toString(36)}`);
  const [resumeStatus, setResumeStatus] = useState(null);
  const [resumeError, setResumeError] = useState("");

  // selectors
  const conn          = useSelector(selectBatchConnection);
  const tables        = useSelector(selectSelectedTables);
  const tablesMeta    = useSelector(selectTables);           // full table objects {name, schema, ...}
  const settings      = useSelector(selectJobSettings);
  const selectedDestination = useSelector(selectSelectedDestination);
  const filters       = useSelector(selectTableFilters);
  const colMeta       = useSelector(selectColumnMeta);
  const allColumns    = useSelector(selectColumns);
  const tableDqRules  = useSelector(selectTableDqRules);
  const schemaLoadTypes = useSelector(selectSchemaLoadTypes);
  const tableLoadTypes    = useSelector(selectTableLoadTypes);
  const schemaScdTypes = useSelector(selectSchemaScdTypes);
  const tableScdTypes     = useSelector(selectTableScdTypes);
  const schemaCronSchedules = useSelector(selectSchemaCronSchedules);
  const tableCronSchedules = useSelector(selectTableCronSchedules);
  const schemaTargetDatasets = useSelector(selectSchemaTargetDatasets);
  const schemaUseSourceDatasets = useSelector(selectSchemaUseSourceDatasets);
  const tableExpectedDataSizes = useSelector(selectTableExpectedDataSizes);
  const dqCatalog     = useSelector(selectDqCatalog);

  // save-flow state
  const jobId         = useSelector(selectJobId);
  const dagIdPrefix   = useSelector(selectDagIdPrefix);
  const confirmStep   = useSelector(selectConfirmStep);
  const confirmStatus = useSelector(selectConfirmStatus);
  const confirmMsg    = useSelector(selectConfirmMessage);
  const columnsStatus = useSelector(selectColumnsSaveStatus);
  const columnsMsg    = useSelector(selectColumnsSaveMessage);
  const finalizeStatus= useSelector(selectFinalizeStatus);
  const finalizeMsg   = useSelector(selectFinalizeMessage);
  const dagGenStatus  = useSelector(selectDagGenStatus);
  const dagGenMsg     = useSelector(selectDagGenMessage);
  const dagIds        = useSelector(selectDagIds);
  const pipelineId    = useSelector(selectSavedPipelineId);

  const getRuleName = (ruleId) => {
    const id = String(ruleId || "");
    const rule = dqCatalog
      .map(normalizeDqRule)
      .find((r) => [r.id, r.rule_id, r.rule_code, r.rule_name, r.name].filter(Boolean).map(String).includes(id));
    return rule?.name || FALLBACK_DQ_RULE_NAMES[id] || id;
  };

  useEffect(() => {
    if (dqCatalog.length > 0) return;

    let cancelled = false;
    const loadDqCatalog = async () => {
      dispatch(setDqCatalogStatus("loading"));
      try {
        const data = await fetchDqCatalog();
        if (cancelled) return;
        const rawRules = Array.isArray(data) ? data : (data.rules || []);
        dispatch(setDqCatalog(rawRules.map(normalizeDqRule)));
      } catch {
        if (!cancelled) {
          dispatch(setDqCatalogStatus("error"));
        }
      }
    };

    loadDqCatalog();
    return () => {
      cancelled = true;
    };
  }, [dispatch, dqCatalog.length]);

  useEffect(() => {
    if (!resumeDeploymentId) return undefined;

    let cancelled = false;
    const loadStatus = async () => {
      try {
        const data = await getDeploymentActivity(resumeDeploymentId);
        if (!cancelled) {
          setResumeStatus(data);
          setResumeError("");
        }
      } catch (e) {
        if (!cancelled) {
          setResumeError(e?.response?.data?.detail || e.message || "Failed to load deployment status");
        }
      }
    };

    loadStatus();
    const timer = setInterval(loadStatus, 5000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [resumeDeploymentId]);

  const recordDeployment = async ({ status, stage, pipelineId: nextPipelineId, details = {}, errorMessage, markEnded = false }) => {
    try {
      await updateDeploymentActivity(deploymentId, {
        status,
        stage,
        pipeline_id: nextPipelineId || null,
        pipeline_type: "batch",
        triggered_by: localStorage.getItem(STORAGE_KEYS.USER_EMAIL) || "admin",
        error_message: errorMessage || null,
        mark_ended: markEnded,
        details: {
          pipeline_type: "batch",
          pipeline_id: nextPipelineId || null,
          job_id: nextPipelineId || null,
          job_ids: nextPipelineId ? [nextPipelineId] : [],
          pipeline_name: conn?.name || "Batch job deployment",
          table_count: tables.length,
          connection_name: conn?.name,
          source_connection: buildSourceConnectionPayload(),
          env_id: settings.env_id || conn?.env_id || getCurrentEnvironmentId(),
          composer_dags_bucket: settings.composer_dags_bucket || null,
          ...details,
        },
      });
    } catch (e) {
      console.warn("Failed to record batch deployment activity", e);
    }
  };

  // Helper — find schema for a table name from the tablesMeta array
  const getTableSchema = (name) => {
    const t = tablesMeta.find((t) => (t.name || t) === name);
    return typeof t === "object" ? (t.schema || "public") : "public";
  };

  // Helper — get load type(s) for a table
  const getTableLoadType = (tableName) => {
    const perTableLoad = tableLoadTypes[tableName];
    if (Array.isArray(perTableLoad) && perTableLoad.length) {
      return perTableLoad.join(", ");
    }
    return perTableLoad || settings.load_type || "INCREMENTAL";
  };

  // Helper — get schedule for a table
  const getTableSchedule = (tableName) => {
    return tableCronSchedules[tableName] || settings.schedule || "0 2 * * *";
  };

  const getSelectedDestinationTarget = () => {
    const targetProject = settings.target_project || selectedDestination?.target_project || "";
    const targetRegion = settings.target_region || selectedDestination?.target_region || "asia-south1";
    if (!targetProject) {
      throw new Error("Select a BigQuery destination with a target_project before creating batch jobs.");
    }
    return { targetProject, targetRegion };
  };

  const getSchemaTarget = (schema) => {
    const destinationUsesSourceSchemas = settings.use_source_schema_names !== false;
    const schemaUsesSource = destinationUsesSourceSchemas || schemaUseSourceDatasets[schema] === true;
    const targetDataset = (schemaUsesSource ? schema : (schemaTargetDatasets[schema] || "")).trim();
    if (!targetDataset) {
      throw new Error(`Set a target dataset for source schema '${schema}' before creating batch jobs.`);
    }
    return {
      targetDataset,
      targetStagingDataset: `${targetDataset}_stg`,
    };
  };

  const buildSourceConnectionPayload = () => ({
    batch_connector_id: conn.batch_connector_id || conn.connection_id || null,
    destination_id: selectedDestination?.destination_id || conn.destination_id || null,
    mapping_config: {
      use_source_schema_names: settings.use_source_schema_names !== false,
      schema_evolution_mode:
        settings.schema_evolution_mode
        || (conn.batch_connector_type === "google_drive"
          ? "AUTO_OBJECTS_AND_COLUMNS"
          : conn.batch_connector_type === "google_sheets"
            ? "AUTO_COLUMNS_ONLY"
            : "FIXED"),
    },
  });

  const resolveBatchRuntimeSettingsForPayload = async (targetProject) => {
    let runtimeConfig = {};
    let platformConfig = {};

    try {
      runtimeConfig = configItemsToMap(await listControlPlaneRuntimeConfig());
    } catch (error) {
      console.warn("Batch runtime config lookup failed; backend will resolve defaults", error);
    }

    try {
      platformConfig = configItemsToMap(await listPlatformConfig());
    } catch (error) {
      console.warn("Platform config lookup failed; backend will resolve defaults", error);
    }

    return {
      service_account: firstConfigValue(settings.service_account, runtimeConfig.batch_service_account_email, platformConfig.batch_service_account_email) || null,
      temp_bucket: firstConfigValue(settings.temp_bucket, runtimeConfig.batch_temp_bucket, runtimeConfig.dataflow_staging_bucket, platformConfig.batch_temp_bucket, platformConfig.dataflow_staging_bucket) || null,
      dataflow_template_gcs_path: firstConfigValue(settings.dataflow_template_gcs_path, runtimeConfig.batch_dataflow_template_gcs_path, platformConfig.batch_dataflow_template_gcs_path) || null,
      subnetwork: firstConfigValue(settings.subnetwork, runtimeConfig.batch_subnetwork, platformConfig.batch_subnetwork) || null,
      machine_type: firstConfigValue(settings.machine_type, settings.dataflow_machine_type, runtimeConfig.batch_machine_type, platformConfig.batch_machine_type, "n2-standard-4"),
      num_workers: settings.num_workers || optionalInt(firstConfigValue(runtimeConfig.batch_num_workers, platformConfig.batch_num_workers), 2),
      max_workers: settings.max_workers || optionalInt(firstConfigValue(runtimeConfig.batch_max_workers, platformConfig.batch_max_workers), 10),
      small_table_threshold_bytes: settings.small_table_threshold_bytes || optionalInt(firstConfigValue(runtimeConfig.batch_small_table_threshold_bytes, platformConfig.batch_small_table_threshold_bytes), null),
      auto_downgrade_enabled: settings.auto_downgrade_enabled !== false,
      gcp_project_id: firstConfigValue(settings.gcp_project_id, runtimeConfig.target_project, platformConfig.target_project, targetProject),
      composer_dags_bucket: firstConfigValue(settings.composer_dags_bucket, runtimeConfig.composer_dags_bucket, platformConfig.composer_dags_bucket) || null,
    };
  };

  const toBqColumns = (tableName) => {
    const meta = colMeta[tableName] || {};
    const rawColumns = allColumns[tableName] || [];
    return rawColumns.map((column) => {
      const columnName = typeof column === "string" ? column : (column.column_name || column.name);
      return {
        column_name: columnName,
        target_data_type: (
          (meta.dest_type || {})[columnName]
          || (typeof column === "object" ? (column.target_data_type || column.data_type) : null)
          || "STRING"
        ),
      };
    });
  };

  // Helper — detect if table has changes (column metadata, filters, or DQ rules configured)
  const hasTableChanges = (tableName) => {
    const meta = colMeta[tableName] || {};
    const filter = filters[tableName];
    const rules = tableDqRules[tableName] || [];
    const rowDqRules = Object.values(meta?.row_dq || {}).flat();
    
    // Check if any configuration exists
    return (
      (meta.pk && meta.pk.length > 0) ||
      meta.partition_key ||
      meta.watermark ||
      filter ||
      rules.length > 0 ||
      rowDqRules.length > 0
    );
  };

  // Determine which tables to show
  const tablesToShow = useMemo(() => {
    // Check if any table has changes
    const anyChanges = tables.some(hasTableChanges);
    
    // If no changes detected, show all tables (first time)
    if (!anyChanges) {
      return tables;
    }
    
    // Otherwise, show only tables with changes
    return tables.filter(hasTableChanges);
  }, [tables, colMeta, filters, tableDqRules]);

  // ── Compute dynamic job-level defaults from schema settings ──────────────
  useEffect(() => {
    // Get all unique schemas from selected tables
    const schemas = [...new Set(tables.map(getTableSchema))];
    
    // Compute most common load_type from schema/table settings
    const loadTypeCounts = {};
    schemas.forEach(schema => {
      // Check schema-level settings first, then fall back to table-level
      const schemaTypes = schemaLoadTypes[schema];
      if (schemaTypes && schemaTypes.length > 0) {
        schemaTypes.forEach(lt => {
          loadTypeCounts[lt] = (loadTypeCounts[lt] || 0) + 1;
        });
      }
    });
    
    // Also check table-level overrides
    tables.forEach(tableName => {
      const tableTypes = tableLoadTypes[tableName];
      if (tableTypes && tableTypes.length > 0) {
        tableTypes.forEach(lt => {
          loadTypeCounts[lt] = (loadTypeCounts[lt] || 0) + 1;
        });
      }
    });
    
    const mostCommonLoadType = Object.keys(loadTypeCounts).length > 0
      ? Object.keys(loadTypeCounts).reduce((a, b) => 
          loadTypeCounts[a] > loadTypeCounts[b] ? a : b
        )
      : "INCREMENTAL";

    // Compute most common scd_type from schema/table settings
    const scdTypeCounts = {};
    schemas.forEach(schema => {
      const scdType = schemaScdTypes[schema];
      if (scdType !== undefined) {
        scdTypeCounts[scdType] = (scdTypeCounts[scdType] || 0) + 1;
      }
    });
    
    tables.forEach(tableName => {
      const scdType = tableScdTypes[tableName];
      if (scdType !== undefined) {
        scdTypeCounts[scdType] = (scdTypeCounts[scdType] || 0) + 1;
      }
    });
    
    const mostCommonScdType = Object.keys(scdTypeCounts).length > 0
      ? parseInt(Object.keys(scdTypeCounts).reduce((a, b) => 
          scdTypeCounts[a] > scdTypeCounts[b] ? a : b
        ))
      : 1;

    // Compute most common schedule from schema/table settings
    const scheduleCounts = {};
    schemas.forEach(schema => {
      const schedule = schemaCronSchedules[schema];
      if (schedule) {
        scheduleCounts[schedule] = (scheduleCounts[schedule] || 0) + 1;
      }
    });
    
    tables.forEach(tableName => {
      const schedule = tableCronSchedules[tableName];
      if (schedule) {
        scheduleCounts[schedule] = (scheduleCounts[schedule] || 0) + 1;
      }
    });
    
    const mostCommonSchedule = Object.keys(scheduleCounts).length > 0
      ? Object.keys(scheduleCounts).reduce((a, b) => 
          scheduleCounts[a] > scheduleCounts[b] ? a : b
        )
      : "0 2 * * *";

    // Update jobSettings with computed values
    dispatch(updateJobSettings({
      load_type: mostCommonLoadType,
      scd_type: mostCommonScdType,
      schedule: mostCommonSchedule,
    }));
  }, [tables, schemaLoadTypes, tableLoadTypes, schemaScdTypes, tableScdTypes, schemaCronSchedules, tableCronSchedules, dispatch]);

  // Build one or more table payload entries for the session-based API
  const buildSessionTablePayloads = (tableName) => {
    const schema      = getTableSchema(tableName);
    const meta        = colMeta[tableName] || {};
    const { targetProject, targetRegion } = getSelectedDestinationTarget();
    const { targetDataset, targetStagingDataset } = getSchemaTarget(schema);

    // Per-table overrides — fall back to global job settings
    const perTableLoad = tableLoadTypes[tableName];
    const activeLoadTypes = Array.isArray(perTableLoad) && perTableLoad.length
      ? perTableLoad
      : [perTableLoad || settings.load_type];
    const perTableScd  = tableScdTypes[tableName];
    const scdType      = `SCD${perTableScd ?? settings.scd_type}`;
    const schedule     = tableCronSchedules[tableName] || settings.schedule || null;

    return activeLoadTypes.map((rawLoadType) => {
      const loadType = (rawLoadType || settings.load_type).toUpperCase();
      return {
        env_id:                   settings.env_id || conn.env_id || getCurrentEnvironmentId(),
        connection_id:            conn.connection_id || null,
        connection_name:          conn.name,
        source_schema:            schema,
        source_table:             tableName,
        source_query_override:    null,
        target_project:           targetProject,
        target_region:            targetRegion,
        target_dataset:           targetDataset,
        target_table:             tableName,
        target_staging_dataset:   targetStagingDataset,
        target_staging_table:     `${tableName}_stg`,
        load_type:                loadType,
        schedule:                 schedule,
        scd_type:                 scdType,
        merge_key:                (meta.pk || []).join(",") || null,
        incremental_column:       meta.watermark || null,
        incremental_bq_aggr:      meta.watermark ? `MAX(${meta.watermark})` : null,
        incremental_default:      "1970-01-01 00:00:00",
        scd2_effective_from_col:  null,
        scd2_effective_to_col:    null,
        scd2_is_current_col:      null,
        scd2_is_active_col:       null,
        filter_condition:         filters[tableName] || null,
        expected_data_size:       tableExpectedDataSizes[tableName] || "large",
        num_workers_override:     null,
        machine_type_override:    null,
        service_account:          settings.service_account || null,
        temp_bucket:              settings.temp_bucket || null,
        dataflow_template_gcs_path: settings.dataflow_template_gcs_path || null,
        subnetwork:               settings.subnetwork || null,
        machine_type:             settings.machine_type || settings.dataflow_machine_type || "n2-standard-4",
        num_workers:              settings.num_workers || 2,
        max_workers:              settings.max_workers || 10,
        small_table_threshold_bytes: null,
        auto_downgrade_enabled:   settings.auto_downgrade_enabled !== false,
        selected:                 true,
        // columns: removed - will be saved separately via /batch/table-configs/columns
      };
    });
  };

  // Build column configurations for the bulk columns API
  const buildColumnPayloads = (sessionRes) => {
    const columnTables = [];
    
    tables.forEach((tableName) => {
      const meta = colMeta[tableName] || {};
      const rawColumns = allColumns[tableName] || [];
      
      if (rawColumns.length === 0) return; // Skip tables without columns
      
      // Find the table config ID from session response table_assignments
      const tableAssignment = sessionRes.table_assignments?.find(ta => ta.source_table === tableName);
      
      if (!tableAssignment?.table_config_id) return; // Skip if no table config found
      
      const columns = rawColumns.map((c, i) => {
        const name = typeof c === "string" ? c : (c.column_name || c.name);
        return {
          column_name: name,
          target_data_type: (meta.dest_type || {})[name] || (typeof c === "object" ? (c.data_type || c.target_data_type || "STRING") : "STRING"),
          is_primary_key: (meta.pk || []).includes(name),
          is_nullable: typeof c === "object" ? !!c.nullable : true,
          is_incremental_col: meta.watermark === name,
          is_partition_key: meta.partition_key === name,
          is_active: true,
          include: true,
          source_cast_expr: typeof c === "object" ? (c.source_cast_expr || null) : null,
          column_order: typeof c === "object" ? (c.column_order || i + 1) : i + 1,
        };
      });
      
      columnTables.push({
        table_config_id: tableAssignment.table_config_id,
        columns: columns,
      });
    });
    
    return { tables: columnTables };
  };

  // ── Session-based save handler (3-step process) ──────────────────────────────
  const handleSaveDeploy = async () => {
    // ─── Step 1: Create Jobs & Sync Tables ────────────────────────────────
    dispatch(setConfirmStep(1));
    dispatch(setConfirmStatus({ status: "loading", message: "Creating batch jobs and syncing tables…" }));
    await recordDeployment({
      status: "RUNNING",
      stage: "BATCH_JOB_CREATING",
      details: { message: "Creating batch jobs and syncing tables" },
    });
    
    let sessionRes = null;
    let jobResults = [];
    let currentJobId = null;
    let currentDagPrefix = null;
    let targetProject = "";

    try {
      targetProject = getSelectedDestinationTarget().targetProject;
      const runtimeSettings = await resolveBatchRuntimeSettingsForPayload(targetProject);
      const tablePayloads = tables.flatMap(buildSessionTablePayloads);
      
      const sessionPayload = {
        source_connection:         buildSourceConnectionPayload(),
        tables:                    tablePayloads.map(({ target_region, ...table }) => table),
        service_account:           runtimeSettings.service_account,
        temp_bucket:               runtimeSettings.temp_bucket,
        dataflow_template_gcs_path: runtimeSettings.dataflow_template_gcs_path,
        subnetwork:                runtimeSettings.subnetwork,
        machine_type:              runtimeSettings.machine_type,
        num_workers:               runtimeSettings.num_workers,
        max_workers:               runtimeSettings.max_workers,
        small_table_threshold_bytes: runtimeSettings.small_table_threshold_bytes,
        auto_downgrade_enabled:    runtimeSettings.auto_downgrade_enabled,
        gcp_project_id:            runtimeSettings.gcp_project_id,
        composer_dags_bucket:      runtimeSettings.composer_dags_bucket,
      };

      sessionRes = await createBatchJobSession(sessionPayload);
      jobResults = sessionRes.jobs || [];
      
      // Use the first job's ID and prefix (all tables in same connection should share job)
      if (jobResults.length > 0) {
        currentJobId = jobResults[0].job_id;
        currentDagPrefix = jobResults[0].derived_dag_id_prefix;
        dispatch(setJobId({ job_id: currentJobId, derived_dag_id_prefix: currentDagPrefix }));
        await recordDeployment({
          status: "RUNNING",
          stage: "BATCH_JOB_CREATED",
          pipelineId: currentJobId,
          details: {
            message: "Batch jobs created and tables synced",
            job_ids: jobResults.map((job) => job.job_id),
            dag_id_prefix: currentDagPrefix,
            created_jobs: sessionRes.created_jobs,
            reused_jobs: sessionRes.reused_jobs,
            added_tables: sessionRes.added_tables,
            moved_tables: sessionRes.moved_tables,
          },
        });
      }

      dispatch(setConfirmStatus({ 
        status: "success", 
        message: `${sessionRes.created_jobs} job(s) created, ${sessionRes.reused_jobs} reused. ${sessionRes.added_tables} table(s) added, ${sessionRes.moved_tables} moved.` 
      }));
      dispatch(setConfirmStep(2));
    } catch (e) {
      const message = e?.response?.data?.detail || e.message;
      dispatch(setConfirmStatus({ status: "error", message }));
      await recordDeployment({
        status: "FAILED",
        stage: "BATCH_JOB_CREATING",
        details: { error: message },
        errorMessage: message,
        markEnded: true,
      });
      return;
    }

    // ─── Step 2: Save Column Configurations ───────────────────────────────
    dispatch(setConfirmStep(2));
    dispatch(setColumnsSaveStatus({ status: "loading", message: "Saving column configurations…" }));
    await recordDeployment({
      status: "RUNNING",
      stage: "COLUMNS_SAVING",
      pipelineId: currentJobId,
      details: { message: "Saving column configurations", job_ids: jobResults.map((job) => job.job_id) },
    });
    
    try {
      const columnPayload = buildColumnPayloads(sessionRes);
      
      if (columnPayload.tables.length > 0) {
        const columnsRes = await saveBatchTableColumnsBlk(columnPayload);
        dispatch(setColumnsSaveStatus({ 
          status: "success", 
          message: `${columnsRes.saved_columns} columns saved across ${columnsRes.saved_tables} tables.` 
        }));
      } else {
        dispatch(setColumnsSaveStatus({ 
          status: "success", 
          message: "No column configurations to save." 
        }));
      }
      
      dispatch(setConfirmStep(3));
    } catch (e) {
      const message = e?.response?.data?.detail || e.message;
      dispatch(setColumnsSaveStatus({ status: "error", message }));
      await recordDeployment({
        status: "FAILED",
        stage: "COLUMNS_SAVING",
        pipelineId: currentJobId,
        details: { error: message, job_ids: jobResults.map((job) => job.job_id) },
        errorMessage: message,
        markEnded: true,
      });
      return;
    }

    // ─── Step 3: Ensure BQ tables, then Generate & Deploy DAGs ───────────
    dispatch(setConfirmStep(3));
    dispatch(setDagGenStatus({ status: "loading", message: "Ensuring BigQuery destination and staging tables…" }));
    await recordDeployment({
      status: "RUNNING",
      stage: "BQ_TABLES_ENSURING",
      pipelineId: currentJobId,
      details: { message: "Ensuring BigQuery destination and staging tables", job_ids: jobResults.map((job) => job.job_id) },
    });
    try {
      const tablePayloads = tables.flatMap(buildSessionTablePayloads);
      for (const table of tablePayloads) {
        const columns = toBqColumns(table.source_table);
        if (!columns.length) {
          throw new Error(`No column metadata found for ${table.source_schema}.${table.source_table}. Discover columns before saving.`);
        }
        await ensureBqTables({
          target_project: table.target_project,
          target_region: table.target_region,
          target_dataset: table.target_dataset,
          target_table: table.target_table,
          target_staging_dataset: table.target_staging_dataset,
          target_staging_table: table.target_staging_table,
          load_type: table.load_type,
          scd_type: table.scd_type || "SCD1",
          columns,
        });
      }

      dispatch(setDagGenStatus({ status: "loading", message: "Generating and deploying DAGs…" }));
      const deploy = true;
      await recordDeployment({
        status: "RUNNING",
        stage: "DAGS_DEPLOYING",
        pipelineId: currentJobId,
        details: { message: "Generating and deploying DAGs", job_ids: jobResults.map((job) => job.job_id) },
      });
      
      // Generate DAGs for all jobs created/updated
      const dagPromises = jobResults.map(job => 
        generateDags({
          job_id:               job.job_id,
          deploy,
          gcp_project_id:       settings.gcp_project_id || targetProject || null,
          composer_dags_bucket: settings.composer_dags_bucket || null,
        })
      );

      const dagResults = await Promise.all(dagPromises);
      const allDagIds = dagResults.flatMap(r => r.dag_ids || []);
      const allOk = dagResults.every(r => r.ok);
      const errors = dagResults.flatMap(r => r.errors || []);
      if (!allOk) {
        throw new Error(errors[0] || "DAG generation failed.");
      }

      dispatch(setDagGenStatus({
        status: "success",
        message: `${allDagIds.length} DAG(s) generated${deploy ? " and deployed" : ""}.`,
        dag_ids: allDagIds,
      }));
      await recordDeployment({
        status: "SUCCEEDED",
        stage: "COMPLETED",
        pipelineId: currentJobId,
        details: {
          message: "Batch pipeline deployment completed",
          job_ids: jobResults.map((job) => job.job_id),
          dag_ids: allDagIds,
          dags_deployed: dagResults.some((r) => r.deployed),
          composer_dags_bucket: settings.composer_dags_bucket || null,
        },
        markEnded: true,
      });
    } catch (e) {
      const message = e?.response?.data?.detail || e.message;
      dispatch(setDagGenStatus({ status: "error", message }));
      await recordDeployment({
        status: "FAILED",
        stage: "DAGS_DEPLOYING",
        pipelineId: currentJobId,
        details: { error: message, job_ids: jobResults.map((job) => job.job_id) },
        errorMessage: message,
        markEnded: true,
      });
    }
  };

  if (resumeDeploymentId) {
    const details = resumeStatus?.details || {};
    const status = resumeStatus?.status || "UNKNOWN";
    const stage = resumeStatus?.stage || "UNKNOWN";
    const targetJobId = resumeJobId || details.job_id || details.pipeline_id || resumeStatus?.pipeline_id;
    const isRunning = String(status).toUpperCase() === "RUNNING";

    return (
      <div className="batch-wizard">
        <BatchStepBar currentStep="confirm" />
        <div className="batch-page-header">
          <h2 className="batch-page-title">Batch Deployment Status</h2>
          <p className="batch-page-subtitle">Deployment activity for batch job creation and DAG deployment.</p>
        </div>
        <div className="batch-card" style={{ padding: "1.5rem" }}>
          {resumeError ? (
            <div className="batch-status error">{resumeError}</div>
          ) : !resumeStatus ? (
            <div className="batch-status info"><span className="batch-spinner" /> Loading deployment status…</div>
          ) : (
            <>
              <div className={`batch-status ${status === "FAILED" ? "error" : "info"}`}>
                {isRunning && <span className="batch-spinner" />} {status} · {stage}
              </div>
              <div className="batch-review-grid" style={{ marginTop: "1rem" }}>
                <KV label="Deployment ID" value={resumeDeploymentId} />
                <KV label="Job ID" value={targetJobId} />
                <KV label="Connection" value={details.connection_name || details.pipeline_name} />
                <KV label="Tables" value={details.table_count ? `${details.table_count}` : ""} />
                <KV label="Composer Bucket" value={details.composer_dags_bucket} />
              </div>
              {Array.isArray(details.dag_ids) && details.dag_ids.length > 0 && (
                <div style={{ marginTop: "1rem" }}>
                  <div className="batch-review-label">DAG IDs</div>
                  <div style={{ display: "flex", flexWrap: "wrap", gap: 6, marginTop: 6 }}>
                    {details.dag_ids.map((id) => <span key={id} className="batch-tag green">{id}</span>)}
                  </div>
                </div>
              )}
              {(details.error || resumeStatus.error_message) && (
                <div className="batch-status error" style={{ marginTop: "1rem" }}>
                  {details.error || resumeStatus.error_message}
                </div>
              )}
            </>
          )}
          <div className="batch-actions" style={{ marginTop: "1.25rem" }}>
            <AppButton variant="ghost" onClick={() => navigate(ROUTES.DEPLOY)}>
              ← Deployments
            </AppButton>
            {targetJobId && (
              <AppButton variant="primary" onClick={() => navigate(`${ROUTES.BATCH_JOBS}/${targetJobId}`)}>
                View Job
              </AppButton>
            )}
          </div>
        </div>
      </div>
    );
  }

  // ── Success screen ────────────────────────────────────────────────────────
  const allDone = confirmStep === 3 && dagGenStatus === "success";

  if (allDone) {
    return (
      <div className="batch-wizard">
        <BatchStepBar currentStep="confirm" />
        <div className="batch-card">
          <div className="batch-success-state">
            <div className="batch-success-icon">🎉</div>
            <div className="batch-success-title">Batch Pipeline Created!</div>
            <div className="batch-success-sub">
              DAGs have been generated{settings.composer_dags_bucket ? " and deployed to Composer" : " locally"}.
            </div>

            {/* Job metadata */}
            <div style={{ display: "flex", gap: "2rem", flexWrap: "wrap", margin: "0.75rem 0" }}>
              {jobId && (
                <div>
                  <div style={{ fontSize: "0.72rem", color: "rgba(255,255,255,0.4)", marginBottom: 2 }}>Job ID</div>
                  <code style={{ fontSize: "0.78rem", color: "#4a90e2" }}>{jobId}</code>
                </div>
              )}
              {dagIdPrefix && (
                <div>
                  <div style={{ fontSize: "0.72rem", color: "rgba(255,255,255,0.4)", marginBottom: 2 }}>DAG Prefix</div>
                  <code style={{ fontSize: "0.78rem", color: "#34a853" }}>{dagIdPrefix}</code>
                </div>
              )}
            </div>

            {/* DAG IDs */}
            {dagIds.length > 0 && (
              <div style={{ textAlign: "left", width: "100%" }}>
                <div style={{ fontSize: "0.8rem", color: "rgba(255,255,255,0.45)", marginBottom: "0.4rem" }}>Generated DAGs:</div>
                <div style={{ display: "flex", flexDirection: "column", gap: "0.3rem" }}>
                  {dagIds.map((id, i) => (
                    <div key={i} style={{
                      fontFamily: "monospace", fontSize: "0.82rem", color: "#1a73e8",
                      background: "rgba(26,115,232,0.08)", padding: "0.3rem 0.6rem",
                      borderRadius: 6, border: "1px solid rgba(26,115,232,0.2)",
                    }}>
                      {id}
                    </div>
                  ))}
                </div>
              </div>
            )}

            <div style={{ display: "flex", gap: "0.75rem" }}>
              <AppButton
                variant="primary"
                onClick={() => { dispatch(resetBatch()); navigate(ROUTES.DASHBOARD); }}
              >
                🏠 Go to Dashboard
              </AppButton>
              <AppButton
                variant="secondary"
                onClick={() => { dispatch(resetBatch()); navigate(ROUTES.BATCH_SOURCE); }}
              >
                + New Batch Pipeline
              </AppButton>
            </div>
          </div>
        </div>
      </div>
    );
  }

  // ── Review screen ─────────────────────────────────────────────────────────
  const isSaving = confirmStep > 0 && !allDone;
  const hasError = (confirmStatus === "error") || (columnsStatus === "error") || (dagGenStatus === "error");

  return (
    <div className="batch-wizard">
      <BatchStepBar currentStep="confirm" />

      <div className="batch-page-header">
        <h2 className="batch-page-title">🚀 Review & Deploy</h2>
        <p className="batch-page-subtitle">
          Review your configuration before saving and deploying the pipeline DAGs.
        </p>
      </div>

      {/* 2-Step progress bar (visible while saving) */}
      {isSaving && (
        <SaveProgress
          currentStep={confirmStep}
          confirmStatus={confirmStatus}
          columnsStatus={columnsStatus}
          dagGenStatus={dagGenStatus}
        />
      )}

      {/* Step status messages */}
      {isSaving && (
        <div style={{ display: "flex", flexDirection: "column", gap: "0.4rem", marginBottom: "1rem" }}>
          {confirmStep >= 1 && (
            <div className={`batch-status ${confirmStatus === "error" ? "error" : confirmStatus === "success" ? "" : "info"}`}
              style={{ fontSize: "0.82rem" }}>
              {confirmStep === 1 && confirmStatus === "loading" ? <><span className="batch-spinner" /> Creating jobs and syncing tables…</> :
               confirmStatus === "error" ? `❌ Step 1: ${confirmMsg}` :
               confirmStep >= 2 ? `✓ Jobs created and tables synced — ${jobId?.slice(0, 8)}…` : `⏳ ${confirmMsg}`}
            </div>
          )}
          {confirmStep >= 2 && (
            <div className={`batch-status ${columnsStatus === "error" ? "error" : columnsStatus === "success" ? "" : "info"}`}
              style={{ fontSize: "0.82rem" }}>
              {confirmStep === 2 && columnsStatus === "loading" ? <><span className="batch-spinner" /> Saving column configurations…</> :
               columnsStatus === "error" ? `❌ Step 2: ${columnsMsg}` :
               confirmStep >= 3 ? `✓ Column configurations saved` : `⏳ ${columnsMsg}`}
            </div>
          )}
          {confirmStep >= 3 && (
            <div className={`batch-status ${dagGenStatus === "error" ? "error" : "info"}`}
              style={{ fontSize: "0.82rem" }}>
              {dagGenStatus === "loading"
                ? <><span className="batch-spinner" /> Generating DAGs…</>
                : dagGenStatus === "error"
                  ? `❌ DAG generation failed: ${dagGenMsg}`
                  : `✓ ${dagGenMsg}`}
            </div>
          )}
        </div>
      )}

      {/* Review sections — hidden while saving to keep focus on progress */}
      {!isSaving && (
        <>
          {/* Connection */}
          <Section title="🔌 Source Connection">
            <div className="batch-review-grid">
              <KV label="Host"     value={conn.hostname} />
              <KV label="Port"     value={conn.port} />
              <KV label="Database" value={conn.database} />
              <KV label="Username" value={conn.username} />
            </div>
          </Section>

          <Section title="Runtime Routing">
            <label style={{ display: "flex", alignItems: "center", gap: "0.5rem", fontSize: "0.9rem" }}>
              <input
                type="checkbox"
                checked={settings.auto_downgrade_enabled !== false}
                onChange={(e) => dispatch(updateJobSettings({ auto_downgrade_enabled: e.target.checked }))}
              />
              Auto downgrade large tables to small path
            </label>
          </Section>

          {/* Per-table details */}
          {tablesToShow.length === 0 ? (
            <Section title="📋 Tables">
              <div style={{ textAlign: "center", padding: "2rem", color: "rgba(255,255,255,0.4)" }}>
                <p>No tables with configuration changes to display.</p>
                <p style={{ fontSize: "0.85rem", marginTop: "0.5rem" }}>
                  Configure columns, filters, or DQ rules to see table details here.
                </p>
              </div>
            </Section>
          ) : (
            tablesToShow.map((t) => {
            const meta   = colMeta[t] || {};
            const filter = filters[t];
            const rules  = Array.from(new Set([
              ...(tableDqRules[t] || []),
              ...Object.values(meta?.row_dq || {}).flat()
            ]));
            const colCount = (allColumns[t] || []).length;
            return (
              <Section key={t} title={`📋 ${t}`}>
                <div className="batch-review-grid" style={{ marginBottom: "0.75rem" }}>
                  <KV label="Load Type" value={getTableLoadType(t)} />
                  <KV label="Schedule" value={getTableSchedule(t)} />
                  <div className="batch-review-kv">
                    <span className="batch-review-label">Primary Keys</span>
                    <div style={{ display: "flex", flexWrap: "wrap", gap: 4, marginTop: 2 }}>
                      {meta.pk?.length
                        ? meta.pk.map((c) => <span key={c} className="batch-tag">{c}</span>)
                        : <em style={{ color: "rgba(255,255,255,0.25)", fontSize: "0.85rem" }}>None set</em>}
                    </div>
                  </div>
                  <KV label="Partition Key" value={meta.partition_key} />
                  <KV label="Watermark"     value={meta.watermark} />
                  <KV
                    label="Runtime"
                    value={(tableExpectedDataSizes[t] || "large") === "small" ? "Small - Cloud Function" : "Large - Dataflow"}
                  />
                  <KV label="Columns"       value={colCount ? `${colCount} columns configured` : "—"} />
                </div>
                {filter && (
                  <div style={{ marginBottom: "0.5rem" }}>
                    <div className="batch-review-label">Filter Condition</div>
                    <code style={{ fontSize: "0.8rem", color: "#4a90e2", background: "rgba(26,115,232,0.08)", padding: "0.2rem 0.4rem", borderRadius: 4 }}>
                      WHERE {filter}
                    </code>
                  </div>
                )}
                {rules.length > 0 && (
                  <div>
                    <div className="batch-review-label">DQ Rules</div>
                    <div style={{ display: "flex", flexWrap: "wrap", gap: 4, marginTop: 2 }}>
                      {rules.map((id) => <span key={id} className="batch-tag green">{getRuleName(id)}</span>)}
                    </div>
                  </div>
                )}
              </Section>
            );
          })
          )}
        </>
      )}

      {/* Error retry hint */}
      {hasError && (
        <div className="batch-status error">
          ❌ One or more steps failed. Review the errors above and try again.
        </div>
      )}

      {/* Actions */}
      <div className="batch-actions">
        <AppButton
          variant="ghost"
          disabled={isSaving}
          onClick={() => navigate(ROUTES.BATCH_COLUMNS)}
        >
          ← Back
        </AppButton>
        <AppButton
          variant="primary"
          disabled={isSaving}
          onClick={handleSaveDeploy}
          style={{ minWidth: 200 }}
        >
          {isSaving
            ? <><span className="batch-spinner" /> Saving…</>
            : hasError
              ? "🔄 Retry Save & Deploy"
              : "💾 Save & Deploy DAGs"}
        </AppButton>
      </div>
    </div>
  );
};

export default BatchConfirmPage;
