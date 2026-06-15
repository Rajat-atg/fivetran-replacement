import { useEffect, useState, useRef } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import {
  setColumns,
  setColumnsStatus,
  toggleColumnPk,
  toggleColumnNotNull,
  setPartitionKey,
  setWatermarkColumn,
  setDestinationType,
  toggleRowDqRule,
  toggleTableDqRule,
  setDqCatalog,
  setDqCatalogStatus,
  setRowDqRuleConfig,
  setTableDqRuleConfig,
  setValidateConfigStatus,
  setEnsureBqStatus,
  setStep,
  setTableExpectedDataSize,
} from "../batchPipelineSlice";
import {
  selectBatchConnection,
  selectSelectedTables,
  selectColumns,
  selectColumnsStatus,
  selectColumnMeta,
  selectValidateConfigStatus,
  selectValidateConfigMsg,
  selectEnsureBqStatus,
  selectJobSettings,
  selectDqCatalog,
  selectDqCatalogStatus,
  selectTableDqRules,
  selectRowDqRuleConfigs,
  selectTableDqRuleConfigs,
  selectTables,
  selectJobId,
  selectTableFilters,
  selectTableLoadTypes,
  selectTableScdTypes,
  selectSelectedDestination,
  selectSchemaTargetDatasets,
  selectSchemaUseSourceDatasets,
  selectTableExpectedDataSizes,
} from "@/store/selectors";
import {
  discoverColumns,
  parseDdl,
  validateTableConfig,
  ensureBqTables,
  fetchDqCatalog,
} from "@/services/batchApi";
import { AppButton } from "@/components/ui";
import BatchStepBar from "../components/BatchStepBar";
import BatchFilterDrawer from "../components/BatchFilterDrawer";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import "./BatchColumnsPage.css";

const FALLBACK_CATALOG = [
  {
    id: "00000000-0000-0000-0000-000000000001",
    rule_code: "Not Null",
    name: "Not Null",
    description: "Fails if the target column contains any NULL values.",
    job_type: "both",
    config_schema: { type: "object", properties: {}, additionalProperties: false },
  },
  {
    id: "00000000-0000-0000-0000-000000000002",
    rule_code: "Range Check",
    name: "Range Check",
    description: "Fails if the target column value falls outside [min, max].",
    job_type: "both",
    config_schema: {
      type: "object",
      required: ["min", "max"],
      properties: { max: { type: "number" }, min: { type: "number" } },
    },
  },
  {
    id: "00000000-0000-0000-0000-000000000003",
    rule_code: "Regex Match",
    name: "Regex Match",
    description: "Fails if the target column value does not match the given regex pattern.",
    job_type: "both",
    config_schema: {
      type: "object",
      required: ["pattern"],
      properties: { pattern: { type: "string" } },
    },
  },
  {
    id: "00000000-0000-0000-0000-000000000004",
    rule_code: "Uniqueness",
    name: "Uniqueness",
    description: "Fails if the target column contains duplicate values within the loaded batch.",
    job_type: "batch",
    config_schema: { type: "object", properties: {}, additionalProperties: false },
  },
  {
    id: "00000000-0000-0000-0000-000000000005",
    rule_code: "Row Count",
    name: "Row Count",
    description: "Fails if the number of rows loaded falls below min_rows.",
    job_type: "batch",
    config_schema: {
      type: "object",
      required: ["min_rows"],
      properties: { min_rows: { type: "integer", minimum: 0 } },
    },
  },
  {
    id: "00000000-0000-0000-0000-000000000006",
    rule_code: "Custom SQL",
    name: "Custom Sql",
    description: "Runs a user-supplied SQL expression that must return zero failing rows.",
    job_type: "both",
    config_schema: {
      type: "object",
      required: ["sql"],
      properties: { sql: { type: "string" } },
    },
  },
];

// Quick regex presets for Regex Match rule
const REGEX_PRESETS = [
  { label: "UUID",         value: "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$" },
  { label: "Email",        value: "^[^@]+@[^@]+\\.[^@]+$" },
  { label: "Numeric only", value: "^[0-9]+$" },
  { label: "Alpha only",   value: "^[a-zA-Z]+$" },
];

const BQ_TYPES = [
  "STRING", "INT64", "FLOAT64", "NUMERIC", "BIGNUMERIC",
  "BOOL", "TIMESTAMP", "DATE", "TIME", "DATETIME",
  "GEOGRAPHY", "BYTES"
];

const mapSourceToBqType = (sourceType) => {
  if (!sourceType || typeof sourceType !== "string" || sourceType === "—") return sourceType;
  const upper = sourceType.toUpperCase();
  
  // Integer types
  if (upper.includes("BIGINT") || upper.includes("INTEGER") || upper === "INT" || upper.startsWith("INT(")) {
    return "INT64";
  }
  // String types
  if (upper.includes("VARCHAR") || upper.includes("TEXT") || upper.includes("CHAR")) {
    return "STRING";
  }
  // Decimal / Numeric
  if (upper.includes("DECIMAL") || upper.includes("NUMERIC")) {
    return "NUMERIC";
  }
  // Float
  if (upper.includes("FLOAT") || upper.includes("DOUBLE") || upper.includes("REAL")) {
    return "FLOAT64";
  }
  // Boolean
  if (upper.includes("BOOLEAN") || upper.includes("TINYINT(1)")) {
    return "BOOL";
  }
  // Date/Time
  if (upper.includes("TIMESTAMP")) return "TIMESTAMP";
  if (upper.includes("DATE")) return "DATE";
  
  return sourceType;
};

const getCompatibleBqTypes = (sourceType) => {
  if (!sourceType || typeof sourceType !== "string" || sourceType === "—") return BQ_TYPES;
  const upper = sourceType.toUpperCase();

  if (upper.includes("BIGINT") || upper.includes("INTEGER") || upper === "INT" || upper.startsWith("INT(")) {
    return ["INT64", "STRING"];
  }
  if (upper.includes("VARCHAR") || upper.includes("TEXT") || upper.includes("CHAR") || upper.includes("UUID") || upper.includes("JSON")) {
    return ["STRING"];
  }
  if (upper.includes("DECIMAL") || upper.includes("NUMERIC")) {
    return ["NUMERIC", "BIGNUMERIC", "FLOAT64", "STRING"];
  }
  if (upper.includes("FLOAT") || upper.includes("DOUBLE") || upper.includes("REAL")) {
    return ["FLOAT64", "NUMERIC", "STRING"];
  }
  if (upper.includes("BOOLEAN") || upper.includes("TINYINT(1)")) {
    return ["BOOL", "STRING"];
  }
  if (upper.includes("TIMESTAMP") || upper.includes("DATETIME") || upper.includes("DATE") || upper.includes("TIME")) {
    return ["TIMESTAMP", "DATETIME", "DATE", "TIME", "STRING"];
  }
  return BQ_TYPES;
};

const BatchColumnsPage = () => {
  const dispatch         = useDispatch();
  const navigate         = useNavigate();
  const conn             = useSelector(selectBatchConnection);
  const selectedTables   = useSelector(selectSelectedTables);
  const allColumns       = useSelector(selectColumns);
  const allColumnsStatus = useSelector(selectColumnsStatus);
  const columnMeta       = useSelector(selectColumnMeta);
  const valConfigStatus  = useSelector(selectValidateConfigStatus);
  const valConfigMsg     = useSelector(selectValidateConfigMsg);
  const ensureBqStatus   = useSelector(selectEnsureBqStatus);
  const jobSettings      = useSelector(selectJobSettings);
  const dqCatalog        = useSelector(selectDqCatalog);
  const dqCatalogStatus  = useSelector(selectDqCatalogStatus);
  const tableDqRules     = useSelector(selectTableDqRules);
  const allTables        = useSelector(selectTables);
  const jobId            = useSelector(selectJobId);
  const tableLoadTypes   = useSelector(selectTableLoadTypes);
  const tableScdTypes    = useSelector(selectTableScdTypes);
  const selectedDestination = useSelector(selectSelectedDestination);
  const schemaTargetDatasets = useSelector(selectSchemaTargetDatasets);
  const schemaUseSourceDatasets = useSelector(selectSchemaUseSourceDatasets);

  const [activeTab, setActiveTab]   = useState(selectedTables[0] || "");
  const [ddlMode, setDdlMode]       = useState({});  // { tableName: true }
  const [ddlText, setDdlText]       = useState({});  // { tableName: "" }
  const [ddlLoading, setDdlLoading] = useState({});  // { tableName: bool }
  const [tableDqModal, setTableDqModal] = useState(false);
  const [rowDqModal, setRowDqModal]     = useState(null); // null or colName
  // Local config state for rules that need it: { ruleId: { field: value } }
  const [localRuleConfigs, setLocalRuleConfigs] = useState({});
  // Which rule's config panel is expanded
  const [expandedRuleConfig, setExpandedRuleConfig] = useState(null);
  // Failure action + apply-to per active rule: { ruleId: { failureAction, applyTo } }
  const [ruleOptions, setRuleOptions] = useState({});

  const [filterDrawerOpen, setFilterDrawerOpen] = useState(false);
  
  // Track if we're currently syncing to prevent infinite loops
  const isSyncingRef = useRef(false);

  // Schema selection state
  const [selectedSchema, setSelectedSchema] = useState(null);

  const tableFilters = useSelector(selectTableFilters) || {};
  const tableExpectedDataSizes = useSelector(selectTableExpectedDataSizes) || {};
  const rowDqRuleConfigs = useSelector(selectRowDqRuleConfigs);
  const tableDqRuleConfigs = useSelector(selectTableDqRuleConfigs);
  const connectionId = localStorage.getItem(STORAGE_KEYS.BATCH_CONNECTION_ID);

  // Bidirectional sync between column metadata checkboxes and DQ rules
  useEffect(() => {
    if (!activeTab || !columnMeta[activeTab] || isSyncingRef.current) return;
    
    isSyncingRef.current = true;
    
    const meta = columnMeta[activeTab];
    const notNullCols = meta.not_null || [];
    const pkCols = meta.pk || [];
    const rowDq = meta.row_dq || {};
    
    // Find rule IDs from catalog
    const catalog = dqCatalog.length ? dqCatalog : FALLBACK_CATALOG;
    const notNullRule = catalog.find(r => r.rule_code === "Not Null");
    const uniquenessRule = catalog.find(r => r.rule_code === "Uniqueness");
    
    if (!notNullRule) {
      isSyncingRef.current = false;
      return;
    }
    
    // For each column, sync checkboxes with DQ rules
    const cols = allColumns[activeTab] || [];
    cols.forEach((c) => {
      const colName = typeof c === "string" ? c : c.column_name;
      const isNotNull = notNullCols.includes(colName);
      const isPk = pkCols.includes(colName);
      const colDqRules = rowDq[colName] || [];
      const hasNotNullRule = colDqRules.includes(notNullRule.id);
      const hasUniquenessRule = uniquenessRule ? colDqRules.includes(uniquenessRule.id) : false;
      
      // Sync NOT NULL checkbox <-> "Not Null" DQ rule
      if (isNotNull && !hasNotNullRule) {
        dispatch(toggleRowDqRule({ tableName: activeTab, colName, ruleId: notNullRule.id }));
      } else if (!isNotNull && hasNotNullRule) {
        dispatch(toggleRowDqRule({ tableName: activeTab, colName, ruleId: notNullRule.id }));
      }
      
      // Sync PK checkbox -> "Uniqueness" DQ rule (one-way: PK implies uniqueness)
      if (uniquenessRule && isPk && !hasUniquenessRule) {
        dispatch(toggleRowDqRule({ tableName: activeTab, colName, ruleId: uniquenessRule.id }));
      }
    });
    
    // Reset sync flag after a short delay
    setTimeout(() => {
      isSyncingRef.current = false;
    }, 100);
  }, [columnMeta, activeTab, dqCatalog, allColumns, dispatch]);

  // Auto-discover columns on mount for each selected table
  useEffect(() => {
    selectedTables.forEach((tbl) => {
      // Retry discovery if idle, undefined, or previously errored
      if (!allColumnsStatus[tbl] || allColumnsStatus[tbl] === "idle" || allColumnsStatus[tbl] === "error") {
        dispatch(setColumnsStatus({ tableName: tbl, status: "loading" }));
        
        const tableDef = allTables.find((t) => t.table_name === tbl || t.name === tbl);
        const schema = tableDef?.schema || "";

        // discoverColumns(conn.connection_id, tbl, schema, jobId)
        //   .then((data) => dispatch(setColumns({ tableName: tbl, columns: Array.isArray(data) ? data : data.columns || [] })))
        //   .catch(() => dispatch(setColumnsStatus({ tableName: tbl, status: "error" })));
        discoverColumns(connectionId, tbl, schema, jobId)
  .then((data) => {
    const cols = Array.isArray(data) ? data : data.columns || [];

    // Extract metadata from API
    const pk = [];
    const notNull = [];
    const destTypes = {};

    cols.forEach((col) => {
      const name = col.column_name || col.name;

      if (col.is_primary_key) pk.push(name);
      if (col.is_nullable === false) notNull.push(name);

      if (col.bq_type) {
        destTypes[name] = col.bq_type;
      }
    });

    // Dispatch columns
    dispatch(setColumns({ tableName: tbl, columns: cols }));

    // Dispatch metadata (IMPORTANT)
    dispatch({
      type: "batchPipeline/setColumnMeta",
      payload: {
        tableName: tbl,
        meta: {
          pk,
          not_null: notNull,
          dest_type: destTypes,
        },
      },
    });
  })
  .catch(() =>
    dispatch(setColumnsStatus({ tableName: tbl, status: "error" }))
  );
      }
    });
  }, []);

  const handleParseDdl = async (tbl) => {
    setDdlLoading((p) => ({ ...p, [tbl]: true }));
    try {
      const res = await parseDdl(ddlText[tbl] || "", conn.dbType || "postgres");
      dispatch(setColumns({ tableName: tbl, columns: res.columns || [] }));
      setDdlMode((p) => ({ ...p, [tbl]: false }));
    } catch (e) {
      // keep ddl mode open
    }
    setDdlLoading((p) => ({ ...p, [tbl]: false }));
  };

  const handleValidateConfig = async () => {
    dispatch(setValidateConfigStatus({ status: "loading" }));
    try {
      const payloads = selectedTables.flatMap((tableName) => {
        const meta = columnMeta[tableName] || {};
        const perTableLoad = tableLoadTypes[tableName];
        const activeLoadTypes = Array.isArray(perTableLoad) && perTableLoad.length
          ? perTableLoad
          : [perTableLoad || jobSettings.load_type || "INCREMENTAL"];
        const scdType = `SCD${tableScdTypes[tableName] ?? jobSettings.scd_type ?? 1}`;
        const columns = (allColumns[tableName] || []).map((column, i) => {
          const columnName = typeof column === "string" ? column : (column.column_name || column.name);
          return {
            column_name: columnName,
            target_data_type: (
              (meta.dest_type || {})[columnName]
              || (typeof column === "object" ? (column.target_data_type || column.data_type) : null)
              || "STRING"
            ),
            is_primary_key: (meta.pk || []).includes(columnName),
            is_nullable: typeof column === "object" ? !!column.nullable : true,
            is_incremental_col: meta.watermark === columnName,
            is_partition_key: meta.partition_key === columnName,
            is_active: true,
            include: true,
            source_cast_expr: typeof column === "object" ? (column.source_cast_expr || null) : null,
            column_order: typeof column === "object" ? (column.column_order || i + 1) : i + 1,
          };
        });

        return activeLoadTypes.map((rawLoadType) => ({
          load_type: (rawLoadType || jobSettings.load_type || "INCREMENTAL").toUpperCase(),
          scd_type: scdType,
          merge_key: (meta.pk || []).join(",") || null,
          incremental_column: meta.watermark || null,
          filter_condition: tableFilters[tableName] || null,
          expected_data_size: tableExpectedDataSizes[tableName] || "large",
          columns,
        }));
      });

      for (const payload of payloads) {
        await validateTableConfig(payload);
      }
      dispatch(setValidateConfigStatus({ status: "success", message: `${payloads.length} table configuration(s) validated.` }));
    } catch (e) {
      const detail = e.response?.data?.detail;
      const message = Array.isArray(detail) ? detail.join(", ") : (detail || e.message);
      dispatch(setValidateConfigStatus({ status: "error", message }));
    }
  };

  const handleEnsureBqTables = async () => {
    dispatch(setEnsureBqStatus({ status: "loading" }));
    try {
      const targetProject = jobSettings.target_project || selectedDestination?.target_project || "";
      const targetRegion = jobSettings.target_region || selectedDestination?.target_region || "asia-south1";
      if (!targetProject) {
        throw new Error("Select a BigQuery destination before ensuring tables.");
      }
      for (const tableName of selectedTables) {
        const tableDef = allTables.find((t) => t.table_name === tableName || t.name === tableName);
        const schema = tableDef?.schema || "public";
        const destinationUsesSourceSchemas = jobSettings.use_source_schema_names !== false;
        const schemaUsesSource = destinationUsesSourceSchemas || schemaUseSourceDatasets[schema] === true;
        const targetDataset = (schemaUsesSource ? schema : (schemaTargetDatasets[schema] || "")).trim();
        if (!targetDataset) {
          throw new Error(`Set a target dataset for source schema '${schema}' before ensuring tables.`);
        }
        const targetStagingDataset = `${targetDataset}_stg`;
        const meta = columnMeta[tableName] || {};
        const columns = (allColumns[tableName] || []).map((column) => {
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
        await ensureBqTables({
          target_project: targetProject,
          target_region: targetRegion,
          target_dataset: targetDataset,
          target_table: tableName,
          target_staging_dataset: targetStagingDataset,
          target_staging_table: `${tableName}_stg`,
          load_type: jobSettings.load_type || "FULL_LOAD",
          scd_type: `SCD${jobSettings.scd_type || 1}`,
          columns,
        });
      }
      dispatch(setEnsureBqStatus({ status: "success", message: `${selectedTables.length} table(s) ensured.` }));
    } catch (e) {
      dispatch(setEnsureBqStatus({ status: "error", message: e.message }));
    }
  };

  const loadDynamicDqRules = async () => {
    dispatch(setDqCatalogStatus("loading"));
    try {
      const data = await fetchDqCatalog();
      const rawRules = Array.isArray(data) ? data : (data.rules || []);
      if (rawRules.length === 0) {
        dispatch(setDqCatalog(FALLBACK_CATALOG));
        return;
      }
      const mappedRules = rawRules.map(r => ({
        id: r.rule_id || r.id,
        rule_code: r.rule_code || r.name,
        name: r.rule_name || r.name,
        description: r.description,
        job_type: r.job_type || "both",
        config_schema: r.config_schema,
      }));
      dispatch(setDqCatalog(mappedRules));
    } catch (e) {
      dispatch(setDqCatalog(FALLBACK_CATALOG));
    }
  };

  const allDiscovered = selectedTables.every((t) => allColumnsStatus[t] === "success");

  // ─── helpers ─────────────────────────────────────────────────────────────
  const hasConfigProps = (rule) => {
    const props = rule?.config_schema?.properties || {};
    return Object.keys(props).length > 0;
  };

  // Initialize local config state when a panel opens (row or table level)
  const initLocalConfigs = (rules, existingConfigs) => {
    const init = {};
    rules.forEach((r) => {
      init[r.id] = existingConfigs?.[r.id] || {};
    });
    setLocalRuleConfigs(init);
    setExpandedRuleConfig(null);
    setRuleOptions({});
  };

  // When a rule with config is selected, toggle it + expand config form
  // When a rule with config is selected, toggle it + expand config form
  // Also sync with column metadata checkboxes (bidirectional)
  const handleToggleRule = (rule, isSelected, onToggle, tbl, isRowLevel, colName) => {
    isSyncingRef.current = true;
    onToggle();
    
    // Bidirectional sync: DQ rule -> column metadata checkbox
    if (isRowLevel && colName) {
      const catalog = dqCatalog.length ? dqCatalog : FALLBACK_CATALOG;
      const notNullRule = catalog.find(r => r.rule_code === "Not Null");
      
      // If toggling "Not Null" rule, sync with NOT NULL checkbox
      if (notNullRule && rule.id === notNullRule.id) {
        const meta = columnMeta[tbl] || {};
        const notNullCols = meta.not_null || [];
        const isNotNull = notNullCols.includes(colName);
        
        // If rule is being selected and NOT NULL is not checked, check it
        if (!isSelected && !isNotNull) {
          dispatch(toggleColumnNotNull({ tableName: tbl, colName }));
        }
        // If rule is being deselected and NOT NULL is checked, uncheck it
        else if (isSelected && isNotNull) {
          dispatch(toggleColumnNotNull({ tableName: tbl, colName }));
        }
      }
    }
    
    // Handle config panel expansion
    if (!isSelected && hasConfigProps(rule)) {
      // Just became selected – expand its config
      setExpandedRuleConfig(rule.id);
    } else if (isSelected) {
      // Being deselected – collapse if open
      if (expandedRuleConfig === rule.id) {
        setExpandedRuleConfig(null);
      }
    }
    
    // Reset sync flag after a short delay
    setTimeout(() => {
      isSyncingRef.current = false;
    }, 100);
  };

  const updateLocalConfig = (ruleId, field, value) => {
    setLocalRuleConfigs((prev) => ({ ...prev, [ruleId]: { ...(prev[ruleId] || {}), [field]: value } }));
  };

  const handleSaveRuleConfigs = (tbl, isRowLevel, colName) => {
    Object.entries(localRuleConfigs).forEach(([ruleId, config]) => {
      if (isRowLevel) {
        dispatch(setRowDqRuleConfig({ tableName: tbl, colName, ruleId, config }));
      } else {
        dispatch(setTableDqRuleConfig({ tableName: tbl, ruleId, config }));
      }
    });
    if (isRowLevel) setRowDqModal(null);
    else setTableDqModal(false);
  };

  // ─── DQ panel renderer ──────────────────────────────────────────────────
  const renderDqPanel = (tbl, isRowLevel, colName) => {
    const catalogRules = dqCatalog.length ? dqCatalog : FALLBACK_CATALOG;

    // Filter by job_type: row-level panel → exclude "batch"-only rules
    const filteredCatalog = catalogRules.filter((r) => {
      if (!isRowLevel) return true; // table-level shows all
      const jt = r.job_type || "both";
      return jt === "both" || jt === "stream";
    });

    const getSelected = (rule) => {
      if (isRowLevel && colName) {
        return (columnMeta[tbl]?.row_dq?.[colName] || []).includes(rule.id);
      }
      return (tableDqRules[tbl] || []).includes(rule.id);
    };

    const getToggle = (rule) => {
      if (isRowLevel && colName) {
        return () => dispatch(toggleRowDqRule({ tableName: tbl, colName, ruleId: rule.id }));
      }
      return () => dispatch(toggleTableDqRule({ tableName: tbl, ruleId: rule.id }));
    };

    const selectedCount = filteredCatalog.filter((r) => getSelected(r)).length;
    const headerContext = isRowLevel ? colName : tbl;

    return (
      <div style={{ marginTop: "1rem" }}>
        {/* Header */}
        <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", marginBottom: "0.85rem" }}>
          <div style={{ display: "flex", gap: "0.5rem" }}>
            <AppButton
              variant="ghost"
              size="small"
              className="active"
              style={{ cursor: "default", fontSize: "0.72rem" }}
            >
              All
            </AppButton>
            <AppButton
              variant="ghost"
              size="small"
              style={{ fontSize: "0.72rem" }}
              onClick={() => {}}
            >
              All
            </AppButton>
          </div>
          <span style={{ fontSize: "0.75rem", color: "rgba(255,255,255,0.4)" }}>
            {selectedCount} rule{selectedCount !== 1 ? "s" : ""} selected for{" "}
            <code style={{ fontFamily: "monospace", color: "#7dd3fc" }}>{headerContext}</code>
          </span>
        </div>

        {/* Rule cards grid */}
        <div className="batch-dq-grid" style={{ maxHeight: "340px", overflowY: "auto", paddingRight: "4px" }}>
          {filteredCatalog.map((rule) => {
            const selected = getSelected(rule);
            const onToggle = getToggle(rule);
            const hasConfig = hasConfigProps(rule);
            const isExpanded = expandedRuleConfig === rule.id && selected;
            const localCfg = localRuleConfigs[rule.id] || {};
            const configProps = rule.config_schema?.properties || {};
            const isRecommended = rule.rule_code === "Regex Match" || rule.rule_code === "Uniqueness";

            return (
              <div
                key={rule.id}
                className={`batch-dq-rule ${selected ? "selected" : ""}`}
                style={{ flexDirection: "column", gap: "0", padding: 0 }}
              >
                {/* Card top row */}
                <div 
                  style={{ display: "flex", alignItems: "flex-start", gap: "0.75rem", padding: "0.85rem 1rem", cursor: "pointer" }}
                  onClick={() => handleToggleRule(rule, selected, onToggle, tbl, isRowLevel, colName)}
                >
                  <input
                    type="checkbox"
                    className="batch-checkbox"
                    checked={!!selected}
                    readOnly
                    style={{ cursor: "pointer" }}
                  />
                  <div style={{ flex: 1 }}>
                    <div style={{ display: "flex", alignItems: "center", gap: "0.4rem", marginBottom: "3px", flexWrap: "wrap" }}>
                      <span className="batch-dq-rule-name">{rule.name}</span>
                      <span className="batch-dq-rule-cat">All</span>
                      {isRecommended && (
                        <span style={{
                          fontSize: "0.63rem", padding: "1px 6px", borderRadius: "4px",
                          background: "rgba(52,168,83,0.15)", color: "#34a853",
                          border: "1px solid rgba(52,168,83,0.3)", fontWeight: 600,
                        }}>recommended</span>
                      )}
                    </div>
                    <span className="batch-dq-rule-desc">{rule.description}</span>
                  </div>
                </div>

                {/* Inline config panel — shown when selected AND rule has params */}
                {selected && hasConfig && (
                  <div
                    className="batch-dq-config-panel"
                    onClick={(e) => e.stopPropagation()}
                  >
                    {Object.entries(configProps).map(([field, schema]) => {
                      const isRequired = (rule.config_schema?.required || []).includes(field);
                      return (
                        <div key={field} className="batch-dq-config-field">
                          <label className="batch-dq-config-label">
                            {field.charAt(0).toUpperCase() + field.slice(1).replace(/_/g, " ")}
                            {isRequired && <span style={{ color: "#ea4335", marginLeft: 4 }}>* required</span>}
                          </label>

                          {field === "pattern" ? (
                            <>
                              <input
                                className="batch-input batch-dq-config-input"
                                placeholder={`e.g. ^[0-9a-fA-F]{8}-...`}
                                value={localCfg[field] || ""}
                                onChange={(e) => updateLocalConfig(rule.id, field, e.target.value)}
                              />
                              <div style={{ display: "flex", gap: "0.4rem", flexWrap: "wrap", marginTop: "0.5rem" }}>
                                <span style={{ fontSize: "0.72rem", color: "rgba(255,255,255,0.4)", alignSelf: "center" }}>Quick presets:</span>
                                {REGEX_PRESETS.map((p) => (
                                  <AppButton
                                    key={p.label}
                                    variant="ghost"
                                    size="small"
                                    className="batch-dq-preset-btn"
                                    onClick={() => updateLocalConfig(rule.id, field, p.value)}
                                  >
                                    {p.label}
                                  </AppButton>
                                ))}
                              </div>
                            </>
                          ) : field === "sql" ? (
                            <textarea
                              className="batch-input batch-textarea batch-dq-config-input"
                              style={{ minHeight: 64, fontFamily: "monospace", fontSize: "0.8rem" }}
                              placeholder="SELECT COUNT(*) FROM {table} WHERE ..."
                              value={localCfg[field] || ""}
                              onChange={(e) => updateLocalConfig(rule.id, field, e.target.value)}
                            />
                          ) : (
                            <input
                              type={schema.type === "number" || schema.type === "integer" ? "number" : "text"}
                              className="batch-input batch-dq-config-input"
                              placeholder={field === "min" ? "e.g. 0" : field === "max" ? "e.g. 100" : field === "min_rows" ? "e.g. 1" : ""}
                              value={localCfg[field] ?? ""}
                              min={schema.minimum}
                              onChange={(e) => updateLocalConfig(rule.id, field, schema.type === "number" || schema.type === "integer" ? Number(e.target.value) : e.target.value)}
                            />
                          )}
                        </div>
                      );
                    })}

                    {/* failure action + apply to */}
                    <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: "0.75rem", marginTop: "0.75rem" }}>
                      <div className="batch-dq-config-field">
                        <label className="batch-dq-config-label">Failure action</label>
                        <select
                          className="batch-select"
                          style={{ fontSize: "0.83rem", padding: "0.45rem 0.7rem" }}
                          value={(ruleOptions[rule.id]?.failureAction) || "reject"}
                          onChange={(e) => setRuleOptions((prev) => ({ ...prev, [rule.id]: { ...(prev[rule.id] || {}), failureAction: e.target.value } }))}
                        >
                          <option value="reject">Reject row</option>
                          <option value="warn">Warn</option>
                          <option value="flag">Flag row</option>
                        </select>
                      </div>
                      <div className="batch-dq-config-field">
                        <label className="batch-dq-config-label">Apply to</label>
                        <select
                          className="batch-select"
                          style={{ fontSize: "0.83rem", padding: "0.45rem 0.7rem" }}
                          value={(ruleOptions[rule.id]?.applyTo) || "all"}
                          onChange={(e) => setRuleOptions((prev) => ({ ...prev, [rule.id]: { ...(prev[rule.id] || {}), applyTo: e.target.value } }))}
                        >
                          <option value="all">All rows</option>
                          <option value="new">New rows only</option>
                          <option value="changed">Changed rows</option>
                        </select>
                      </div>
                    </div>

                    {/* Test value hint for pattern field */}
                    {"pattern" in configProps && (
                      <div style={{ marginTop: "0.5rem", fontSize: "0.73rem", color: "rgba(255,255,255,0.35)", display: "flex", alignItems: "center", gap: "0.4rem" }}>
                        <span style={{ color: "rgba(255,255,255,0.4)" }}>Test value:</span>
                        <input
                          className="batch-input"
                          style={{ flex: 1, fontSize: "0.75rem", padding: "0.3rem 0.6rem", background: "rgba(0,0,0,0.2)" }}
                          placeholder="e.g. 550e8400-e29b-41d4-a716-446655440000"
                        />
                        <span style={{ color: "rgba(255,255,255,0.3)" }}>enter a value</span>
                      </div>
                    )}
                  </div>
                )}
              </div>
            );
          })}
        </div>

        {/* Footer */}
        <div style={{ marginTop: "1rem", display: "flex", justifyContent: "space-between", alignItems: "center" }}>
          <span style={{ fontSize: "0.78rem", color: "rgba(255,255,255,0.4)" }}>
            {selectedCount} rule{selectedCount !== 1 ? "s" : ""} selected for{" "}
            <code style={{ color: "#7dd3fc", fontFamily: "monospace" }}>{headerContext}</code>
          </span>
          <AppButton
            variant="primary"
            size="small"
            onClick={() => handleSaveRuleConfigs(tbl, isRowLevel, colName)}
          >
            Done
          </AppButton>
        </div>
      </div>
    );
  };

  const renderColumnTable = (tbl) => {
    const cols = allColumns[tbl] || [];
    const meta = columnMeta[tbl] || {};
    const colNames = cols.map((c) => (typeof c === "string" ? c : c.name));

    if (allColumnsStatus[tbl] === "loading") {
      return (
        <div className="batch-empty" style={{ padding: "1.5rem" }}>
          <span className="batch-spinner" style={{ width: 20, height: 20, borderWidth: 2 }} />
          <span style={{ marginLeft: "0.5rem" }}>Discovering columns…</span>
        </div>
      );
    }

    if (allColumnsStatus[tbl] === "error" || ddlMode[tbl]) {
      return (
        <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem" }}>
          <div className="batch-status info" style={{ fontSize: "0.8rem" }}>
            ℹ️ Auto-discovery failed or you can paste DDL below as fallback.
          </div>
          <textarea
            className="batch-input batch-textarea"
            style={{ minHeight: 120 }}
            placeholder={`CREATE TABLE ${tbl} (\n  id BIGINT,\n  name VARCHAR(255),\n  ...\n);`}
            value={ddlText[tbl] || ""}
            onChange={(e) => setDdlText((p) => ({ ...p, [tbl]: e.target.value }))}
          />
          <AppButton
            variant="secondary"
            size="small"
            disabled={!ddlText[tbl] || ddlLoading[tbl]}
            onClick={() => handleParseDdl(tbl)}
          >
            {ddlLoading[tbl] ? <><span className="batch-spinner" /> Parsing…</> : "Parse DDL"}
          </AppButton>
        </div>
      );
    }

    if (cols.length === 0) {
      return <div className="batch-empty">No columns found.</div>;
    }

    return (
      <>
        <div style={{ display: "flex", justifyContent: "flex-end", marginBottom: "0.5rem", gap: "0.5rem" }}>
          {tableFilters[tbl] && (
             <span className="batch-tag yellow" style={{ marginRight: "auto" }}>Filter: {tableFilters[tbl]}</span>
          )}
          <label
            className="batch-label"
            style={{ display: "flex", alignItems: "center", gap: "0.4rem", margin: 0, fontSize: "0.75rem" }}
            title="Controls the DAG extract route. small uses Cloud Function; large uses Dataflow."
          >
            Runtime
            <select
              className="batch-select"
              style={{ minWidth: 180, padding: "0.3rem 0.5rem", fontSize: "0.75rem" }}
              value={tableExpectedDataSizes[tbl] || "large"}
              onChange={(e) => dispatch(setTableExpectedDataSize({ tableName: tbl, expectedDataSize: e.target.value }))}
            >
              <option value="large">Large - Dataflow</option>
              <option value="small">Small - Cloud Function</option>
            </select>
          </label>
          {meta.watermark && (
            <AppButton
              variant="ghost"
              size="small"
              onClick={() => dispatch(setWatermarkColumn({ tableName: tbl, colName: null }))}
              title="Watermark is optional when a row filter condition is configured"
            >
              Clear watermark
            </AppButton>
          )}
          <AppButton
            variant="secondary"
            size="small"
            onClick={() => setFilterDrawerOpen(true)}
          >
            🔍 Filter Rows
          </AppButton>
          <AppButton
            variant="secondary"
            size="small"
            onClick={() => {
              const opening = !tableDqModal;
              if (opening) {
                loadDynamicDqRules();
                const catalog = dqCatalog.length ? dqCatalog : FALLBACK_CATALOG;
                initLocalConfigs(catalog, tableDqRuleConfigs?.[tbl] || {});
              }
              setTableDqModal(opening);
            }}
          >
            ⚙️ Table DQ Rules {(tableDqRules[tbl]?.length || 0) > 0 && `(${tableDqRules[tbl].length})`}
          </AppButton>
          <AppButton
            variant="ghost"
            size="small"
            onClick={() => setDdlMode((p) => ({ ...p, [tbl]: true }))}
          >
            Use DDL Fallback
          </AppButton>
        </div>
        
        <BatchFilterDrawer
          isOpen={filterDrawerOpen}
          onClose={() => setFilterDrawerOpen(false)}
          tableName={tbl}
          columns={cols}
        />
        
        {tableDqModal && (
          <div className="batch-card" style={{ marginBottom: "1rem", background: "rgba(26, 115, 232, 0.05)", border: "1px solid rgba(26, 115, 232, 0.2)" }}>
            <p className="batch-card-title" style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
              ⚙️ Configure Table-Level DQ Rules
              <code className="batch-tag" style={{ fontFamily: "monospace", fontSize: "0.75rem" }}>{tbl}</code>
            </p>
            {renderDqPanel(tbl, false, null)}
          </div>
        )}

        {rowDqModal && (
          <div className="batch-card" style={{ marginBottom: "1rem", background: "rgba(251, 188, 4, 0.04)", border: "1px solid rgba(251, 188, 4, 0.18)" }}>
            <p className="batch-card-title" style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
              <span style={{ color: "#00bcd4" }}>●</span>
              Configure Row-Level DQ Rules for
              <code style={{ fontFamily: "monospace", backgroundColor: "rgba(255,255,255,0.07)", padding: "1px 8px", borderRadius: 4, fontSize: "0.82rem", color: "#fff" }}>{rowDqModal}</code>
            </p>
            {renderDqPanel(tbl, true, rowDqModal)}
          </div>
        )}

        <div style={{ overflowX: "auto" ,maxHeight:"40vh"}}>
          <table className="batch-col-table">
            <thead>
              <tr>
                <th>Column</th>
                <th>Source Type</th>
                <th>Destination Type</th>
                <th>PK</th>
                <th>NOT NULL</th>
                <th>Partition Key</th>
                <th>Watermark</th>
                <th>Row DQ</th>
              </tr>
            </thead>
            <tbody>
              {cols.map((c) => {
                const name = typeof c === "string" ? c : c.column_name;
                const srcType = typeof c === "object" ? (c.data_type || c.source_type || "—") : "—";
                const mappedDefault = mapSourceToBqType(srcType);
                const destType = (meta.dest_type || {})[name] || mappedDefault;
                
                const isPk   = (meta.pk || []).includes(name);
                const isNN   = (meta.not_null || []).includes(name);
                const isPart = meta.partition_key === name;
                const isWM   = meta.watermark === name;
                
                const dqCount = (meta.row_dq || {})[name]?.length || 0;
                
                const compatibleTypes = getCompatibleBqTypes(srcType);
                const hasCustomDestType = !compatibleTypes.includes(destType.toUpperCase()) && destType !== srcType;

                return (
                  <tr key={name}>
                    <td className="batch-col-name">{name}</td>
                    <td className="batch-col-type" style={{ color: "rgba(255, 255, 255, 0.5)" }}>{srcType}</td>
                    <td>
                      <select 
                        className="batch-select" 
                        style={{ padding: "0.3rem 0.5rem", fontSize: "0.75rem", backgroundPosition: "right 0.35rem center" }}
                        value={destType}
                        onChange={(e) => dispatch(setDestinationType({ tableName: tbl, colName: name, destType: e.target.value }))}
                      >
                        {hasCustomDestType && <option value={destType}>{destType}</option>}
                        {compatibleTypes.map(t => <option key={t} value={t}>{t}</option>)}
                      </select>
                    </td>
                    <td>
                      <input type="checkbox" className="batch-checkbox" checked={isPk}
                        onChange={() => dispatch(toggleColumnPk({ tableName: tbl, colName: name }))} />
                    </td>
                    <td>
                      <input type="checkbox" className="batch-checkbox" checked={isNN}
                        onChange={() => dispatch(toggleColumnNotNull({ tableName: tbl, colName: name }))} />
                    </td>
                    <td>
                      <input type="checkbox" className="batch-checkbox" checked={isPart}
                        style={{ accentColor: "#1a73e8", cursor: "pointer" }}
                        onChange={() => dispatch(setPartitionKey({ tableName: tbl, colName: name }))} />
                    </td>
                    <td>
                      <input type="radio" name={`watermark_${tbl}`} checked={isWM}
                        style={{ accentColor: "#00bcd4", cursor: "pointer" }}
                        onChange={() => dispatch(setWatermarkColumn({ tableName: tbl, colName: name }))} />
                    </td>
                    <td>
                      <AppButton
                        variant="ghost"
                        size="small"
                        style={{ padding: "0.2rem 0.5rem", border: "1px solid rgba(255,255,255,0.1)", background: dqCount > 0 ? "rgba(26,115,232,0.15)" : "transparent" }}
                        onClick={() => {
                          const isOpening = rowDqModal !== name;
                          if (isOpening) {
                            loadDynamicDqRules();
                            const catalog = dqCatalog.length ? dqCatalog : FALLBACK_CATALOG;
                            initLocalConfigs(catalog, rowDqRuleConfigs?.[tbl]?.[name] || {});
                          }
                          setRowDqModal(isOpening ? name : null);
                        }}
                      >
                        ⚙️ {dqCount > 0 ? `(${dqCount})` : "Configure"}
                      </AppButton>
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      </>
    );
  };

  return (
    <div className="batch-wizard">
      <BatchStepBar currentStep="columns" />

      <div className="batch-page-header">
        <h2 className="batch-page-title">📋 Column Discovery</h2>
        <p className="batch-page-subtitle">
          Mark primary keys, NOT NULL columns, partition key, and watermark per table.
        </p>
      </div>

      <div className="batch-card">
        {/* Schema and Table Selection */}
        {(() => {
          const tablesBySchema = {};
          selectedTables.forEach((tbl) => {
            const tableDef = allTables.find((t) => t.table_name === tbl || t.name === tbl);
            const schema = tableDef?.schema || "public";
            if (!tablesBySchema[schema]) tablesBySchema[schema] = [];
            tablesBySchema[schema].push(tbl);
          });

          const schemas = Object.keys(tablesBySchema);
          const multipleSchemas = schemas.length > 1;

          // Auto-select first schema if none selected
          const currentSchema = selectedSchema || schemas[0];
          const tables = tablesBySchema[currentSchema] || [];

          // Auto-select first table if none selected
          if (!activeTab && tables.length > 0) {
            setActiveTab(tables[0]);
          }

          return (
            <div>
              {/* Schema Tabs - Only show if multiple schemas */}
              {multipleSchemas && (
                <div style={{ 
                  borderBottom: "1px solid rgba(255, 255, 255, 0.1)",
                  marginBottom: "1.5rem",
                  display: "flex",
                  gap: "0.5rem",
                  overflowX: "auto"
                }}>
                  {schemas.map((schema) => {
                    const schemaTables = tablesBySchema[schema];
                    const isActive = currentSchema === schema;
                    
                    return (
                      <AppButton
                        key={schema}
                        variant={isActive ? "primary" : "ghost"}
                        className={`batch-schema-tab ${isActive ? "active" : ""}`}
                        onClick={() => {
                          setSelectedSchema(schema);
                          setActiveTab(schemaTables[0]);
                        }}
                        style={{
                          padding: "0.75rem 1.25rem",
                          background: isActive ? "rgba(26, 115, 232, 0.15)" : "transparent",
                          border: "none",
                          borderBottom: isActive ? "2px solid #1a73e8" : "2px solid transparent",
                          color: isActive ? "#fff" : "rgba(255, 255, 255, 0.6)",
                          fontSize: "0.85rem",
                          fontWeight: isActive ? 600 : 400,
                          cursor: "pointer",
                          transition: "all 0.2s ease",
                          whiteSpace: "nowrap",
                          display: "flex",
                          alignItems: "center",
                          gap: "0.5rem"
                        }}
                      >
                        {schema}
                        {isActive && <span style={{ fontSize: "1rem" }}>✓</span>}
                      </AppButton>
                    );
                  })}
                </div>
              )}
              
              {/* Table Tabs */}
              <div className="batch-tabs" style={{ marginBottom: "1rem" }}>
                {tables.map((t) => {
                  const st = allColumnsStatus[t];
                  return (
                    <AppButton
                      key={t}
                      variant={activeTab === t ? "primary" : "ghost"}
                      className={`batch-tab ${activeTab === t ? "active" : ""}`}
                      onClick={() => setActiveTab(t)}
                    >
                      {t}
                      {st === "loading" && <span style={{ marginLeft: 4 }}>⏳</span>}
                      {st === "error"   && <span style={{ marginLeft: 4, color: "#ea4335" }}>⚠</span>}
                      {st === "success" && <span style={{ marginLeft: 4, color: "#34a853" }}>✓</span>}
                    </AppButton>
                  );
                })}
              </div>
              
              {activeTab && renderColumnTable(activeTab)}
            </div>
          );
        })()}
      </div>

      {/* Validation actions */}
      {/* <div className="batch-card" style={{ padding: "1.25rem 1.75rem" }}>
        <div style={{ display: "flex", gap: "0.75rem", flexWrap: "wrap", alignItems: "center" }}>
          <button
            className="batch-btn batch-btn-secondary"
            disabled={!allDiscovered || valConfigStatus === "loading"}
            onClick={handleValidateConfig}
          >
            {valConfigStatus === "loading" ? <><span className="batch-spinner" /> Validating…</> : "✔ Validate Config"}
          </button>
          <button
            className="batch-btn batch-btn-secondary"
            disabled={valConfigStatus !== "success" || ensureBqStatus === "loading"}
            onClick={handleEnsureBqTables}
          >
            {ensureBqStatus === "loading" ? <><span className="batch-spinner" /> Ensuring…</> : "☁ Ensure BQ Tables"}
          </button>
          {valConfigStatus === "success" && (
            <span className="batch-tag green">✓ Config valid</span>
          )}
          {valConfigStatus === "error" && (
            <span style={{ fontSize: "0.8rem", color: "#ea4335" }}>❌ {valConfigMsg}</span>
          )}
          {ensureBqStatus === "success" && (
            <span className="batch-tag green">☁ BQ tables ready</span>
          )}
          {ensureBqStatus === "error" && (
            <span style={{ fontSize: "0.8rem", color: "#ea4335" }}>❌ BQ ensure failed</span>
          )}
        </div>
      </div> */}

      <div className="batch-actions">
        <AppButton
          variant="ghost"
          onClick={() => {
            dispatch(setStep("tables"));
            navigate(ROUTES.BATCH_TABLES);
          }}
        >
          ← Back
        </AppButton>
        <AppButton
          variant="primary"
          disabled={!allDiscovered}
          onClick={() => { dispatch(setStep("confirm")); navigate(ROUTES.BATCH_CONFIRM); }}
        >
          Review & Confirm →
        </AppButton>
      </div>
    </div>
  );
};

export default BatchColumnsPage;
