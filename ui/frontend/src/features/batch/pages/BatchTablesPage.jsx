import { useEffect, useState } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import {
  setTablesStatus,
  toggleTable,
  selectAllTables,
  clearTableSelection,
  hydrateConnectionTables,
  initializeSchemaTargets,
  setSchemaUseSourceDataset,
  setSchemaTargetDataset,
  setStep,
} from "../batchPipelineSlice";
import {
  selectBatchConnection,
  selectTables,
  selectTablesStatus,
  selectSelectedTables,
  selectTableLoadTypes,
  selectTableCronSchedules,
  selectJobSettings,
  selectSchemaTargetDatasets,
  selectSchemaUseSourceDatasets,
} from "@/store/selectors";
import { listTables } from "@/services/batchApi";
import { AppButton, AppInput } from "@/components/ui";
import BatchStepBar from "../components/BatchStepBar";
import BatchSchemaSettingsDrawer from "../components/BatchSchemaSettingsDrawer";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import "./BatchTablesPage.css";

const BatchTablesPage = () => {
  const dispatch         = useDispatch();
  const navigate         = useNavigate();
  const conn             = useSelector(selectBatchConnection);
  const tables           = useSelector(selectTables);
  const tablesStatus     = useSelector(selectTablesStatus);
  const selectedTables   = useSelector(selectSelectedTables);
  const jobSettings      = useSelector(selectJobSettings);
  const tableLoadTypes   = useSelector(selectTableLoadTypes);
  const tableCronSchedules = useSelector(selectTableCronSchedules);
  const schemaTargetDatasets = useSelector(selectSchemaTargetDatasets);
  const schemaUseSourceDatasets = useSelector(selectSchemaUseSourceDatasets);
  const [search, setSearch]   = useState("");
  
  // State for drawer target: { type: "schema", name: "public" } or { type: "table", name: "my_table" }
  const [settingsTarget, setSettingsTarget] = useState(null);
  
  // State for collapsed schemas
  const [collapsedSchemas, setCollapsedSchemas] = useState({});
  
  // State for selected schema (for multi-schema view)
  const [selectedSchema, setSelectedSchema] = useState(null);

  const activeConnectionId =
    conn.batch_connector_id ||
    conn.connection_id ||
    localStorage.getItem(STORAGE_KEYS.BATCH_CONNECTION_ID);

  const fetchTables = (id) => {
    dispatch(setTablesStatus("loading"));
    listTables(id)
      .then((data) => {
        const tableRows = Array.isArray(data) ? data : (data.tables || []);
        const _tables = tableRows.map((t) => ({
          ...t,
          name: t.table_name || t.name,
          schema: t.schema || "public",
          estimated_rows: t.row_count ?? t.estimated_rows,
          existing_schedule: t.existing_schedule,
          existing_load_type: t.existing_load_type,
          existing_job_id: t.existing_job_id,
        }));
        dispatch(hydrateConnectionTables(_tables));
      })
      .catch(() => dispatch(setTablesStatus("error")));
  };

  useEffect(() => {
    if (activeConnectionId && tables.length === 0) {
      fetchTables(activeConnectionId);
    }
  }, [activeConnectionId]);

  const handleRefresh = () => {
    if (activeConnectionId) {
      fetchTables(activeConnectionId);
    }
  };

  const filtered = tables.filter((t) => {
    const name = typeof t === "string" ? t : t.name;
    return name.toLowerCase().includes(search.toLowerCase());
  });
  
  const getName = (t) => (typeof t === "string" ? t : t.name);
  const getSchema = (t) => (typeof t === "object" && t.schema ? t.schema : "public");
  const getRows = (t) => (typeof t === "object" && t.estimated_rows != null ? t.estimated_rows.toLocaleString() : "—");
  const getExistingSchedule = (t) => (typeof t === "object" && t.existing_schedule ? t.existing_schedule : null);
  const getExistingLoadType = (t) => (typeof t === "object" && t.existing_load_type ? t.existing_load_type : null);
  
  // Helper to get schedule from either backend or Redux state
  const getSchedule = (table) => {
    const tableName = typeof table === "string" ? table : table.name;
    
    // First check backend existing_schedule
    if (typeof table === "object" && table.existing_schedule) {
      return table.existing_schedule;
    }
    
    // Otherwise check user-configured schedule from Redux state
    return tableCronSchedules[tableName] || null;
  };
  
  // Helper to get load type (checks both backend and Redux state)
  const getLoadType = (table) => {
    const tableName = typeof table === "string" ? table : table.name;
    
    // First check backend existing_load_type
    if (typeof table === "object" && table.existing_load_type) {
      return table.existing_load_type;
    }
    
    // Otherwise check user-selected load types from Redux state
    const types = tableLoadTypes[tableName];
    if (types && types.length > 0) {
      // If multiple types, check if INCREMENTAL is one of them
      return types.includes("INCREMENTAL") ? "INCREMENTAL" : types[0];
    }
    
    return null;
  };

  // Group by schema
  const schemasGrouped = {};
  filtered.forEach((t) => {
    const s = getSchema(t);
    if (!schemasGrouped[s]) schemasGrouped[s] = [];
    schemasGrouped[s].push(t);
  });

  const schemaNames = [...new Set(tables.map((t) => getSchema(t)))];
  const destinationUsesSourceSchemas = jobSettings.use_source_schema_names !== false;

  useEffect(() => {
    if (schemaNames.length) {
      dispatch(initializeSchemaTargets({
        schemas: schemaNames,
        useSourceSchemaNames: destinationUsesSourceSchemas,
      }));
    }
  }, [dispatch, schemaNames.join("|"), destinationUsesSourceSchemas]);
  
  const getLoadTypeTags = (table) => {
    const tableName = typeof table === "string" ? table : table.name;
    
    // First check if table has existing_load_type from backend
    if (typeof table === "object" && table.existing_load_type) {
      return table.existing_load_type === "FULL_LOAD" ? "Full load" : "Incremental";
    }
    
    // Otherwise check user-selected load types from Redux state
    const types = tableLoadTypes[tableName];
    if (types && types.length > 0) {
      return types.map(t => t === "FULL_LOAD" ? "Full load" : "Incremental").join(", ");
    }
    
    // Default: not configured
    return "Not configured";
  };

  const toggleSchemaCollapse = (s) => {
    setCollapsedSchemas(prev => ({ ...prev, [s]: !prev[s] }));
  };
  
  // Render schema section with header and tables
  const renderSchemaSection = (schema, schemaTables) => {
    const isCollapsed = collapsedSchemas[schema];
    const selectedCount = schemaTables.filter(t => selectedTables.includes(getName(t))).length;
    const schemaUsesSource = destinationUsesSourceSchemas || schemaUseSourceDatasets[schema] === true;
    const schemaTargetDataset = (schemaUsesSource ? schema : (schemaTargetDatasets[schema] || schema)).trim();
    const stagingDataset = `${schemaTargetDataset || schema}_stg`;
    
    return (
      <>
        {/* Schema Header */}
        <div className="batch-schema-header" onClick={() => toggleSchemaCollapse(schema)}>
          <span>🗄️</span>
          <span className="batch-schema-title">{schema}</span>
          {selectedCount > 0 && (
            <span className="batch-tag">{selectedCount} selected</span>
          )}
          <div
            onClick={(e) => e.stopPropagation()}
            className="batch-schema-settings"
          >
            {destinationUsesSourceSchemas ? (
              <span className="batch-tag" title={`Staging dataset: ${stagingDataset}`}>
                Target {schemaTargetDataset}
              </span>
            ) : (
              <>
                <label className="batch-schema-source-checkbox">
                  <input
                    type="checkbox"
                    checked={schemaUsesSource}
                    onChange={(e) => dispatch(setSchemaUseSourceDataset({ schema, useSource: e.target.checked }))}
                  />
                  Source schema
                </label>
                <input
                  className="batch-input batch-schema-target-input"
                  value={schemaTargetDatasets[schema] || schema}
                  disabled={schemaUsesSource}
                  onChange={(e) => dispatch(setSchemaTargetDataset({ schema, targetDataset: e.target.value }))}
                  placeholder={schema}
                />
                <span className="batch-schema-staging-label">
                  Stage {stagingDataset}
                </span>
              </>
            )}
          </div>
          <span className="batch-schema-count">
            {schemaTables.length} tables
          </span>
          <button 
            className="batch-schema-icon-btn" 
            title="Schema Settings" 
            onClick={(e) => { e.stopPropagation(); setSettingsTarget({ type: "schema", name: schema }); }}
          >
            <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
              <circle cx="12" cy="12" r="3"></circle>
              <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1 0 2.83 2 2 0 0 1-2.83 0l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-2 2 2 2 0 0 1-2-2v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83 0 2 2 0 0 1 0-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1-2-2 2 2 0 0 1 2-2h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 0-2.83 2 2 0 0 1 2.83 0l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 2-2 2 2 0 0 1 2 2v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 0 2 2 0 0 1 0 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 2 2 2 2 0 0 1-2 2h-.09a1.65 1.65 0 0 0-1.51 1z"></path>
            </svg>
          </button>
          <span className={`batch-schema-collapse-icon ${isCollapsed ? "collapsed" : ""}`}>
            ▼
          </span>
        </div>

        {/* Schema Tables */}
        {!isCollapsed && (
          <div className="batch-schema-tables-container">
            {schemaTables.map((t) => {
              const name = getName(t);
              const sel  = selectedTables.includes(name);
              const schedule = getSchedule(t);
              const loadType = getLoadType(t);
              const showSchedule = loadType === "INCREMENTAL" && schedule;
              
              return (
                <div
                  key={name}
                  className={`batch-table-row ${sel ? "selected" : ""}`}
                  onClick={() => dispatch(toggleTable(name))}
                  title={`Load type: ${getLoadTypeTags(name)}`}
                >
                  <input type="checkbox" className="batch-checkbox" checked={sel} readOnly />
                  <span style={{ flex: 1, display: "flex", alignItems: "center", gap: "0.75rem" }}>
                    <span className="batch-table-name">{name}</span>
                    <span className="batch-tag batch-table-load-type">
                      {getLoadTypeTags(name)}
                    </span>
                    {showSchedule && (
                      <span 
                        className="batch-tag" 
                        style={{ 
                          fontSize: "0.65rem", 
                          padding: "0.1rem 0.4rem", 
                          opacity: 0.7,
                          fontFamily: "monospace",
                          background: "rgba(147, 51, 234, 0.15)",
                          color: "rgba(196, 181, 253, 0.9)",
                          border: "1px solid rgba(147, 51, 234, 0.3)"
                        }}
                        title={`Cron schedule: ${schedule}`}
                      >
                        ⏰ {schedule}
                      </span>
                    )}
                  </span>
                  <span className="batch-table-rows">
                    ~{getRows(t)} rows
                  </span>
                  <button 
                    className="batch-schema-icon-btn batch-table-settings-btn" 
                    title="Table Settings" 
                    onClick={(e) => { e.stopPropagation(); setSettingsTarget({ type: "table", name: name, schema: schema }); }}
                  >
                    <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                      <circle cx="12" cy="12" r="3"></circle>
                      <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 0 1 0 2.83 2 2 0 0 1-2.83 0l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-2 2 2 2 0 0 1-2-2v-.09A1.65 1.65 0 0 0 9 19.4a1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 0 1-2.83 0 2 2 0 0 1 0-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1-2-2 2 2 0 0 1 2-2h.09A1.65 1.65 0 0 0 4.6 9a1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 0 1 0-2.83 2 2 0 0 1 2.83 0l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 2-2 2 2 0 0 1 2 2v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 0 1 2.83 0 2 2 0 0 1 0 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 2 2 2 2 0 0 1-2 2h-.09a1.65 1.65 0 0 0-1.51 1z"></path>
                    </svg>
                  </button>
                </div>
              );
            })}
          </div>
        )}
      </>
    );
  };

  const handleContinue = () => {
    dispatch(setStep("columns"));
    navigate(ROUTES.BATCH_COLUMNS);
  };

  return (
    <div className="batch-wizard">
      <BatchStepBar currentStep="tables" />

      <div className="batch-page-header">
        <h2 className="batch-page-title">🗂️ Table Selection</h2>
        <p className="batch-page-subtitle">
          Pick the tables you want to include in this batch pipeline.
        </p>
      </div>

      <div className="batch-card">
        {/* Toolbar */}
        <div className="batch-tables-toolbar">
          <AppInput
            className="batch-tables-search"
            placeholder="🔍  Search tables…"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
          />
          <AppButton
            variant="ghost"
            size="small"
            onClick={handleRefresh}
            title="Refresh Tables"
          >
            🔄
          </AppButton>
          <AppButton
            variant="secondary"
            size="small"
            onClick={() => dispatch(selectAllTables())}
          >
            Select All
          </AppButton>
          <AppButton
            variant="ghost"
            size="small"
            onClick={() => dispatch(clearTableSelection())}
          >
            Clear
          </AppButton>
          <span className="batch-tables-selected-count">
            {selectedTables.length} selected
          </span>
        </div>

        {/* Table list */}
        {tablesStatus === "loading" ? (
          <div className="batch-empty"><span className="batch-spinner" style={{ width:24, height:24, borderWidth:3 }} /></div>
        ) : tablesStatus === "error" ? (
          <div className="batch-status error">❌ Failed to load tables. Check your connection.</div>
        ) : filtered.length === 0 ? (
          <div className="batch-empty">No tables found.</div>
        ) : (
          <div className="batch-table-list">
            {(() => {
              const schemas = Object.keys(schemasGrouped);
              const multipleSchemas = schemas.length > 1;
              
              // Auto-select first schema if none selected
              const currentSchema = selectedSchema || schemas[0];
              
              // If multiple schemas, show schema tabs
              if (multipleSchemas) {
                return (
                  <>
                    {/* Schema Tabs */}
                    <div className="batch-schema-tabs-container">
                      {schemas.map((schema) => {
                        const isActive = currentSchema === schema;
                        const schemaTables = schemasGrouped[schema];
                        const selectedCount = schemaTables.filter(t => selectedTables.includes(getName(t))).length;
                        
                        return (
                          <button
                            key={schema}
                            className={`batch-schema-tab ${isActive ? "active" : ""}`}
                            onClick={() => setSelectedSchema(schema)}
                          >
                            {schema}
                            {selectedCount > 0 && (
                              <span className="batch-tag">
                                {selectedCount}
                              </span>
                            )}
                            {isActive && <span>✓</span>}
                          </button>
                        );
                      })}
                    </div>
                    
                    {/* Tables for selected schema */}
                    {currentSchema && schemasGrouped[currentSchema] && (
                      <div>
                        {renderSchemaSection(currentSchema, schemasGrouped[currentSchema])}
                      </div>
                    )}
                  </>
                );
              } else {
                // Single schema - show all tables without tabs
                return schemas.map((schema) => (
                  <div key={schema}>
                    {renderSchemaSection(schema, schemasGrouped[schema])}
                  </div>
                ));
              }
            })()}
          </div>
        )}
      </div>

      {/* Actions */}
      <div className="batch-actions">
        <AppButton
          variant="ghost"
          onClick={() => {
            dispatch(setStep("destination"));
            navigate(ROUTES.BATCH_DESTINATION_SELECT);
          }}
        >
          ← Back
        </AppButton>
        <div className="batch-actions-right">
          <AppButton
            variant="primary"
            disabled={!selectedTables.length}
            onClick={handleContinue}
          >
            Continue →
          </AppButton>
        </div>
      </div>
      
      {/* Settings Drawer */}
      <BatchSchemaSettingsDrawer 
        target={settingsTarget} 
        tablesInSchema={settingsTarget?.type === "schema" ? schemasGrouped[settingsTarget.name] || [] : []}
        isOpen={!!settingsTarget} 
        onClose={() => setSettingsTarget(null)} 
      />
    </div>
  );
};

export default BatchTablesPage;
