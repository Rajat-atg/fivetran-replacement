import { useState, useEffect } from "react";
import { useDispatch, useSelector } from "react-redux";
import { 
  setSchemaLoadTypes, 
  setTableLoadTypes, 
  setSchemaScdType,
  setTableScdType,
  setSchemaCronSchedule,
  setTableCronSchedule,
  selectSchemaLoadTypes, 
  selectTableLoadTypes,
  selectSchemaScdTypes,
  selectTableScdTypes,
  selectSchemaCronSchedules,
  selectTableCronSchedules
} from "../batchPipelineSlice";
import { AppButton } from "@/components/ui";
import "./BatchSchemaSettingsDrawer.css";

const LOAD_TYPES = ["FULL_LOAD", "INCREMENTAL"];
const SCD_TYPES = [1, 2];

const BatchSchemaSettingsDrawer = ({ target, tablesInSchema, isOpen, onClose }) => {
  const dispatch = useDispatch();
  
  const schemaLoadTypes = useSelector(selectSchemaLoadTypes);
  const tableLoadTypes = useSelector(selectTableLoadTypes);
  const schemaScdTypes = useSelector(selectSchemaScdTypes);
  const tableScdTypes = useSelector(selectTableScdTypes);
  const schemaCronSchedules = useSelector(selectSchemaCronSchedules);
  const tableCronSchedules = useSelector(selectTableCronSchedules);

  // Local state for the drawer form
  const [localActiveTypes, setLocalActiveTypes] = useState(["INCREMENTAL"]);
  const [localScdType, setLocalScdType] = useState(1);
  const [localCron, setLocalCron] = useState("0 2 * * *");

  const isSchema = target?.type === "schema";
  const title = isSchema ? "Schema settings" : "Table settings";
  const name = target?.name;

  // Initialize local state when drawer opens
  useEffect(() => {
    if (isOpen && target) {
      if (isSchema) {
        setLocalActiveTypes(schemaLoadTypes[name] || ["INCREMENTAL"]);
        setLocalScdType(schemaScdTypes[name] || 1);
        setLocalCron(schemaCronSchedules[name] || "0 2 * * *");
      } else {
        setLocalActiveTypes(tableLoadTypes[name] || ["INCREMENTAL"]);
        setLocalScdType(tableScdTypes[name] || 1);
        setLocalCron(tableCronSchedules[name] || "0 2 * * *");
      }
    }
  }, [isOpen, target, isSchema, name, schemaLoadTypes, tableLoadTypes, schemaScdTypes, tableScdTypes, schemaCronSchedules, tableCronSchedules]);

  if (!isOpen || !target) return null;

  const toggleType = (t) => {
    let newTypes = [...localActiveTypes];
    if (newTypes.includes(t)) {
      newTypes = newTypes.filter((x) => x !== t);
    } else {
      newTypes.push(t);
    }
    if (newTypes.length === 0) {
      newTypes = ["INCREMENTAL"];
    }
    setLocalActiveTypes(newTypes);
  };

  const handleSave = () => {
    if (isSchema) {
      const tableNames = tablesInSchema.map((tbl) => typeof tbl === "string" ? tbl : tbl.name);
      dispatch(setSchemaLoadTypes({ schema: name, loadTypes: localActiveTypes, tableNames }));
      dispatch(setSchemaScdType({ schema: name, scdType: localScdType, tableNames }));
      dispatch(setSchemaCronSchedule({ schema: name, cronSchedule: localCron, tableNames }));
    } else {
      dispatch(setTableLoadTypes({ tableName: name, loadTypes: localActiveTypes }));
      dispatch(setTableScdType({ tableName: name, scdType: localScdType }));
      dispatch(setTableCronSchedule({ tableName: name, cronSchedule: localCron }));
    }
    onClose();
  };

  return (
    <>
      <div className="batch-drawer-overlay" onClick={onClose} />
      <div className="batch-drawer" style={{ width: "400px", display: "flex", flexDirection: "column" }}>
        <div className="batch-drawer-header">
          <div style={{ display: "flex", alignItems: "center", gap: "0.5rem" }}>
            <span style={{ fontSize: "1rem", fontWeight: "600", color: "#fff" }}>{title}</span>
            <span className="batch-tag">{name}</span>
          </div>
          <button className="batch-drawer-close" onClick={onClose}>✕</button>
        </div>

        <div className="batch-drawer-content" style={{ flex: 1 }}>
          <div className="batch-drawer-section">
            <p className="batch-drawer-section-title">LOAD STRATEGY</p>
            <div className="batch-form-group">
              <label className="batch-label" style={{ marginBottom: "0.75rem" }}>
                Load type
              </label>
              <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem" }}>
                {LOAD_TYPES.map((t) => {
                  const isActive = localActiveTypes.includes(t);
                  return (
                    <label 
                      key={t} 
                      style={{ 
                        display: "flex", 
                        alignItems: "center", 
                        gap: "0.5rem", 
                        cursor: "pointer", 
                        color: isActive ? "#fff" : "rgba(255,255,255,0.7)" 
                      }}
                    >
                      <input 
                        type="checkbox" 
                        className="batch-checkbox" 
                        checked={isActive} 
                        onChange={() => toggleType(t)} 
                      />
                      {t === "FULL_LOAD" ? "Full load" : "Incremental"}
                    </label>
                  );
                })}
              </div>
            </div>

            {localActiveTypes.includes("INCREMENTAL") && (
              <>
                <div className="batch-form-group" style={{ marginTop: "1.5rem" }}>
                  <label className="batch-label">SCD Type</label>
                  <div className="batch-toggle-btn-group">
                    {SCD_TYPES.map((s) => (
                      <button
                        key={s}
                        className={`batch-toggle-btn ${localScdType === s ? "active" : ""}`}
                        onClick={() => setLocalScdType(s)}
                      >
                        SCD {s}
                      </button>
                    ))}
                  </div>
                </div>

                <div className="batch-form-group" style={{ marginTop: "1rem" }}>
                  <label className="batch-label">Cron schedule</label>
                  <input
                    className="batch-input"
                    placeholder="0 2 * * *"
                    value={localCron}
                    onChange={(e) => setLocalCron(e.target.value)}
                  />
                </div>
              </>
            )}

          </div>
        </div>

        <div className="batch-drawer-footer">
          <AppButton variant="ghost" onClick={onClose}>
            Cancel
          </AppButton>
          <AppButton variant="primary" onClick={handleSave}>
            Save settings
          </AppButton>
        </div>
      </div>
    </>
  );
};

export default BatchSchemaSettingsDrawer;
