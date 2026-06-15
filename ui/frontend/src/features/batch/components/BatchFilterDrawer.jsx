import { useState } from "react";
import { useDispatch } from "react-redux";
import { setTableFilter } from "../batchPipelineSlice";
import { AppButton } from "@/components/ui";
import "./BatchFilterDrawer.css";

const BatchFilterDrawer = ({ isOpen, onClose, tableName, columns }) => {
  const dispatch = useDispatch();
  const [filterConditions, setFilterConditions] = useState([
    { id: 1, col: "", op: "", val: "", val2: "", relativeAmount: 7, relativeUnit: "days" }
  ]);

  // ─── Helper Functions ────────────────────────────────────────────────────
  const normalizeDataType = (dataType) => {
    if (!dataType || typeof dataType !== "string") return "string";
    // Remove length/precision suffixes and convert to lowercase
    const normalized = dataType.toLowerCase().replace(/\(.*?\)/g, "").trim();
    
    // Treat "timestamp without time zone" as "date"
    if (normalized === "timestamp without time zone") {
      return "date";
    }
    
    return normalized;
  };

  const getOperatorsForType = (dataType) => {
    const normalized = normalizeDataType(dataType);
    
    // String types
    if (["uuid", "varchar", "char", "text", "string", "nvarchar", "clob", "enum"].includes(normalized)) {
      return [
        { value: "=", label: "Equal to" },
        { value: "!=", label: "Not equal to" },
        { value: "LIKE", label: "Contains" },
        { value: "NOT LIKE", label: "Does not contain" },
        { value: "STARTS_WITH", label: "Starts with" },
        { value: "ENDS_WITH", label: "Ends with" },
        { value: "IS NULL", label: "Is null" },
        { value: "IS NOT NULL", label: "Is not null" },
        { value: "= ''", label: "Is empty" },
        { value: "!= ''", label: "Is not empty" },
      ];
    }
    
    // Numeric types
    if (["integer", "int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "numeric", "real", "money"].includes(normalized)) {
      return [
        { value: "=", label: "Equal to" },
        { value: "!=", label: "Not equal to" },
        { value: ">", label: "Greater than" },
        { value: "<", label: "Less than" },
        { value: ">=", label: "Greater than or equal" },
        { value: "<=", label: "Less than or equal" },
        { value: "BETWEEN", label: "Between" },
        { value: "IS NULL", label: "Is null" },
        { value: "IS NOT NULL", label: "Is not null" },
      ];
    }
    
    // Boolean types
    if (["boolean", "bool"].includes(normalized)) {
      return [
        { value: "= TRUE", label: "Is true" },
        { value: "= FALSE", label: "Is false" },
        { value: "IS NULL", label: "Is null" },
        { value: "IS NOT NULL", label: "Is not null" },
      ];
    }
    
    // Date types
    if (["date"].includes(normalized)) {
      return [
        { value: "=", label: "Equal to" },
        { value: "!=", label: "Not equal to" },
        { value: ">", label: "After" },
        { value: "<", label: "Before" },
        { value: ">=", label: "On or after" },
        { value: "<=", label: "On or before" },
        { value: "BETWEEN", label: "Between" },
        { value: "RELATIVE_GTE", label: "Greater than last N" },
        { value: "RELATIVE_LT", label: "Older than last N" },
        { value: "IS NULL", label: "Is null" },
        { value: "IS NOT NULL", label: "Is not null" },
      ];
    }
    
    // Timestamp/datetime types
    if (["timestamp", "datetime", "timestamptz"].includes(normalized)) {
      return [
        { value: "=", label: "Equal to" },
        { value: "!=", label: "Not equal to" },
        { value: ">", label: "After" },
        { value: "<", label: "Before" },
        { value: ">=", label: "On or after" },
        { value: "<=", label: "On or before" },
        { value: "BETWEEN", label: "Between" },
        { value: "RELATIVE_GTE", label: "Greater than last N" },
        { value: "RELATIVE_LT", label: "Older than last N" },
        { value: "IS NULL", label: "Is null" },
        { value: "IS NOT NULL", label: "Is not null" },
      ];
    }
    
    // JSON types
    if (["json", "jsonb"].includes(normalized)) {
      return [
        { value: "KEY_EXISTS", label: "Key exists" },
        { value: "KEY_EQUALS", label: "Key equals" },
        { value: "CONTAINS", label: "Contains" },
        { value: "IS NULL", label: "Is null" },
        { value: "IS NOT NULL", label: "Is not null" },
      ];
    }
    
    // Default to string operators
    return [
      { value: "=", label: "Equal to" },
      { value: "!=", label: "Not equal to" },
      { value: "IS NULL", label: "Is null" },
      { value: "IS NOT NULL", label: "Is not null" },
    ];
  };

  const getValueLabelForType = (dataType) => {
    const normalized = normalizeDataType(dataType);
    
    if (["uuid", "varchar", "char", "text", "string", "nvarchar", "clob", "enum"].includes(normalized)) {
      return "String Value";
    }
    if (["integer", "int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "numeric", "real", "money"].includes(normalized)) {
      return "Number Value";
    }
    if (["boolean", "bool"].includes(normalized)) {
      return "Boolean Value";
    }
    if (["date"].includes(normalized)) {
      return "Date Value";
    }
    if (["timestamp", "datetime", "timestamptz"].includes(normalized)) {
      return "Timestamp Value";
    }
    if (["json", "jsonb"].includes(normalized)) {
      return "JSON Path / Value";
    }
    return "Value";
  };

  const shouldHideValueInput = (operator) => {
    return ["IS NULL", "IS NOT NULL", "= TRUE", "= FALSE", "= ''", "!= ''", "KEY_EXISTS"].includes(operator);
  };

  const shouldShowTwoInputs = (operator) => {
    return operator === "BETWEEN";
  };

  const shouldShowRelativeDateInputs = (operator) => {
    return ["RELATIVE_GTE", "RELATIVE_LT"].includes(operator);
  };

  const getInputTypeForColumn = (dataType, operator) => {
    const normalized = normalizeDataType(dataType);
    
    if (shouldHideValueInput(operator) || shouldShowRelativeDateInputs(operator)) return "none";
    if (shouldShowTwoInputs(operator)) return "between";
    
    if (["integer", "int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "numeric", "real", "money"].includes(normalized)) {
      return "number";
    }
    if (["date"].includes(normalized)) {
      return "date";
    }
    if (["timestamp", "datetime", "timestamptz"].includes(normalized)) {
      return "datetime-local";
    }
    if (["boolean", "bool"].includes(normalized)) {
      return "boolean";
    }
    return "text";
  };

  const buildFilterString = (conditions, cols) => {
    const parts = conditions
      .filter(c => c.col && c.op)
      .map(c => {
        const colDef = cols.find(col => {
          const name = typeof col === "string" ? col : (col.column_name || col.name);
          return name === c.col;
        });
        const dataType = typeof colDef === "object" ? (colDef.data_type || colDef.source_type || "string") : "string";
        const normalized = normalizeDataType(dataType);
        
        // Handle operators that don't need values
        if (shouldHideValueInput(c.op)) {
          if (c.op === "= TRUE") return `${c.col} = TRUE`;
          if (c.op === "= FALSE") return `${c.col} = FALSE`;
          if (c.op === "= ''") return `${c.col} = ''`;
          if (c.op === "!= ''") return `${c.col} != ''`;
          if (c.op === "KEY_EXISTS") return `${c.col} ? '${c.val}'`;
          return `${c.col} ${c.op}`;
        }
        
        // Handle BETWEEN
        if (c.op === "BETWEEN" && c.val && c.val2) {
          if (["integer", "int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "numeric", "real", "money"].includes(normalized)) {
            return `${c.col} BETWEEN ${c.val} AND ${c.val2}`;
          }
          return `${c.col} BETWEEN '${c.val}' AND '${c.val2}'`;
        }

        if (shouldShowRelativeDateInputs(c.op)) {
          const amount = Number(c.relativeAmount || c.val || 0);
          const unit = String(c.relativeUnit || "days").toLowerCase();
          const safeUnit = ["hours", "days", "weeks", "months"].includes(unit) ? unit : "days";
          if (amount > 0) {
            const anchor = ["timestamp", "datetime", "timestamptz"].includes(normalized)
              ? "CURRENT_TIMESTAMP"
              : "CURRENT_DATE";
            const op = c.op === "RELATIVE_GTE" ? ">=" : "<";
            return `${c.col} ${op} ${anchor} - INTERVAL '${amount} ${safeUnit}'`;
          }
        }
        
        // Handle LIKE operators
        if (c.op === "LIKE" && c.val) {
          return `${c.col} LIKE '%${c.val}%'`;
        }
        if (c.op === "NOT LIKE" && c.val) {
          return `${c.col} NOT LIKE '%${c.val}%'`;
        }
        if (c.op === "STARTS_WITH" && c.val) {
          return `${c.col} LIKE '${c.val}%'`;
        }
        if (c.op === "ENDS_WITH" && c.val) {
          return `${c.col} LIKE '%${c.val}'`;
        }
        
        // Handle JSON operators
        if (c.op === "KEY_EQUALS" && c.val) {
          return `${c.col}->>'${c.val.split('=')[0].trim()}' = '${c.val.split('=')[1]?.trim() || ""}'`;
        }
        if (c.op === "CONTAINS" && c.val) {
          if (["json", "jsonb"].includes(normalized)) {
            return `${c.col} @> '${c.val}'`;
          }
          return `${c.col} LIKE '%${c.val}%'`;
        }
        
        // Handle standard operators
        if (c.val) {
          if (["integer", "int", "bigint", "smallint", "tinyint", "float", "double", "decimal", "numeric", "real", "money"].includes(normalized)) {
            return `${c.col} ${c.op} ${c.val}`;
          }
          return `${c.col} ${c.op} '${c.val}'`;
        }
        
        return null;
      })
      .filter(Boolean);
    
    return parts.join(" AND ");
  };

  // ─── Event Handlers ──────────────────────────────────────────────────────
  const handleColumnChange = (conditionId, newCol) => {
    const colDef = columns.find(c => {
      const name = typeof c === "string" ? c : (c.column_name || c.name);
      return name === newCol;
    });
    const dataType = typeof colDef === "object" ? (colDef.data_type || colDef.source_type || "string") : "string";
    const operators = getOperatorsForType(dataType);
    
    setFilterConditions(prev => prev.map(cond => 
      cond.id === conditionId 
        ? { ...cond, col: newCol, op: operators[0]?.value || "", val: "", val2: "", relativeAmount: 7, relativeUnit: "days" }
        : cond
    ));
  };

  const handleOperatorChange = (conditionId, newOp) => {
    setFilterConditions(prev => prev.map(cond => 
      cond.id === conditionId 
        ? { ...cond, op: newOp, val: "", val2: "", relativeAmount: 7, relativeUnit: "days" }
        : cond
    ));
  };

  const handleValueChange = (conditionId, field, value) => {
    setFilterConditions(prev => prev.map(cond => 
      cond.id === conditionId 
        ? { ...cond, [field]: value }
        : cond
    ));
  };

  const addFilterCondition = () => {
    const newId = Math.max(...filterConditions.map(c => c.id), 0) + 1;
    setFilterConditions(prev => [...prev, { id: newId, col: "", op: "", val: "", val2: "", relativeAmount: 7, relativeUnit: "days" }]);
  };

  const removeFilterCondition = (conditionId) => {
    if (filterConditions.length > 1) {
      setFilterConditions(prev => prev.filter(c => c.id !== conditionId));
    }
  };

  const handleClose = () => {
    setFilterConditions([{ id: 1, col: "", op: "", val: "", val2: "", relativeAmount: 7, relativeUnit: "days" }]);
    onClose();
  };

  const handleSaveAndApply = () => {
    const filterString = buildFilterString(filterConditions, columns);
    dispatch(setTableFilter({ tableName, filter: filterString }));
    handleClose();
  };

  if (!isOpen) return null;

  return (
    <>
      <div className="batch-drawer-overlay" onClick={handleClose} />
      <div className="batch-drawer" style={{ width: "520px" }}>
        <div className="batch-drawer-header">
          <div>
            <h3 style={{ margin: 0, fontSize: "1.2rem", color: "#fff", display: "flex", alignItems: "center", gap: "0.5rem" }}>
              Create a new filter <span className="batch-tag">Beta</span>
            </h3>
            <p style={{ margin: "4px 0 0", fontSize: "0.85rem", color: "rgba(255,255,255,0.5)" }}>
              Define which rows to include in your initial sync
            </p>
          </div>
          <button className="batch-drawer-close" onClick={handleClose}>✕</button>
        </div>
        <div className="batch-drawer-content">
          <div className="batch-form-group">
            <label className="batch-label">Table</label>
            <input type="text" className="batch-input" value={tableName} disabled style={{ background: "rgba(255,255,255,0.02)", color: "rgba(255,255,255,0.4)" }} />
            <p style={{ fontSize: "0.75rem", color: "rgba(255,255,255,0.4)" }}>The table cannot be changed. To use another table, please close this window and create a new filter for that table.</p>
          </div>
          
          {/* Render each condition */}
          {filterConditions.map((condition, index) => {
            const colDef = columns.find(c => {
              const name = typeof c === "string" ? c : (c.column_name || c.name);
              return name === condition.col;
            });
            const dataType = typeof colDef === "object" ? (colDef.data_type || colDef.source_type || "string") : "string";
            const operators = condition.col ? getOperatorsForType(dataType) : [];
            const inputType = condition.col && condition.op ? getInputTypeForColumn(dataType, condition.op) : "text";
            const valueLabel = condition.col ? getValueLabelForType(dataType) : "Value";
            
            return (
              <div key={condition.id} className="batch-card" style={{ background: "rgba(255,255,255,0.02)", padding: "1.25rem", marginBottom: "1rem" }}>
                <div style={{ display: "flex", justifyContent: "space-between", marginBottom: "1rem", alignItems: "center" }}>
                  <span style={{ fontSize: "0.95rem", fontWeight: 600 }}>Condition {index + 1}</span>
                  {filterConditions.length > 1 && (
                    <AppButton 
                      variant="ghost"
                      size="small"
                      onClick={() => removeFilterCondition(condition.id)}
                      className="batch-filter-remove-btn"
                      danger
                    >
                      Remove
                    </AppButton>
                  )}
                </div>
                
                {/* Column selector */}
                <div className="batch-form-group" style={{ marginBottom: "1.25rem" }}>
                  <label className="batch-label">Column</label>
                  <select 
                    className="batch-select" 
                    value={condition.col} 
                    onChange={(e) => handleColumnChange(condition.id, e.target.value)}
                  >
                    <option value="">Select a column</option>
                    {columns.map((c) => {
                      const name = typeof c === "string" ? c : (c.column_name || c.name);
                      const ctype = typeof c === "object" ? (c.data_type || c.source_type || "String") : "String";
                      return <option key={name} value={name}>{name} - {ctype}</option>;
                    })}
                  </select>
                  <p style={{ fontSize: "0.75rem", color: "rgba(255,255,255,0.4)" }}>Select a column to define a filter condition.</p>
                </div>
                
                {/* Operator selector */}
                {condition.col && (
                  <div className="batch-form-group" style={{ marginBottom: "1.25rem" }}>
                    <label className="batch-label">Operator</label>
                    <select 
                      className="batch-select" 
                      value={condition.op} 
                      onChange={(e) => handleOperatorChange(condition.id, e.target.value)}
                    >
                      {operators.map(op => (
                        <option key={op.value} value={op.value}>{op.label}</option>
                      ))}
                    </select>
                    <p style={{ fontSize: "0.75rem", color: "rgba(255,255,255,0.4)" }}>Define a filter expression to identify which rows are included in your sync.</p>
                  </div>
                )}
                
                {/* Relative date input(s) */}
                {condition.col && condition.op && shouldShowRelativeDateInputs(condition.op) && (
                  <div className="batch-form-group" style={{ marginBottom: "1.25rem" }}>
                    <label className="batch-label">Relative Date Window</label>
                    <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: "0.5rem" }}>
                      <input
                        type="number"
                        min="1"
                        className="batch-input"
                        value={condition.relativeAmount}
                        onChange={(e) => handleValueChange(condition.id, "relativeAmount", e.target.value)}
                        placeholder="7"
                      />
                      <select
                        className="batch-select"
                        value={condition.relativeUnit}
                        onChange={(e) => handleValueChange(condition.id, "relativeUnit", e.target.value)}
                      >
                        <option value="hours">Hours</option>
                        <option value="days">Days</option>
                        <option value="weeks">Weeks</option>
                        <option value="months">Months</option>
                      </select>
                    </div>
                    <p style={{ fontSize: "0.75rem", color: "rgba(255,255,255,0.4)" }}>
                      Example: greater than last 7 days becomes <code>{condition.col} &gt;= CURRENT_TIMESTAMP - INTERVAL '7 days'</code>.
                    </p>
                  </div>
                )}

                {/* Value input(s) */}
                {condition.col && condition.op && inputType !== "none" && (
                  <div className="batch-form-group" style={{ marginBottom: "1.25rem" }}>
                    <label className="batch-label">{valueLabel}</label>
                    
                    {inputType === "between" ? (
                      <div style={{ display: "grid", gridTemplateColumns: "1fr auto 1fr", gap: "0.5rem", alignItems: "center" }}>
                        <input 
                          type={normalizeDataType(dataType).includes("date") ? "date" : normalizeDataType(dataType).includes("timestamp") || normalizeDataType(dataType).includes("datetime") ? "datetime-local" : "text"}
                          className="batch-input" 
                          value={condition.val} 
                          onChange={(e) => handleValueChange(condition.id, "val", e.target.value)} 
                          placeholder="From" 
                        />
                        <span style={{ color: "rgba(255,255,255,0.5)" }}>→</span>
                        <input 
                          type={normalizeDataType(dataType).includes("date") ? "date" : normalizeDataType(dataType).includes("timestamp") || normalizeDataType(dataType).includes("datetime") ? "datetime-local" : "text"}
                          className="batch-input" 
                          value={condition.val2} 
                          onChange={(e) => handleValueChange(condition.id, "val2", e.target.value)} 
                          placeholder="To" 
                        />
                      </div>
                    ) : inputType === "boolean" ? (
                      <select 
                        className="batch-select" 
                        value={condition.val} 
                        onChange={(e) => handleValueChange(condition.id, "val", e.target.value)}
                      >
                        <option value="">Select value</option>
                        <option value="TRUE">True</option>
                        <option value="FALSE">False</option>
                      </select>
                    ) : inputType === "date" ? (
                      <input 
                        type="date"
                        className="batch-input" 
                        value={condition.val} 
                        onChange={(e) => handleValueChange(condition.id, "val", e.target.value)} 
                      />
                    ) : inputType === "datetime-local" ? (
                      <input 
                        type="datetime-local"
                        className="batch-input" 
                        value={condition.val} 
                        onChange={(e) => handleValueChange(condition.id, "val", e.target.value)} 
                      />
                    ) : inputType === "number" ? (
                      <input 
                        type="number"
                        className="batch-input" 
                        value={condition.val} 
                        onChange={(e) => handleValueChange(condition.id, "val", e.target.value)} 
                        placeholder="Enter number..." 
                      />
                    ) : (
                      <input 
                        type="text"
                        className="batch-input" 
                        value={condition.val} 
                        onChange={(e) => handleValueChange(condition.id, "val", e.target.value)} 
                        placeholder={normalizeDataType(dataType).includes("json") ? "e.g. $.status or key=value" : "Type value..."} 
                      />
                    )}
                    
                    <p style={{ fontSize: "0.75rem", color: "rgba(255,255,255,0.4)" }}>
                      {inputType === "between" ? "Define the range for your filter." : `Define the ${valueLabel.toLowerCase()} you want to filter by.`}
                    </p>
                  </div>
                )}
              </div>
            );
          })}
          
          {/* Add condition button */}
          <AppButton 
            variant="secondary"
            size="small"
            onClick={addFilterCondition}
            className="batch-filter-add-btn"
          >
            And &nbsp; Create an additional condition
          </AppButton>
          
          {/* Footer actions */}
          <div className="batch-filter-footer">
            <span className="batch-filter-learn-more">Learn more ↗</span>
            <AppButton variant="ghost" onClick={handleClose}>
              Cancel
            </AppButton>
            <AppButton variant="primary" onClick={handleSaveAndApply}>
              Save and Apply
            </AppButton>
          </div>
        </div>
      </div>
    </>
  );
};

export default BatchFilterDrawer;
