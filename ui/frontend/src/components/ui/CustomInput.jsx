import React from "react";
import { Input, InputNumber, Select, Tooltip } from "antd";
import colors from "../../theme/colors";

const InfoIcon = () => (
  <svg width="13" height="13" viewBox="0 0 13 13" fill="none" style={{ cursor: "default" }}>
    <circle cx="6.5" cy="6.5" r="5.5" stroke={colors.gray500} strokeWidth="1.1" />
    <path d="M6.5 5.5v3.5M6.5 4.2v.3" stroke={colors.gray500} strokeWidth="1.1" strokeLinecap="round" />
  </svg>
);

/**
 * CustomInput — project-wide input with label, tooltip, monospace option
 *
 * Props:
 *   label, required, tooltip, hint, placeholder, value, onChange
 *   type: "text" | "password" | "select" | "number"
 *   options: [{ value, label }]  (for type="select")
 *   monospace: boolean
 *   style: object
 */
const CustomInput = ({
  label,
  required,
  tooltip,
  hint,
  placeholder,
  value,
  onChange,
  type = "text",
  options = [],
  monospace = false,
  style = {},
  error,
  getPopupContainer,
}) => {
  const monoStyle = monospace
    ? { fontFamily: "'JetBrains Mono', monospace", fontSize: 13 }
    : {};

  const renderInput = () => {
    if (type === "password") {
      return (
        <Input.Password
          placeholder={placeholder}
          value={value}
          onChange={(e) => onChange(e.target.value)}
          style={{ ...monoStyle }}
        />
      );
    }
    if (type === "select") {
      return (
        <Select
          placeholder={placeholder}
          value={value}
          onChange={onChange}
          options={options}
          showSearch
          optionFilterProp="label"
          style={{ width: "100%", fontFamily: monoStyle.fontFamily }}
          styles={{
        popup: {
          root: {
            backgroundColor: '#6696eaff',
            border: '1px solid rgba(255,255,255,0.08)',
          }
        }
      }}
          getPopupContainer={getPopupContainer || (() => document.body)}
        />
      );
    }
    if (type === "number") {
      return (
        <InputNumber
          placeholder={placeholder}
          value={value}
          onChange={(v) => onChange(v)}
          min={0}
          style={{ width: "100%", ...monoStyle }}
        />
      );
    }
    return (
      <Input
        placeholder={placeholder}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        style={{ ...monoStyle }}
      />
    );
  };

  return (
    <div style={{ marginBottom: 18, ...style }}>
      {label && (
        <div style={{ display: "flex", alignItems: "center", gap: 6, marginBottom: 6 }}>
          <label style={{
            fontSize: 11,
            fontWeight: 700,
            color: colors.gray300,
            letterSpacing: "0.07em",
            textTransform: "uppercase",
          }}>
            {label}
            {required && <span style={{ color: colors.red500, marginLeft: 3 }}>*</span>}
          </label>
          {tooltip && (
            <Tooltip title={tooltip} placement="right">
              <span style={{ display: "flex", alignItems: "center" }}><InfoIcon /></span>
            </Tooltip>
          )}
        </div>
      )}
      {renderInput()}
      {hint && (
        <p style={{
          margin: "5px 0 0",
          fontSize: 12,
          color: colors.gray500,
          lineHeight: 1.4,
        }}>
          {hint}
        </p>
      )}
      {error && (
        <p style={{
          margin: "5px 0 0",
          fontSize: 12,
          color: colors.red500,
          fontWeight: 500,
        }}>
          {error}
        </p>
      )}
    </div>
  );
};

export default CustomInput;
