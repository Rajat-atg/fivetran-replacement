import React from "react";
import { Button } from "antd";

/**
 * CustomButton — project-wide button wrapper
 *
 * Props:
 *   variant:  "primary" | "secondary" | "danger" | "ghost"
 *   size:     "default" | "small" | "large"
 *   loading:  boolean
 *   disabled: boolean
 *   fullWidth: boolean
 *   icon:     string (emoji) or ReactNode
 *   onClick:  fn
 */
const variantMap = {
  primary:   { type: "primary",   danger: false },
  secondary: { type: "default",   danger: false },
  ghost:     { type: "text",      danger: false },
  danger:    { type: "primary",   danger: true  },
};

const CustomButton = ({
  children,
  variant = "primary",
  size = "default",
  loading = false,
  disabled = false,
  fullWidth = false,
  icon,
  onClick,
  style = {},
  ...rest
}) => {
  const { type, danger } = variantMap[variant] || variantMap.primary;

  return (
    <Button
      type={type}
      danger={danger}
      size={size === "small" ? "small" : size === "large" ? "large" : "middle"}
      loading={loading}
      disabled={disabled}
      onClick={onClick}
      icon={icon ? (typeof icon === "string" ? <span>{icon}</span> : icon) : undefined}
      style={{
        width: fullWidth ? "100%" : undefined,
        fontWeight: 600,
        fontFamily: "'DM Sans', sans-serif",
        ...style,
      }}
      {...rest}
    >
      {children}
    </Button>
  );
};

export default CustomButton;
