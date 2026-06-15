import React from "react";
import { Button } from "antd";

const VARIANT_PROPS = {
  primary:   { type: "primary" },
  secondary: { type: "default" },
  danger:    { type: "primary", danger: true },
  ghost:     { type: "ghost" },
  link:      { type: "link" },
  success:   { type: "primary", className: "btn--green" },
  text:      { type: "text" },
};

const AppButton = ({ variant = "primary", children, ...props }) => (
  <Button {...VARIANT_PROPS[variant]} {...props}>
    {children}
  </Button>
);

export default AppButton;
