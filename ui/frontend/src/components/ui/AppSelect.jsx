import React from "react";
import { Select } from "antd";

const AppSelect = ({ options = [], placeholder = "Select...", ...props }) => (
  <Select
    placeholder={placeholder}
    options={options}
    style={{ minWidth: 140 }}
    {...props}
  />
);

export default AppSelect;
