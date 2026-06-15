import React from "react";
import { Input } from "antd";
import { SearchOutlined } from "@ant-design/icons";

const AppInput = ({ variant = "default", ...props }) => {
  if (variant === "search") {
    return <Input.Search prefix={<SearchOutlined />} allowClear {...props} />;
  }
  return <Input {...props} />;
};

export default AppInput;
