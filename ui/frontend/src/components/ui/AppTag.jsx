import React from "react";
import { Tag } from "antd";
import {
  PlayCircleOutlined,
  PauseCircleOutlined,
  CloseCircleOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
} from "@ant-design/icons";

const STATUS_CONFIG = {
  running:    { color: "processing", icon: <PlayCircleOutlined /> },
  failed:     { color: "error",      icon: <CloseCircleOutlined /> },
  paused:     { color: "warning",    icon: <PauseCircleOutlined /> },
  succeeded:  { color: "success",    icon: <CheckCircleOutlined /> },
  pending:    { color: "default",    icon: <ClockCircleOutlined /> },
  "rolled back": { color: "warning", icon: <PauseCircleOutlined /> },
};

const AppTag = ({ status, children, ...props }) => {
  const config = STATUS_CONFIG[String(status || "").toLowerCase()] || STATUS_CONFIG.pending;
  return (
    <Tag color={config.color} icon={config.icon} {...props}>
      {children || status}
    </Tag>
  );
};

export default AppTag;
