import React from "react";

const StatusDot = ({ status = "pending" }) => (
  <span className={`status-dot status-dot--${String(status).toLowerCase()}`} />
);

export default StatusDot;
