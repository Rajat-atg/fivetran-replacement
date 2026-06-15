import React from "react";

const StatCard = ({ value, label, colorCls }) => (
  <div className="unified-stat-card">
    <div className="unified-stat-label">{label}</div>
    <div className={`unified-stat-value ${colorCls}`}>{value}</div>
  </div>
);

export default StatCard;
