import React from "react";
import { Card, Typography } from "antd";
import "./MetricCard.css";

const { Text, Title } = Typography;

const MetricCard = ({ label, value, color = "#185FA5", icon }) => {
  return (
    <Card className="metric-card" bordered={false}>
      <div className="metric-content">
        <Text type="secondary" className="metric-label">
          {label}
        </Text>
        <div className="metric-value-row">
          <Title level={2} className="metric-value" style={{ color, margin: 0 }}>
            {value}
          </Title>
          {icon && <span className="metric-icon">{icon}</span>}
        </div>
      </div>
    </Card>
  );
};

export default MetricCard;
