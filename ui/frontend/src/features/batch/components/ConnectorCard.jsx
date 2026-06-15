import React from "react";
import { Card, Tag, Typography, Button } from "antd";
import { DatabaseOutlined, PlusOutlined } from "@ant-design/icons";
import "./ConnectorCard.css";

const { Text } = Typography;

const ConnectorCard = ({ 
  connector, 
  selected = false, 
  isAddCard = false,
  onClick 
}) => {
  if (isAddCard) {
    return (
      <Card className="connector-card add-connector-card" onClick={onClick}>
        <div className="add-connector-content">
          <PlusOutlined style={{ fontSize: 32, color: "#6B829A" }} />
          <Text type="secondary">New connector</Text>
        </div>
      </Card>
    );
  }

  return (
    <Card 
      className={`connector-card ${selected ? "selected" : ""}`}
      onClick={onClick}
    >
      <div className="connector-header">
        <DatabaseOutlined style={{ fontSize: 24, color: "#185FA5" }} />
        <Tag color={connector.status === "Connected" ? "success" : "default"}>
          {connector.status}
        </Tag>
      </div>
      
      <div className="connector-body">
        <Text strong className="connector-name">
          {connector.type}
        </Text>
        <Text type="secondary" className="connector-id">
          {connector.name}
        </Text>
        <Text type="secondary" className="connector-host">
          {connector.host}
        </Text>
      </div>

      <div className="connector-footer">
        <Text type="secondary" style={{ fontSize: 12 }}>
          {connector.tables} tables · {connector.activeJobs} active jobs
        </Text>
        {selected && (
          <Tag color="success" style={{ fontSize: 11 }}>
            Selected
          </Tag>
        )}
      </div>
    </Card>
  );
};

export default ConnectorCard;
