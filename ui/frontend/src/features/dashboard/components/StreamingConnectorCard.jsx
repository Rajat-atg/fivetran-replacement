import React from "react";
import { Tag } from "antd";
import { DatabaseOutlined } from "@ant-design/icons";

const formatStreamingConnectorType = (connector) => {
  const sinkType = connector.sink_type || "";
  if (connector.type === "aws_sqs_source") return "AWS SQS Source";
  if (sinkType === "pubsub" || connector.type === "gcp_pubsub_sink") return "Pub/Sub Sink";
  if (
    sinkType === "bigquery_storage_write" ||
    sinkType === "bigquery" ||
    connector.type?.includes("bq")
  ) {
    return "BigQuery Sink";
  }
  return String(connector.type || "Streaming Connector").replace(/_/g, " ");
};

const StreamingConnectorCard = ({ connector, selected, onClick }) => {
  const detail =
    connector.queue_url ||
    connector.destination ||
    connector.aws_region ||
    connector.project_id ||
    "No endpoint configured";

  return (
    <div
      className={`connector-card ${selected ? "connector-card--selected" : ""}`}
      onClick={onClick}
    >
      <div className="connector-card__header">
        <DatabaseOutlined className="connector-card__icon" />
        <Tag color={connector.is_validated ? "success" : "default"}>{connector.status}</Tag>
      </div>
      <div className="connector-card__body">
        <span className="connector-card__name">{connector.name}</span>
        <span className="connector-card__type">{formatStreamingConnectorType(connector)}</span>
        <span className="connector-card__host">{detail}</span>
      </div>
      <div className="connector-card__footer">
        <span className="connector-card__meta">
          {connector.activePipelines || 0} active{" "}
          {(connector.activePipelines || 0) === 1 ? "pipeline" : "pipelines"}
        </span>
        {selected && (
          <Tag color="success" className="connector-card__selected-tag">
            Selected
          </Tag>
        )}
      </div>
    </div>
  );
};

export default StreamingConnectorCard;
