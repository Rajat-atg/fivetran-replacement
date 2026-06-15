import { useState } from "react";
import { Input, Select, Alert } from "antd";
import { EyeOutlined, EyeInvisibleOutlined } from "@ant-design/icons";
import { AWS_REGIONS } from "../../../utils/constants";

const SQSConnectionForm = ({ sqs, onFieldChange }) => {
  const [showKey, setShowKey] = useState(false);

  return (
    <>
      <div className="batch-source-form-grid">
        <div className="batch-source-form-group">
          <label className="batch-source-label">AWS Region</label>
          <Select
            value={sqs.aws_region}
            onChange={(value) => onFieldChange("aws_region", value)}
            options={AWS_REGIONS.map((r) => ({ value: r, label: r }))}
            style={{ width: "100%" }}
          />
        </div>

        <div className="batch-source-form-group">
          <label className="batch-source-label">GCP Project ID</label>
          <Input
            placeholder="my-gcp-project"
            value={sqs.gcp_project_id}
            onChange={(e) => onFieldChange("gcp_project_id", e.target.value)}
          />
        </div>

        <div className="batch-source-form-group full-width">
          <label className="batch-source-label">SQS Queue URL</label>
          <Input
            placeholder="https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
            value={sqs.sqs_queue_url}
            onChange={(e) => onFieldChange("sqs_queue_url", e.target.value)}
          />
        </div>

        <div className="batch-source-form-group">
          <label className="batch-source-label">AWS Access Key ID</label>
          <Input
            placeholder="AKIA…"
            value={sqs.aws_access_key_id}
            onChange={(e) => onFieldChange("aws_access_key_id", e.target.value)}
          />
        </div>

        <div className="batch-source-form-group">
          <label className="batch-source-label">AWS Secret Access Key</label>
          <Input.Password
            placeholder="••••••••"
            value={sqs.aws_secret_access_key}
            onChange={(e) =>
              onFieldChange("aws_secret_access_key", e.target.value)
            }
            iconRender={(visible) =>
              visible ? <EyeOutlined /> : <EyeInvisibleOutlined />
            }
            visibilityToggle={{
              visible: showKey,
              onVisibleChange: setShowKey,
            }}
          />
        </div>
      </div>

      <Alert
        message={
          <span>
            💡 Either plaintext keys (<code>aws_access_key_id</code> /{" "}
            <code>aws_secret_access_key</code>) or Secret Manager refs (
            <code>aws_access_key_secret_id</code> /{" "}
            <code>aws_secret_access_key_secret_id</code>) may be provided.
          </span>
        }
        type="info"
        showIcon={false}
        className="batch-source-info-box"
      />
    </>
  );
};

export default SQSConnectionForm;
