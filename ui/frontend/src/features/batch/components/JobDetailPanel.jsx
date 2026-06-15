import { Card, Tag, Typography, Divider, Checkbox, Progress, Space } from "antd";
import { 
  PlayCircleOutlined, 
  PauseOutlined, 
  ReloadOutlined, 
  DeleteOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  SyncOutlined
} from "@ant-design/icons";
import { AppButton } from "@/components/ui";
import "./JobDetailPanel.css";

const { Text, Title } = Typography;

const JobDetailPanel = ({ job, onClose }) => {
  if (!job) {
    return (
      <div className="job-detail-panel empty">
        <Text type="secondary">Select a job to view details</Text>
      </div>
    );
  }

  const getStatusIcon = (status) => {
    switch (status) {
      case "Success":
        return <CheckCircleOutlined style={{ color: "#3B6D11" }} />;
      case "Manual":
        return <ClockCircleOutlined style={{ color: "#185FA5" }} />;
      case "Running":
        return <SyncOutlined spin style={{ color: "#3B6D11" }} />;
      default:
        return null;
    }
  };

  return (
    <div className="job-detail-panel">
      <div className="panel-header">
        <div>
          <Title level={4} style={{ margin: 0 }}>
            {job.name}
          </Title>
          <Text type="secondary" style={{ fontSize: 12 }}>
            {job.sourcePath}
          </Text>
        </div>
        <div style={{ display: "flex", gap: 8, alignItems: "center" }}>
          <Tag color={job.status === "Running" ? "success" : "default"}>
            {job.status}
          </Tag>
          <Tag color={job.loadType === "Incremental" ? "purple" : "blue"}>
            {job.loadType}
          </Tag>
        </div>
      </div>

      <div className="panel-actions">
        <AppButton 
          variant="success"
          icon={<PlayCircleOutlined />}
          className="job-detail-trigger-btn"
        >
          Trigger full load
        </AppButton>
        <AppButton 
          variant="secondary"
          icon={<PauseOutlined />}
        >
          Pause
        </AppButton>
      </div>

      <div className="panel-actions">
        <AppButton 
          variant="secondary"
          icon={<ReloadOutlined />}
        >
          Refresh schema
        </AppButton>
        <AppButton 
          variant="danger"
          icon={<DeleteOutlined />}
        >
          Destroy
        </AppButton>
      </div>

      <Divider style={{ margin: "16px 0" }} />

      <div className="config-section">
        <Text strong>Job config</Text>
        <div className="config-rows">
          <ConfigRow label="Schedule" value={job.schedule} mono />
          <ConfigRow label="BQ Dataset" value={job.bqDataset} />
          <ConfigRow label="Load type" value={job.loadType} />
          <ConfigRow label="Watermark column" value={job.watermarkColumn} color="#7C3AED" />
          <ConfigRow label="Filter condition" value={job.filterCondition} mono color="#185FA5" />
          <ConfigRow label="Audit fields" value={job.auditFields} />
        </div>
      </div>

      <Divider style={{ margin: "16px 0" }} />

      <div className="config-section">
        <Text strong>Column config</Text>
        <div className="column-table">
          <div className="column-header">
            <Text type="secondary" style={{ fontSize: 11, flex: 1 }}>Column</Text>
            <Text type="secondary" style={{ fontSize: 11, width: 80 }}>Type</Text>
            <Text type="secondary" style={{ fontSize: 11, width: 40 }}>PK</Text>
            <Text type="secondary" style={{ fontSize: 11, width: 40 }}>NN</Text>
            <Text type="secondary" style={{ fontSize: 11, width: 60 }}>Filter</Text>
          </div>
          {job.columns?.map((col, idx) => (
            <div key={idx} className="column-row">
              <div style={{ flex: 1, display: "flex", alignItems: "center", gap: 6 }}>
                <Text style={{ fontSize: 13 }}>{col.name}</Text>
                {col.isPK && <Tag color="blue" style={{ fontSize: 10, padding: "0 4px" }}>PK</Tag>}
                {col.isWM && <Tag color="purple" style={{ fontSize: 10, padding: "0 4px" }}>WM</Tag>}
              </div>
              <Text type="secondary" style={{ fontSize: 12, width: 80 }}>{col.type}</Text>
              <div style={{ width: 40, textAlign: "center" }}>
                <Checkbox checked={col.isPK} disabled />
              </div>
              <div style={{ width: 40, textAlign: "center" }}>
                <Checkbox checked={col.isNN} disabled />
              </div>
              <div style={{ width: 60 }}>
                {col.filter ? (
                  <Tag color="blue" style={{ fontSize: 10 }}>{col.filter}</Tag>
                ) : (
                  <Text type="secondary">—</Text>
                )}
              </div>
            </div>
          ))}
        </div>
      </div>

      <Divider style={{ margin: "16px 0" }} />

      <div className="config-section">
        <Text strong>DQ rules</Text>
        <div className="dq-rules">
          {job.dqRules?.map((rule, idx) => (
            <Tag key={idx} color="success" icon={<span style={{ color: "#3B6D11" }}>●</span>}>
              {rule}
            </Tag>
          ))}
        </div>
      </div>

      <Divider style={{ margin: "16px 0" }} />

      <div className="config-section">
        <Text strong>Recent runs</Text>
        <div className="recent-runs">
          {job.recentRuns?.map((run, idx) => (
            <div key={idx} className="run-item">
              <div className="run-info">
                <Text strong style={{ fontSize: 14 }}>#{run.id}</Text>
                <Text type="secondary" style={{ fontSize: 12 }}>
                  {run.time} · {run.duration}
                </Text>
              </div>
              <div className="run-status">
                <Text type="secondary" style={{ fontSize: 12 }}>{run.rows} rows</Text>
                <Tag 
                  color={run.status === "Success" ? "success" : "blue"}
                  icon={getStatusIcon(run.status)}
                >
                  {run.status}
                </Tag>
              </div>
            </div>
          ))}
        </div>
      </div>

      {job.currentRun && (
        <>
          <Divider style={{ margin: "16px 0" }} />
          <div className="config-section">
            <Text strong>Current run</Text>
            <div className="current-run">
              <div className="run-progress-header">
                <Text style={{ fontSize: 12 }}>{job.currentRun.steps}</Text>
                <Text strong style={{ fontSize: 13, color: "#3B6D11" }}>
                  {job.currentRun.stepCount}
                </Text>
              </div>
              <Progress 
                percent={job.currentRun.progress} 
                strokeColor="#3B6D11"
                showInfo={false}
                size="small"
              />
              <Text type="secondary" style={{ fontSize: 11 }}>
                {job.currentRun.message}
              </Text>
            </div>
          </div>
        </>
      )}
    </div>
  );
};

const ConfigRow = ({ label, value, mono = false, color }) => (
  <div className="config-row">
    <Text type="secondary" style={{ fontSize: 12 }}>{label}</Text>
    <Text 
      style={{ 
        fontSize: 13, 
        fontFamily: mono ? "'Monaco', 'Menlo', monospace" : undefined,
        color: color || undefined
      }}
    >
      {value}
    </Text>
  </div>
);

export default JobDetailPanel;
