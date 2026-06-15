import { Drawer, Button, Tag, Divider, Space, Tooltip, message, Progress } from "antd";
import {
  PlayCircleOutlined,
  PauseOutlined,
  ReloadOutlined,
  DeleteOutlined,
  CheckCircleOutlined,
  ClockCircleOutlined,
  SyncOutlined,
  CloseOutlined,
  CloudUploadOutlined,
  LinkOutlined,
  CopyOutlined,
  EditOutlined,
  ThunderboltOutlined,
  DatabaseOutlined,
  HeartOutlined,
} from "@ant-design/icons";
import { formatDateTime, formatNumber } from "../../../utils/helpers";
import { getPipelineLogLinks } from "../utils/pipelineLogLinks";
import "./StreamPipelineDetailDrawer.css";

const copyValue = async (value, label) => {
  const text = String(value || "");
  if (!text) return;
  try {
    await navigator.clipboard.writeText(text);
    message.success(`${label} copied`);
  } catch {
    message.info(text);
  }
};

// ── Helper Functions ──────────────────────────────────────────────────────────
// Moved to utils/helpers.js

const StreamPipelineDetailDrawer = ({
  pipeline,
  health,
  healthLoading,
  healthError,
  open,
  onClose,
  onRedeploy,
  onPause,
  onResume,
  onDestroy,
  onEdit,
  actionLoading,
}) => {
  const pipelineId = pipeline?.pipeline_id || pipeline?.deployment_id || pipeline?.id;
  const lastRun = health?.last_run;
  const runStats = health?.run_stats_7d || {};
  const dqHealth = health?.dq_health_7d || {};
  const logLinks = getPipelineLogLinks(pipeline);
  const runtimeMode = String(pipeline?.runtime_mode || "cloud_function").toLowerCase();
  const isPaused = pipeline?.state === "paused";
  const runtimeActionHint = isPaused
    ? runtimeMode === "dataflow"
      ? "Starts a Terraform deployment to provision a new Dataflow job. This can take a few minutes."
      : "Starts a Terraform deployment to refresh runtime resources. This can take a few minutes."
    : runtimeMode === "dataflow"
      ? "Pauses ingestion and drains the active Dataflow job."
      : "Pauses the scheduler and stops active polling cleanly.";

  const getStatusIcon = (status) => {
    const statusLower = String(status || "").toLowerCase();
    if (statusLower.includes("run")) return <SyncOutlined spin style={{ color: "#4A90E2" }} />;
    if (statusLower.includes("fail") || statusLower.includes("err")) return <CloseOutlined style={{ color: "#EF4444" }} />;
    if (statusLower.includes("paus")) return <PauseOutlined style={{ color: "#FBBC04" }} />;
    if (statusLower.includes("succ") || statusLower.includes("comp")) return <CheckCircleOutlined style={{ color: "#34A853" }} />;
    return <ClockCircleOutlined style={{ color: "#6B829A" }} />;
  };

  const getStatusColor = (status) => {
    const statusLower = String(status || "").toLowerCase();
    if (statusLower.includes("run")) return "processing";
    if (statusLower.includes("fail") || statusLower.includes("err")) return "error";
    if (statusLower.includes("paus")) return "warning";
    if (statusLower.includes("succ") || statusLower.includes("comp")) return "success";
    return "default";
  };

  return (
    <Drawer
      title={
        pipeline ? (
          <div>
            <div style={{ fontSize: 16, fontWeight: 600, color: "#fff", marginBottom: 4 }}>
              {pipeline.name || pipelineId || "Untitled Pipeline"}
            </div>
            <div style={{ fontSize: 11, color: "#6B829A", fontFamily: "monospace", fontWeight: 400 }}>
              {pipelineId}
            </div>
          </div>
        ) : "Pipeline Details"
      }
      placement="right"
      onClose={onClose}
      open={open}
      width={420}
      closeIcon={<CloseOutlined style={{ color: "#fff" }} />}
      className="stream-pipeline-drawer"
      styles={{
        header: {
          background: "#0F1E38",
          borderBottom: "1px solid rgba(255, 255, 255, 0.08)",
          padding: "16px 20px",
        },
        body: {
          background: "#0F1E38",
          padding: "20px",
        },
      }}
    >
      {!pipeline ? (
        <div style={{ textAlign: "center", color: "#6B829A", paddingTop: 60 }}>
          <div style={{ fontSize: 32, marginBottom: 12 }}>⚡</div>
          <div>Select a pipeline to view details</div>
        </div>
      ) : (
        <>
          {/* Status Tags */}
          <div style={{ marginBottom: 16 }}>
            <Space>
              <Tag
                color={getStatusColor(pipeline.last_run_status || pipeline.state || pipeline.status)}
                icon={getStatusIcon(pipeline.last_run_status || pipeline.state || pipeline.status)}
                style={{ fontSize: 11 }}
              >
                {pipeline.last_run_status || pipeline.state || pipeline.status || "Unknown"}
              </Tag>
              {pipeline.runtime_mode && (
                <Tag color="blue" style={{ fontSize: 11 }}>
                  {pipeline.runtime_mode}
                </Tag>
              )}
            </Space>
          </div>

          {/* Actions */}
          <Space direction="vertical" style={{ width: "100%", marginBottom: 16 }}>
            <Space style={{ width: "100%" }}>
              <Tooltip title="Edit pipeline configuration">
                <Button
                  icon={<EditOutlined />}
                  size="middle"
                  loading={actionLoading === `edit:${pipelineId}`}
                  onClick={() => onEdit?.(pipeline)}
                  style={{ flex: 1 }}
                >
                  Edit
                </Button>
              </Tooltip>
              <Tooltip title={runtimeActionHint}>
                <Button
                  icon={isPaused ? <PlayCircleOutlined /> : <PauseOutlined />}
                  size="middle"
                  loading={actionLoading === `${isPaused ? "resume" : "pause"}:${pipelineId}`}
                  onClick={() => isPaused ? onResume?.(pipeline) : onPause?.(pipeline)}
                  style={{ flex: 1 }}
                >
                  {isPaused ? "Resume" : "Pause"}
                </Button>
              </Tooltip>
            </Space>
            <Space style={{ width: "100%" }}>
              <Button
                icon={<CloudUploadOutlined />}
                size="middle"
                type="primary"
                loading={actionLoading === `redeploy:${pipelineId}`}
                onClick={() => onRedeploy?.(pipeline)}
                style={{ flex: 1, background: "#639922", borderColor: "#639922" }}
              >
                Redeploy
              </Button>
              <Button
                danger
                icon={<DeleteOutlined />}
                size="middle"
                loading={actionLoading === `destroy:${pipelineId}`}
                onClick={() => onDestroy?.(pipeline)}
                style={{ flex: 1 }}
              >
                Destroy
              </Button>
            </Space>
            {(logLinks.relay || logLinks.dataflow) && (
              <Space style={{ width: "100%" }}>
                {logLinks.relay && (
                  <Button
                    icon={<LinkOutlined />}
                    size="middle"
                    href={logLinks.relay}
                    target="_blank"
                    rel="noreferrer"
                    style={{ flex: 1 }}
                  >
                    Relay logs
                  </Button>
                )}
                {logLinks.dataflow && (
                  <Button
                    icon={<LinkOutlined />}
                    size="middle"
                    href={logLinks.dataflow}
                    target="_blank"
                    rel="noreferrer"
                    style={{ flex: 1 }}
                  >
                    Dataflow logs
                  </Button>
                )}
              </Space>
            )}
          </Space>

          {/* Health Metrics */}
          <Divider style={{ margin: "16px 0", borderColor: "rgba(255, 255, 255, 0.08)" }} />
          <div className="config-section">
            <div className="section-title">
              <HeartOutlined style={{ marginRight: 6, color: "#34A853" }} />
              Pipeline Health
              {healthError && <span style={{ fontSize: 10, color: "#EF4444", marginLeft: 8 }}>Unavailable</span>}
            </div>
            {healthLoading ? (
              <div style={{ textAlign: "center", padding: "20px 0", color: "#6B829A" }}>
                <SyncOutlined spin style={{ fontSize: 20, marginBottom: 8 }} />
                <div style={{ fontSize: 12 }}>Loading health data...</div>
              </div>
            ) : !health ? (
              <div style={{ textAlign: "center", padding: "20px 0", color: "#6B829A", fontSize: 12 }}>
                No health data available
              </div>
            ) : (
              <>
                <div className="health-metrics">
                  <div className="health-metric-card">
                    <div className="health-metric-header">
                      <span className="health-metric-label">Last Run</span>
                      <Tag 
                        color={getStatusColor(lastRun?.status)} 
                        icon={getStatusIcon(lastRun?.status)}
                        style={{ fontSize: 10 }}
                      >
                        {lastRun?.status || "No runs"}
                      </Tag>
                    </div>
                    <div className="health-metric-time">{formatDateTime(lastRun?.started_at)}</div>
                    {lastRun?.records_processed != null && (
                      <div className="health-metric-detail">
                        {formatNumber(lastRun.records_processed)} records
                      </div>
                    )}
                  </div>

                  <div className="health-metric-card">
                    <span className="health-metric-label">Success Rate (7d)</span>
                    <div className="health-metric-progress">
                      <Progress
                        percent={runStats.success_rate ?? 0}
                        size="small"
                        strokeColor="#34A853"
                        trailColor="rgba(255, 255, 255, 0.1)"
                        format={(percent) => `${percent}%`}
                      />
                    </div>
                    <div className="health-metric-detail">
                      {formatNumber(runStats.total_runs)} total runs
                    </div>
                  </div>

                  <div className="health-metric-card">
                    <span className="health-metric-label">DQ Pass Rate</span>
                    <div className="health-metric-number">
                      {dqHealth.pass_rate_pct == null ? "n/a" : `${dqHealth.pass_rate_pct}%`}
                    </div>
                    <div className="health-metric-detail">
                      {dqHealth.last_run_status || "No DQ runs"}
                    </div>
                  </div>

                  <div className="health-metric-card">
                    <span className="health-metric-label">Active Alerts</span>
                    <div 
                      className="health-metric-number" 
                      style={{ color: (health.alerts_firing || 0) > 0 ? "#EF4444" : "#34A853" }}
                    >
                      {formatNumber(health.alerts_firing || 0)}
                    </div>
                    <div className="health-metric-detail">
                      {health.last_deployed
                        ? `Deployed ${formatDateTime(health.last_deployed.deployed_at)}`
                        : "No deployment"}
                    </div>
                  </div>
                </div>
              </>
            )}
          </div>

          {/* Source Configuration */}
          <Divider style={{ margin: "16px 0", borderColor: "rgba(255, 255, 255, 0.08)" }} />
          <div className="config-section">
            <div className="section-title">
              <ThunderboltOutlined style={{ marginRight: 6, color: "#FBBC04" }} />
              Source
            </div>
            <div className="config-rows">
              <ConfigRow label="Name" value={pipeline.source_name || "—"} />
              <ConfigRow label="Type" value={pipeline.source_type || "AWS SQS"} />
              {pipeline.source_queue_url && (
                <ConfigRow label="Queue URL" value={pipeline.source_queue_url} mono />
              )}
              {pipeline.source_region && (
                <ConfigRow label="Region" value={pipeline.source_region} />
              )}
            </div>
          </div>

          {/* Sink Configuration */}
          <Divider style={{ margin: "16px 0", borderColor: "rgba(255, 255, 255, 0.08)" }} />
          <div className="config-section">
            <div className="section-title">
              <DatabaseOutlined style={{ marginRight: 6, color: "#4A90E2" }} />
              Sinks ({pipeline.sink_count || 0})
            </div>
            {pipeline.sinks && pipeline.sinks.length > 0 ? (
              <div className="sinks-list">
                {pipeline.sinks.map((sink, idx) => (
                  <div key={idx} className="sink-item">
                    <div className="sink-header">
                      <span className="sink-name">{sink.name || `Sink ${idx + 1}`}</span>
                      <Tag color="blue" style={{ fontSize: 10 }}>
                        {sink.destination_type || sink.sink_type || "Unknown"}
                      </Tag>
                    </div>
                    {sink.destination && (
                      <div className="sink-destination">{sink.destination}</div>
                    )}
                    {sink.project_id && (
                      <div className="sink-meta">Project: {sink.project_id}</div>
                    )}
                    {(sink.transformations || sink.config?.transformations)?.apply_flattening && (
                      <div className="sink-meta">Flatten payload: Enabled</div>
                    )}
                  </div>
                ))}
              </div>
            ) : (
              <div style={{ fontSize: 12, color: "#6B829A", fontStyle: "italic" }}>
                No sinks configured
              </div>
            )}
          </div>

          {/* Pipeline Config */}
          <Divider style={{ margin: "16px 0", borderColor: "rgba(255, 255, 255, 0.08)" }} />
          <div className="config-section">
            <div className="section-title">Pipeline Configuration</div>
            <div className="config-rows">
              <ConfigRow label="Environment" value={pipeline.environment_name || pipeline.env_id} />
              <ConfigRow label="Runtime Mode" value={pipeline.runtime_mode || "cloud_function"} />
              {pipeline.created_by && (
                <ConfigRow label="Created By" value={pipeline.created_by} />
              )}
              {pipeline.created_at && (
                <ConfigRow label="Created At" value={formatDateTime(pipeline.created_at)} />
              )}
              {pipeline.last_deployed_at && (
                <ConfigRow label="Last Deployed" value={formatDateTime(pipeline.last_deployed_at)} />
              )}
            </div>
          </div>

          {/* Last Run Info */}
          {pipeline.last_run && (
            <>
              <Divider style={{ margin: "16px 0", borderColor: "rgba(255, 255, 255, 0.08)" }} />
              <div className="config-section">
                <div className="section-title">Last Run</div>
                <div className="config-rows">
                  <ConfigRow label="Status" value={pipeline.last_run.status} />
                  <ConfigRow label="Started At" value={formatDateTime(pipeline.last_run.started_at)} />
                  {pipeline.last_run.ended_at && (
                    <ConfigRow label="Ended At" value={formatDateTime(pipeline.last_run.ended_at)} />
                  )}
                  {pipeline.last_run.records_processed != null && (
                    <ConfigRow label="Records Processed" value={formatNumber(pipeline.last_run.records_processed)} />
                  )}
                </div>
                {pipeline.last_run.error_message && (
                  <div className="failure-panel" style={{ marginTop: 12 }}>
                    <div className="section-title" style={{ marginBottom: 8, color: "#EF4444" }}>Error</div>
                    <pre className="failure-message">{pipeline.last_run.error_message}</pre>
                    <Button
                      size="small"
                      icon={<CopyOutlined />}
                      onClick={() => copyValue(pipeline.last_run.error_message, "Error message")}
                      style={{ marginTop: 8 }}
                    >
                      Copy error
                    </Button>
                  </div>
                )}
              </div>
            </>
          )}

          {/* Recent Runs */}
          {pipeline.recent_runs && pipeline.recent_runs.length > 0 && (
            <>
              <Divider style={{ margin: "16px 0", borderColor: "rgba(255, 255, 255, 0.08)" }} />
              <div className="config-section">
                <div className="section-title">Recent Runs</div>
                <div className="recent-runs">
                  {pipeline.recent_runs.map((run, idx) => (
                    <div key={idx} className="run-item">
                      <div className="run-info">
                        <button
                          type="button"
                          className="run-id-button"
                          onClick={() => copyValue(run.run_id || run.id, "Run ID")}
                        >
                          #{run.run_id || run.id}
                        </button>
                        <span style={{ fontSize: 11, color: "#6B829A" }}>
                          {formatDateTime(run.started_at)}
                        </span>
                      </div>
                      <div className="run-status">
                        {run.records_processed != null && (
                          <span style={{ fontSize: 11, color: "#6B829A" }}>
                            {formatNumber(run.records_processed)} records
                          </span>
                        )}
                        <Tag
                          color={getStatusColor(run.status)}
                          icon={getStatusIcon(run.status)}
                          style={{ fontSize: 10 }}
                        >
                          {run.status}
                        </Tag>
                      </div>
                      {run.error_message && (
                        <div className="run-error">
                          <pre>{run.error_message}</pre>
                        </div>
                      )}
                    </div>
                  ))}
                </div>
              </div>
            </>
          )}
        </>
      )}
    </Drawer>
  );
};

const ConfigRow = ({ label, value, mono = false, color }) => (
  <Tooltip title="Click to copy">
    <button
      type="button"
      className="config-row config-row--clickable"
      onClick={() => copyValue(value, label)}
    >
      <span style={{ fontSize: 11, color: "#6B829A" }}>{label}</span>
      <span
        style={{
          fontSize: 12,
          color: color || "#fff",
          fontFamily: mono ? "'JetBrains Mono', monospace" : undefined,
          wordBreak: "break-all",
        }}
      >
        {value || "—"}
      </span>
    </button>
  </Tooltip>
);

export default StreamPipelineDetailDrawer;
