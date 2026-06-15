import { Drawer, Button, Tag, Divider, Space, Tooltip, message, Table } from "antd";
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
  CopyOutlined
} from "@ant-design/icons";
import "./TableDetailPanel.css";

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

const TableDetailPanel = ({
  table,
  open,
  onClose,
  onTriggerLoad,
  onRefreshSchema,
  onRedeploy,
  onPause,
  onDestroy,
  actionLoading,
}) => {
  const tableConfigId = table?.tableConfigId || table?.table_config_id;

  const getStatusIcon = (status) => {
    switch (status) {
      case "Success":
      case "Succeeded":
        return <CheckCircleOutlined style={{ color: "#34A853" }} />;
      case "Manual":
        return <ClockCircleOutlined style={{ color: "#4A90E2" }} />;
      case "Running":
        return <SyncOutlined spin style={{ color: "#4A90E2" }} />;
      case "Failed":
        return <CloseOutlined style={{ color: "#EF4444" }} />;
      default:
        return null;
    }
  };

  return (
    <Drawer
      title={
        table ? (
          <div className="drawer-header-content">
            <div className="drawer-title-main">{table.name}</div>
            <div className="drawer-title-sub">{table.destination}</div>
          </div>
        ) : "Table Details"
      }
      placement="right"
      onClose={onClose}
      open={open}
      width={720}
      closeIcon={<CloseOutlined />}
      className="table-detail-drawer"
      extra={
        table && (
          <Tag 
            color={
              table.status === "Running" ? "processing" :
              table.status === "Failed" ? "error" :
              table.status === "Succeeded" ? "success" :
              "default"
            }
            icon={getStatusIcon(table.status)}
            className="drawer-header-status"
          >
            {table.status}
          </Tag>
        )
      }
    >
      {!table ? (
        <div style={{ textAlign: "center", color: "var(--text-tertiary, #6B829A)", paddingTop: 60 }}>
          <div style={{ fontSize: 32, marginBottom: 12 }}>📊</div>
          <div>Select a table to view details</div>
        </div>
      ) : (
        <div className="drawer-content">
          {/* Action Buttons */}
          <div className="drawer-actions-grid">
            <Button
              type="primary"
              icon={<PlayCircleOutlined />}
              loading={actionLoading === `trigger:${tableConfigId}:full`}
              onClick={() => onTriggerLoad?.(table, "full")}
              className="action-btn action-btn--full"
            >
              Full
            </Button>
            <Button
              icon={<PlayCircleOutlined />}
              loading={actionLoading === `trigger:${tableConfigId}:incremental`}
              onClick={() => onTriggerLoad?.(table, "incremental")}
              className="action-btn action-btn--incremental"
            >
              Incremental
            </Button>
            <Button
              icon={<PauseOutlined />}
              onClick={() => onPause?.(table)}
              className="action-btn"
            >
              Pause
            </Button>
            <Button
              icon={<ReloadOutlined />}
              loading={actionLoading === `refresh-schema:${tableConfigId}`}
              onClick={() => onRefreshSchema?.(table)}
              className="action-btn"
            >
              Refresh schema
            </Button>
          </div>

          <div className="drawer-actions-secondary">
            <Button
              icon={<CloudUploadOutlined />}
              loading={actionLoading === `redeploy:${table.jobId || table.dagId}`}
              onClick={() => onRedeploy?.(table)}
              className="action-btn-secondary"
              block
            >
              Redeploy DAG
            </Button>
            <Button
              danger
              icon={<DeleteOutlined />}
              onClick={() => onDestroy?.(table)}
              className="action-btn-secondary action-btn--danger"
              block
            >
              Destroy
            </Button>
          </div>

          {table.status === "Failed" && table.lastRunError && (
            <>
              <Divider className="drawer-divider" />
              <div className="drawer-section">
                <div className="drawer-section-title">Last failure</div>
                <div className="failure-panel">
                  <div className="failure-meta">
                    <ConfigRow label="Run ID" value={table.lastRunId} mono />
                    <ConfigRow label="Failed task" value={table.lastFailedTaskId} mono />
                  </div>
                  <pre className="failure-message">{table.lastRunError}</pre>
                  <div className="failure-actions">
                    {table.airflowDagUrl && (
                      <Button
                        size="small"
                        icon={<LinkOutlined />}
                        href={table.airflowDagUrl}
                        target="_blank"
                        rel="noreferrer"
                      >
                        Open DAG run
                      </Button>
                    )}
                    {table.airflowTaskUrl && (
                      <Button
                        size="small"
                        icon={<LinkOutlined />}
                        href={table.airflowTaskUrl}
                        target="_blank"
                        rel="noreferrer"
                      >
                        Open failed task
                      </Button>
                    )}
                    <Button
                      size="small"
                      icon={<CopyOutlined />}
                      onClick={() => copyValue(table.lastRunError, "Error message")}
                    >
                      Copy error
                    </Button>
                  </div>
                </div>
              </div>
            </>
          )}

          <Divider className="drawer-divider" />

          {/* Job Context */}
          <div className="drawer-section">
            <div className="drawer-section-title">JOB CONTEXT</div>
            <div className="info-grid">
              <InfoRow icon={<span>🔗</span>} label="DAG ID" value={table.dagId} />
              <InfoRow icon={<span>📅</span>} label="Schedule" value={table.schedule} />
              <InfoRow icon={<span>📊</span>} label="BQ Dataset" value={table.bqDataset || table.destination} />
            </div>
          </div>

          <Divider className="drawer-divider" />

          {/* Table Config */}
          <div className="drawer-section">
            <div className="drawer-section-title">TABLE CONFIG</div>
            <div className="config-link" onClick={() => message.info("View table configuration")}>
              <span className="config-link-icon">📋</span>
              <span className="config-link-text">View table configuration</span>
              <span className="config-link-arrow">→</span>
            </div>
          </div>

          {/* Recent Runs */}
          {table.recentRuns && table.recentRuns.length > 0 && (
            <>
              <Divider className="drawer-divider" />
              <div className="drawer-section">
                <div className="drawer-section-title">RECENT RUNS</div>
                <Table
                  dataSource={table.recentRuns}
                  pagination={false}
                  size="small"
                  className="recent-runs-table"
                  rowKey={(record, idx) => record.id || idx}
                  scroll={{ x: 700 }}
                  columns={[
                    {
                      title: "RUN ID",
                      dataIndex: "id",
                      key: "id",
                      width: 180,
                      render: (id) => (
                        <button
                          type="button"
                          className="run-id-button"
                          onClick={() => copyValue(id, "Run ID")}
                        >
                          #{id}
                        </button>
                      ),
                    },
                    {
                      title: "TIME",
                      dataIndex: "time",
                      key: "time",
                      width: 160,
                      render: (time) => (
                        <div className="run-time-cell">
                          <span className="run-time-date">📅 {time?.split(' ')[0]}</span>
                          <span className="run-time-clock">🕐 {time?.split(' ')[1]} (UTC)</span>
                        </div>
                      ),
                    },
                    {
                      title: "DURATION",
                      dataIndex: "duration",
                      key: "duration",
                      width: 120,
                      render: (duration) => (
                        <span className="run-duration">⏱️ {duration}</span>
                      ),
                    },
                    {
                      title: "ROWS",
                      dataIndex: "rows",
                      key: "rows",
                      width: 100,
                      align: "center",
                      render: (rows) => (
                        <span className="run-rows">{rows || "–"}</span>
                      ),
                    },
                    {
                      title: "STATUS",
                      dataIndex: "status",
                      key: "status",
                      width: 130,
                      render: (status) => (
                        <Tag 
                          color={
                            status === "Failed" ? "error" :
                            status === "Succeeded" || status === "Success" ? "success" :
                            status === "Skipped" ? "default" :
                            "processing"
                          }
                          icon={getStatusIcon(status)}
                          className="run-status-tag"
                        >
                          {status}
                        </Tag>
                      ),
                    },
                    {
                      title: "ACTIONS",
                      key: "actions",
                      width: 100,
                      align: "center",
                      render: (_, run) => (
                        <Space size="small">
                          {run.airflowDagUrl && (
                            <Tooltip title="Open DAG run">
                              <Button
                                type="link"
                                size="small"
                                icon={<LinkOutlined />}
                                href={run.airflowDagUrl}
                                target="_blank"
                                rel="noreferrer"
                                className="run-action-link"
                              />
                            </Tooltip>
                          )}
                          {run.airflowTaskUrl && (
                            <Tooltip title="Open failed task">
                              <Button
                                type="link"
                                size="small"
                                icon={<LinkOutlined />}
                                href={run.airflowTaskUrl}
                                target="_blank"
                                rel="noreferrer"
                                className="run-action-link"
                              />
                            </Tooltip>
                          )}
                          <Tooltip title="Copy run ID">
                            <Button
                              type="link"
                              size="small"
                              icon={<CopyOutlined />}
                              onClick={() => copyValue(run.id, "Run ID")}
                              className="run-action-link"
                            />
                          </Tooltip>
                        </Space>
                      ),
                    },
                  ]}
                  expandable={{
                    expandedRowRender: (run) => (
                      run.status === "Failed" && run.errorMessage ? (
                        <div className="run-error-expanded">
                          {run.failedTaskId && (
                            <div className="run-error-task">Failed task: {run.failedTaskId}</div>
                          )}
                          <pre className="run-error-message">{run.errorMessage}</pre>
                        </div>
                      ) : null
                    ),
                    rowExpandable: (run) => run.status === "Failed" && run.errorMessage,
                  }}
                />
                <div className="drawer-footer">
                  <span className="drawer-footer-text">Last updated: just now</span>
                  <Button type="link" size="small" icon={<ReloadOutlined />}>
                    Refresh
                  </Button>
                </div>
              </div>
            </>
          )}

          {/* Footer Actions */}
          <div className="drawer-footer-actions">
            <Button size="large" onClick={onClose}>
              Cancel
            </Button>
            <Button type="primary" size="large" onClick={onClose}>
              Close
            </Button>
          </div>
        </div>
      )}
    </Drawer>
  );
};

const InfoRow = ({ icon, label, value }) => (
  <div className="info-row">
    <div className="info-row-label">
      <span className="info-row-icon">{icon}</span>
      <span className="info-row-text">{label}</span>
    </div>
    <Tooltip title="Click to copy">
      <button
        type="button"
        className="info-row-value"
        onClick={() => copyValue(value, label)}
      >
        {value || "—"}
        <CopyOutlined className="info-row-copy-icon" />
      </button>
    </Tooltip>
  </div>
);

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
        fontFamily: mono ? "'JetBrains Mono', monospace" : undefined
      }}
    >
      {value || "—"}
    </span>
    </button>
  </Tooltip>
);

export default TableDetailPanel;
