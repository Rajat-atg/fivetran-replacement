import { useState, useEffect, useRef } from "react";
import { useLocation, useNavigate } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import { Checkbox, Drawer, Modal } from "antd";
import {
  addDeployment,
  appendDeploymentLog,
  updateDeploymentStatus,
  removeDeployment,
  resetPipeline,
  setSelectedSinks,
  selectSourceType,
  selectSourceConfig,
  selectPubSubSink,
  selectBqSink,
  selectTestedSinks,
  selectSelectedSinks,
  selectDeployments,
  selectRunningDeployments,
  updateSourceConfig,
  setSourceTestStatus,
  setSinkTestStatus,
  selectSourceTestStatus,
  selectEditMode,
  selectEditDeploymentId,
  selectEditBucketName,
  exitEditMode,
  selectDedupe,
  selectContract,
  selectPipelineMetadata,
  selectConfiguredSinks,
} from "../pipelineSlice";
import PipelineStepBar from "../components/PipelineStepBar";
import TerraformLog from "../components/TerraformLog";
import SQSConfigSection from "../components/SQSConfigSection";
import { AppButton } from "@/components/ui";
import { ROUTES, API_ENDPOINTS } from "@/utils/constants";
import { validateStreamingConnector, validateStreamingSource, validateStreamingSink, updatePipeline, deployPipeline } from "@/services/streamingApi";
import { getDeploymentsList, getDeploymentStatus, getStorageBuckets } from "@/services/dashboardApi";
import "@/styles/pipeline.css";
import "./DeployPage.css";

const SOURCE_LABELS = { sqs: "Amazon SQS", kafka: "Apache Kafka" };
const SINK_LABELS   = { pubsub: "Google Pub/Sub", bq: "Google BigQuery" };

const getBrowserTimeZone = () =>
  Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";

const TIME_ZONE_OPTIONS = [
  { value: getBrowserTimeZone(), label: `Local (${getBrowserTimeZone()})` },
  { value: "UTC", label: "UTC" },
  { value: "Asia/Kolkata", label: "Asia/Kolkata" },
  { value: "America/New_York", label: "America/New_York" },
  { value: "America/Los_Angeles", label: "America/Los_Angeles" },
  { value: "Europe/London", label: "Europe/London" },
];

const normalizeTimestamp = (value) => {
  if (!value) return "—";
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}T/.test(value) && !/[zZ]|[+-]\d{2}:?\d{2}$/.test(value)) {
    return `${value}Z`;
  }
  return value;
};

const formatDateTime = (value, timeZone = getBrowserTimeZone()) => {
  if (!value) return "—";
  const date = new Date(normalizeTimestamp(value));
  if (Number.isNaN(date.getTime())) return "—";
  try {
    return new Intl.DateTimeFormat(undefined, {
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hour12: false,
      timeZone,
      timeZoneName: "short",
    }).format(date);
  } catch {
    return date.toLocaleString(undefined, { timeZone: getBrowserTimeZone() });
  }
};

const formatDuration = (start, end) => {
  if (!start) return "—";
  const startMs = new Date(normalizeTimestamp(start)).getTime();
  const endMs = end ? new Date(normalizeTimestamp(end)).getTime() : Date.now();
  if (Number.isNaN(startMs) || Number.isNaN(endMs) || endMs < startMs) return "—";
  const totalSeconds = Math.max(0, Math.round((endMs - startMs) / 1000));
  const minutes = Math.floor(totalSeconds / 60);
  const seconds = totalSeconds % 60;
  if (minutes <= 0) return `${seconds}s`;
  return `${minutes}m ${seconds}s`;
};

const normalizeStatus = (status) => String(status || "UNKNOWN").toUpperCase();

const getDeploymentError = (deployment) => {
  const details = deployment?.details || {};
  return deployment?.error_message || details.error || details.error_message || "";
};

const summarizeError = (error, limit = 220) => {
  if (!error) return "";
  const normalized = String(error).replace(/\s+/g, " ").trim();
  return normalized.length > limit ? `${normalized.slice(0, limit)}...` : normalized;
};

const getDeploymentHoverDetail = (deployment) => {
  const details = deployment?.details || {};
  const status = normalizeStatus(deployment?.status);
  const error = getDeploymentError(deployment);
  if (error) return `Failure detail: ${summarizeError(error)}`;
  return [
    `Status: ${status}`,
    `Stage: ${deployment?.stage || details.stage || "UNKNOWN"}`,
    details.pipeline_id || deployment?.pipeline_id ? `Pipeline: ${deployment?.pipeline_id || details.pipeline_id}` : null,
    details.runtime_mode ? `Runtime: ${details.runtime_mode}` : null,
    details.project_id ? `Project: ${details.project_id}` : null,
  ].filter(Boolean).join(" · ");
};

const formatDetailValue = (value) => {
  if (value == null || value === "") return "—";
  if (Array.isArray(value)) return value.join(", ");
  if (typeof value === "object") return JSON.stringify(value);
  return String(value);
};

const getDeploymentDisplayName = (deployment) => {
  const details = deployment?.details || {};
  const type = deployment?.pipeline_type || details.pipeline_type || "streaming";
  return (
    deployment?.pipeline_name ||
    details.pipeline_name ||
    details.connection_name ||
    details.source_name ||
    (type === "batch" ? "Batch deployment" : "Streaming deployment")
  );
};

const DeploymentHistoryPage = ({ selectedDeploymentId }) => {
  const navigate = useNavigate();
  const [deployments, setDeployments] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [typeFilter, setTypeFilter] = useState("all");
  const [statusFilter, setStatusFilter] = useState("all");
  const [timeZone, setTimeZone] = useState(getBrowserTimeZone());
  const [drawerDeployment, setDrawerDeployment] = useState(null);

  const loadDeployments = async () => {
    setError("");
    try {
      const params = { limit: 200 };
      if (typeFilter !== "all") params.pipeline_type = typeFilter;
      if (statusFilter !== "all") params.status = statusFilter;
      const data = await getDeploymentsList(params);
      setDeployments(data?.deployments || []);
    } catch (e) {
      setError(e?.response?.data?.detail || e.message || "Failed to load deployments");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    setLoading(true);
    loadDeployments();
  }, [typeFilter, statusFilter]);

  useEffect(() => {
    const hasRunning = deployments.some((deployment) => normalizeStatus(deployment.status) === "RUNNING");
    if (!hasRunning) return undefined;
    const timer = setInterval(loadDeployments, 5000);
    return () => clearInterval(timer);
  }, [deployments, typeFilter, statusFilter]);

  const counts = deployments.reduce((acc, deployment) => {
    const status = normalizeStatus(deployment.status);
    acc.total += 1;
    if (status === "RUNNING") acc.running += 1;
    if (status === "SUCCEEDED") acc.succeeded += 1;
    if (status === "FAILED") acc.failed += 1;
    return acc;
  }, { total: 0, running: 0, succeeded: 0, failed: 0 });

  const selectedDeployment = selectedDeploymentId
    ? deployments.find((deployment) => deployment.deployment_id === selectedDeploymentId)
    : null;

  const openDeploymentStatus = (deployment) => {
    const details = deployment.details || {};
    const type = deployment.pipeline_type || details.pipeline_type;
    const status = normalizeStatus(deployment.status);
    const jobId = deployment.pipeline_id || details.job_id || details.pipeline_id || (details.job_ids || [])[0];

    if (type === "batch" && status === "RUNNING") {
      const query = new URLSearchParams({ deployment_id: deployment.deployment_id });
      if (jobId) query.set("job_id", jobId);
      navigate(`${ROUTES.BATCH_CONFIRM}?${query.toString()}`);
      return;
    }

    if (type === "batch") {
      navigate(`${ROUTES.DEPLOY}?deployment_id=${encodeURIComponent(deployment.deployment_id)}`);
      return;
    }

    if (status === "RUNNING") {
      navigate(`${ROUTES.DEPLOY}?mode=wizard&deployment_id=${encodeURIComponent(deployment.deployment_id)}`);
      return;
    }

    navigate(`${ROUTES.DEPLOY}?deployment_id=${encodeURIComponent(deployment.deployment_id)}`);
  };

  const renderTypeFilter = (value, label) => (
    <AppButton
      variant="secondary"
      onClick={() => setTypeFilter(value)}
      className={typeFilter === value ? "deploy-filter-active" : ""}
    >
      {label}
    </AppButton>
  );

  const renderStatusFilter = (value, label) => (
    <AppButton
      variant="secondary"
      onClick={() => setStatusFilter(value)}
      className={statusFilter === value ? "deploy-filter-active" : ""}
    >
      {label}
    </AppButton>
  );

  return (
    <div className="pipeline-page">
      <div className="pipeline-header" style={{ display: "flex", justifyContent: "space-between", gap: 16, alignItems: "flex-start" }}>
        <div>
          <h2 className="pipeline-title">Deployments</h2>
          <p className="pipeline-subtitle">Streaming deployments and batch job creation activity.</p>
        </div>
        <div style={{ minWidth: 240 }}>
          <div className="pipeline-summary-label" style={{ marginBottom: 6 }}>Timezone</div>
          <select
            value={timeZone}
            onChange={(event) => setTimeZone(event.target.value)}
            className="deploy-timezone-select"
          >
            {TIME_ZONE_OPTIONS.map((option) => (
              <option key={option.value} value={option.value}>{option.label}</option>
            ))}
          </select>
        </div>
      </div>

      <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(150px, 1fr))", gap: 12, marginBottom: 16 }}>
        {[
          ["Total", counts.total],
          ["Running", counts.running],
          ["Succeeded", counts.succeeded],
          ["Failed", counts.failed],
        ].map(([label, value]) => (
          <div key={label} className="pipeline-summary-card" style={{ margin: 0 }}>
            <div className="pipeline-summary-label">{label}</div>
            <div style={{ fontSize: 28, fontWeight: 700, color: colors.white }}>{value}</div>
          </div>
        ))}
      </div>

      <div className="pipeline-summary-card">
        <div style={{ display: "flex", gap: 8, flexWrap: "wrap", justifyContent: "space-between" }}>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
            {renderTypeFilter("all", "All")}
            {renderTypeFilter("streaming", "Streaming")}
            {renderTypeFilter("batch", "Batch")}
          </div>
          <div style={{ display: "flex", gap: 8, flexWrap: "wrap" }}>
            {renderStatusFilter("all", "All Statuses")}
            {renderStatusFilter("RUNNING", "Running")}
            {renderStatusFilter("SUCCEEDED", "Succeeded")}
            {renderStatusFilter("FAILED", "Failed")}
            <AppButton variant="primary" onClick={loadDeployments}>Refresh</AppButton>
          </div>
        </div>
      </div>

      {error && <div className="pipeline-status-message error" style={{ marginBottom: 16 }}>{error}</div>}
      {selectedDeployment && (
        <div className="pipeline-summary-card">
          <div className="pipeline-summary-label">Deployment Details</div>
          <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fit, minmax(220px, 1fr))", gap: 12 }}>
            <div>
              <div style={{ color: colors.gray400, fontSize: 12 }}>Name</div>
              <div style={{ color: colors.white, fontWeight: 600 }}>
                {getDeploymentDisplayName(selectedDeployment)}
              </div>
            </div>
            <div>
              <div style={{ color: colors.gray400, fontSize: 12 }}>Deployment ID</div>
              <code style={{ color: colors.gray300 }}>{selectedDeployment.deployment_id}</code>
            </div>
            <div>
              <div style={{ color: colors.gray400, fontSize: 12 }}>Status</div>
              <div style={{ color: colors.white }}>{normalizeStatus(selectedDeployment.status)} · {selectedDeployment.stage || "UNKNOWN"}</div>
            </div>
            <div>
              <div style={{ color: colors.gray400, fontSize: 12 }}>Started</div>
              <div style={{ color: colors.white }}>{formatDateTime(selectedDeployment.started_at || selectedDeployment.details?.started_at, timeZone)}</div>
            </div>
            <div>
              <div style={{ color: colors.gray400, fontSize: 12 }}>Ended</div>
              <div style={{ color: colors.white }}>{formatDateTime(selectedDeployment.ended_at || selectedDeployment.details?.ended_at, timeZone)}</div>
            </div>
            <div>
              <div style={{ color: colors.gray400, fontSize: 12 }}>Pipeline ID</div>
              <code style={{ color: colors.gray300 }}>{selectedDeployment.pipeline_id || selectedDeployment.details?.pipeline_id || "—"}</code>
            </div>
          </div>
          {(selectedDeployment.error_message || selectedDeployment.details?.error) && (
            <div className="pipeline-status-message error" style={{ marginTop: 12 }}>
              {selectedDeployment.error_message || selectedDeployment.details.error}
            </div>
          )}
          {selectedDeployment.details && (
            <pre style={{
              marginTop: 12,
              padding: 12,
              borderRadius: 6,
              background: "rgba(255,255,255,0.04)",
              color: colors.gray300,
              overflowX: "auto",
              fontSize: 12,
            }}>
              {JSON.stringify(selectedDeployment.details, null, 2)}
            </pre>
          )}
        </div>
      )}
      {loading ? (
        <div className="pipeline-summary-card deploy-empty-state">
          <Spinner size={24} /> Loading deployments…
        </div>
      ) : deployments.length === 0 ? (
        <div className="pipeline-summary-card deploy-empty-state">
          No deployments found.
        </div>
      ) : (
        <div className="pipeline-summary-card" style={{ overflowX: "auto" }}>
          <table className="deploy-table">
            <thead>
              <tr>
                <th>Pipeline</th>
                <th>Type</th>
                <th>Status</th>
                <th>Stage</th>
                <th>Started</th>
                <th>Duration</th>
                <th>Triggered By</th>
              </tr>
            </thead>
            <tbody>
              {deployments.map((deployment) => {
                const details = deployment.details || {};
                const status = normalizeStatus(deployment.status);
                const type = deployment.pipeline_type || details.pipeline_type || "streaming";
                const isSelected = selectedDeploymentId === deployment.deployment_id;
                const statusClass = 
                  status === "RUNNING" ? "deploy-table-status-running" :
                  status === "SUCCEEDED" ? "deploy-table-status-succeeded" :
                  status === "FAILED" ? "deploy-table-status-failed" :
                  "";
                return (
                  <tr
                    key={deployment.deployment_id}
                    onClick={() => setDrawerDeployment(deployment)}
                    title={getDeploymentHoverDetail(deployment)}
                    className={isSelected ? "deploy-table-row-selected" : ""}
                    style={{ cursor: "pointer" }}
                  >
                    <td>
                      <div className="deploy-table-name">
                        {getDeploymentDisplayName(deployment)}
                      </div>
                      <code className="deploy-table-id">{deployment.deployment_id}</code>
                    </td>
                    <td className="deploy-table-type">{type}</td>
                    <td className={`deploy-table-status ${statusClass}`}>
                      {status === "RUNNING" && <Spinner size={12} />} {status}
                    </td>
                    <td>{deployment.stage || details.stage || "—"}</td>
                    <td>{formatDateTime(deployment.started_at || details.started_at, timeZone)}</td>
                    <td>{formatDuration(deployment.started_at || details.started_at, deployment.ended_at || details.ended_at)}</td>
                    <td>{deployment.triggered_by || details.triggered_by || "—"}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
      <Drawer
        title="Deployment Details"
        open={!!drawerDeployment}
        onClose={() => setDrawerDeployment(null)}
        width={620}
        className="dashboard-table-drawer"
      >
        {drawerDeployment && (() => {
          const details = drawerDeployment.details || {};
          const status = normalizeStatus(drawerDeployment.status);
          const type = drawerDeployment.pipeline_type || details.pipeline_type || "streaming";
          const deploymentError = getDeploymentError(drawerDeployment);
          const keyDetails = [
            ["Project", details.project_id || details.gcp_project_id],
            ["Environment", details.env_id],
            ["Runtime Mode", details.runtime_mode],
            ["Region", details.region || details.location || details.dataflow_region],
            ["Source", details.source_name || details.source_connector_id || details.connection_name],
            ["Sinks", details.sinks || details.sink_connector_ids],
            ["DAGs", details.dag_ids],
            ["Resources", details.resources],
            ["Message", details.message],
          ].filter(([, value]) => value != null && value !== "" && !(Array.isArray(value) && value.length === 0));
          const statusColor =
            status === "RUNNING" ? colors.blue400 :
            status === "SUCCEEDED" ? colors.green500 :
            status === "FAILED" ? colors.red500 || "#ea4335" :
            colors.gray400;

          return (
            <div style={{ display: "flex", flexDirection: "column", gap: 16 }}>
              <div>
                <div style={{ color: colors.gray400, fontSize: 12, marginBottom: 4 }}>Name</div>
                <div style={{ color: colors.white, fontSize: 18, fontWeight: 700 }}>
                  {getDeploymentDisplayName(drawerDeployment)}
                </div>
              </div>
              <div style={{ display: "grid", gridTemplateColumns: "repeat(2, minmax(0, 1fr))", gap: 12 }}>
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12 }}>Type</div>
                  <div style={{ color: colors.white, textTransform: "capitalize" }}>{type}</div>
                </div>
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12 }}>Status</div>
                  <div style={{ color: statusColor, fontWeight: 700 }}>{status}</div>
                </div>
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12 }}>Stage</div>
                  <div style={{ color: colors.white }}>{drawerDeployment.stage || details.stage || "—"}</div>
                </div>
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12 }}>Duration</div>
                  <div style={{ color: colors.white }}>{formatDuration(drawerDeployment.started_at || details.started_at, drawerDeployment.ended_at || details.ended_at)}</div>
                </div>
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12 }}>Started</div>
                  <div style={{ color: colors.white }}>{formatDateTime(drawerDeployment.started_at || details.started_at, timeZone)}</div>
                </div>
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12 }}>Ended</div>
                  <div style={{ color: colors.white }}>{formatDateTime(drawerDeployment.ended_at || details.ended_at, timeZone)}</div>
                </div>
              </div>
              <div>
                <div style={{ color: colors.gray400, fontSize: 12 }}>Deployment ID</div>
                <code style={{ color: colors.gray300, wordBreak: "break-all" }}>{drawerDeployment.deployment_id}</code>
              </div>
              <div>
                <div style={{ color: colors.gray400, fontSize: 12 }}>Pipeline ID</div>
                <code style={{ color: colors.gray300, wordBreak: "break-all" }}>{drawerDeployment.pipeline_id || details.pipeline_id || "—"}</code>
              </div>
              {keyDetails.length > 0 && (
                <div>
                  <div style={{ color: colors.gray400, fontSize: 12, marginBottom: 8 }}>Useful Details</div>
                  <div style={{ display: "grid", gridTemplateColumns: "repeat(2, minmax(0, 1fr))", gap: 10 }}>
                    {keyDetails.map(([label, value]) => (
                      <div key={label} style={{
                        padding: 10,
                        borderRadius: 6,
                        background: "rgba(255,255,255,0.04)",
                        border: `1px solid ${colors.cardBorder}`,
                      }}>
                        <div style={{ color: colors.gray400, fontSize: 11, marginBottom: 4 }}>{label}</div>
                        <div style={{ color: colors.white, fontSize: 13, wordBreak: "break-word" }}>{formatDetailValue(value)}</div>
                      </div>
                    ))}
                  </div>
                </div>
              )}
              {deploymentError && (
                <div className="pipeline-status-message error" style={{ whiteSpace: "pre-wrap", maxHeight: 280, overflowY: "auto" }}>
                  {deploymentError}
                </div>
              )}
              <div style={{ display: "flex", gap: 8, justifyContent: "flex-end" }}>
                <AppButton variant="secondary" onClick={() => setDrawerDeployment(null)}>
                  Close
                </AppButton>
                <AppButton variant="primary" onClick={() => openDeploymentStatus(drawerDeployment)}>
                  Open Status Page
                </AppButton>
              </div>
              <pre style={{
                padding: 12,
                borderRadius: 6,
                background: "rgba(255,255,255,0.04)",
                color: colors.gray300,
                overflowX: "auto",
                fontSize: 12,
                whiteSpace: "pre-wrap",
              }}>
                {Object.keys(details).length > 0 ? JSON.stringify(details, null, 2) : "No desired spec snapshot was stored for this deployment."}
              </pre>
            </div>
          );
        })()}
      </Drawer>
    </div>
  );
};

const getResolvedQueueUrl = (config) => {
  if (config.use_queue_url) {
    return (config.queue_url || "").trim();
  }

  const region = (config.region || "").trim();
  const accountId = (config.account_id || "").trim();
  const queueName = (config.queue_name || "").trim();

  if (!region || !accountId || !queueName) {
    return "";
  }

  return `https://sqs.${region}.amazonaws.com/${accountId}/${queueName}`;
};

// ── Spinner ────────────────────────────────────────────────────────────────────
const Spinner = ({ size = 14 }) => (
  <svg
    width={size}
    height={size}
    viewBox="0 0 24 24"
    fill="none"
    className="deploy-spinner"
    style={{ animation: "spin 0.8s linear infinite" }}
  >
    <circle cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="2.5" strokeOpacity="0.25" />
    <path d="M12 2a10 10 0 0110 10" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" />
  </svg>
);

// ── DeployPage ────────────────────────────────────────────────────────────────
const DeployPage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const location = useLocation();
  const searchParams = new URLSearchParams(location.search);
  const wizardMode = searchParams.get("mode") === "wizard";
  const selectedDeploymentId = searchParams.get("deployment_id");

  const sourceType    = useSelector(selectSourceType);
  const sourceConfig  = useSelector(selectSourceConfig);
  const pubsubSink    = useSelector(selectPubSubSink);
  const bqSink        = useSelector(selectBqSink);
  const testedSinks   = useSelector(selectTestedSinks);
  const configuredSinks = useSelector(selectConfiguredSinks);
  const selectedSinks = useSelector(selectSelectedSinks);
  const deployments   = useSelector(selectDeployments);
  const runningDeployments = useSelector(selectRunningDeployments);
  const anyRunning    = runningDeployments.length > 0;
  const dedupe        = useSelector(selectDedupe);
  const eventIdPath = Array.isArray(dedupe.event_id_path)
    ? dedupe.event_id_path
    : dedupe.event_id_path
      ? [dedupe.event_id_path]
      : [];
  const contract      = useSelector(selectContract);
  const pipelineMetadata = useSelector(selectPipelineMetadata);

  // Edit mode
  const editMode         = useSelector(selectEditMode);
  const editDeploymentId = useSelector(selectEditDeploymentId);
  const editBucketName   = useSelector(selectEditBucketName);
  const [activeDeploymentStatus, setActiveDeploymentStatus] = React.useState(null);
  const [activeDeploymentError, setActiveDeploymentError] = React.useState("");
  const [activeDeploymentLogs, setActiveDeploymentLogs] = React.useState([]);
  const activeDeploymentLastLogRef = React.useRef({ status: "", stage: "", error: "", completed: false });

  const sourceTestStatus = useSelector(selectSourceTestStatus);
  React.useEffect(() => {
    if (!wizardMode) return;
    if (selectedDeploymentId) return;
    // Allow navigation if source is either tested successfully OR created without testing
    if (sourceTestStatus !== "success" && sourceTestStatus !== "created") {
      navigate(ROUTES.SOURCE);
    }
  }, [sourceTestStatus, navigate, wizardMode, selectedDeploymentId]);

  React.useEffect(() => {
    if (!wizardMode || !selectedDeploymentId) return undefined;
    let cancelled = false;
    activeDeploymentLastLogRef.current = { status: "", stage: "", error: "", completed: false };
    setActiveDeploymentLogs([`Deployment ID: ${selectedDeploymentId}`]);

    const loadStatus = async () => {
      try {
        const statusData = await getDeploymentStatus(selectedDeploymentId);
        if (!cancelled) {
          const details = statusData.details || {};
          const status = statusData.status || "UNKNOWN";
          const stage = statusData.stage || details.stage || "UNKNOWN";
          const error = statusData.error_message || details.error || details.error_message || "";
          const normalizedStatus = normalizeStatus(status);

          setActiveDeploymentStatus(statusData);
          setActiveDeploymentError("");
          setActiveDeploymentLogs((lines) => {
            const nextLines = [...lines];
            const last = activeDeploymentLastLogRef.current;

            if (stage !== last.stage) {
              nextLines.push(`→ Stage: ${stage}`);
              last.stage = stage;
            }
            if (normalizedStatus !== last.status) {
              nextLines.push(`→ Status: ${normalizedStatus}`);
              last.status = normalizedStatus;
            }
            if (error && error !== last.error) {
              nextLines.push(`✗ ${String(error).replace(/\u001b\[[0-9;]*m/g, "").trim()}`);
              last.error = error;
            }
            if (normalizedStatus === "SUCCEEDED" && !last.completed) {
              nextLines.push("✓ Terraform apply complete");
              nextLines.push("✓ Post-deploy checks passed");
              last.completed = true;
            }

            return nextLines.slice(-80);
          });
          if (normalizedStatus === "SUCCEEDED") {
            dispatch(updateDeploymentStatus({
              id: selectedDeploymentId,
              status: "success",
              pipelineId: statusData.pipeline_id || details.pipeline_id || selectedDeploymentId,
            }));
          } else if (normalizedStatus === "FAILED") {
            dispatch(updateDeploymentStatus({
              id: selectedDeploymentId,
              status: "error",
              error: error || "Deployment failed",
            }));
          }
        }
      } catch (err) {
        if (!cancelled) {
          setActiveDeploymentError(err?.response?.data?.detail || err.message || "Failed to load deployment status");
        }
      }
    };
    loadStatus();
    const timer = setInterval(loadStatus, 5000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [dispatch, wizardMode, selectedDeploymentId]);

  const updateSrc = (key, value) => dispatch(updateSourceConfig({ [key]: value }));

  // ── Latest deployment ──────────────────────────────────────────────────────
  const latestDeployment = deployments.length > 0 ? deployments[deployments.length - 1] : null;
  const statusOnlyMode = wizardMode && selectedDeploymentId;

  /* ── Bucket state (COMMENTED OUT FOR NOW) ──────────────────────────────────
  // In edit mode the bucket is locked from editBucketName; user cannot change it.
  const [bucketMode, setBucketMode]               = useState(editMode ? "existing" : null);
  const [existingBucketName, setExistingBucketName] = useState(editMode ? (editBucketName || "") : "");
  const [bucketError, setBucketError]             = useState("");

  // Modal draft state (only used when NOT in edit mode)
  const [showBucketModal, setShowBucketModal]     = useState(false);
  const [modalBucketMode, setModalBucketMode]     = useState(null);
  const [modalBucketName, setModalBucketName]     = useState("");
  const [modalBucketNameError, setModalBucketNameError] = useState("");

  const [existingBuckets, setExistingBuckets]     = useState([]);
  const [bucketsLoading, setBucketsLoading]       = useState(false);
  const [bucketsError, setBucketsError]           = useState("");

  // Keep bucket in sync when edit mode values arrive (e.g. after Redux hydration)
  useEffect(() => {
    if (editMode) {
      setBucketMode("existing");
      setExistingBucketName(editBucketName || "");
    }
  }, [editMode, editBucketName]);

  const fetchBuckets = async () => {
    const projectId = selectedSinks.includes("bq")
      ? bqSink?.config?.bq_project_id
      : pubsubSink?.config?.gcp_project_id;

    if (!projectId) {
      setBucketsError("No GCP project ID available. Please configure a sink first.");
      return;
    }

    setBucketsLoading(true);
    setBucketsError("");
    try {
      const data = await getStorageBuckets(projectId);
      const raw   = Array.isArray(data) ? data : (data?.buckets ?? []);
      const names = raw.map((b) => (typeof b === "string" ? b : b.name));
      setExistingBuckets(names);
    } catch (e) {
      setBucketsError(e?.response?.data?.detail || e.message || "Failed to load buckets");
    } finally {
      setBucketsLoading(false);
    }
  };
  ────────────────────────────────────────────────────────────────────────── */

  const validatePendingConnections = async (log) => {
    const resolvedQueueUrl = getResolvedQueueUrl(sourceConfig);

    if (sourceTestStatus === "created") {
      log("→ Validating source connection...");
      if (sourceConfig.connector_id) {
        await validateStreamingConnector(sourceConfig.connector_id);
      } else {
        await validateStreamingSource({
          connector_type: "aws_sqs_source",
          queue_url: resolvedQueueUrl,
          aws_region: sourceConfig.region,
          auth_method: sourceConfig.auth_method || "oidc",
          aws_oidc_role_arn: sourceConfig.aws_oidc_role_arn || "",
          access_key_id: sourceConfig.aws_access_key_id || "",
          secret_access_key: sourceConfig.aws_secret_access_key || "",
        });
      }
      dispatch(setSourceTestStatus({ status: "success", message: "Validated during deployment." }));
      log("✓ Source connection validated");
    }

    for (const sinkType of selectedSinks) {
      const sinkState = sinkType === "pubsub" ? pubsubSink : bqSink;
      if (sinkState.testStatus !== "created") continue;

      log(`→ Validating ${SINK_LABELS[sinkType]} sink...`);
      if (sinkState.config.connector_id) {
        await validateStreamingConnector(sinkState.config.connector_id);
      } else if (sinkType === "pubsub") {
        await validateStreamingSink({
          pubsub: {
            gcp_project_id: pubsubSink.config.gcp_project_id,
            topic_id: pubsubSink.config.topic_id,
          },
        });
      } else {
        await validateStreamingSink({
          bigquery: {
            bq_project_id: bqSink.config.bq_project_id,
            dataset_id: bqSink.config.dataset_id,
            table_id: bqSink.config.table_id,
            location: bqSink.config.location || "",
          },
        });
      }
      dispatch(setSinkTestStatus({
        sinkType,
        status: "success",
        message: "Validated during deployment.",
      }));
      log(`✓ ${SINK_LABELS[sinkType]} sink validated`);
    }
  };

  // Auto-select all tested sinks on mount
  useEffect(() => {
    if (testedSinks.length > 0 && selectedSinks.length === 0) {
      dispatch(setSelectedSinks(testedSinks));
    }
  }, [testedSinks, selectedSinks, dispatch]);

  if (!wizardMode) {
    return <DeploymentHistoryPage selectedDeploymentId={selectedDeploymentId} />;
  }

  if (statusOnlyMode) {
    const details = activeDeploymentStatus?.details || {};
    const status = activeDeploymentStatus?.status || "UNKNOWN";
    const normalizedStatus = normalizeStatus(status);
    const stage = activeDeploymentStatus?.stage || details.stage || "UNKNOWN";
    const isRunning = normalizedStatus === "RUNNING";
    const outputStatusClass =
      normalizedStatus === "SUCCEEDED" ? "success" :
      normalizedStatus === "FAILED" ? "error" :
      "running";
    return (
      <div className="pipeline-page">
        <PipelineStepBar currentStep="deploy" />
        <div className="pipeline-header">
          <h2 className="pipeline-title">Streaming Deployment Status</h2>
          <p className="pipeline-subtitle">Deployment progress and details for the selected streaming pipeline.</p>
        </div>
        <div className={`pipeline-deployment-output ${outputStatusClass}`}>
          <div className="pipeline-deployment-header">
            <span className="pipeline-deployment-title">
              {details.pipeline_name || activeDeploymentStatus?.pipeline_name || "Streaming Deployment"}
            </span>
            <div className="pipeline-deployment-status">
              <span className="pipeline-deployment-status-dot">{isRunning && <Spinner size={11} color={colors.blue400} />}</span>
              <span className="pipeline-deployment-status-label">{status} · {stage}</span>
            </div>
          </div>
          <div className="pipeline-deployment-body">
            {activeDeploymentError ? (
              <div className="pipeline-status-message error">{activeDeploymentError}</div>
            ) : !activeDeploymentStatus ? (
              <div style={{ color: colors.gray500 }}>Loading deployment status…</div>
            ) : (
              <>
                <div className="pipeline-summary-flow" style={{ marginBottom: 16 }}>
                  <div className="pipeline-summary-box source">
                    <div className="pipeline-summary-box-label">Deployment ID</div>
                    <div className="pipeline-summary-box-detail">{selectedDeploymentId}</div>
                  </div>
                  <div className="pipeline-summary-box sink">
                    <div className="pipeline-summary-box-label">Pipeline ID</div>
                    <div className="pipeline-summary-box-detail">{activeDeploymentStatus.pipeline_id || details.pipeline_id || "—"}</div>
                  </div>
                </div>
                {(activeDeploymentStatus.error_message || details.error) && (
                  <div className="pipeline-status-message error">
                    {activeDeploymentStatus.error_message || details.error}
                  </div>
                )}
                <TerraformLog lines={activeDeploymentLogs} />
              </>
            )}
          </div>
        </div>
        <div className="pipeline-actions">
          <AppButton variant="secondary" onClick={() => navigate(ROUTES.DEPLOY)}>
            ← Deployments
          </AppButton>
        </div>
      </div>
    );
  }

  /* ── Bucket modal auto-open (COMMENTED OUT) ────────────────────────────────
  // Open bucket modal automatically on first sink selection — but NOT in edit mode
  useEffect(() => {
    if (!editMode && selectedSinks.length > 0 && bucketMode === null && !anyRunning) {
      setModalBucketMode(null);
      setModalBucketName("");
      setModalBucketNameError("");
      setShowBucketModal(true);
    }
  }, [selectedSinks.length]); // eslint-disable-line react-hooks/exhaustive-deps

  const openBucketModal = () => {
    setModalBucketMode(bucketMode);
    setModalBucketName(existingBucketName);
    setModalBucketNameError("");
    setShowBucketModal(true);
  };

  const confirmBucketModal = () => {
    if (!modalBucketMode) { setModalBucketNameError("Please select a bucket option."); return; }
    if (!modalBucketName.trim()) {
      setModalBucketNameError(modalBucketMode === "existing" ? "Please select a bucket." : "Please enter a bucket name.");
      return;
    }
    setBucketMode(modalBucketMode);
    setExistingBucketName(modalBucketName.trim());
    setBucketError("");
    setShowBucketModal(false);
  };

  const cancelBucketModal = () => setShowBucketModal(false);
  ────────────────────────────────────────────────────────────────────────── */

  const toggleSink = (sinkType) => {
    const newSelection = selectedSinks.includes(sinkType)
      ? selectedSinks.filter((s) => s !== sinkType)
      : [...selectedSinks, sinkType];
    dispatch(setSelectedSinks(newSelection));
  };

  const sourceLabel = SOURCE_LABELS[sourceType] || sourceType;

  const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

  const pollDeploymentStatus = async (deploymentId, reduxId) => {
    const timeoutMs = 60 * 60 * 1000;
    const startedAt = Date.now();
    let lastStage = "";
    let lastError = "";

    const normalizeError = (value) => {
      if (!value) return "";
      return String(value).replace(/\u001b\[[0-9;]*m/g, "").trim();
    };

    while (Date.now() - startedAt < timeoutMs) {
      const statusData = await getDeploymentStatus(deploymentId);
      const stage      = statusData.stage  || "UNKNOWN";
      const status     = statusData.status || "RUNNING";
      const stageError = normalizeError(statusData.details?.error);

      if (stage !== lastStage) {
        dispatch(appendDeploymentLog({ id: reduxId, line: `→ Stage: ${stage}` }));
        lastStage = stage;
      }
      if (stageError && stageError !== lastError) {
        dispatch(appendDeploymentLog({ id: reduxId, line: `❌ Error: ${stageError}` }));
        lastError = stageError;
      }

      if (status === "SUCCEEDED") return statusData;
      if (status === "FAILED") throw new Error(stageError || "Deployment failed");

      await sleep(4000);
    }
    throw new Error("Deployment status polling timed out");
  };

  const runDeploy = async () => {
    /* ── Bucket validation (COMMENTED OUT) ─────────────────────────────────────
    // In edit mode the bucket is locked; skip validation
    if (!editMode) {
      if (!bucketMode) {
        setBucketError("Please select a bucket option before deploying.");
        return;
      }
      if (bucketMode === "existing" && !existingBucketName.trim()) {
        setBucketError("Please enter the existing bucket name.");
        return;
      }
    }
    setBucketError("");
    ────────────────────────────────────────────────────────────────────────── */

    // For edits we reuse the existing deployment ID so the backend can update it
    const deploymentId = editMode
      ? editDeploymentId
      : `deploy-${Date.now().toString(36)}`;

    dispatch(addDeployment({
      id: deploymentId,
      sinks: [...selectedSinks],
      startedAt: Date.now(),
    }));

    const log = (line) => dispatch(appendDeploymentLog({ id: deploymentId, line }));

    log(editMode
      ? `→ Updating deployment ${deploymentId}...`
      : "→ Connecting to deployment orchestrator...");

    // const bucketNameToUse = editMode ? editBucketName : existingBucketName.trim(); // COMMENTED OUT

    const resolvedQueueUrl = getResolvedQueueUrl(sourceConfig);
    if (resolvedQueueUrl && resolvedQueueUrl !== sourceConfig.queue_url) {
      dispatch(updateSourceConfig({ queue_url: resolvedQueueUrl }));
    }

    const payload = {
      deployment_id: deploymentId,
      pipeline_id: pipelineMetadata.pipeline_id || undefined,
      pipeline_name: pipelineMetadata.pipeline_name
        || sourceConfig.name
        || pubsubSink.config.name
        || bqSink.config.name
        || `streaming-${deploymentId}`,
      project_id: selectedSinks.includes("bq")
        ? bqSink.config.bq_project_id
        : pubsubSink.config.gcp_project_id,
      region:   selectedSinks.includes("bq") ? (bqSink.config.location || "") : "",
      location: selectedSinks.includes("bq") ? (bqSink.config.location || "") : "",

      aws_region:           sourceConfig.region,
      aws_sqs_queue_url:    resolvedQueueUrl,
      runtime_mode:          dedupe.runtime_mode || "cloud_function",
      auth_method:          sourceConfig.auth_method || "oidc",
      aws_oidc_role_arn:    sourceConfig.aws_oidc_role_arn || "",
      ...(sourceConfig.auth_method === "access_key"
        ? {
          aws_access_key_id: sourceConfig.aws_access_key_id,
          aws_secret_access_key: sourceConfig.aws_secret_access_key,
        }
        : {}),

      pubsub_topic_name: selectedSinks.includes("pubsub") ? pubsubSink.config.topic_id : null,
      pubsub_project_id: selectedSinks.includes("pubsub") ? pubsubSink.config.gcp_project_id : null,
      bq_project_id:     selectedSinks.includes("bq") ? bqSink.config.bq_project_id : null,
      bq_dataset_id:     selectedSinks.includes("bq") ? bqSink.config.dataset_id : null,
      bq_table_id:       selectedSinks.includes("bq") ? bqSink.config.table_id   : null,
      dedupe_policy: {
        event_id_path: eventIdPath,
        event_time_path: dedupe.event_time_path,
        dedupe_window_seconds: dedupe.dedupe_window_seconds ?? null,
        generate_event_id: true,
        event_id_strategy: "sha256",
      },
      ...(contract.loaded ? { contract_id: contract.contract_id } : {}),

      aws_token_signing_key: "",
      sql_user_password: "",
      // source_bucket_name: bucketNameToUse, // COMMENTED OUT - bucket selection disabled
      created_by: localStorage.getItem("user_email") || "admin",
    };

    log(`→ Deployment ID: ${deploymentId}`);
    log(`→ Source: ${sourceLabel} (${sourceConfig.region})`);
    selectedSinks.forEach((s) => log(`→ Sink: ${SINK_LABELS[s]}`));
    /* COMMENTED OUT - bucket logging
    if (editMode) {
      log(`→ Bucket (locked): ${bucketNameToUse}`);
      log("→ Submitting update to Terraform orchestrator...");
    } else {
      log("→ Submitting to Terraform orchestrator...");
    }
    */
    log("→ Checking connection validation status...");

    try {
      await validatePendingConnections(log);

      let res;
      if (editMode) {
        log("→ Updating metadata only...");
        res = await updatePipeline(deploymentId, {
          sqs_queue_url: resolvedQueueUrl,
          aws_region: sourceConfig.region,
          runtime_mode: dedupe.runtime_mode || "cloud_function",
          event_id_path: eventIdPath,
          event_time_path: dedupe.event_time_path,
          dedupe_window_seconds: dedupe.dedupe_window_seconds ?? 0,
          contract_id: contract.loaded ? contract.contract_id : undefined,
          sinks: selectedSinks.map((sinkType, index) => (
            sinkType === "pubsub"
              ? {
                sink_type: "pubsub",
                enabled: true,
                order_index: index,
                project_id: pubsubSink.config.gcp_project_id,
                topic: pubsubSink.config.topic_id,
              }
              : {
                sink_type: "bigquery_storage_write",
                enabled: true,
                order_index: index,
                transformations: {
                  apply_flattening: !!bqSink.config.transformations?.apply_flattening,
                },
                project_id: bqSink.config.bq_project_id,
                dataset_id: bqSink.config.dataset_id,
                table_id: bqSink.config.table_id,
              }
          )),
        });
        log(`→ Metadata updated: ${(res?.updated_tables || []).join(", ") || "no table changes"}`);
        dispatch(updateDeploymentStatus({
          id: deploymentId,
          status: "success",
          pipelineId: deploymentId,
        }));
        dispatch(exitEditMode());
        return;
      } else {
        // POST /deployments for new pipelines
        log("→ Submitting to Terraform orchestrator...");
        res = await deployPipeline(payload);
      }

      log(`→ Deployment accepted: ${res?.deployment_id || deploymentId}`);
      log("→ Waiting for deployment completion...");
      await pollDeploymentStatus(deploymentId, deploymentId);

      log("✓ Terraform apply complete");
      log("✓ Schema applied");
      log("✓ Post-deploy checks passed");

      dispatch(updateDeploymentStatus({
        id: deploymentId,
        status: "success",
        pipelineId: deploymentId,
      }));

      // Clear edit mode after a successful update
      if (editMode) {
        dispatch(exitEditMode());
      }
    } catch (err) {
      log(`❌ Error: ${err.message}`);
      dispatch(updateDeploymentStatus({
        id: deploymentId,
        status: "error",
        error: err.message,
      }));
    }
  };

  const handleReset = () => {
    dispatch(resetPipeline());
    navigate(ROUTES.SOURCE);
  };

  // ── Status indicators ──────────────────────────────────────────────────────
  const deployStatus = latestDeployment?.status ?? null;
  const statusColor  =
    deployStatus === "running" ? colors.blue400
    : deployStatus === "success" ? colors.green500
    : deployStatus === "error"   ? (colors.red500 || "#ea4335")
    : colors.gray400;

  const statusDot =
    deployStatus === "running" ? <Spinner size={11} color={colors.blue400} />
    : deployStatus === "success" ? <span style={{ fontSize: 10, color: colors.green500 }}>●</span>
    : deployStatus === "error"   ? <span style={{ fontSize: 10, color: colors.red500 || "#ea4335" }}>●</span>
    : null;

  const statusLabel =
    deployStatus === "running" ? "Running"
    : deployStatus === "success" ? "Succeeded"
    : deployStatus === "error"   ? "Failed"
    : null;

  return (
    <div className="pipeline-page">
      <PipelineStepBar currentStep="deploy" />

      {/* ── Edit Mode Banner ─────────────────────────────── */}
      {editMode && (
        <div className="pipeline-edit-banner">
          <span className="pipeline-edit-banner-icon">✏️</span>
          <div>
            <span className="pipeline-edit-banner-label">Edit Mode</span>
            <span className="pipeline-edit-banner-text">
              {" "}— Changes will be applied via{" "}
              <span className="pipeline-edit-banner-code">
                PUT /deployments/{editDeploymentId}
              </span>
            </span>
          </div>
        </div>
      )}

      <div className="pipeline-header">
        <h2 className="pipeline-title">
          {editMode ? "Update Pipeline" : "Deploy Pipeline"}
        </h2>
        <p className="pipeline-subtitle">
          {editMode
            ? "Review your updated configuration and apply the changes."
            : "Select which sink(s) to deploy and review your configuration."}
        </p>
      </div>

      {/* ── Bucket Selection Modal (COMMENTED OUT FOR NOW) ────────────────────
      {!editMode && (
        <Modal
          open={showBucketModal}
          onCancel={cancelBucketModal}
          ... (full modal code commented out)
        </Modal>
      )}
      ────────────────────────────────────────────────────────────────────── */}

      {/* ── Sink Selection ───────────────────────────────── */}
      <div className="pipeline-summary-card">
        <div className="pipeline-summary-label">
          Select Sink(s) to Deploy
        </div>
        <div className="pipeline-sink-selection">
          {configuredSinks.includes("pubsub") && (
            <div
              onClick={() => toggleSink("pubsub")}
              className={`pipeline-sink-card ${selectedSinks.includes("pubsub") ? "selected" : ""}`}
            >
              <Checkbox checked={selectedSinks.includes("pubsub")} />
              <div className="pipeline-sink-card-content">
                <div className="pipeline-sink-card-title">📨 Google Pub/Sub</div>
                <div className="pipeline-sink-card-details">
                  {pubsubSink.config.gcp_project_id} / {pubsubSink.config.topic_id}
                </div>
              </div>
            </div>
          )}
          {configuredSinks.includes("bq") && (
            <div
              onClick={() => toggleSink("bq")}
              className={`pipeline-sink-card ${selectedSinks.includes("bq") ? "selected" : ""}`}
            >
              <Checkbox checked={selectedSinks.includes("bq")} />
              <div className="pipeline-sink-card-content">
                <div className="pipeline-sink-card-title">📊 Google BigQuery</div>
                <div className="pipeline-sink-card-details">
                  {bqSink.config.bq_project_id}.{bqSink.config.dataset_id}
                  {bqSink.config.table_id && `.${bqSink.config.table_id}`}
                </div>
              </div>
            </div>
          )}
        </div>
        {selectedSinks.length === 0 && (
          <p className="pipeline-action-hint">Select at least one sink to deploy</p>
        )}
      </div>

      {/* ── Pipeline Summary ─────────────────────────────── */}
      <div className="pipeline-summary-card">
        <div className="pipeline-summary-label">
          Pipeline Summary
        </div>
        <div className="pipeline-summary-flow">
          <div className="pipeline-summary-box source">
            <div className="pipeline-summary-box-label">Source</div>
            <div className="pipeline-summary-box-title">{sourceLabel}</div>
            <div className="pipeline-summary-box-detail">{sourceConfig.region || "—"}</div>
          </div>
          <div className="pipeline-summary-arrow">→</div>
          <div className="pipeline-summary-box sink">
            <div className="pipeline-summary-box-label">
              Sink{selectedSinks.length > 1 ? "s" : ""}
            </div>
            {selectedSinks.length > 0 ? selectedSinks.map((s, i) => (
              <div key={s}>
                <div className="pipeline-summary-box-title">{SINK_LABELS[s]}</div>
                <div className="pipeline-summary-box-detail">
                  {s === "pubsub" ? pubsubSink.config.gcp_project_id : bqSink.config.bq_project_id}
                </div>
                {i < selectedSinks.length - 1 && <div style={{ height: 1, background: colors.cardBorder, margin: "8px 0" }} />}
              </div>
            )) : <div style={{ fontSize: 13, color: colors.gray500 }}>—</div>}
          </div>
        </div>
      </div>

      {/* ── Bucket status badge (COMMENTED OUT FOR NOW) ──────────────────────
      {(bucketMode !== null || editMode) && (
        <div className={`pipeline-bucket-badge ${editMode ? "locked" : "confirmed"}`}>
          ... (bucket badge code commented out)
        </div>
      )}
      ────────────────────────────────────────────────────────────────────── */}

      {/* ── Latest Deployment Output ─────────────────────── */}
      {latestDeployment && (
        <div className={`pipeline-deployment-output ${deployStatus || ""}`}>
          <div className="pipeline-deployment-header">
            <span className="pipeline-deployment-title">
              {editMode ? "Update Output" : "Deployment Output"}
            </span>
            {statusLabel && (
              <div className="pipeline-deployment-status">
                <span className="pipeline-deployment-status-dot">{statusDot}</span>
                <span className="pipeline-deployment-status-label" style={{ color: statusColor }}>{statusLabel}</span>
              </div>
            )}
          </div>
          <div className="pipeline-deployment-body">
            <TerraformLog lines={latestDeployment.logs} />

            {deployStatus === "error" && (
              <div className="pipeline-status-message error">
                <span className="pipeline-status-message-icon">✕</span>
                <div>
                  <div className="pipeline-status-message-title error">
                    {editMode ? "Update Failed" : "Deployment Failed"}
                  </div>
                  <div className="pipeline-status-message-text">Check the logs above for details</div>
                </div>
              </div>
            )}

            {deployStatus === "success" && (
              <div className="pipeline-status-message success">
                <span className="pipeline-status-message-icon">🚀</span>
                <div>
                  <div className="pipeline-status-message-title success">
                    {editMode ? "Pipeline Updated Successfully!" : "Pipeline Deployed Successfully!"}
                  </div>
                  <div className="pipeline-status-message-text">
                    {editMode ? "Your changes are now live." : "Your pipeline is now live and streaming data."}
                  </div>
                </div>
              </div>
            )}
          </div>
        </div>
      )}

      {/* COMMENTED OUT - bucket error display
      {bucketError && (
        <p style={{ fontSize: 12, color: "#ea4335", marginBottom: 16 }}>⚠ {bucketError}</p>
      )}
      */}

      {/* ── Actions ──────────────────────────────────────── */}
      <div className="pipeline-actions">
        <AppButton variant="secondary" onClick={() => navigate(ROUTES.REVIEW)}>
          ← Back
        </AppButton>

        <AppButton
          variant="primary"
          onClick={runDeploy}
          disabled={selectedSinks.length === 0 || anyRunning}
          className="deploy-action-button"
        >
          {anyRunning ? (
            <span className="deploy-action-loading">
              <Spinner size={13} />
              {editMode ? "Updating…" : "Deploying…"}
            </span>
          ) : deployStatus === "error" ? (
            editMode ? "🔄 Retry Update" : "🔄 Retry Deploy"
          ) : editMode ? (
            "✏️ Apply Changes"
          ) : (
            "🚀 Deploy with Terraform"
          )}
        </AppButton>

        {deployments.length > 0 && !anyRunning && (
          <AppButton variant="secondary" onClick={handleReset}>
            New Pipeline
          </AppButton>
        )}
      </div>
    </div>
  );
};

export default DeployPage;
