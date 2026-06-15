import { useState, useEffect, useMemo } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import { Tag, Tooltip, Space } from "antd";
import {
  PlusOutlined,
  LinkOutlined,
  PlayCircleOutlined,
  PauseCircleOutlined,
  CloseCircleOutlined,
  CheckCircleOutlined,
} from "@ant-design/icons";

import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { getStatusInfo, FILTER_TABS } from "@/utils/statusHelpers";
import { resolvePipelineId, formatDateTime } from "@/utils/helpers";
import {
  selectDashboardLoading,
  selectDashboardLoadingSummary,
  selectDashboardLoadingActivity,
  selectDashboardLoadingHealth,
  selectStreamPipelines,
  selectStreamSources,
  selectStreamSinks,
  selectBatchPipelines,
  selectDashboardSummary,
  selectDashboardActivity,
  selectActivityError,
  selectHealthError,
  selectSelectedPipelineHealth,
  selectSelectedEnvironmentId,
} from "@/store/selectors";
import {
  useStreamingPipelineActions,
  useBatchPipelineActions,
  useBatchJobFilters,
  useActionLoading,
} from "@/hooks";
import {
  fetchDashboardSummary,
  fetchDashboardActivity,
  fetchStreamPipelines,
  fetchBatchPipelines,
  clearDashboard,
  clearSelectedPipelineHealth,
  fetchSelectedPipelineHealth,
} from "../store";
import { AppButton } from "@/components/ui";
import {
  BatchJobGroup,
  TableDetailPanel,
  StreamPipelineDetailDrawer,
  SourcesSinksTable,
  DashboardActivityPanel,
  WorkflowHint,
  ConnectorCard,
  AddConnectorCard,
} from "../components";
import { getPipelineLogLinks } from "../utils/pipelineLogLinks";
import spinnerIcon from "@/assets/icons/spinner.svg";
import "@/styles/dashboard.css";
// import "./Dashboard.css";

const STATUS_ICON = {
  Running: <PlayCircleOutlined />,
  Failed: <CloseCircleOutlined />,
  Paused: <PauseCircleOutlined />,
  Pending: <PauseCircleOutlined />,
  Succeeded: <CheckCircleOutlined />,
};

const getActivityPipelineType = (item) => {
  const explicitType = String(item.pipelineType || "").toLowerCase();
  if (explicitType === "batch") return "batch";
  if (explicitType === "streaming" || explicitType === "stream") return "stream";

  const activityType = String(item.type || "").toLowerCase();
  if (activityType.includes("batch")) return "batch";
  if (activityType.includes("stream") || activityType === "deployment") return "stream";
  return null;
};

const DashboardPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();
  const location = useLocation();

  const activeTab = new URLSearchParams(location.search).get("tab") || "stream";

  // Redux selectors
  const loading = useSelector(selectDashboardLoading);
  const loadingSummary = useSelector(selectDashboardLoadingSummary);
  const loadingActivity = useSelector(selectDashboardLoadingActivity);
  const loadingHealth = useSelector(selectDashboardLoadingHealth);
  const streamPipelines = useSelector(selectStreamPipelines);
  const streamSources = useSelector(selectStreamSources);
  const streamSinks = useSelector(selectStreamSinks);
  const batchData = useSelector(selectBatchPipelines);
  const summary = useSelector(selectDashboardSummary);
  const activity = useSelector(selectDashboardActivity);
  const activityError = useSelector(selectActivityError);
  const healthError = useSelector(selectHealthError);
  const selectedHealth = useSelector(selectSelectedPipelineHealth);
  const selectedEnvironmentId = useSelector(selectSelectedEnvironmentId);

  const batchConnectors = batchData?.connectors || [];
  const batchJobs = batchData?.jobs || [];

  // Local UI state
  const [filter, setFilter] = useState("All");
  const [selectedId, setSelectedId] = useState(null);
  const [selectedConnector, setSelectedConnector] = useState(null);
  const [selectedStreamSource, setSelectedStreamSource] = useState(null);
  const [selectedStreamSink, setSelectedStreamSink] = useState(null);
  const [selectedStreamPipeline, setSelectedStreamPipeline] = useState(null);
  const [expandedJobs, setExpandedJobs] = useState([]);
  const [selectedTable, setSelectedTable] = useState(null);

  // Custom hooks
  const { actionLoading } = useActionLoading();
  const {
    handleRedeployStreamingPipeline,
    handleDestroyStreamingPipeline,
    handleStreamingRuntimeAction,
    handleEditStreamingPipeline,
  } = useStreamingPipelineActions({
    selectedEnvironmentId,
    onPipelineUpdated: (updated) => {
      if (updated) {
        setSelectedStreamPipeline(updated);
      } else {
        setSelectedStreamPipeline(null);
      }
    },
  });
  const {
    handleNavigateToBatchEdit,
    handleTriggerConnectionLoad,
    handleRedeployBatchDag,
    handleTriggerBatchTable,
    handleRefreshBatchTableSchema,
  } = useBatchPipelineActions({ selectedEnvironmentId });
  const {
    batchJobSearch,
    setBatchJobSearch,
    batchDagFilter,
    setBatchDagFilter,
    batchLoadFilter,
    setBatchLoadFilter,
    batchScheduleFilter,
    setBatchScheduleFilter,
    batchDagOptions,
    batchLoadOptions,
    batchScheduleOptions,
    filteredBatchJobs,
  } = useBatchJobFilters({ batchJobs, selectedConnector, statusFilter: filter });

  // Redirect if no tab param
  useEffect(() => {
    if (!new URLSearchParams(location.search).get("tab")) {
      navigate("/overview?tab=stream", { replace: true });
    }
  }, [location.search, navigate]);

  // Fetch data
  useEffect(() => {
    dispatch(fetchDashboardSummary(selectedEnvironmentId));
  }, [dispatch, selectedEnvironmentId]);

  useEffect(() => {
    dispatch(
      fetchDashboardActivity({
        envId: selectedEnvironmentId,
        limit: 25,
        pipelineType: activeTab === "batch" ? "batch" : "streaming",
      })
    );
  }, [activeTab, dispatch, selectedEnvironmentId]);

  useEffect(() => {
    if (activeTab === "stream") {
      dispatch(fetchStreamPipelines(selectedEnvironmentId));
    } else {
      dispatch(fetchBatchPipelines(selectedEnvironmentId));
    }
    setSelectedId(null);
    setSelectedStreamSource(null);
    setSelectedStreamSink(null);
    setFilter("All");
  }, [activeTab, dispatch, selectedEnvironmentId]);

  useEffect(() => {
    return () => dispatch(clearDashboard());
  }, [dispatch]);

  // Auto-select first connector/pipeline
  useEffect(() => {
    if (activeTab !== "batch") return;
    if (!batchConnectors.length) {
      setSelectedConnector(null);
      return;
    }
    if (!selectedConnector || !batchConnectors.some((c) => c.id === selectedConnector)) {
      setSelectedConnector(batchConnectors[0].id);
    }
  }, [activeTab, batchConnectors, selectedConnector]);

  useEffect(() => {
    if (activeTab !== "stream") {
      dispatch(clearSelectedPipelineHealth());
      return;
    }
    if (!streamPipelines.length) {
      setSelectedId(null);
      dispatch(clearSelectedPipelineHealth());
      return;
    }
    if (!selectedId || !streamPipelines.some((p) => resolvePipelineId(p) === selectedId)) {
      setSelectedId(resolvePipelineId(streamPipelines[0]));
    }
  }, [activeTab, dispatch, selectedId, streamPipelines]);

  useEffect(() => {
    if (activeTab !== "stream" || !selectedId) return;
    dispatch(fetchSelectedPipelineHealth(selectedId));
  }, [activeTab, dispatch, selectedId]);

  // Stats
  const stats = useMemo(() => {
    const pipelines = summary?.pipelines || {};
    const runs = summary?.runs_last_24h || {};
    return {
      total: pipelines.total || 0,
      active: pipelines.active || 0,
      failed: pipelines.failed_last_24h || 0,
      success_rate: `${Number(runs.success_rate || 0).toFixed(1)}%`,
      cost: `$${Number(summary?.cost_this_week_usd || 0).toFixed(2)}`,
    };
  }, [summary]);

  // Handlers
  const handleNewPipeline = () => {
    if (activeTab === "batch") {
      localStorage.removeItem(STORAGE_KEYS.BATCH_CONNECTION_ID);
      localStorage.removeItem(STORAGE_KEYS.BATCH_RDS_CONNECTION_DRAFT);
      navigate(ROUTES.BATCH_CONNECTION_SELECT);
    } else {
      localStorage.removeItem(STORAGE_KEYS.PIPELINE_DRAFT);
      navigate(ROUTES.SOURCE_SELECT);
    }
  };

  const handleToggleJob = (jobKey) => {
    setExpandedJobs((prev) =>
      prev.includes(jobKey) ? prev.filter((k) => k !== jobKey) : [...prev, jobKey]
    );
  };

  // Filtered pipelines
  const filteredPipelines = useMemo(() => {
    let pipelines = streamPipelines;
    if (filter !== "All") {
      pipelines = pipelines.filter((p) => getStatusInfo(p).label === filter);
    }
    if (selectedStreamSource) {
      pipelines = pipelines.filter((p) => p.source_connector_id === selectedStreamSource);
    }
    if (selectedStreamSink) {
      pipelines = pipelines.filter((p) => (p.sink_connector_ids || []).includes(selectedStreamSink));
    }
    return pipelines;
  }, [streamPipelines, filter, selectedStreamSource, selectedStreamSink]);

  const filteredActivity = useMemo(
    () => activity.filter((item) => getActivityPipelineType(item) === activeTab),
    [activity, activeTab]
  );

  const selectedConnectorName =
    batchConnectors.find((c) => c.id === selectedConnector)?.name || "All connections";

  return (
    <div className="dashboard unified-dashboard-v3">
      {/* Metrics Cards */}
      <div className="dashboard__stats">
        <div className="stat-card">
          <span className="stat-card__label">Total Pipelines</span>
          <span className="stat-card__value">{loadingSummary ? "—" : stats.total}</span>
        </div>
        <div className="stat-card">
          <span className="stat-card__label">Active Pipelines</span>
          <span className="stat-card__value running">{loadingSummary ? "—" : stats.active}</span>
        </div>
        <div className="stat-card">
          <span className="stat-card__label">Failed (24h)</span>
          <span className="stat-card__value failed">{loadingSummary ? "—" : stats.failed}</span>
        </div>
        <div className="stat-card">
          <span className="stat-card__label">Success Rate</span>
          <span className="stat-card__value succeeded">{loadingSummary ? "—" : stats.success_rate}</span>
        </div>
        <div className="stat-card">
          <span className="stat-card__label">Cost This Week</span>
          <span className="stat-card__value info">{loadingSummary ? "—" : stats.cost}</span>
        </div>
        <div className="stat-card">
          <span className="stat-card__label">Data Processed</span>
          <span className="stat-card__value">{loadingSummary ? "—" : "N/A"}</span>
        </div>
      </div>

      <WorkflowHint activeTab={activeTab} />

      {/* Content */}
      <div className="dashboard__content">
        {activeTab === "batch" ? (
          <>
            {/* Batch Header */}
            <div className="batch-header">
              <h2 className="batch-header__title">Batch Pipelines</h2>
              <AppButton variant="success" icon={<PlusOutlined />} onClick={handleNewPipeline}>
                New Batch Pipeline
              </AppButton>
            </div>

            <div className="dashboard__overview-grid dashboard__overview-grid--single">
              <DashboardActivityPanel
                activity={filteredActivity}
                loading={loadingActivity}
                error={activityError}
              />
            </div>

            {/* Connections */}
            <div className="dashboard__card">
              <div className="dashboard__card-header">
                <span className="dashboard__card-title">Connections</span>
                <AppButton variant="link" icon={<PlusOutlined />} onClick={handleNewPipeline}>
                  Add connection
                </AppButton>
              </div>
              <div className="connector-grid">
                {batchConnectors.map((connector) => (
                  <ConnectorCard
                    key={connector.id}
                    connector={connector}
                    selected={selectedConnector === connector.id}
                    onClick={() => setSelectedConnector(connector.id)}
                    onUpdateTables={() => handleNavigateToBatchEdit(connector, ROUTES.BATCH_TABLES)}
                    onConfigureColumns={() => handleNavigateToBatchEdit(connector, ROUTES.BATCH_COLUMNS)}
                    onTriggerLoad={handleTriggerConnectionLoad}
                    actionLoading={actionLoading}
                  />
                ))}
                <AddConnectorCard onClick={handleNewPipeline} />
              </div>
            </div>

            {/* Batch Jobs */}
            <div className="batch-jobs-section">
              <div className="batch-jobs-header">
                <div className="batch-jobs-header-left">
                  <h3 className="batch-jobs-title">Batch jobs — {selectedConnectorName}</h3>
                </div>
                <div className="batch-jobs-filters">
                  {["All", "Running", "Failed", "Paused"].map((f) => (
                    <button
                      key={f}
                      className={`batch-jobs-filter ${filter === f ? "batch-jobs-filter--active" : ""}`}
                      onClick={() => setFilter(f)}
                    >
                      {f}
                    </button>
                  ))}
                </div>
              </div>

              <div className="batch-jobs-toolbar">
                <input
                  className="batch-jobs-search"
                  value={batchJobSearch}
                  onChange={(e) => setBatchJobSearch(e.target.value)}
                  placeholder="Search table, destination, DAG, load type, status, schedule, connection id..."
                />
                <select
                  className="batch-jobs-select"
                  value={batchDagFilter}
                  onChange={(e) => setBatchDagFilter(e.target.value)}
                >
                  {batchDagOptions.map((value) => (
                    <option key={value} value={value}>
                      DAG: {value}
                    </option>
                  ))}
                </select>
                <select
                  className="batch-jobs-select"
                  value={batchLoadFilter}
                  onChange={(e) => setBatchLoadFilter(e.target.value)}
                >
                  {batchLoadOptions.map((value) => (
                    <option key={value} value={value}>
                      Load: {value}
                    </option>
                  ))}
                </select>
                <select
                  className="batch-jobs-select"
                  value={batchScheduleFilter}
                  onChange={(e) => setBatchScheduleFilter(e.target.value)}
                >
                  {batchScheduleOptions.map((value) => (
                    <option key={value} value={value}>
                      Schedule: {value}
                    </option>
                  ))}
                </select>
              </div>

              <div className="batch-jobs-accordion">
                {filteredBatchJobs.length === 0 ? (
                  <div className="batch-jobs-empty">
                    <span className="batch-jobs-empty-icon">📋</span>
                    <span>No batch jobs found</span>
                  </div>
                ) : (
                  filteredBatchJobs.map((job) => (
                    <BatchJobGroup
                      key={job.key}
                      job={job}
                      isExpanded={expandedJobs.includes(job.key)}
                      onToggleExpand={() => handleToggleJob(job.key)}
                      selectedTable={selectedTable}
                      onSelectTable={setSelectedTable}
                      filter={filter}
                      onRedeploy={handleRedeployBatchDag}
                      onTriggerTable={handleTriggerBatchTable}
                      redeploying={actionLoading === `redeploy:${job.jobId || job.dagId}`}
                      triggeringTable={actionLoading?.startsWith("trigger:") ? actionLoading.replace("trigger:", "") : ""}
                    />
                  ))
                )}
              </div>
            </div>
          </>
        ) : (
          /* Stream Pipelines */
          <>
            <div className="stream-pipelines-section">
              <div className="stream-pipelines-header">
                <div className="stream-pipelines-header-left">
                  <span className="stream-pipelines-icon">⚡</span>
                  <h3 className="stream-pipelines-title">Stream Pipelines</h3>
                  <Tag className="stream-pipelines-count">{filteredPipelines.length}</Tag>
                </div>
                <AppButton
                  variant="primary"
                  icon={<PlusOutlined />}
                  onClick={handleNewPipeline}
                  loading={actionLoading === "new-stream-pipeline"}
                  size="medium"
                >
                  New Stream Pipeline
                </AppButton>
              </div>

              <div className="stream-pipelines-filters">
                {FILTER_TABS.map((f) => (
                  <button
                    key={f}
                    onClick={() => setFilter(f)}
                    className={`stream-pipeline-filter ${filter === f ? "stream-pipeline-filter--active" : ""}`}
                  >
                    {f}
                  </button>
                ))}
              </div>

              {loading ? (
                <div className="stream-pipelines-empty">
                  <img src={spinnerIcon} width={22} height={22} alt="loading" />
                  <span>Loading pipelines...</span>
                </div>
              ) : filteredPipelines.length === 0 ? (
                <div className="stream-pipelines-empty">
                  <span className="stream-pipelines-empty-icon">📭</span>
                  <span>No stream pipelines found.</span>
                </div>
              ) : (
                <div className="stream-pipelines-list">
                  {filteredPipelines.map((p) => {
                    const status = getStatusInfo(p);
                    const id = resolvePipelineId(p);
                    const name = p.name || id || "Untitled";
                    const sinkLabel = Number(p.sink_count || 0) === 1 ? "1 sink" : `${p.sink_count || 0} sinks`;
                    const sourceName = p.source_name || "Unknown Source";
                    const runType = p.run_type || "Streaming Run";
                    const lastActivity = p.last_run_at || p.deployed_at || p.created_at;
                    const logLinks = getPipelineLogLinks(p);

                    return (
                      <div
                        key={id}
                        className={`stream-pipeline-item ${selectedId === id ? "stream-pipeline-item--active" : ""}`}
                        onClick={() => {
                          setSelectedId(id);
                          setSelectedStreamPipeline(p);
                        }}
                      >
                        <div className="stream-pipeline-item-left">
                          <span className={`stream-pipeline-dot stream-pipeline-dot--${status.badge}`} />
                          <div className="stream-pipeline-info">
                            <div className="stream-pipeline-name">{name}</div>
                            <div className="stream-pipeline-source">Source — {sourceName}</div>
                            <div className="stream-pipeline-meta">
                              {runType} · {formatDateTime(lastActivity)}
                            </div>
                          </div>
                        </div>
                        <div className="stream-pipeline-item-center">
                          <span className="stream-pipeline-endpoint">{sourceName}</span>
                        </div>
                        <div className="stream-pipeline-item-right">
                          <span className="stream-pipeline-sinks">{sinkLabel}</span>
                          {(logLinks.relay || logLinks.dataflow) && (
                            <Space size={4} onClick={(e) => e.stopPropagation()}>
                              {logLinks.relay && (
                                <Tooltip title="Open relay Cloud Function logs">
                                  <AppButton
                                    variant="secondary"
                                    size="small"
                                    icon={<LinkOutlined />}
                                    href={logLinks.relay}
                                    target="_blank"
                                    rel="noreferrer"
                                  >
                                    Relay logs
                                  </AppButton>
                                </Tooltip>
                              )}
                              {logLinks.dataflow && (
                                <Tooltip title="Open Dataflow job logs">
                                  <AppButton
                                    variant="secondary"
                                    size="small"
                                    icon={<LinkOutlined />}
                                    href={logLinks.dataflow}
                                    target="_blank"
                                    rel="noreferrer"
                                  >
                                    Dataflow logs
                                  </AppButton>
                                </Tooltip>
                              )}
                            </Space>
                          )}
                          <Tag
                            className="stream-pipeline-status"
                            color={
                              status.label === "Failed"
                                ? "error"
                                : status.label === "Running"
                                  ? "processing"
                                  : status.label === "Succeeded"
                                    ? "success"
                                    : status.label === "Paused"
                                      ? "warning"
                                      : "default"
                            }
                            icon={STATUS_ICON[status.label]}
                          >
                            {status.label}
                          </Tag>
                        </div>
                      </div>
                    );
                  })}
                </div>
              )}
            </div>

            <div className="dashboard__overview-grid dashboard__overview-grid--single">
              <DashboardActivityPanel
                activity={filteredActivity}
                loading={loadingActivity}
                error={activityError}
              />
            </div>

            <SourcesSinksTable
              data={streamSources}
              type="sources"
              loading={loading}
              onSelect={(source) => setSelectedStreamSource((prev) => (prev === source.id ? null : source.id))}
            />

            <SourcesSinksTable
              data={streamSinks}
              type="sinks"
              loading={loading}
              onSelect={(sink) => setSelectedStreamSink((prev) => (prev === sink.id ? null : sink.id))}
            />
          </>
        )}
      </div>

      {/* Drawers */}
      {activeTab === "batch" && (
        <TableDetailPanel
          table={selectedTable}
          open={!!selectedTable}
          onClose={() => setSelectedTable(null)}
          onTriggerLoad={handleTriggerBatchTable}
          onRefreshSchema={handleRefreshBatchTableSchema}
          onRedeploy={handleRedeployBatchDag}
          actionLoading={actionLoading}
        />
      )}

      {activeTab === "stream" && (
        <StreamPipelineDetailDrawer
          pipeline={selectedStreamPipeline}
          health={selectedHealth}
          healthLoading={loadingHealth}
          healthError={healthError}
          open={!!selectedStreamPipeline}
          onClose={() => setSelectedStreamPipeline(null)}
          onRedeploy={handleRedeployStreamingPipeline}
          onPause={(pipeline) => handleStreamingRuntimeAction(pipeline, "pause")}
          onResume={(pipeline) => handleStreamingRuntimeAction(pipeline, "resume")}
          onDestroy={handleDestroyStreamingPipeline}
          onEdit={handleEditStreamingPipeline}
          actionLoading={actionLoading}
        />
      )}
    </div>
  );
};

export default DashboardPage;
