import React, { useState, useEffect, useMemo } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import {
  Card,
  Table,
  Button,
  Dropdown,
  Tag,
  Space,
  Alert,
  Tabs,
  Statistic,
  Row,
  Col,
  Timeline,
  message,
  Modal,
} from "antd";
import {
  PlusOutlined,
  DownOutlined,
  WarningOutlined,
  CheckCircleOutlined,
  ReloadOutlined,
  EyeOutlined,
} from "@ant-design/icons";

import { API_ENDPOINTS, ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { getStatusInfo } from "@/utils/statusHelpers";
import { resolvePipelineId, extractApiError } from "@/utils/helpers";
import {
  enterStreamingPipelineEdit,
  resetPipeline,
} from "@/features/pipeline/pipelineSlice";
import {
  fetchDashboardSummary,
  fetchDashboardActivity,
  fetchStreamPipelines,
  fetchBatchPipelines,
  clearDashboard,
  clearSelectedPipelineHealth,
  fetchSelectedPipelineHealth,
} from "../store";
import { DashboardCharts, StreamPipelineDetailDrawer } from "../components";
import { controlPipelineRuntime, destroyPipeline, waitForDeploymentStatus, resolveStreamingDeploymentId, redeployPipeline } from "@/services/dashboardApi";
import { fetchStreamingPipelineForEdit } from "@/services/streamingApi";
import {
  formatNumber,
  formatCurrency,
  formatBytes,
  formatDateTime,
} from "../../../utils/helpers";
import "./Dashboard.css";

// ─── Helper Functions ─────────────────────────────────────────
// Moved to utils/helpers.js

// ─── Main Component ───────────────────────────────────────────
const DashboardPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();

  // Redux state
  const loading = useSelector((s) => s.dashboard.loading);
  const loadingSummary = useSelector((s) => s.dashboard.loadingSummary);
  const loadingActivity = useSelector((s) => s.dashboard.loadingActivity);
  const loadingHealth = useSelector((s) => s.dashboard.loadingHealth);
  const streamPipelines = useSelector((s) => s.dashboard.streamPipelines);
  const streamSources = useSelector((s) => s.dashboard.streamSources);
  const streamSinks = useSelector((s) => s.dashboard.streamSinks);
  const batchData = useSelector((s) => s.dashboard.batchPipelines);
  const summary = useSelector((s) => s.dashboard.summary);
  const activity = useSelector((s) => s.dashboard.activity);
  const selectedHealth = useSelector((s) => s.dashboard.selectedPipelineHealth);
  const healthError = useSelector((s) => s.dashboard.healthError);
  const selectedEnvironmentId = useSelector((s) => s.environments?.selectedEnvironmentId);

  const batchConnectors = batchData?.connectors || [];
  const batchJobs = batchData?.jobs || [];

  // Local state
  const [activeTab, setActiveTab] = useState("all");
  const [searchText, setSearchText] = useState("");
  const [selectedStreamPipeline, setSelectedStreamPipeline] = useState(null);
  const [actionLoading, setActionLoading] = useState(null);

  // Fetch data on mount
  useEffect(() => {
    dispatch(fetchDashboardSummary(selectedEnvironmentId));
    dispatch(fetchDashboardActivity({ envId: selectedEnvironmentId, limit: 25 }));
    dispatch(fetchStreamPipelines(selectedEnvironmentId));
    dispatch(fetchBatchPipelines(selectedEnvironmentId));
    return () => dispatch(clearDashboard());
  }, [dispatch, selectedEnvironmentId]);

  // ── Combine pipelines ─────────────────────────────────────
  const allPipelines = useMemo(() => {
    const streaming = streamPipelines.map((p) => ({
      ...p,
      type: "streaming",
      key: p.pipeline_id || p.deployment_id || p.id,
      name: p.name || p.pipeline_id || "Untitled",
      source: p.source_name || "Unknown",
      destination: `${p.sink_count || 0} sink${p.sink_count === 1 ? "" : "s"}`,
      lastRun: p.last_run_at || p.deployed_at,
      throughput: p.records_processed_24h ? `${formatNumber(p.records_processed_24h)} records` : "—",
      alerts: p.alerts_firing || 0,
    }));

    const batch = batchJobs.flatMap((job) =>
      (job.tables || []).map((table) => ({
        ...table,
        type: "batch",
        key: `batch-${job.jobId}-${table.name}`,
        name: table.name,
        source: job.connector || "Unknown",
        destination: table.destination || "Unknown",
        lastRun: table.lastRun,
        throughput: table.lastRows ? `${formatNumber(table.lastRows)} rows` : "—",
        alerts: 0,
        status: table.status,
      }))
    );

    return [...streaming, ...batch];
  }, [streamPipelines, batchJobs]);

  // ── Filter pipelines ──────────────────────────────────────
  const filteredPipelines = useMemo(() => {
    let pipelines = allPipelines;

    if (activeTab === "streaming") {
      pipelines = pipelines.filter((p) => p.type === "streaming");
    } else if (activeTab === "batch") {
      pipelines = pipelines.filter((p) => p.type === "batch");
    }

    if (searchText) {
      const search = searchText.toLowerCase();
      pipelines = pipelines.filter(
        (p) =>
          p.name.toLowerCase().includes(search) ||
          p.source.toLowerCase().includes(search) ||
          p.destination.toLowerCase().includes(search)
      );
    }

    return pipelines;
  }, [allPipelines, activeTab, searchText]);

  // ── Stats ─────────────────────────────────────────────────
  const stats = useMemo(() => {
    const pipelines = summary?.pipelines || {};
    const runs = summary?.runs_last_24h || {};
    return {
      total: formatNumber(pipelines.total || allPipelines.length),
      active: formatNumber(pipelines.active || allPipelines.filter((p) => getStatusInfo(p).label === "Running").length),
      failed: formatNumber(pipelines.failed_last_24h || allPipelines.filter((p) => getStatusInfo(p).label === "Failed").length),
      successRate: `${Number(runs.success_rate || 0).toFixed(1)}%`,
      cost: formatCurrency(summary?.cost_this_week_usd || 0),
      dataProcessed: formatBytes(summary?.data_processed_24h || 0),
    };
  }, [summary, allPipelines]);

  // ── Critical failures ─────────────────────────────────────
  const criticalFailures = useMemo(() => {
    return allPipelines.filter((p) => getStatusInfo(p).label === "Failed");
  }, [allPipelines]);

  // ── Top sources & sinks ───────────────────────────────────
  const topSources = useMemo(() => {
    const counts = {};
    allPipelines.forEach((p) => {
      counts[p.source] = (counts[p.source] || 0) + 1;
    });
    return Object.entries(counts)
      .sort(([, a], [, b]) => b - a)
      .slice(0, 5)
      .map(([name, count]) => ({ name, count }));
  }, [allPipelines]);

  const topDestinations = useMemo(() => {
    const counts = {};
    allPipelines.forEach((p) => {
      counts[p.destination] = (counts[p.destination] || 0) + 1;
    });
    return Object.entries(counts)
      .sort(([, a], [, b]) => b - a)
      .slice(0, 5)
      .map(([name, count]) => ({ name, count }));
  }, [allPipelines]);

  // ── Handlers ──────────────────────────────────────────────
  const handleNewPipeline = (type) => {
    if (type === "batch") {
      localStorage.removeItem(STORAGE_KEYS.BATCH_CONNECTION_ID);
      localStorage.removeItem(STORAGE_KEYS.BATCH_RDS_CONNECTION_DRAFT);
      navigate(ROUTES.BATCH_CONNECTION_SELECT);
    } else {
      localStorage.removeItem(STORAGE_KEYS.PIPELINE_DRAFT);
      dispatch(resetPipeline());
      navigate(ROUTES.SOURCE_SELECT);
    }
  };

  const handleViewPipeline = (pipeline) => {
    if (pipeline.type === "streaming") {
      setSelectedStreamPipeline(pipeline);
      const pipelineId = pipeline.pipeline_id || pipeline.id;
      if (pipelineId) {
        dispatch(fetchSelectedPipelineHealth(pipelineId));
      }
      return;
    }
    const overviewTab = pipeline.type === "streaming" ? "stream" : pipeline.type;
    navigate(`${ROUTES.OVERVIEW}?tab=${overviewTab}`);
  };

  const handleRetryPipeline = (pipeline) => {
    console.log("Retry pipeline:", pipeline);
  };

  const resolveDeploymentId = async (pipeline) => {
    const directDeploymentId =
      pipeline?.deployment_id ||
      pipeline?.latest_deployment_id ||
      pipeline?.last_deployment_id;
    if (directDeploymentId) return directDeploymentId;

    const pipelineId = resolvePipelineId(pipeline);
    return await resolveStreamingDeploymentId(pipelineId, selectedEnvironmentId);
  };

  const refreshStreamingRuntimeViews = async (pipelineId) => {
    const [refreshed] = await Promise.all([
      dispatch(fetchStreamPipelines(selectedEnvironmentId)).unwrap(),
      dispatch(fetchDashboardSummary(selectedEnvironmentId)),
      dispatch(fetchDashboardActivity({ envId: selectedEnvironmentId, limit: 25 })),
      dispatch(fetchSelectedPipelineHealth(pipelineId)),
    ]);

    const updatedPipeline = (refreshed?.pipelines || []).find((item) => (
      (item.pipeline_id || item.deployment_id || item.id) === pipelineId
    ));
    if (updatedPipeline) {
      setSelectedStreamPipeline({ ...updatedPipeline, type: "streaming" });
    }
  };

  const handleRedeployStreamingPipeline = async (pipeline) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    setActionLoading(`redeploy:${pipelineId}`);
    try {
      const deploymentId = await resolveDeploymentId(pipeline);
      if (!deploymentId) {
        throw new Error("No deployment record was found for this stream pipeline.");
      }

      await redeployPipeline(deploymentId);
      message.success("Redeploy started.");
      navigate(`${ROUTES.DEPLOY}?mode=wizard&deployment_id=${encodeURIComponent(deploymentId)}`);
    } catch (error) {
      message.error(extractApiError(error, "Failed to redeploy stream pipeline."));
    } finally {
      setActionLoading(null);
    }
  };

  const handleEditStreamingPipeline = async (pipeline) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    setActionLoading(`edit:${pipelineId}`);
    try {
      const { detail, contractResult } = await fetchStreamingPipelineForEdit(pipelineId);

      const deploymentId =
        detail?.deployment_id ||
        pipeline?.deployment_id ||
        pipeline?.latest_deployment_id ||
        pipeline?.last_deployment_id ||
        (await resolveDeploymentId(pipeline));

      const sourceConfig = detail?.config?.source || {};
      const policy = detail?.config?.policy || {};
      const sinkRows = Array.isArray(detail?.config?.sinks) ? detail.config.sinks : [];
      const sinks = {};
      const selectedSinks = [];

      sinkRows.forEach((row) => {
        const sinkType = String(row?.sink_type || "").toLowerCase();
        const cfg = row?.sink_config || {};
        if (sinkType === "pubsub") {
          sinks.pubsub = {
            connector_id: row?.connector_id || cfg.connector_id || "",
            name: cfg.name || "Pub/Sub Sink",
            gcp_project_id: cfg.project_id || "",
            topic_id: cfg.topic || cfg.topic_id || "",
            is_validated: Boolean(row?.is_validated || cfg.is_validated),
          };
          selectedSinks.push("pubsub");
        } else if (sinkType === "bigquery" || sinkType === "bigquery_storage_write") {
          sinks.bq = {
            connector_id: row?.connector_id || cfg.connector_id || "",
            name: cfg.name || "BigQuery Sink",
            bq_project_id: cfg.project_id || "",
            dataset_id: cfg.dataset_id || "",
            table_id: cfg.table_id || "",
            location: detail?.location || detail?.region || "",
            transformations: row?.transformations || cfg.transformations || { apply_flattening: false },
            is_validated: Boolean(row?.is_validated || cfg.is_validated),
          };
          selectedSinks.push("bq");
        }
      });

      dispatch(resetPipeline());
      dispatch(enterStreamingPipelineEdit({
        deploymentId,
        pipelineMetadata: {
          pipeline_id: detail?.pipeline_id || pipelineId,
          pipeline_name: detail?.name || pipeline?.name || "",
          env_id: detail?.env_id || selectedEnvironmentId || "",
          project_id: detail?.project_id || "",
          region: detail?.region || detail?.location || "",
          location: detail?.location || detail?.region || "",
        },
        source: {
          connector_id: sourceConfig.connector_id || pipeline?.source_connector_id || "",
          name: sourceConfig.name || pipeline?.source_name || "SQS Source",
          auth_method: sourceConfig.auth_method || "oidc",
          aws_oidc_role_arn: sourceConfig.aws_oidc_role_arn || "",
          region: detail?.aws_region || sourceConfig.aws_region || "",
          queue_url: detail?.aws_sqs_queue_url || sourceConfig.queue_url || "",
          use_queue_url: true,
          is_validated: Boolean(sourceConfig.is_validated),
        },
        sinks,
        selectedSinks,
        contract: contractResult?.status === 200 && contractResult?.data?.contract_id
          ? {
            contract_id: contractResult.data.contract_id,
            service_name: contractResult.data.service_name,
            schema_version: contractResult.data.schema_version || contractResult.data.version || "1.0.0",
            schema: contractResult.data.contract_schema || contractResult.data.schema,
          }
          : null,
        dedupe: {
          event_id_path: Array.isArray(policy.event_id_path)
            ? policy.event_id_path
            : policy.event_id_path
              ? [policy.event_id_path]
              : [],
          dedupe_id_path: Array.isArray(policy.event_id_path)
            ? policy.event_id_path
            : policy.event_id_path
              ? [policy.event_id_path]
              : [],
          event_time_path: policy.event_time_path || "",
          dedupe_window_seconds: policy.dedupe_window_seconds ?? null,
          runtime_mode: detail?.runtime_mode || "cloud_function",
        },
      }));

      setSelectedStreamPipeline(null);
      navigate(`${ROUTES.REVIEW}?mode=edit&pipeline_id=${encodeURIComponent(pipelineId)}`);
    } catch (error) {
      message.error(extractApiError(error, "Failed to load stream pipeline for edit."));
    } finally {
      setActionLoading(null);
    }
  };

  const handleStreamingRuntimeAction = async (pipeline, action) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    setActionLoading(`${action}:${pipelineId}`);
    try {
      const result = await controlPipelineRuntime(pipelineId, action);
      if (action === "resume" && result?.deployment_id) {
        message.loading({
          key: `runtime:${pipelineId}`,
          content: result?.message || "Resume deployment started.",
          duration: 0,
        });
        const finalStatus = await waitForDeploymentStatus(result.deployment_id, {
          onStatus: (status) => {
            const stage = status?.stage || status?.details?.stage;
            if (stage) {
              message.loading({
                key: `runtime:${pipelineId}`,
                content: `Resume deployment ${stage.toLowerCase().replaceAll("_", " ")}...`,
                duration: 0,
              });
            }
          },
        });
        const normalizedStatus = String(finalStatus?.status || "").toUpperCase();
        if (normalizedStatus === "SUCCEEDED") {
          message.success({
            key: `runtime:${pipelineId}`,
            content: "Pipeline resume completed.",
          });
        } else {
          const details = finalStatus?.details || {};
          throw new Error(details.error || finalStatus?.error_message || "Resume deployment failed.");
        }
      } else {
        message.success(action === "resume" ? (result?.message || "Pipeline resume completed.") : "Pipeline pause completed.");
      }
      await refreshStreamingRuntimeViews(pipelineId);
    } catch (error) {
      if (action === "resume") message.destroy(`runtime:${pipelineId}`);
      const errorMsg = error?.response?.data?.detail?.message || extractApiError(error, `Failed to ${action} stream pipeline.`);
      message.error(errorMsg);
    } finally {
      setActionLoading(null);
    }
  };

  const handleDestroyStreamingPipeline = async (pipeline) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    const pipelineName = pipeline?.name || pipelineId;
    Modal.confirm({
      title: `Destroy pipeline "${pipelineName}"?`,
      content: "This will delete its cloud runtime resources. Metadata is kept for separate cleanup.",
      okText: "Destroy",
      okType: "danger",
      cancelText: "Cancel",
      onOk: async () => {
        setActionLoading(`destroy:${pipelineId}`);
        try {
          await destroyPipeline(pipelineId);
          message.success("Pipeline destroy completed.");
          setSelectedStreamPipeline(null);
          dispatch(clearSelectedPipelineHealth());
          await dispatch(fetchStreamPipelines(selectedEnvironmentId)).unwrap();
          dispatch(fetchDashboardSummary(selectedEnvironmentId));
          dispatch(fetchDashboardActivity({ envId: selectedEnvironmentId, limit: 25 }));
        } catch (error) {
          message.error(extractApiError(error, "Failed to destroy stream pipeline."));
        } finally {
          setActionLoading(null);
        }
      },
    });
  };

  // ── Table columns ─────────────────────────────────────────
  const columns = [
    {
      title: "PIPELINE NAME",
      dataIndex: "name",
      key: "name",
      width: 280,
      fixed: "left",
      render: (text, record) => (
        <div className="pipeline-name-cell">
          <div
            className="pipeline-name-cell__border"
            style={{ backgroundColor: getStatusInfo(record).color }}
          />
          <div className="pipeline-name-cell__content">
            <div className="pipeline-name-cell__name">{text}</div>
            <div className="pipeline-name-cell__id">{record.source} → {record.destination}</div>
          </div>
        </div>
      ),
    },
    {
      title: "STATUS",
      dataIndex: "status",
      key: "status",
      width: 140,
      render: (_, record) => {
        const status = getStatusInfo(record);
        return (
          <Tag icon={status.icon} style={{ borderRadius: 4 }}>
            {status.label}
          </Tag>
        );
      },
    },
    {
      title: "LAST RUN",
      dataIndex: "lastRun",
      key: "lastRun",
      width: 160,
      render: (date) => <span className="pipeline-date">{formatDateTime(date)}</span>,
    },
    {
      title: "ACTIONS",
      key: "actions",
      width: 200,
      align: "center",
      render: (_, record) => (
        <Space size="small">
          <Button
            type="text"
            size="small"
            icon={<EyeOutlined />}
            onClick={(event) => {
              event.stopPropagation();
              handleViewPipeline(record);
            }}
          >
            View
          </Button>
          <Button
            type="text"
            size="small"
            icon={<ReloadOutlined />}
            onClick={(event) => {
              event.stopPropagation();
              if (record.type === "streaming") {
                handleRedeployStreamingPipeline(record);
              } else {
                handleRetryPipeline(record);
              }
            }}
            loading={record.type === "streaming" && actionLoading === `redeploy:${record.pipeline_id || record.id}`}
          >
            {record.type === "streaming" ? "Redeploy" : "Retry"}
          </Button>
        </Space>
      ),
    },
  ];

  // ── Dropdown menu ─────────────────────────────────────────
  const newPipelineMenu = {
    items: [
      {
        key: "streaming",
        label: "⚡ Streaming Pipeline",
        onClick: () => handleNewPipeline("streaming"),
      },
      {
        key: "batch",
        label: "📦 Batch Pipeline",
        onClick: () => handleNewPipeline("batch"),
      },
    ],
  };

  // ── Render ────────────────────────────────────────────────
  return (
    <div className="unified-dashboard-v3">
      {/* Header with CTA */}
      <div className="dashboard-header">
        <div className="dashboard-header__left">
          <h1 className="dashboard-header__title">Summary Dashboard</h1>
          <p className="dashboard-header__subtitle">
            Monitor all streaming and batch pipelines in one place
          </p>
        </div>
        <div className="dashboard-header__right">
          <Dropdown menu={newPipelineMenu} trigger={["click"]}>
            <Button type="primary" size="medium" icon={<PlusOutlined />}>
              New Pipeline <DownOutlined />
            </Button>
          </Dropdown>
        </div>
      </div>

      {/* Metrics Cards */}
      <Row gutter={[16, 16]} className="metrics-row">
        <Col xs={24} sm={12} lg={4}>
          <Card className="metric-card">
            <Statistic
              title="Total Pipelines"
              value={stats.total}
              loading={loadingSummary}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={4}>
          <Card className="metric-card metric-card--running">
            <Statistic
              title="Active Pipelines"
              value={stats.active}
              loading={loadingSummary}
              valueStyle={{ color: "#4A90E2" }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={4}>
          <Card className="metric-card metric-card--failed">
            <Statistic
              title="Failed (24h)"
              value={stats.failed}
              loading={loadingSummary}
              valueStyle={{ color: "#EF5350" }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={4}>
          <Card className="metric-card">
            <Statistic
              title="Success Rate"
              value={stats.successRate}
              loading={loadingSummary}
              valueStyle={{ color: "#34A853" }}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={4}>
          <Card className="metric-card">
            <Statistic
              title="Cost"
              value={stats.cost}
              loading={loadingSummary}
            />
          </Card>
        </Col>
        <Col xs={24} sm={12} lg={4}>
          <Card className="metric-card">
            <Statistic
              title="Data Processed"
              value={stats.dataProcessed}
              loading={loadingSummary}
            />
          </Card>
        </Col>
      </Row>

      {/* Alert Banner */}
      {criticalFailures.length > 0 && (
        <Alert 
          message={`🔴 ${criticalFailures.length} critical pipeline failure${criticalFailures.length === 1 ? "" : "s"}`}
          description={`${criticalFailures[0].name} and ${criticalFailures.length - 1} other${criticalFailures.length === 2 ? "" : "s"} require attention`}
          type="error"
          showIcon
          action={
            <Space>
              <Button size="small" onClick={() => handleViewPipeline(criticalFailures[0])}>
                View Issue
              </Button>
              <Button size="small" type="primary" onClick={() => handleViewPipeline(criticalFailures[0])}>
                Go to Pipeline
              </Button>
            </Space>
          }
          className="alert-banner"
        />
      )}

      {/* Main Content Grid */}
      <Row gutter={[16, 16]}>
        {/* Pipeline Table */}
        <Col xs={24} xl={18}>
          <Card
            title="Pipelines Overview"
            className="pipelines-card"
            extra={
              <input
                className="pipeline-search"
                placeholder="Search pipelines..."
                value={searchText}
                onChange={(e) => setSearchText(e.target.value)}
              />
            }
          >
            <Tabs
              activeKey={activeTab}
              onChange={setActiveTab}
              items={[
                { key: "all", label: `All (${allPipelines.length})` },
                { key: "streaming", label: `Streaming (${streamPipelines.length})` },
                { key: "batch", label: `Batch (${batchJobs.reduce((sum, job) => sum + (job.tables?.length || 0), 0)})` },
              ]}
            />
            <Table
              columns={columns}
              dataSource={filteredPipelines}
              loading={loading}
              rowKey="key"
              onRow={(record) => ({
                onClick: () => handleViewPipeline(record),
                style: { cursor: "pointer" },
              })}
              pagination={{
                pageSize: 10,
                showSizeChanger: true,
                showTotal: (total) => `Total ${total} pipelines`,
              }}
              scroll={{ x: 800 }}
              className="pipelines-table"
            />
          </Card>

          {/* Advanced Charts Section */}
          <div style={{ marginTop: 16 }}>
            <DashboardCharts
              summary={summary}
              activity={activity}
              loading={loading}
              activeTab={activeTab}
            />
          </div>

          {/* Sources & Sinks Summary */}
          <Row gutter={[16, 16]} style={{ marginTop: 16 }}>
            <Col xs={24} lg={12}>
              <Card
                title="Top Sources"
                className="summary-card"
                extra={<Button type="link">View all</Button>}
              >
                {topSources.map((source) => (
                  <div key={source.name} className="summary-item">
                    <span className="summary-item__name">{source.name}</span>
                    <Tag>{source.count} pipelines</Tag>
                  </div>
                ))}
              </Card>
            </Col>
            <Col xs={24} lg={12}>
              <Card
                title="Top Destinations"
                className="summary-card"
                extra={<Button type="link">View all</Button>}
              >
                {topDestinations.map((dest) => (
                  <div key={dest.name} className="summary-item">
                    <span className="summary-item__name">{dest.name}</span>
                    <Tag>{dest.count} pipelines</Tag>
                  </div>
                ))}
              </Card>
            </Col>
          </Row>
        </Col>

        {/* Right Sidebar */}
        <Col xs={24} xl={6}>
          {/* Alerts Panel */}
          <Card title="Alerts & Issues" className="alerts-panel">
            {criticalFailures.length === 0 ? (
              <div className="empty-state">
                <CheckCircleOutlined style={{ fontSize: 32, color: "#34A853" }} />
                <p>No critical issues</p>
              </div>
            ) : (
              <div className="alerts-list">
                {criticalFailures.slice(0, 5).map((pipeline) => (
                  <div
                    key={pipeline.key}
                    className="alert-item alert-item--critical"
                    onClick={() => handleViewPipeline(pipeline)}
                  >
                    <WarningOutlined className="alert-item__icon" />
                    <div className="alert-item__content">
                      <span className="alert-item__title">{pipeline.name}</span>
                      <span className="alert-item__detail">Pipeline failure</span>
                    </div>
                  </div>
                ))}
              </div>
            )}
          </Card>

          {/* Recent Activity */}
          <Card title="Recent Activity" className="activity-panel" style={{ marginTop: 16 }}>
            {loadingActivity ? (
              <div className="empty-state">Loading...</div>
            ) : activity.length === 0 ? (
              <div className="empty-state">No recent activity</div>
            ) : (
              <Timeline
                items={activity.slice(0, 8).map((item) => ({
                  color: getStatusInfo(item).color,
                  dot: getStatusInfo(item).icon,
                  children: (
                    <div className="activity-timeline-item">
                      <span className="activity-timeline-item__title">
                        {item.pipelineName || "Unknown"}
                      </span>
                      <span className="activity-timeline-item__detail">
                        {item.type} · {formatDateTime(item.occurredAt)}
                      </span>
                    </div>
                  ),
                }))}
              />
            )}
          </Card>
        </Col>
      </Row>

      <StreamPipelineDetailDrawer
        pipeline={selectedStreamPipeline}
        health={selectedHealth}
        healthLoading={loadingHealth}
        healthError={healthError}
        open={!!selectedStreamPipeline}
        onClose={() => {
          setSelectedStreamPipeline(null);
          dispatch(clearSelectedPipelineHealth());
        }}
        onRedeploy={handleRedeployStreamingPipeline}
        onPause={(pipeline) => handleStreamingRuntimeAction(pipeline, "pause")}
        onResume={(pipeline) => handleStreamingRuntimeAction(pipeline, "resume")}
        onDestroy={handleDestroyStreamingPipeline}
        onEdit={handleEditStreamingPipeline}
        actionLoading={actionLoading}
      />
    </div>
  );
};

export default DashboardPage;
