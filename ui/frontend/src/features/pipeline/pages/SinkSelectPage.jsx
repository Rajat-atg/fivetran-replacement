import { useState, useEffect } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch } from "react-redux";
import { Input, Table, Tag, Spin, Tabs } from "antd";
import { PlusOutlined, SearchOutlined, CheckCircleOutlined, CloseCircleOutlined } from "@ant-design/icons";
import { ROUTES } from "@/utils/constants";
import { getStreamingDestinations } from "@/services/streamingApi";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { updateSinkConfig, setSinkTestStatus, setSelectedSinks } from "../pipelineSlice";
import { AppButton } from "@/components/ui";
import "./SinkSelectPage.css";

const SinkSelectPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();

  const [sinks, setSinks] = useState([]);
  const [loading, setLoading] = useState(true);
  const [searchText, setSearchText] = useState("");
  const [selectedSinkId, setSelectedSinkId] = useState(null);
  const [activeTab, setActiveTab] = useState("pubsub");

  useEffect(() => {
    const envId = getCurrentEnvironmentId();
    if (!envId) {
      setLoading(false);
      return;
    }

    getStreamingDestinations(envId)
      .then((data) => {
        setSinks(data.destinations || []);
      })
      .catch(() => {
        setSinks([]);
      })
      .finally(() => {
        setLoading(false);
      });
  }, []);

  const pubsubSinks = sinks.filter((sink) => sink.destination_type === "pubsub");
  const bigquerySinks = sinks.filter((sink) => sink.destination_type === "bigquery");

  const filteredPubsubSinks = pubsubSinks.filter((sink) => {
    if (!searchText) return true;
    const search = searchText.toLowerCase();
    const config = sink.config || {};
    return (
      (sink.name || "").toLowerCase().includes(search) ||
      (config.topic || config.topic_id || "").toLowerCase().includes(search) ||
      (config.project_id || "").toLowerCase().includes(search)
    );
  });

  const filteredBigquerySinks = bigquerySinks.filter((sink) => {
    if (!searchText) return true;
    const search = searchText.toLowerCase();
    const config = sink.config || {};
    return (
      (sink.name || "").toLowerCase().includes(search) ||
      (config.target_project || config.project_id || "").toLowerCase().includes(search) ||
      (config.target_dataset || config.dataset_id || "").toLowerCase().includes(search) ||
      (config.target_table || config.table_id || "").toLowerCase().includes(search)
    );
  });

  const handleSelectSink = (sink) => {
    setSelectedSinkId(sink.connector_id);
  };

  const handleContinue = () => {
    if (!selectedSinkId) return;

    const selectedSink = sinks.find((s) => s.connector_id === selectedSinkId);
    if (!selectedSink) return;

    const sinkType = selectedSink.destination_type === "pubsub" ? "pubsub" : "bq";
    const config = selectedSink.config || {};

    // Prefill the sink configuration
    if (sinkType === "pubsub") {
      dispatch(updateSinkConfig({
        sinkType: "pubsub",
        config: {
          connector_id: selectedSink.connector_id,
          name: selectedSink.name || "",
          gcp_project_id: config.project_id || "",
          topic_id: config.topic || config.topic_id || "",
        },
      }));
    } else {
      const transformations = config.transformations || {};
      dispatch(updateSinkConfig({
        sinkType: "bq",
        config: {
          connector_id: selectedSink.connector_id,
          name: selectedSink.name || "",
          bq_project_id: config.project_id || config.target_project || "",
          dataset_id: config.dataset_id || config.target_dataset || "",
          table_id: config.table_id || config.target_table || "",
          transformations: {
            apply_flattening: !!transformations.apply_flattening,
          },
        },
      }));
    }

    dispatch(setSinkTestStatus({
      sinkType,
      status: selectedSink.is_validated ? "success" : "created",
      message: selectedSink.is_validated
        ? "Selected saved sink."
        : "Selected saved sink. Connection will be validated during deployment.",
    }));

    dispatch(setSelectedSinks([sinkType]));
    
    // Navigate back to overview
    navigate(`${ROUTES.OVERVIEW}?tab=stream`);
  };

  const handleCreateNew = () => {
    // Clear any previous sink config
    dispatch(updateSinkConfig({
      sinkType: "pubsub",
      config: {
        connector_id: null,
        name: "",
        gcp_project_id: "",
        topic_id: "",
      },
    }));
    dispatch(updateSinkConfig({
      sinkType: "bq",
      config: {
        connector_id: null,
        name: "",
        bq_project_id: "",
        dataset_id: "",
        table_id: "",
        transformations: { apply_flattening: false },
      },
    }));
    dispatch(setSinkTestStatus({ sinkType: "pubsub", status: "idle", message: "" }));
    dispatch(setSinkTestStatus({ sinkType: "bq", status: "idle", message: "" }));
    navigate(ROUTES.SINK);
  };

  const pubsubColumns = [
    {
      title: "SINK NAME",
      dataIndex: "name",
      key: "name",
      width: 250,
      render: (text, record) => (
        <div className="sink-select-name-cell">
          <span className="sink-select-name">{text || "Unnamed Sink"}</span>
          <span className="sink-select-id">{record.connector_id}</span>
        </div>
      ),
    },
    {
      title: "SINK TYPE",
      dataIndex: "destination_type",
      key: "destination_type",
      width: 150,
      render: () => (
        <div className="sink-select-type-cell">
          <span className="sink-select-type-icon">📨</span>
          <span className="sink-select-type-name">PUB/SUB</span>
        </div>
      ),
    },
    {
      title: "TOPIC",
      dataIndex: "config",
      key: "topic",
      render: (config) => {
        const topic = config?.topic || config?.topic_id || "—";
        const project = config?.project_id || "";
        return (
          <span className="sink-select-topic">
            {project ? `projects/${project}/topics/${topic}` : topic}
          </span>
        );
      },
    },
    {
      title: "STATUS",
      dataIndex: "is_validated",
      key: "status",
      width: 120,
      align: "center",
      render: (validated) => (
        <Tag
          icon={validated ? <CheckCircleOutlined /> : <CloseCircleOutlined />}
          color={validated ? "success" : "default"}
        >
          {validated ? "Validated" : "Active"}
        </Tag>
      ),
    },
    {
      title: "CREATED",
      dataIndex: "created_at",
      key: "created_at",
      width: 140,
      render: (date) => (
        <span className="sink-select-date">
          {new Date(date).toLocaleDateString()}
        </span>
      ),
    },
  ];

  const bigqueryColumns = [
    {
      title: "SINK NAME",
      dataIndex: "name",
      key: "name",
      width: 250,
      render: (text, record) => (
        <div className="sink-select-name-cell">
          <span className="sink-select-name">{text || "Unnamed Sink"}</span>
          <span className="sink-select-id">{record.connector_id}</span>
        </div>
      ),
    },
    {
      title: "SINK TYPE",
      dataIndex: "destination_type",
      key: "destination_type",
      width: 150,
      render: () => (
        <div className="sink-select-type-cell">
          <span className="sink-select-type-icon">📊</span>
          <span className="sink-select-type-name">BIGQUERY</span>
        </div>
      ),
    },
    {
      title: "DESTINATION",
      dataIndex: "config",
      key: "destination",
      render: (config) => {
        const project = config?.target_project || config?.project_id || "—";
        const dataset = config?.target_dataset || config?.dataset_id || "—";
        const table = config?.target_table || config?.table_id || "—";
        return (
          <span className="sink-select-destination">
            {`${project}.${dataset}.${table}`}
          </span>
        );
      },
    },
    {
      title: "STATUS",
      dataIndex: "is_validated",
      key: "status",
      width: 120,
      align: "center",
      render: (validated) => (
        <Tag
          icon={validated ? <CheckCircleOutlined /> : <CloseCircleOutlined />}
          color={validated ? "success" : "default"}
        >
          {validated ? "Validated" : "Active"}
        </Tag>
      ),
    },
    {
      title: "CREATED",
      dataIndex: "created_at",
      key: "created_at",
      width: 140,
      render: (date) => (
        <span className="sink-select-date">
          {new Date(date).toLocaleDateString()}
        </span>
      ),
    },
  ];

  const tabItems = [
    {
      key: "pubsub",
      label: (
        <span className="sink-select-tab-label">
          📨 Pub/Sub ({pubsubSinks.length})
        </span>
      ),
      children: (
        <div className="batch-connections-table-container">
          {loading ? (
            <div className="source-select-loading">
              <Spin size="large" />
              <p>Loading sinks...</p>
            </div>
          ) : (
            <Table
              columns={pubsubColumns}
              dataSource={filteredPubsubSinks}
              rowKey="connector_id"
              pagination={false}
              className="source-select-table"
              rowSelection={{
                type: "radio",
                selectedRowKeys: selectedSinkId ? [selectedSinkId] : [],
                onChange: (selectedRowKeys) => {
                  setSelectedSinkId(selectedRowKeys[0]);
                },
              }}
              rowClassName={(record) =>
                record.connector_id === selectedSinkId ? "source-select-row--selected" : ""
              }
              onRow={(record) => ({
                onClick: () => handleSelectSink(record),
                style: { cursor: "pointer" },
              })}
              locale={{
                emptyText: (
                  <div className="source-select-empty">
                    <span className="sink-select-empty-icon">📨</span>
                    <p>No Pub/Sub sinks found</p>
                    <AppButton variant="primary" icon={<PlusOutlined />} onClick={handleCreateNew}>
                      Create Your First Pub/Sub Sink
                    </AppButton>
                  </div>
                ),
              }}
            />
          )}
        </div>
      ),
    },
    {
      key: "bigquery",
      label: (
        <span className="sink-select-tab-label">
          📊 BigQuery ({bigquerySinks.length})
        </span>
      ),
      children: (
        <div className="batch-connections-table-container">
          {loading ? (
            <div className="source-select-loading">
              <Spin size="large" />
              <p>Loading sinks...</p>
            </div>
          ) : (
            <Table
              columns={bigqueryColumns}
              dataSource={filteredBigquerySinks}
              rowKey="connector_id"
              pagination={false}
              className="source-select-table"
              rowSelection={{
                type: "radio",
                selectedRowKeys: selectedSinkId ? [selectedSinkId] : [],
                onChange: (selectedRowKeys) => {
                  setSelectedSinkId(selectedRowKeys[0]);
                },
              }}
              rowClassName={(record) =>
                record.connector_id === selectedSinkId ? "source-select-row--selected" : ""
              }
              onRow={(record) => ({
                onClick: () => handleSelectSink(record),
                style: { cursor: "pointer" },
              })}
              locale={{
                emptyText: (
                  <div className="source-select-empty">
                    <span className="sink-select-empty-icon">📊</span>
                    <p>No BigQuery sinks found</p>
                    <AppButton variant="primary" icon={<PlusOutlined />} onClick={handleCreateNew}>
                      Create Your First BigQuery Sink
                    </AppButton>
                  </div>
                ),
              }}
            />
          )}
        </div>
      ),
    },
  ];

  return (
    <div className="pipeline-page">
      <div className="batch-page-header">
        <h2 className="batch-page-title">🎯 Select or Create Sink</h2>
        <p className="batch-page-subtitle">
          Choose an existing sink or create a new one for your streaming pipeline.
        </p>
      </div>

      <div className="batch-connections-page fade-in">
        <div className="batch-connections-content">
          <div className="batch-connections-toolbar">
            <Input
              placeholder="Search by name, topic, dataset, or table..."
              prefix={<SearchOutlined />}
              value={searchText}
              onChange={(e) => setSearchText(e.target.value)}
              className="source-select-search"
              allowClear
            />
            <AppButton
              variant="primary"
              icon={<PlusOutlined />}
              onClick={handleCreateNew}
            >
              Create New Sink
            </AppButton>
          </div>

          <Tabs
            activeKey={activeTab}
            onChange={setActiveTab}
            items={tabItems}
            className="pipeline-sink-tabs"
          />
        </div>
      </div>

      <div className="sink-select-actions">
        <AppButton
          variant="ghost"
          onClick={() => navigate(`${ROUTES.OVERVIEW}?tab=stream`)}
        >
          ← Back to Overview
        </AppButton>
        <AppButton
          variant="primary"
          onClick={handleContinue}
          disabled={!selectedSinkId}
        >
          Select Sink →
        </AppButton>
      </div>
    </div>
  );
};

export default SinkSelectPage;
