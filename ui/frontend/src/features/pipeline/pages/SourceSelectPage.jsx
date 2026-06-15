import { useState, useEffect } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch } from "react-redux";
import { Input, Table, Tag, Spin } from "antd";
import { PlusOutlined, SearchOutlined, CheckCircleOutlined, CloseCircleOutlined } from "@ant-design/icons";
import { ROUTES } from "@/utils/constants";
import { getStreamingSources } from "@/services/streamingApi";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { updateSourceConfig, setSourceTestStatus, setCurrentStep } from "../pipelineSlice";
import { AppButton } from "@/components/ui";
import PipelineStepBar from "../components/PipelineStepBar";
import "./SourceSelectPage.css";

const SourceSelectPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();

  const [sources, setSources] = useState([]);
  const [loading, setLoading] = useState(true);
  const [searchText, setSearchText] = useState("");
  const [selectedSourceId, setSelectedSourceId] = useState(null);

  useEffect(() => {
    const envId = getCurrentEnvironmentId();
    if (!envId) {
      setLoading(false);
      return;
    }

    getStreamingSources(envId)
      .then((data) => {
        setSources(data.sources || []);
      })
      .catch(() => {
        setSources([]);
      })
      .finally(() => {
        setLoading(false);
      });
  }, []);

  const filteredSources = sources.filter((source) => {
    if (!searchText) return true;
    const search = searchText.toLowerCase();
    return (
      (source.name || "").toLowerCase().includes(search) ||
      (source.queue_url || "").toLowerCase().includes(search) ||
      (source.aws_region || "").toLowerCase().includes(search)
    );
  });

  const handleSelectSource = (source) => {
    setSelectedSourceId(source.connector_id);
  };

  const handleContinue = () => {
    if (!selectedSourceId) return;

    const selectedSource = sources.find((s) => s.connector_id === selectedSourceId);
    if (!selectedSource) return;

    // Prefill the source configuration
    dispatch(updateSourceConfig({
      connector_id: selectedSource.connector_id,
      name: selectedSource.name || "",
      auth_method: selectedSource.auth_method || "oidc",
      aws_oidc_role_arn: selectedSource.aws_oidc_role_arn || "",
      region: selectedSource.aws_region || "",
      queue_url: selectedSource.queue_url || "",
      use_queue_url: true,
    }));

    dispatch(setSourceTestStatus({
      status: selectedSource.is_validated ? "success" : "created",
      message: selectedSource.is_validated
        ? "Selected saved source."
        : "Selected saved source. Connection will be validated during deployment.",
    }));

    dispatch(setCurrentStep("sink"));
    navigate(ROUTES.SINK);
  };

  const handleCreateNew = () => {
    // Clear any previous source config
    dispatch(updateSourceConfig({
      connector_id: null,
      name: "",
      auth_method: "oidc",
      aws_oidc_role_arn: "",
      region: "",
      queue_url: "",
      queue_name: "",
      account_id: "",
      use_queue_url: false,
      aws_access_key_id: "",
      aws_secret_access_key: "",
    }));
    dispatch(setSourceTestStatus({ status: "idle", message: "" }));
    navigate(ROUTES.CONNECTOR_SELECT);
  };

  const columns = [
    {
      title: "CONNECTION NAME",
      dataIndex: "name",
      key: "name",
      width: 250,
      render: (text, record) => (
        <div className="source-select-name-cell">
          <span className="source-select-name">{text || "Unnamed Source"}</span>
          <span className="source-select-id">{record.connector_id}</span>
        </div>
      ),
    },
    {
      title: "SOURCE TYPE",
      dataIndex: "type",
      key: "type",
      width: 150,
      render: (type) => (
        <div className="source-select-type-cell">
          <span className="source-select-type-icon">📦</span>
          <span className="source-select-type-name">
            {type === "aws_sqs" ? "AWS SQS" : type}
          </span>
        </div>
      ),
    },
    {
      title: "QUEUE URL",
      dataIndex: "queue_url",
      key: "queue_url",
      render: (url) => (
        <span className="source-select-queue-url">
          {url || "—"}
        </span>
      ),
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
      title: "VALIDATED",
      dataIndex: "validated_at",
      key: "validated_at",
      width: 140,
      render: (date) => {
        if (!date) return <span className="source-select-date-empty">—</span>;
        return (
          <span className="source-select-date">
            {new Date(date).toLocaleDateString()}
          </span>
        );
      },
    },
    {
      title: "CREATED",
      dataIndex: "created_at",
      key: "created_at",
      width: 140,
      render: (date) => (
        <span className="source-select-date">
          {new Date(date).toLocaleDateString()}
        </span>
      ),
    },
  ];

  return (
    <div className="source-select-page">
      <PipelineStepBar currentStep="source" />

      <div className="source-select-header">
        <h2 className="source-select-title">🔌 Select or Create Source</h2>
        <p className="source-select-subtitle">
          Choose an existing source or create a new one for your streaming pipeline.
        </p>
      </div>

      <div className="source-select-content">
        <div className="source-select-toolbar">
          <Input
            placeholder="Search by name or source..."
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
            Create New Connection
          </AppButton>
        </div>

        <div className="source-select-table-container">
          {loading ? (
            <div className="source-select-loading">
              <Spin size="large" />
              <p>Loading sources...</p>
            </div>
          ) : (
            <Table
              columns={columns}
              dataSource={filteredSources}
              rowKey="connector_id"
              pagination={false}
              className="source-select-table"
              rowSelection={{
                type: "radio",
                selectedRowKeys: selectedSourceId ? [selectedSourceId] : [],
                onChange: (selectedRowKeys) => {
                  setSelectedSourceId(selectedRowKeys[0]);
                },
              }}
              rowClassName={(record) =>
                record.connector_id === selectedSourceId ? "source-select-row-selected" : ""
              }
              onRow={(record) => ({
                onClick: () => handleSelectSource(record),
                style: { cursor: "pointer" },
              })}
              locale={{
                emptyText: (
                  <div className="source-select-empty">
                    <span className="source-select-empty-icon">📦</span>
                    <p className="source-select-empty-text">No sources found</p>
                    <AppButton 
                      variant="primary" 
                      icon={<PlusOutlined />} 
                      onClick={handleCreateNew}
                    >
                      Create Your First Source
                    </AppButton>
                  </div>
                ),
              }}
            />
          )}
        </div>
      </div>

      <div className="source-select-actions">
        <AppButton
          variant="ghost"
          onClick={() => navigate(ROUTES.DASHBOARD)}
        >
          ← Back
        </AppButton>
        <AppButton
          variant="primary"
          onClick={handleContinue}
          disabled={!selectedSourceId}
        >
          Continue →
        </AppButton>
      </div>
    </div>
  );
};

export default SourceSelectPage;
