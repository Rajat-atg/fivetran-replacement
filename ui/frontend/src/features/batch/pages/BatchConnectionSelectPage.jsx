import { useState, useEffect, useMemo, useCallback } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch } from "react-redux";
import { 
  Table, 
  Input, 
  Space, 
  Typography, 
  message, 
  Tag,
  Button,
  Card,
  Row,
  Col,
  Alert
} from "antd";
import {
  SearchOutlined,
  DatabaseOutlined,
  PlusOutlined,
  ArrowLeftOutlined,
  ArrowRightOutlined,
  ReloadOutlined,
} from "@ant-design/icons";
import { getBatchConnections } from "@/services/batchApi";
import { useEnvironmentSync } from "@/hooks/useEnvironmentSync";
import {
  hydrateSavedConnection,
  setConnectionSource,
  setSelectedDestination,
  setStep,
  resetConnection,
} from "../batchPipelineSlice";
import { AppButton } from "@/components/ui";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import BatchStepBar from "../components/BatchStepBar";
import ConnectionStatusBadge from "../components/ConnectionStatusBadge";
import { formatDate } from "../utils/connectionUtils";
import "./BatchConnectionsPage.css";

const { Text } = Typography;

const BatchConnectionSelectPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();
  const selectedEnvironmentId = useEnvironmentSync();
  
  // State
  const [search, setSearch] = useState("");
  const [connections, setConnections] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [selectedConnectionId, setSelectedConnectionId] = useState(null);

  // Load connections when environment changes
  useEffect(() => {
    if (selectedEnvironmentId) {
      loadConnections();
    }
  }, [selectedEnvironmentId]);

  // Load connections from API
  const loadConnections = useCallback(async () => {
    if (!selectedEnvironmentId) return;

    try {
      setLoading(true);
      setError(null);
      const data = await getBatchConnections(selectedEnvironmentId);
      setConnections(data.connections || []);
    } catch (err) {
      console.error("Failed to load connections:", err);
      setError(err.message || "Failed to load connections");
    } finally {
      setLoading(false);
    }
  }, [selectedEnvironmentId]);

  // Handle create new connection
  const handleCreateNew = useCallback(() => {
    dispatch(resetConnection()); // Clear connection state
    dispatch(setConnectionSource("wizard"));
    navigate(ROUTES.BATCH_CONNECTOR_LIST);
  }, [navigate, dispatch]);

  // Handle select existing connection
  const handleSelectConnection = useCallback(() => {
    const conn = connections.find(c => c.connection_id === selectedConnectionId);
    if (!conn) {
      message.error("Please select a connection");
      return;
    }
    // Store the selected connection
    localStorage.setItem(STORAGE_KEYS.BATCH_CONNECTION_ID, conn.batch_connector_id);
    
    dispatch(hydrateSavedConnection(conn));

    if (conn.destination_id) {
      dispatch(setSelectedDestination({
        destination_id: conn.destination_id,
        name: conn.destination_name,
        target_project: conn.target_project,
        target_region: conn.target_region,
        use_source_schema_names: conn.use_source_schema_names,
        target_dataset: conn.target_dataset,
        target_staging_dataset: conn.target_staging_dataset,
      }));
      dispatch(setStep("tables"));
      navigate(ROUTES.BATCH_TABLES);
      return;
    }

    dispatch(setStep("destination"));
    navigate(ROUTES.BATCH_DESTINATION_SELECT);
  }, [connections, selectedConnectionId, dispatch, navigate]);

  // Handle back
  const handleBack = useCallback(() => {
    navigate(ROUTES.OVERVIEW + "?tab=batch");
  }, [navigate]);

  // Filter connections based on search
  const filteredConnections = useMemo(() => {
    return connections.filter((conn) => {
      const matchSearch =
        conn.name.toLowerCase().includes(search.toLowerCase()) ||
        conn.db_type?.toLowerCase().includes(search.toLowerCase());
      
      return matchSearch;
    });
  }, [connections, search]);

  // Table columns configuration
  const columns = useMemo(
    () => [
      {
        title: "CONNECTION NAME",
        dataIndex: "name",
        key: "name",
        render: (text) => <Text className="batch-connection-name">{text}</Text>,
      },
      {
        title: "SOURCE TYPE",
        dataIndex: "db_type",
        key: "db_type",
        render: (text) => (
          <Space className="batch-connection-source">
            <DatabaseOutlined className="batch-connection-source-icon" />
            <span>{text}</span>
          </Space>
        ),
      },
      {
        title: "JDBC URL",
        dataIndex: "jdbc_url",
        key: "jdbc_url",
        render: (text) => <Text className="batch-connection-jdbc">{text}</Text>,
      },
      {
        title: "STATUS",
        dataIndex: "status",
        key: "status",
        render: (status) => <ConnectionStatusBadge status={status} />,
      },
      {
        title: "VALIDATED",
        key: "validated",
        render: (_, record) => (
          record.is_validated ? (
            <Tag color="success">Validated</Tag>
          ) : (
            <Tag color="default">Not Validated</Tag>
          )
        ),
      },
      {
        title: "CREATED",
        dataIndex: "created_at",
        key: "created_at",
        render: (date) => (
          <span className="batch-connection-date">{formatDate(date)}</span>
        ),
      },
    ],
    []
  );

  return (
    <div className="batch-wizard">
      <BatchStepBar currentStep="source" />
      
      <div className="batch-page-header">
        <Typography.Title level={3} className="batch-page-title">
          🔌 Select or Create Connection
        </Typography.Title>
        <Typography.Paragraph className="batch-page-subtitle">
          Choose an existing connection or create a new one for your batch pipeline.
        </Typography.Paragraph>
      </div>

      <Card className="batch-connections-content" bordered={false}>
        {/* Toolbar */}
        <Row justify="space-between" align="middle" className="batch-connections-toolbar">
          <Col>
            <Input
              placeholder="Search by name or source..."
              prefix={<SearchOutlined className="batch-connections-search-icon" />}
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              className="batch-connections-search-input"
              allowClear
            />
          </Col>

          <Col>
             <AppButton
            variant="primary"
            icon={<PlusOutlined />}
            onClick={handleCreateNew}
          >
            Create New Connection
          </AppButton>
          </Col>
        </Row>

        {/* Table */}
        <div className="batch-connections-table-container">
          {error && !loading ? (
            <Alert
              message="Failed to load connections"
              description={error}
              type="error"
              showIcon
              action={
                <Button 
                  type="primary" 
                  icon={<ReloadOutlined />}
                  onClick={loadConnections}
                >
                  Retry
                </Button>
              }
              className="batch-connections-error"
            />
          ) : (
            <Table
              columns={columns}
              dataSource={filteredConnections}
              rowKey="connection_id"
              loading={loading}
              pagination={{
                pageSize: 10,
                showSizeChanger: true,
                showTotal: (total) => `Total ${total} connections`,
              }}
              className="batch-connections-table"
              rowSelection={{
                type: "radio",
                selectedRowKeys: selectedConnectionId ? [selectedConnectionId] : [],
                onChange: (selectedRowKeys) => {
                  setSelectedConnectionId(selectedRowKeys[0]);
                },
              }}
              onRow={(record) => ({
                onClick: () => setSelectedConnectionId(record.connection_id),
                className: "batch-connections-table-row",
              })}
            />
          )}
        </div>
      </Card>

      {/* Actions */}
      <Row justify="space-between" align="middle" className="batch-actions">
        <Col>
          <Button
            size="large"
            icon={<ArrowLeftOutlined />}
            onClick={handleBack}
          >
            Back
          </Button>
        </Col>
        <Col>
          {/* <Button
            type="primary"
            size="large"
            icon={<ArrowRightOutlined />}
            iconPosition="end"
            onClick={handleSelectConnection}
            disabled={!selectedConnectionId}
          >
            Continue
          </Button> */}
          <AppButton
          variant="primary"
          onClick={handleSelectConnection}
          disabled={!selectedConnectionId}
        >
          Continue →
        </AppButton>
        </Col>
      </Row>
    </div>
  );
};

export default BatchConnectionSelectPage;
