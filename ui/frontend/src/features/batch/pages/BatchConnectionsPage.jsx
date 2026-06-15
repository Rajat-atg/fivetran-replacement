import { useState, useEffect, useMemo, useCallback } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch } from "react-redux";
import { 
  Table, 
  Input, 
  Select, 
  Space, 
  Typography, 
  message, 
  Popconfirm, 
  Tooltip,
  Button,
  Card,
  Row,
  Col,
  Alert
} from "antd";
import {
  SearchOutlined,
  DatabaseOutlined,
  FilterOutlined,
  PlusOutlined,
  EditOutlined,
  DeleteOutlined,
  ReloadOutlined,
} from "@ant-design/icons";
import { deleteBatchConnector, getBatchConnector, getBatchConnectors, validateRdbmsConnector } from "@/services/batchApi";
import { useEnvironmentSync } from "@/hooks/useEnvironmentSync";
import { setConnectionOnlyMode, setConnectionSource } from "../batchPipelineSlice";
import { ROUTES } from "@/utils/constants";
import { STATUS_FILTER_OPTIONS } from "../constants/connectionConstants";
import {
  clearBatchLocalStorage,
  createConnectionDraft,
  saveConnectionDraft,
  formatDate,
} from "../utils/connectionUtils";
import ConnectionStatusBadge from "../components/ConnectionStatusBadge";
import ConnectionValidationButton from "../components/ConnectionValidationButton";
import "./BatchConnectionsPage.css";

const { Text } = Typography;

const BatchConnectionsPage = () => {
  const navigate = useNavigate();
  const dispatch = useDispatch();
  const selectedEnvironmentId = useEnvironmentSync();
  
  // State
  const [search, setSearch] = useState("");
  const [statusFilter, setStatusFilter] = useState("All");
  const [connections, setConnections] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [validating, setValidating] = useState({});
  const [deleting, setDeleting] = useState({});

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
      const data = await getBatchConnectors(selectedEnvironmentId);
      setConnections(data.connectors || []);
    } catch (err) {
      console.error("Failed to load connections:", err);
      setError(err.message || "Failed to load connections");
    } finally {
      setLoading(false);
    }
  }, [selectedEnvironmentId]);

  // Handle connection validation
  const handleValidateConnection = useCallback(async (connectionId, e) => {
    e.stopPropagation();
    
    try {
      setValidating((prev) => ({ ...prev, [connectionId]: true }));
      await validateRdbmsConnector(connectionId);
      
      setConnections((prev) =>
        prev.map((conn) =>
          conn.batch_connector_id === connectionId
            ? { ...conn, validation_status: "valid" }
            : conn
        )
      );
      
      message.success("Connection validated successfully!");
    } catch (err) {
      console.error("Failed to validate connection:", err);
      message.error(`Validation failed: ${err.message || "Unknown error"}`);
    } finally {
      setValidating((prev) => ({ ...prev, [connectionId]: false }));
    }
  }, []);

  // Handle add new connection
  const handleAddConnection = useCallback(() => {
    clearBatchLocalStorage();
    dispatch(setConnectionOnlyMode(true)); // Set connection-only mode
    dispatch(setConnectionSource("connections-page")); // Track source
    navigate(ROUTES.BATCH_CONNECTOR_LIST);
  }, [navigate, dispatch]);

  // Handle edit connection
  const handleEditConnection = useCallback(async (conn) => {
    try {
      const detail = await getBatchConnector(conn.batch_connector_id);
      const draft = createConnectionDraft(detail);
      saveConnectionDraft(draft, detail.batch_connector_id);
      dispatch(setConnectionOnlyMode(true));
      dispatch(setConnectionSource("connections-page"));
      navigate(ROUTES.BATCH_SOURCE);
    } catch (err) {
      console.error("Failed to load connection details:", err);
      message.error(`Unable to edit connection: ${err.message || "Unknown error"}`);
    }
  }, [navigate, dispatch]);

  // Handle delete connection
  const handleDeleteConnection = useCallback(async (connectionId) => {
    try {
      setDeleting((prev) => ({ ...prev, [connectionId]: true }));
      await deleteBatchConnector(connectionId);
      setConnections((prev) => prev.filter((conn) => conn.batch_connector_id !== connectionId));
      message.success("Connection deleted.");
    } catch (err) {
      console.error("Failed to delete connection:", err);
      message.error(`Delete failed: ${err.message || "Unknown error"}`);
    } finally {
      setDeleting((prev) => ({ ...prev, [connectionId]: false }));
    }
  }, []);

  // Filter connections based on search and status
  const filteredConnections = useMemo(() => {
    return connections.filter((conn) => {
      const matchSearch =
        conn.name.toLowerCase().includes(search.toLowerCase()) ||
        conn.batch_connector_type?.toLowerCase().includes(search.toLowerCase());
      
      const matchStatus =
        statusFilter === "All" ||
        (conn.status || "active").toLowerCase() === statusFilter.toLowerCase();
      
      return matchSearch && matchStatus;
    });
  }, [connections, search, statusFilter]);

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
        dataIndex: "batch_connector_type",
        key: "batch_connector_type",
        render: (text) => (
          <Space className="batch-connection-source">
            <DatabaseOutlined className="batch-connection-source-icon" />
            <span>{text === "GOOGLE_SHEETS" ? "Google Sheets" : text === "GOOGLE_DRIVE" ? "Google Drive" : text}</span>
          </Space>
        ),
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
        render: (_, record) => record.batch_connector_type === "rdbms" ? (
            <ConnectionValidationButton
              isValidated={record.validation_status === "valid"}
              isValidating={validating[record.batch_connector_id]}
              onValidate={(e) => handleValidateConnection(record.batch_connector_id, e)}
            />
          ) : (
            <Text>{record.validation_status.replaceAll("_", " ")}</Text>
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
      {
        title: "ACTION",
        key: "action",
        render: (_, record) => (
          <Space size={4}>
            {record.batch_connector_type === "rdbms" && (
              <Tooltip title="Edit connection">
                <Button
                  type="text"
                  icon={<EditOutlined />}
                  onClick={(e) => {
                    e.stopPropagation();
                    handleEditConnection(record);
                  }}
                  className="batch-connection-action-btn"
                />
              </Tooltip>
            )}
            <Popconfirm
              title="Delete connection?"
              description="This removes the connection from the active list."
              okText="Delete"
              okButtonProps={{ danger: true, loading: deleting[record.batch_connector_id] }}
              cancelText="Cancel"
              onConfirm={(e) => {
                e?.stopPropagation?.();
                return handleDeleteConnection(record.batch_connector_id);
              }}
              onCancel={(e) => e?.stopPropagation?.()}
            >
              <Tooltip title="Delete connection">
                <Button
                  type="text"
                  danger
                  icon={<DeleteOutlined />}
                  loading={deleting[record.batch_connector_id]}
                  onClick={(e) => e.stopPropagation()}
                  className="batch-connection-action-btn"
                />
              </Tooltip>
            </Popconfirm>
          </Space>
        ),
      },
    ],
    [validating, deleting, handleValidateConnection, handleEditConnection, handleDeleteConnection]
  );

  return (
    <div className="batch-connections-page fade-in">
      {/* Header */}
      <Row justify="space-between" align="middle" className="batch-connections-header">
        <Col>
          <Space direction="vertical" size={4}>
            <Typography.Title level={3} className="batch-connections-title">
              Connections
            </Typography.Title>
            <Typography.Text className="batch-connections-subtitle">
              Manage your batch source database connections
            </Typography.Text>
          </Space>
        </Col>
        <Col>
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={handleAddConnection}
            size="large"
            className="batch-connections-create-btn"
          >
            Create New Connection
          </Button>
        </Col>
      </Row>

      {/* Content */}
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
            <Space>
              <span className="batch-connections-filter-label">
                <FilterOutlined /> Status:
              </span>
              <Select
                value={statusFilter}
                onChange={setStatusFilter}
                className="batch-connections-filter-select"
                options={STATUS_FILTER_OPTIONS}
              />
            </Space>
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
              rowKey="batch_connector_id"
              loading={loading}
              pagination={{
                pageSize: 10,
                showSizeChanger: true,
                showTotal: (total) => `Total ${total} connections`,
              }}
              className="batch-connections-table"
            />
          )}
        </div>
      </Card>
    </div>
  );
};

export default BatchConnectionsPage;
