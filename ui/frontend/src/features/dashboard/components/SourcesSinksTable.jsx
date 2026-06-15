import { useState, useMemo } from "react";
import { useNavigate } from "react-router-dom";
import { Table, Input, Select, Tag, Space, Button, Checkbox, Tooltip, Drawer, Card, Row, Col } from "antd";
import {
  SearchOutlined,
  FilterOutlined,
  ReloadOutlined,
  DeleteOutlined,
  EditOutlined,
  CheckCircleOutlined,
  CloseCircleOutlined,
  ClockCircleOutlined,
  DatabaseOutlined,
  ThunderboltOutlined,
  PlusOutlined,
  AppstoreOutlined,
  TableOutlined,
} from "@ant-design/icons";
import { formatDateTime } from "../../../utils/helpers";
import { ROUTES } from "../../../utils/constants";
import "./SourcesSinksTable.css";

const { Search } = Input;
const { Option } = Select;

const SourcesSinksTable = ({
  data = [],
  type = "sources", // "sources" or "sinks"
  loading = false,
  onRefresh,
  onEdit,
  onDelete,
  onSelect,
  onCreatePipeline,
  createPipelineLoading = false,
  createPipelineDisabled = false,
  onCreateSink,
  createSinkLoading = false,
  createSinkDisabled = false,
}) => {
  const navigate = useNavigate();
  const [searchText, setSearchText] = useState("");
  const [typeFilter, setTypeFilter] = useState("All");
  const [statusFilter, setStatusFilter] = useState("All");
  const [tagFilter, setTagFilter] = useState("All");
  const [selectedRowKeys, setSelectedRowKeys] = useState([]);
  const [expandedRowKeys, setExpandedRowKeys] = useState([]);
  const [selectedItem, setSelectedItem] = useState(null);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [viewMode, setViewMode] = useState("table"); // "table" or "card"

  // Extract unique values for filters
  const uniqueTypes = useMemo(() => {
    const types = new Set(data.map((item) => item.type || item.connector_type));
    return ["All", ...Array.from(types)];
  }, [data]);

  const uniqueTags = useMemo(() => {
    const tags = new Set();
    data.forEach((item) => {
      (item.tags || []).forEach((tag) => tags.add(tag));
    });
    return ["All", ...Array.from(tags)];
  }, [data]);

  // Filtered data
  const filteredData = useMemo(() => {
    return data.filter((item) => {
      const matchesSearch =
        searchText === "" ||
        (item.name || "").toLowerCase().includes(searchText.toLowerCase()) ||
        (item.type || "").toLowerCase().includes(searchText.toLowerCase()) ||
        (item.endpoint || item.queue_url || item.destination || "")
          .toLowerCase()
          .includes(searchText.toLowerCase());

      const matchesType =
        typeFilter === "All" ||
        (item.type || item.connector_type) === typeFilter;

      const matchesStatus =
        statusFilter === "All" ||
        (item.status || "").toLowerCase() === statusFilter.toLowerCase();

      const matchesTag =
        tagFilter === "All" ||
        (item.tags || []).includes(tagFilter);

      return matchesSearch && matchesType && matchesStatus && matchesTag;
    });
  }, [data, searchText, typeFilter, statusFilter, tagFilter]);

  const getStatusIcon = (status) => {
    const statusLower = String(status || "").toLowerCase();
    if (statusLower.includes("connect") || statusLower.includes("valid")) {
      return <CheckCircleOutlined style={{ color: "#34A853" }} />;
    }
    if (statusLower.includes("fail") || statusLower.includes("error")) {
      return <CloseCircleOutlined style={{ color: "#EF4444" }} />;
    }
    return <ClockCircleOutlined style={{ color: "#6B829A" }} />;
  };

  const getStatusColor = (status) => {
    const statusLower = String(status || "").toLowerCase();
    if (statusLower.includes("connect") || statusLower.includes("valid")) return "success";
    if (statusLower.includes("fail") || statusLower.includes("error")) return "error";
    return "default";
  };

  // ── Helper Functions ──────────────────────────────────────────────────────────
  // formatDateTime moved to utils/helpers.js

  const handleRowClick = (record) => {
    setSelectedItem(record);
    setDrawerOpen(true);
    onSelect?.(record);
  };

  const columns = [
    {
      title: "SOURCE NAME",
      dataIndex: "name",
      key: "name",
      width: 280,
      sorter: (a, b) => (a.name || "").localeCompare(b.name || ""),
      render: (text, record) => (
        <div className="table-name-cell">
          <div className="table-name-cell__content">
            <div className="table-name-cell__name">{text || "Unnamed"}</div>
            <div className="table-name-cell__id">{record.id || record.connector_id}</div>
          </div>
        </div>
      ),
    },
    {
      title: "TYPE",
      dataIndex: "type",
      key: "type",
      width: 140,
      sorter: (a, b) => (a.type || "").localeCompare(b.type || ""),
      render: (text) => (
        <Tag color="blue" style={{ fontSize: 11, textTransform: "uppercase" }}>
          {text || "Unknown"}
        </Tag>
      ),
    },
    {
      title: "ENDPOINT",
      dataIndex: "endpoint",
      key: "endpoint",
      width: 320,
      ellipsis: true,
      render: (text, record) => {
        const endpoint = text || record.queue_url || record.destination || "—";
        return (
          <Tooltip title={endpoint}>
            <span className="table-endpoint">{endpoint}</span>
          </Tooltip>
        );
      },
    },
    {
      title: "PIPELINES",
      dataIndex: "pipeline_count",
      key: "pipeline_count",
      width: 110,
      align: "center",
      sorter: (a, b) => (a.pipeline_count || 0) - (b.pipeline_count || 0),
      render: (count) => (
        <span className="table-pipeline-count">{count || 0}</span>
      ),
    },
    {
      title: "STATUS",
      dataIndex: "status",
      key: "status",
      width: 140,
      sorter: (a, b) => (a.status || "").localeCompare(b.status || ""),
      render: (status) => (
        <Tag
          color={getStatusColor(status)}
          icon={getStatusIcon(status)}
          style={{ fontSize: 11 }}
        >
          {status || "Unknown"}
        </Tag>
      ),
    },
    {
      title: "TAGS",
      dataIndex: "tags",
      key: "tags",
      width: 120,
      render: (tags) =>
        tags && tags.length > 0 ? (
          <Space size={4}>
            {tags.slice(0, 1).map((tag) => (
              <Tag key={tag} style={{ fontSize: 10, margin: 0 }}>
                {tag}
              </Tag>
            ))}
            {tags.length > 1 && (
              <Tag style={{ fontSize: 10, margin: 0 }}>+{tags.length - 1}</Tag>
            )}
          </Space>
        ) : (
          <span style={{ color: "#6B829A" }}>—</span>
        ),
    },
    {
      title: "LAST ACTIVITY",
      dataIndex: "last_activity",
      key: "last_activity",
      width: 140,
      sorter: (a, b) => {
        const dateA = new Date(a.last_activity || 0);
        const dateB = new Date(b.last_activity || 0);
        return dateA - dateB;
      },
      render: (date, record) => (
        <div className="table-activity-cell">
          <span className="table-date">{formatDateTime(date)}</span>
          <span className="table-activity-status">
            {record.is_active ? "● Active" : "○ Inactive"}
          </span>
        </div>
      ),
    },
    {
      title: "ACTIONS",
      key: "actions",
      width: 100,
      align: "center",
      render: (_, record) => (
        <Space size="small">
          <Tooltip title="Edit">
            <Button
              type="text"
              size="small"
              icon={<EditOutlined />}
              onClick={(e) => {
                e.stopPropagation();
                onEdit?.(record);
              }}
            />
          </Tooltip>
          <Tooltip title="Delete">
            <Button
              type="text"
              size="small"
              danger
              icon={<DeleteOutlined />}
              onClick={(e) => {
                e.stopPropagation();
                onDelete?.(record);
              }}
            />
          </Tooltip>
        </Space>
      ),
    },
  ];

  const expandedRowRender = (record) => (
    <div className="table-expanded-row">
      <div className="table-expanded-row__section">
        <span className="table-expanded-row__label">Region:</span>
        <span className="table-expanded-row__value">
          {record.region || record.aws_region || "—"}
        </span>
      </div>
      <div className="table-expanded-row__section">
        <span className="table-expanded-row__label">Auth Method:</span>
        <span className="table-expanded-row__value">
          {record.auth_method || "—"}
        </span>
      </div>
      <div className="table-expanded-row__section">
        <span className="table-expanded-row__label">Created:</span>
        <span className="table-expanded-row__value">
          {formatDateTime(record.created_at)}
        </span>
      </div>
      <div className="table-expanded-row__section">
        <span className="table-expanded-row__label">Created By:</span>
        <span className="table-expanded-row__value">
          {record.created_by || "—"}
        </span>
      </div>
    </div>
  );

  const rowSelection = {
    selectedRowKeys,
    onChange: (keys) => setSelectedRowKeys(keys),
  };

  const handleBulkDelete = () => {
    console.log("Bulk delete:", selectedRowKeys);
    // Implement bulk delete
  };

  const handleOpenCreate = () => {
    // Navigate to standalone source creation flow
    navigate(`${ROUTES.CONNECTOR_SELECT}?mode=standalone`);
  };

  const handleOpenCreateSink = () => {
    // Navigate to standalone sink creation flow
    navigate(`${ROUTES.SINK_CONNECTOR_SELECT}?mode=standalone`);
  };

  // Card view component
  const renderCardView = () => (
    <Row gutter={[16, 16]} className="sources-sinks-card-grid">
      {filteredData.map((item) => (
        <Col key={item.id || item.connector_id} xs={24} sm={12} lg={8} xl={6}>
          <Card
            className="source-sink-card"
            hoverable
            onClick={() => handleRowClick(item)}
          >
            <div className="source-sink-card__header">
              <div className="source-sink-card__icon">
                {type === "sources" ? (
                  <ThunderboltOutlined style={{ fontSize: 20, color: "#FBBC04" }} />
                ) : (
                  <DatabaseOutlined style={{ fontSize: 20, color: "#4A90E2" }} />
                )}
              </div>
              <Tag
                color={getStatusColor(item.status)}
                icon={getStatusIcon(item.status)}
                style={{ fontSize: 10 }}
              >
                {item.status || "Unknown"}
              </Tag>
            </div>
            <div className="source-sink-card__body">
              <h4 className="source-sink-card__name">{item.name || "Unnamed"}</h4>
              <Tag color="blue" style={{ fontSize: 10, marginBottom: 8 }}>
                {item.type || "Unknown"}
              </Tag>
              <p className="source-sink-card__endpoint">
                {item.endpoint || item.queue_url || item.destination || "—"}
              </p>
            </div>
            <div className="source-sink-card__footer">
              <span className="source-sink-card__pipelines">
                {item.pipeline_count || 0} {(item.pipeline_count || 0) === 1 ? "pipeline" : "pipelines"}
              </span>
              <Space size="small">
                <Tooltip title="Edit">
                  <Button
                    type="text"
                    size="small"
                    icon={<EditOutlined />}
                    onClick={(e) => {
                      e.stopPropagation();
                      onEdit?.(item);
                    }}
                  />
                </Tooltip>
                <Tooltip title="Delete">
                  <Button
                    type="text"
                    size="small"
                    danger
                    icon={<DeleteOutlined />}
                    onClick={(e) => {
                      e.stopPropagation();
                      onDelete?.(item);
                    }}
                  />
                </Tooltip>
              </Space>
            </div>
          </Card>
        </Col>
      ))}
    </Row>
  );

  return (
    <div className="sources-sinks-table">
      {/* Header */}
      <div className="table-header">
        <div className="table-header__left">
          <div className="table-header__title-row">
            {type === "sources" ? (
              <ThunderboltOutlined className="table-header__icon" />
            ) : (
              <DatabaseOutlined className="table-header__icon" />
            )}
            <h3 className="table-header__title">
              {type === "sources" ? "Sources" : "Sinks"}
            </h3>
            <span className="table-header__count">{data.length} Total</span>
          </div>
          <p className="table-header__subtitle">
            {type === "sources"
              ? "Manage all data sources that feed events into your pipelines."
              : "Manage all data sinks that receive events from your pipelines."}
          </p>
        </div>
        <div className="table-header__right">
          <Button
            icon={<ReloadOutlined />}
            onClick={onRefresh}
            className="table-header__refresh"
          >
            Refresh
          </Button>
          {type === "sources" && (
            <Button
              type="primary"
              icon={<PlusOutlined />}
              onClick={handleOpenCreate}
              loading={createPipelineLoading}
              // disabled={createPipelineDisabled || !onCreatePipeline}
              className="btn--green table-header__new-btn"
            >
              New Source
            </Button>
          )}
          {type === "sinks" && (
            <Button
              type="primary"
              icon={<PlusOutlined />}
              onClick={handleOpenCreateSink}
              loading={createSinkLoading}
              // disabled={createSinkDisabled || !onCreateSink}
              className="btn--green table-header__new-btn"
            >
              New Sink
            </Button>
          )}
        </div>
      </div>

      {/* Filters and Actions */}
      <div className="table-toolbar">
        <div className="table-toolbar__left">
          <Search
            placeholder={`Search ${type}...`}
            prefix={<SearchOutlined />}
            value={searchText}
            onChange={(e) => setSearchText(e.target.value)}
            className="table-toolbar__search"
            allowClear
          />
          <Select
            value={typeFilter}
            onChange={setTypeFilter}
            className="table-toolbar__select"
            suffixIcon={<FilterOutlined />}
          >
            {uniqueTypes.map((t) => (
              <Option key={t} value={t}>
                Type: {t}
              </Option>
            ))}
          </Select>
          <Select
            value={statusFilter}
            onChange={setStatusFilter}
            className="table-toolbar__select"
            suffixIcon={<FilterOutlined />}
          >
            <Option value="All">Status: All</Option>
            <Option value="Connected">Connected</Option>
            <Option value="Validated">Validated</Option>
            <Option value="Not validated">Not validated</Option>
            <Option value="Failed">Failed</Option>
          </Select>
          <Select
            value={tagFilter}
            onChange={setTagFilter}
            className="table-toolbar__select"
            suffixIcon={<FilterOutlined />}
          >
            {uniqueTags.map((t) => (
              <Option key={t} value={t}>
                Tag: {t}
              </Option>
            ))}
          </Select>
          <Button
            type="text"
            icon={<CloseCircleOutlined />}
            onClick={() => {
              setSearchText("");
              setTypeFilter("All");
              setStatusFilter("All");
              setTagFilter("All");
            }}
            className="table-toolbar__clear"
          >
            Clear filters
          </Button>
        </div>
        <div className="table-toolbar__right">
          <div className="view-mode-toggle">
            <Button
              type={viewMode === "table" ? "primary" : "default"}
              icon={<TableOutlined />}
              onClick={() => setViewMode("table")}
              className="view-mode-toggle__btn"
            >
              Table view
            </Button>
            <Button
              type={viewMode === "card" ? "primary" : "default"}
              icon={<AppstoreOutlined />}
              onClick={() => setViewMode("card")}
              className="view-mode-toggle__btn"
            >
              Card view
            </Button>
          </div>
        </div>
      </div>

      {/* Results Count */}
      <div className="table-results">
        Showing {Math.min(filteredData.length, viewMode === "table" ? 30 : 20)} of {filteredData.length} {type}
        {selectedRowKeys.length > 0 && (
          <span className="table-results__selected">
            · {selectedRowKeys.length} selected
          </span>
        )}
      </div>

      {/* Content - Table or Card View */}
      {viewMode === "card" ? (
        renderCardView()
      ) : (
        <Table
          rowSelection={rowSelection}
          columns={columns}
          dataSource={filteredData}
          loading={loading}
          rowKey={(record) => record.id || record.connector_id}
          pagination={{
            position: ["bottomCenter"],
            pageSize: 30,
            showSizeChanger: true,
            showTotal: (total, range) => `${range[0]}-${range[1]} of ${total}`,
            pageSizeOptions: ["10", "20", "30", "50"],
            style: { marginTop: 16 },
          }}
          scroll={{ x: 1300 }}
          expandable={{
            expandedRowRender,
            expandedRowKeys,
            onExpand: (expanded, record) => {
              setExpandedRowKeys(
                expanded
                  ? [...expandedRowKeys, record.id || record.connector_id]
                  : expandedRowKeys.filter(
                      (key) => key !== (record.id || record.connector_id)
                    )
              );
            },
            expandIcon: ({ expanded, onExpand, record }) => (
              <Button
                type="text"
                size="small"
                icon={expanded ? "▼" : "▶"}
                onClick={(e) => {
                  e.stopPropagation();
                  onExpand(record, e);
                }}
                style={{ fontSize: 10, padding: 0, minWidth: 20 }}
              />
            ),
          }}
          onRow={(record) => ({
            onClick: () => handleRowClick(record),
            style: { cursor: "pointer" },
          })}
          className="sources-sinks-data-table"
        />
      )}

      {/* Detail Drawer */}
      <Drawer
        title={selectedItem?.name || "Details"}
        placement="right"
        onClose={() => setDrawerOpen(false)}
        open={drawerOpen}
        width={420}
      >
        {selectedItem && (
          <div className="table-drawer-content">
            <div className="table-drawer-section">
              <div className="table-drawer-label">Type</div>
              <div className="table-drawer-value">{selectedItem.type}</div>
            </div>
            <div className="table-drawer-section">
              <div className="table-drawer-label">Endpoint</div>
              <div className="table-drawer-value table-drawer-value--mono">
                {selectedItem.endpoint ||
                  selectedItem.queue_url ||
                  selectedItem.destination}
              </div>
            </div>
            <div className="table-drawer-section">
              <div className="table-drawer-label">Status</div>
              <Tag color={getStatusColor(selectedItem.status)}>
                {selectedItem.status}
              </Tag>
            </div>
            <div className="table-drawer-section">
              <div className="table-drawer-label">Pipelines Using This</div>
              <div className="table-drawer-value">
                {selectedItem.pipeline_count || 0}
              </div>
            </div>
            <div className="table-drawer-section">
              <div className="table-drawer-label">Region</div>
              <div className="table-drawer-value">
                {selectedItem.region || selectedItem.aws_region || "—"}
              </div>
            </div>
            <div className="table-drawer-section">
              <div className="table-drawer-label">Created</div>
              <div className="table-drawer-value">
                {formatDateTime(selectedItem.created_at)}
              </div>
            </div>
            <div className="table-drawer-section">
              <div className="table-drawer-label">Created By</div>
              <div className="table-drawer-value">
                {selectedItem.created_by || "—"}
              </div>
            </div>
          </div>
        )}
      </Drawer>
    </div>
  );
};

export default SourcesSinksTable;
