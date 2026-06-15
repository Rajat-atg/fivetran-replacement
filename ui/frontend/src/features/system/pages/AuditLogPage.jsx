import { useCallback, useEffect, useMemo, useState } from "react";
import { Alert, Empty, Input, Select, Space, Spin, Table, Tag, Typography } from "antd";
import { ReloadOutlined } from "@ant-design/icons";
import { listAuditLogs } from "../../../services/auditApi";
import { useEnvironmentId } from "../../../hooks/useEnvironmentId";
import { AUDIT_ENTITY_OPTIONS } from "../../../utils/constants";
import "../../../styles/auditLogPage.css";

const { Text, Title } = Typography;

const ACTION_OPTIONS = [
  "create",
  "update",
  "delete",
  "deploy",
  "destroy",
  "validate",
  "schedule_change",
  "manual_trigger",
  "dag_generate",
  "bulk_upsert",
].map((value) => ({ label: value, value }));

const formatTime = (value) => {
  if (!value) return "";
  try {
    return new Intl.DateTimeFormat(undefined, {
      dateStyle: "medium",
      timeStyle: "short",
    }).format(new Date(value));
  } catch {
    return value;
  }
};

const compactDiff = (diff) => {
  if (!diff || typeof diff !== "object") return "";
  const text = JSON.stringify(diff);
  return text.length > 180 ? `${text.slice(0, 180)}...` : text;
};

const actionColor = (action) => {
  if (["delete", "destroy"].includes(action)) return "red";
  if (["deploy", "create", "bulk_upsert"].includes(action)) return "green";
  if (["validate", "manual_trigger", "dag_generate"].includes(action)) return "blue";
  return "default";
};

const AuditLogPage = () => {
  const envId = useEnvironmentId();
  const [items, setItems] = useState([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const [filters, setFilters] = useState({
    entityType: "",
    action: "",
    actor: "",
  });

  const loadAuditLogs = useCallback(async () => {
    if (!envId) return;
    setLoading(true);
    setError("");
    try {
      const data = await listAuditLogs({
        envId,
        limit: 50,
        entityType: filters.entityType,
        action: filters.action,
        actor: filters.actor.trim(),
      });
      setItems(data.items || []);
    } catch (err) {
      setError(err.message || "Failed to load audit logs.");
    } finally {
      setLoading(false);
    }
  }, [envId, filters.action, filters.actor, filters.entityType]);

  useEffect(() => {
    loadAuditLogs();
  }, [loadAuditLogs]);

  const columns = useMemo(
    () => [
      {
        title: "When",
        dataIndex: "created_at",
        width: 180,
        render: (value) => <Text>{formatTime(value)}</Text>,
      },
      {
        title: "Actor",
        dataIndex: "created_by",
        width: 220,
        render: (value) => <Text>{value || "api"}</Text>,
      },
      {
        title: "Action",
        dataIndex: "action",
        width: 150,
        render: (value) => <Tag color={actionColor(value)}>{value}</Tag>,
      },
      {
        title: "Entity",
        key: "entity",
        width: 260,
        render: (_, row) => (
          <Space direction="vertical" size={0}>
            <Text strong>{row.entity_type}</Text>
            <Text type="secondary" className="audit-entity-id">
              {row.entity_key || row.entity_id}
            </Text>
          </Space>
        ),
      },
      {
        title: "Details",
        dataIndex: "diff",
        render: (value) => (
          <Text className="audit-diff" title={JSON.stringify(value || {})}>
            {compactDiff(value)}
          </Text>
        ),
      },
    ],
    []
  );

  return (
    <div className="audit-page">
      <div className="audit-page-header">
        <div>
          <Title level={2}>Audit Log</Title>
          <Text type="secondary">Recent user activity for the selected environment.</Text>
        </div>
        <button className="audit-refresh-btn" type="button" onClick={loadAuditLogs}>
          <ReloadOutlined /> Refresh
        </button>
      </div>

      {!envId && (
        <Alert
          type="warning"
          showIcon
          message="No environment selected"
          description="Select or ensure an environment before viewing recent activity."
        />
      )}

      <div className="audit-filters">
        <Select
          allowClear
          placeholder="Entity type"
          options={ENTITY_OPTIONS}
          value={filters.entityType || undefined}
          onChange={(value) => setFilters((prev) => ({ ...prev, entityType: value || "" }))}
        />
        <Select
          allowClear
          placeholder="Action"
          options={ACTION_OPTIONS}
          value={filters.action || undefined}
          onChange={(value) => setFilters((prev) => ({ ...prev, action: value || "" }))}
        />
        <Input
          allowClear
          placeholder="Actor"
          value={filters.actor}
          onChange={(event) => setFilters((prev) => ({ ...prev, actor: event.target.value }))}
        />
      </div>

      {error && <Alert type="error" showIcon message={error} />}

      <Spin spinning={loading}>
        <Table
          className="audit-table"
          rowKey="audit_id"
          columns={columns}
          dataSource={items}
          pagination={{ pageSize: 20 }}
          locale={{ emptyText: <Empty description="No recent activity" /> }}
          scroll={{ x: 900 }}
        />
      </Spin>
    </div>
  );
};

export default AuditLogPage;
