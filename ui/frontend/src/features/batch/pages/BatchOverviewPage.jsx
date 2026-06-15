import { useState } from "react";
import { Row, Col, Card, Table, Tag, Typography, Space } from "antd";
import { PlusOutlined, PlayCircleOutlined, PauseCircleOutlined, CloseCircleOutlined } from "@ant-design/icons";
import DashboardLayout from "@/components/layout/DashboardLayout";
import { AppButton } from "@/components/ui";
import MetricCard from "../components/MetricCard";
import ConnectorCard from "../components/ConnectorCard";
import JobDetailPanel from "../components/JobDetailPanel";
import "./BatchOverviewPage.css";

const { Text, Title } = Typography;

const BatchOverviewPage = () => {
  const [selectedConnector, setSelectedConnector] = useState("prod-orders-db");
  const [selectedJob, setSelectedJob] = useState(null);
  const [filterStatus, setFilterStatus] = useState("All");

  // Mock data
  const metrics = [
    { label: "Total Jobs", value: "4", color: "#000" },
    { label: "Running", value: "1", color: "#3B6D11" },
    { label: "Failed 24h", value: "1", color: "#A32D2D" },
    { label: "Rows Synced Today", value: "184k", color: "#185FA5" },
  ];

  const connectors = [
    {
      id: "prod-orders-db",
      type: "PostgreSQL",
      name: "prod-orders-db",
      host: "tunnel-prod-east.internal:5432",
      status: "Connected",
      tables: 4,
      activeJobs: 3,
    },
    {
      id: "users-replica",
      type: "MySQL",
      name: "users-replica",
      host: "replica-02.mysql.internal:3306",
      status: "Connected",
      tables: 2,
      activeJobs: 2,
    },
  ];

  const jobs = [
    {
      key: "1",
      name: "orders",
      destination: "BigQuery · orders_prod",
      loadType: "Incremental",
      status: "Running",
      schedule: "*/15 * * * *",
      nextRun: "8 min",
      lastRows: "12,451",
      sourcePath: "prod-orders-db.public.orders",
      bqDataset: "orders_prod",
      watermarkColumn: "created_at",
      filterCondition: "region = 'APAC'",
      auditFields: "Enabled",
      columns: [
        { name: "order_id", type: "int64", isPK: true, isNN: true, filter: null },
        { name: "created_at", type: "timestamp", isPK: false, isNN: true, isWM: true, filter: null },
        { name: "region", type: "string", isPK: false, isNN: false, filter: "APAC" },
        { name: "status", type: "string", isPK: false, isNN: false, filter: null },
        { name: "amount", type: "decimal", isPK: false, isNN: true, filter: null },
      ],
      dqRules: ["null check · order_id", "null check · amount", "range check · amount"],
      recentRuns: [
        { id: "1847", time: "12m ago", duration: "2m 14s", rows: "12,451", status: "Success" },
        { id: "1846", time: "27m ago", duration: "1m 58s", rows: "11,203", status: "Success" },
        { id: "1845", time: "1h 12m ago", duration: "3m 41s", rows: "14,892", status: "Manual" },
      ],
      currentRun: {
        steps: "schema sync → extract → merge → DQ",
        stepCount: "3/4",
        progress: 72,
        message: "Merging into orders_prod.orders...",
      },
    },
    {
      key: "2",
      name: "customers",
      destination: "BigQuery · orders_prod",
      loadType: "Incremental",
      status: "Pending",
      schedule: "0 */6 * * *",
      nextRun: "2h 14m",
      lastRows: "8,903",
      sourcePath: "prod-orders-db.public.customers",
      bqDataset: "orders_prod",
      watermarkColumn: "updated_at",
      filterCondition: null,
      auditFields: "Enabled",
      columns: [],
      dqRules: [],
      recentRuns: [],
    },
    {
      key: "3",
      name: "line_items",
      destination: "BigQuery · orders_prod",
      loadType: "Full load",
      status: "Failed",
      schedule: "0 2 * * *",
      nextRun: "18h 42m",
      lastRows: "45,231",
      sourcePath: "prod-orders-db.public.line_items",
      bqDataset: "orders_prod",
      watermarkColumn: null,
      filterCondition: null,
      auditFields: "Enabled",
      columns: [],
      dqRules: [],
      recentRuns: [],
    },
    {
      key: "4",
      name: "inventory",
      destination: "BigQuery · warehouse_prod",
      loadType: "Incremental",
      status: "Paused",
      schedule: "*/30 * * * *",
      nextRun: "—",
      lastRows: "2,134",
      sourcePath: "prod-orders-db.public.inventory",
      bqDataset: "warehouse_prod",
      watermarkColumn: "last_updated",
      filterCondition: null,
      auditFields: "Disabled",
      columns: [],
      dqRules: [],
      recentRuns: [],
    },
  ];

  const columns = [
    {
      title: "Table / Destination",
      dataIndex: "name",
      key: "name",
      render: (text, record) => (
        <div>
          <Text strong>{text}</Text>
          <br />
          <Text type="secondary" style={{ fontSize: 12 }}>
            {record.destination}
          </Text>
        </div>
      ),
    },
    {
      title: "Load type",
      dataIndex: "loadType",
      key: "loadType",
      render: (type) => (
        <Tag color={type === "Incremental" ? "purple" : "blue"}>{type}</Tag>
      ),
    },
    {
      title: "Status",
      dataIndex: "status",
      key: "status",
      render: (status) => {
        const colors = {
          Running: "success",
          Pending: "warning",
          Failed: "error",
          Paused: "default",
        };
        const icons = {
          Running: <PlayCircleOutlined />,
          Pending: <PauseCircleOutlined />,
          Failed: <CloseCircleOutlined />,
          Paused: <PauseCircleOutlined />,
        };
        return (
          <Tag color={colors[status]} icon={icons[status]}>
            {status}
          </Tag>
        );
      },
    },
    {
      title: "Schedule",
      dataIndex: "schedule",
      key: "schedule",
      render: (schedule) => (
        <Tag style={{ fontFamily: "'Monaco', 'Menlo', monospace", fontSize: 11 }}>
          {schedule}
        </Tag>
      ),
    },
    {
      title: "Next run",
      dataIndex: "nextRun",
      key: "nextRun",
      render: (text) => <Text type="secondary">{text}</Text>,
    },
    {
      title: "Last rows",
      dataIndex: "lastRows",
      key: "lastRows",
      align: "right",
      render: (text) => <Text strong>{text}</Text>,
    },
  ];

  const filteredJobs = filterStatus === "All" 
    ? jobs 
    : jobs.filter(job => job.status === filterStatus);

  return (
    <DashboardLayout activeTab="batch">
      <div className="batch-overview-container">
        <div className="batch-overview-main">
          {/* Metrics */}
          <Row gutter={16} style={{ marginBottom: 24 }}>
            {metrics.map((metric, idx) => (
              <Col key={idx} span={6}>
                <MetricCard {...metric} />
              </Col>
            ))}
          </Row>

          {/* Source Connectors */}
          <Card 
            title="Source connectors" 
            extra={
              <AppButton icon={<PlusOutlined />} variant="link">
                Add connector
              </AppButton>
            }
            style={{ marginBottom: 24 }}
            bordered={false}
          >
            <Row gutter={16}>
              {connectors.map((connector) => (
                <Col key={connector.id} span={8}>
                  <ConnectorCard
                    connector={connector}
                    selected={selectedConnector === connector.id}
                    onClick={() => setSelectedConnector(connector.id)}
                  />
                </Col>
              ))}
              <Col span={8}>
                <ConnectorCard isAddCard onClick={() => {}} />
              </Col>
            </Row>
          </Card>

          {/* Jobs Table */}
          <Card
            title={`Batch jobs — ${selectedConnector}`}
            bordered={false}
            extra={
              <Space>
                <AppButton 
                  variant={filterStatus === "All" ? "primary" : "text"}
                  size="small"
                  onClick={() => setFilterStatus("All")}
                >
                  All
                </AppButton>
                <AppButton 
                  variant={filterStatus === "Running" ? "primary" : "text"}
                  size="small"
                  onClick={() => setFilterStatus("Running")}
                >
                  Running
                </AppButton>
                <AppButton 
                  variant={filterStatus === "Failed" ? "primary" : "text"}
                  size="small"
                  onClick={() => setFilterStatus("Failed")}
                >
                  Failed
                </AppButton>
                <AppButton 
                  variant={filterStatus === "Paused" ? "primary" : "text"}
                  size="small"
                  onClick={() => setFilterStatus("Paused")}
                >
                  Paused
                </AppButton>
              </Space>
            }
          >
            <Table
              columns={columns}
              dataSource={filteredJobs}
              pagination={false}
              rowClassName={(record) => 
                selectedJob?.key === record.key ? "selected-row" : ""
              }
              onRow={(record) => ({
                onClick: () => setSelectedJob(record),
              })}
            />
          </Card>
        </div>

        {/* Detail Panel */}
        <JobDetailPanel job={selectedJob} />
      </div>
    </DashboardLayout>
  );
};

export default BatchOverviewPage;
