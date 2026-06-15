import { useCallback, useEffect, useMemo, useState, useRef } from "react";
import { Button, Card, Checkbox, Drawer, Radio, Space, Table, Tag, message } from "antd";
import { EditOutlined, PlusOutlined, ReloadOutlined } from "@ant-design/icons";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { AppInput } from "@/components/ui";
import ConnectionStatus from "../components/ConnectionStatus";
import { updateSinkConfig, setSinkTestStatus, setSelectedSinks, setCurrentStep } from "../pipelineSlice";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { useEnvironmentSync } from "@/hooks/useEnvironmentSync";
import {
  createStreamingDestination,
  getStreamingDestinations,
  updateStreamingConnector,
  validateStreamingConnector,
  validateStreamingSink,
} from "@/services/streamingApi";
import { selectCurrentEnvironment } from "@/features/environments/environmentsSlice";
import { streamingBigQuerySinkName, streamingPubSubSinkName } from "@/utils/logicalNames";
import "@/styles/dashboard.css";
import "@/features/batch/pages/BatchConnectionsPage.css";
import "./StreamingSinksPage.css";

const LOGICAL_NAME_HINT = "Auto-updates as details change using <Env> <Cloud> <Destination type> <Destination name>. You can edit it anytime.";

const emptyDraft = {
  name: "",
  destination_type: "pubsub",
  project_id: "",
  topic: "",
  target_project: "",
  target_dataset: "",
  target_table: "",
  transformations: {
    apply_flattening: false,
  },
};

const destinationLabel = (sink) => {
  const cfg = sink.config || {};
  if (sink.destination_type === "pubsub") {
    return cfg.topic ? `projects/${cfg.project_id}/topics/${cfg.topic}` : "-";
  }
  return cfg.dataset_id && cfg.table_id ? `${cfg.project_id}.${cfg.dataset_id}.${cfg.table_id}` : "-";
};

const StreamingSinksPage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const selectedEnvironmentId = useEnvironmentSync();
  const currentEnvironment = useSelector(selectCurrentEnvironment);
  const [sinks, setSinks] = useState([]);
  const [loading, setLoading] = useState(false);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [testStatus, setTestStatus] = useState(null);
  const [testMessage, setTestMessage] = useState("");
  const [draft, setDraft] = useState(emptyDraft);
  const [editingSink, setEditingSink] = useState(null);
  const previousAutoSinkName = useRef("");

  const loadSinks = useCallback(async () => {
    if (!selectedEnvironmentId) return;
    setLoading(true);
    try {
      const data = await getStreamingDestinations(selectedEnvironmentId);
      setSinks(data.destinations || []);
    } catch (error) {
      message.error(error.message || "Failed to load streaming sinks.");
    } finally {
      setLoading(false);
    }
  }, [selectedEnvironmentId]);

  useEffect(() => {
    loadSinks();
  }, [loadSinks]);

  const updateDraft = (key, value) => {
    setDraft((prev) => ({ ...prev, [key]: value }));
    setTestStatus(null);
    setTestMessage("");
  };

  const resetDrawer = () => {
    previousAutoSinkName.current = "";
    setDraft(emptyDraft);
    setTestStatus(null);
    setTestMessage("");
    setEditingSink(null);
  };

  const handleOpenEdit = (sink) => {
    const cfg = sink.config || {};
    setEditingSink(sink);
    setDraft({
      name: sink.name || "",
      destination_type: sink.destination_type || "pubsub",
      project_id: cfg.project_id || "",
      topic: cfg.topic || cfg.topic_id || "",
      target_project: cfg.project_id || "",
      target_dataset: cfg.dataset_id || "",
      target_table: cfg.table_id || "",
      transformations: {
        apply_flattening: !!cfg.transformations?.apply_flattening,
      },
    });
    setTestStatus(sink.is_validated ? "success" : null);
    setTestMessage(sink.is_validated ? "Currently validated. Re-test after changing destination fields." : "");
    setDrawerOpen(true);
  };

  const validationError = useMemo(() => {
    if (!selectedEnvironmentId) return "Select an environment before creating a sink.";
    if (draft.destination_type === "pubsub") {
      if (!draft.project_id.trim()) return "GCP Project ID is required.";
      if (!draft.topic.trim()) return "Topic ID is required.";
    } else {
      if (!draft.target_project.trim()) return "BQ Project ID is required.";
      if (!draft.target_dataset.trim()) return "Dataset ID is required.";
      if (!draft.target_table.trim()) return "Table ID is required.";
    }
    return "";
  }, [draft, selectedEnvironmentId]);

  const autoSinkName = useMemo(() => (
    draft.destination_type === "pubsub"
      ? streamingPubSubSinkName({ environment: currentEnvironment, topic: draft.topic })
      : streamingBigQuerySinkName({
        environment: currentEnvironment,
        dataset: draft.target_dataset,
        table: draft.target_table,
      })
  ), [currentEnvironment, draft.destination_type, draft.target_dataset, draft.target_table, draft.topic]);

  useEffect(() => {
    if (editingSink?.connector_id || !autoSinkName) {
      return;
    }

    const currentName = draft.name.trim();
    const previousName = previousAutoSinkName.current;
    if ((!currentName || currentName === previousName) && currentName !== autoSinkName) {
      previousAutoSinkName.current = autoSinkName;
      setDraft((prev) => ({ ...prev, name: autoSinkName }));
    }
  }, [autoSinkName, draft.name, editingSink]);

  const resolvedSinkName = () => draft.name.trim() || autoSinkName;

  const testPayload = () => (
    draft.destination_type === "pubsub"
      ? { pubsub: { gcp_project_id: draft.project_id.trim(), topic_id: draft.topic.trim() } }
      : { bigquery: { bq_project_id: draft.target_project.trim(), dataset_id: draft.target_dataset.trim(), table_id: draft.target_table.trim() } }
  );

  const handleTest = async () => {
    if (validationError) {
      setTestStatus("error");
      setTestMessage(validationError);
      return;
    }

    setTesting(true);
    setTestStatus("testing");
    setTestMessage("");
    try {
      if (editingSink?.connector_id) {
        await validateStreamingConnector(editingSink.connector_id);
        setSinks((prev) => prev.map((sink) => (
          sink.connector_id === editingSink.connector_id
            ? { ...sink, is_validated: true }
            : sink
        )));
        setTestStatus("success");
        setTestMessage(draft.destination_type === "pubsub"
          ? `Pub/Sub Topics.Get succeeded for ${draft.project_id}/${draft.topic}`
          : `BigQuery Tables.Get succeeded for ${draft.target_project}.${draft.target_dataset}.${draft.target_table}`);
        return;
      }

      await validateStreamingSink(testPayload());
      setTestStatus("success");
      setTestMessage(draft.destination_type === "pubsub"
        ? `Pub/Sub Topics.Get succeeded for ${draft.project_id}/${draft.topic}`
        : `BigQuery Tables.Get succeeded for ${draft.target_project}.${draft.target_dataset}.${draft.target_table}`);
    } catch (error) {
      setTestStatus("error");
      setTestMessage(error.message || "Sink validation failed.");
    } finally {
      setTesting(false);
    }
  };

  const handleSave = async () => {
    if (validationError) {
      message.error(validationError);
      return;
    }

    setSaving(true);
    try {
      const sinkName = resolvedSinkName();
      if (editingSink?.connector_id) {
        await updateStreamingConnector(editingSink.connector_id, {
          name: sinkName,
          is_validated: testStatus === "success",
          config: draft.destination_type === "pubsub"
            ? { project_id: draft.project_id.trim(), topic: draft.topic.trim() }
            : {
              project_id: draft.target_project.trim(),
              dataset_id: draft.target_dataset.trim(),
              table_id: draft.target_table.trim(),
              transformations: {
                apply_flattening: !!draft.transformations?.apply_flattening,
              },
            },
        });
        message.success("Streaming sink updated.");
      } else {
        await createStreamingDestination({
          env_id: selectedEnvironmentId,
          name: sinkName,
          destination_type: draft.destination_type,
          ...(draft.destination_type === "pubsub"
            ? { project_id: draft.project_id.trim(), topic: draft.topic.trim() }
            : {
              target_project: draft.target_project.trim(),
              target_dataset: draft.target_dataset.trim(),
              target_table: draft.target_table.trim(),
              transformations: {
                apply_flattening: !!draft.transformations?.apply_flattening,
              },
            }),
          created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
          is_validated: testStatus === "success",
        });
        message.success("Streaming sink saved.");
      }
      setDrawerOpen(false);
      resetDrawer();
      loadSinks();
    } catch (error) {
      message.error(error.message || "Failed to save streaming sink.");
    } finally {
      setSaving(false);
    }
  };

  const handleUseInPipeline = (sink) => {
    const cfg = sink.config || {};
    if (sink.destination_type === "pubsub") {
      dispatch(updateSinkConfig({
        sinkType: "pubsub",
        config: {
          connector_id: sink.connector_id,
          name: sink.name || "",
          gcp_project_id: cfg.project_id || "",
          topic_id: cfg.topic || cfg.topic_id || "",
        },
      }));
      dispatch(setSinkTestStatus({
        sinkType: "pubsub",
        status: sink.is_validated ? "success" : "created",
        message: sink.is_validated ? "Pre-filled from saved sink." : "Pre-filled from saved sink. Validation will run during deployment.",
      }));
      dispatch(setSelectedSinks(["pubsub"]));
    } else {
      const transformations = cfg.transformations || {};
      dispatch(updateSinkConfig({
        sinkType: "bq",
        config: {
          connector_id: sink.connector_id,
          name: sink.name || "",
          bq_project_id: cfg.project_id || cfg.target_project || "",
          dataset_id: cfg.dataset_id || cfg.target_dataset || "",
          table_id: cfg.table_id || cfg.target_table || "",
          transformations: {
            apply_flattening: !!transformations.apply_flattening,
          },
        },
      }));
      dispatch(setSinkTestStatus({
        sinkType: "bq",
        status: sink.is_validated ? "success" : "created",
        message: sink.is_validated ? "Pre-filled from saved sink." : "Pre-filled from saved sink. Validation will run during deployment.",
      }));
      dispatch(setSelectedSinks(["bq"]));
    }
    dispatch(setCurrentStep("sink"));
    navigate(ROUTES.SINK);
  };

  const columns = [
    {
      title: "Sink",
      dataIndex: "name",
      render: (name, row) => (
        <Space direction="vertical" size={0}>
          <span style={{ fontWeight: 700 }}>{name}</span>
          <span style={{ fontSize: 12, color: "var(--text-tertiary)", fontFamily: "var(--font-mono)" }}>
            {destinationLabel(row)}
          </span>
        </Space>
      ),
    },
    {
      title: "Type",
      dataIndex: "destination_type",
      width: 130,
      render: (value) => <Tag color={value === "pubsub" ? "blue" : "purple"}>{value === "pubsub" ? "Pub/Sub" : "BigQuery"}</Tag>,
    },
    {
      title: "Status",
      dataIndex: "is_validated",
      width: 140,
      render: (valid) => <Tag color={valid ? "success" : "default"}>{valid ? "Validated" : "Not validated"}</Tag>,
    },
    {
      title: "Actions",
      width: 260,
      render: (_, row) => (
        <Space>
          <Button size="small" onClick={() => handleUseInPipeline(row)}>
            Use in pipeline
          </Button>
          <Button size="small" icon={<EditOutlined />} onClick={() => handleOpenEdit(row)}>
            Edit
          </Button>
        </Space>
      ),
    },
  ];

  return (
    <div className="batch-connections-page">
      <div className="batch-connections-header">
        <div>
          <h1 className="batch-connections-title">Streaming Sinks</h1>
          <p className="batch-connections-subtitle">Manage reusable Pub/Sub and BigQuery sinks for streaming pipelines.</p>
        </div>
        <Space>
          <Button icon={<ReloadOutlined />} onClick={loadSinks} loading={loading}>
            Refresh
          </Button>
          <Button type="primary" icon={<PlusOutlined />} onClick={() => navigate(`${ROUTES.SINK_CONNECTOR_SELECT}?mode=standalone`)}>
            New Sink
          </Button>
        </Space>
      </div>

      <Card className="dashboard__card">
        <Table
          rowKey="connector_id"
          columns={columns}
          dataSource={sinks}
          loading={loading}
          pagination={{ pageSize: 10 }}
        />
      </Card>

      <Drawer
        title={editingSink ? "Edit Streaming Sink" : "New Streaming Sink"}
        open={drawerOpen}
        onClose={() => setDrawerOpen(false)}
        width={520}
        extra={
          <Space>
            <Button onClick={handleTest} loading={testing}>Test</Button>
            <Button type="primary" onClick={handleSave} loading={saving}>Save</Button>
          </Space>
        }
      >
        <AppInput
          label="Sink Name"
          value={draft.name}
          onChange={(v) => updateDraft("name", v)}
          placeholder="Auto: Dev GCP PubSub Orders Topic"
          hint={LOGICAL_NAME_HINT}
        />
        <div style={{ marginBottom: 18 }}>
          <Radio.Group
            value={draft.destination_type}
            onChange={(event) => updateDraft("destination_type", event.target.value)}
            optionType="button"
            buttonStyle="solid"
          >
            <Radio.Button value="pubsub" disabled={!!editingSink}>Pub/Sub</Radio.Button>
            <Radio.Button value="bigquery" disabled={!!editingSink}>BigQuery</Radio.Button>
          </Radio.Group>
        </div>

        {draft.destination_type === "pubsub" ? (
          <>
            <AppInput label="GCP Project ID" required value={draft.project_id} onChange={(v) => updateDraft("project_id", v)} placeholder="my-gcp-project" />
            <AppInput label="Topic ID" required value={draft.topic} onChange={(v) => updateDraft("topic", v)} placeholder="orders-events" />
            {draft.project_id && draft.topic && (
              <div className="pipeline-url-preview">
                projects/{draft.project_id}/topics/{draft.topic}
              </div>
            )}
          </>
        ) : (
          <>
            <AppInput label="BQ Project ID" required value={draft.target_project} onChange={(v) => updateDraft("target_project", v)} placeholder="my-bq-project" />
            <AppInput label="Dataset ID" required value={draft.target_dataset} onChange={(v) => updateDraft("target_dataset", v)} placeholder="analytics" />
            <AppInput label="Table ID" required value={draft.target_table} onChange={(v) => updateDraft("target_table", v)} placeholder="orders_events" />
            <div className="pipeline-checkbox-row" style={{ margin: "4px 0 18px" }}>
              <Checkbox
                checked={!!draft.transformations?.apply_flattening}
                onChange={(event) => updateDraft("transformations", {
                  ...(draft.transformations || {}),
                  apply_flattening: event.target.checked,
                })}
              >
                Flatten input payload before writing to BigQuery
              </Checkbox>
            </div>
            {draft.target_project && draft.target_dataset && draft.target_table && (
              <div className="pipeline-url-preview">
                {draft.target_project}.{draft.target_dataset}.{draft.target_table}
              </div>
            )}
          </>
        )}

        <ConnectionStatus status={testStatus} message={testMessage} />
      </Drawer>
    </div>
  );
};

export default StreamingSinksPage;
