import { useCallback, useEffect, useMemo, useState, useRef } from "react";
import { Button, Card, Drawer, Space, Switch, Table, Tag, message } from "antd";
import { EditOutlined, PlusOutlined, ReloadOutlined } from "@ant-design/icons";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { AppInput } from "@/components/ui";
import ConnectionStatus from "../components/ConnectionStatus";
import { updateSourceConfig, setSourceTestStatus, setCurrentStep } from "../pipelineSlice";
import { AWS_REGIONS, ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { useEnvironmentSync } from "@/hooks/useEnvironmentSync";
import {
  createStreamingSource,
  getStreamingSources,
  updateStreamingConnector,
  validateStreamingConnector,
  validateStreamingSource,
} from "@/services/streamingApi";
import { listPlatformConfig } from "@/services/platformConfigApi";
import { selectCurrentEnvironment } from "@/features/environments/environmentsSlice";
import { streamingSourceName } from "@/utils/logicalNames";
import "@/styles/dashboard.css";
import "@/features/batch/pages/BatchConnectionsPage.css";
import "./StreamingSourcesPage.css";

const LOGICAL_NAME_HINT = "Auto-updates as details change using <Env> <Cloud> <Source type> <Source name>. You can edit it anytime.";

const emptyDraft = {
  name: "",
  aws_region: "",
  queue_url: "",
  account_id: "",
  queue_name: "",
  use_queue_url: true,
  auth_method: "oidc",
  aws_oidc_role_arn: "",
};

const buildQueueUrl = (draft) => {
  if (draft.use_queue_url) return (draft.queue_url || "").trim();
  const region = (draft.aws_region || "").trim();
  const accountId = (draft.account_id || "").trim();
  const queueName = (draft.queue_name || "").trim();
  if (!region || !accountId || !queueName) return "";
  return `https://sqs.${region}.amazonaws.com/${accountId}/${queueName}`;
};

const getStreamingOidcRoleArnFromPlatformConfig = (items = []) => {
  const configByKey = new Map(
    items.map((item) => [item.config_key, (item.config_value || "").trim()])
  );

  return (
    configByKey.get("streaming-sqs-aws-oidc-role-arn") ||
    configByKey.get("streaming_sqs_aws_oidc_role_arn") ||
    configByKey.get("aws_oidc_role_arn") ||
    ""
  );
};

const StreamingSourcesPage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const selectedEnvironmentId = useEnvironmentSync();
  const currentEnvironment = useSelector(selectCurrentEnvironment);
  const [sources, setSources] = useState([]);
  const [loading, setLoading] = useState(false);
  const [drawerOpen, setDrawerOpen] = useState(false);
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [testStatus, setTestStatus] = useState(null);
  const [testMessage, setTestMessage] = useState("");
  const [draft, setDraft] = useState(emptyDraft);
  const [editingSource, setEditingSource] = useState(null);
  const [platformOidcRoleArn, setPlatformOidcRoleArn] = useState("");
  const previousAutoSourceName = useRef("");

  const loadSources = useCallback(async () => {
    if (!selectedEnvironmentId) return;
    setLoading(true);
    try {
      const data = await getStreamingSources(selectedEnvironmentId);
      setSources(data.sources || []);
    } catch (error) {
      message.error(error.message || "Failed to load streaming sources.");
    } finally {
      setLoading(false);
    }
  }, [selectedEnvironmentId]);

  useEffect(() => {
    loadSources();
  }, [loadSources]);

  useEffect(() => {
    let cancelled = false;

    const loadPlatformOidcRoleArn = async () => {
      try {
        const data = await listPlatformConfig();
        if (!cancelled) {
          setPlatformOidcRoleArn(getStreamingOidcRoleArnFromPlatformConfig(data.items || []));
        }
      } catch (error) {
        console.warn("Unable to prefill streaming AWS OIDC role ARN", error);
      }
    };

    loadPlatformOidcRoleArn();

    return () => {
      cancelled = true;
    };
  }, []);

  const resolvedQueueUrl = useMemo(() => buildQueueUrl(draft), [draft]);

  const autoSourceName = useMemo(() => streamingSourceName({
    environment: currentEnvironment,
    queueUrl: resolvedQueueUrl,
    queueName: draft.queue_name,
  }), [currentEnvironment, draft.queue_name, resolvedQueueUrl]);

  useEffect(() => {
    if (editingSource?.connector_id || !autoSourceName) {
      return;
    }

    const currentName = draft.name.trim();
    const previousName = previousAutoSourceName.current;
    if ((!currentName || currentName === previousName) && currentName !== autoSourceName) {
      previousAutoSourceName.current = autoSourceName;
      setDraft((prev) => ({ ...prev, name: autoSourceName }));
    }
  }, [autoSourceName, draft.name, editingSource]);

  useEffect(() => {
    if (!drawerOpen || editingSource?.connector_id || !platformOidcRoleArn || draft.aws_oidc_role_arn.trim()) {
      return;
    }

    setDraft((prev) => ({ ...prev, aws_oidc_role_arn: platformOidcRoleArn }));
  }, [drawerOpen, draft.aws_oidc_role_arn, editingSource, platformOidcRoleArn]);

  const updateDraft = (key, value) => {
    setDraft((prev) => ({ ...prev, [key]: value }));
    setTestStatus(null);
    setTestMessage("");
  };

  const resetDrawer = () => {
    previousAutoSourceName.current = "";
    setDraft(emptyDraft);
    setTestStatus(null);
    setTestMessage("");
    setEditingSource(null);
  };

  const handleOpenCreate = () => {
    // Navigate to standalone source creation flow
    navigate(`${ROUTES.CONNECTOR_SELECT}?mode=standalone`);
  };

  const handleOpenEdit = (source) => {
    setEditingSource(source);
    setDraft({
      name: source.name || "",
      aws_region: source.aws_region || "",
      queue_url: source.queue_url || "",
      account_id: "",
      queue_name: "",
      use_queue_url: true,
      auth_method: source.auth_method || "oidc",
      aws_oidc_role_arn: source.aws_oidc_role_arn || "",
    });
    setTestStatus(source.is_validated ? "success" : null);
    setTestMessage(source.is_validated ? "Currently validated. Re-test after changing connection fields." : "");
    setDrawerOpen(true);
  };

  const validateDraft = () => {
    if (!selectedEnvironmentId) return "Select an environment before creating a source.";
    if (!draft.aws_region.trim()) return "AWS Region is required.";
    if (!resolvedQueueUrl) return draft.use_queue_url ? "Queue URL is required." : "Account ID and Queue Name are required.";
    if (!draft.use_queue_url && !/^\d{12}$/.test((draft.account_id || "").trim())) {
      return "AWS Account ID must be 12 digits.";
    }
    return "";
  };

  const handleTest = async () => {
    const error = validateDraft();
    if (error) {
      setTestStatus("error");
      setTestMessage(error);
      return;
    }

    setTesting(true);
    setTestStatus("testing");
    setTestMessage("");
    try {
      if (editingSource?.connector_id) {
        await validateStreamingConnector(editingSource.connector_id);
        setSources((prev) => prev.map((source) => (
          source.connector_id === editingSource.connector_id
            ? { ...source, is_validated: true }
            : source
        )));
        setTestStatus("success");
        setTestMessage(`SQS GetQueueAttributes succeeded for ${resolvedQueueUrl}`);
        return;
      }

      const payload = {
        connector_type: "aws_sqs_source",
        auth_method: draft.auth_method,
        aws_region: draft.aws_region.trim(),
        queue_url: resolvedQueueUrl,
        ...(draft.aws_oidc_role_arn.trim() ? { aws_oidc_role_arn: draft.aws_oidc_role_arn.trim() } : {}),
      };
      await validateStreamingSource(payload);
      setTestStatus("success");
      setTestMessage(`SQS GetQueueAttributes succeeded for ${resolvedQueueUrl}`);
    } catch (error) {
      setTestStatus("error");
      setTestMessage(error.message || "Source validation failed.");
    } finally {
      setTesting(false);
    }
  };

  const handleSave = async () => {
    const error = validateDraft();
    if (error) {
      message.error(error);
      return;
    }

    setSaving(true);
    try {
      const sourceName = draft.name.trim() || autoSourceName;
      if (editingSource?.connector_id) {
        await updateStreamingConnector(editingSource.connector_id, {
          name: sourceName,
          config: {
            queue_url: resolvedQueueUrl,
            aws_region: draft.aws_region.trim(),
            auth_method: draft.auth_method,
            aws_oidc_role_arn: draft.aws_oidc_role_arn.trim() || null,
          },
        });
        message.success("Streaming source updated.");
      } else {
        await createStreamingSource({
          env_id: selectedEnvironmentId,
          name: sourceName,
          source_type: "aws_sqs",
          queue_url: resolvedQueueUrl,
          aws_region: draft.aws_region.trim(),
          auth_method: draft.auth_method,
          ...(draft.aws_oidc_role_arn.trim() ? { aws_oidc_role_arn: draft.aws_oidc_role_arn.trim() } : {}),
          created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
          is_validated: testStatus === "success",
        });
        message.success("Streaming source saved.");
      }
      setDrawerOpen(false);
      resetDrawer();
      loadSources();
    } catch (error) {
      message.error(error.message || "Failed to save streaming source.");
    } finally {
      setSaving(false);
    }
  };

  const handleUseInPipeline = (source) => {
    dispatch(updateSourceConfig({
      connector_id: source.connector_id,
      name: source.name || "",
      auth_method: source.auth_method || "oidc",
      aws_oidc_role_arn: source.aws_oidc_role_arn || "",
      region: source.aws_region || "",
      queue_url: source.queue_url || "",
      use_queue_url: true,
    }));
    dispatch(setSourceTestStatus({
      status: source.is_validated ? "success" : "created",
      message: source.is_validated ? "Pre-filled from saved source." : "Pre-filled from saved source. Validation will run during deployment.",
    }));
    dispatch(setCurrentStep("source"));
    navigate(ROUTES.SOURCE);
  };

  const columns = [
    {
      title: "Source",
      dataIndex: "name",
      render: (name, row) => (
        <Space direction="vertical" size={0}>
          <span style={{ fontWeight: 700 }}>{name}</span>
          <span style={{ fontSize: 12, color: "var(--text-tertiary)", fontFamily: "var(--font-mono)" }}>
            {row.queue_url || "-"}
          </span>
        </Space>
      ),
    },
    { title: "Region", dataIndex: "aws_region", width: 150 },
    {
      title: "Auth",
      dataIndex: "auth_method",
      width: 120,
      render: (value) => <Tag>{value || "oidc"}</Tag>,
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
          <h1 className="batch-connections-title">Streaming Sources</h1>
          <p className="batch-connections-subtitle">Manage reusable SQS source connectors for streaming pipelines.</p>
        </div>
        <Space>
          <Button icon={<ReloadOutlined />} onClick={loadSources} loading={loading}>
            Refresh
          </Button>
          <Button type="primary" icon={<PlusOutlined />} onClick={handleOpenCreate}>
            New Source
          </Button>
        </Space>
      </div>

      <Card className="dashboard__card">
        <Table
          rowKey="connector_id"
          columns={columns}
          dataSource={sources}
          loading={loading}
          pagination={{ pageSize: 10 }}
        />
      </Card>

      <Drawer
        title={editingSource ? "Edit Streaming Source" : "New Streaming Source"}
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
          label="Source Name"
          value={draft.name}
          onChange={(v) => updateDraft("name", v)}
          placeholder="Auto: Dev AWS SQS Orders Queue"
          hint={LOGICAL_NAME_HINT}
        />
        <AppInput
          label="AWS Region"
          required
          type="select"
          value={draft.aws_region || undefined}
          onChange={(v) => updateDraft("aws_region", v)}
          options={AWS_REGIONS.map((r) => ({ value: r, label: r }))}
          placeholder="Select region"
        />
        <AppInput
          label="AWS OIDC Role ARN Override"
          value={draft.aws_oidc_role_arn}
          onChange={(v) => updateDraft("aws_oidc_role_arn", v)}
          placeholder="arn:aws:iam::123456789012:role/your-oidc-role"
          monospace
          tooltip="Optional. Leave blank to use platform defaults."
        />

        <div className="pipeline-divider">
          <div style={{ display: "flex", alignItems: "center", gap: 12, marginBottom: 16 }}>
            <span style={{ fontSize: 13, fontWeight: 700, color: "var(--text-secondary)" }}>Use Queue URL directly</span>
            <Switch checked={draft.use_queue_url} onChange={(v) => updateDraft("use_queue_url", v)} size="small" />
          </div>
          {draft.use_queue_url ? (
            <AppInput
              label="Queue URL"
              required
              value={draft.queue_url}
              onChange={(v) => updateDraft("queue_url", v)}
              placeholder="https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
              monospace
            />
          ) : (
            <>
              <AppInput label="AWS Account ID" required value={draft.account_id} onChange={(v) => updateDraft("account_id", v)} placeholder="123456789012" monospace />
              <AppInput label="Queue Name" required value={draft.queue_name} onChange={(v) => updateDraft("queue_name", v)} placeholder="my-queue" monospace />
              <div className="pipeline-url-preview">
                {resolvedQueueUrl || `https://sqs.${draft.aws_region || "{region}"}.amazonaws.com/${draft.account_id || "{account_id}"}/${draft.queue_name || "{queue_name}"}`}
              </div>
            </>
          )}
        </div>

        <ConnectionStatus status={testStatus} message={testMessage} />
      </Drawer>
    </div>
  );
};

export default StreamingSourcesPage;
