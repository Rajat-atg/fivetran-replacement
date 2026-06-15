import { useRef, useState, useEffect, useMemo, useCallback } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import { Checkbox, Tabs, message, Form, Input, Select, Button, Tooltip, Row, Col, Collapse, Space, Divider, Typography } from "antd";
import { InfoCircleOutlined, ThunderboltOutlined, PlusOutlined, DeleteOutlined, DownOutlined } from "@ant-design/icons";
import {
  updateSinkConfig, setSinkTestStatus, setCurrentStep, setSelectedSinks,
  selectPubSubSink, selectBqSink, selectTestedSinks, selectSourceTestStatus,
  selectEditMode, selectSelectedSinks, selectSourceConfig,
  selectDedupe, setPipelineMetadata,
} from "../pipelineSlice";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { getStreamingDestinations, upsertStreamingPipelineDraft, validateStreamingConnector, validateStreamingSink, createStreamingDestination } from "@/services/streamingApi";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { selectCurrentEnvironment } from "@/store/selectors";
import { streamingBigQuerySinkName, streamingPubSubSinkName } from "@/utils/logicalNames";
import { AppButton } from "@/components/ui";
import PipelineStepBar from "../components/PipelineStepBar";
import ConnectionStatus from "../components/ConnectionStatus";
import PipelineHeader from "../components/PipelineHeader";
import "./SinkPage.css";

const LOGICAL_NAME_HINT = "Auto-updates as details change using <Env> <Cloud> <Destination type> <Destination name>. You can edit it anytime.";

/* ── helper: label + optional tooltip ─────────────────────── */
const FieldLabel = ({ text, required, tip }) => (
  <span className="pipeline-field-label">
    {required && <span className="pipeline-field-required">*</span>}
    {text}
    {tip && (
      <Tooltip title={tip}>
        <InfoCircleOutlined className="pipeline-field-tooltip-icon" />
      </Tooltip>
    )}
  </span>
);

const SinkPage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const location = useLocation();

  const pubsubSink     = useSelector(selectPubSubSink);
  const bqSink         = useSelector(selectBqSink);
  const testedSinks    = useSelector(selectTestedSinks);
  const selectedSinks  = useSelector(selectSelectedSinks);
  const sourceConfig   = useSelector(selectSourceConfig);
  const dedupe         = useSelector(selectDedupe);
  const sourceTestStatus = useSelector(selectSourceTestStatus);
  const editMode       = useSelector(selectEditMode);
  const currentEnvironment = useSelector(selectCurrentEnvironment);

  // Check if we're in standalone mode (creating sink without pipeline wizard)
  const searchParams = new URLSearchParams(location.search);
  const isStandalone = searchParams.get("mode") === "standalone";
  const preselectedType = searchParams.get("type"); // "pubsub" or "bq"

  useEffect(() => {
    // In standalone mode, skip source validation check
    if (isStandalone) {
      return;
    }
    
    // Allow navigation if source is either tested successfully OR created without testing
    if (sourceTestStatus !== "success" && sourceTestStatus !== "created") {
      navigate(ROUTES.SOURCE);
    }
  }, [sourceTestStatus, navigate, isStandalone]);

  const [activeTab, setActiveTab] = useState(preselectedType || "pubsub");
  const [errors, setErrors] = useState({});
  const [savedSinks, setSavedSinks] = useState([]);
  const [savedSinksLoading, setSavedSinksLoading] = useState(false);
  const [savedSinksError, setSavedSinksError] = useState("");
  
  // ── Multiple Sinks State ──────────────────────────────────
  // Each sink entry has: id, config, testStatus, testMessage, isCollapsed, isCreatingNew
  const [pubsubSinks, setPubsubSinks] = useState([]);
  const [bqSinks, setBqSinks] = useState([]);
  
  // Initialize with existing sink from Redux if present
  useEffect(() => {
    if (pubsubSink.config.gcp_project_id || pubsubSink.config.topic_id) {
      setPubsubSinks([{
        id: Date.now(),
        config: { ...pubsubSink.config },
        testStatus: pubsubSink.testStatus,
        testMessage: pubsubSink.testMessage,
        isCollapsed: false,
        isCreatingNew: false,
      }]);
    }
    if (bqSink.config.bq_project_id || bqSink.config.dataset_id || bqSink.config.table_id) {
      setBqSinks([{
        id: Date.now() + 1,
        config: { ...bqSink.config },
        testStatus: bqSink.testStatus,
        testMessage: bqSink.testMessage,
        isCollapsed: false,
        isCreatingNew: false,
      }]);
    }
  }, []); // Only run once on mount

  const savedSinksByType = useMemo(() => ({
    pubsub: savedSinks.filter((sink) => sink.destination_type === "pubsub"),
    bq: savedSinks.filter((sink) => sink.destination_type === "bigquery"),
  }), [savedSinks]);

  const loadSavedSinks = useCallback(async () => {
    const envId = getCurrentEnvironmentId();
    if (!envId) return;
    setSavedSinksLoading(true);
    setSavedSinksError("");
    try {
      const data = await getStreamingDestinations(envId);
      setSavedSinks(data.destinations || []);
    } catch (err) {
      setSavedSinksError(err?.response?.data?.detail || err.message || "Failed to load saved sinks");
    } finally {
      setSavedSinksLoading(false);
    }
  }, []);

  useEffect(() => {
    loadSavedSinks();
  }, [loadSavedSinks]);

  // ── Sink Management Functions ─────────────────────────────
  const addPubsubSink = (isCreatingNew = true) => {
    const newSink = {
      id: Date.now(),
      config: {
        connector_id: "",
        name: "",
        gcp_project_id: "",
        topic_id: "",
      },
      testStatus: null,
      testMessage: "",
      isCollapsed: false,
      isCreatingNew,
    };
    setPubsubSinks((prev) => [...prev, newSink]);
  };

  const addBqSink = (isCreatingNew = true) => {
    const newSink = {
      id: Date.now(),
      config: {
        connector_id: "",
        name: "",
        bq_project_id: "",
        dataset_id: "",
        table_id: "",
        transformations: {
          apply_flattening: false,
        },
      },
      testStatus: null,
      testMessage: "",
      isCollapsed: false,
      isCreatingNew,
    };
    setBqSinks((prev) => [...prev, newSink]);
  };

  const removePubsubSink = (id) => {
    setPubsubSinks((prev) => prev.filter((sink) => sink.id !== id));
  };

  const removeBqSink = (id) => {
    setBqSinks((prev) => prev.filter((sink) => sink.id !== id));
  };

  const updatePubsubSink = (id, updates) => {
    setPubsubSinks((prev) =>
      prev.map((sink) =>
        sink.id === id ? { ...sink, ...updates } : sink
      )
    );
  };

  const updateBqSink = (id, updates) => {
    setBqSinks((prev) =>
      prev.map((sink) =>
        sink.id === id ? { ...sink, ...updates } : sink
      )
    );
  };

  const collapsePubsubSink = (id) => {
    setPubsubSinks((prev) =>
      prev.map((sink) =>
        sink.id === id ? { ...sink, isCollapsed: true } : sink
      )
    );
  };

  const collapseBqSink = (id) => {
    setBqSinks((prev) =>
      prev.map((sink) =>
        sink.id === id ? { ...sink, isCollapsed: true } : sink
      )
    );
  };

  const expandPubsubSink = (id) => {
    setPubsubSinks((prev) =>
      prev.map((sink) =>
        sink.id === id ? { ...sink, isCollapsed: false } : sink
      )
    );
  };

  const expandBqSink = (id) => {
    setBqSinks((prev) =>
      prev.map((sink) =>
        sink.id === id ? { ...sink, isCollapsed: false } : sink
      )
    );
  };

  const clearError = (field) =>
    setErrors((prev) => ({ ...prev, [field]: undefined }));

  const handleSelectSavedSink = (sinkType, connectorId, sinkId) => {
    if (!connectorId) return;

    const sink = savedSinks.find((item) => item.connector_id === connectorId);
    if (!sink) return;

    const cfg = sink.config || {};
    if (sinkType === "pubsub") {
      updatePubsubSink(sinkId, {
        config: {
          connector_id: sink.connector_id,
          name: sink.name || "",
          gcp_project_id: cfg.project_id || "",
          topic_id: cfg.topic || cfg.topic_id || "",
        },
        testStatus: sink.is_validated ? "success" : "created",
        testMessage: sink.is_validated
          ? "Selected saved sink."
          : "Selected saved sink. Validation will run during deployment.",
        isCreatingNew: false,
      });
    } else {
      const transformations = cfg.transformations || {};
      updateBqSink(sinkId, {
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
        testStatus: sink.is_validated ? "success" : "created",
        testMessage: sink.is_validated
          ? "Selected saved sink."
          : "Selected saved sink. Validation will run during deployment.",
        isCreatingNew: false,
      });
    }
  };

  const handleTestConnection = async (sinkType, sinkId, sinkConfig) => {
    const newErrors = {};
    if (sinkType === "pubsub") {
      if (!sinkConfig.gcp_project_id?.trim())
        newErrors[`pubsub_${sinkId}_gcp_project_id`] = "GCP Project ID is required.";
      if (!sinkConfig.topic_id?.trim())
        newErrors[`pubsub_${sinkId}_topic_id`] = "Topic ID is required.";
    } else {
      if (!sinkConfig.bq_project_id?.trim())
        newErrors[`bq_${sinkId}_bq_project_id`] = "BQ Project ID is required.";
      if (!sinkConfig.dataset_id?.trim())
        newErrors[`bq_${sinkId}_dataset_id`] = "Dataset ID is required.";
      if (!sinkConfig.table_id?.trim())
        newErrors[`bq_${sinkId}_table_id`] = "Table ID is required.";
    }

    if (Object.keys(newErrors).length > 0) {
      setErrors((prev) => ({ ...prev, ...newErrors }));
      return;
    }

    // Update sink test status to testing
    if (sinkType === "pubsub") {
      updatePubsubSink(sinkId, { testStatus: "testing" });
    } else {
      updateBqSink(sinkId, { testStatus: "testing" });
    }

    try {
      const connectorId = sinkConfig.connector_id;
      if (connectorId) {
        await validateStreamingConnector(connectorId);
        setSavedSinks((prev) => prev.map((sink) => (
          sink.connector_id === connectorId ? { ...sink, is_validated: true } : sink
        )));
        const detail = sinkType === "pubsub"
          ? `Topics.Get → 200 OK • projects/${sinkConfig.gcp_project_id}/topics/${sinkConfig.topic_id}`
          : `Tables.Get → 200 OK • ${sinkConfig.bq_project_id}.${sinkConfig.dataset_id}`;
        
        if (sinkType === "pubsub") {
          updatePubsubSink(sinkId, { testStatus: "success", testMessage: detail });
        } else {
          updateBqSink(sinkId, { testStatus: "success", testMessage: detail });
        }
        return;
      }

      const payload = sinkType === "pubsub"
        ? { pubsub: { gcp_project_id: sinkConfig.gcp_project_id, topic_id: sinkConfig.topic_id } }
        : { bigquery: { bq_project_id: sinkConfig.bq_project_id, dataset_id: sinkConfig.dataset_id, table_id: sinkConfig.table_id } };

      await validateStreamingSink(payload);

      const detail = sinkType === "pubsub"
        ? `Topics.Get → 200 OK • projects/${sinkConfig.gcp_project_id}/topics/${sinkConfig.topic_id}`
        : `Tables.Get → 200 OK • ${sinkConfig.bq_project_id}.${sinkConfig.dataset_id}`;

      if (sinkType === "pubsub") {
        updatePubsubSink(sinkId, { testStatus: "success", testMessage: detail });
      } else {
        updateBqSink(sinkId, { testStatus: "success", testMessage: detail });
      }
    } catch (err) {
      if (sinkType === "pubsub") {
        updatePubsubSink(sinkId, { testStatus: "error", testMessage: err.message });
      } else {
        updateBqSink(sinkId, { testStatus: "error", testMessage: err.message });
      }
    }
  };

  const handleContinue = async () => {
    try {
      const envId = getCurrentEnvironmentId();
      if (!envId) {
        message.error("No environment selected. Please select an environment from the header.");
        return;
      }
      if (!sourceConfig.connector_id) {
        message.error("Source metadata has not been saved. Go back to Source and click Continue.");
        return;
      }

      // Collect all configured sinks from both types
      const sinksToCreate = [];
      
      // Add all Pub/Sub sinks
      pubsubSinks.forEach((sink, index) => {
        if (sink.config.gcp_project_id?.trim() && sink.config.topic_id?.trim()) {
          const pubsubName = sink.config.name?.trim() || streamingPubSubSinkName({
            environment: currentEnvironment,
            topic: sink.config.topic_id,
          });
          sinksToCreate.push({
            destination_type: "pubsub",
            connector_id: sink.config.connector_id || undefined,
            name: pubsubName,
            project_id: sink.config.gcp_project_id.trim(),
            topic: sink.config.topic_id.trim(),
            is_validated: sink.testStatus === "success",
            order_index: sinksToCreate.length,
          });
        }
      });
      
      // Add all BigQuery sinks
      bqSinks.forEach((sink, index) => {
        if (sink.config.bq_project_id?.trim() && sink.config.dataset_id?.trim() && sink.config.table_id?.trim()) {
          const bqName = sink.config.name?.trim() || streamingBigQuerySinkName({
            environment: currentEnvironment,
            dataset: sink.config.dataset_id,
            table: sink.config.table_id,
          });
          sinksToCreate.push({
            destination_type: "bigquery",
            connector_id: sink.config.connector_id || undefined,
            name: bqName,
            target_project: sink.config.bq_project_id.trim(),
            target_dataset: sink.config.dataset_id.trim(),
            target_table: sink.config.table_id.trim(),
            transformations: {
              apply_flattening: !!sink.config.transformations?.apply_flattening,
            },
            is_validated: sink.testStatus === "success",
            order_index: sinksToCreate.length,
          });
        }
      });

      if (sinksToCreate.length === 0) {
        message.error("Please configure at least one sink before continuing.");
        return;
      }

      const draft = await upsertStreamingPipelineDraft({
        env_id: envId,
        source_connector_id: sourceConfig.connector_id,
        runtime_mode: dedupe.runtime_mode || "cloud_function",
        sinks: sinksToCreate,
        created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
      });

      dispatch(setPipelineMetadata({
        pipeline_id: draft.pipeline_id,
        already_exists: draft.already_exists,
        message: draft.message || "",
        pipeline_name: draft.pipeline_name || "",
      }));

      // Update Redux state with the first sink of each type for backward compatibility
      const firstPubsubSink = pubsubSinks.find(s => s.config.gcp_project_id && s.config.topic_id);
      const firstBqSink = bqSinks.find(s => s.config.bq_project_id && s.config.dataset_id && s.config.table_id);
      
      const createdSinkTypes = [];
      if (firstPubsubSink) {
        dispatch(updateSinkConfig({ sinkType: "pubsub", config: firstPubsubSink.config }));
        dispatch(setSinkTestStatus({
          sinkType: "pubsub",
          status: firstPubsubSink.testStatus === "success" ? "success" : "created",
          message: firstPubsubSink.testStatus === "success"
            ? "Sink saved and validated."
            : "Sink saved. Connection will be validated during deployment.",
        }));
        createdSinkTypes.push("pubsub");
      }
      
      if (firstBqSink) {
        dispatch(updateSinkConfig({ sinkType: "bq", config: firstBqSink.config }));
        dispatch(setSinkTestStatus({
          sinkType: "bq",
          status: firstBqSink.testStatus === "success" ? "success" : "created",
          message: firstBqSink.testStatus === "success"
            ? "Sink saved and validated."
            : "Sink saved. Connection will be validated during deployment.",
        }));
        createdSinkTypes.push("bq");
      }

      dispatch(setSelectedSinks(createdSinkTypes));
      
      // Navigate to contract & dedupe page
      dispatch(setCurrentStep("contract"));
      navigate(ROUTES.CONTRACT_DEDUPE);
      
    } catch (err) {
      const errorDetail = err.response?.data?.detail;
      let errorMessage = "Failed to save sink configuration";
      
      if (typeof errorDetail === "string") {
        errorMessage = errorDetail;
      } else if (errorDetail && typeof errorDetail === "object") {
        if (Array.isArray(errorDetail)) {
          const fieldErrors = errorDetail.map(e => `${e.loc?.join('.')}: ${e.msg}`).join("; ");
          errorMessage = fieldErrors || errorMessage;
        } else {
          errorMessage = errorDetail.message || JSON.stringify(errorDetail);
        }
      } else if (err.message) {
        errorMessage = err.message;
      }
      
      message.error(errorMessage);
    }
  };

  const handleStandaloneSave = async () => {
    try {
      const envId = getCurrentEnvironmentId();
      if (!envId) {
        message.error("No environment selected. Please select an environment from the header.");
        return;
      }

      // Get the current sink config based on active tab
      const sinkType = activeTab === "pubsub" ? "pubsub" : "bq";
      const sinksList = sinkType === "pubsub" ? pubsubSinks : bqSinks;
      
      if (sinksList.length === 0) {
        message.error("Please configure at least one sink.");
        return;
      }

      const sinkEntry = sinksList[0]; // In standalone mode, we only support one sink at a time
      const sinkConfig = sinkEntry.config;
      const testStatus = sinkEntry.testStatus;

      // Validate required fields
      if (sinkType === "pubsub") {
        if (!sinkConfig.gcp_project_id?.trim() || !sinkConfig.topic_id?.trim()) {
          message.error("Please provide GCP Project ID and Topic ID.");
          return;
        }
      } else {
        if (!sinkConfig.bq_project_id?.trim() || !sinkConfig.dataset_id?.trim() || !sinkConfig.table_id?.trim()) {
          message.error("Please provide BQ Project ID, Dataset ID, and Table ID.");
          return;
        }
      }

      // Create the sink payload
      const sinkName = sinkType === "pubsub"
        ? (sinkConfig.name?.trim() || streamingPubSubSinkName({
            environment: currentEnvironment,
            topic: sinkConfig.topic_id,
          }))
        : (sinkConfig.name?.trim() || streamingBigQuerySinkName({
            environment: currentEnvironment,
            dataset: sinkConfig.dataset_id,
            table: sinkConfig.table_id,
          }));

      const payload = sinkType === "pubsub"
        ? {
            env_id: envId,
            destination_type: "pubsub",
            name: sinkName,
            project_id: sinkConfig.gcp_project_id.trim(),
            topic: sinkConfig.topic_id.trim(),
            is_validated: testStatus === "success",
            created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
          }
        : {
            env_id: envId,
            destination_type: "bigquery",
            name: sinkName,
            target_project: sinkConfig.bq_project_id.trim(),
            target_dataset: sinkConfig.dataset_id.trim(),
            target_table: sinkConfig.table_id.trim(),
            transformations: {
              apply_flattening: !!sinkConfig.transformations?.apply_flattening,
            },
            is_validated: testStatus === "success",
            created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
          };

      // Save the sink using the streaming API
      const response = await createStreamingDestination(payload);

      // Update the sink entry with the connector_id
      if (sinkType === "pubsub") {
        updatePubsubSink(sinkEntry.id, {
          config: { ...sinkConfig, connector_id: response.connector_id },
        });
      } else {
        updateBqSink(sinkEntry.id, {
          config: { ...sinkConfig, connector_id: response.connector_id },
        });
      }

      // Show success message and return to sinks page
      message.success("Sink created successfully!");
      navigate(ROUTES.STREAMING_SINKS);
      
    } catch (err) {
      const errorDetail = err.response?.data?.detail;
      let errorMessage = "Failed to save sink configuration";
      
      if (typeof errorDetail === "string") {
        errorMessage = errorDetail;
      } else if (errorDetail && typeof errorDetail === "object") {
        if (Array.isArray(errorDetail)) {
          const fieldErrors = errorDetail.map(e => `${e.loc?.join('.')}: ${e.msg}`).join("; ");
          errorMessage = fieldErrors || errorMessage;
        } else {
          errorMessage = errorDetail.message || JSON.stringify(errorDetail);
        }
      } else if (err.message) {
        errorMessage = err.message;
      }
      
      message.error(errorMessage);
    }
  };

  /* shared Form.Item style — gives every field a label + consistent bottom gap */
  const itemStyle = { marginBottom: 12 };

  // ── Render Functions for Sink Forms ───────────────────────
  const renderPubsubSinkForm = (sink) => {
    const { id, config, testStatus, testMessage, isCollapsed, isCreatingNew } = sink;

    if (isCollapsed) {
      return (
        <div key={id} className="sink-entry-collapsed">
          <Collapse
            items={[
              {
                key: id,
                label: (
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", width: "100%" }}>
                    <Typography.Text strong>{config.name || "Unnamed Pub/Sub Sink"}</Typography.Text>
                    <Button
                      type="text"
                      danger
                      size="small"
                      icon={<DeleteOutlined />}
                      onClick={(e) => {
                        e.stopPropagation();
                        removePubsubSink(id);
                      }}
                    />
                  </div>
                ),
                children: null,
              },
            ]}
            expandIcon={({ isActive }) => <DownOutlined rotate={isActive ? 180 : 0} />}
            onChange={() => expandPubsubSink(id)}
          />
        </div>
      );
    }

    return (
      <div key={id} className="sink-entry-expanded">
        <Space direction="vertical" size="middle" style={{ width: "100%" }}>
          {/* Edit mode pre-fill notice */}
          {editMode && config.gcp_project_id && (
            <div className="pipeline-info-notice">
              <span className="pipeline-info-notice-icon">✏️</span>
              Fields pre-filled from existing deployment. Re-test to confirm changes.
            </div>
          )}

          {/* Only show "Use Existing Sink" in pipeline wizard mode, not in standalone mode */}
          {!isStandalone && isCreatingNew && (
            <Form.Item
              label={<span className="pipeline-auth-label">USE EXISTING PUB/SUB SINK</span>}
              style={itemStyle}
            >
              <Select
                value={config.connector_id || undefined}
                onChange={(value) => handleSelectSavedSink("pubsub", value, id)}
                loading={savedSinksLoading}
                placeholder={savedSinksLoading ? "Loading saved sinks..." : "Create or enter a new sink"}
                allowClear
              >
                {savedSinksByType.pubsub.map((savedSink) => {
                  const cfg = savedSink.config || {};
                  const target = `projects/${cfg.project_id || "-"}/topics/${cfg.topic || cfg.topic_id || "-"}`;
                  return (
                    <Select.Option key={savedSink.connector_id} value={savedSink.connector_id}>
                      {savedSink.name} - {target}
                    </Select.Option>
                  );
                })}
              </Select>
              {savedSinksError && (
                <div className="sink-page-error-message">
                  {savedSinksError}
                </div>
              )}
              {config.connector_id && (
                <div className="pipeline-info-notice">
                  <span className="pipeline-info-notice-icon">✓</span>
                  Using an existing saved sink. Editing any field below will switch this tab back to a new sink configuration.
                </div>
              )}
            </Form.Item>
          )}

          <Form.Item
            label={
              <FieldLabel
                text="Logical Sink Name"
                tip="Human-readable name shown in saved sinks, review, and deployment history"
              />
            }
            style={itemStyle}
            extra={<span className="pipeline-form-hint">{LOGICAL_NAME_HINT}</span>}
            validateStatus={errors[`pubsub_${id}_name`] ? "error" : ""}
            help={errors[`pubsub_${id}_name`]}
          >
            <Input
              placeholder="Auto: Dev GCP PubSub Orders Topic"
              value={config.name}
              onChange={(e) => {
                updatePubsubSink(id, {
                  config: { ...config, name: e.target.value, connector_id: "" },
                });
                clearError(`pubsub_${id}_name`);
              }}
            />
          </Form.Item>

          <Form.Item
            label={<FieldLabel required text="GCP Project ID" tip="GCP project that owns the Pub/Sub topic" />}
            style={itemStyle}
            validateStatus={errors[`pubsub_${id}_gcp_project_id`] ? "error" : ""}
            help={errors[`pubsub_${id}_gcp_project_id`]}
          >
            <Input
              placeholder="my-gcp-project"
              value={config.gcp_project_id}
              onChange={(e) => {
                updatePubsubSink(id, {
                  config: { ...config, gcp_project_id: e.target.value, connector_id: "" },
                });
                clearError(`pubsub_${id}_gcp_project_id`);
              }}
              className="pipeline-monospace-input"
            />
          </Form.Item>

          <Form.Item
            label={<FieldLabel required text="Topic ID" tip="Topic name or full path: projects/{project}/topics/{topic}" />}
            style={itemStyle}
            validateStatus={errors[`pubsub_${id}_topic_id`] ? "error" : ""}
            help={errors[`pubsub_${id}_topic_id`]}
          >
            <Input
              placeholder="my-topic-name"
              value={config.topic_id}
              onChange={(e) => {
                updatePubsubSink(id, {
                  config: { ...config, topic_id: e.target.value, connector_id: "" },
                });
                clearError(`pubsub_${id}_topic_id`);
              }}
              className="pipeline-monospace-input"
            />
          </Form.Item>

          {config.topic_id && config.gcp_project_id && (
            <div className="pipeline-url-preview">
              projects/{config.gcp_project_id}/topics/{config.topic_id}
            </div>
          )}

          <div className="pipeline-test-section">
            <Button
              onClick={() => handleTestConnection("pubsub", id, config)}
              loading={testStatus === "testing"}
              icon={<ThunderboltOutlined />}
              size="small"
            >
              {editMode ? "Re-test Connection" : "Test Connection"}
            </Button>
            <span className="pipeline-test-hint">
              via Pub/Sub Topics.Get
            </span>
          </div>

          <ConnectionStatus
            status={testStatus}
            message={testMessage}
          />

          <Space>
            <Button
              type="primary"
              size="small"
              onClick={() => collapsePubsubSink(id)}
            >
              Done
            </Button>
            <Button
              danger
              size="small"
              icon={<DeleteOutlined />}
              onClick={() => removePubsubSink(id)}
            >
              Remove Sink
            </Button>
          </Space>
        </Space>
      </div>
    );
  };

  const renderBqSinkForm = (sink) => {
    const { id, config, testStatus, testMessage, isCollapsed, isCreatingNew } = sink;

    if (isCollapsed) {
      return (
        <div key={id} className="sink-entry-collapsed">
          <Collapse
            items={[
              {
                key: id,
                label: (
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center", width: "100%" }}>
                    <Typography.Text strong>{config.name || "Unnamed BigQuery Sink"}</Typography.Text>
                    <Button
                      type="text"
                      danger
                      size="small"
                      icon={<DeleteOutlined />}
                      onClick={(e) => {
                        e.stopPropagation();
                        removeBqSink(id);
                      }}
                    />
                  </div>
                ),
                children: null,
              },
            ]}
            expandIcon={({ isActive }) => <DownOutlined rotate={isActive ? 180 : 0} />}
            onChange={() => expandBqSink(id)}
          />
        </div>
      );
    }

    return (
      <div key={id} className="sink-entry-expanded">
        <Space direction="vertical" size="middle" style={{ width: "100%" }}>
          {/* Edit mode pre-fill notice */}
          {editMode && config.bq_project_id && (
            <div className="pipeline-info-notice">
              <span className="pipeline-info-notice-icon">✏️</span>
              Fields pre-filled from existing deployment. Re-test to confirm changes.
            </div>
          )}

          {/* Only show "Use Existing Sink" in pipeline wizard mode, not in standalone mode */}
          {!isStandalone && isCreatingNew && (
            <Form.Item
              label={<span className="pipeline-auth-label">USE EXISTING BIGQUERY SINK</span>}
              style={itemStyle}
            >
              <Select
                value={config.connector_id || undefined}
                onChange={(value) => handleSelectSavedSink("bq", value, id)}
                loading={savedSinksLoading}
                placeholder={savedSinksLoading ? "Loading saved sinks..." : "Create or enter a new sink"}
                allowClear
              >
                {savedSinksByType.bq.map((savedSink) => {
                  const cfg = savedSink.config || {};
                  const target = `${cfg.project_id || "-"}.${cfg.dataset_id || "-"}.${cfg.table_id || "-"}`;
                  return (
                    <Select.Option key={savedSink.connector_id} value={savedSink.connector_id}>
                      {savedSink.name} - {target}
                    </Select.Option>
                  );
                })}
              </Select>
              {savedSinksError && (
                <div className="sink-page-error-message">
                  {savedSinksError}
                </div>
              )}
              {config.connector_id && (
                <div className="pipeline-info-notice">
                  <span className="pipeline-info-notice-icon">✓</span>
                  Using an existing saved sink. Editing any field below will switch this tab back to a new sink configuration.
                </div>
              )}
            </Form.Item>
          )}

          <Row gutter={16}>
            <Col span={12}>
              <Form.Item
                label={
                  <FieldLabel
                    text="Logical Sink Name"
                    tip="Human-readable name shown in saved sinks, review, and deployment history"
                  />
                }
                style={itemStyle}
                extra={<span className="pipeline-form-hint">{LOGICAL_NAME_HINT}</span>}
                validateStatus={errors[`bq_${id}_name`] ? "error" : ""}
                help={errors[`bq_${id}_name`]}
              >
                <Input
                  placeholder="Auto: Dev GCP BigQuery Orders Events"
                  value={config.name}
                  onChange={(e) => {
                    updateBqSink(id, {
                      config: { ...config, name: e.target.value, connector_id: "" },
                    });
                    clearError(`bq_${id}_name`);
                  }}
                />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item
                label={<FieldLabel required text="BQ Project ID" />}
                style={itemStyle}
                validateStatus={errors[`bq_${id}_bq_project_id`] ? "error" : ""}
                help={errors[`bq_${id}_bq_project_id`]}
              >
                <Input
                  placeholder="my-bq-project"
                  value={config.bq_project_id}
                  onChange={(e) => {
                    updateBqSink(id, {
                      config: { ...config, bq_project_id: e.target.value, connector_id: "" },
                    });
                    clearError(`bq_${id}_bq_project_id`);
                  }}
                  className="pipeline-monospace-input"
                />
              </Form.Item>
            </Col>
          </Row>

          <Row gutter={16}>
            <Col span={12}>
              <Form.Item
                label={<FieldLabel required text="Dataset ID" />}
                style={itemStyle}
                validateStatus={errors[`bq_${id}_dataset_id`] ? "error" : ""}
                help={errors[`bq_${id}_dataset_id`]}
              >
                <Input
                  placeholder="my_dataset"
                  value={config.dataset_id}
                  onChange={(e) => {
                    updateBqSink(id, {
                      config: { ...config, dataset_id: e.target.value, connector_id: "" },
                    });
                    clearError(`bq_${id}_dataset_id`);
                  }}
                  className="pipeline-monospace-input"
                />
              </Form.Item>
            </Col>
            <Col span={12}>
              <Form.Item
                label={<FieldLabel required text="Table ID" />}
                style={itemStyle}
                validateStatus={errors[`bq_${id}_table_id`] ? "error" : ""}
                help={errors[`bq_${id}_table_id`]}
              >
                <Input
                  placeholder="my_table"
                  value={config.table_id}
                  onChange={(e) => {
                    updateBqSink(id, {
                      config: { ...config, table_id: e.target.value, connector_id: "" },
                    });
                    clearError(`bq_${id}_table_id`);
                  }}
                  className="pipeline-monospace-input"
                />
              </Form.Item>
            </Col>
          </Row>

          <div className="pipeline-checkbox-row">
            <Checkbox
              checked={!!config.transformations?.apply_flattening}
              onChange={(event) => {
                updateBqSink(id, {
                  config: {
                    ...config,
                    transformations: {
                      ...(config.transformations || {}),
                      apply_flattening: event.target.checked,
                    },
                  },
                });
              }}
            >
              Flatten input payload before writing to BigQuery
            </Checkbox>
          </div>

          <div className="pipeline-test-section">
            <Button
              onClick={() => handleTestConnection("bq", id, config)}
              loading={testStatus === "testing"}
              icon={<ThunderboltOutlined />}
              size="small"
            >
              {editMode ? "Re-test Connection" : "Test Connection"}
            </Button>
            <span className="pipeline-test-hint">
              via BigQuery Tables.Get
            </span>
          </div>

          <ConnectionStatus
            status={testStatus}
            message={testMessage}
          />

          <Space>
            <Button
              type="primary"
              size="small"
              onClick={() => collapseBqSink(id)}
            >
              Done
            </Button>
            <Button
              danger
              size="small"
              icon={<DeleteOutlined />}
              onClick={() => removeBqSink(id)}
            >
              Remove Sink
            </Button>
          </Space>
        </Space>
      </div>
    );
  };

  const sinkTabs = [
    {
      key: "pubsub",
      label: (
        <span className="sink-page-tab-label">
          📨 Pub/Sub
          {pubsubSinks.some(s => s.testStatus === "success") && <span className="sink-page-tab-check">✓</span>}
        </span>
      ),
      children: (
        <div>
          <Space direction="vertical" size="large" style={{ width: "100%" }}>
            {pubsubSinks.map((sink) => (
              <div key={sink.id}>
                {renderPubsubSinkForm(sink)}
                <Divider />
              </div>
            ))}
            
            <Button
              type="dashed"
              icon={<PlusOutlined />}
              onClick={() => addPubsubSink(true)}
              block
            >
              Add Sink
            </Button>
          </Space>
        </div>
      ),
    },
    {
      key: "bq",
      label: (
        <span className="sink-page-tab-label">
          📊 BigQuery
          {bqSinks.some(s => s.testStatus === "success") && <span className="sink-page-tab-check">✓</span>}
        </span>
      ),
      children: (
        <div>
          <Space direction="vertical" size="large" style={{ width: "100%" }}>
            {bqSinks.map((sink) => (
              <div key={sink.id}>
                {renderBqSinkForm(sink)}
                <Divider />
              </div>
            ))}
            
            <Button
              type="dashed"
              icon={<PlusOutlined />}
              onClick={() => addBqSink(true)}
              block
            >
              Add Sink
            </Button>
          </Space>
        </div>
      ),
    },
  ];

  return (
    <div className="pipeline-page">
      {/* Only show pipeline stepper in wizard mode */}
      {!isStandalone && <PipelineStepBar currentStep="sink" />}

      {/* ── Edit Mode Banner ──────────────────────────────── */}
      {editMode && (
        <div className="pipeline-edit-banner">
          <span className="pipeline-edit-banner-icon">✏️</span>
          <span className="pipeline-edit-banner-label">Edit Mode</span>
          <span className="pipeline-edit-banner-text">
            — Sink fields pre-filled. Re-test any sink you modify before continuing.
          </span>
        </div>
      )}

      <PipelineHeader
        title={
          editMode 
            ? "Edit Sink Configuration" 
            : isStandalone 
            ? "Create New Sink" 
            : "Sink Configuration"
        }
        subtitle={
          editMode
            ? "Update your sink configuration. Re-test any sink you modify."
            : isStandalone
            ? "Configure your data sink credentials. This sink will be saved and can be used in multiple pipelines."
            : "Configure where processed data will be delivered. Test both sinks — deploy one or both."
        }
      />

      <div className="pipeline-config-card">
        <Tabs activeKey={activeTab} onChange={setActiveTab} items={sinkTabs} className="pipeline-sink-tabs" />
      </div>

      <div className="pipeline-actions">
        <AppButton 
          variant="secondary" 
          onClick={() => {
            if (isStandalone) {
              navigate(ROUTES.STREAMING_SINKS);
            } else {
              navigate(ROUTES.SOURCE);
            }
          }}
        >
          ← Back
        </AppButton>
        <AppButton
          variant="primary"
          onClick={isStandalone ? handleStandaloneSave : handleContinue}
          fullWidth
        >
          {editMode 
            ? "Continue to Update Deploy →" 
            : isStandalone 
            ? "Save Sink" 
            : "Continue to Processing →"}
        </AppButton>
      </div>

      {!isStandalone && testedSinks.length === 0 && (
        <p className="pipeline-action-hint">
          You can continue without testing. Configure at least one sink to proceed.
        </p>
      )}
    </div>
  );
};

export default SinkPage;
