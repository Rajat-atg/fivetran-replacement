import { useEffect, useState, useMemo } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import { Modal, Select, Card, Tag, Descriptions, Space, Button } from "antd";
import { 
  CheckCircleOutlined, 
  WarningOutlined, 
  CloseCircleOutlined,
  EditOutlined,
  RocketOutlined 
} from "@ant-design/icons";
import {
  setCurrentStep,
  updateSourceConfig,
  updateSinkConfig,
  setSourceTestStatus,
  setSinkTestStatus,
  setSelectedSinks,
  selectSourceType,
  selectSourceConfig,
  selectSourceTestStatus,
  selectPubSubSink,
  selectBqSink,
  selectSelectedSinks,
  selectContract,
  selectDedupe,
  selectPipelineMetadata,
} from "../pipelineSlice";
import PipelineStepBar from "../components/PipelineStepBar";
import PipelineHeader from "../components/PipelineHeader";
import { AppButton } from "@/components/ui";
import { ROUTES } from "@/utils/constants";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { getStreamingDestinations, getStreamingSources } from "@/services/streamingApi";
import "./ReviewConfirmPage.css";

const SOURCE_LABELS = { sqs: "Amazon SQS", kafka: "Apache Kafka" };

const getResolvedQueueUrl = (config) => {
  if (config.use_queue_url) {
    return (config.queue_url || "").trim();
  }

  const region = (config.region || "").trim();
  const accountId = (config.account_id || "").trim();
  const queueName = (config.queue_name || "").trim();

  if (!region || !accountId || !queueName) {
    return "";
  }

  return `https://sqs.${region}.amazonaws.com/${accountId}/${queueName}`;
};

const ReviewConfirmPage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();

  const sourceType = useSelector(selectSourceType);
  const sourceConfig = useSelector(selectSourceConfig);
  const sourceTestStatus = useSelector(selectSourceTestStatus);
  const pubsubSink = useSelector(selectPubSubSink);
  const bqSink = useSelector(selectBqSink);
  const selectedSinks = useSelector(selectSelectedSinks);
  const contract = useSelector(selectContract);
  const dedupe = useSelector(selectDedupe);
  const eventIdPath = Array.isArray(dedupe.event_id_path)
    ? dedupe.event_id_path
    : dedupe.event_id_path
      ? [dedupe.event_id_path]
      : [];
  const pipelineMetadata = useSelector(selectPipelineMetadata);

  const [validationError, setValidationError] = useState("");
  const [showValidationModal, setShowValidationModal] = useState(false);
  const [validationWarnings, setValidationWarnings] = useState([]);
  const [savedSources, setSavedSources] = useState([]);
  const [savedSinks, setSavedSinks] = useState([]);

  const effectiveSelectedSinks = useMemo(() => {
    const selected = new Set(selectedSinks);
    const pubsubConfigured = Boolean(
      pubsubSink.config.connector_id ||
      (pubsubSink.config.gcp_project_id?.trim() && pubsubSink.config.topic_id?.trim()) ||
      pubsubSink.testStatus === "success" ||
      pubsubSink.testStatus === "created"
    );
    const bqConfigured = Boolean(
      bqSink.config.connector_id ||
      (bqSink.config.bq_project_id?.trim() && bqSink.config.dataset_id?.trim() && bqSink.config.table_id?.trim()) ||
      bqSink.testStatus === "success" ||
      bqSink.testStatus === "created"
    );

    if (pubsubConfigured) selected.add("pubsub");
    if (bqConfigured) selected.add("bq");
    return Array.from(selected);
  }, [
    selectedSinks,
    pubsubSink.config.connector_id,
    pubsubSink.config.gcp_project_id,
    pubsubSink.config.topic_id,
    pubsubSink.testStatus,
    bqSink.config.connector_id,
    bqSink.config.bq_project_id,
    bqSink.config.dataset_id,
    bqSink.config.table_id,
    bqSink.testStatus,
  ]);

  useEffect(() => {
    const current = selectedSinks.join("|");
    const next = effectiveSelectedSinks.join("|");
    if (current !== next) {
      dispatch(setSelectedSinks(effectiveSelectedSinks));
    }
  }, [dispatch, selectedSinks, effectiveSelectedSinks]);

  useEffect(() => {
    const envId = getCurrentEnvironmentId();
    if (!envId) return;
    getStreamingSources(envId).then((data) => setSavedSources(data.sources || [])).catch(() => setSavedSources([]));
    getStreamingDestinations(envId).then((data) => setSavedSinks(data.destinations || [])).catch(() => setSavedSinks([]));
  }, []);

  const handleBack = () => {
    dispatch(setCurrentStep("contract"));
    navigate(ROUTES.CONTRACT_DEDUPE);
  };

  const proceedToDeploy = () => {
    setShowValidationModal(false);
    setValidationError("");
    dispatch(setSelectedSinks(effectiveSelectedSinks));
    dispatch(setCurrentStep("deploy"));
    navigate(`${ROUTES.DEPLOY}?mode=wizard`);
  };

  const handleDeploy = () => {
    // Check validation status
    const warnings = [];
    
    const sourceValidated = sourceTestStatus === "success";
    const sourceCreated = sourceTestStatus === "created";
    
    if (!sourceValidated && !sourceCreated) {
      setValidationError("Source connection is not configured. Please go back and configure the source.");
      return;
    }
    
    if (!sourceValidated && sourceCreated) {
      warnings.push({
        type: "source",
        message: "Source connection has not been tested",
        detail: "The connection will be validated during deployment"
      });
    }

    // Check sinks validation
    const sinkStatuses = effectiveSelectedSinks.map(sinkType => {
      if (sinkType === "pubsub") {
        return {
          type: "Pub/Sub",
          validated: pubsubSink.testStatus === "success",
          created: pubsubSink.testStatus === "created"
        };
      }
      if (sinkType === "bq") {
        return {
          type: "BigQuery",
          validated: bqSink.testStatus === "success",
          created: bqSink.testStatus === "created"
        };
      }
      return null;
    }).filter(Boolean);

    const allSinksValidated = sinkStatuses.every(s => s.validated);
    const anySinkNotConfigured = sinkStatuses.some(s => !s.validated && !s.created);

    if (anySinkNotConfigured) {
      setValidationError("One or more sinks are not configured. Please go back and configure all sinks.");
      return;
    }

    if (!allSinksValidated) {
      sinkStatuses.forEach(sink => {
        if (!sink.validated && sink.created) {
          warnings.push({
            type: "sink",
            message: `${sink.type} sink has not been tested`,
            detail: "The connection will be validated during deployment"
          });
        }
      });
    }

    // If there are warnings, show modal
    if (warnings.length > 0) {
      setValidationWarnings(warnings);
      setShowValidationModal(true);
      return;
    }

    // All validated, proceed directly
    proceedToDeploy();
  };

  const handleEdit = (step) => {
    dispatch(setCurrentStep(step));
    navigate(ROUTES[step.toUpperCase()]);
  };

  const applySavedSource = (connectorId) => {
    const source = savedSources.find((item) => item.connector_id === connectorId);
    if (!source) return;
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
      message: source.is_validated ? "Selected saved source." : "Selected saved source. Validation will run during deployment.",
    }));
  };

  const applySavedSink = (connectorId) => {
    const sink = savedSinks.find((item) => item.connector_id === connectorId);
    if (!sink) return;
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
        message: sink.is_validated ? "Selected saved sink." : "Selected saved sink. Validation will run during deployment.",
      }));
      dispatch(setSelectedSinks([...new Set([...selectedSinks, "pubsub"])]));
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
        message: sink.is_validated ? "Selected saved sink." : "Selected saved sink. Validation will run during deployment.",
      }));
      dispatch(setSelectedSinks([...new Set([...selectedSinks, "bq"])]));
    }
  };

  return (
    <div className="pipeline-page">
      <PipelineStepBar currentStep="review" />

      <PipelineHeader
        title="Review & Deploy"
        subtitle="Review your pipeline configuration before deploying."
      />

      {pipelineMetadata.already_exists && (
        <div className="pipeline-warning-notice review-existing-pipeline-notice">
          <WarningOutlined className="pipeline-warning-notice-icon" />
          <div>
            <div className="review-notice-title">Existing pipeline configuration</div>
            <div className="review-notice-text">
              {pipelineMetadata.message || "A pipeline already exists for this source and sink configuration. Changes will update that pipeline."}
            </div>
          </div>
        </div>
      )}

      {/* ── Source Card ──────────────────────────────────── */}
      <Card 
        className={`review-config-card review-card-${
          sourceTestStatus === "success" ? "validated" : 
          sourceTestStatus === "created" ? "warning" : "error"
        }`}
      >
        <div className="review-card-header">
          <Space size="middle">
            <span className="review-card-icon">📦</span>
            <span className="review-card-title">Source</span>
            {sourceTestStatus === "success" && (
              <Tag icon={<CheckCircleOutlined />} color="success" className="review-status-tag">
                Validated
              </Tag>
            )}
            {sourceTestStatus === "created" && (
              <Tag icon={<WarningOutlined />} color="warning" className="review-status-tag">
                Not Tested
              </Tag>
            )}
            {!sourceTestStatus && (
              <Tag icon={<CloseCircleOutlined />} color="error" className="review-status-tag">
                Not Configured
              </Tag>
            )}
          </Space>
          <Button
            icon={<EditOutlined />}
            onClick={() => handleEdit("source")}
            size="small"
          >
            Edit
          </Button>
        </div>

        {savedSources.length > 0 && (
          <div className="review-saved-selector">
            <Select
              value={sourceConfig.connector_id || undefined}
              onChange={applySavedSource}
              placeholder="Change source from saved sources..."
              className="review-select"
              allowClear
            >
              {savedSources.map((source) => (
                <Select.Option key={source.connector_id} value={source.connector_id}>
                  {source.name} ({source.aws_region || "region unknown"})
                </Select.Option>
              ))}
            </Select>
          </div>
        )}

        <Descriptions column={2} size="small" className="review-descriptions">
          <Descriptions.Item label="Source Type">
            {SOURCE_LABELS[sourceType] || sourceType}
          </Descriptions.Item>
          <Descriptions.Item label="Connection">
            {sourceConfig.auth_method === "oidc" ? "OIDC Auth" : "Access Key Auth"}
          </Descriptions.Item>
          <Descriptions.Item label="Logical Name" span={2}>
            {sourceConfig.name || "—"}
          </Descriptions.Item>
          <Descriptions.Item label="Region">
            {sourceConfig.region || "—"}
          </Descriptions.Item>
          {getResolvedQueueUrl(sourceConfig) && (
            <Descriptions.Item label="Queue URL" span={2}>
              <span className="review-monospace-value">
                {getResolvedQueueUrl(sourceConfig)}
              </span>
            </Descriptions.Item>
          )}
        </Descriptions>
      </Card>

      {/* ── Sink Card ────────────────────────────────────── */}
      <Card 
        className={`review-config-card review-card-${(() => {
          if (effectiveSelectedSinks.length === 0) return "error";
          const allValidated = effectiveSelectedSinks.every(s => {
            if (s === "pubsub") return pubsubSink.testStatus === "success";
            if (s === "bq") return bqSink.testStatus === "success";
            return false;
          });
          const someCreated = effectiveSelectedSinks.some(s => {
            if (s === "pubsub") return pubsubSink.testStatus === "created";
            if (s === "bq") return bqSink.testStatus === "created";
            return false;
          });
          if (allValidated) return "validated";
          if (someCreated) return "warning";
          return "error";
        })()}`}
      >
        <div className="review-card-header">
          <Space size="middle">
            <span className="review-card-icon">🎯</span>
            <span className="review-card-title">Sink</span>
            {effectiveSelectedSinks.length > 0 && (() => {
              const allValidated = effectiveSelectedSinks.every(s => {
                if (s === "pubsub") return pubsubSink.testStatus === "success";
                if (s === "bq") return bqSink.testStatus === "success";
                return false;
              });
              const someCreated = effectiveSelectedSinks.some(s => {
                if (s === "pubsub") return pubsubSink.testStatus === "created";
                if (s === "bq") return bqSink.testStatus === "created";
                return false;
              });
              
              if (allValidated) {
                return (
                  <Tag icon={<CheckCircleOutlined />} color="success" className="review-status-tag">
                    Validated
                  </Tag>
                );
              } else if (someCreated) {
                return (
                  <Tag icon={<WarningOutlined />} color="warning" className="review-status-tag">
                    Not Tested
                  </Tag>
                );
              }
              return null;
            })()}
          </Space>
          <Button
            icon={<EditOutlined />}
            onClick={() => handleEdit("sink")}
            size="small"
          >
            Edit
          </Button>
        </div>

        {savedSinks.length > 0 && (
          <div className="review-saved-selector">
            <Select
              value={
                effectiveSelectedSinks.length === 1
                  ? (effectiveSelectedSinks[0] === "pubsub" ? pubsubSink.config.connector_id : bqSink.config.connector_id) || undefined
                  : undefined
              }
              onChange={applySavedSink}
              placeholder="Add or replace from saved sinks..."
              className="review-select"
              allowClear
            >
              {savedSinks.map((sink) => {
                const cfg = sink.config || {};
                const label = sink.destination_type === "pubsub"
                  ? `${sink.name} - Pub/Sub ${cfg.project_id || ""}/${cfg.topic || cfg.topic_id || ""}`
                  : `${sink.name} - BigQuery ${cfg.project_id || ""}.${cfg.dataset_id || ""}.${cfg.table_id || ""}`;
                return <Select.Option key={sink.connector_id} value={sink.connector_id}>{label}</Select.Option>;
              })}
            </Select>
          </div>
        )}

        <Descriptions column={2} size="small" className="review-descriptions">
          {effectiveSelectedSinks.includes("pubsub") && (
            <>
              <Descriptions.Item label="Pub/Sub Logical Name" span={2}>
                {pubsubSink.config.name || "—"}
              </Descriptions.Item>
              <Descriptions.Item label="Pub/Sub Topic" span={2}>
                <span className="review-monospace-value">
                  {pubsubSink.config.gcp_project_id} / {pubsubSink.config.topic_id}
                </span>
              </Descriptions.Item>
            </>
          )}
          {effectiveSelectedSinks.includes("bq") && (
            <>
              <Descriptions.Item label="BigQuery Logical Name" span={2}>
                {bqSink.config.name || "—"}
              </Descriptions.Item>
              <Descriptions.Item label="BQ Project ID">
                <span className="review-monospace-value">{bqSink.config.bq_project_id || "—"}</span>
              </Descriptions.Item>
              <Descriptions.Item label="Dataset ID">
                <span className="review-monospace-value">{bqSink.config.dataset_id || "—"}</span>
              </Descriptions.Item>
              <Descriptions.Item label="Table ID">
                <span className="review-monospace-value">{bqSink.config.table_id || "—"}</span>
              </Descriptions.Item>
              <Descriptions.Item label="Flatten Payload">
                {bqSink.config.transformations?.apply_flattening ? "Enabled" : "Disabled"}
              </Descriptions.Item>
            </>
          )}
          {effectiveSelectedSinks.length === 0 && (
            <Descriptions.Item label="Selected Sinks" span={2}>None</Descriptions.Item>
          )}
        </Descriptions>
      </Card>

      {/* ── Processing Card ───────────────────────── */}
      <Card className="review-config-card review-card-info">
        <div className="review-card-header">
          <Space size="middle">
            <span className="review-card-icon">⚙️</span>
            <span className="review-card-title">Processing</span>
          </Space>
          <Button
            icon={<EditOutlined />}
            onClick={() => handleEdit("contract")}
            size="small"
          >
            Edit
          </Button>
        </div>

        <Descriptions column={2} size="small" className="review-descriptions">
          <Descriptions.Item label="Service Contract" span={2}>
            {contract.service_name ? `${contract.service_name} v${contract.schema_version}` : "—"}
          </Descriptions.Item>
          <Descriptions.Item label="Runtime Mode">
            {dedupe.runtime_mode === "dataflow" ? "Dataflow" : "Cloud Function"}
          </Descriptions.Item>
          <Descriptions.Item label="Dedupe Window">
            {dedupe.dedupe_window_seconds ? `${dedupe.dedupe_window_seconds} seconds` : "—"}
          </Descriptions.Item>
          <Descriptions.Item label="Unique ID Combinations" span={2}>
            {eventIdPath.length > 0 ? eventIdPath.join(", ") : "—"}
          </Descriptions.Item>
          <Descriptions.Item label="Event Time Path" span={2}>
            {dedupe.event_time_path || "—"}
          </Descriptions.Item>
        </Descriptions>
      </Card>

      {/* ── Navigation ──────────────────────────────────────── */}
      <div className="pipeline-actions">
        <AppButton variant="secondary" onClick={handleBack}>
          ← Back
        </AppButton>
        <AppButton
          variant="primary"
          onClick={handleDeploy}
          icon={<RocketOutlined />}
          fullWidth
        >
          Deploy Pipeline
        </AppButton>
      </div>

      {validationError && (
        <div className="pipeline-status-message error review-validation-error">
          <CloseCircleOutlined className="pipeline-status-message-icon" />
          <div>
            <div className="pipeline-status-message-title error">
              Configuration Required
            </div>
            <div className="pipeline-status-message-text">
              {validationError}
            </div>
          </div>
        </div>
      )}

      {/* Validation Warning Modal */}
      <Modal
        open={showValidationModal}
        onCancel={() => setShowValidationModal(false)}
        footer={null}
        closable
        maskClosable={false}
        width={560}
        title={
          <Space size="middle">
            <WarningOutlined className="review-modal-icon" />
            <span className="review-modal-title-text">
              Connections Not Validated
            </span>
          </Space>
        }
        className="review-validation-modal"
      >
        <div className="review-modal-content">
          <div className="review-modal-description">
            The following connections have not been tested:
          </div>

          <div className="review-modal-warnings">
            {validationWarnings.map((warning, idx) => (
              <div key={idx} className="review-modal-warning-item">
                <div className="review-modal-warning-message">
                  <WarningOutlined className="review-modal-warning-icon" />
                  {warning.message}
                </div>
                <div className="review-modal-warning-detail">
                  {warning.detail}
                </div>
              </div>
            ))}
          </div>

          <div className="review-modal-info">
            <div className="review-modal-info-text">
              💡 You can proceed with deployment, but the connections will be validated during the deployment process. 
              If validation fails, the deployment will be rolled back.
            </div>
          </div>

          <Space className="review-modal-actions" size="middle">
            <AppButton
              onClick={() => setShowValidationModal(false)}
              variant="secondary"
            >
              Go Back & Test
            </AppButton>
            <AppButton
              onClick={proceedToDeploy}
              variant="primary"
            >
              Proceed Anyway
            </AppButton>
          </Space>
        </div>
      </Modal>
    </div>
  );
};

export default ReviewConfirmPage;
