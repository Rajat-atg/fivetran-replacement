import { useEffect, useState, useMemo } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import { message, Modal } from "antd";
import {
  setCurrentStep,
  setSourceTestStatus,
  setSinkTestStatus,
  selectSourceType,
  selectSourceConfig,
  selectSourceTestStatus,
  selectPubSubSink,
  selectBqSink,
  selectSelectedSinks,
  selectContract,
  selectDedupe,
  selectPipelineMetadata,
  selectEditMode,
  selectEditDeploymentId,
  selectEditLockedSections,
  addDeployment,
  appendDeploymentLog,
  updateDeploymentStatus,
} from "../pipelineSlice";
import PipelineStepBar from "../components/PipelineStepBar";
import { AppButton } from "@/components/ui";
import { ROUTES, API_ENDPOINTS, STORAGE_KEYS } from "@/utils/constants";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { validateStreamingConnector, updatePipeline, deployPipeline } from "@/services/streamingApi";
import { getDeploymentsList, redeployPipeline } from "@/services/dashboardApi";
import "@/styles/pipeline.css";
import "@/styles/batch.css";
import "./UnifiedReviewPage.css";

const SOURCE_LABELS = { sqs: "Amazon SQS", kafka: "Apache Kafka" };
const SINK_LABELS = { pubsub: "Google Pub/Sub", bq: "Google BigQuery" };

const EDIT_STEP_ROUTES = {
  source: ROUTES.SOURCE,
  sink: ROUTES.SINK,
  contract: ROUTES.CONTRACT_DEDUPE,
  review: ROUTES.REVIEW,
};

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

const UnifiedReviewPage = () => {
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
  const editMode = useSelector(selectEditMode);
  const editDeploymentId = useSelector(selectEditDeploymentId);
  const editLockedSections = useSelector(selectEditLockedSections);
  const eventIdPath = Array.isArray(dedupe.event_id_path)
    ? dedupe.event_id_path
    : dedupe.event_id_path
      ? [dedupe.event_id_path]
      : [];
  const pipelineMetadata = useSelector(selectPipelineMetadata);

  const [deploying, setDeploying] = useState(false);
  const [deploymentError, setDeploymentError] = useState("");
  const [showValidationModal, setShowValidationModal] = useState(false);
  const [untestedConnections, setUntestedConnections] = useState([]);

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

  const handleBack = () => {
    if (editLockedSections) {
      navigate(`${ROUTES.OVERVIEW}?tab=stream`);
      return;
    }
    dispatch(setCurrentStep("contract"));
    navigate(ROUTES.CONTRACT_DEDUPE);
  };

  const handleEdit = (step) => {
    if (editLockedSections && step !== "contract") {
      return;
    }
    dispatch(setCurrentStep(step));
    navigate(EDIT_STEP_ROUTES[step]);
  };

  const handleDeploy = async () => {
    // Validation
    if (!sourceConfig.connector_id) {
      setDeploymentError("Source is not configured. Please go back and configure the source.");
      return;
    }

    if (effectiveSelectedSinks.length === 0) {
      setDeploymentError("No sinks configured. Please go back and configure at least one sink.");
      return;
    }

    if (!pipelineMetadata.pipeline_id) {
      setDeploymentError("Pipeline metadata is missing. Please go back to the sink configuration step.");
      return;
    }

    // Check for untested connections
    const untested = [];
    
    if (sourceTestStatus === "created" || !sourceTestStatus || sourceTestStatus === "idle") {
      untested.push({
        type: "source",
        name: sourceConfig.name || SOURCE_LABELS[sourceType] || "Source",
        message: "Source connection has not been tested",
      });
    }

    effectiveSelectedSinks.forEach((sinkType) => {
      if (sinkType === "pubsub") {
        if (pubsubSink.testStatus === "created" || !pubsubSink.testStatus || pubsubSink.testStatus === "idle") {
          untested.push({
            type: "sink",
            name: pubsubSink.config.name || "Pub/Sub Sink",
            message: "Pub/Sub sink connection has not been tested",
          });
        }
      }
      if (sinkType === "bq") {
        if (bqSink.testStatus === "created" || !bqSink.testStatus || bqSink.testStatus === "idle") {
          untested.push({
            type: "sink",
            name: bqSink.config.name || "BigQuery Sink",
            message: "BigQuery sink connection has not been tested",
          });
        }
      }
    });

    // If there are untested connections, show modal
    if (untested.length > 0) {
      setUntestedConnections(untested);
      setShowValidationModal(true);
      return;
    }

    // Proceed with deployment
    await performDeployment();
  };

  const performDeployment = async () => {
    setDeploying(true);
    setDeploymentError("");
    setShowValidationModal(false);

    try {
      const isPersistedConnectorId = (connectorId) => Boolean(
        connectorId && !String(connectorId).startsWith("locked-existing-")
      );

      const validateLockedStreamingConnectors = async () => {
        if (sourceTestStatus === "created" && isPersistedConnectorId(sourceConfig.connector_id)) {
          await validateStreamingConnector(sourceConfig.connector_id);
          dispatch(setSourceTestStatus({ status: "success", message: "Validated during redeploy." }));
        }

        for (const sinkType of effectiveSelectedSinks) {
          const sinkState = sinkType === "pubsub" ? pubsubSink : bqSink;
          if (sinkState.testStatus !== "created" || !isPersistedConnectorId(sinkState.config.connector_id)) {
            continue;
          }
          await validateStreamingConnector(sinkState.config.connector_id);
          dispatch(setSinkTestStatus({
            sinkType,
            status: "success",
            message: "Validated during redeploy.",
          }));
        }
      };

      const buildStreamingDeploymentPayload = (deploymentId, envId) => {
        const resolvedQueueUrl = getResolvedQueueUrl(sourceConfig);
        const useBqProject = effectiveSelectedSinks.includes("bq");
        const projectId = pipelineMetadata.project_id
          || (useBqProject ? bqSink.config.bq_project_id : pubsubSink.config.gcp_project_id)
          || bqSink.config.bq_project_id
          || pubsubSink.config.gcp_project_id;
        const region = pipelineMetadata.region || pipelineMetadata.location || bqSink.config.location || "";
        const location = pipelineMetadata.location || pipelineMetadata.region || bqSink.config.location || region;

        if (!projectId) {
          throw new Error("GCP project is missing for this pipeline. Reopen edit from the dashboard and try again.");
        }

        return {
          deployment_id: deploymentId,
          env_id: envId,
          pipeline_id: pipelineMetadata.pipeline_id,
          pipeline_name: pipelineMetadata.pipeline_name
            || sourceConfig.name
            || pubsubSink.config.name
            || bqSink.config.name
            || `streaming-${deploymentId}`,
          project_id: projectId,
          region,
          location,
          aws_region: sourceConfig.region,
          aws_sqs_queue_url: resolvedQueueUrl,
          runtime_mode: dedupe.runtime_mode || "cloud_function",
          auth_method: sourceConfig.auth_method || "oidc",
          aws_oidc_role_arn: sourceConfig.aws_oidc_role_arn || "",
          ...(sourceConfig.auth_method === "access_key"
            ? {
              aws_access_key_id: sourceConfig.aws_access_key_id,
              aws_secret_access_key: sourceConfig.aws_secret_access_key,
            }
            : {}),
          pubsub_topic_name: effectiveSelectedSinks.includes("pubsub") ? pubsubSink.config.topic_id : null,
          pubsub_project_id: effectiveSelectedSinks.includes("pubsub") ? pubsubSink.config.gcp_project_id : null,
          bq_project_id: effectiveSelectedSinks.includes("bq") ? bqSink.config.bq_project_id : null,
          bq_dataset_id: effectiveSelectedSinks.includes("bq") ? bqSink.config.dataset_id : null,
          bq_table_id: effectiveSelectedSinks.includes("bq") ? bqSink.config.table_id : null,
          dedupe_policy: {
            event_id_path: eventIdPath,
            event_time_path: dedupe.event_time_path,
            dedupe_window_seconds: dedupe.dedupe_window_seconds ?? null,
            generate_event_id: true,
            event_id_strategy: "sha256",
          },
          ...(contract.loaded && contract.contract_id ? { contract_id: contract.contract_id } : {}),
          aws_token_signing_key: "",
          sql_user_password: "",
          created_by: localStorage.getItem(STORAGE_KEYS.AUTH_USER) || "ui",
        };
      };

      if (editMode) {
        const pipelineId = pipelineMetadata.pipeline_id;
        if (!pipelineId) {
          throw new Error("Pipeline metadata is missing. Return to the dashboard and try again.");
        }

        const patchPayload = {
          runtime_mode: dedupe.runtime_mode || "cloud_function",
          event_id_path: eventIdPath,
          dedupe_id_path: eventIdPath,
          event_time_path: dedupe.event_time_path || "",
          dedupe_window_seconds: dedupe.dedupe_window_seconds ?? 0,
          generate_event_id: true,
          event_id_strategy: "sha256",
          ...(contract.loaded && contract.contract_id ? { contract_id: contract.contract_id } : {}),
        };

        await validateLockedStreamingConnectors();
        await updatePipeline(pipelineId, patchPayload);

        let deploymentId = editDeploymentId;
        if (!deploymentId) {
          const envId = getCurrentEnvironmentId();
          const data = await getDeploymentsList({
            ...(envId ? { env_id: envId } : {}),
            pipeline_type: "streaming",
            limit: 100,
          });
          const match = (data?.deployments || []).find((deployment) => deployment.pipeline_id === pipelineId);
          deploymentId = match?.deployment_id || null;
        }

        let acceptedDeploymentId = deploymentId;
        if (!deploymentId) {
          const envId = pipelineMetadata.env_id || getCurrentEnvironmentId();
          if (!envId) {
            throw new Error("No environment selected");
          }
          const freshDeploymentId = `deploy-${Date.now().toString(36)}`;
          const payload = buildStreamingDeploymentPayload(freshDeploymentId, envId);
          const response = await deployPipeline(payload);
          acceptedDeploymentId = response?.deployment_id || freshDeploymentId;
          dispatch(addDeployment({
            id: acceptedDeploymentId,
            deployment_id: acceptedDeploymentId,
            pipeline_id: pipelineId,
            status: "RUNNING",
            stage: "INITIALIZING",
            started_at: new Date().toISOString(),
            logs: [],
          }));
          message.success("Pipeline update saved. Deployment started.");
        } else {
          const redeployResponse = await redeployPipeline(deploymentId);
          acceptedDeploymentId = redeployResponse?.deployment_id || deploymentId;
          message.success("Pipeline update saved. Redeploy started.");
        }

        navigate(`${ROUTES.DEPLOY}?mode=wizard&deployment_id=${encodeURIComponent(acceptedDeploymentId)}`);
        return;
      }

      const envId = getCurrentEnvironmentId();
      if (!envId) {
        throw new Error("No environment selected");
      }

      const deploymentId = `deploy-${Date.now().toString(36)}`;
      // Create deployment payload expected by POST /api/v1/deployments
      const payload = buildStreamingDeploymentPayload(deploymentId, envId);

      // Start deployment
      const response = await deployPipeline(payload);
      const acceptedDeploymentId = response.deployment_id || deploymentId;

      // Add to local deployments state
      dispatch(addDeployment({
        id: acceptedDeploymentId,
        deployment_id: acceptedDeploymentId,
        pipeline_id: pipelineMetadata.pipeline_id,
        status: "RUNNING",
        stage: "INITIALIZING",
        started_at: new Date().toISOString(),
        logs: [],
      }));

      message.success("Deployment started successfully!");

      // Navigate to deploy page to show progress
      navigate(`${ROUTES.DEPLOY}?mode=wizard&deployment_id=${encodeURIComponent(acceptedDeploymentId)}`);

    } catch (err) {
      const errorDetail = err.response?.data?.detail;
      let errorMessage = "Failed to start deployment";
      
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
      
      setDeploymentError(errorMessage);
      message.error(errorMessage);
    } finally {
      setDeploying(false);
    }
  };

  // Helper to render key-value pairs
  const renderField = (label, value) => (
    <div className="batch-review-kv">
      <div className="batch-review-label">{label}</div>
      <div className="batch-review-value" style={{ fontFamily: value && value.includes("/") ? "monospace" : "inherit" }}>
        {value || "—"}
      </div>
    </div>
  );

  const canDeploy = editMode
    ? Boolean(pipelineMetadata.pipeline_id && eventIdPath.length > 0 && contract.loaded)
    : effectiveSelectedSinks.length > 0 && sourceConfig.connector_id && pipelineMetadata.pipeline_id;

  return (
    <div className="batch-wizard">
      <PipelineStepBar currentStep="review" />

      <div className="batch-page-header">
        <h2 className="batch-page-title">📋 {editMode ? "Review Pipeline Edit" : "Review & Deploy"}</h2>
        <p className="batch-page-subtitle">
          {editMode
            ? "Review the existing stream pipeline. Source and sink settings are locked; processing settings can be changed."
            : "Review your pipeline configuration before deploying."}
        </p>
      </div>

      {pipelineMetadata.already_exists && (
        <div className="batch-status warning" style={{ marginBottom: 20 }}>
          <span style={{ fontSize: 18 }}>⚠</span>
          <div>
            <div style={{ fontWeight: 700, marginBottom: 4 }}>Existing pipeline configuration</div>
            <div style={{ fontSize: "0.85rem", opacity: 0.9 }}>
              {pipelineMetadata.message || "A pipeline already exists for this source and sink configuration. Deployment will update that pipeline."}
            </div>
          </div>
        </div>
      )}

      {/* Single Unified Container */}
      <div className="batch-card unified-review-card">
        
        {/* Pipeline Summary Section */}
        <div className="unified-review-summary">
          <div className="unified-review-summary-label">
            PIPELINE SUMMARY
          </div>
          <div className="unified-review-summary-content">
            <div className="unified-review-source-info">
              <span className="unified-review-source-icon">📦</span>
              <span className="unified-review-source-label">
                {SOURCE_LABELS[sourceType] || sourceType}
              </span>
              <span className="unified-review-source-region">
                {sourceConfig.region}
              </span>
            </div>
            <div className="unified-review-arrow">→</div>
            <div className="unified-review-sinks">
              {effectiveSelectedSinks.map((sinkType, idx) => (
                <div key={sinkType} className="unified-review-sink-item">
                  {idx > 0 && <span className="unified-review-sink-separator">+</span>}
                  <div className="unified-review-sink-content">
                    <span className="unified-review-sink-icon">{sinkType === "pubsub" ? "📨" : "📊"}</span>
                    <span className="unified-review-sink-label">
                      {SINK_LABELS[sinkType]}
                    </span>
                    {sinkType === "pubsub" && pubsubSink.config.topic_id && (
                      <span className="unified-review-sink-detail">
                        {pubsubSink.config.topic_id}
                      </span>
                    )}
                    {sinkType === "bq" && bqSink.config.dataset_id && (
                      <span className="unified-review-sink-detail">
                        {bqSink.config.dataset_id}.{bqSink.config.table_id}
                      </span>
                    )}
                  </div>
                </div>
              ))}
            </div>
          </div>
        </div>

        {/* Source Section */}
        <div className="unified-review-section">
          <div className="unified-review-section-header">
            <div className="unified-review-section-title">
              <span className="unified-review-section-icon">🟠</span>
              SOURCE
            </div>
            <div className="unified-review-section-badges">
              {sourceTestStatus === "success" && (
                <span className="batch-tag green">
                  <svg width="12" height="12" viewBox="0 0 16 16" fill="none">
                    <path d="M3 8l3.5 3.5L13 4" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round"/>
                  </svg>
                  Validated
                </span>
              )}
              {sourceTestStatus === "created" && (
                <span className="batch-tag yellow">
                  <span>⚠</span>
                  Not Tested
                </span>
              )}
            </div>
            {!editLockedSections && (
              <AppButton
                onClick={() => handleEdit("source")}
                variant="secondary"
                size="small"
              >
                Edit
              </AppButton>
            )}
          </div>
          <div className="batch-review-grid">
            {renderField("Source Type", SOURCE_LABELS[sourceType] || sourceType)}
            {renderField("Connection Method", sourceConfig.auth_method === "oidc" ? "OIDC Auth" : "Access Key Auth")}
            {renderField("Logical Name", sourceConfig.name)}
            {renderField("Region", sourceConfig.region)}
            {getResolvedQueueUrl(sourceConfig) && renderField("Queue URL", getResolvedQueueUrl(sourceConfig))}
          </div>
        </div>

        {/* Sink Section */}
        <div className="unified-review-section">
          <div className="unified-review-section-header">
            <div className="unified-review-section-title">
              <span className="unified-review-section-icon">🎯</span>
              SINK
            </div>
            <div className="unified-review-section-badges">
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
                    <span className="batch-tag green">
                      <svg width="12" height="12" viewBox="0 0 16 16" fill="none">
                        <path d="M3 8l3.5 3.5L13 4" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" strokeLinejoin="round"/>
                      </svg>
                      Validated
                    </span>
                  );
                } else if (someCreated) {
                  return (
                    <span className="batch-tag yellow">
                      <span>⚠</span>
                      Not Tested
                    </span>
                  );
                }
                return null;
              })()}
            </div>
            {!editLockedSections && (
              <AppButton
                onClick={() => handleEdit("sink")}
                variant="secondary"
                size="small"
              >
                Edit
              </AppButton>
            )}
          </div>
          
          {/* Pub/Sub Sink */}
          {effectiveSelectedSinks.includes("pubsub") && (
            <div className="unified-review-subsection">
              <div className="unified-review-subsection-title">
                📨 Pub/Sub Sink
              </div>
              <div className="batch-review-grid">
                {renderField("Logical Name", pubsubSink.config.name)}
                {renderField("Pub/Sub Topic", `projects/${pubsubSink.config.gcp_project_id}/topics/${pubsubSink.config.topic_id}`)}
              </div>
            </div>
          )}
          
          {/* Divider between sinks */}
          {effectiveSelectedSinks.includes("pubsub") && effectiveSelectedSinks.includes("bq") && (
            <div className="unified-review-divider" />
          )}
          
          {/* BigQuery Sink */}
          {effectiveSelectedSinks.includes("bq") && (
            <div className="unified-review-subsection">
              <div className="unified-review-subsection-title">
                📊 BigQuery Sink
              </div>
              <div className="batch-review-grid">
                {renderField("Logical Name", bqSink.config.name)}
                {renderField("BQ Project ID", bqSink.config.bq_project_id)}
                {renderField("Dataset ID", bqSink.config.dataset_id)}
                {renderField("Table ID", bqSink.config.table_id)}
                {renderField("Flatten Payload", bqSink.config.transformations?.apply_flattening ? "Enabled" : "Disabled")}
              </div>
            </div>
          )}
          
          {effectiveSelectedSinks.length === 0 && (
            <div className="unified-review-empty">
              No sinks configured
            </div>
          )}
        </div>

        {/* Processing Section */}
        <div className="unified-review-section unified-review-section-last">
          <div className="unified-review-section-header">
            <div className="unified-review-section-title">
              <span className="unified-review-section-icon">📄</span>
              PROCESSING
            </div>
            <AppButton
              onClick={() => handleEdit("contract")}
              variant="secondary"
              size="small"
            >
              Edit
            </AppButton>
          </div>
          <div className="batch-review-grid">
            {renderField("Service Contract", contract.service_name ? `${contract.service_name} v${contract.schema_version}` : "—")}
            {renderField("Runtime Mode", dedupe.runtime_mode === "dataflow" ? "Dataflow" : "Cloud Function")}
            {renderField("Dedupe Window", dedupe.dedupe_window_seconds ? `${dedupe.dedupe_window_seconds} seconds` : "—")}
            {renderField("Unique ID Combinations", eventIdPath.length > 0 ? eventIdPath.join(", ") : "—")}
            {renderField("Event Time Path", dedupe.event_time_path)}
          </div>
        </div>
      </div>

      {/* Navigation */}
      <div className="batch-actions">
        <AppButton variant="ghost" onClick={handleBack} disabled={deploying}>
          {editMode ? "← Dashboard" : "← Back"}
        </AppButton>
        <AppButton
          variant="primary"
          onClick={handleDeploy}
          disabled={!canDeploy || deploying}
          className="unified-review-deploy-button"
        >
          {deploying ? (editMode ? "Redeploying..." : "Deploying...") : (editMode ? "Save & Redeploy" : "🚀 Deploy with Terraform")}
        </AppButton>
      </div>

      {deploymentError && (
        <div className="batch-status error" style={{ marginTop: 20 }}>
          <span style={{ fontSize: 18 }}>⚠</span>
          <div>
            <div style={{ fontWeight: 700, marginBottom: 4 }}>
              Deployment Failed
            </div>
            <div style={{ fontSize: "0.85rem", opacity: 0.9 }}>
              {deploymentError}
            </div>
          </div>
        </div>
      )}

      {!canDeploy && !deploying && (
        <p className="pipeline-action-hint" style={{ textAlign: "center", marginTop: 16 }}>
          {editMode && !contract.loaded && "Please select a service contract before redeploying."}
          {editMode && contract.loaded && eventIdPath.length === 0 && "Please select at least one Unique ID field before redeploying."}
          {!editMode && !sourceConfig.connector_id && "Please configure a source before deploying."}
          {sourceConfig.connector_id && effectiveSelectedSinks.length === 0 && "Please configure at least one sink before deploying."}
          {sourceConfig.connector_id && effectiveSelectedSinks.length > 0 && !pipelineMetadata.pipeline_id && "Pipeline metadata is missing. Please go back to sink configuration."}
        </p>
      )}

      {canDeploy && (sourceTestStatus === "created" || effectiveSelectedSinks.some(s => {
        if (s === "pubsub") return pubsubSink.testStatus === "created";
        if (s === "bq") return bqSink.testStatus === "created";
        return false;
      })) && (
        <p className="pipeline-action-hint" style={{ textAlign: "center", marginTop: 16 }}>
          💡 You can deploy without testing. Connections will be validated during deployment.
        </p>
      )}

      {/* Validation Warning Modal */}
      <Modal
        open={showValidationModal}
        onCancel={() => setShowValidationModal(false)}
        footer={null}
        width={600}
        centered
        className="unified-review-modal"
      >
        <div className="unified-review-modal-content">
          <div className="unified-review-modal-header">
            <div className="unified-review-modal-icon">
              ⚠️
            </div>
            <div>
              <h3 className="unified-review-modal-title">
                Connections Not Validated
              </h3>
              <p className="unified-review-modal-subtitle">
                The following connections have not been tested:
              </p>
            </div>
          </div>

          <div className="unified-review-modal-warnings">
            {untestedConnections.map((conn, idx) => (
              <div
                key={idx}
                className="unified-review-modal-warning-item"
              >
                <div className="unified-review-modal-warning-content">
                  <span className="unified-review-modal-warning-emoji">⚠️</span>
                  <div className="unified-review-modal-warning-text">
                    <div className="unified-review-modal-warning-message">
                      {conn.message}
                    </div>
                    <div className="unified-review-modal-warning-detail">
                      The connection will be validated during deployment
                    </div>
                  </div>
                </div>
              </div>
            ))}
          </div>

          <div className="unified-review-modal-info">
            <div className="unified-review-modal-info-content">
              <span className="unified-review-modal-info-emoji">💡</span>
              <div className="unified-review-modal-info-text">
                You can proceed with deployment, but the connections will be validated during the deployment process. 
                If validation fails, the deployment will be rolled back.
              </div>
            </div>
          </div>

          <div className="unified-review-modal-actions">
            <AppButton
              variant="secondary"
              onClick={() => setShowValidationModal(false)}
              className="unified-review-modal-action-button"
            >
              Go Back & Test
            </AppButton>
            <AppButton
              variant="primary"
              onClick={performDeployment}
              disabled={deploying}
              className="unified-review-modal-action-button"
            >
              {deploying ? "Deploying..." : "Proceed Anyway"}
            </AppButton>
          </div>
        </div>
      </Modal>
    </div>
  );
};

export default UnifiedReviewPage;
