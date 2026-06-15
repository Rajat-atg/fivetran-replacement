import { useCallback } from "react";
import { useDispatch } from "react-redux";
import { useNavigate } from "react-router-dom";
import { message, Modal } from "antd";
import {
  fetchStreamPipelines,
  fetchDashboardSummary,
  fetchDashboardActivity,
  fetchSelectedPipelineHealth,
  clearSelectedPipelineHealth,
} from "@/features/dashboard/store";
import {
  controlPipelineRuntime,
  destroyPipeline,
  waitForDeploymentStatus,
  resolveStreamingDeploymentId,
  redeployPipeline,
} from "@/services/dashboardApi";
import { fetchStreamingPipelineForEdit } from "@/services/streamingApi";
import {
  enterStreamingPipelineEdit,
  resetPipeline,
} from "@/features/pipeline/pipelineSlice";
import { ROUTES } from "@/utils/constants";
import { resolvePipelineId, extractApiError } from "@/utils/helpers";
import useActionLoading from "./useActionLoading";

const useStreamingPipelineActions = ({ selectedEnvironmentId, onPipelineUpdated }) => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const { actionLoading, startLoading, stopLoading } = useActionLoading();

  const resolveDeploymentId = useCallback(async (pipeline) => {
    const directDeploymentId =
      pipeline?.deployment_id ||
      pipeline?.latest_deployment_id ||
      pipeline?.last_deployment_id;
    if (directDeploymentId) return directDeploymentId;

    const pipelineId = resolvePipelineId(pipeline);
    return await resolveStreamingDeploymentId(pipelineId, selectedEnvironmentId);
  }, [selectedEnvironmentId]);

  const refreshViews = useCallback(async (pipelineId) => {
    const [refreshed] = await Promise.all([
      dispatch(fetchStreamPipelines(selectedEnvironmentId)).unwrap(),
      dispatch(fetchDashboardSummary(selectedEnvironmentId)),
      dispatch(fetchDashboardActivity({
        envId: selectedEnvironmentId,
        limit: 25,
        pipelineType: "streaming",
      })),
      dispatch(fetchSelectedPipelineHealth(pipelineId)),
    ]);

    const updated = (refreshed?.pipelines || []).find((p) => (
      (p.pipeline_id || p.deployment_id || p.id) === pipelineId
    ));
    if (updated) onPipelineUpdated?.(updated);
  }, [dispatch, selectedEnvironmentId, onPipelineUpdated]);

  const handleRedeployStreamingPipeline = useCallback(async (pipeline) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    startLoading(`redeploy:${pipelineId}`);
    try {
      const deploymentId = await resolveDeploymentId(pipeline);
      if (!deploymentId) {
        throw new Error("No deployment record was found for this stream pipeline.");
      }

      await redeployPipeline(deploymentId);
      message.success("Redeploy started.");
      navigate(`${ROUTES.DEPLOY}?mode=wizard&deployment_id=${encodeURIComponent(deploymentId)}`);
      await refreshViews(pipelineId);
    } catch (error) {
      message.error(extractApiError(error, "Failed to redeploy stream pipeline."));
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, refreshViews, navigate, resolveDeploymentId]);

  const handleDestroyStreamingPipeline = useCallback(async (pipeline) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    const pipelineName = pipeline?.name || pipelineId;
    Modal.confirm({
      title: `Destroy pipeline "${pipelineName}"?`,
      content: "This will delete its cloud runtime resources. Metadata is kept for separate cleanup.",
      okText: "Destroy",
      okType: "danger",
      cancelText: "Cancel",
      onOk: async () => {
        startLoading(`destroy:${pipelineId}`);
        try {
          await destroyPipeline(pipelineId);
          message.success("Pipeline destroy completed.");
          dispatch(clearSelectedPipelineHealth());
          onPipelineUpdated?.(null);
          await Promise.all([
            dispatch(fetchStreamPipelines(selectedEnvironmentId)).unwrap(),
            dispatch(fetchDashboardSummary(selectedEnvironmentId)),
            dispatch(fetchDashboardActivity({
              envId: selectedEnvironmentId,
              limit: 25,
              pipelineType: "streaming",
            })),
          ]);
        } catch (error) {
          message.error(extractApiError(error, "Failed to destroy stream pipeline."));
        } finally {
          stopLoading();
        }
      },
    });
  }, [startLoading, stopLoading, dispatch, selectedEnvironmentId, onPipelineUpdated]);

  const handleStreamingRuntimeAction = useCallback(async (pipeline, action) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    startLoading(`${action}:${pipelineId}`);
    try {
      const result = await controlPipelineRuntime(pipelineId, action);
      if (action === "resume") {
        if (result?.deployment_id) {
          message.loading({
            key: `runtime:${pipelineId}`,
            content: result?.message || "Resume deployment started.",
            duration: 0,
          });
          const finalStatus = await waitForDeploymentStatus(result.deployment_id, {
            onStatus: (status) => {
              const stage = status?.stage || status?.details?.stage;
              if (stage) {
                message.loading({
                  key: `runtime:${pipelineId}`,
                  content: `Resume deployment ${stage.toLowerCase().replaceAll("_", " ")}...`,
                  duration: 0,
                });
              }
            },
          });
          const normalizedStatus = String(finalStatus?.status || "").toUpperCase();
          if (normalizedStatus === "SUCCEEDED") {
            message.success({
              key: `runtime:${pipelineId}`,
              content: "Pipeline resume completed.",
            });
          } else {
            const details = finalStatus?.details || {};
            throw new Error(details.error || finalStatus?.error_message || "Resume deployment failed.");
          }
        } else {
          message.success(result?.message || "Pipeline resume completed.");
        }
      } else {
        message.success("Pipeline pause completed.");
      }
      await refreshViews(pipelineId);
    } catch (error) {
      if (action === "resume") message.destroy(`runtime:${pipelineId}`);
      const errorMsg = error?.response?.data?.detail?.message || extractApiError(error, `Failed to ${action} stream pipeline.`);
      message.error(errorMsg);
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, refreshViews]);

  const handleEditStreamingPipeline = useCallback(async (pipeline) => {
    const pipelineId = resolvePipelineId(pipeline);
    if (!pipelineId) {
      message.error("Missing pipeline id for this stream pipeline.");
      return;
    }

    startLoading(`edit:${pipelineId}`);
    try {
      const { detail, contractResult } = await fetchStreamingPipelineForEdit(pipelineId);

      const deploymentId =
        detail?.deployment_id ||
        pipeline?.deployment_id ||
        pipeline?.latest_deployment_id ||
        pipeline?.last_deployment_id ||
        (await resolveDeploymentId(pipeline));

      const sourceConfig = detail?.config?.source || {};
      const policy = detail?.config?.policy || {};
      const sinkRows = Array.isArray(detail?.config?.sinks) ? detail.config.sinks : [];
      const sinks = {};
      const selectedSinks = [];

      sinkRows.forEach((row) => {
        const sinkType = String(row?.sink_type || "").toLowerCase();
        const cfg = row?.sink_config || {};
        if (sinkType === "pubsub") {
          sinks.pubsub = {
            connector_id: row?.connector_id || cfg.connector_id || "",
            name: cfg.name || "Pub/Sub Sink",
            gcp_project_id: cfg.project_id || "",
            topic_id: cfg.topic || cfg.topic_id || "",
            is_validated: Boolean(row?.is_validated || cfg.is_validated),
          };
          selectedSinks.push("pubsub");
        } else if (sinkType === "bigquery" || sinkType === "bigquery_storage_write") {
          sinks.bq = {
            connector_id: row?.connector_id || cfg.connector_id || "",
            name: cfg.name || "BigQuery Sink",
            bq_project_id: cfg.project_id || "",
            dataset_id: cfg.dataset_id || "",
            table_id: cfg.table_id || "",
            location: detail?.location || detail?.region || "",
            transformations: row?.transformations || cfg.transformations || { apply_flattening: false },
            is_validated: Boolean(row?.is_validated || cfg.is_validated),
          };
          selectedSinks.push("bq");
        }
      });

      dispatch(resetPipeline());
      dispatch(enterStreamingPipelineEdit({
        deploymentId,
        pipelineMetadata: {
          pipeline_id: detail?.pipeline_id || pipelineId,
          pipeline_name: detail?.name || pipeline?.name || "",
          env_id: detail?.env_id || selectedEnvironmentId || "",
          project_id: detail?.project_id || "",
          region: detail?.region || detail?.location || "",
          location: detail?.location || detail?.region || "",
        },
        source: {
          connector_id: sourceConfig.connector_id || pipeline?.source_connector_id || "",
          name: sourceConfig.name || pipeline?.source_name || "SQS Source",
          auth_method: sourceConfig.auth_method || "oidc",
          aws_oidc_role_arn: sourceConfig.aws_oidc_role_arn || "",
          region: detail?.aws_region || sourceConfig.aws_region || "",
          queue_url: detail?.aws_sqs_queue_url || sourceConfig.queue_url || "",
          use_queue_url: true,
          is_validated: Boolean(sourceConfig.is_validated),
        },
        sinks,
        selectedSinks,
        contract: contractResult?.status === 200 && contractResult?.data?.contract_id
          ? {
            contract_id: contractResult.data.contract_id,
            service_name: contractResult.data.service_name,
            schema_version: contractResult.data.schema_version || contractResult.data.version || "1.0.0",
            schema: contractResult.data.contract_schema || contractResult.data.schema,
          }
          : null,
        dedupe: {
          event_id_path: Array.isArray(policy.event_id_path)
            ? policy.event_id_path
            : policy.event_id_path
              ? [policy.event_id_path]
              : [],
          dedupe_id_path: Array.isArray(policy.event_id_path)
            ? policy.event_id_path
            : policy.event_id_path
              ? [policy.event_id_path]
              : [],
          event_time_path: policy.event_time_path || "",
          dedupe_window_seconds: policy.dedupe_window_seconds ?? null,
          runtime_mode: detail?.runtime_mode || "cloud_function",
        },
      }));

      onPipelineUpdated?.(null);
      navigate(`${ROUTES.REVIEW}?mode=edit&pipeline_id=${encodeURIComponent(pipelineId)}`);
    } catch (error) {
      message.error(extractApiError(error, "Failed to load stream pipeline for edit."));
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, dispatch, navigate, selectedEnvironmentId, onPipelineUpdated, resolveDeploymentId]);

  return {
    actionLoading,
    handleRedeployStreamingPipeline,
    handleDestroyStreamingPipeline,
    handleStreamingRuntimeAction,
    handleEditStreamingPipeline,
  };
};

export default useStreamingPipelineActions;
