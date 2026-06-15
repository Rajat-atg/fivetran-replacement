import { useCallback } from "react";
import { useDispatch } from "react-redux";
import { useNavigate } from "react-router-dom";
import { message } from "antd";
import { fetchBatchPipelines } from "@/features/dashboard/store";
import {
  generateDags,
  refreshBatchTableSchema,
  triggerBatchConnection,
  triggerBatchTable,
} from "@/services/batchApi";
import {
  startConnectionTableEdit,
  setSelectedDestination,
} from "@/features/batch/batchPipelineSlice";
import { STORAGE_KEYS } from "@/utils/constants";
import { extractApiError, buildDestinationPayload } from "@/utils/helpers";
import useActionLoading from "./useActionLoading";

const useBatchPipelineActions = ({ selectedEnvironmentId }) => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  const { actionLoading, startLoading, stopLoading } = useActionLoading();

  const handleNavigateToBatchEdit = useCallback((connector, destination) => {
    const connectionId = connector.connection_id || connector.id;
    if (!connectionId) return;
    
    if (Number(connector.tables || 0) <= 0 || Number(connector.activeJobs || 0) <= 0) {
      const action = destination?.includes("tables") ? "editing tables" : "editing columns or DQ rules";
      message.info(`Create batch metadata for this connection before ${action} from the dashboard.`);
      return;
    }

    localStorage.setItem(STORAGE_KEYS.BATCH_CONNECTION_ID, connectionId);
    dispatch(startConnectionTableEdit(connector));
    if (connector.destination_id) {
      dispatch(setSelectedDestination(buildDestinationPayload(connector)));
    }
    navigate(destination);
  }, [dispatch, navigate]);

  const handleTriggerConnectionLoad = useCallback(async (connector, loadType = "full") => {
    const connectionId = connector.connection_id || connector.id;
    if (!connectionId) return;
    
    if (Number(connector.tables || 0) <= 0 || Number(connector.activeJobs || 0) <= 0) {
      message.info("Loads can be triggered after batch job, table, and column metadata exists.");
      return;
    }

    const normalizedLoadType = loadType === "incremental" ? "incremental" : "full";
    startLoading(`trigger-connection:${connectionId}:${normalizedLoadType}`);
    try {
      const result = await triggerBatchConnection(connectionId, {
        load_type: normalizedLoadType,
        triggered_by: "ui",
      });
      const count = result?.triggered?.length || result?.results?.length || 0;
      const label = normalizedLoadType === "full" ? "Full" : "Incremental";
      message.success(
        count > 0
          ? `Triggered ${count} ${label.toLowerCase()} table load${count === 1 ? "" : "s"}.`
          : `${label} load trigger submitted.`
      );
      dispatch(fetchBatchPipelines(selectedEnvironmentId));
    } catch (error) {
      message.error(extractApiError(error, `Failed to trigger ${normalizedLoadType} load.`));
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, dispatch, selectedEnvironmentId]);

  const handleRedeployBatchDag = useCallback(async (job) => {
    const dagId = job?.dagId;
    if (!dagId) {
      message.error("Missing DAG id for this batch job.");
      return;
    }

    const loadingKey = `redeploy:${job.jobId || dagId}`;
    startLoading(loadingKey);
    try {
      const result = await generateDags({ dag_id: dagId, deploy: true });
      const deployedCount = result?.dag_ids?.length || 0;
      message.success(
        deployedCount > 0
          ? `Redeployed ${deployedCount} DAG${deployedCount === 1 ? "" : "s"}.`
          : "DAG redeploy completed."
      );
      dispatch(fetchBatchPipelines(selectedEnvironmentId));
    } catch (error) {
      message.error(extractApiError(error, "Failed to redeploy DAG."));
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, dispatch, selectedEnvironmentId]);

  const handleTriggerBatchTable = useCallback(async (table, loadType = "full") => {
    const tableConfigId = table?.tableConfigId || table?.table_config_id;
    if (!tableConfigId) {
      message.error("Missing table config id for this table.");
      return;
    }

    const normalizedLoadType = loadType === "incremental" ? "incremental" : "full";
    startLoading(`trigger:${tableConfigId}:${normalizedLoadType}`);
    try {
      const result = await triggerBatchTable(tableConfigId, {
        load_type: normalizedLoadType,
        triggered_by: "ui",
      });
      message.success(
        result?.dag_run_id
          ? `Triggered ${result.dag_run_id}`
          : `${normalizedLoadType === "full" ? "Full" : "Incremental"} load triggered.`
      );
      dispatch(fetchBatchPipelines(selectedEnvironmentId));
    } catch (error) {
      message.error(extractApiError(error, "Failed to trigger full load."));
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, dispatch, selectedEnvironmentId]);

  const handleRefreshBatchTableSchema = useCallback(async (table) => {
    const tableConfigId = table?.tableConfigId || table?.table_config_id;
    if (!tableConfigId) {
      message.error("Missing table config id for this table.");
      return;
    }

    startLoading(`refresh-schema:${tableConfigId}`);
    try {
      const result = await refreshBatchTableSchema(tableConfigId);
      const changed =
        (result?.added?.length || 0) +
        (result?.removed?.length || 0) +
        (result?.type_changed?.length || 0);
      message.success(
        changed > 0
          ? `Schema refreshed with ${changed} change${changed === 1 ? "" : "s"}.`
          : "Schema is already current."
      );
      dispatch(fetchBatchPipelines(selectedEnvironmentId));
    } catch (error) {
      message.error(extractApiError(error, "Failed to refresh schema."));
    } finally {
      stopLoading();
    }
  }, [startLoading, stopLoading, dispatch, selectedEnvironmentId]);

  return {
    actionLoading,
    handleNavigateToBatchEdit,
    handleTriggerConnectionLoad,
    handleRedeployBatchDag,
    handleTriggerBatchTable,
    handleRefreshBatchTableSchema,
  };
};

export default useBatchPipelineActions;
