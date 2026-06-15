import { useEffect } from "react";
import { useDispatch } from "react-redux";
import {
  fetchDashboardSummary,
  fetchDashboardActivity,
  fetchStreamPipelines,
  fetchBatchPipelines,
  clearDashboard,
} from "@/features/dashboard/store";

const useDashboardData = ({ activeTab, selectedEnvironmentId }) => {
  const dispatch = useDispatch();

  // Fetch summary on mount and when environment changes
  useEffect(() => {
    dispatch(fetchDashboardSummary(selectedEnvironmentId));
  }, [dispatch, selectedEnvironmentId]);

  // Fetch activity when tab or environment changes
  useEffect(() => {
    dispatch(fetchDashboardActivity({
      envId: selectedEnvironmentId,
      limit: 25,
      pipelineType: activeTab === "batch" ? "batch" : "streaming",
    }));
  }, [activeTab, dispatch, selectedEnvironmentId]);

  // Fetch pipelines when tab changes
  useEffect(() => {
    if (activeTab === "stream") {
      dispatch(fetchStreamPipelines(selectedEnvironmentId));
    } else {
      dispatch(fetchBatchPipelines(selectedEnvironmentId));
    }
  }, [activeTab, dispatch, selectedEnvironmentId]);

  // Cleanup on unmount
  useEffect(() => {
    return () => dispatch(clearDashboard());
  }, [dispatch]);
};

export default useDashboardData;
