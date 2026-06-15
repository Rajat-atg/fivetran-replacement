import { createAsyncThunk } from "@reduxjs/toolkit";
import { API_ENDPOINTS } from "../../../utils/constants";
import { getCurrentEnvironmentId } from "../../../utils/environmentUtils";
import { getBatchDashboard } from "../../../services/batchApi";
import {
  getDashboardActivity,
  getDashboardSummary,
  getPipelineHealth,
  getStreamingDashboardData,
} from "../../../services/dashboardApi";

/**
 * Fetch stream pipelines (deployments) and stats
 */
export const fetchDashboardSummary = createAsyncThunk(
  "dashboard/fetchDashboardSummary",
  async (envId = null, { rejectWithValue }) => {
    try {
      return await getDashboardSummary(envId);
    } catch (error) {
      return rejectWithValue(error.message || "Failed to load dashboard summary");
    }
  }
);

export const fetchDashboardActivity = createAsyncThunk(
  "dashboard/fetchDashboardActivity",
  async ({ envId = null, limit = 25, pipelineType = null } = {}, { rejectWithValue }) => {
    try {
      return await getDashboardActivity(envId, limit, pipelineType);
    } catch (error) {
      return rejectWithValue(error.message || "Failed to load dashboard activity");
    }
  }
);

export const fetchSelectedPipelineHealth = createAsyncThunk(
  "dashboard/fetchSelectedPipelineHealth",
  async (pipelineId, { rejectWithValue }) => {
    try {
      return await getPipelineHealth(pipelineId);
    } catch (error) {
      return rejectWithValue(error.message || "Failed to load pipeline health");
    }
  }
);

export const fetchStreamPipelines = createAsyncThunk(
  "dashboard/fetchStreamPipelines",
  async (envId = null, { rejectWithValue }) => {
    try {
      return await getStreamingDashboardData(envId);
    } catch (error) {
      return rejectWithValue(
        error?.response?.data?.detail || error.message || "Failed to load stream pipelines"
      );
    }
  }
);

/**
 * Fetch batch dashboard data (connections + jobs + configured tables).
 */
export const fetchBatchPipelines = createAsyncThunk(
  "dashboard/fetchBatchPipelines",
  async (envId = null, { rejectWithValue }) => {
    try {
      return await getBatchDashboard(envId);
    } catch (error) {
      return rejectWithValue(
        error?.response?.data?.detail || error.message || "Failed to load batch pipelines"
      );
    }
  }
);
