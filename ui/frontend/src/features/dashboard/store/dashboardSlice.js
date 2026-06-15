import { createSlice } from "@reduxjs/toolkit";
import {
  fetchBatchPipelines,
  fetchDashboardActivity,
  fetchDashboardSummary,
  fetchSelectedPipelineHealth,
  fetchStreamPipelines,
} from "./dashboardThunks";

const initialState = {
  streamPipelines: [],
  streamSources: [],
  streamSinks: [],
  streamStats: null,
  batchPipelines: {}, // { connectors: [], jobs: [] }
  summary: null,
  activity: [],
  selectedPipelineHealth: null,
  loading: false,
  loadingSummary: false,
  loadingActivity: false,
  loadingHealth: false,
  error: null,
  summaryError: null,
  activityError: null,
  healthError: null,
};

const dashboardSlice = createSlice({
  name: "dashboard",
  initialState,
  reducers: {
    clearError(state) {
      state.error = null;
      state.summaryError = null;
      state.activityError = null;
      state.healthError = null;
    },
    clearSelectedPipelineHealth(state) {
      state.selectedPipelineHealth = null;
      state.healthError = null;
      state.loadingHealth = false;
    },
    clearDashboard(state) {
      state.streamPipelines = [];
      state.streamSources = [];
      state.streamSinks = [];
      state.streamStats = null;
      state.batchPipelines = {};
      state.summary = null;
      state.activity = [];
      state.selectedPipelineHealth = null;
      state.loading = false;
      state.loadingSummary = false;
      state.loadingActivity = false;
      state.loadingHealth = false;
      state.error = null;
      state.summaryError = null;
      state.activityError = null;
      state.healthError = null;
    },
  },
  extraReducers: (builder) => {
    // ── fetchDashboardSummary ───────────────────────────────
    builder
      .addCase(fetchDashboardSummary.pending, (state) => {
        state.loadingSummary = true;
        state.summaryError = null;
      })
      .addCase(fetchDashboardSummary.fulfilled, (state, action) => {
        state.loadingSummary = false;
        state.summary = action.payload;
      })
      .addCase(fetchDashboardSummary.rejected, (state, action) => {
        state.loadingSummary = false;
        state.summaryError = action.payload;
      });

    // ── fetchDashboardActivity ──────────────────────────────
    builder
      .addCase(fetchDashboardActivity.pending, (state) => {
        state.loadingActivity = true;
        state.activityError = null;
      })
      .addCase(fetchDashboardActivity.fulfilled, (state, action) => {
        state.loadingActivity = false;
        state.activity = action.payload;
      })
      .addCase(fetchDashboardActivity.rejected, (state, action) => {
        state.loadingActivity = false;
        state.activityError = action.payload;
      });

    // ── fetchSelectedPipelineHealth ─────────────────────────
    builder
      .addCase(fetchSelectedPipelineHealth.pending, (state) => {
        state.loadingHealth = true;
        state.healthError = null;
      })
      .addCase(fetchSelectedPipelineHealth.fulfilled, (state, action) => {
        state.loadingHealth = false;
        state.selectedPipelineHealth = action.payload;
      })
      .addCase(fetchSelectedPipelineHealth.rejected, (state, action) => {
        state.loadingHealth = false;
        state.healthError = action.payload;
      });

    // ── fetchStreamPipelines ──────────────────────────────────
    builder
      .addCase(fetchStreamPipelines.pending, (state) => {
        state.loading = true;
        state.error = null;
      })
      .addCase(fetchStreamPipelines.fulfilled, (state, action) => {
        state.loading = false;
        state.streamPipelines = action.payload.pipelines;
        state.streamSources = action.payload.sources || [];
        state.streamSinks = action.payload.sinks || [];
        state.streamStats = action.payload.stats;
      })
      .addCase(fetchStreamPipelines.rejected, (state, action) => {
        state.loading = false;
        state.error = action.payload;
      });

    // ── fetchBatchPipelines ───────────────────────────────────
    builder
      .addCase(fetchBatchPipelines.pending, (state) => {
        state.loading = true;
        state.error = null;
      })
      .addCase(fetchBatchPipelines.fulfilled, (state, action) => {
        state.loading = false;
        state.batchPipelines = action.payload;
      })
      .addCase(fetchBatchPipelines.rejected, (state, action) => {
        state.loading = false;
        state.error = action.payload;
      });
  },
});

export const { clearError, clearDashboard, clearSelectedPipelineHealth } = dashboardSlice.actions;
export default dashboardSlice.reducer;
