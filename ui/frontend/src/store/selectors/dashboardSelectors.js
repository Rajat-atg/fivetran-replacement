// ── Dashboard Selectors ────────────────────────────────────────

// Loading states
export const selectDashboardLoading         = (s) => s.dashboard.loading;
export const selectDashboardLoadingSummary  = (s) => s.dashboard.loadingSummary;
export const selectDashboardLoadingActivity = (s) => s.dashboard.loadingActivity;
export const selectDashboardLoadingHealth   = (s) => s.dashboard.loadingHealth;

// Stream pipeline data
export const selectStreamPipelines = (s) => s.dashboard.streamPipelines;
export const selectStreamSources   = (s) => s.dashboard.streamSources;
export const selectStreamSinks     = (s) => s.dashboard.streamSinks;
export const selectStreamStats     = (s) => s.dashboard.streamStats;

// Batch pipeline data
export const selectBatchPipelines = (s) => s.dashboard.batchPipelines;

// Dashboard summary and activity
export const selectDashboardSummary  = (s) => s.dashboard.summary;
export const selectDashboardActivity = (s) => s.dashboard.activity;

// Pipeline health
export const selectSelectedPipelineHealth = (s) => s.dashboard.selectedPipelineHealth;

// Error states
export const selectDashboardError  = (s) => s.dashboard.error;
export const selectSummaryError    = (s) => s.dashboard.summaryError;
export const selectActivityError   = (s) => s.dashboard.activityError;
export const selectHealthError     = (s) => s.dashboard.healthError;
