// ── Pipeline Selectors ─────────────────────────────────────────

// Navigation and edit mode
export const selectPipelineStep        = (s) => s.pipeline.currentStep;
export const selectEditMode            = (s) => s.pipeline.editMode;
export const selectEditDeploymentId    = (s) => s.pipeline.editDeploymentId;
export const selectEditBucketName      = (s) => s.pipeline.editBucketName;
export const selectEditLockedSections  = (s) => s.pipeline.editLockedSections;

// Source configuration
export const selectSourceType       = (s) => s.pipeline.sourceType;
export const selectSourceConfig     = (s) => s.pipeline.sourceConfig;
export const selectSourceTestStatus = (s) => s.pipeline.sourceTestStatus;
export const selectSourceTestMsg    = (s) => s.pipeline.sourceTestMessage;

// Sink configuration
export const selectSinks           = (s) => s.pipeline.sinks;
export const selectPubSubSink      = (s) => s.pipeline.sinks.pubsub;
export const selectBqSink          = (s) => s.pipeline.sinks.bq;
export const selectSelectedSinks   = (s) => s.pipeline.selectedSinks;
export const selectTestedSinks     = (s) => {
  const tested = [];
  if (s.pipeline.sinks.pubsub.tested) tested.push("pubsub");
  if (s.pipeline.sinks.bq.tested)     tested.push("bq");
  return tested;
};
export const selectConfiguredSinks = (s) => {
  const configured = [];
  if (s.pipeline.sinks.pubsub.tested || s.pipeline.sinks.pubsub.testStatus === "created") {
    configured.push("pubsub");
  }
  if (s.pipeline.sinks.bq.tested || s.pipeline.sinks.bq.testStatus === "created") {
    configured.push("bq");
  }
  return configured;
};

// Contract and dedupe
export const selectContract = (s) => s.pipeline.contract;
export const selectDedupe   = (s) => s.pipeline.dedupe;

// Pipeline metadata
export const selectPipelineMetadata = (s) => s.pipeline.pipelineMetadata;
export const selectPipelineId       = (s) => s.pipeline.pipelineId;

// Deployment status
export const selectDeployStatus         = (s) => s.pipeline.deployStatus;
export const selectDeployLogs           = (s) => s.pipeline.deployLogs;
export const selectDeployError          = (s) => s.pipeline.deployError;
export const selectDeployments          = (s) => s.pipeline.deployments;
export const selectRunningDeployments   = (s) => s.pipeline.deployments.filter((d) => d.status === "running");
