import { createSlice } from "@reduxjs/toolkit";

const initialState = {
  currentStep: "source",   // "source" | "sink" | "contract" | "review" | "deploy"

  // ── Edit Mode ──────────────────────────────────────────────
  editMode: false,
  editDeploymentId: null,   // the deployment_id being edited
  editBucketName: null,     // locked — cannot be changed in edit mode
  editLockedSections: false,

  // Source
  sourceType: "sqs",
  sourceConfig: {
    connector_id: "",
    name: "",
    auth_method: "oidc",
    aws_oidc_role_arn: "",
    aws_access_key_id: "",
    aws_secret_access_key: "",   // intentionally NOT prefilled on edit
    region: "",
    queue_url: "",
    queue_name: "",
    account_id: "",
    use_queue_url: true,
    sqs_batch_size: 10,
    sqs_wait_time_seconds: 5,
    sqs_visibility_timeout: 120,
  },
  sourceTestStatus: null,
  sourceTestMessage: "",

  // Sink — tracks BOTH Pub/Sub and BigQuery independently
  sinks: {
    pubsub: {
      configured: false,
      tested: false,
      testStatus: null,
      testMessage: "",
      config: {
        connector_id: "",
        name: "",
        gcp_project_id: "",
        topic_id: "",
      },
    },
    bq: {
      configured: false,
      tested: false,
      testStatus: null,
      testMessage: "",
      config: {
        connector_id: "",
        name: "",
        bq_project_id: "",
        dataset_id: "",
        table_id: "",
        location: "",
        transformations: {
          apply_flattening: false,
        },
      },
    },
  },

  selectedSinks: [],
  
  // ── Contract & Dedupe ──────────────────────────────────────
  contract: {
    contract_id: "",
    service_name: "",
    schema_version: "",
    schema: null,
    loaded: false,
    loading: false,
    error: null,
  },
  dedupe: {
    event_id_path: [],
    dedupe_id_path: [],
    event_time_path: "",
    dedupe_window_seconds: null,
    runtime_mode: "cloud_function",
  },

  pipelineMetadata: {
    pipeline_id: "",
    pipeline_name: "",
    already_exists: false,
    message: "",
  },
  
  deployments: [],

  // Legacy fields
  deployStatus: "idle",
  deployLogs: [],
  pipelineId: null,
  deployError: null,
};

const pipelineSlice = createSlice({
  name: "pipeline",
  initialState,
  reducers: {
    setCurrentStep(state, action) {
      state.currentStep = action.payload;
    },

    // ── Edit Mode ─────────────────────────────────────────
    /**
     * Populate the pipeline state for editing an existing deployment.
     * payload: {
     *   deploymentId,
     *   bucketName,
     *   source: { region, aws_access_key_id, queue_url, use_queue_url },
     *   sinks: { pubsub?: { gcp_project_id, topic_id }, bq?: { bq_project_id, dataset_id, table_id } },
     *   selectedSinks: string[]
     * }
     */
    enterEditMode(state, action) {
      const { deploymentId, bucketName, source, sinks, selectedSinks } = action.payload;

      state.editMode = true;
      state.editDeploymentId = deploymentId;
      state.editBucketName = bucketName || "";
      state.editLockedSections = false;

      // Prefill source — but NEVER prefill the secret access key
      if (source) {
        state.sourceConfig = {
          ...state.sourceConfig,
          ...source,
          aws_secret_access_key: "",  // always blank for security
        };
      }

      // Prefill sinks
      if (sinks?.pubsub) {
        state.sinks.pubsub.config = { ...state.sinks.pubsub.config, ...sinks.pubsub };
        state.sinks.pubsub.configured = true;
        state.sinks.pubsub.tested = true;
        state.sinks.pubsub.testStatus = "success";
        state.sinks.pubsub.testMessage = "Pre-filled from existing deployment";
      }
      if (sinks?.bq) {
        state.sinks.bq.config = { ...state.sinks.bq.config, ...sinks.bq };
        state.sinks.bq.configured = true;
        state.sinks.bq.tested = true;
        state.sinks.bq.testStatus = "success";
        state.sinks.bq.testMessage = "Pre-filled from existing deployment";
      }

      if (selectedSinks) {
        state.selectedSinks = selectedSinks;
      }

      // Source test intentionally left null — user must re-test (secret key required)
      state.sourceTestStatus = null;
      state.sourceTestMessage = "";
      state.currentStep = "source";
    },

    exitEditMode(state) {
      state.editMode = false;
      state.editDeploymentId = null;
      state.editBucketName = null;
      state.editLockedSections = false;
    },

    enterStreamingPipelineEdit(state, action) {
      const {
        deploymentId,
        pipelineMetadata,
        source,
        sinks,
        selectedSinks,
        contract,
        dedupe,
      } = action.payload || {};

      state.editMode = true;
      state.editDeploymentId = deploymentId || null;
      state.editBucketName = null;
      state.editLockedSections = true;

      if (pipelineMetadata) {
        state.pipelineMetadata = { ...state.pipelineMetadata, ...pipelineMetadata };
        if (pipelineMetadata.pipeline_id) {
          state.pipelineId = pipelineMetadata.pipeline_id;
        }
      }

      if (source) {
        const sourceValidated = Boolean(source.is_validated);
        state.sourceType = "sqs";
        state.sourceConfig = {
          ...state.sourceConfig,
          ...source,
          connector_id: source.connector_id || "locked-existing-source",
          aws_secret_access_key: "",
        };
        state.sourceTestStatus = sourceValidated ? "success" : "created";
        state.sourceTestMessage = sourceValidated
          ? "Locked from existing pipeline."
          : "Locked from existing pipeline. Validation will run during redeploy.";
      }

      if (sinks?.pubsub) {
        const pubsubValidated = Boolean(sinks.pubsub.is_validated);
        state.sinks.pubsub.config = {
          ...state.sinks.pubsub.config,
          ...sinks.pubsub,
          connector_id: sinks.pubsub.connector_id || "locked-existing-pubsub-sink",
        };
        state.sinks.pubsub.configured = true;
        state.sinks.pubsub.tested = pubsubValidated;
        state.sinks.pubsub.testStatus = pubsubValidated ? "success" : "created";
        state.sinks.pubsub.testMessage = pubsubValidated
          ? "Locked from existing pipeline."
          : "Locked from existing pipeline. Validation will run during redeploy.";
      }
      if (sinks?.bq) {
        const bqValidated = Boolean(sinks.bq.is_validated);
        state.sinks.bq.config = {
          ...state.sinks.bq.config,
          ...sinks.bq,
          connector_id: sinks.bq.connector_id || "locked-existing-bq-sink",
        };
        state.sinks.bq.configured = true;
        state.sinks.bq.tested = bqValidated;
        state.sinks.bq.testStatus = bqValidated ? "success" : "created";
        state.sinks.bq.testMessage = bqValidated
          ? "Locked from existing pipeline."
          : "Locked from existing pipeline. Validation will run during redeploy.";
      }

      state.selectedSinks = selectedSinks || [];

      if (contract) {
        state.contract = {
          ...state.contract,
          ...contract,
          loaded: Boolean(contract.contract_id || contract.service_name || contract.schema),
          loading: false,
          error: null,
        };
      }

      if (dedupe) {
        state.dedupe = {
          ...state.dedupe,
          ...dedupe,
          event_id_path: Array.isArray(dedupe.event_id_path)
            ? dedupe.event_id_path
            : dedupe.event_id_path
              ? [dedupe.event_id_path]
              : [],
          dedupe_id_path: Array.isArray(dedupe.dedupe_id_path)
            ? dedupe.dedupe_id_path
            : dedupe.dedupe_id_path
              ? [dedupe.dedupe_id_path]
              : [],
        };
      }

      state.currentStep = "review";
    },

    // ── Source ─────────────────────────────────────────────
    setSourceType(state, action) {
      state.sourceType = action.payload;
      state.sourceTestStatus = null;
      state.sourceTestMessage = "";
    },
    updateSourceConfig(state, action) {
      state.sourceConfig = { ...state.sourceConfig, ...action.payload };
    },
    setSourceTestStatus(state, action) {
      state.sourceTestStatus = action.payload.status;
      state.sourceTestMessage = action.payload.message || "";
    },

    // ── Sink (multi-sink) ─────────────────────────────────
    updateSinkConfig(state, action) {
      const { sinkType, config } = action.payload;
      state.sinks[sinkType].config = { ...state.sinks[sinkType].config, ...config };
      state.sinks[sinkType].configured = true;
    },
    setSinkTestStatus(state, action) {
      const { sinkType, status, message } = action.payload;
      state.sinks[sinkType].testStatus = status;
      state.sinks[sinkType].testMessage = message || "";
      if (status === "success") {
        state.sinks[sinkType].tested = true;
      }
    },

    // ── Contract & Dedupe ──────────────────────────────────
    setContractLoading(state, action) {
      state.contract.loading = action.payload;
    },
    setContract(state, action) {
      state.contract = {
        ...state.contract,
        ...action.payload,
        loaded: true,
        loading: false,
        error: null,
      };
    },
    setContractError(state, action) {
      state.contract.error = action.payload;
      state.contract.loading = false;
      state.contract.loaded = false;
    },
    updateDedupeConfig(state, action) {
      state.dedupe = { ...state.dedupe, ...action.payload };
    },
    setEventIdPath(state, action) {
      const path = action.payload;
      state.dedupe.event_id_path = Array.isArray(path) ? path : path ? [path] : [];
    },
    toggleEventIdPath(state, action) {
      const field = action.payload;
      const current = Array.isArray(state.dedupe.event_id_path)
        ? state.dedupe.event_id_path
        : state.dedupe.event_id_path
          ? [state.dedupe.event_id_path]
          : [];
      const idx = current.indexOf(field);
      if (idx >= 0) {
        current.splice(idx, 1);
      } else {
        current.push(field);
      }
      state.dedupe.event_id_path = current;
    },
    toggleDedupeIdPath(state, action) {
      const field = action.payload;
      const idx = state.dedupe.dedupe_id_path.indexOf(field);
      if (idx >= 0) {
        state.dedupe.dedupe_id_path.splice(idx, 1);
      } else {
        state.dedupe.dedupe_id_path.push(field);
      }
    },
    setEventTimePath(state, action) {
      state.dedupe.event_time_path = action.payload;
    },

    // ── Deploy ─────────────────────────────────────────────
    setSelectedSinks(state, action) {
      state.selectedSinks = action.payload;
    },
    setPipelineMetadata(state, action) {
      state.pipelineMetadata = { ...state.pipelineMetadata, ...action.payload };
      if (action.payload?.pipeline_id) {
        state.pipelineId = action.payload.pipeline_id;
      }
    },
    prefillStreamingConnectors(state, action) {
      const { source, sink, pipelineMetadata } = action.payload || {};

      if (source) {
        state.sourceType = "sqs";
        state.sourceConfig = {
          ...state.sourceConfig,
          connector_id: source.connector_id || source.id || "",
          name: source.name || "",
          auth_method: source.auth_method || "oidc",
          aws_oidc_role_arn: source.aws_oidc_role_arn || "",
          region: source.aws_region || source.region || "",
          queue_url: source.queue_url || "",
          queue_name: "",
          account_id: "",
          use_queue_url: true,
          aws_secret_access_key: "",
        };
        state.sourceTestStatus = source.is_validated ? "success" : "created";
        state.sourceTestMessage = source.is_validated
          ? "Selected saved source."
          : "Selected saved source. Validation will run during deployment.";
      }

      if (sink) {
        const rawSinkType = String(sink.destination_type || sink.sink_type || sink.type || "").toLowerCase();
        const sinkType = rawSinkType.includes("pubsub") ? "pubsub" : "bq";
        const cfg = sink.config || {};

        if (sinkType === "pubsub") {
          state.sinks.pubsub.config = {
            ...state.sinks.pubsub.config,
            connector_id: sink.connector_id || sink.id || "",
            name: sink.name || "",
            gcp_project_id: sink.project_id || cfg.project_id || "",
            topic_id: sink.topic || cfg.topic || cfg.topic_id || "",
          };
          state.sinks.pubsub.configured = true;
          state.sinks.pubsub.tested = Boolean(sink.is_validated);
          state.sinks.pubsub.testStatus = sink.is_validated ? "success" : "created";
          state.sinks.pubsub.testMessage = sink.is_validated
            ? "Selected saved sink."
            : "Selected saved sink. Validation will run during deployment.";
          state.selectedSinks = ["pubsub"];
        } else {
          const transformations = sink.transformations || cfg.transformations || {};
          state.sinks.bq.config = {
            ...state.sinks.bq.config,
            connector_id: sink.connector_id || sink.id || "",
            name: sink.name || "",
            bq_project_id: sink.project_id || cfg.project_id || cfg.target_project || "",
            dataset_id: sink.dataset_id || cfg.dataset_id || cfg.target_dataset || "",
            table_id: sink.table_id || cfg.table_id || cfg.target_table || "",
            transformations: {
              apply_flattening: Boolean(transformations.apply_flattening),
            },
          };
          state.sinks.bq.configured = true;
          state.sinks.bq.tested = Boolean(sink.is_validated);
          state.sinks.bq.testStatus = sink.is_validated ? "success" : "created";
          state.sinks.bq.testMessage = sink.is_validated
            ? "Selected saved sink."
            : "Selected saved sink. Validation will run during deployment.";
          state.selectedSinks = ["bq"];
        }
      }

      if (pipelineMetadata) {
        state.pipelineMetadata = { ...state.pipelineMetadata, ...pipelineMetadata };
        if (pipelineMetadata.pipeline_id) {
          state.pipelineId = pipelineMetadata.pipeline_id;
        }
      }

      state.editMode = false;
      state.editDeploymentId = null;
      state.editBucketName = null;
      state.currentStep = "contract";
    },
    deployStart(state) {
      state.deployStatus = "running";
      state.deployLogs = [];
      state.pipelineId = null;
      state.deployError = null;
    },
    appendDeployLog(state, action) {
      state.deployLogs.push(action.payload);
    },
    deploySuccess(state, action) {
      state.deployStatus = "success";
      state.pipelineId = action.payload.pipelineId;
    },
    deployFailure(state, action) {
      state.deployStatus = "error";
      state.deployError = action.payload;
    },
    resetDeployStatus(state) {
      state.deployStatus = "idle";
      state.deployLogs = [];
      state.deployError = null;
    },

    // ── Concurrent deployments ─────────────────────────────
    addDeployment(state, action) {
      state.deployments.push({
        id: action.payload.id,
        status: "running",
        logs: [],
        error: null,
        sinks: action.payload.sinks || [],
        startedAt: action.payload.startedAt || Date.now(),
      });
      state.deployStatus = "running";
    },
    appendDeploymentLog(state, action) {
      const dep = state.deployments.find((d) => d.id === action.payload.id);
      if (dep) dep.logs.push(action.payload.line);
    },
    updateDeploymentStatus(state, action) {
      const dep = state.deployments.find((d) => d.id === action.payload.id);
      if (dep) {
        dep.status = action.payload.status;
        dep.error = action.payload.error || null;
      }
      const anyRunning = state.deployments.some((d) => d.status === "running");
      if (anyRunning) {
        state.deployStatus = "running";
      } else {
        const last = state.deployments[state.deployments.length - 1];
        state.deployStatus = last ? last.status : "idle";
        if (action.payload.pipelineId) state.pipelineId = action.payload.pipelineId;
      }
    },
    removeDeployment(state, action) {
      state.deployments = state.deployments.filter((d) => d.id !== action.payload);
      const anyRunning = state.deployments.some((d) => d.status === "running");
      if (!anyRunning && state.deployments.length === 0) {
        state.deployStatus = "idle";
      }
    },

    resetPipeline() {
      return initialState;
    },
  },
});

export const {
  setCurrentStep,
  enterEditMode,
  exitEditMode,
  enterStreamingPipelineEdit,
  setSourceType,
  updateSourceConfig,
  setSourceTestStatus,
  updateSinkConfig,
  setSinkTestStatus,
  setContractLoading,
  setContract,
  setContractError,
  updateDedupeConfig,
  setEventIdPath,
  toggleEventIdPath,
  toggleDedupeIdPath,
  setEventTimePath,
  setSelectedSinks,
  setPipelineMetadata,
  prefillStreamingConnectors,
  deployStart,
  appendDeployLog,
  deploySuccess,
  deployFailure,
  resetDeployStatus,
  addDeployment,
  appendDeploymentLog,
  updateDeploymentStatus,
  removeDeployment,
  resetPipeline,
} = pipelineSlice.actions;

// ── Selectors ──────────────────────────────────────────────
export const selectPipelineStep      = (state) => state.pipeline.currentStep;
export const selectEditMode          = (state) => state.pipeline.editMode;
export const selectEditDeploymentId  = (state) => state.pipeline.editDeploymentId;
export const selectEditBucketName    = (state) => state.pipeline.editBucketName;
export const selectEditLockedSections = (state) => state.pipeline.editLockedSections;
export const selectSourceType        = (state) => state.pipeline.sourceType;
export const selectSourceConfig      = (state) => state.pipeline.sourceConfig;
export const selectSourceTestStatus  = (state) => state.pipeline.sourceTestStatus;
export const selectSourceTestMsg     = (state) => state.pipeline.sourceTestMessage;

export const selectSinks       = (state) => state.pipeline.sinks;
export const selectPubSubSink  = (state) => state.pipeline.sinks.pubsub;
export const selectBqSink      = (state) => state.pipeline.sinks.bq;
export const selectTestedSinks = (state) => {
  const tested = [];
  if (state.pipeline.sinks.pubsub.tested) tested.push("pubsub");
  if (state.pipeline.sinks.bq.tested)     tested.push("bq");
  return tested;
};

export const selectConfiguredSinks = (state) => {
  const configured = [];
  // A sink is "configured" if it's either tested OR created (status = "created")
  if (state.pipeline.sinks.pubsub.tested || state.pipeline.sinks.pubsub.testStatus === "created") {
    configured.push("pubsub");
  }
  if (state.pipeline.sinks.bq.tested || state.pipeline.sinks.bq.testStatus === "created") {
    configured.push("bq");
  }
  return configured;
};

export const selectSelectedSinks = (state) => state.pipeline.selectedSinks;

export const selectContract = (state) => state.pipeline.contract;
export const selectDedupe   = (state) => state.pipeline.dedupe;

export const selectDeployStatus = (state) => state.pipeline.deployStatus;
export const selectDeployLogs   = (state) => state.pipeline.deployLogs;
export const selectPipelineId   = (state) => state.pipeline.pipelineId;
export const selectPipelineMetadata = (state) => state.pipeline.pipelineMetadata;

export const selectDeployments        = (state) => state.pipeline.deployments;
export const selectRunningDeployments = (state) =>
  state.pipeline.deployments.filter((d) => d.status === "running");

export default pipelineSlice.reducer;
