import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS } from "../utils/constants";
import { getCurrentEnvironmentId } from "../utils/environmentUtils";

export const EMPTY_DASHBOARD_SUMMARY = {
  environments: 0,
  pipelines: {
    total: 0,
    active: 0,
    paused: 0,
    failed_last_24h: 0,
  },
  runs_last_24h: {
    total: 0,
    successful: 0,
    failed: 0,
    success_rate: 0,
  },
  dq: {
    rules_evaluated_last_24h: 0,
    pass_rate_pct: 0,
    pipelines_with_failures: 0,
  },
  cost_this_week_usd: 0,
  alerts_firing: 0,
};

const paramsWithEnv = (envId, extra = {}) => {
  const environmentId = envId || getCurrentEnvironmentId();
  return environmentId ? { ...extra, env_id: environmentId } : extra;
};

export const mapDashboardSummary = (data = {}) => ({
  ...EMPTY_DASHBOARD_SUMMARY,
  ...data,
  pipelines: {
    ...EMPTY_DASHBOARD_SUMMARY.pipelines,
    ...(data.pipelines || {}),
  },
  runs_last_24h: {
    ...EMPTY_DASHBOARD_SUMMARY.runs_last_24h,
    ...(data.runs_last_24h || {}),
  },
  dq: {
    ...EMPTY_DASHBOARD_SUMMARY.dq,
    ...(data.dq || {}),
  },
});

export const mapDashboardActivity = (data = {}) =>
  (data.activity || []).map((item) => ({
    id: item.run_id || `${item.activity_type || item.type}-${item.occurred_at || item.ts}`,
    type: item.activity_type || item.type || "activity",
    pipelineType: item.pipeline_type || item.pipelineType || null,
    pipelineId: item.pipeline_id,
    pipelineName: item.pipeline_name || "Unknown pipeline",
    runId: item.run_id,
    status: item.status || "unknown",
    occurredAt: item.occurred_at || item.ts || null,
    detail: item.detail || "",
  }));

export const getDashboardSummary = async (envId = null) => {
  const environmentId = envId || getCurrentEnvironmentId();
  if (!environmentId) return EMPTY_DASHBOARD_SUMMARY;

  const { data } = await axiosInstance.get(API_ENDPOINTS.DASHBOARD.SUMMARY, {
    params: paramsWithEnv(environmentId),
  });
  return mapDashboardSummary(data);
};

export const getDashboardActivity = async (envId = null, limit = 25, pipelineType = null) => {
  const environmentId = envId || getCurrentEnvironmentId();
  if (!environmentId) return [];

  const { data } = await axiosInstance.get(API_ENDPOINTS.DASHBOARD.ACTIVITY, {
    params: paramsWithEnv(environmentId, {
      limit,
      ...(pipelineType ? { pipeline_type: pipelineType } : {}),
    }),
  });
  return mapDashboardActivity(data);
};

export const getPipelineHealth = async (pipelineId) => {
  if (!pipelineId) return null;
  const { data } = await axiosInstance.get(API_ENDPOINTS.PIPELINE.HEALTH(pipelineId));
  return data;
};

export const getPipelineMetrics = async (pipelineId, params = {}) => {
  if (!pipelineId) return null;
  const { data } = await axiosInstance.get(API_ENDPOINTS.PIPELINE.METRICS(pipelineId), { params });
  return data;
};

export const getPipelineCost = async (pipelineId, params = {}) => {
  if (!pipelineId) return null;
  const { data } = await axiosInstance.get(API_ENDPOINTS.PIPELINE.COST(pipelineId), { params });
  return data;
};

export const controlPipelineRuntime = async (pipelineId, action, payload = {}) => {
  if (!pipelineId) return null;
  const { data } = await axiosInstance.patch(API_ENDPOINTS.PIPELINE.RUNTIME(pipelineId), {
    ...payload,
    action,
  });
  return data;
};

export const getDeploymentStatus = async (deploymentId) => {
  if (!deploymentId) return null;
  const { data } = await axiosInstance.get(API_ENDPOINTS.DEPLOYMENTS.GET_BY_ID(deploymentId));
  return data;
};

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export const waitForDeploymentStatus = async (
  deploymentId,
  {
    intervalMs = 5000,
    timeoutMs = 10 * 60 * 1000,
    onStatus = null,
  } = {},
) => {
  if (!deploymentId) return null;

  const startedAt = Date.now();
  while (Date.now() - startedAt < timeoutMs) {
    const status = await getDeploymentStatus(deploymentId);
    onStatus?.(status);

    const normalized = String(status?.status || "").toUpperCase();
    if (["SUCCEEDED", "FAILED"].includes(normalized)) {
      return status;
    }

    await sleep(intervalMs);
  }

  throw new Error(`Timed out waiting for deployment ${deploymentId} to complete.`);
};

export const destroyPipeline = async (pipelineId) => {
  if (!pipelineId) return null;
  const { data } = await axiosInstance.post(API_ENDPOINTS.PIPELINE.DESTROY(pipelineId), null, {
    timeout: 0,
  });
  return data;
};

export const resolveStreamingDeploymentId = async (pipelineId, envId) => {
  if (!pipelineId) return null;

  const { data } = await axiosInstance.get(API_ENDPOINTS.DEPLOYMENTS.LIST, {
    params: {
      env_id: envId,
      pipeline_type: "streaming",
      limit: 100,
    },
  });
  const match = (data?.deployments || []).find((deployment) => deployment.pipeline_id === pipelineId);
  return match?.deployment_id || null;
};

export const redeployPipeline = async (deploymentId) => {
  if (!deploymentId) return null;
  const { data } = await axiosInstance.post(API_ENDPOINTS.DEPLOYMENTS.REDEPLOY(deploymentId));
  return data;
};

export const getStreamingDashboardData = async (envId = null) => {
  const environmentId = envId || getCurrentEnvironmentId();
  if (!environmentId) {
    return { pipelines: [], sources: [], sinks: [], stats: null };
  }

  const params = { env_id: environmentId };
  const [dashboardRes, statsRes] = await Promise.all([
    axiosInstance.get(API_ENDPOINTS.STREAMING.DASHBOARD, { params }),
    axiosInstance
      .get(API_ENDPOINTS.DEPLOYMENTS.STATS, { params })
      .catch(() => ({ data: null })),
  ]);

  return {
    pipelines: dashboardRes.data.pipelines || [],
    sources: dashboardRes.data.sources || [],
    sinks: dashboardRes.data.sinks || [],
    stats: statsRes.data || dashboardRes.data.stats || null,
  };
};

export const getDeploymentsList = async (params = {}) => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.DEPLOYMENTS.LIST, { params });
  return data;
};

export const getStorageBuckets = async (projectId) => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.STORAGE.BUCKETS, {
    params: { project_id: projectId },
  });
  return data;
};
