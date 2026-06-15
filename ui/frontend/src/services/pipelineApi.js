import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS } from "../utils/constants";

// ── Pipeline List ────────────────────────────────────────────

export const getStreamingPipelines = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.PIPELINE.LIST, {
    params: { pipeline_type: "streaming" },
  });
  return data;
};

export const getBatchPipelines = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.PIPELINE.LIST, {
    params: { pipeline_type: "batch" },
  });
  return data;
};

export const getPipelinesByType = async (envId, pipelineType) => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.PIPELINE.LIST, {
    params: { env_id: envId, pipeline_type: pipelineType },
  });
  return data;
};

export const getSidebarPipelines = async () => {
  const [streamRes, batchRes] = await Promise.allSettled([
    axiosInstance.get(API_ENDPOINTS.PIPELINE.LIST, {
      params: { pipeline_type: "streaming" },
    }),
    axiosInstance.get(API_ENDPOINTS.PIPELINE.LIST, {
      params: { pipeline_type: "batch" },
    }),
  ]);

  const streamList =
    streamRes.status === "fulfilled" ? streamRes.value.data.pipelines || [] : [];
  const batchList =
    batchRes.status === "fulfilled" ? batchRes.value.data.pipelines || [] : [];

  return { streamList, batchList };
};
