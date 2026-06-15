import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS } from "../utils/constants";

const S = API_ENDPOINTS.STREAMING;

export const getStreamingDashboard = (envId) =>
  axiosInstance.get(S.DASHBOARD, { params: { env_id: envId } }).then((r) => r.data);

export const getStreamingSources = (envId) =>
  axiosInstance.get(S.SOURCES, { params: { env_id: envId } }).then((r) => r.data);

export const createStreamingSource = (payload) =>
  axiosInstance.post(S.CREATE_SOURCE, payload).then((r) => r.data);

export const validateStreamingSource = (payload) =>
  axiosInstance.post(API_ENDPOINTS.SOURCE.TEST_SQS, payload).then((r) => r.data);

export const validateStreamingConnector = (connectorId) =>
  axiosInstance.post(S.VALIDATE_CONNECTOR(connectorId)).then((r) => r.data);

export const getStreamingDestinations = (envId, type = null) =>
  axiosInstance
    .get(S.DESTINATIONS, { params: { env_id: envId, ...(type ? { type } : {}) } })
    .then((r) => r.data);

export const createStreamingDestination = (payload) =>
  axiosInstance.post(S.DESTINATIONS, payload).then((r) => r.data);

export const updateStreamingConnector = (connectorId, payload) =>
  axiosInstance.put(S.CONNECTOR(connectorId), payload).then((r) => r.data);

export const upsertStreamingPipelineDraft = (payload) =>
  axiosInstance.post(S.UPSERT_DRAFT_PIPELINE, payload).then((r) => r.data);

export const validateStreamingSink = (payload) =>
  axiosInstance.post(API_ENDPOINTS.SINK.TEST_SINK, payload).then((r) => r.data);

export const fetchStreamingPipelineForEdit = async (pipelineId) => {
  if (!pipelineId) return null;

  const [{ data: detail }, contractResult] = await Promise.all([
    axiosInstance.get(API_ENDPOINTS.PIPELINE.GET_BY_ID(pipelineId)),
    axiosInstance.get(API_ENDPOINTS.STREAMING.PIPELINE_CONTRACT(pipelineId), {
      validateStatus: (status) => status === 200 || status === 404,
    }),
  ]);

  return { detail, contractResult };
};

export const getContractsCatalog = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.STREAMING.CONTRACTS_CATALOG);
  return data;
};

export const getContractByService = async (serviceName) => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.STREAMING.CONTRACT_BY_SERVICE(serviceName));
  return data;
};

export const updatePipeline = async (pipelineId, payload) => {
  const { data } = await axiosInstance.patch(`/pipelines/${pipelineId}`, payload);
  return data;
};

export const deployPipeline = async (payload) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.DEPLOYMENTS.DEPLOY, payload);
  return data;
};
