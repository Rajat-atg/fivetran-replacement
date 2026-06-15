import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS } from "../utils/constants";

export const listPlatformConfig = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.PLATFORM.CONFIG);
  return data;
};

export const upsertPlatformConfig = async (payload) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.PLATFORM.CONFIG, payload);
  return data;
};

export const bulkUpsertPlatformConfig = async (items) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.PLATFORM.CONFIG_BULK, { items });
  return data;
};

export const deletePlatformConfig = async (configKey) => {
  const { data } = await axiosInstance.delete(API_ENDPOINTS.PLATFORM.CONFIG_ITEM(configKey));
  return data;
};

export const exportCurrentControlPlaneManifest = async () => {
  const { data, headers } = await axiosInstance.get(API_ENDPOINTS.CONTROL_PLANE.CURRENT_MANIFEST);
  return { data, headers };
};

export const uploadControlPlaneManifest = async (manifest) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.CONTROL_PLANE.MANIFESTS, manifest);
  return data;
};

export const listControlPlaneRuntimeConfig = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.CONTROL_PLANE.RUNTIME_CONFIG);
  return data;
};

export const bulkUpsertControlPlaneRuntimeConfig = async (items) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.CONTROL_PLANE.RUNTIME_CONFIG_BULK, { items });
  return data;
};
