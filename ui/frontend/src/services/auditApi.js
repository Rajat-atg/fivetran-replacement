import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS } from "../utils/constants";

export const listAuditLogs = async ({
  envId,
  limit = 50,
  entityType = "",
  action = "",
  actor = "",
} = {}) => {
  const params = { env_id: envId, limit };
  if (entityType) params.entity_type = entityType;
  if (action) params.action = action;
  if (actor) params.actor = actor;

  const { data } = await axiosInstance.get(API_ENDPOINTS.AUDIT.LIST, { params });
  return data;
};
