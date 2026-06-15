import axiosInstance from "./axiosInstance";
import { API_ENDPOINTS as EP } from "../utils/constants";

const E = EP.ENVIRONMENTS;

/**
 * GET /api/v1/environments
 * Get list of environments for the authenticated user.
 * Returns: { environments: [EnvironmentResponse], total: number }
 */
export const getEnvironments = async () => {
  const response = await axiosInstance.get(E.LIST);
  return response.data;
};

/**
 * POST /api/v1/environments
 * Create a new environment.
 * Request: { name: string, gcp_project_id: string, region: string, default_network?: string }
 * Returns: EnvironmentResponse
 */
export const createEnvironment = async (environmentData) => {
  const response = await axiosInstance.post(E.CREATE, environmentData);
  return response.data;
};

/**
 * POST /api/v1/environments/ensure-current
 * Ensure current environment metadata exists and backend-owned config rows are up to date.
 * Returns: EnvironmentResponse
 */
export const ensureCurrentEnvironment = async () => {
  const response = await axiosInstance.post(E.ENSURE_CURRENT);
  return response.data;
};