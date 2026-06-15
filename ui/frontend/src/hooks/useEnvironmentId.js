import { useSelector } from "react-redux";
import { getCurrentEnvironmentId } from "../utils/environmentUtils";

/**
 * Custom hook to get the current environment ID
 * Priority: Redux state > localStorage > null
 * 
 * @returns {string|null} The current environment ID
 */
export const useEnvironmentId = () => {
  // Try to get from Redux state first (if you have an environments slice)
  // const envIdFromRedux = useSelector((state) => state.environments?.selectedEnvironmentId);
  
  // For now, get from localStorage
  const envId = getCurrentEnvironmentId();
  
  return envId;
};

/**
 * Custom hook to get environment ID with fallback
 * 
 * @param {string|null} providedEnvId - Optional environment ID passed as prop
 * @returns {string|null} The environment ID (provided > Redux > localStorage > null)
 */
export const useEnvironmentIdWithFallback = (providedEnvId = null) => {
  const defaultEnvId = useEnvironmentId();
  return providedEnvId || defaultEnvId;
};
