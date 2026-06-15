/**
 * Get the currently selected environment ID from localStorage
 * This is used by API calls that need env_id but don't have access to Redux store
 */
export const getCurrentEnvironmentId = () => {
  return localStorage.getItem("selected_environment_id");
};

/**
 * Get environment ID with fallback to localStorage
 * @param {string|null} envId - Environment ID from Redux or component prop
 * @returns {string|null} - Environment ID or null
 */
export const getEnvironmentId = (envId = null) => {
  return envId || getCurrentEnvironmentId();
};