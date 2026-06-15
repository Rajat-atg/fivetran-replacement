// Redux slice and actions
export {
  default as environmentsReducer,
  fetchEnvironmentsStart,
  fetchEnvironmentsSuccess,
  ensureCurrentEnvironmentSuccess,
  fetchEnvironmentsFailure,
  setSelectedEnvironment,
  addEnvironment,
  clearEnvironments,
  selectEnvironments,
  selectCurrentEnvironment,
  selectSelectedEnvironmentId,
  selectEnvironmentsLoading,
  selectEnvironmentsError,
} from "./environmentsSlice";

// Components
export { EnvironmentSelector } from "@/components/environment/EnvironmentSelector";

// Hooks
export { useEnvironmentSync } from "@/hooks/useEnvironmentSync";

// API functions
export { 
  getEnvironments, 
  createEnvironment, 
  ensureCurrentEnvironment 
} from "@/services/environmentsApi";

// Utilities
export { 
  getCurrentEnvironmentId, 
  getEnvironmentId 
} from "@/utils/environmentUtils";
