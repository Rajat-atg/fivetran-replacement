import { createSlice } from "@reduxjs/toolkit";
import { STORAGE_KEYS } from "@/utils/constants";

const initialState = {
  environments: [],
  currentEnvironment: null,
  selectedEnvironmentId: localStorage.getItem(STORAGE_KEYS.SELECTED_ENVIRONMENT_ID) || null,
  loading: false,
  error: null,
};

const applyEnvironmentCollection = (state, environments) => {
  state.environments = environments || [];

  if (!state.selectedEnvironmentId && state.environments.length > 0) {
    state.selectedEnvironmentId = state.environments[0].env_id;
    localStorage.setItem(STORAGE_KEYS.SELECTED_ENVIRONMENT_ID, state.selectedEnvironmentId);
  }

  if (state.selectedEnvironmentId) {
    state.currentEnvironment = state.environments.find(
      (env) => env.env_id === state.selectedEnvironmentId
    ) || null;
  } else {
    state.currentEnvironment = null;
  }
};

const environmentsSlice = createSlice({
  name: "environments",
  initialState,
  reducers: {
    fetchEnvironmentsStart(state) {
      state.loading = true;
      state.error = null;
    },
    fetchEnvironmentsSuccess(state, action) {
      state.loading = false;
      applyEnvironmentCollection(state, action.payload.environments || []);
    },
    ensureCurrentEnvironmentSuccess(state, action) {
      state.loading = false;
      state.error = null;
      const currentEnvironment = action.payload || null;
      if (currentEnvironment?.env_id) {
        state.selectedEnvironmentId = currentEnvironment.env_id;
        localStorage.setItem(STORAGE_KEYS.SELECTED_ENVIRONMENT_ID, currentEnvironment.env_id);
      }
      applyEnvironmentCollection(state, currentEnvironment ? [currentEnvironment] : []);
    },
    fetchEnvironmentsFailure(state, action) {
      state.loading = false;
      state.error = action.payload;
    },
    setSelectedEnvironment(state, action) {
      const envId = action.payload;
      state.selectedEnvironmentId = envId;
      state.currentEnvironment = state.environments.find(
        env => env.env_id === envId
      ) || null;
      
      if (envId) {
        localStorage.setItem(STORAGE_KEYS.SELECTED_ENVIRONMENT_ID, envId);
      } else {
        localStorage.removeItem(STORAGE_KEYS.SELECTED_ENVIRONMENT_ID);
      }
    },
    addEnvironment(state, action) {
      state.environments.push(action.payload);
    },
    clearEnvironments(state) {
      state.environments = [];
      state.currentEnvironment = null;
      state.selectedEnvironmentId = null;
      state.loading = false;
      state.error = null;
      localStorage.removeItem(STORAGE_KEYS.SELECTED_ENVIRONMENT_ID);
    },
  },
});

export const {
  fetchEnvironmentsStart,
  fetchEnvironmentsSuccess,
  ensureCurrentEnvironmentSuccess,
  fetchEnvironmentsFailure,
  setSelectedEnvironment,
  addEnvironment,
  clearEnvironments,
} = environmentsSlice.actions;

// Selectors
export const selectEnvironments = (state) => state.environments.environments;
export const selectCurrentEnvironment = (state) => state.environments.currentEnvironment;
export const selectSelectedEnvironmentId = (state) => state.environments.selectedEnvironmentId;
export const selectEnvironmentsLoading = (state) => state.environments.loading;
export const selectEnvironmentsError = (state) => state.environments.error;

export default environmentsSlice.reducer;
