import { combineReducers } from "@reduxjs/toolkit";
import authReducer from "../features/auth/authSlice";
import pipelineReducer from "../features/pipeline/pipelineSlice";
import { dashboardReducer } from "../features/dashboard/store";
import batchPipelineReducer from "../features/batch/batchPipelineSlice";
import themeReducer from "../features/theme/themeSlice";
import environmentsReducer from "../features/environments/environmentsSlice";

const rootReducer = combineReducers({
  auth: authReducer,
  pipeline: pipelineReducer,
  dashboard: dashboardReducer,
  batchPipeline: batchPipelineReducer,
  theme: themeReducer,
  environments: environmentsReducer,
});

export default rootReducer;