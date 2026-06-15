import { configureStore } from "@reduxjs/toolkit";
import rootReducer from "./rootReducer";
import { DEMO_SESSION_KEY, GOOGLE_SESSION_KEY } from "../config/demoCredentials";
import { THEME_LS_KEY } from "../features/theme/themeSlice";

/** Rehydrate auth + theme + environments state from localStorage so refresh never loses settings. */
function loadPreloadedState() {
  let preloaded = {};

  try {
    const pipelineData = localStorage.getItem("pipelineState");
    if (pipelineData) {
      preloaded.pipeline = JSON.parse(pipelineData);
    }
  } catch {
    // ignore
  }

  try {
    const savedTheme = localStorage.getItem(THEME_LS_KEY);
    if (savedTheme === "dark" || savedTheme === "light") {
      preloaded.theme = { mode: savedTheme };
    }
  } catch {
    // ignore
  }

  try {
    // Load environment data
    const selectedEnvId = localStorage.getItem("selected_environment_id");
    if (selectedEnvId) {
      preloaded.environments = {
        environments: [],
        currentEnvironment: null,
        selectedEnvironmentId: selectedEnvId,
        loading: false,
        error: null,
      };
    }
  } catch {
    // ignore
  }

  try {
    // Check demo (email/password) session first, then Google
    const demoSession = localStorage.getItem(DEMO_SESSION_KEY);
    if (demoSession) {
      const user = JSON.parse(demoSession);
      preloaded.auth = {
        isAuthenticated: true,
        user,
        authMethod: "demo",
        gcpConnected: true,
        loading: false,
        error: null,
      };
      return preloaded;
    }

    const googleSession = localStorage.getItem(GOOGLE_SESSION_KEY);
    if (googleSession) {
      const user = JSON.parse(googleSession);
      preloaded.auth = {
        isAuthenticated: true,
        user,
        authMethod: "google",
        gcpConnected: true,
        loading: false,
        error: null,
      };
      return preloaded;
    }

    return Object.keys(preloaded).length > 0 ? preloaded : undefined;
  } catch {
    localStorage.removeItem(DEMO_SESSION_KEY);
    localStorage.removeItem(GOOGLE_SESSION_KEY);
    return Object.keys(preloaded).length > 0 ? preloaded : undefined;
  }
}

const store = configureStore({
  reducer: rootReducer,
  preloadedState: loadPreloadedState(),
  middleware: (getDefaultMiddleware) =>
    getDefaultMiddleware({
      serializableCheck: false,
    }),
  devTools: process.env.NODE_ENV !== "production",
});

store.subscribe(() => {
  const state = store.getState();
  if (state.pipeline) {
    localStorage.setItem("pipelineState", JSON.stringify(state.pipeline));
  }
  if (state.theme?.mode) {
    localStorage.setItem(THEME_LS_KEY, state.theme.mode);
    // Keep data-theme attr in sync so CSS variables stay correct
    document.documentElement.setAttribute("data-theme", state.theme.mode);
  }
  // Environment selection is already persisted in the slice reducer
});

export default store;