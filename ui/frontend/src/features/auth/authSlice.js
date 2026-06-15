import { createSlice } from "@reduxjs/toolkit";
import { DEMO_SESSION_KEY } from "../../config/demoCredentials";
import { clearEnvironments } from "../environments/environmentsSlice";

import { STORAGE_KEYS } from "../../utils/constants";

const loadInitialState = () => {
  try {
    // Try new 'token' key first (Okta), then fall back to old AUTH_TOKEN (Google/Email)
    const token = localStorage.getItem('token') || localStorage.getItem(STORAGE_KEYS.AUTH_TOKEN);
    const userStr = localStorage.getItem('user') || localStorage.getItem(STORAGE_KEYS.AUTH_USER);
    
    if (token && userStr) {
      const user = JSON.parse(userStr);
      
      // For Okta users, token doesn't expire (refreshed on each request)
      if (user.login_type === 'okta') {
        return {
          isAuthenticated: true,
          user: user,
          authMethod: "okta",
          gcpConnected: true,
          loading: false,
          error: null,
        };
      }
      
      // For Google/Email users, check expiration
      const expiresAt = localStorage.getItem(STORAGE_KEYS.AUTH_EXPIRES_AT);
      if (expiresAt && Date.now() < parseInt(expiresAt, 10)) {
        return {
          isAuthenticated: true,
          user: user,
          authMethod: user.login_type || "email",
          gcpConnected: true,
          loading: false,
          error: null,
        };
      } else if (token) {
        // Token is expired, clean up
        localStorage.removeItem(STORAGE_KEYS.AUTH_TOKEN);
        localStorage.removeItem(STORAGE_KEYS.AUTH_TOKEN_TYPE);
        localStorage.removeItem(STORAGE_KEYS.AUTH_EXPIRES_IN);
        localStorage.removeItem(STORAGE_KEYS.AUTH_EXPIRES_AT);
        localStorage.removeItem(STORAGE_KEYS.AUTH_USER);
        localStorage.removeItem('token');
        localStorage.removeItem('user');
      }
    }
  } catch (e) {
    console.error("Failed to parse auth state from local storage", e);
  }

  // Pre-existing Google Session Fallback
  try {
    const googleUser = localStorage.getItem(DEMO_SESSION_KEY);
    if (googleUser) {
        return {
          isAuthenticated: true,
          user: JSON.parse(googleUser),
          authMethod: "google",
          gcpConnected: true,
          loading: false,
          error: null,
        };
    }
  } catch (e) {}

  return {
    isAuthenticated: false,
    user: null,
    authMethod: null,
    gcpConnected: false,
    loading: false,
    error: null,
  };
};

const initialState = loadInitialState();

const authSlice = createSlice({
  name: "auth",
  initialState,
  reducers: {
    loginStart(state) {
      state.loading = true;
      state.error = null;
    },
    loginSuccess(state, action) {
      state.loading = false;
      state.isAuthenticated = true;
      state.user = {
        ...action.payload.user,
        accessToken: action.payload.accessToken ?? null,
      };
      state.authMethod = action.payload.authMethod;
      state.gcpConnected = true;
      state.error = null;
      // Persist the logged-in user's email for audit trail (created_by)
      if (action.payload.user?.email) {
        localStorage.setItem("user_email", action.payload.user.email);
      }
    },
    loginFailure(state, action) {
      state.loading = false;
      state.isAuthenticated = false;
      state.error = action.payload;
    },
    logout(state) {
      state.isAuthenticated = false;
      state.user = null;
      state.authMethod = null;
      state.gcpConnected = false;
      state.loading = false;
      state.error = null;
      localStorage.removeItem("user_email");
      localStorage.removeItem(DEMO_SESSION_KEY);
      sessionStorage.removeItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED);
    },
    clearError(state) {
      state.error = null;
    },
  },
});

export const {
  loginStart,
  loginSuccess,
  loginFailure,
  logout,
  clearError,
} = authSlice.actions;

// Selectors
export const selectIsAuthenticated = (state) => state.auth.isAuthenticated;
export const selectUser = (state) => state.auth.user;
export const selectAuthMethod = (state) => state.auth.authMethod;
export const selectGcpConnected = (state) => state.auth.gcpConnected;
export const selectAuthLoading = (state) => state.auth.loading;
export const selectAuthError = (state) => state.auth.error;

export default authSlice.reducer;
