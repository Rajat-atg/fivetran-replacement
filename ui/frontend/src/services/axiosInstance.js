import axios from "axios";
import { STORAGE_KEYS } from "../utils/constants";

const axiosInstance = axios.create({
  // axiosInstance.js - change fallback to match your backend
  baseURL: import.meta.env.VITE_API_BASE_URL || "/api/v1",
  timeout: 30000,
  headers: {
    "Content-Type": "application/json",
    Accept: "application/json",
  }
});

// Helper to get Okta auth instance (will be set by App.jsx)
let oktaAuthInstance = null;
export const setOktaAuthInstance = (oktaAuth) => {
  oktaAuthInstance = oktaAuth;
};

// ─── Request Interceptor ────────────────────────────────────
axiosInstance.interceptors.request.use(
  async (config) => {
    const isAuthRoute = config.url?.startsWith("/auth/");
    
    if (!isAuthRoute) {
      // Check user login type
      const userStr = localStorage.getItem(STORAGE_KEYS.AUTH_USER);
      let loginType = null;
      
      try {
        if (userStr) {
          const user = JSON.parse(userStr);
          loginType = user.login_type;
        }
      } catch (e) {
        console.error("Failed to parse user from localStorage", e);
      }

      // For Okta users, refresh token before each API call
      if (loginType === 'okta' && oktaAuthInstance) {
        try {
          const accessToken = await oktaAuthInstance.tokenManager.get('accessToken');
          
          if (accessToken) {
            // Update localStorage with fresh token
            localStorage.setItem('token', accessToken.accessToken);
            config.headers.Authorization = `Bearer ${accessToken.accessToken}`;
          } else {
            // No token returned - Okta session expired
            console.warn("Okta session expired, redirecting to login");
            localStorage.clear();
            window.location.href = "/login";
            return Promise.reject(new Error("Okta session expired"));
          }
        } catch (err) {
          console.error("Failed to refresh Okta token:", err);
          localStorage.clear();
          window.location.href = "/login";
          return Promise.reject(new Error("Failed to refresh token"));
        }
      } else if (loginType === 'google' || loginType === 'email') {
        // For Google/Email users, check token expiration
        const expiresAt = localStorage.getItem(STORAGE_KEYS.AUTH_EXPIRES_AT);
        if (expiresAt && Date.now() > parseInt(expiresAt, 10)) {
          // Token expired
          localStorage.clear();
          window.location.href = "/login";
          return Promise.reject(new Error("Token expired"));
        }
        
        // Use token as-is
        const token = localStorage.getItem(STORAGE_KEYS.AUTH_TOKEN);
        if (token) {
          const tokenType = localStorage.getItem(STORAGE_KEYS.AUTH_TOKEN_TYPE) || "Bearer";
          config.headers.Authorization = `${tokenType} ${token}`;
        }
      } else {
        // Fallback for other cases
        const token = localStorage.getItem(STORAGE_KEYS.AUTH_TOKEN) || localStorage.getItem('token');
        if (token) {
          config.headers.Authorization = `Bearer ${token}`;
        }
      }
    }
    
    return config;
  },
  (error) => Promise.reject(error)
);

// ─── Response Interceptor ───────────────────────────────────
axiosInstance.interceptors.response.use(
  (response) => response,
  (error) => {
    // Handle 401 - Token expired or invalid
    if (error.response?.status === 401) {
      console.warn("401 Unauthorized - clearing auth and redirecting to login");
      localStorage.clear();
      window.location.href = "/login";
      return Promise.reject(new Error("Authentication required"));
    }

    // Handle 403 - Permission denied (RBAC)
    if (error.response?.status === 403) {
      const detail = error.response?.data?.detail || "Access denied. You don't have permission to perform this action.";
      console.error("403 Forbidden:", detail);
      
      // Return a structured error with the detail message
      const rbacError = new Error(detail);
      rbacError.isRBACError = true;
      rbacError.statusCode = 403;
      return Promise.reject(rbacError);
    }

    // Handle other errors
    const message =
      error.response?.data?.detail ||
      error.response?.data?.message ||
      error.message ||
      "An unexpected error occurred";

    return Promise.reject(new Error(message));
  }
);

export default axiosInstance;
