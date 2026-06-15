import axiosInstance from "../services/axiosInstance";
import { API_ENDPOINTS } from "../utils/constants";

/**
 * Exchange Google profile for backend JWT.
 */
export const googleOAuthLoginAPI = async (profile, oauth_id) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.AUTH.GOOGLE_LOGIN, {
    email: profile.email,
    oauth_id: oauth_id,
    display_name: profile.name,
    avatar_url: profile.picture,
  });
  return {
    ...data,
    user: {
      ...data.user,
      name: data.user?.display_name || profile.name,
      email: data.user?.email || profile.email,
      picture: data.user?.avatar_url || profile.picture,
      authMethod: "google",
    },
  };
};
export const oktaOAuthLoginAPI = async (profile, oauth_id) => {
  const { data } = await axiosInstance.post("/auth/oauth/okta", {
    email: profile.email,
    oauth_id: oauth_id,
    display_name: profile.name,
  });
  return {
    ...data,
    user: {
      ...data.user,
      name: data.user?.display_name || profile.name,
      email: data.user?.email || profile.email,
      picture: data.user?.avatar_url || null,
      authMethod: "okta",
    },
  };
};


/**
 * Authenticate via GCP Terraform Service Account.
 * Triggered before or during UI load.
 */
export const serviceAccountLogin = async () => {
  // In production: backend validates SA credentials set in env
  // const { data } = await axiosInstance.post("/auth/service-account/validate");

  return new Promise((resolve) => {
    setTimeout(() => {
      resolve({
        user: {
          name: "Terraform Deployer",
          email: "terraform-sa@project.iam.gserviceaccount.com",
          picture: null,
          authMethod: "service_account",
        },
        token: "mock-sa-token-abc",
      });
    }, 2200);
  });
};

/**
 * Validate existing session token.
 */
export const validateSession = async (token) => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.AUTH.VALIDATE_SESSION, {
    headers: { Authorization: `Bearer ${token}` },
  });
  return data;
};

export const signupWithEmailAPI = async (email, password, display_name) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.AUTH.SIGNUP, {
    email,
    password,
    display_name: display_name || email.split("@")[0],
  });
  return {
    ...data,
    user: {
      ...data.user,
      name: data.user?.display_name || data.user?.email?.split("@")[0] || email.split("@")[0],
      email: data.user?.email || email,
      picture: data.user?.avatar_url || null,
      authMethod: data.user?.login_type || "email",
    },
  };
};

/**
 * Log in an existing user with email and password.
 */
export const loginWithEmailAPI = async (email, password) => {
  const { data } = await axiosInstance.post(API_ENDPOINTS.AUTH.LOGIN, {
    email,
    password,
  });
  return {
    ...data,
    user: {
      ...data.user,
      name: data.user?.display_name || data.user?.email?.split("@")[0] || email.split("@")[0],
      email: data.user?.email || email,
      picture: data.user?.avatar_url || null,
      authMethod: data.user?.login_type || "email",
    },
  };
};

/**
 * Logout — invalidate session on backend.
 */
export const logoutAPI = async () => {
  // await axiosInstance.post("/auth/logout");
  return Promise.resolve();
};

/**
 * Fetch platform configuration after login.
 */
export const fetchPlatformConfig = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.PLATFORM.CONFIG);
  return data;
};

/**
 * Fetch RBAC capabilities for the current user.
 */
export const fetchRbacCapabilities = async () => {
  const { data } = await axiosInstance.get(API_ENDPOINTS.RBAC.MY_CAPABILITIES);
  return data;
};
