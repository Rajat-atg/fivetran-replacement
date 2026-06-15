// import { useCallback, useEffect, useRef } from "react";
// import { useGoogleLogin } from "@react-oauth/google";
// import { useDispatch, useSelector } from "react-redux";
// import {
//   loginStart,
//   loginSuccess,
//   loginFailure,
//   logout as logoutAction,
//   selectAuthLoading,
//   selectIsAuthenticated
// } from "../features/auth/authSlice";
// import { signupWithEmailAPI, loginWithEmailAPI, googleOAuthLoginAPI, fetchRbacCapabilities } from "../services/authApi";
// import { GOOGLE_SESSION_KEY } from "../config/demoCredentials";
// import { useOktaAuth } from '@okta/okta-react';
// import { STORAGE_KEYS, API_ENDPOINTS, ROUTES } from "../utils/constants";
// import { ensureCurrentEnvironment } from "../services/environmentsApi";
// import {
//   fetchEnvironmentsStart,
//   ensureCurrentEnvironmentSuccess,
//   fetchEnvironmentsFailure,
// } from "../features/environments/environmentsSlice";
// import { setupTokenRefreshInterval, clearTokenRefreshInterval } from "../utils/tokenRefresh";
// import { isOktaConfigured } from "../config/okta.config";

// // Global flag to prevent multiple simultaneous calls across all component instances
// let globalBootstrapInProgress = false;
// let globalBootstrapAttempted = false;
// let globalBootstrapFailed = false;

// const useAuth = () => {
//   const dispatch = useDispatch();
//   const loading = useSelector(selectAuthLoading);
//   const isAuthenticatedRedux = useSelector(selectIsAuthenticated);
//   const { authState, oktaAuth } = useOktaAuth();
//   const authExchangeInProgressRef = useRef(false);
//   const metadataBootstrappedRef = useRef(false);
//   const metadataBootstrapInProgressRef = useRef(false);
//   const tokenRefreshIntervalRef = useRef(null);

//   const saveAuthData = (token, token_type, expires_in, user) => {
//     const expires_at = Date.now() + (expires_in * 1000);
//     localStorage.setItem(STORAGE_KEYS.AUTH_TOKEN, token);
//     localStorage.setItem(STORAGE_KEYS.AUTH_TOKEN_TYPE, token_type || "Bearer");
//     localStorage.setItem(STORAGE_KEYS.AUTH_EXPIRES_IN, expires_in?.toString());
//     localStorage.setItem(STORAGE_KEYS.AUTH_EXPIRES_AT, expires_at.toString());
//     localStorage.setItem(STORAGE_KEYS.AUTH_USER, JSON.stringify(user));
    
//     // For Okta, also store in 'token' key for backward compatibility
//     if (user.login_type === 'okta') {
//       localStorage.setItem('token', token);
//     }
//   };

//   // ── Fetch RBAC capabilities and cache in localStorage ───────
//   const fetchAndStoreRbacCapabilities = useCallback(async () => {
//     try {
//       const data = await fetchRbacCapabilities();
//       const capabilities = data?.capabilities ?? [];
//       localStorage.setItem(STORAGE_KEYS.RBAC_CAPABILITIES, JSON.stringify(capabilities));
//       window.dispatchEvent(new Event("rbac_capabilities_updated"));
//     } catch (err) {
//       console.warn("Failed to fetch RBAC capabilities:", err.message);
//     }
//   }, []);
// const bootstrapSessionMetadata = useCallback(async ({ force = false } = {}) => {
//   const alreadyBootstrapped =
//     sessionStorage.getItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED) === "true";

//   // If it failed before and we're not forcing, don't retry
//   if (!force && globalBootstrapFailed) {
//     return;
//   }

//   if (!force && (metadataBootstrappedRef.current || alreadyBootstrapped || globalBootstrapAttempted)) {
//     return;
//   }

//   if (metadataBootstrapInProgressRef.current || globalBootstrapInProgress) {
//     return;
//   }

//   metadataBootstrapInProgressRef.current = true;
//   globalBootstrapInProgress = true;
//   // Mark attempted BEFORE the async call so racing renders can't slip through
//   globalBootstrapAttempted = true;

//   dispatch(fetchEnvironmentsStart());
//   try {
//     const currentEnvironment = await ensureCurrentEnvironment();
//     dispatch(ensureCurrentEnvironmentSuccess(currentEnvironment));
//     metadataBootstrappedRef.current = true;
//     globalBootstrapFailed = false; // clear failure on success
//     sessionStorage.setItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED, "true");
//   } catch (err) {
//     console.error("Failed to ensure current environment:", err);
//     dispatch(fetchEnvironmentsFailure(err.message || "Failed to ensure current environment"));
//     metadataBootstrappedRef.current = true;
//     globalBootstrapFailed = true; // NEW: mark failure
//     sessionStorage.setItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED, "true");
//     throw err;
//   } finally {
//     metadataBootstrapInProgressRef.current = false;
//     globalBootstrapInProgress = false;
//   }
// }, [dispatch]);

//   /* ── Google OAuth ──────────────────────────────────────── */
//   let loginWithGoogle = () => {
//     dispatch(loginFailure("Google sign-in is not configured. Set VITE_GOOGLE_CLIENT_ID for this frontend."));
//   };

//   try {
//     loginWithGoogle = useGoogleLogin({
//       onSuccess: async (tokenResponse) => {
//         dispatch(loginStart());
//         try {
//           const res = await fetch(
//             "https://www.googleapis.com/oauth2/v3/userinfo",
//             {
//               headers: {
//                 Authorization: `Bearer ${tokenResponse.access_token}`,
//               },
//             }
//           );
//           const profile = await res.json();

//           const googleUser = {
//             name: profile.name,
//             email: profile.email,
//             picture: profile.picture,
//           };

//           // ─── Exchange Google Profile for Backend JWT ──────────
//           const response = await googleOAuthLoginAPI(googleUser, profile.sub || profile.id);
          
//           if (response.token) {
//             saveAuthData(response.token, response.token_type, response.expires_in, response.user);
//           }

//         dispatch(
//           loginSuccess({
//             user: response.user,
//             accessToken: response.token,
//             authMethod: "google",
//           })
//         );

//           await fetchAndStoreRbacCapabilities();
//           await bootstrapSessionMetadata({ force: true });
//         } catch (err) {
//           console.error("Google Auth Error:", err);
//           dispatch(loginFailure(err.message || "Failed to complete Google authentication."));
//         }
//       },
//       onError: () => {
//         dispatch(loginFailure("Google sign-in was cancelled or failed."));
//       },
//       scope: "openid email profile",
//     });
//   } catch (err) {
//     console.error("useGoogleLogin hook error:", err);
//   }

//   /* ── Service Account ───────────────────────────────────── */
//   const loginWithServiceAccount = (saKey) => {
//     dispatch(loginStart());
//     setTimeout(async () => {
//       try {
//         const authPayload = {
//           user: {
//             name: "Service Account",
//             email: "terraform-deployer@project.iam.gserviceaccount.com",
//           },
//           authMethod: "service_account",
//         };

//         dispatch(loginSuccess(authPayload));
//         await bootstrapSessionMetadata();
//       } catch (err) {
//         dispatch(loginFailure(err.message || "Failed to bootstrap service account session."));
//       }
//     }, 800);
//   };

//   /* ── Sign Up with Email ────────────────────────────────── */
//   const signupWithEmail = async (email, password, display_name) => {
//     dispatch(loginStart());
//     try {
//       const response = await signupWithEmailAPI(email, password, display_name);
//       if (response.token) {
//         saveAuthData(response.token, response.token_type, response.expires_in, response.user);
//       }
//       dispatch(
//         loginSuccess({
//           user: response.user,
//           accessToken: response.token,
//           authMethod: "email",
//         })
//       );

//       await fetchAndStoreRbacCapabilities();
//       await bootstrapSessionMetadata({ force: true });
//     } catch (err) {
//       if (err.response && err.response.data && err.response.data.detail) {
//         dispatch(loginFailure(err.response.data.detail));
//       } else {
//         dispatch(loginFailure(err.message || "Sign up failed. Please try again."));
//       }
//     }
//   };

//   /* ── Log In with Email ─────────────────────────────────── */
//   const loginWithEmail = async (email, password) => {
//     dispatch(loginStart());
//     try {
//       const response = await loginWithEmailAPI(email, password);
//       if (response.token) {
//         saveAuthData(response.token, response.token_type, response.expires_in, response.user);
//       }
//       dispatch(
//         loginSuccess({
//           user: response.user,
//           accessToken: response.token,
//           authMethod: "email",
//         })
//       );

//       await fetchAndStoreRbacCapabilities();
//       await bootstrapSessionMetadata({ force: true });
//     } catch (err) {
//       if (err.response && err.response.data && err.response.data.detail) {
//         dispatch(loginFailure(err.response.data.detail));
//       } else {
//         dispatch(loginFailure(err.message || "Login failed. Please try again."));
//       }
//     }
//   };

//   /* ── Logout ────────────────────────────────────────────── */
//   const logout = async() => {
//     // Clear token refresh interval
//     if (tokenRefreshIntervalRef.current) {
//       clearTokenRefreshInterval(tokenRefreshIntervalRef.current);
//       tokenRefreshIntervalRef.current = null;
//     }

//     // Read login type from localStorage
//     const userStr = localStorage.getItem(STORAGE_KEYS.AUTH_USER);
//     let loginType = null;
    
//     try {
//       if (userStr) {
//         const user = JSON.parse(userStr);
//         loginType = user.login_type;
//       }
//     } catch (e) {
//       console.error("Failed to parse user from localStorage", e);
//     }

//     // Clear localStorage first
//     localStorage.removeItem(STORAGE_KEYS.AUTH_TOKEN);
//     localStorage.removeItem(STORAGE_KEYS.AUTH_TOKEN_TYPE);
//     localStorage.removeItem(STORAGE_KEYS.AUTH_EXPIRES_IN);
//     localStorage.removeItem(STORAGE_KEYS.AUTH_EXPIRES_AT);
//     localStorage.removeItem(STORAGE_KEYS.AUTH_USER);
//     localStorage.removeItem(STORAGE_KEYS.RBAC_CAPABILITIES);
//     window.dispatchEvent(new Event("rbac_capabilities_updated"));
//     localStorage.removeItem(GOOGLE_SESSION_KEY);
//     localStorage.removeItem("okta-cache-storage");
//     localStorage.removeItem("okta-original-uri-storage");
//     localStorage.removeItem("okta-shared-transaction-storage");
//     localStorage.removeItem("okta-token-storage");
//     localStorage.removeItem("user_email");
//     localStorage.removeItem("selected_environment_id");
//     localStorage.removeItem("token");
//     localStorage.removeItem("user");
//     sessionStorage.removeItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED);
    
//     // Reset global flags
//     globalBootstrapInProgress = false;
//     globalBootstrapAttempted = false;
    
//     dispatch(logoutAction());

//     // Handle Okta-specific logout
//     if (loginType === 'okta' && authState?.isAuthenticated) {
//       try {
//         await oktaAuth.signOut({
//           postLogoutRedirectUri: window.location.origin + '/login'
//         });
//       } catch (err) {
//         console.error("Okta signOut error:", err);
//         // Fallback to manual redirect if Okta signOut fails
//         window.location.href = '/login';
//       }
//     } else {
//       // For Google or other login types, just redirect
//       window.location.href = '/login';
//     }
//   };

//   useEffect(() => {
//     // Removed automatic bootstrap on auth state change
//     // Bootstrap is now only called explicitly during login flows
//   }, [isAuthenticatedRedux, loading, fetchAndStoreRbacCapabilities, bootstrapSessionMetadata]);

//    useEffect(() => {
//     if (authState?.isAuthenticated && !isAuthenticatedRedux && !loading && !authExchangeInProgressRef.current) {
//       authExchangeInProgressRef.current = true;
      
//       // Get Okta tokens and user info
//       Promise.all([
//         oktaAuth.getUser(),
//         oktaAuth.tokenManager.get('accessToken'),
//         oktaAuth.tokenManager.get('idToken')
//       ]).then(async ([userInfo, accessToken, idToken]) => {
//         dispatch(loginStart());
//         try {
//           // Store Okta access token directly (no backend call)
//           const oktaAccessToken = accessToken.accessToken;
//           console.log("userInfo",userInfo,idToken,accessToken)
          
//           // Decode access token JWT to get claims (including groups)
//           // JWT format: header.payload.signature
//           const parts = oktaAccessToken.split('.');
//           const payload = JSON.parse(atob(parts[1]));
//           console.log("Access token payload:", payload);
          
//           // Extract role from groups in access token payload
//           const groups = payload.groups || [];
//           let role = (payload.role || '').toLowerCase().trim();
//           if (!role) {
//             for (const group of groups) {
//               if (group.toLowerCase() !== 'everyone') {
//                 role = group.toLowerCase();
//                 break;
//               }
//             }
//           }
          
//           // Calculate expires_in from expiresAt
//           const expiresIn = Math.floor((accessToken.expiresAt * 1000 - Date.now()) / 1000);
          
//           // Store user info for display purposes (including role and groups)
//           const user = {
//             email: idToken.claims.email,
//             name: idToken.claims.name,
//             role: role,
//             groups: groups,
//             login_type: 'okta',
//           };
          
//           // Save auth data with expiration
//           saveAuthData(oktaAccessToken, 'Bearer', expiresIn, user);
          
//           dispatch(
//             loginSuccess({
//               user: user,
//               accessToken: oktaAccessToken,
//               authMethod: "okta",
//             })
//           );

//           // ─── Setup automatic token refresh ───────────────────
//           if (tokenRefreshIntervalRef.current) {
//             clearTokenRefreshInterval(tokenRefreshIntervalRef.current);
//           }
//           tokenRefreshIntervalRef.current = setupTokenRefreshInterval(oktaAuth, logout);
//           console.log('Token refresh interval setup complete');

//           await fetchAndStoreRbacCapabilities();
//           await bootstrapSessionMetadata({ force: true });
//         } catch (err) {
//           console.error("Okta Auth Error:", err);
//           dispatch(loginFailure(err.message || "Failed to complete Okta authentication."));
//         } finally {
//           authExchangeInProgressRef.current = false;
//         }
//       }).catch(err => {
//          console.error("Okta GetUser Error:", err);
//          authExchangeInProgressRef.current = false;
//       });
//     }
//   }, [authState, isAuthenticatedRedux, loading, dispatch, oktaAuth]);

//   // Cleanup token refresh interval on unmount
//   useEffect(() => {
//     return () => {
//       if (tokenRefreshIntervalRef.current) {
//         clearTokenRefreshInterval(tokenRefreshIntervalRef.current);
//       }
//     };
//   }, []);

//  const loginWithOkta = () => {
//     if (!isOktaConfigured) {
//       dispatch(loginFailure("Okta sign-in is not configured. Set VITE_OKTA_ISSUER and VITE_OKTA_CLIENT_ID for this frontend."));
//       return;
//     }
//     oktaAuth.signInWithRedirect({ originalUri: ROUTES.DASHBOARD });
//   };

//   return { loginWithGoogle, loginWithOkta, loginWithServiceAccount, signupWithEmail, loginWithEmail, logout, loading };
// };

// export default useAuth;

import { useCallback, useEffect, useRef } from "react";
import { useGoogleLogin } from "@react-oauth/google";
import { useDispatch, useSelector } from "react-redux";
import {
  loginStart,
  loginSuccess,
  loginFailure,
  logout as logoutAction,
  selectAuthLoading,
  selectIsAuthenticated
} from "../features/auth/authSlice";
import { signupWithEmailAPI, loginWithEmailAPI, googleOAuthLoginAPI, fetchRbacCapabilities } from "../services/authApi";
import { GOOGLE_SESSION_KEY } from "../config/demoCredentials";
import { useOktaAuth } from '@okta/okta-react';
import { STORAGE_KEYS, API_ENDPOINTS, ROUTES } from "../utils/constants";
import { ensureCurrentEnvironment } from "../services/environmentsApi";
import {
  fetchEnvironmentsStart,
  ensureCurrentEnvironmentSuccess,
  fetchEnvironmentsFailure,
} from "../features/environments/environmentsSlice";
import { setupTokenRefreshInterval, clearTokenRefreshInterval } from "../utils/tokenRefresh";
import { isOktaConfigured } from "../config/okta.config";

// ─── Module-level singletons ───────────────────────────────────────────────────
// Promise-based singletons survive component remounts (e.g. caused by
// restoreOriginalUri → navigate()) and are shared across all hook instances.
// useRef resets on remount; module-level vars do not.
let oktaExchangePromise = null;
let bootstrapPromise = null;
let globalBootstrapFailed = false;

const useAuth = () => {
  const dispatch = useDispatch();
  const loading = useSelector(selectAuthLoading);
  const isAuthenticatedRedux = useSelector(selectIsAuthenticated);
  const { authState, oktaAuth } = useOktaAuth();
  const tokenRefreshIntervalRef = useRef(null);

  const saveAuthData = (token, token_type, expires_in, user) => {
    const expires_at = Date.now() + (expires_in * 1000);
    localStorage.setItem(STORAGE_KEYS.AUTH_TOKEN, token);
    localStorage.setItem(STORAGE_KEYS.AUTH_TOKEN_TYPE, token_type || "Bearer");
    localStorage.setItem(STORAGE_KEYS.AUTH_EXPIRES_IN, expires_in?.toString());
    localStorage.setItem(STORAGE_KEYS.AUTH_EXPIRES_AT, expires_at.toString());
    localStorage.setItem(STORAGE_KEYS.AUTH_USER, JSON.stringify(user));
    if (user.login_type === 'okta') {
      localStorage.setItem('token', token);
    }
  };

  // ── Fetch RBAC capabilities ────────────────────────────────────────────────
  const fetchAndStoreRbacCapabilities = useCallback(async () => {
    try {
      const data = await fetchRbacCapabilities();
      const capabilities = data?.capabilities ?? [];
      localStorage.setItem(STORAGE_KEYS.RBAC_CAPABILITIES, JSON.stringify(capabilities));
      window.dispatchEvent(new Event("rbac_capabilities_updated"));
    } catch (err) {
      console.warn("Failed to fetch RBAC capabilities:", err.message);
    }
  }, []);

  // ── Bootstrap session metadata ─────────────────────────────────────────────
  // Never throws — failures are non-fatal and must not undo an authenticated
  // session. The promise singleton prevents duplicate in-flight calls.
  const bootstrapSessionMetadata = useCallback(async ({ force = false } = {}) => {
    const alreadyBootstrapped =
      sessionStorage.getItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED) === "true";

    if (!force && globalBootstrapFailed) return;
    if (!force && alreadyBootstrapped) return;

    // Already in flight — return the same promise to all callers
    if (bootstrapPromise) return bootstrapPromise;

    bootstrapPromise = (async () => {
      dispatch(fetchEnvironmentsStart());
      try {
        const currentEnvironment = await ensureCurrentEnvironment();
        dispatch(ensureCurrentEnvironmentSuccess(currentEnvironment));
        globalBootstrapFailed = false;
        sessionStorage.setItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED, "true");
      } catch (err) {
        console.error("Failed to ensure current environment:", err);
        dispatch(fetchEnvironmentsFailure(err.message || "Failed to ensure current environment"));
        globalBootstrapFailed = true;
        sessionStorage.setItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED, "true");
        // Clear promise on failure so a future forced retry can create a new one
        bootstrapPromise = null;
        // Intentionally does NOT re-throw — bootstrap failure is non-fatal.
        // The user is already authenticated; env config is a best-effort step.
      }
    })();

    return bootstrapPromise;
  }, [dispatch]);

  /* ── Google OAuth ─────────────────────────────────────────────────────────── */
  let loginWithGoogle = () => {
    dispatch(loginFailure("Google sign-in is not configured. Set VITE_GOOGLE_CLIENT_ID for this frontend."));
  };

  try {
    loginWithGoogle = useGoogleLogin({
      onSuccess: async (tokenResponse) => {
        dispatch(loginStart());
        try {
          const res = await fetch("https://www.googleapis.com/oauth2/v3/userinfo", {
            headers: { Authorization: `Bearer ${tokenResponse.access_token}` },
          });
          const profile = await res.json();

          const response = await googleOAuthLoginAPI(
            { name: profile.name, email: profile.email, picture: profile.picture },
            profile.sub || profile.id
          );

          if (response.token) {
            saveAuthData(response.token, response.token_type, response.expires_in, response.user);
          }

          dispatch(loginSuccess({
            user: response.user,
            accessToken: response.token,
            authMethod: "google",
          }));

          // Non-fatal post-auth steps — run independently, never undo the login
          fetchAndStoreRbacCapabilities().catch((err) =>
            console.warn("RBAC fetch failed (non-fatal):", err.message)
          );
          bootstrapSessionMetadata({ force: true }).catch((err) =>
            console.warn("Bootstrap failed (non-fatal):", err.message)
          );
        } catch (err) {
          console.error("Google Auth Error:", err);
          dispatch(loginFailure(err.message || "Failed to complete Google authentication."));
        }
      },
      onError: () => {
        dispatch(loginFailure("Google sign-in was cancelled or failed."));
      },
      scope: "openid email profile",
    });
  } catch (err) {
    console.error("useGoogleLogin hook error:", err);
  }

  /* ── Service Account ──────────────────────────────────────────────────────── */
  const loginWithServiceAccount = () => {
    dispatch(loginStart());
    setTimeout(async () => {
      try {
        dispatch(loginSuccess({
          user: {
            name: "Service Account",
            email: "terraform-deployer@project.iam.gserviceaccount.com",
          },
          authMethod: "service_account",
        }));
        bootstrapSessionMetadata().catch((err) =>
          console.warn("Bootstrap failed (non-fatal):", err.message)
        );
      } catch (err) {
        dispatch(loginFailure(err.message || "Failed to bootstrap service account session."));
      }
    }, 800);
  };

  /* ── Sign Up with Email ───────────────────────────────────────────────────── */
  const signupWithEmail = async (email, password, display_name) => {
    dispatch(loginStart());
    try {
      const response = await signupWithEmailAPI(email, password, display_name);
      if (response.token) {
        saveAuthData(response.token, response.token_type, response.expires_in, response.user);
      }
      dispatch(loginSuccess({
        user: response.user,
        accessToken: response.token,
        authMethod: "email",
      }));
      // Non-fatal post-auth steps
      fetchAndStoreRbacCapabilities().catch((err) =>
        console.warn("RBAC fetch failed (non-fatal):", err.message)
      );
      bootstrapSessionMetadata({ force: true }).catch((err) =>
        console.warn("Bootstrap failed (non-fatal):", err.message)
      );
    } catch (err) {
      dispatch(loginFailure(
        err.response?.data?.detail || err.message || "Sign up failed. Please try again."
      ));
    }
  };

  /* ── Log In with Email ────────────────────────────────────────────────────── */
  const loginWithEmail = async (email, password) => {
    dispatch(loginStart());
    try {
      const response = await loginWithEmailAPI(email, password);
      if (response.token) {
        saveAuthData(response.token, response.token_type, response.expires_in, response.user);
      }
      dispatch(loginSuccess({
        user: response.user,
        accessToken: response.token,
        authMethod: "email",
      }));
      // Non-fatal post-auth steps
      fetchAndStoreRbacCapabilities().catch((err) =>
        console.warn("RBAC fetch failed (non-fatal):", err.message)
      );
      bootstrapSessionMetadata({ force: true }).catch((err) =>
        console.warn("Bootstrap failed (non-fatal):", err.message)
      );
    } catch (err) {
      dispatch(loginFailure(
        err.response?.data?.detail || err.message || "Login failed. Please try again."
      ));
    }
  };

  /* ── Logout ───────────────────────────────────────────────────────────────── */
  const logout = async () => {
    if (tokenRefreshIntervalRef.current) {
      clearTokenRefreshInterval(tokenRefreshIntervalRef.current);
      tokenRefreshIntervalRef.current = null;
    }

    const userStr = localStorage.getItem(STORAGE_KEYS.AUTH_USER);
    let loginType = null;
    try {
      if (userStr) loginType = JSON.parse(userStr).login_type;
    } catch (e) {
      console.error("Failed to parse user from localStorage", e);
    }

    [
      STORAGE_KEYS.AUTH_TOKEN,
      STORAGE_KEYS.AUTH_TOKEN_TYPE,
      STORAGE_KEYS.AUTH_EXPIRES_IN,
      STORAGE_KEYS.AUTH_EXPIRES_AT,
      STORAGE_KEYS.AUTH_USER,
      STORAGE_KEYS.RBAC_CAPABILITIES,
      GOOGLE_SESSION_KEY,
      "okta-cache-storage",
      "okta-original-uri-storage",
      "okta-shared-transaction-storage",
      "okta-token-storage",
      "user_email",
      "selected_environment_id",
      "token",
      "user",
    ].forEach((key) => localStorage.removeItem(key));

    window.dispatchEvent(new Event("rbac_capabilities_updated"));
    sessionStorage.removeItem(STORAGE_KEYS.CURRENT_ENVIRONMENT_BOOTSTRAPPED);

    // Reset all module-level singletons so the next login starts fresh
    oktaExchangePromise = null;
    bootstrapPromise = null;
    globalBootstrapFailed = false;

    dispatch(logoutAction());

    if (loginType === 'okta' && authState?.isAuthenticated) {
      try {
        await oktaAuth.signOut({
          postLogoutRedirectUri: window.location.origin + '/login',
        });
      } catch (err) {
        console.error("Okta signOut error:", err);
        window.location.href = '/login';
      }
    } else {
      window.location.href = '/login';
    }
  };

  /* ── Okta token exchange ──────────────────────────────────────────────────── */
  useEffect(() => {
    // Skip if Okta isn't authenticated yet
    if (!authState?.isAuthenticated) return;

    // Skip if Redux already reflects authenticated state — exchange is done
    if (isAuthenticatedRedux) return;

    // An exchange is already in flight or completed — don't start another
    if (oktaExchangePromise) return;

    oktaExchangePromise = (async () => {
      try {
        const [userInfo, accessToken, idToken] = await Promise.all([
          oktaAuth.getUser(),
          oktaAuth.tokenManager.get("accessToken"),
          oktaAuth.tokenManager.get("idToken"),
        ]);

        dispatch(loginStart());

        const oktaAccessToken = accessToken.accessToken;

        // Decode JWT payload to extract groups / role claims
        const parts = oktaAccessToken.split(".");
        const payload = JSON.parse(atob(parts[1]));
        const groups = payload.groups || [];

        let role = (payload.role || "").toLowerCase().trim();
        if (!role) {
          for (const group of groups) {
            if (group.toLowerCase() !== "everyone") {
              role = group.toLowerCase();
              break;
            }
          }
        }

        const expiresIn = Math.floor((accessToken.expiresAt * 1000 - Date.now()) / 1000);

        const user = {
          email: idToken.claims.email,
          name: idToken.claims.name,
          role,
          groups,
          login_type: "okta",
        };

        saveAuthData(oktaAccessToken, "Bearer", expiresIn, user);

        // Dispatch loginSuccess BEFORE post-auth steps — the user is
        // authenticated regardless of whether bootstrap/RBAC succeed
        dispatch(loginSuccess({
          user,
          accessToken: oktaAccessToken,
          authMethod: "okta",
        }));

        if (tokenRefreshIntervalRef.current) {
          clearTokenRefreshInterval(tokenRefreshIntervalRef.current);
        }
        tokenRefreshIntervalRef.current = setupTokenRefreshInterval(oktaAuth, logout);

        // Post-auth steps are fire-and-forget — their failure must NOT
        // dispatch loginFailure (which would reset isAuthenticatedRedux
        // to false and restart this entire loop)
        fetchAndStoreRbacCapabilities().catch((err) =>
          console.warn("RBAC fetch failed (non-fatal):", err.message)
        );
        bootstrapSessionMetadata({ force: true }).catch((err) =>
          console.warn("Bootstrap failed (non-fatal):", err.message)
        );

        // Promise stays non-null — permanent "done" sentinel for this session

      } catch (err) {
        // Only reaches here if the Okta token fetch itself failed (true auth error)
        console.error("Okta Auth Error:", err);
        dispatch(loginFailure(err.message || "Failed to complete Okta authentication."));
        // Reset so the user can retry by refreshing
        oktaExchangePromise = null;
      }
    })();
  }, [
    authState?.isAuthenticated,
    isAuthenticatedRedux,
    oktaAuth,
    dispatch,
    fetchAndStoreRbacCapabilities,
    bootstrapSessionMetadata,
  ]);

  // Cleanup token refresh on unmount
  useEffect(() => {
    return () => {
      if (tokenRefreshIntervalRef.current) {
        clearTokenRefreshInterval(tokenRefreshIntervalRef.current);
      }
    };
  }, []);

  /* ── Okta redirect login ──────────────────────────────────────────────────── */
  const loginWithOkta = () => {
    if (!isOktaConfigured) {
      dispatch(loginFailure(
        "Okta sign-in is not configured. Set VITE_OKTA_ISSUER and VITE_OKTA_CLIENT_ID for this frontend."
      ));
      return;
    }
    oktaAuth.signInWithRedirect({ originalUri: ROUTES.DASHBOARD });
  };

  return {
    loginWithGoogle,
    loginWithOkta,
    loginWithServiceAccount,
    signupWithEmail,
    loginWithEmail,
    logout,
    loading,
  };
};

export default useAuth;