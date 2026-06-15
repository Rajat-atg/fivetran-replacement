// Token refresh utility for Okta
import { STORAGE_KEYS } from "./constants";

/**
 * Check if the token is expired or about to expire
 * @param {number} expiresAt - Token expiration timestamp
 * @param {number} bufferMinutes - Minutes before expiration to consider token expired
 * @returns {boolean}
 */
export const isTokenExpired = (expiresAt, bufferMinutes = 5) => {
  if (!expiresAt) return true;
  const now = Date.now();
  const bufferMs = bufferMinutes * 60 * 1000;
  return now >= (expiresAt - bufferMs);
};

/**
 * Get token expiration time from localStorage
 * @returns {number|null}
 */
export const getTokenExpiration = () => {
  const expiresAt = localStorage.getItem(STORAGE_KEYS.AUTH_EXPIRES_AT);
  return expiresAt ? parseInt(expiresAt, 10) : null;
};

/**
 * Check if user is using Okta authentication
 * @returns {boolean}
 */
export const isOktaAuth = () => {
  try {
    const userStr = localStorage.getItem(STORAGE_KEYS.AUTH_USER);
    if (!userStr) return false;
    const user = JSON.parse(userStr);
    return user.login_type === 'okta';
  } catch (e) {
    return false;
  }
};

/**
 * Save refreshed token data to localStorage
 * @param {string} token - New access token
 * @param {number} expiresIn - Token expiration time in seconds
 */
export const saveRefreshedToken = (token, expiresIn) => {
  const expiresAt = Date.now() + (expiresIn * 1000);
  localStorage.setItem(STORAGE_KEYS.AUTH_TOKEN, token);
  localStorage.setItem('token', token); // Also update 'token' key for backward compatibility
  localStorage.setItem(STORAGE_KEYS.AUTH_EXPIRES_IN, expiresIn?.toString());
  localStorage.setItem(STORAGE_KEYS.AUTH_EXPIRES_AT, expiresAt.toString());
  console.log('Token refreshed successfully, new expiration:', new Date(expiresAt).toISOString());
};

/**
 * Refresh Okta token using the Okta SDK
 * @param {Object} oktaAuth - Okta Auth instance
 * @returns {Promise<boolean>} - Returns true if refresh was successful
 */
export const refreshOktaToken = async (oktaAuth) => {
  try {
    console.log('Attempting to refresh Okta token...');
    
    // Get the current access token
    const accessToken = await oktaAuth.tokenManager.get('accessToken');
    
    if (!accessToken) {
      console.warn('No access token found, cannot refresh');
      return false;
    }

    // Renew the token
    const newAccessToken = await oktaAuth.tokenManager.renew('accessToken');
    
    if (newAccessToken && newAccessToken.accessToken) {
      // Calculate expires_in from expiresAt
      const expiresIn = Math.floor((newAccessToken.expiresAt * 1000 - Date.now()) / 1000);
      
      // Save the new token
      saveRefreshedToken(newAccessToken.accessToken, expiresIn);
      
      // Also update the user object with new token info
      const userStr = localStorage.getItem(STORAGE_KEYS.AUTH_USER);
      if (userStr) {
        try {
          const user = JSON.parse(userStr);
          localStorage.setItem(STORAGE_KEYS.AUTH_USER, JSON.stringify(user));
        } catch (e) {
          console.error('Failed to update user object:', e);
        }
      }
      
      return true;
    }
    
    return false;
  } catch (error) {
    console.error('Failed to refresh Okta token:', error);
    
    // If refresh fails due to expired refresh token, user needs to re-authenticate
    if (error.errorCode === 'login_required') {
      console.warn('Refresh token expired, user needs to re-authenticate');
      return false;
    }
    
    return false;
  }
};

/**
 * Setup automatic token refresh interval
 * @param {Object} oktaAuth - Okta Auth instance
 * @param {Function} onTokenExpired - Callback when token cannot be refreshed
 * @returns {number} - Interval ID
 */
export const setupTokenRefreshInterval = (oktaAuth, onTokenExpired) => {
  // Check token every minute
  const intervalId = setInterval(async () => {
    if (!isOktaAuth()) {
      // Not using Okta, skip
      return;
    }

    const expiresAt = getTokenExpiration();
    
    if (isTokenExpired(expiresAt)) {
      console.log('Token expired or about to expire, attempting refresh...');
      
      const refreshed = await refreshOktaToken(oktaAuth);
      
      if (!refreshed) {
        console.error('Token refresh failed, logging out user');
        clearInterval(intervalId);
        if (onTokenExpired) {
          onTokenExpired();
        }
      }
    }
  }, 60000); // Check every minute

  return intervalId;
};

/**
 * Clear token refresh interval
 * @param {number} intervalId - Interval ID to clear
 */
export const clearTokenRefreshInterval = (intervalId) => {
  if (intervalId) {
    clearInterval(intervalId);
  }
};
