// ── Auth Selectors ─────────────────────────────────────────────

export const selectIsAuthenticated = (s) => s.auth.isAuthenticated;
export const selectUser            = (s) => s.auth.user;
export const selectAuthMethod      = (s) => s.auth.authMethod;
export const selectGcpConnected    = (s) => s.auth.gcpConnected;
export const selectAuthLoading     = (s) => s.auth.loading;
export const selectAuthError       = (s) => s.auth.error;
