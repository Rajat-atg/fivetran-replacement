// ── Environment Selectors ──────────────────────────────────────

export const selectEnvironments          = (s) => s.environments?.environments || [];
export const selectCurrentEnvironment    = (s) => s.environments?.currentEnvironment || null;
export const selectSelectedEnvironmentId = (s) => s.environments?.selectedEnvironmentId;
export const selectEnvironmentsLoading   = (s) => s.environments?.loading || false;
export const selectEnvironmentsError     = (s) => s.environments?.error || null;
