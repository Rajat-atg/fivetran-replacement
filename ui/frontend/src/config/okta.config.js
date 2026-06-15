const oktaIssuer = import.meta.env.VITE_OKTA_ISSUER || "";
const oktaClientId = import.meta.env.VITE_OKTA_CLIENT_ID || "";
const oktaRedirectUri =
  import.meta.env.VITE_OKTA_REDIRECT_URI ||
  (typeof window !== "undefined" ? `${window.location.origin}/callback` : "/callback");

export const isOktaConfigured = Boolean(oktaIssuer && oktaClientId);

export const oktaConfig = {
  issuer: oktaIssuer || "https://example.okta.com/oauth2/default",
  clientId: oktaClientId || "__missing_okta_client_id__",
  redirectUri: oktaRedirectUri,
  scopes: ["openid", "profile", "email"],
  pkce: true,
};
