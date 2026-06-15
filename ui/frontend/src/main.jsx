import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App";
import { GoogleOAuthProvider } from "@react-oauth/google";
import { OktaAuth } from "@okta/okta-auth-js";
import { Security } from "@okta/okta-react";
import { oktaConfig } from "./config/okta.config";
import { useNavigate } from "react-router-dom";

const oktaAuth = new OktaAuth(oktaConfig);

ReactDOM.createRoot(document.getElementById("root")).render(
  <GoogleOAuthProvider clientId={import.meta.env.VITE_GOOGLE_CLIENT_ID}>
    <App oktaAuth={oktaAuth} />
  </GoogleOAuthProvider>
);
