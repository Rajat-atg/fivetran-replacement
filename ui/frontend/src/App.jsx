import { BrowserRouter } from "react-router-dom";
import { Provider } from "react-redux";
import store from "./app/store";
import ThemeProvider from "./theme/ThemeProvider";
import AppRoutes from "./routes/AppRoutes";
import { Security } from "@okta/okta-react";
import { useNavigate } from "react-router-dom";
import { setOktaAuthInstance } from "./services/axiosInstance";
import { useEffect } from "react";
import { ROUTES } from "./utils/constants";
import "./styles/global.css";
// import "./styles/variables.css"

const AppWithSecurity = ({ oktaAuth }) => {
  const navigate = useNavigate();
  
  // Set oktaAuth instance for axios interceptor
  useEffect(() => {
    setOktaAuthInstance(oktaAuth);
  }, [oktaAuth]);
  
  const restoreOriginalUri = (_oktaAuth, originalUri) => {
    const originalUrl = originalUri
      ? new URL(originalUri, window.location.origin)
      : null;
    const originalPath = originalUrl
      ? `${originalUrl.pathname}${originalUrl.search}${originalUrl.hash}`
      : "";
    const targetUri =
      !originalPath || originalUrl.pathname === ROUTES.LOGIN || originalUrl.pathname === ROUTES.SIGNUP
        ? ROUTES.DASHBOARD
        : originalPath;

    navigate(targetUri, { replace: true });
  };

  return (
    <Security oktaAuth={oktaAuth} restoreOriginalUri={restoreOriginalUri}>
      <ThemeProvider>
        <AppRoutes />
      </ThemeProvider>
    </Security>
  );
};
const App = ({ oktaAuth }) => {
  return (
    <Provider store={store}>
        <BrowserRouter>
        <AppWithSecurity oktaAuth={oktaAuth} />
      </BrowserRouter>
    </Provider>
  );
};

export default App;
