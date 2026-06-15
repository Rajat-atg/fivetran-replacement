import React, { useEffect } from "react";
import { useNavigate, useLocation } from "react-router-dom";
import UnifiedDashboardV2 from "./UnifiedDashboardV2";

/**
 * Overview Page - shows Stream or Batch UI with consistent dark theme
 */
const OverviewPage = () => {
  const location = useLocation();
  const navigate = useNavigate();
  const queryParams = new URLSearchParams(location.search);

  // If no tab specified, default to stream
  useEffect(() => {
    if (!queryParams.get("tab")) {
      navigate("/overview?tab=stream", { replace: true });
    }
  }, []);

  return <UnifiedDashboardV2 />;
};

export default OverviewPage;
