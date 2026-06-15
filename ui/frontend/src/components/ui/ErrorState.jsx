import React from "react";
import AppButton from "./AppButton";

const ErrorState = ({ message = "Something went wrong.", onRetry = null }) => (
  <div className="error-state">
    <span className="error-state__icon">⚠️</span>
    <span className="error-state__message">{message}</span>
    {onRetry && (
      <AppButton variant="secondary" size="small" onClick={onRetry}>
        Retry
      </AppButton>
    )}
  </div>
);

export default ErrorState;
