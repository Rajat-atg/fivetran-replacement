import React from "react";
import spinnerIcon from "@/assets/icons/spinner.svg";

const LoadingSpinner = ({ size = 18, message = "" }) => (
  <div className="loading-spinner">
    <img src={spinnerIcon} width={size} height={size} alt="loading" />
    {message && <span className="loading-spinner__message">{message}</span>}
  </div>
);

export default LoadingSpinner;
