import React from "react";
import LoadingSpinner from "./LoadingSpinner";
import EmptyState from "./EmptyState";
import ErrorState from "./ErrorState";

const AsyncStateWrapper = ({
  loading,
  error,
  isEmpty,
  emptyMessage = "No data found.",
  emptyIcon = "📭",
  loadingMessage = "",
  onRetry,
  children,
}) => {
  if (loading) return <LoadingSpinner message={loadingMessage} />;
  if (error)   return <ErrorState message={error} onRetry={onRetry} />;
  if (isEmpty) return <EmptyState icon={emptyIcon} message={emptyMessage} />;
  return children;
};

export default AsyncStateWrapper;
