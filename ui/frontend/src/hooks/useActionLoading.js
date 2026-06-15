import { useState, useCallback } from "react";

const useActionLoading = () => {
  const [actionLoading, setActionLoading] = useState(null);

  const startLoading = useCallback((key) => setActionLoading(key), []);
  const stopLoading  = useCallback(() => setActionLoading(null), []);
  const isLoading    = useCallback(
    (key) => actionLoading === key,
    [actionLoading]
  );

  return { actionLoading, startLoading, stopLoading, isLoading };
};

export default useActionLoading;
