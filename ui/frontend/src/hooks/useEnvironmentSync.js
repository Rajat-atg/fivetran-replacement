import { useEffect } from "react";
import { useSelector, useDispatch } from "react-redux";
import { selectSelectedEnvironmentId } from "../features/environments/environmentsSlice";
import { setEnvironmentId } from "../features/batch/batchPipelineSlice";

/**
 * Hook to automatically sync the selected environment ID with batch pipeline state
 */
export const useEnvironmentSync = () => {
  const dispatch = useDispatch();
  const selectedEnvironmentId = useSelector(selectSelectedEnvironmentId);

  useEffect(() => {
    if (selectedEnvironmentId) {
      dispatch(setEnvironmentId(selectedEnvironmentId));
    }
  }, [selectedEnvironmentId, dispatch]);

  return selectedEnvironmentId;
};