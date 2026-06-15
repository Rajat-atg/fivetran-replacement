import { useState, useCallback } from "react";
import { getSidebarPipelines } from "../services/pipelineApi";

export const useSidebarData = () => {
  const [pipelineCounts, setPipelineCounts] = useState({ stream: 0, batch: 0 });
  const [recentPipelines, setRecentPipelines] = useState([]);

  const fetchSidebarData = useCallback(async () => {
    try {
      const { streamList, batchList } = await getSidebarPipelines();

      setPipelineCounts({ stream: streamList.length, batch: batchList.length });

      // Combine, sort by last_run_at / created_at desc, take top 4
      const all = [
        ...streamList.map((p) => ({ ...p, _pType: "stream" })),
        ...batchList.map((p) => ({ ...p, _pType: "batch" })),
      ]
        .sort((a, b) => {
          const ta = new Date(a.last_run_at || a.created_at || 0).getTime();
          const tb = new Date(b.last_run_at || b.created_at || 0).getTime();
          return tb - ta;
        })
        .slice(0, 4);

      setRecentPipelines(all);
    } catch {
      // silently ignore sidebar fetch errors
    }
  }, []);

  return { pipelineCounts, recentPipelines, fetchSidebarData };
};
