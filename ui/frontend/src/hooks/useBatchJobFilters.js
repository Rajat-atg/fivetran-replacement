import { useState, useMemo } from "react";

const useBatchJobFilters = ({ batchJobs, selectedConnector, statusFilter }) => {
  const [batchJobSearch, setBatchJobSearch] = useState("");
  const [batchDagFilter, setBatchDagFilter] = useState("All");
  const [batchLoadFilter, setBatchLoadFilter] = useState("All");
  const [batchScheduleFilter, setBatchScheduleFilter] = useState("All");

  const batchDagOptions = useMemo(
    () => ["All", ...Array.from(new Set(batchJobs.map((job) => job.dagId).filter(Boolean))).sort()],
    [batchJobs]
  );

  const batchLoadOptions = useMemo(
    () => ["All", ...Array.from(new Set(batchJobs.map((job) => job.loadType).filter(Boolean))).sort()],
    [batchJobs]
  );

  const batchScheduleOptions = useMemo(
    () => ["All", ...Array.from(new Set(batchJobs.map((job) => job.schedule).filter(Boolean))).sort()],
    [batchJobs]
  );

  const filteredBatchJobs = useMemo(() => {
    let jobs = batchJobs;
    
    if (selectedConnector) {
      jobs = jobs.filter((job) => job.connectionId === selectedConnector);
    }
    
    if (statusFilter !== "All") {
      jobs = jobs.filter((job) => job.status === statusFilter);
    }
    
    if (batchDagFilter !== "All") {
      jobs = jobs.filter((job) => job.dagId === batchDagFilter);
    }
    
    if (batchLoadFilter !== "All") {
      jobs = jobs.filter((job) => job.loadType === batchLoadFilter);
    }
    
    if (batchScheduleFilter !== "All") {
      jobs = jobs.filter((job) => job.schedule === batchScheduleFilter);
    }
    
    const search = batchJobSearch.trim().toLowerCase();
    if (search) {
      jobs = jobs
        .map((job) => {
          const jobText = [
            job.jobId,
            job.job_id,
            job.dagId,
            job.name,
            job.loadType,
            job.schedule,
            job.connector,
            job.connectionId,
            job.status,
          ].join(" ").toLowerCase();
          
          const tables = (job.tables || []).filter((table) => {
            const tableText = [
              jobText,
              table.name,
              table.destination,
              table.status,
              table.nextRun,
              table.lastRows,
              table.tableConfigId,
              table.table_config_id,
              table.loadType,
            ].join(" ").toLowerCase();
            return tableText.includes(search);
          });
          
          return { ...job, tables };
        })
        .filter((job) => (job.tables || []).length > 0);
    }
    
    return jobs;
  }, [batchJobs, selectedConnector, statusFilter, batchDagFilter, batchLoadFilter, batchScheduleFilter, batchJobSearch]);

  return {
    batchJobSearch,
    setBatchJobSearch,
    batchDagFilter,
    setBatchDagFilter,
    batchLoadFilter,
    setBatchLoadFilter,
    batchScheduleFilter,
    setBatchScheduleFilter,
    batchDagOptions,
    batchLoadOptions,
    batchScheduleOptions,
    filteredBatchJobs,
  };
};

export default useBatchJobFilters;
