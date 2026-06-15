import { useEffect, useState } from "react";
import { useNavigate } from "react-router-dom";
import { getBatchJob } from "@/services/batchApi";
import { getEnvironments } from "@/services/environmentsApi";
import { getPipelinesByType } from "@/services/pipelineApi";
import { ROUTES } from "@/utils/constants";
import { AppButton } from "@/components/ui";
import "./BatchJobsListPage.css";

/**
 * BatchJobsListPage
 * 
 * Lists all batch jobs in the system with their status, table counts, and configuration.
 * Allows users to view job details, edit configurations, and manage jobs.
 */
const BatchJobsListPage = () => {
  const navigate = useNavigate();
  const [jobs, setJobs] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [selectedEnv, setSelectedEnv] = useState(null);
  const [environments, setEnvironments] = useState([]);

  useEffect(() => {
    loadEnvironments();
  }, []);

  useEffect(() => {
    if (selectedEnv) {
      loadJobs();
    }
  }, [selectedEnv]);

  const loadEnvironments = async () => {
    try {
      const data = await getEnvironments();
      setEnvironments(data || []);
      if (data?.length > 0) {
        setSelectedEnv(data[0].env_id);
      }
    } catch (err) {
      // Non-critical error
    }
  };

  const loadJobs = async () => {
    setLoading(true);
    setError(null);
    try {
      // Get all pipelines of type 'batch'
      const data = await getPipelinesByType(selectedEnv, "batch");
      
      const pipelines = data?.pipelines || [];
      
      // Fetch detailed job info for each pipeline
      const jobDetails = await Promise.all(
        pipelines.map(async (p) => {
          try {
            const jobRes = await getBatchJob(p.pipeline_id);
            return jobRes.exists ? { ...p, ...jobRes.job } : p;
          } catch (err) {
            return p;
          }
        })
      );
      
      setJobs(jobDetails);
    } catch (err) {
      setError(err?.response?.data?.detail || err.message || "Failed to load jobs");
    } finally {
      setLoading(false);
    }
  };

  const handleViewJob = (jobId) => {
    navigate(`${ROUTES.BATCH_JOBS}/${jobId}`);
  };

  const handleEditJob = (jobId) => {
    navigate(`${ROUTES.BATCH_JOBS}/${jobId}/edit`);
  };

  const handleCreateNew = () => {
    navigate(ROUTES.BATCH_SOURCE);
  };

  if (loading) {
    return (
      <div className="batch-jobs-list-page">
        <div className="batch-jobs-list-header">
          <h2 className="batch-jobs-list-title">📦 Batch Jobs</h2>
        </div>
        <div className="batch-jobs-list-loading">
          <span className="batch-jobs-list-spinner" />
          <p>Loading jobs...</p>
        </div>
      </div>
    );
  }

  if (error) {
    return (
      <div className="batch-jobs-list-page">
        <div className="batch-jobs-list-header">
          <h2 className="batch-jobs-list-title">📦 Batch Jobs</h2>
        </div>
        <div className="batch-jobs-list-error">
          ❌ {error}
        </div>
        <AppButton variant="primary" onClick={loadJobs}>
          🔄 Retry
        </AppButton>
      </div>
    );
  }

  return (
    <div className="batch-jobs-list-page">
      <div className="batch-jobs-list-header">
        <div className="batch-jobs-list-header-left">
          <h2 className="batch-jobs-list-title">📦 Batch Jobs</h2>
          <p className="batch-jobs-list-subtitle">
            Manage your batch data pipeline jobs
          </p>
        </div>
        <AppButton variant="primary" onClick={handleCreateNew}>
          + New Batch Job
        </AppButton>
      </div>

      {/* Environment selector */}
      {environments.length > 1 && (
        <div className="batch-jobs-list-env-selector">
          <label className="batch-jobs-list-env-label">
            Environment:
          </label>
          <select
            value={selectedEnv || ""}
            onChange={(e) => setSelectedEnv(e.target.value)}
            className="batch-jobs-list-env-select"
          >
            {environments.map((env) => (
              <option key={env.env_id} value={env.env_id}>
                {env.name}
              </option>
            ))}
          </select>
        </div>
      )}

      {/* Jobs list */}
      {jobs.length === 0 ? (
        <div className="batch-jobs-list-empty">
          <div className="batch-jobs-list-empty-icon">📭</div>
          <p className="batch-jobs-list-empty-title">No batch jobs found</p>
          <p className="batch-jobs-list-empty-subtitle">
            Create your first batch job to get started
          </p>
          <AppButton variant="primary" onClick={handleCreateNew}>
            + Create Batch Job
          </AppButton>
        </div>
      ) : (
        <div className="batch-jobs-list-grid">
          {jobs.map((job) => (
            <div key={job.job_id || job.pipeline_id} className="batch-jobs-list-card">
              <div className="batch-jobs-list-card-header">
                <div className="batch-jobs-list-card-title-row">
                  <h3 className="batch-jobs-list-card-title">{job.name}</h3>
                  <span className={`batch-jobs-list-card-status ${job.active ? 'active' : 'inactive'}`}>
                    {job.active ? "Active" : "Inactive"}
                  </span>
                  {job.state && (
                    <span className="batch-jobs-list-card-state">
                      {job.state}
                    </span>
                  )}
                </div>
              </div>

              <div className="batch-jobs-list-card-info">
                <div className="batch-jobs-list-card-info-item">
                  <div className="batch-jobs-list-card-info-label">Job ID</div>
                  <code className="batch-jobs-list-card-info-value">
                    {(job.job_id || job.pipeline_id)?.slice(0, 8)}...
                  </code>
                </div>

                {job.derived_dag_id_prefix && (
                  <div className="batch-jobs-list-card-info-item">
                    <div className="batch-jobs-list-card-info-label">DAG Prefix</div>
                    <code className="batch-jobs-list-card-info-value success">
                      {job.derived_dag_id_prefix}
                    </code>
                  </div>
                )}

                <div className="batch-jobs-list-card-info-item">
                  <div className="batch-jobs-list-card-info-label">Tables</div>
                  <span className="batch-jobs-list-card-info-value">
                    {job.table_count || 0} table{job.table_count !== 1 ? "s" : ""}
                  </span>
                </div>

                {job.service_account && (
                  <div className="batch-jobs-list-card-info-item">
                    <div className="batch-jobs-list-card-info-label">Service Account</div>
                    <span className="batch-jobs-list-card-info-value">
                      {job.service_account.split("@")[0]}
                    </span>
                  </div>
                )}

                {job.dataflow_region && (
                  <div className="batch-jobs-list-card-info-item">
                    <div className="batch-jobs-list-card-info-label">Region</div>
                    <span className="batch-jobs-list-card-info-value">{job.dataflow_region}</span>
                  </div>
                )}

                {job.schedule && (
                  <div className="batch-jobs-list-card-info-item">
                    <div className="batch-jobs-list-card-info-label">Schedule</div>
                    <code className="batch-jobs-list-card-info-value">
                      {job.schedule}
                    </code>
                  </div>
                )}
              </div>

              <div className="batch-jobs-list-card-actions">
                <AppButton
                  variant="ghost"
                  onClick={() => handleViewJob(job.job_id || job.pipeline_id)}
                  size="small"
                >
                  View
                </AppButton>
                <AppButton
                  variant="secondary"
                  onClick={() => handleEditJob(job.job_id || job.pipeline_id)}
                  size="small"
                >
                  Edit
                </AppButton>
              </div>
            </div>
          ))}
        </div>
      )}
    </div>
  );
};

export default BatchJobsListPage;
