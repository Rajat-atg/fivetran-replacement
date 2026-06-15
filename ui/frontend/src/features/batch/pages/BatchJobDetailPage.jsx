import { useEffect, useState } from "react";
import { useParams, useNavigate } from "react-router-dom";
import { getBatchJob, getBatchJobTables, updateBatchJob } from "@/services/batchApi";
import { ROUTES } from "@/utils/constants";
import { AppButton } from "@/components/ui";
import "./BatchJobDetailPage.css";

/**
 * BatchJobDetailPage
 * 
 * View and edit a single batch job's configuration.
 * Supports updating job-level settings and table-level configurations.
 */
const BatchJobDetailPage = () => {
  const { jobId } = useParams();
  const navigate = useNavigate();
  const [job, setJob] = useState(null);
  const [tables, setTables] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [editing, setEditing] = useState(false);
  const [saving, setSaving] = useState(false);
  const [saveMessage, setSaveMessage] = useState(null);

  // Editable fields
  const [machineType, setMachineType] = useState("");
  const [numWorkers, setNumWorkers] = useState(2);
  const [maxWorkers, setMaxWorkers] = useState(10);
  const [schedule, setSchedule] = useState("");
  const [autoDowngradeEnabled, setAutoDowngradeEnabled] = useState(true);

  useEffect(() => {
    loadJobDetails();
  }, [jobId]);

  const loadJobDetails = async () => {
    setLoading(true);
    setError(null);
    try {
      // Get job details
      const jobRes = await getBatchJob(jobId);
      if (!jobRes.exists) {
        setError("Job not found");
        setLoading(false);
        return;
      }

      setJob(jobRes.job);
      setMachineType(jobRes.job.machine_type || "n2-standard-4");
      setNumWorkers(jobRes.job.num_workers || 2);
      setMaxWorkers(jobRes.job.max_workers || 10);
      setSchedule(jobRes.job.schedule || "");
      setAutoDowngradeEnabled(jobRes.job.auto_downgrade_enabled !== false);

      // Get tables for this job
      try {
        const tablesData = await getBatchJobTables(jobId);
        setTables(tablesData?.tables || []);
      } catch (err) {
        // Tables load failure is non-critical
      }
    } catch (err) {
      setError(err?.response?.data?.detail || err.message || "Failed to load job");
    } finally {
      setLoading(false);
    }
  };

  const handleSave = async () => {
    setSaving(true);
    setSaveMessage(null);
    try {
      const updates = {
        machine_type: machineType,
        num_workers: parseInt(numWorkers, 10),
        max_workers: parseInt(maxWorkers, 10),
        auto_downgrade_enabled: autoDowngradeEnabled,
      };

      // Schedule remains editable; execution region is destination-owned.
      if (schedule !== job.schedule) {
        updates.new_schedule = schedule;
      }

      const result = await updateBatchJob(jobId, updates);
      
      setSaveMessage({
        type: "success",
        text: `Updated ${result.updated_fields.length} field(s). ${
          result.dags_regenerated.length > 0
            ? `Regenerated ${result.dags_regenerated.length} DAG(s).`
            : ""
        }`,
      });
      
      setEditing(false);
      
      // Reload job details
      await loadJobDetails();
    } catch (err) {
      setSaveMessage({
        type: "error",
        text: err?.response?.data?.detail || err.message || "Failed to update job",
      });
    } finally {
      setSaving(false);
    }
  };

  const handleCancel = () => {
    setEditing(false);
    // Reset to original values
    setMachineType(job.machine_type || "n2-standard-4");
    setNumWorkers(job.num_workers || 2);
    setMaxWorkers(job.max_workers || 10);
    setSchedule(job.schedule || "");
    setAutoDowngradeEnabled(job.auto_downgrade_enabled !== false);
    setSaveMessage(null);
  };

  if (loading) {
    return (
      <div className="batch-job-detail-page">
        <div className="batch-job-detail-loading">
          <span className="batch-job-detail-spinner" />
          <p>Loading job details...</p>
        </div>
      </div>
    );
  }

  if (error) {
    return (
      <div className="batch-job-detail-page">
        <div className="batch-job-detail-error">❌ {error}</div>
        <AppButton variant="primary" onClick={() => navigate(ROUTES.BATCH_JOBS)}>
          ← Back to Jobs
        </AppButton>
      </div>
    );
  }

  if (!job) {
    return null;
  }

  return (
    <div className="batch-job-detail-page">
      {/* Header */}
      <div className="batch-job-detail-header">
        <div className="batch-job-detail-header-left">
          <AppButton
            variant="ghost"
            onClick={() => navigate(ROUTES.BATCH_JOBS)}
            className="batch-job-detail-back-btn"
          >
            ← Back to Jobs
          </AppButton>
          <h2 className="batch-job-detail-title">{job.name || "Batch Job"}</h2>
          <div className="batch-job-detail-tags">
            <span className={`batch-job-detail-tag ${job.active ? 'active' : 'inactive'}`}>
              {job.active ? "Active" : "Inactive"}
            </span>
            {job.state && (
              <span className="batch-job-detail-tag state">
                {job.state}
              </span>
            )}
          </div>
        </div>
        {!editing && (
          <AppButton variant="primary" onClick={() => setEditing(true)}>
            ✏️ Edit Configuration
          </AppButton>
        )}
      </div>

      {/* Save message */}
      {saveMessage && (
        <div className={`batch-job-detail-message ${saveMessage.type}`}>
          {saveMessage.type === "success" ? "✓" : "❌"} {saveMessage.text}
        </div>
      )}

      {/* Job Info */}
      <div className="batch-job-detail-card">
        <p className="batch-job-detail-card-title">📋 Job Information</p>
        <div className="batch-job-detail-info-grid">
          <div className="batch-job-detail-info-item">
            <div className="batch-job-detail-info-label">Job ID</div>
            <code className="batch-job-detail-info-value primary">{job.job_id}</code>
          </div>
          <div className="batch-job-detail-info-item">
            <div className="batch-job-detail-info-label">DAG Prefix</div>
            <code className="batch-job-detail-info-value success">
              {job.derived_dag_id_prefix || "—"}
            </code>
          </div>
          <div className="batch-job-detail-info-item">
            <div className="batch-job-detail-info-label">Service Account</div>
            <span className="batch-job-detail-info-value">{job.service_account}</span>
          </div>
          <div className="batch-job-detail-info-item">
            <div className="batch-job-detail-info-label">Tables</div>
            <span className="batch-job-detail-info-value">
              {job.table_count || 0} table{job.table_count !== 1 ? "s" : ""}
            </span>
          </div>
        </div>
      </div>

      {/* Configuration */}
      <div className="batch-job-detail-card">
        <div className="batch-job-detail-card-header">
          <p className="batch-job-detail-card-title">⚙️ Configuration</p>
          {editing && (
            <div className="batch-job-detail-card-actions">
              <AppButton
                variant="ghost"
                onClick={handleCancel}
                disabled={saving}
                size="small"
              >
                Cancel
              </AppButton>
              <AppButton
                variant="primary"
                onClick={handleSave}
                loading={saving}
                size="small"
              >
                💾 Save Changes
              </AppButton>
            </div>
          )}
        </div>

        <div className="batch-job-detail-config-grid">
          {/* Machine Type */}
          <div className="batch-job-detail-config-item">
            <label className="batch-job-detail-config-label">
              Machine Type
            </label>
            {editing ? (
              <input
                type="text"
                value={machineType}
                onChange={(e) => setMachineType(e.target.value)}
                className="batch-job-detail-input"
                placeholder="n2-standard-4"
              />
            ) : (
              <span className="batch-job-detail-config-value">{machineType}</span>
            )}
          </div>

          {/* Num Workers */}
          <div className="batch-job-detail-config-item">
            <label className="batch-job-detail-config-label">
              Initial Workers
            </label>
            {editing ? (
              <input
                type="number"
                value={numWorkers}
                onChange={(e) => setNumWorkers(e.target.value)}
                className="batch-job-detail-input"
                min="1"
              />
            ) : (
              <span className="batch-job-detail-config-value">{numWorkers}</span>
            )}
          </div>

          {/* Max Workers */}
          <div className="batch-job-detail-config-item">
            <label className="batch-job-detail-config-label">
              Max Workers
            </label>
            {editing ? (
              <input
                type="number"
                value={maxWorkers}
                onChange={(e) => setMaxWorkers(e.target.value)}
                className="batch-job-detail-input"
                min="1"
              />
            ) : (
              <span className="batch-job-detail-config-value">{maxWorkers}</span>
            )}
          </div>

          {/* Schedule */}
          <div className="batch-job-detail-config-item">
            <label className="batch-job-detail-config-label">
              Default Schedule
            </label>
            {editing ? (
              <input
                type="text"
                value={schedule}
                onChange={(e) => setSchedule(e.target.value)}
                className="batch-job-detail-input"
                placeholder="0 2 * * *"
              />
            ) : (
              <code className="batch-job-detail-config-value">{schedule || "—"}</code>
            )}
          </div>

          {/* Destination-owned execution region */}
          <div className="batch-job-detail-config-item">
            <label className="batch-job-detail-config-label">
              Execution Region
            </label>
            <span className="batch-job-detail-config-value">
              {job.dataflow_region || "Not configured on destination"}
            </span>
          </div>

          {/* Auto Downgrade */}
          <div className="batch-job-detail-config-item">
            <label className="batch-job-detail-config-label">
              Auto Downgrade
            </label>
            {editing ? (
              <label className="batch-job-detail-checkbox">
                <input
                  type="checkbox"
                  checked={autoDowngradeEnabled}
                  onChange={(e) => setAutoDowngradeEnabled(e.target.checked)}
                />
                Enable large-to-small routing changes
              </label>
            ) : (
              <span className="batch-job-detail-config-value">
                {autoDowngradeEnabled ? "Enabled" : "Disabled"}
              </span>
            )}
          </div>
        </div>
      </div>

      {/* Tables */}
      {tables.length > 0 && (
        <div className="batch-job-detail-card">
          <p className="batch-job-detail-card-title">📊 Tables ({tables.length})</p>
          <div className="batch-job-detail-tables">
            {tables.map((table, i) => (
              <div key={i} className="batch-job-detail-table-item">
                <div className="batch-job-detail-table-source">
                  <code className="batch-job-detail-table-name">
                    {table.source_schema}.{table.source_table}
                  </code>
                  {table.load_type && (
                    <span className="batch-job-detail-table-tag">
                      {table.load_type}
                    </span>
                  )}
                  {table.scd_type && (
                    <span className="batch-job-detail-table-tag">
                      {table.scd_type}
                    </span>
                  )}
                </div>
                <div className="batch-job-detail-table-target">
                  → {table.target_dataset}.{table.target_table}
                </div>
              </div>
            ))}
          </div>
        </div>
      )}
    </div>
  );
};

export default BatchJobDetailPage;
