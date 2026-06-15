import { useState, useEffect, useCallback, useMemo, useRef } from "react";
import { useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { Modal, message } from "antd";
import { ROUTES, STORAGE_KEYS } from "@/utils/constants";
import { createDestination, getDestinations, updateDestination } from "@/services/batchApi";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import { selectCurrentEnvironment } from "@/features/environments/environmentsSlice";
import { batchDestinationName } from "@/utils/logicalNames";
import { AppButton } from "@/components/ui";
import "./BatchDestinationPage.css";

/* ── Icons ─────────────────────────────────────────────────────────────────── */
const DestIcon = () => (
  <svg width="22" height="22" viewBox="0 0 22 22" fill="none">
    <path d="M11 2v13M7 11l4 4 4-4" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
    <path d="M3 18h16" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
  </svg>
);

const BqIcon = () => (
  <svg width="20" height="20" viewBox="0 0 20 20" fill="none">
    <rect x="2" y="2" width="16" height="16" rx="3" stroke="#4A90E2" strokeWidth="1.4" />
    <path d="M6 14V9M10 14V6M14 14v-3" stroke="#4A90E2" strokeWidth="1.5" strokeLinecap="round" />
  </svg>
);

const PlusIcon = () => (
  <svg width="16" height="16" viewBox="0 0 16 16" fill="none">
    <path d="M8 3v10M3 8h10" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" />
  </svg>
);

/* ── Destination Card ────────────────────────────────────────────────────────── */
const DestCard = ({ dest, onEdit }) => {
  const name    = dest.name || dest.pipeline_id || "Untitled";
  const type    = dest.destination_type || "BigQuery";
  const project = dest.target_project || "—";
  const datasetMode = dest.use_source_schema_names === false ? "Custom per schema" : "Source schema names";
  const location= dest.target_region || dest.target_config?.location || dest.location || dest.region || "—";
  const tables  = dest.target_table_count ?? dest.table_count ?? "—";

  return (
    <div className="bdp-card">
      <div className="bdp-card-header">
        <div className="bdp-card-icon-wrap">
          <BqIcon />
        </div>
        <div className="bdp-card-info">
          <div className="bdp-card-name">{name}</div>
          <div className="bdp-card-tag">{type}</div>
        </div>
      </div>
      <div className="bdp-card-body">
        {[
          { label: type === "BigQuery" ? "Project" : "Target", value: project  },
          { label: type === "BigQuery" ? "Dataset Mode" : "Namespace", value: datasetMode  },
          { label: "Location", value: location },
          { label: "Tables",   value: tables   },
        ].map(row => (
          <div key={row.label} className="bdp-row">
            <span className="bdp-row-label">{row.label}</span>
            <span className="bdp-row-value">{row.value}</span>
          </div>
        ))}
      </div>
      <AppButton
        variant="secondary"
        onClick={() => onEdit(dest)}
        className="bdp-card-edit-btn"
      >
        Edit
      </AppButton>
    </div>
  );
};

/* ── Empty placeholder card ─────────────────────────────────────────────────── */
const EmptyDestCard = ({ onAdd }) => (
  <div className="bdp-card bdp-card--empty" onClick={onAdd}>
    <div className="bdp-empty-add">
      <span className="bdp-empty-plus"><PlusIcon /></span>
      <span>Configure Destination</span>
    </div>
  </div>
);

/* ── Main Page ──────────────────────────────────────────────────────────────── */
const BatchDestinationPage = () => {
  const navigate = useNavigate();
  const currentEnvironment = useSelector(selectCurrentEnvironment);
  const [destinations, setDestinations] = useState([]);
  const [loading, setLoading]           = useState(true);
  const [createOpen, setCreateOpen]     = useState(false);
  const [creating, setCreating]         = useState(false);
  const [newName, setNewName]           = useState("");
  const [newProject, setNewProject]     = useState("");
  const [newRegion, setNewRegion]       = useState("asia-south1");
  const [useSourceSchemas, setUseSourceSchemas] = useState(true);
  const [editingDestination, setEditingDestination] = useState(null);
  const previousAutoDestinationName = useRef("");

  const fetchDestinations = useCallback(async () => {
    try {
      setLoading(true);
      const envId = getCurrentEnvironmentId();
      const data = await getDestinations(envId);
      setDestinations(data?.destinations || data || []);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => { fetchDestinations(); }, [fetchDestinations]);

  const autoDestinationName = useMemo(() => batchDestinationName({
    environment: currentEnvironment,
    destinationType: "BigQuery",
    project: newProject,
  }), [currentEnvironment, newProject]);

  useEffect(() => {
    if (editingDestination?.destination_id || !autoDestinationName) {
      return;
    }

    const currentName = newName.trim();
    const previousName = previousAutoDestinationName.current;
    if ((!currentName || currentName === previousName) && currentName !== autoDestinationName) {
      previousAutoDestinationName.current = autoDestinationName;
      setNewName(autoDestinationName);
    }
  }, [autoDestinationName, editingDestination, newName]);

  const resetCreateForm = () => {
    previousAutoDestinationName.current = "";
    setNewName("");
    setNewProject("");
    setNewRegion("asia-south1");
    setUseSourceSchemas(true);
    setEditingDestination(null);
  };

  const openEditDestination = (destination) => {
    setEditingDestination(destination);
    setNewName(destination.name || "");
    setNewProject(destination.target_project || "");
    setNewRegion(destination.target_region || destination.target_config?.location || "asia-south1");
    setUseSourceSchemas(destination.use_source_schema_names !== false);
    setCreateOpen(true);
  };

  const handleCreateDestination = async (event) => {
    event.preventDefault();
    const envId = getCurrentEnvironmentId();
    if (!envId) {
      message.error("Select an environment before creating a destination.");
      return;
    }

    setCreating(true);
    try {
      const payload = {
        env_id: envId,
        name: newName.trim() || batchDestinationName({
          environment: currentEnvironment,
          destinationType: "BigQuery",
          project: newProject,
        }),
        destination_type: "BigQuery",
        target_project: newProject,
        target_region: newRegion || "asia-south1",
        use_source_schema_names: useSourceSchemas,
        target_dataset: null,
        target_staging_dataset: null,
        target_config: { use_source_schema_names: useSourceSchemas },
        created_by: "ui",
      };
      if (editingDestination?.destination_id) {
        await updateDestination(editingDestination.destination_id, payload);
        message.success("Destination updated");
      } else {
        await createDestination(payload);
        message.success("Destination created");
      }
      setCreateOpen(false);
      resetCreateForm();
      fetchDestinations();
    } catch (err) {
      message.error(err.response?.data?.detail || err.message || "Failed to create destination");
    } finally {
      setCreating(false);
    }
  };

  return (
    <div className="bdp-page">

      {/* ── Header ─────────────────────────────────────────── */}
      <div className="bdp-header">
        <div className="bdp-header-left">
          <div className="bdp-header-icon"><DestIcon /></div>
          <div>
            <h1 className="bdp-title">Destination</h1>
            <p className="bdp-subtitle">Targets configured for your batch pipelines</p>
          </div>
        </div>
        <div className="bdp-header-actions">
          <AppButton
            variant="secondary"
            onClick={() => setCreateOpen(true)}
            icon={<PlusIcon />}
          >
            New Destination
          </AppButton>
          <AppButton
            variant="primary"
            onClick={() => {
              localStorage.removeItem(STORAGE_KEYS.BATCH_CONNECTION_ID);
              localStorage.removeItem(STORAGE_KEYS.BATCH_RDS_CONNECTION_DRAFT);
              navigate(ROUTES.BATCH_SOURCE);
            }}
            icon={<PlusIcon />}
          >
            New Pipeline
          </AppButton>
        </div>
      </div>

      {/* ── Info banner ────────────────────────────────────── */}
      <div className="bdp-info-banner">
        <svg width="15" height="15" viewBox="0 0 15 15" fill="none" style={{ flexShrink: 0 }}>
          <circle cx="7.5" cy="7.5" r="6.5" stroke="#4A90E2" strokeWidth="1.3" />
          <path d="M7.5 5v.5M7.5 7v3.5" stroke="#4A90E2" strokeWidth="1.5" strokeLinecap="round" />
        </svg>
        <span>
          Destinations are automatically provisioned as BigQuery datasets when you deploy a batch pipeline.
          BigQuery destinations create isolated tables in your configured project and per-schema datasets.
        </span>
      </div>

      {/* ── Grid ───────────────────────────────────────────── */}
      {loading ? (
        <div className="bdp-loading">
          <div className="bdp-spinner" />
          <span>Loading destinations…</span>
        </div>
      ) : (
        <div className="bdp-grid">
          {destinations.length === 0 ? (
            <EmptyDestCard onAdd={() => setCreateOpen(true)} />
          ) : (
            destinations.map(d => (
              <DestCard
                key={d.destination_id || d.pipeline_id || d.id}
                dest={d}
                onEdit={openEditDestination}
              />
            ))
          )}
        </div>
      )}

      <Modal
        open={createOpen}
        title={editingDestination ? "Edit BigQuery Destination" : "Create BigQuery Destination"}
        okText={editingDestination ? "Save" : "Create"}
        confirmLoading={creating}
        onOk={() => document.getElementById("bdp-create-destination-submit")?.click()}
        onCancel={() => {
          setCreateOpen(false);
          resetCreateForm();
        }}
      >
        <form className="bdp-create-form" onSubmit={handleCreateDestination}>
          <label>
            Name
            <input value={newName} onChange={(event) => setNewName(event.target.value)} placeholder="Auto: Dev GCP BigQuery Analytics" />
            <span style={{ display: "block", marginTop: 5, fontSize: 12, color: "var(--text-tertiary)", lineHeight: 1.4 }}>
              Auto-updates as details change using &lt;Env&gt; &lt;Cloud&gt; &lt;Destination type&gt; &lt;Destination name&gt;. You can edit it anytime.
            </span>
          </label>
          <label>
            GCP Project ID
            <input required value={newProject} onChange={(event) => setNewProject(event.target.value)} placeholder="my-project-id" />
          </label>
          <label>
            BigQuery Region
            <input required value={newRegion} onChange={(event) => setNewRegion(event.target.value)} placeholder="asia-south1" />
          </label>
          <label className="bdp-create-check">
            <input
              type="checkbox"
              checked={useSourceSchemas}
              onChange={(event) => setUseSourceSchemas(event.target.checked)}
            />
            Use source schema names as BigQuery datasets
          </label>
          <button id="bdp-create-destination-submit" type="submit" style={{ display: "none" }} />
        </form>
      </Modal>

    </div>
  );
};

export default BatchDestinationPage;
