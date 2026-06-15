import { useState, useEffect, useMemo, useRef } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { Input, Modal, message } from "antd";
import { SearchOutlined, PlusOutlined, DatabaseOutlined, EditOutlined } from "@ant-design/icons";
import { 
  setStep, 
  selectBatchConnection, 
  selectJobSettings,
  setDestinations,
  setDestinationsStatus,
  setSelectedDestination,
  setPatchDestinationStatus,
  hydrateSavedConnection,
  selectDestinations,
  selectDestinationsStatus,
  selectSelectedDestination,
  selectPatchDestinationStatus
} from "../batchPipelineSlice";
import { ROUTES } from "@/utils/constants";
import { selectCurrentEnvironment } from "@/features/environments/environmentsSlice";
import { batchDestinationName } from "@/utils/logicalNames";
import { AppButton } from "@/components/ui";
import BatchStepBar from "../components/BatchStepBar";
import { getDestinations, createDestination, updateDestination, patchConnectionDestination } from "@/services/batchApi";
import { getCurrentEnvironmentId } from "@/utils/environmentUtils";
import "./BatchDestinationSelectPage.css";

const BatchDestinationSelectPage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();
  
  const connection = useSelector(selectBatchConnection);
  const jobSettings = useSelector(selectJobSettings);
  const destinations = useSelector(selectDestinations);
  const destinationsStatus = useSelector(selectDestinationsStatus);
  const selectedDestination = useSelector(selectSelectedDestination);
  const patchStatus = useSelector(selectPatchDestinationStatus);
  const currentEnvironment = useSelector(selectCurrentEnvironment);
  
  const [search, setSearch] = useState("");
  const [isModalOpen, setIsModalOpen] = useState(false);
  const [isSubmitting, setIsSubmitting] = useState(false);
  
  // New destination form state
  const [newDestName, setNewDestName] = useState("");
  const [newDestType, setNewDestType] = useState("BigQuery");
  const [newDestTargetProject, setNewDestTargetProject] = useState("");
  const [newDestTargetRegion, setNewDestTargetRegion] = useState("asia-south1");
  const [newDestUseSourceSchemas, setNewDestUseSourceSchemas] = useState(true);
  const [newDestTargetDataset, setNewDestTargetDataset] = useState("");
  const [newDestConfig, setNewDestConfig] = useState({});
  const [editingDestination, setEditingDestination] = useState(null);
  const previousAutoDestinationName = useRef("");

  // Get env_id from connection or jobSettings, fallback to localStorage
  const envId = connection.env_id || jobSettings.env_id || getCurrentEnvironmentId();

  // Destination type configurations
  const DESTINATION_TYPES = {
    BigQuery: {
      primaryLabel: "GCP Project ID",
      primaryPlaceholder: "e.g. my-gcp-project-123",
      configFields: []
    },
    Snowflake: {
      primaryLabel: "Account",
      primaryPlaceholder: "e.g. xy12345.us-east-1",
      targetLabel: "Database",
      targetPlaceholder: "e.g. ANALYTICS_DB",
      configFields: [
        { key: "warehouse", label: "Warehouse", placeholder: "e.g. COMPUTE_WH", required: true },
        { key: "schema", label: "Schema", placeholder: "e.g. PUBLIC", required: true }
      ]
    },
    PostgreSQL: {
      primaryLabel: "Host",
      primaryPlaceholder: "e.g. postgres.example.com",
      targetLabel: "Database",
      targetPlaceholder: "e.g. analytics",
      configFields: [
        { key: "port", label: "Port", placeholder: "5432", required: false },
        { key: "schema", label: "Schema", placeholder: "public", required: false }
      ]
    },
    S3: {
      primaryLabel: "Bucket Name (optional)",
      primaryPlaceholder: "e.g. my-data-bucket",
      targetLabel: "Prefix/Path",
      targetPlaceholder: "e.g. data/raw/",
      configFields: [
        { key: "region", label: "AWS Region", placeholder: "us-east-1", required: true }
      ]
    }
  };

  const selectedTypeConfig = DESTINATION_TYPES[newDestType] || DESTINATION_TYPES.BigQuery;

  const autoDestinationName = useMemo(() => batchDestinationName({
    environment: currentEnvironment,
    destinationType: newDestType,
    project: newDestTargetProject,
    dataset: newDestTargetDataset,
  }), [currentEnvironment, newDestTargetDataset, newDestTargetProject, newDestType]);

  useEffect(() => {
    if (editingDestination?.destination_id || !autoDestinationName) {
      return;
    }

    const currentName = newDestName.trim();
    const previousName = previousAutoDestinationName.current;
    if ((!currentName || currentName === previousName) && currentName !== autoDestinationName) {
      previousAutoDestinationName.current = autoDestinationName;
      setNewDestName(autoDestinationName);
    }
  }, [autoDestinationName, editingDestination, newDestName]);

  const resetDestinationForm = () => {
    setEditingDestination(null);
    previousAutoDestinationName.current = "";
    setNewDestName("");
    setNewDestType("BigQuery");
    setNewDestTargetProject("");
    setNewDestTargetRegion("asia-south1");
    setNewDestUseSourceSchemas(true);
    setNewDestTargetDataset("");
    setNewDestConfig({});
  };

  const openCreateDestination = () => {
    resetDestinationForm();
    setIsModalOpen(true);
  };

  const openEditDestination = (destination) => {
    const config = destination.target_config || {};
    const destinationType = destination.destination_type || "BigQuery";
    setEditingDestination(destination);
    setNewDestName(destination.name || "");
    setNewDestType(destinationType);
    setNewDestTargetProject(destination.target_project || config.account || config.host || config.bucket || "");
    setNewDestTargetRegion(destination.target_region || config.location || "asia-south1");
    setNewDestUseSourceSchemas(destination.use_source_schema_names !== false);
    setNewDestTargetDataset(destination.target_dataset || config.database || config.prefix || "");
    setNewDestConfig(destinationType === "BigQuery" ? {} : { ...config });
    setIsModalOpen(true);
  };

  const loadDestinations = async () => {
    dispatch(setDestinationsStatus("loading"));
    try {
      const data = await getDestinations(envId);
      dispatch(setDestinations(data?.destinations || data || []));
      dispatch(setDestinationsStatus("success"));
    } catch (err) {
      dispatch(setDestinationsStatus("error"));
      message.error("Failed to load destinations");
    }
  };

  useEffect(() => {
    loadDestinations();
  }, [envId]);

  const handleDestinationSelect = async (destination) => {
    if (!connection.connection_id) {
      message.error("No connection ID found. Please go back and save your connection first.");
      return;
    }

    dispatch(setPatchDestinationStatus({ status: "loading" }));
    try {
      const patchedConnection = await patchConnectionDestination(connection.connection_id, destination.destination_id);
      dispatch(hydrateSavedConnection(patchedConnection));
      dispatch(setSelectedDestination(destination));
      dispatch(setPatchDestinationStatus({ 
        status: "success", 
        message: "Destination linked successfully" 
      }));
      message.success("Destination linked successfully");
      
      // Navigate to next step after successful patch
      dispatch(setStep("tables"));
      navigate(ROUTES.BATCH_TABLES);
    } catch (err) {
      const errorMsg = err.response?.data?.detail || err.message || "Failed to link destination";
      dispatch(setPatchDestinationStatus({ 
        status: "error", 
        message: errorMsg
      }));
      message.error(errorMsg);
    }
  };

  const handleCreateDestination = async (e) => {
    e.preventDefault();
    setIsSubmitting(true);
    try {
      const payload = {
        env_id: envId,
        name: newDestName.trim() || batchDestinationName({
          environment: currentEnvironment,
          destinationType: newDestType,
          project: newDestTargetProject,
          dataset: newDestTargetDataset,
        }),
        destination_type: newDestType,
        target_project: newDestTargetProject || null,
        target_region: newDestType === "BigQuery" ? (newDestTargetRegion || "asia-south1") : null,
        use_source_schema_names: newDestType === "BigQuery" ? newDestUseSourceSchemas : true,
        target_dataset: newDestType === "BigQuery" ? null : newDestTargetDataset,
        target_config: newDestType === "BigQuery"
          ? { use_source_schema_names: newDestUseSourceSchemas }
          : {},
        created_by: "ui",
      };

      // Add type-specific fields
      if (newDestType === "BigQuery") {
        payload.target_staging_dataset = null;
      } else if (newDestType === "Snowflake") {
        payload.target_config = {
          account: newDestTargetProject,
          database: newDestTargetDataset,
          warehouse: newDestConfig.warehouse,
          schema: newDestConfig.schema,
        };
      } else if (newDestType === "PostgreSQL") {
        payload.target_config = {
          host: newDestTargetProject,
          database: newDestTargetDataset,
          port: newDestConfig.port || "5432",
          schema: newDestConfig.schema || "public",
        };
      } else if (newDestType === "S3") {
        payload.target_config = {
          bucket: newDestTargetProject || undefined,
          prefix: newDestTargetDataset,
          region: newDestConfig.region,
        };
      }

      // Add any additional config
      if (Object.keys(newDestConfig).length > 0) {
        payload.target_config = { ...payload.target_config, ...newDestConfig };
      }

      if (editingDestination?.destination_id) {
        const updated = await updateDestination(editingDestination.destination_id, payload);
        if (selectedDestination?.destination_id === editingDestination.destination_id) {
          dispatch(setSelectedDestination(updated));
        }
        message.success("Destination updated successfully");
      } else {
        await createDestination(payload);
        message.success("Destination created successfully");
      }
      setIsModalOpen(false);
      resetDestinationForm();
      loadDestinations();
    } catch (err) {
      const errorDetail = err.response?.data?.detail;
      let errorMsg = "Failed to create destination";
      
      if (Array.isArray(errorDetail)) {
        // Pydantic validation error
        errorMsg = errorDetail.map(e => e.msg).join(", ");
      } else if (typeof errorDetail === "string") {
        errorMsg = errorDetail;
      }
      
      message.error(errorMsg);
    } finally {
      setIsSubmitting(false);
    }
  };

  const filtered = destinations.filter((d) => {
    const dName = d.name || "";
    return dName.toLowerCase().includes(search.toLowerCase());
  });

  const loading = destinationsStatus === "loading";
  const isPatching = patchStatus === "loading";

  return (
    <div className="batch-dest-select-page">
      <BatchStepBar currentStep="destination" />

      <div className="batch-dest-select-header">
        <h1 className="batch-dest-select-title">Select or Create Destination</h1>
        <p className="batch-dest-select-subtitle">
          Choose where to send your data or create a new destination for your batch pipeline.
        </p>
      </div>

      <div className="batch-dest-select-card">
        <div className="batch-dest-select-card-header">
          <span>Destinations</span>
          <AppButton
            variant="primary"
            icon={<PlusOutlined />}
            onClick={openCreateDestination}
            className="batch-dest-select-create-btn"
          >
            Create New Destination
          </AppButton>
        </div>

        <div className="batch-dest-select-search">
          <Input
            size="large"
            placeholder="Search by name or source..."
            prefix={<SearchOutlined className="batch-dest-select-search-icon" />}
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            className="batch-dest-select-search-input"
          />
        </div>

        {loading ? (
          <div className="batch-dest-select-empty">Loading destinations...</div>
        ) : destinationsStatus === "error" ? (
          <div className="batch-dest-select-error">
            Failed to load destinations. Please try again.
          </div>
        ) : filtered.length === 0 ? (
          <div className="batch-dest-select-empty">
            {search ? "No destinations found matching your search." : "No destinations available. Create one to get started."}
          </div>
        ) : (
          <div className="batch-dest-select-grid">
            {filtered.map((dest) => (
              <div
                key={dest.destination_id}
                onClick={() => !isPatching && handleDestinationSelect(dest)}
                className={`batch-dest-card ${selectedDestination?.destination_id === dest.destination_id ? "selected" : ""} ${isPatching ? "disabled" : ""}`}
              >
                <div className="batch-dest-card-icon">
                  <DatabaseOutlined />
                </div>
                
                <div className="batch-dest-card-content">
                  <div className="batch-dest-card-name">
                    {dest.name}
                  </div>
                  <div className="batch-dest-card-status">
                    <div className={`batch-dest-card-status-dot ${dest.status === 'active' ? 'active' : 'inactive'}`} />
                    BigQuery · {dest.status === 'active' ? 'Active' : 'Inactive'}
                  </div>
                  <div className="batch-dest-card-details">
                    {dest.target_project || "No project"} · {dest.target_region || "asia-south1"} · {dest.use_source_schema_names === false ? "Custom datasets" : "Source schema datasets"}
                  </div>
                </div>

                {selectedDestination?.destination_id === dest.destination_id && (
                  <div className="batch-dest-card-selected-badge">
                    Selected
                  </div>
                )}
                <AppButton
                  size="small"
                  variant="secondary"
                  icon={<EditOutlined />}
                  onClick={(event) => {
                    event.stopPropagation();
                    openEditDestination(dest);
                  }}
                  className="batch-dest-card-edit-btn"
                >
                  Edit
                </AppButton>
              </div>
            ))}
          </div>
        )}
      </div>

      <Modal
        open={isModalOpen}
        onCancel={() => {
          setIsModalOpen(false);
          resetDestinationForm();
        }}
        footer={null}
        width={520}
        className="batch-dest-select-modal"
      >
        <h3 className="batch-dest-select-modal-title">
          {editingDestination ? "Edit Destination" : "Create New Destination"}
        </h3>
        
        <form 
          onSubmit={handleCreateDestination}
          className="batch-dest-select-form"
        >
          {/* Name */}
          <div className="batch-dest-select-form-field">
            <label className="batch-dest-select-form-label">
              Name
            </label>
            <input
              type="text"
              value={newDestName}
              onChange={e => setNewDestName(e.target.value)}
              placeholder="Auto: Dev GCP BigQuery Analytics"
              className="batch-dest-select-form-input"
            />
            <p className="batch-dest-select-form-hint">
              Auto-updates as details change using &lt;Env&gt; &lt;Cloud&gt; &lt;Destination type&gt; &lt;Destination name&gt;. You can edit it anytime.
            </p>
          </div>

          {/* Destination Type */}
          <div className="batch-dest-select-form-field">
            <label className="batch-dest-select-form-label">
              Destination Type
            </label>
            <select
              value={newDestType}
              onChange={e => {
                setNewDestType(e.target.value);
                setNewDestTargetProject("");
                setNewDestTargetRegion("asia-south1");
                setNewDestUseSourceSchemas(true);
                setNewDestTargetDataset("");
                setNewDestConfig({});
              }}
              className="batch-dest-select-form-select"
            >
              <option value="BigQuery">BigQuery</option>
              <option value="Snowflake">Snowflake</option>
              <option value="PostgreSQL">PostgreSQL</option>
              <option value="S3">S3</option>
            </select>
          </div>

          {/* Primary Field (Project/Account/Host/Bucket) */}
          <div className="batch-dest-select-form-field">
            <label className="batch-dest-select-form-label">
              {selectedTypeConfig.primaryLabel}
            </label>
            <input
              required={newDestType !== "S3"}
              type="text"
              value={newDestTargetProject}
              onChange={e => setNewDestTargetProject(e.target.value)}
              placeholder={selectedTypeConfig.primaryPlaceholder}
              className="batch-dest-select-form-input"
            />
          </div>

          {newDestType === "BigQuery" && (
            <>
              <div className="batch-dest-select-form-field">
                <label className="batch-dest-select-form-label">
                  BigQuery Region
                </label>
                <input
                  required
                  type="text"
                  value={newDestTargetRegion}
                  onChange={e => setNewDestTargetRegion(e.target.value)}
                  placeholder="e.g. asia-south1"
                  className="batch-dest-select-form-input"
                />
              </div>
              <label className="batch-dest-select-form-checkbox">
                <input
                  type="checkbox"
                  checked={newDestUseSourceSchemas}
                  onChange={(e) => setNewDestUseSourceSchemas(e.target.checked)}
                />
                Use source schema names as BigQuery datasets
              </label>
            </>
          )}

          {newDestType !== "BigQuery" && (
            <div className="batch-dest-select-form-field">
              <label className="batch-dest-select-form-label">
                {selectedTypeConfig.targetLabel}
              </label>
              <input
                required
                type="text"
                value={newDestTargetDataset}
                onChange={e => setNewDestTargetDataset(e.target.value)}
                placeholder={selectedTypeConfig.targetPlaceholder}
                className="batch-dest-select-form-input"
              />
            </div>
          )}

          {/* Dynamic Config Fields */}
          {selectedTypeConfig.configFields.map((field) => (
            <div key={field.key} className="batch-dest-select-form-field">
              <label className="batch-dest-select-form-label">
                {field.label}
              </label>
              <input
                required={field.required}
                type="text"
                value={newDestConfig[field.key] || ""}
                onChange={e => setNewDestConfig((prev) => ({ 
                  ...prev, 
                  [field.key]: e.target.value 
                }))}
                placeholder={field.placeholder}
                className="batch-dest-select-form-input"
              />
            </div>
          ))}

          {/* Action Buttons */}
          <div className="batch-dest-select-form-actions">
            <AppButton
              variant="secondary"
              onClick={() => setIsModalOpen(false)}
            >
              Cancel
            </AppButton>
            <AppButton
              variant="primary"
              htmlType="submit"
              loading={isSubmitting}
            >
              {editingDestination ? "Save" : "Create"}
            </AppButton>
          </div>
        </form>
      </Modal>

      <div className="batch-dest-select-footer">
        <AppButton
          variant="ghost"
          onClick={() => {
            dispatch(setStep("source"));
            navigate(ROUTES.BATCH_SOURCE);
          }}
        >
          ← Back
        </AppButton>
        <div className="batch-dest-select-footer-right">
          <AppButton
            variant="primary"
            disabled={!selectedDestination || isPatching}
            onClick={() => {
              if (selectedDestination) {
                dispatch(setStep("tables"));
                navigate(ROUTES.BATCH_TABLES);
              }
            }}
          >
            {isPatching ? "Linking..." : "Continue →"}
          </AppButton>
        </div>
      </div>
    </div>
  );
};

export default BatchDestinationSelectPage;
