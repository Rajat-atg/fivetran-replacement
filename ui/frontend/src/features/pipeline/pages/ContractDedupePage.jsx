import { useState, useEffect } from "react";
import { useNavigate } from "react-router-dom";
import { useDispatch, useSelector } from "react-redux";
import { Select, InputNumber, Modal, Tooltip } from "antd";
import {
  setCurrentStep,
  setContractLoading,
  setContract,
  setContractError,
  updateDedupeConfig,
  toggleEventIdPath,
  setEventTimePath,
  selectContract,
  selectDedupe,
  selectConfiguredSinks,
  selectEditLockedSections,
} from "../pipelineSlice";
import { ROUTES } from "@/utils/constants";
import { getContractsCatalog, getContractByService } from "@/services/streamingApi";
import { AppButton } from "@/components/ui";
import PipelineStepBar from "../components/PipelineStepBar";
import "./ContractDedupePage.css";

const ContractDedupePage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();

  const contract = useSelector(selectContract);
  const dedupe = useSelector(selectDedupe);
  const configuredSinks = useSelector(selectConfiguredSinks);
  const editLockedSections = useSelector(selectEditLockedSections);
  const eventIdPath = Array.isArray(dedupe.event_id_path)
    ? dedupe.event_id_path
    : dedupe.event_id_path
      ? [dedupe.event_id_path]
      : [];

  const [catalogServices, setCatalogServices] = useState([]);
  const [catalogLoading, setCatalogLoading] = useState(false);
  const [catalogError, setCatalogError] = useState(null);
  const [dqModalOpen, setDqModalOpen] = useState(false);
  const [rowDqModalOpen, setRowDqModalOpen] = useState(null);

  // Load contract catalog on mount
  useEffect(() => {
    loadContractCatalog();
  }, []);

  // Redirect if sinks not configured (tested or created)
  useEffect(() => {
    if (!editLockedSections && configuredSinks.length === 0) {
      navigate(ROUTES.SINK);
    }
  }, [configuredSinks, editLockedSections, navigate]);

  const loadContractCatalog = async () => {
    setCatalogLoading(true);
    setCatalogError(null);
    try {
      const data = await getContractsCatalog();
      const services = Array.isArray(data) ? data : data.services || [];
      setCatalogServices(services);
    } catch (err) {
      setCatalogError(err.message || "Failed to load contract catalog");
    } finally {
      setCatalogLoading(false);
    }
  };

  const handleServiceSelect = async (serviceName) => {
    if (!serviceName) return;

    dispatch(setContractLoading(true));
    dispatch(setContractError(null));

    try {
      const contractData = await getContractByService(serviceName);

      dispatch(setContract({
        contract_id: contractData.contract_id,
        service_name: serviceName,
        schema_version: contractData.schema_version || contractData.version || "1.0.0",
        schema: contractData.contract_schema || contractData.schema,
      }));
    } catch (err) {
      if (err.response?.status === 404) {
        dispatch(setContractError("Contract not found for this service."));
      } else {
        dispatch(setContractError("Failed to load contract. Retry."));
      }
    }
  };

  const handleContinue = () => {
    if (!contract.loaded) {
      return;
    }
    if (eventIdPath.length === 0) {
      return;
    }
    dispatch(setCurrentStep("review"));
    navigate(ROUTES.REVIEW);
  };

  const handleBack = () => {
    if (editLockedSections) {
      dispatch(setCurrentStep("review"));
      navigate(ROUTES.REVIEW);
      return;
    }
    dispatch(setCurrentStep("sink"));
    navigate(ROUTES.SINK);
  };

  // Extract fields from contract schema
  const schemaFields = contract.schema?.properties ? Object.keys(contract.schema.properties) : [];
  const schemaProperties = contract.schema?.properties || {};

  const canContinue = contract.loaded && eventIdPath.length > 0;
  const renderHeaderWithHint = (label, hint) => (
    <span className="contract-header-with-hint">
      <span>{label}</span>
      <Tooltip title={hint} placement="top">
        <span
          aria-label={`${label} help`}
          className="contract-help-icon"
        >
          ?
        </span>
      </Tooltip>
    </span>
  );

  return (
    <div className="pipeline-page">
      <PipelineStepBar currentStep="contract" />

      <div className="pipeline-header">
        <h2 className="pipeline-title">Processing Configuration</h2>
        <p className="pipeline-subtitle">
          Select a data contract, runtime mode, event identity, and optional deduplication settings for this pipeline.
        </p>
      </div>

      {/* ── Section 1: Contract Selection ──────────────────── */}
      <div className="pipeline-config-card contract-section">
        <div className="contract-service-section">
          <div className="contract-section-label">
            Service Contract
          </div>
          <div className="contract-select-row">
            <Select
              showSearch
              placeholder="Select a service"
              className="contract-service-select"
              loading={catalogLoading}
              value={contract.service_name || undefined}
              onChange={handleServiceSelect}
              options={catalogServices.map((s) => ({
                value: typeof s === "string" ? s : s.service_name,
                label: typeof s === "string" ? s : `${s.service_name} — v${s.schema_version || "1.0.0"}`,
              }))}
              filterOption={(input, option) =>
                (option?.label ?? "").toLowerCase().includes(input.toLowerCase())
              }
            />
            {contract.loading && (
              <div className="contract-loading">
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" className="contract-spinner">
                  <circle cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="2.5" strokeOpacity="0.25" />
                  <path d="M12 2a10 10 0 0110 10" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round" />
                </svg>
                Loading...
              </div>
            )}
            {contract.loaded && (
              <div className="contract-loaded-badge">
                <span className="contract-loaded-check">✓</span>
                <span className="contract-loaded-text">Loaded</span>
                <span className="contract-loaded-version">v{contract.schema_version}</span>
                <span className="contract-loaded-fields">
                  {contract.schema?.properties ? Object.keys(contract.schema.properties).length : 0} fields
                </span>
              </div>
            )}
            {contract.error && (
              <div className="contract-error">⚠ {contract.error}</div>
            )}
          </div>
          {catalogError && (
            <div className="contract-catalog-error">
              ⚠ {catalogError}
            </div>
          )}
        </div>
      </div>

      {/* ── Section 2: Control Bar ─────────────────────────── */}
      {contract.loaded && (
        <div className="pipeline-config-card contract-section">
          <div className="contract-control-bar">
            {/* DQ Rules Button */}
            <div className="contract-control-item">
              <AppButton
                variant="secondary"
                size="small"
                onClick={() => setDqModalOpen(true)}
              >
                ⚙ Configure Table DQ Rules
              </AppButton>
            </div>

            {/* Dedupe Window */}
            <div className="contract-control-item">
              <label className="contract-control-label">
                Dedupe Window (Seconds)
              </label>
              <InputNumber
                min={0}
                placeholder="Blank"
                value={dedupe.dedupe_window_seconds}
                onChange={(v) => dispatch(updateDedupeConfig({ dedupe_window_seconds: v }))}
                style={{ width: 120 }}
              />
            </div>

            {/* Runtime Mode */}
            <div className="contract-control-item">
              <label className="contract-control-label">
                Runtime Mode
              </label>
              <Select
                value={dedupe.runtime_mode}
                onChange={(v) => dispatch(updateDedupeConfig({ runtime_mode: v }))}
                style={{ width: 160 }}
                options={[
                  { label: "Dataflow", value: "dataflow" },
                  { label: "Cloud Function", value: "cloud_function" },
                ]}
              />
            </div>
          </div>
          <div className="contract-control-hint">
            Leave dedupe window blank when duplicates should not be limited to a specific event-time window.
          </div>
        </div>
      )}

      {/* ── Section 3: Field Selection Table ───────────────── */}
      <div className="pipeline-config-card">
        {!contract.loaded ? (
          <div className="contract-empty-state">
            Select a service contract above to load fields
          </div>
        ) : (
          <>
            <div className="contract-table-container">
              <table className="batch-col-table">
                <thead>
                  <tr>
                    <th>COLUMN</th>
                    <th>SOURCE TYPE</th>
                    <th className="contract-th-center">
                      {renderHeaderWithHint(
                        "UNIQUE ID COMBINATIONS",
                        "Select one or more fields that uniquely identify an event. The pipeline combines these values to detect duplicates."
                      )}
                    </th>
                    <th className="contract-th-center">
                      {renderHeaderWithHint(
                        "EVENT_TIME_PATH",
                        "Select the field that contains the event timestamp. This is used with the dedupe window to decide how long duplicate IDs are considered duplicates."
                      )}
                    </th>
                    <th className="contract-th-right">ROW DQ</th>
                  </tr>
                </thead>
                <tbody>
                  {schemaFields.map((fieldName) => {
                    const fieldSchema = schemaProperties[fieldName];
                    const fieldType = fieldSchema?.type || "string";
                    const isEventId = eventIdPath.includes(fieldName);
                    const isEventTime = dedupe.event_time_path === fieldName;

                    return (
                      <tr key={fieldName}>
                        <td className="batch-col-name">{fieldName}</td>
                        <td className="batch-col-type">{fieldType}</td>
                        <td className="contract-td-center">
                          <input
                            type="checkbox"
                            className="batch-checkbox"
                            checked={isEventId}
                            onChange={() => dispatch(toggleEventIdPath(fieldName))}
                          />
                        </td>
                        <td className="contract-td-center">
                          <input
                            type="radio"
                            name="event_time_path"
                            className="contract-radio"
                            checked={isEventTime}
                            onChange={() => dispatch(setEventTimePath(fieldName))}
                          />
                        </td>
                        <td className="contract-td-right">
                          <button
                            className="batch-btn batch-btn-ghost batch-btn-sm contract-dq-btn"
                            onClick={() => setRowDqModalOpen(fieldName)}
                          >
                            ⚙ Configure
                          </button>
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </table>
            </div>

            <div className="contract-table-hint">
              * Select at least one field for the unique ID combination.
            </div>

            {eventIdPath.length === 0 && (
              <div className="contract-validation-error">
                ⚠ Please select at least one Unique ID field before continuing.
              </div>
            )}
          </>
        )}
      </div>

      {/* ── Navigation ──────────────────────────────────────── */}
      <div className="pipeline-actions">
        <AppButton variant="secondary" onClick={handleBack}>
          {editLockedSections ? "← Review" : "← Back"}
        </AppButton>
        <AppButton
          variant="primary"
          onClick={handleContinue}
          disabled={!canContinue}
          fullWidth
        >
          Continue to Review →
        </AppButton>
      </div>

      {!canContinue && contract.loaded && (
        <p className="pipeline-action-hint">
          Select at least one Unique ID field to proceed
        </p>
      )}

      {/* ── DQ Modals (Stubs) ──────────────────────────────── */}
      <Modal
        open={dqModalOpen}
        onCancel={() => setDqModalOpen(false)}
        title="Configure Table DQ Rules"
        footer={null}
        width={600}
      >
        <div className="contract-modal-content">
          Coming soon: Table-level data quality rules configuration
        </div>
      </Modal>

      <Modal
        open={!!rowDqModalOpen}
        onCancel={() => setRowDqModalOpen(null)}
        title={`Configure Row DQ Rules for ${rowDqModalOpen}`}
        footer={null}
        width={600}
      >
        <div className="contract-modal-content">
          Coming soon: Row-level data quality rules for field <code>{rowDqModalOpen}</code>
        </div>
      </Modal>
    </div>
  );
};

export default ContractDedupePage;
