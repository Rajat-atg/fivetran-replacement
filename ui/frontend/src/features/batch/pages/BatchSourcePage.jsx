import { useState, useEffect, useCallback, useMemo, useRef } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { message, Alert, Spin } from "antd";
import {
  CheckCircleOutlined,
  SearchOutlined,
  SaveOutlined,
  ArrowLeftOutlined,
  ArrowRightOutlined,
} from "@ant-design/icons";
import {
  updateConnection,
  updateSqsCredentials,
  setValidateStatus,
  setSaveConnStatus,
  setStep,
  setConnectionOnlyMode,
  setConnectionSource,
} from "../batchPipelineSlice";
import {
  selectBatchConnection,
  selectSqsCredentials,
  selectBatchSourceType,
  selectValidateStatus,
  selectValidateMessage,
  selectValidatePhase,
  selectValidateJumpHostSummary,
  selectSaveConnStatus,
  selectIsConnectionOnlyMode,
  selectConnectionSource,
} from "@/store/selectors";
import { selectCurrentEnvironment } from "../../environments/environmentsSlice";
import {
  validateSourceDb,
  ensureManagedJumpHost,
  getBatchJumpHost,
  saveConnection,
  validateRdbmsConnector,
} from "@/services/batchApi";
import { AppButton } from "@/components/ui";
import BatchStepBar from "../components/BatchStepBar";
import RDSConnectionForm from "../components/RDSConnectionForm";
import SQSConnectionForm from "../components/SQSConnectionForm";
import GoogleSheetsConnectionForm from "../components/GoogleSheetsConnectionForm";
import { ROUTES } from "@/utils/constants";
import { batchConnectionName } from "@/utils/logicalNames";
import { getDbMeta } from "../constants/dbTypeConstants";
import {
  buildJdbcUrl,
  saveDraftToStorage,
  loadDraftFromStorage,
  canValidateDb as checkCanValidateDb,
  canSaveDb as checkCanSaveDb,
  createSavePayload,
} from "../utils/sourcePageUtils";
import { validateGoogleSheetsConnection } from "@/services/googleSheetsApi";
import "./BatchSourcePage.css";

const BatchSourcePage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();

  // Selectors
  const sourceType = useSelector(selectBatchSourceType);
  const conn = useSelector(selectBatchConnection);
  const sqs = useSelector(selectSqsCredentials);
  const valStatus = useSelector(selectValidateStatus);
  const valMsg = useSelector(selectValidateMessage);
  const validatePhase = useSelector(selectValidatePhase);
  const validateJumpHostSummary = useSelector(selectValidateJumpHostSummary);
  const saveStatus = useSelector(selectSaveConnStatus);
  const isConnectionOnlyMode = useSelector(selectIsConnectionOnlyMode);
  const connectionSource = useSelector(selectConnectionSource);
  const currentEnvironment = useSelector(selectCurrentEnvironment);

  // Local state
  const [isSaved, setIsSaved] = useState(false);
  const [validatedInfo, setValidatedInfo] = useState(null);
  const [isPreFilled, setIsPreFilled] = useState(false);
  const previousAutoConnectionName = useRef("");

  // Computed values
  const isGoogleSheets = conn.dbType === "GOOGLE_SHEETS";
  const isGoogleDrive = conn.dbType === "GOOGLE_DRIVE";
  
  const canValidate = useMemo(
    () => {
      if (isGoogleSheets || isGoogleDrive) {
        return !!(conn.spreadsheet_id && conn.secret_ref);
      }
      return sourceType === "db" && checkCanValidateDb(conn);
    },
    [sourceType, conn, isGoogleSheets, isGoogleDrive]
  );

  const canSave = useMemo(
    () => {
      if (isGoogleSheets || isGoogleDrive) {
        return !!(conn.name && conn.spreadsheet_id && conn.secret_ref && !isSaved);
      }
      return sourceType === "db" && checkCanSaveDb(conn, isSaved);
    },
    [sourceType, conn, isSaved, isGoogleSheets, isGoogleDrive]
  );

  const isLoading = useMemo(
    () => valStatus === "loading" || saveStatus === "loading",
    [valStatus, saveStatus]
  );

  const autoConnectionName = useMemo(() => batchConnectionName({
    environment: currentEnvironment,
    dbType: conn.dbType,
    database: conn.database,
  }), [currentEnvironment, conn.dbType, conn.database]);

  useEffect(() => {
    if (sourceType !== "db" || conn.connection_id || !autoConnectionName) {
      return;
    }

    const currentName = (conn.name || "").trim();
    const previousName = previousAutoConnectionName.current;
    if ((!currentName || currentName === previousName) && currentName !== autoConnectionName) {
      previousAutoConnectionName.current = autoConnectionName;
      dispatch(updateConnection({ name: autoConnectionName }));
    }
  }, [autoConnectionName, conn.connection_id, conn.name, dispatch, sourceType]);

  // Load draft on mount
  useEffect(() => {
    const draft = loadDraftFromStorage();
    if (draft && Object.keys(draft).some((k) => draft[k])) {
      dispatch(updateConnection(draft));

      const savedConnId = localStorage.getItem("batch_connector_id");
      if (savedConnId) {
        setIsSaved(true);
        setIsPreFilled(false);
        dispatch(
          setValidateStatus({
            status: "success",
            message: "Previously validated connection restored.",
          })
        );
      } else {
        setIsPreFilled(true);
      }
    }
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  useEffect(() => {
    if (conn.connection_id && conn.is_validated) {
      setIsSaved(true);
      setIsPreFilled(false);
      dispatch(
        setValidateStatus({
          status: "success",
          message: "Saved connection is validated.",
        })
      );
    }
  }, [conn.connection_id, conn.is_validated, dispatch]);

  

  // Handle field changes
  const handleFieldChange = useCallback(
    (key, value) => {
      if (isSaved) setIsSaved(false);
      if (isPreFilled) setIsPreFilled(false);
      if (valStatus !== "idle") {
        dispatch(setValidateStatus({ status: "idle" }));
      }
      dispatch(updateConnection({ [key]: value }));
    },
    [isSaved, isPreFilled, valStatus, dispatch]
  );

  const handleDbTypeChange = useCallback(
    (dbType) => {
      const meta = getDbMeta(dbType);
      dispatch(updateConnection({ dbType, port: meta.defaultPort }));
      if (isSaved) setIsSaved(false);
      setValidatedInfo(null);
      if (isPreFilled) setIsPreFilled(false);
      if (valStatus !== "idle") {
        dispatch(setValidateStatus({ status: "idle" }));
      }
    },
    [isSaved, isPreFilled, valStatus, dispatch]
  );

  const handleSqsFieldChange = useCallback(
    (key, value) => {
      if (isSaved) setIsSaved(false);
      dispatch(updateSqsCredentials({ [key]: value }));
    },
    [isSaved, dispatch]
  );

  // Validate Google Sheets connection
  const handleValidateGoogleSheets = useCallback(async () => {
    dispatch(
      setValidateStatus({
        status: "loading",
        message: "Validating Google Sheets connection...",
      })
    );
    setValidatedInfo(null);

    try {
      const result = await validateGoogleSheetsConnection(
        conn.spreadsheet_id,
        conn.secret_ref
      );

      if (result.valid) {
        dispatch(
          setValidateStatus({
            status: "success",
            message: result.message,
          })
        );
        setValidatedInfo({
          sheets_count: result.sheets_count,
          sheets: result.sheets,
        });
        saveDraftToStorage(conn);
        setIsPreFilled(false);
      } else {
        dispatch(
          setValidateStatus({
            status: "error",
            message: result.message,
          })
        );
      }
    } catch (e) {
      dispatch(
        setValidateStatus({
          status: "error",
          message: e.message || "Failed to validate Google Sheets connection",
        })
      );
    }
  }, [conn, dispatch]);

  // Validate DB connection
  const buildValidationPayload = useCallback((overrideJumpBastionId = conn.jump_bastion_id || null) => {
    const payload = {
      env_id: conn.env_id || localStorage.getItem("selected_environment_id") || null,
      name: conn.name || conn.database,
      db_type: conn.dbType,
      jdbc_url: buildJdbcUrl(conn),
      username: conn.username,
      secret_ref: conn.secret_ref,
      connection_mode: conn.connection_mode || "direct",
      network_provider: conn.network_provider || null,
      network_region: conn.network_region || null,
      network_account_id: conn.network_account_id || null,
      control_plane_auth_mode: conn.control_plane_auth_mode || "oidc_role",
      control_plane_role_arn: conn.control_plane_role_arn || null,
    };

    if (conn.connection_mode === "ssh_tunnel") {
      payload.jump_bastion_id = overrideJumpBastionId;
      payload.jump_host = conn.ssh_host || null;
      payload.jump_port = conn.ssh_port || 22;
      payload.jump_user = conn.ssh_username || null;
      payload.jump_private_key_secret_ref = conn.ssh_key_secret_ref || null;
      payload.tunnel_target_host_override = conn.tunnel_target_host_override || null;
      payload.tunnel_target_port_override = conn.tunnel_target_port_override || null;
      payload.tunnel_connect_timeout_sec = conn.tunnel_connect_timeout_sec || 15;
      payload.tunnel_keepalive_sec = conn.tunnel_keepalive_sec || 30;
    }

    return payload;
  }, [conn]);

  const completeValidation = useCallback(async (jumpBastionId = conn.jump_bastion_id || null, jumpHostSummary = validateJumpHostSummary) => {
    const res = await validateSourceDb(buildValidationPayload(jumpBastionId));
    dispatch(
      setValidateStatus({
        status: res.valid ? "success" : "error",
        message: res.message || "RDS connection validated.",
        phase: res.valid ? "completed" : "failed",
        jump_host_summary: jumpHostSummary,
      })
    );

    if (res.valid) {
      setValidatedInfo({
        server_version: res.server_version,
        accessible_schemas: res.accessible_schemas,
      });
      saveDraftToStorage(conn);
      setIsPreFilled(false);
    }
  }, [buildValidationPayload, conn, dispatch, validateJumpHostSummary]);

  const handleValidateDb = useCallback(async () => {
    dispatch(
      setValidateStatus({
        status: "loading",
        message: "Starting validation.",
        phase: "validating_connection",
      })
    );
    setValidatedInfo(null);

    try {
      const usesManagedBastion =
        conn.connection_mode === "ssh_tunnel" &&
        !conn.ssh_host &&
        !conn.ssh_username;

      if (usesManagedBastion) {
        dispatch(
          setValidateStatus({
            status: "loading",
            message: "Checking bastion availability.",
            phase: "ensuring_bastion",
          })
        );
        const bastion = await ensureManagedJumpHost(buildValidationPayload(null));
        dispatch(updateConnection({ jump_bastion_id: bastion.jump_host_id }));

        if ((bastion.status || "").toLowerCase() === "active") {
          dispatch(
            setValidateStatus({
              status: "loading",
              message: "Managed bastion is active. Testing database connection.",
              phase: "validating_connection",
              jump_host_summary: bastion,
            })
          );
          await completeValidation(bastion.jump_host_id, bastion);
          return;
        }

        dispatch(
          setValidateStatus({
            status: "loading",
            message: "Managed bastion not present. Provisioning bastion host.",
            phase: "provisioning_bastion",
            jump_host_summary: bastion,
          })
        );
        return;
      }
      await completeValidation();
    } catch (e) {
      dispatch(setValidateStatus({ status: "error", message: e.message }));
    }
  }, [buildValidationPayload, completeValidation, conn, dispatch]);

  useEffect(() => {
    const jumpHostId = validateJumpHostSummary?.jump_host_id;
    if (valStatus !== "loading" || validatePhase !== "provisioning_bastion" || !jumpHostId) {
      return undefined;
    }

    let cancelled = false;
    const intervalId = window.setInterval(async () => {
      try {
        const res = await getBatchJumpHost(jumpHostId);
        if (!cancelled) {
          dispatch(updateConnection({ jump_bastion_id: res.jump_host_id }));
          if ((res.status || "").toLowerCase() === "active") {
            dispatch(
              setValidateStatus({
                status: "loading",
                message: "Managed bastion is active. Testing database connection.",
                phase: "validating_connection",
                jump_host_summary: res,
              })
            );
            window.clearInterval(intervalId);
            completeValidation(res.jump_host_id, res).catch((error) => {
              if (!cancelled) {
                dispatch(setValidateStatus({ status: "error", message: error.message }));
              }
            });
            return;
          }
          if ((res.status || "").toLowerCase() === "failed") {
            dispatch(
              setValidateStatus({
                status: "error",
                message: res.notes || "Managed bastion provisioning failed.",
                phase: "failed",
                jump_host_summary: res,
              })
            );
            window.clearInterval(intervalId);
            return;
          }
          dispatch(
            setValidateStatus({
              status: "loading",
              message: "Managed bastion not present. Provisioning bastion host.",
              phase: "provisioning_bastion",
              jump_host_summary: res,
            })
          );
        }
      } catch (error) {
        if (!cancelled) {
          dispatch(setValidateStatus({ status: "error", message: error.message }));
        }
      }
    }, 3000);

    return () => {
      cancelled = true;
      window.clearInterval(intervalId);
    };
  }, [completeValidation, dispatch, valStatus, validatePhase, validateJumpHostSummary]);

  // Save connection
  const handleSave = useCallback(async () => {
    dispatch(setSaveConnStatus({ status: "loading" }));
    let savedConnectionId = null;

    try {
      let payload;
      
      if (isGoogleSheets || isGoogleDrive) {
        payload = {
          env_id: conn.env_id || localStorage.getItem("selected_environment_id") || null,
          name: (conn.name || "").trim(),
          batch_connector_type: isGoogleSheets ? "google_sheets" : "google_drive",
          credential_ref: conn.secret_ref || null,
          ...(isGoogleSheets
            ? { spreadsheet_id: conn.spreadsheet_id || conn.spreadsheet_url }
            : { folder_id: conn.folder_id || conn.folder_url || conn.spreadsheet_id }),
        };
      } else {
        // Database payload (existing logic)
        const meta = getDbMeta(conn.dbType);
        const isValidated = sourceType === "db" && valStatus === "success";
        const defaultName = batchConnectionName({
          environment: currentEnvironment,
          dbType: conn.dbType,
          database: conn.database,
        });
        payload = createSavePayload(
          sourceType,
          { ...conn, name: (conn.name || "").trim() || defaultName },
          sqs,
          meta,
          isValidated
        );
        payload.db_type = String(payload.db_type || conn.dbType || "").toLowerCase();
        payload.credential_ref = payload.secret_ref || null;
        delete payload.secret_ref;
        delete payload.is_validated;
      }
      
      const res = await saveConnection(payload);

      const newConnId = res.batch_connector_id || res.id;
      if (!isGoogleSheets && !isGoogleDrive && valStatus === "success") {
        await validateRdbmsConnector(newConnId);
      }
      savedConnectionId = newConnId;
      localStorage.setItem("batch_connector_id", newConnId);
      dispatch(updateConnection({
        name: res.name || payload.name,
        batch_connector_id: newConnId,
        connection_id: newConnId,
      }));

      dispatch(
        setSaveConnStatus({
          status: "success",
          connection_id: newConnId,
          message: valStatus === "success" ? "Validated connection saved." : "Connection saved.",
          is_validated: valStatus === "success",
        })
      );

      setIsSaved(true);

      // Redirect if coming from connections page
      if (connectionSource === "connections-page") {
        message.success("Connection saved successfully!");
        dispatch(setConnectionOnlyMode(false));
        dispatch(setConnectionSource(null));
        setTimeout(() => {
          navigate(ROUTES.BATCH_CONNECTIONS);
        }, 500);
      }
    } catch (e) {
      dispatch(
        setSaveConnStatus({
          status: "error",
          connection_id: savedConnectionId,
          message: e.message,
        })
      );
    }
  }, [sourceType, conn, sqs, valStatus, connectionSource, currentEnvironment, isGoogleSheets, isGoogleDrive, dispatch, navigate]);

  // Handle continue/done
  const handleContinue = useCallback(() => {
    // If from connections page, redirect back to connections
    if (connectionSource === "connections-page") {
      dispatch(setConnectionOnlyMode(false));
      dispatch(setConnectionSource(null));
      navigate(ROUTES.BATCH_CONNECTIONS);
      return;
    }

    // If from wizard, continue to destination selection
    dispatch(setStep("destination"));
    navigate(ROUTES.BATCH_DESTINATION_SELECT);
  }, [connectionSource, dispatch, navigate]);

  // Handle back
  const handleBack = useCallback(() => {
    // If from connections page, go back to connections
    if (connectionSource === "connections-page") {
      dispatch(setConnectionOnlyMode(false));
      dispatch(setConnectionSource(null));
      navigate(ROUTES.BATCH_CONNECTIONS);
    } else {
      // If from wizard, go back to connector list
      dispatch(setStep("connectors"));
      navigate(ROUTES.BATCH_CONNECTOR_LIST);
    }
  }, [connectionSource, dispatch, navigate]);

  return (
    <div className="batch-source-page">
      {connectionSource !== "connections-page" && <BatchStepBar currentStep="source" />}

      {/* Header */}
      <div className="batch-source-header">
        <div className="batch-source-header-content">
          <h2 className="batch-source-title">
            <span>{isGoogleSheets ? "📊" : isGoogleDrive ? "📁" : "🔌"}</span>
            {isGoogleSheets ? "Google Sheets Connection" : isGoogleDrive ? "Google Drive Connection" : "Source Connection"}
          </h2>
          <p className="batch-source-subtitle">
            {connectionSource === "connections-page"
              ? isGoogleSheets 
                ? "Create or edit a Google Sheets connection"
                : isGoogleDrive
                ? "Create or edit a Google Drive connection"
                : "Create or edit a database connection"
              : isGoogleSheets
              ? "Configure your Google Sheets data source"
              : isGoogleDrive
              ? "Configure your Google Drive data source"
              : "Configure your data source — AWS RDS via JDBC."}
          </p>
        </div>
        {connectionSource !== "connections-page" && (
          <AppButton
            variant="secondary"
            size="small"
            onClick={() => {
              dispatch(setStep("connectors"));
              navigate(ROUTES.BATCH_CONNECTOR_LIST);
            }}
          >
            ← Change Connector
          </AppButton>
        )}
      </div>

      {/* RDS Form */}
      {sourceType === "db" && !isGoogleSheets && !isGoogleDrive && (
        <div className="batch-source-card">
          <p className="batch-source-card-title">
            <span>🗄️</span>
            RDS Database Connection Details
          </p>

          <RDSConnectionForm
            conn={conn}
            onFieldChange={handleFieldChange}
            onDbTypeChange={handleDbTypeChange}
            isPreFilled={isPreFilled}
          />

          {/* Validation */}
          <div className="batch-source-validation">
            <AppButton
              variant="secondary"
              icon={
                valStatus === "loading" ? (
                  <Spin size="small" />
                ) : (
                  <SearchOutlined />
                )
              }
              disabled={!canValidate || isLoading}
              onClick={handleValidateDb}
              loading={valStatus === "loading"}
            >
              Test RDS Connection
            </AppButton>
            <span className="batch-source-validation-hint">
              (Optional - you can save without testing)
            </span>
          </div>

          {/* Validation Results */}
          {valStatus === "success" && (
            <Alert
              message={
                <>
                  <CheckCircleOutlined /> {valMsg}
                  {validatedInfo && (
                    <div className="batch-source-status-details">
                      <div>
                        Server version:{" "}
                        <strong>{validatedInfo.server_version}</strong>
                      </div>
                      <div>
                        Accessible schemas:{" "}
                        <code>
                          {validatedInfo.accessible_schemas?.join(", ")}
                        </code>
                      </div>
                    </div>
                  )}
                </>
              }
              type="success"
              showIcon={false}
              className="batch-source-status success"
            />
          )}
          {valStatus === "loading" && (
            <Alert
              message={
                <>
                  <Spin size="small" style={{ marginRight: 8 }} />
                  {valMsg}
                  {validatePhase === "provisioning_bastion" && (
                    <div className="batch-source-status-details">
                      <div>Managed bastion not present. Provisioning bastion host.</div>
                      <div>This can take a few minutes before connection testing begins.</div>
                    </div>
                  )}
                  {validateJumpHostSummary && (
                    <div className="batch-source-status-details">
                      <div>
                        Bastion: <strong>{validateJumpHostSummary.name}</strong>
                      </div>
                      <div>
                        Status:{" "}
                        <code>
                          {validateJumpHostSummary.status || "unknown"}
                          {validateJumpHostSummary.health_status
                            ? ` / ${validateJumpHostSummary.health_status}`
                            : ""}
                        </code>
                      </div>
                    </div>
                  )}
                </>
              }
              type="info"
              showIcon={false}
              className="batch-source-status"
            />
          )}
          {valStatus === "error" && (
            <Alert
              message={`❌ ${valMsg}`}
              type="error"
              showIcon={false}
              className="batch-source-status error"
            />
          )}
        </div>
      )}

      {/* Google Sheets Form */}
      {(isGoogleSheets || isGoogleDrive) && (
        <div className="batch-source-card">
          <p className="batch-source-card-title">
            <span>{isGoogleSheets ? "📊" : "📁"}</span>
            {isGoogleSheets ? "Google Sheets" : "Google Drive"} Connection Details
          </p>

          <GoogleSheetsConnectionForm
            conn={conn}
            onFieldChange={handleFieldChange}
            isPreFilled={isPreFilled}
          />

          {/* Validation */}
          <div className="batch-source-validation">
            <AppButton
              variant="secondary"
              icon={
                valStatus === "loading" ? (
                  <Spin size="small" />
                ) : (
                  <SearchOutlined />
                )
              }
              disabled={!canValidate || isLoading}
              onClick={handleValidateGoogleSheets}
              loading={valStatus === "loading"}
            >
              Test Connection
            </AppButton>
            <span className="batch-source-validation-hint">
              (Optional - you can save without testing)
            </span>
          </div>

          {/* Validation Results */}
          {valStatus === "success" && (
            <Alert
              message={
                <>
                  <CheckCircleOutlined /> {valMsg}
                  {validatedInfo && validatedInfo.sheets_count && (
                    <div className="batch-source-status-details">
                      <div>
                        Sheets found:{" "}
                        <strong>{validatedInfo.sheets_count}</strong>
                      </div>
                      {validatedInfo.sheets && validatedInfo.sheets.length > 0 && (
                        <div>
                          Sheet names:{" "}
                          <code>
                            {validatedInfo.sheets.map(s => s.name || s.sheet_name).join(", ")}
                          </code>
                        </div>
                      )}
                    </div>
                  )}
                </>
              }
              type="success"
              showIcon={false}
              className="batch-source-status success"
            />
          )}
          {valStatus === "loading" && (
            <Alert
              message={
                <>
                  <Spin size="small" style={{ marginRight: 8 }} />
                  {valMsg}
                </>
              }
              type="info"
              showIcon={false}
              className="batch-source-status"
            />
          )}
          {valStatus === "error" && (
            <Alert
              message={`❌ ${valMsg}`}
              type="error"
              showIcon={false}
              className="batch-source-status error"
            />
          )}
        </div>
      )}

      {/* SQS Form */}
      {sourceType === "sqs" && (
        <div className="batch-source-card">
          <p className="batch-source-card-title">
            <span>📬</span>
            Amazon SQS Credentials
          </p>

          <SQSConnectionForm sqs={sqs} onFieldChange={handleSqsFieldChange} />
        </div>
      )}

      {/* Save Error */}
      {saveStatus === "error" && (
        <Alert
          message="❌ Failed to save connection."
          type="error"
          showIcon={false}
          className="batch-source-status error"
        />
      )}

      {/* Actions */}
      <div className="batch-source-actions">
        <AppButton
          variant="text"
          icon={<ArrowLeftOutlined />}
          onClick={handleBack}
        >
          Back
        </AppButton>
        <div className="batch-source-actions-right">
          {!isSaved && (
            <AppButton
              variant="secondary"
              icon={<SaveOutlined />}
              disabled={isLoading || (sourceType === "db" && !canSave)}
              onClick={handleSave}
              loading={saveStatus === "loading"}
            >
              Save
            </AppButton>
          )}
          <AppButton
            variant="primary"
            icon={connectionSource !== "connections-page" && <ArrowRightOutlined />}
            disabled={!isSaved}
            onClick={handleContinue}
          >
            {connectionSource === "connections-page" ? "Done" : "Continue"}
          </AppButton>
        </div>
      </div>
    </div>
  );
};

export default BatchSourcePage;
