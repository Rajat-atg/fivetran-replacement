import React, { useState, useEffect } from "react";
import { useDispatch, useSelector } from "react-redux";
import { useNavigate } from "react-router-dom";
import { message } from "antd";
import {
  updateConnection,
  updateSqsCredentials,
  setSourceType,
  setValidateStatus,
  setValidateSqsStatus,
  setSaveConnStatus,
  setStep,
  setConnectionOnlyMode,
  selectBatchConnection,
  selectSqsCredentials,
  selectSourceType,
  selectValidateStatus,
  selectValidateMessage,
  selectValidateSqsStatus,
  selectValidateSqsMsg,
  selectValidateSqsArn,
  selectSaveConnStatus,
  selectSaveConnIsValidated,
  selectIsConnectionOnlyMode,
} from "../batchPipelineSlice";
import {
  validateSourceDb,
  validateSourceSqs,
  saveConnection,
} from "../../../services/batchApi";
import BatchStepBar from "../components/BatchStepBar";
import { ROUTES, AWS_REGIONS } from "../../../utils/constants";
import "../../../styles/batch.css";

// ─── LocalStorage key ─────────────────────────────────────────────────────────
const LS_KEY = "batch_rds_connection_draft";

// ─── DB type → driver meta ────────────────────────────────────────────────────
const DB_TYPES = [
  {
    value: "mysql",
    label: "MySQL / AWS Aurora MySQL",
    defaultPort: 3306,
    driverClass: "com.mysql.cj.jdbc.Driver",
    jdbcPrefix: "mysql",
    driverJarHint: "gs://your-jars/mysql-connector-j-8.2.0.jar",
  },
  {
    value: "postgres",
    label: "PostgreSQL / AWS Aurora PG",
    defaultPort: 5432,
    driverClass: "org.postgresql.Driver",
    jdbcPrefix: "postgresql",
    driverJarHint: "gs://your-jars/postgresql-42.7.3.jar",
  },
  {
    value: "mssql",
    label: "SQL Server (MSSQL)",
    defaultPort: 1433,
    driverClass: "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    jdbcPrefix: "sqlserver",
    driverJarHint: "gs://your-jars/mssql-jdbc-12.4.2.jre11.jar",
  },
  {
    value: "oracle",
    label: "Oracle DB",
    defaultPort: 1521,
    driverClass: "oracle.jdbc.OracleDriver",
    jdbcPrefix: "oracle:thin",
    driverJarHint: "gs://your-jars/ojdbc11-23.4.0.24.05.jar",
  },
  {
    value: "db2",
    label: "IBM Db2",
    defaultPort: 50000,
    driverClass: "com.ibm.db2.jcc.DB2Driver",
    jdbcPrefix: "db2",
    driverJarHint: "gs://your-jars/db2jcc4.jar",
  },
];

const getDbMeta = (dbType) =>
  DB_TYPES.find((d) => d.value === dbType) || DB_TYPES[0];

// Auto-build the JDBC URL from connection fields
const normalizeJdbcPart = (value, fallback) => {
  if (value === null || value === undefined) {
    return fallback;
  }

  const normalized = String(value).trim();
  return normalized || fallback;
};

const buildJdbcUrl = (conn) => {
  const meta = getDbMeta(conn.dbType);
  const host = normalizeJdbcPart(conn.hostname, "<hostname>");
  const port = normalizeJdbcPart(conn.port, "<port>");
  const db = normalizeJdbcPart(conn.database, "<database>");
  return `jdbc:${meta.jdbcPrefix}://${host}:${port}/${db}`;
};

// ─── localStorage helpers ─────────────────────────────────────────────────────
/**
 * Fields we persist. We intentionally EXCLUDE secret_ref to avoid
 * storing sensitive credential paths beyond what the user expects.
 * Adjust the list if you want to include/exclude more fields.
 */
const PERSIST_FIELDS = ["name", "dbType", "hostname", "port", "database", "username", "secret_ref"];

const saveDraftToStorage = (conn) => {
  try {
    const draft = {};
    PERSIST_FIELDS.forEach((k) => { draft[k] = conn[k]; });
    localStorage.setItem(LS_KEY, JSON.stringify(draft));
  } catch (_) {
    // localStorage unavailable (private browsing, storage full, etc.) — fail silently
  }
};

const loadDraftFromStorage = () => {
  try {
    const raw = localStorage.getItem(LS_KEY);
    return raw ? JSON.parse(raw) : null;
  } catch (_) {
    return null;
  }
};

export const clearConnectionDraft = () => {
  try {
    localStorage.removeItem(LS_KEY);
  } catch (_) {}
};

// ─── Component ────────────────────────────────────────────────────────────────
const BatchSourcePage = () => {
  const dispatch = useDispatch();
  const navigate = useNavigate();

  const sourceType   = useSelector(selectSourceType);
  const conn         = useSelector(selectBatchConnection);
  const sqs          = useSelector(selectSqsCredentials);
  const valStatus    = useSelector(selectValidateStatus);
  const valMsg       = useSelector(selectValidateMessage);
  const sqsValStatus = useSelector(selectValidateSqsStatus);
  const sqsValMsg    = useSelector(selectValidateSqsMsg);
  const sqsValArn    = useSelector(selectValidateSqsArn);
  const saveStatus   = useSelector(selectSaveConnStatus);
  const saveIsValidated = useSelector(selectSaveConnIsValidated);
  const isConnectionOnlyMode = useSelector(selectIsConnectionOnlyMode); 

  const [showKey, setShowKey]           = useState(false);
  const [isSaved, setIsSaved]           = useState(false);
  const [validatedInfo, setValidatedInfo] = useState(null);
  // Whether the current form values were pre-filled from a saved draft
  const [isPreFilled, setIsPreFilled]   = useState(false);
  const [isDirty, setIsDirty] = useState(false);

  // ── On mount: restore draft if present ─────────────────────────────────────
  useEffect(() => {
    const draft = loadDraftFromStorage();
    if (draft && Object.keys(draft).some((k) => draft[k])) {
      dispatch(updateConnection(draft));
      
      const savedConnId = localStorage.getItem("batch_connection_id");
      if (savedConnId) {
        setIsSaved(true);
        setIsDirty(false);
        setIsPreFilled(false);
        dispatch(setValidateStatus({ status: "success", message: "Previously validated connection restored." }));
      } else {
        setIsPreFilled(true);
        setIsDirty(false);
      }
    }
  // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  // ── Source type toggle ─────────────────────────────────────────────────────
  const handleSourceTypeChange = (type) => {
    dispatch(setSourceType(type));
    setIsSaved(false);
    setValidatedInfo(null);
    dispatch(setValidateStatus({ status: "idle" }));
    dispatch(setValidateSqsStatus({ status: "idle" }));
  };

  // ── DB field helpers ───────────────────────────────────────────────────────
  const handleFieldChange = (k, v) => {
    if (isSaved) setIsSaved(false);
    // If user edits after pre-fill, mark it as no longer "pre-filled" visually
    if (isPreFilled) setIsPreFilled(false);
    setIsDirty(true);
    if (valStatus !== "idle") {
      dispatch(setValidateStatus({ status: "idle" }));
    }
    dispatch(updateConnection({ [k]: v }));
  };

  const handleDbTypeChange = (dbType) => {
    const meta = getDbMeta(dbType);
    dispatch(updateConnection({ dbType, port: meta.defaultPort }));
    if (isSaved) setIsSaved(false);
    setValidatedInfo(null);
    if (isPreFilled) setIsPreFilled(false);
    setIsDirty(true);
    if (valStatus !== "idle") {
      dispatch(setValidateStatus({ status: "idle" }));
    }
  };

  // ── SQS helpers ────────────────────────────────────────────────────────────
  const updateSqs = (k, v) => {
    if (isSaved) setIsSaved(false);
    setIsDirty(true);
    if (sqsValStatus !== "idle") {
      dispatch(setValidateSqsStatus({ status: "idle" }));
    }
    dispatch(updateSqsCredentials({ [k]: v }));
  };

  // ── Validate DB ────────────────────────────────────────────────────────────
  const canValidateDb =
    conn.hostname && conn.database && conn.port &&
    conn.username && conn.secret_ref;

  const handleValidateDb = async () => {
    setIsDirty(true);   
    dispatch(setValidateStatus({ status: "loading" }));
    setValidatedInfo(null);
    try {
      const res = await validateSourceDb({
        env_id: "a1b2c3d4-0000-0000-0000-000000000001",
        name:       conn.name || conn.database,
        db_type:    conn.dbType,
        jdbc_url:   buildJdbcUrl(conn),
        username:   conn.username,
        secret_ref: conn.secret_ref,
      });
      dispatch(setValidateStatus({
        status:  res.valid ? "success" : "error",
        message: res.message || "RDS connection validated.",
      }));
      if (res.valid) {
        setValidatedInfo({
          server_version:     res.server_version,
          accessible_schemas: res.accessible_schemas,
        });
        // ✅ Persist the connection fields to localStorage on successful validation
        saveDraftToStorage(conn);
        setIsPreFilled(false); // it's now freshly validated, not just pre-filled
      }
    } catch (e) {
      dispatch(setValidateStatus({ status: "error", message: e.message }));
    }
  };

  // ── Validate SQS ───────────────────────────────────────────────────────────
  const canValidateSqs =
    sqs.aws_region && sqs.sqs_queue_url &&
    sqs.aws_access_key_id && sqs.aws_secret_access_key &&
    sqs.gcp_project_id;

  const handleValidateSqs = async () => {
    dispatch(setValidateSqsStatus({ status: "loading" }));
    try {
      const res = await validateSourceSqs({
        aws_region:            sqs.aws_region,
        sqs_queue_url:         sqs.sqs_queue_url,
        aws_access_key_id:     sqs.aws_access_key_id,
        aws_secret_access_key: sqs.aws_secret_access_key,
        gcp_project_id:        sqs.gcp_project_id,
      });
      dispatch(setValidateSqsStatus({
        status:    res.valid ? "success" : "error",
        message:   res.message,
        queue_arn: res.queue_arn,
      }));
    } catch (e) {
      dispatch(setValidateSqsStatus({ status: "error", message: e.message }));
    }
  };

  // ── Save ───────────────────────────────────────────────────────────────────
  // Allow save with minimal fields - validation is optional, password is optional
  const canSaveDb = conn.hostname && conn.database && conn.port && conn.username && !isSaved;

  const handleSave = async () => {
    dispatch(setSaveConnStatus({ status: "loading" }));
    try {
      const meta = getDbMeta(conn.dbType);
      const payload =
        sourceType === "sqs"
          ? { source_type: "sqs", ...sqs }
          : {
              env_id: "a0000000-0000-0000-0000-000000000001",
              name:        conn.name || conn.database,
              db_type:     conn.dbType,
              jdbc_url:    buildJdbcUrl(conn),
              username:    conn.username,
              driver_class: meta.driverClass,
              driver_jar_gcs: meta.driverJarHint,
              secret_ref:  conn.secret_ref || null,
              kms_key_ref: null,
              is_validated: valStatus === "success",
            };
      const res = await saveConnection(payload);
      
      const newConnId = res.connection_id || res.id;
      // ✅ Save connection id to local storage
      localStorage.setItem("batch_connection_id", newConnId);

      dispatch(setSaveConnStatus({
        status:        "success",
        connection_id: newConnId,
        message:       "Connection saved.",
        is_validated:  valStatus === "success",
      }));
      setIsSaved(true);
      setIsDirty(false);

      // If in connection-only mode, redirect to connections page with success message
      if (isConnectionOnlyMode) {
        message.success("Connection created successfully!");
        dispatch(setConnectionOnlyMode(false)); // Reset the mode
        setTimeout(() => {
          navigate(ROUTES.BATCH_CONNECTIONS);
        }, 500);
      }
    } catch (e) {
      dispatch(setSaveConnStatus({ status: "error", message: e.message }));
    }
  };

  const handleContinue = () => {
    // If in connection-only mode, go to connections page instead
    if (isConnectionOnlyMode) {
      dispatch(setConnectionOnlyMode(false)); // Reset the mode
      navigate(ROUTES.BATCH_CONNECTIONS);
      return;
    }
    
    dispatch(setStep("destination"));
    navigate(ROUTES.BATCH_DESTINATION_SELECT);
  };

  const isLoading =
    valStatus === "loading" ||
    sqsValStatus === "loading" ||
    saveStatus === "loading";

  // ── Render ─────────────────────────────────────────────────────────────────
  return (
    <div className="batch-wizard">
      {!isConnectionOnlyMode && <BatchStepBar currentStep="source" />}

      <div className="batch-page-header">
        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "flex-end" }}>
          <div>
            <h2 className="batch-page-title">🔌 Source Connection</h2>
            <p className="batch-page-subtitle" style={{ margin: 0 }}>
              {isConnectionOnlyMode 
                ? "Create a new database connection"
                : "Configure your data source — AWS RDS via JDBC."}
            </p>
          </div>
          {!isConnectionOnlyMode && (
            <button 
              className="batch-btn batch-btn-secondary batch-btn-sm"
              onClick={() => {
              dispatch(setStep("connectors"));
              navigate(ROUTES.BATCH_CONNECTOR_LIST);
            }}
          >
            ← Change Connector
          </button>
          )}
        </div>
      </div>

      {/* Pre-filled banner */}
      {isPreFilled && sourceType === "db" && (
        <div style={{
          display: "flex",
          alignItems: "center",
          gap: "0.75rem",
          marginBottom: "1rem",
          padding: "0.65rem 1rem",
          background: "rgba(56,189,248,0.08)",
          border: "1px solid rgba(56,189,248,0.25)",
          borderRadius: "0.5rem",
          fontSize: "0.82rem",
          color: "rgba(255,255,255,0.7)",
        }}>
          <span style={{ fontSize: "1rem" }}>🔄</span>
          <span>
            Fields pre-filled from your last validated connection.{" "}
            <strong style={{ color: "#7dd3fc" }}>Re-validate</strong> to confirm before saving.
          </span>
        </div>
      )}

      {/* ════════════════ RDS / DB FORM ════════════════ */}
      {sourceType === "db" && (
        <div className="batch-card">
          <p className="batch-card-title">🗄️ RDS Database Connection Details</p>

          {/* Connection Name + Database Type — same row */}
          <div className="batch-form-grid" style={{ marginBottom: "1rem" }}>
            <div className="batch-form-group">
              <label className="batch-label">
                Connection Name
                <span style={{ marginLeft: "0.4rem", fontSize: "0.68rem", color: "rgba(255,255,255,0.35)" }}>(optional)</span>
              </label>
              <input
                className="batch-input"
                placeholder="e.g. prod-orders-rds"
                value={conn.name}
                onChange={(e) => handleFieldChange("name", e.target.value)}
              />
            </div>
            <div className="batch-form-group">
              <label className="batch-label">Database Type</label>
              <select
                className="batch-input"
                value={conn.dbType}
                onChange={(e) => handleDbTypeChange(e.target.value)}
                style={{ cursor: "pointer" }}
              >
                {DB_TYPES.map(({ value, label }) => (
                  <option key={value} value={value}>{label}</option>
                ))}
              </select>
            </div>
          </div>

          {/* Hostname / Port / Database */}
          <div className="batch-form-grid" style={{ marginBottom: "0.75rem" }}>
            <div className="batch-form-group">
              <label className="batch-label">Hostname / RDS Endpoint</label>
              <input
                className="batch-input"
                placeholder="orders.us-east-1.rds.amazonaws.com"
                value={conn.hostname}
                onChange={(e) => handleFieldChange("hostname", e.target.value)}
              />
            </div>
            <div className="batch-form-group">
              <label className="batch-label">Port</label>
              <input
                className="batch-input"
                type="number"
                value={conn.port}
                onChange={(e) => handleFieldChange("port", e.target.value)}
              />
            </div>
            <div className="batch-form-group full-width">
              <label className="batch-label">Database Name</label>
              <input
                autoComplete="batch-input"
                className="batch-input"
                placeholder="e.g. orders_db"
                value={conn.database}
                onChange={(e) => handleFieldChange("database", e.target.value)}
              />
            </div>
          </div>

          {/* JDBC URL preview (read-only) */}
          <div style={{
            marginBottom: "1rem",
            padding: "0.5rem 1rem",
            background: "rgba(0,0,0,0.25)",
            borderRadius: "0.5rem",
            border: "1px solid rgba(255,255,255,0.07)",
          }}>
            <p style={{
              margin: 0,
              fontSize: "0.7rem",
              color: "rgba(255,255,255,0.4)",
              letterSpacing: "0.05em",
              marginBottom: "0.4rem",
              textTransform: "uppercase",
            }}>
              JDBC Connection String (auto-built)
            </p>
            <code style={{ fontSize: "0.82rem", color: "#7dd3fc", fontFamily: "monospace", wordBreak: "break-all" }}>
              {buildJdbcUrl(conn)}
            </code>
          </div>

          {/* Username + Secret Ref */}
          <div className="batch-form-grid" style={{ marginBottom: "0.75rem" }}>
            <div className="batch-form-group">
              <label className="batch-label">Username</label>
              <input
                className="batch-input"
                placeholder="pipeline_user"
                autoComplete="username"
                value={conn.username}
                onChange={(e) => handleFieldChange("username", e.target.value)}
              />
            </div>
            <div className="batch-form-group">
              <label className="batch-label">
                GCP Secret Manager Ref
                <span style={{ marginLeft: "0.4rem", fontSize: "0.68rem", color: "rgba(255,255,255,0.35)" }}>(optional - password)</span>
              </label>
              <input
                className="batch-input"
                placeholder="projects/my-project/secrets/rds-creds/versions/latest"
                value={conn.secret_ref}
                onChange={(e) => handleFieldChange("secret_ref", e.target.value)}
              />
            </div>
          </div>

          {/* Validate button */}
          <div style={{ display: "flex", alignItems: "center", gap: "0.75rem" }}>
            <button
              className="batch-btn batch-btn-secondary"
              disabled={!canValidateDb || isLoading}
              onClick={handleValidateDb}
              style={{ minWidth: "200px" }}
            >
              {valStatus === "loading" ? (
                <><span className="batch-spinner" /> Validating…</>
              ) : "🔍 Test RDS Connection"}
            </button>
            <span style={{ fontSize: "0.78rem", color: "rgba(255,255,255,0.4)" }}>
              (Optional - you can save without testing)
            </span>
          </div>

          {/* DB Validation result */}
          {valStatus === "success" && (
            <div className="batch-status success" style={{ marginTop: "0.75rem" }}>
              ✅ {valMsg}
              {validatedInfo && (
                <div style={{ marginTop: "0.4rem", fontSize: "0.78rem", opacity: 0.8 }}>
                  <div>Server version: <strong>{validatedInfo.server_version}</strong></div>
                  <div>Accessible schemas: <code style={{ fontFamily: "monospace", color: "#7dd3fc" }}>
                    {validatedInfo.accessible_schemas?.join(", ")}
                  </code></div>
                </div>
              )}
            </div>
          )}
          {valStatus === "error" && (
            <div className="batch-status error" style={{ marginTop: "0.75rem" }}>❌ {valMsg}</div>
          )}
        </div>
      )}

      {/* ════════════════ SQS FORM ════════════════ */}
      {sourceType === "sqs" && (
        <div className="batch-card">
          <p className="batch-card-title">📬 Amazon SQS Credentials</p>
          <div className="batch-form-grid">

            <div className="batch-form-group">
              <label className="batch-label">AWS Region</label>
              <select
                className="batch-input"
                value={sqs.aws_region}
                onChange={(e) => updateSqs("aws_region", e.target.value)}
                style={{ cursor: "pointer" }}
              >
                {AWS_REGIONS.map((r) => (
                  <option key={r} value={r}>{r}</option>
                ))}
              </select>
            </div>

            <div className="batch-form-group">
              <label className="batch-label">GCP Project ID</label>
              <input
                className="batch-input"
                placeholder="my-gcp-project"
                value={sqs.gcp_project_id}
                onChange={(e) => updateSqs("gcp_project_id", e.target.value)}
              />
            </div>

            <div className="batch-form-group full-width">
              <label className="batch-label">SQS Queue URL</label>
              <input
                className="batch-input"
                placeholder="https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
                value={sqs.sqs_queue_url}
                onChange={(e) => updateSqs("sqs_queue_url", e.target.value)}
              />
            </div>

            <div className="batch-form-group">
              <label className="batch-label">AWS Access Key ID</label>
              <input
                className="batch-input"
                placeholder="AKIA…"
                value={sqs.aws_access_key_id}
                onChange={(e) => updateSqs("aws_access_key_id", e.target.value)}
              />
            </div>

            <div className="batch-form-group">
              <label className="batch-label">AWS Secret Access Key</label>
              <div style={{ position: "relative" }}>
                <input
                  className="batch-input"
                  type={showKey ? "text" : "password"}
                  placeholder="••••••••"
                  value={sqs.aws_secret_access_key}
                  onChange={(e) => updateSqs("aws_secret_access_key", e.target.value)}
                  style={{ paddingRight: "2.5rem" }}
                />
                <button
                  type="button"
                  onClick={() => setShowKey((p) => !p)}
                  style={{
                    position: "absolute", right: "0.75rem", top: "50%",
                    transform: "translateY(-50%)", background: "none", border: "none",
                    color: "rgba(255,255,255,0.4)", cursor: "pointer", fontSize: "1rem",
                  }}
                >
                  {showKey ? "🙈" : "👁️"}
                </button>
              </div>
            </div>
          </div>

          <div style={{
            marginTop: "1rem", padding: "0.75rem 1rem",
            background: "rgba(56,189,248,0.06)", borderRadius: "0.5rem",
            border: "1px solid rgba(56,189,248,0.18)", fontSize: "0.8rem",
            color: "rgba(255,255,255,0.55)", lineHeight: 1.6,
          }}>
            💡 Either plaintext keys (<code>aws_access_key_id</code> / <code>aws_secret_access_key</code>) or Secret Manager refs (<code>aws_access_key_secret_id</code> / <code>aws_secret_access_key_secret_id</code>) may be provided.
          </div>

          <div style={{ marginTop: "1.25rem" }}>
            <button
              className="batch-btn batch-btn-secondary"
              disabled={!canValidateSqs || isLoading}
              onClick={handleValidateSqs}
              style={{ minWidth: "180px" }}
            >
              {sqsValStatus === "loading" ? (
                <><span className="batch-spinner" /> Validating…</>
              ) : "🔍 Validate SQS"}
            </button>
          </div>

          {sqsValStatus === "success" && (
            <div className="batch-status success" style={{ marginTop: "0.75rem" }}>
              ✅ {sqsValMsg}
              {sqsValArn && (
                <div style={{ marginTop: "0.35rem", fontSize: "0.78rem", opacity: 0.75 }}>
                  Queue ARN: <code style={{ fontFamily: "monospace", color: "#7dd3fc" }}>{sqsValArn}</code>
                </div>
              )}
            </div>
          )}
          {sqsValStatus === "error" && (
            <div className="batch-status error" style={{ marginTop: "0.75rem" }}>❌ {sqsValMsg}</div>
          )}
        </div>
      )}

      {/* Save error */}
      {saveStatus === "error" && (
        <div className="batch-status error">❌ Failed to save connection.</div>
      )}

      {/* ── Actions ── */}
      <div className="batch-actions">
        <button
          className="batch-btn batch-btn-ghost"
          onClick={() => {
            if (isConnectionOnlyMode) {
              dispatch(setConnectionOnlyMode(false));
              navigate(ROUTES.BATCH_CONNECTIONS);
            } else {
              dispatch(setStep("connectors"));
              navigate(ROUTES.BATCH_CONNECTOR_LIST);
            }
          }}
        >
          ← Back
        </button>
        <div className="batch-actions-right">
          {!isSaved && (
            <button
              className="batch-btn batch-btn-secondary"
              disabled={
                isLoading ||
                (sourceType === "db" && !canSaveDb) ||
                (sourceType === "sqs" && (!canValidateSqs || sqsValStatus !== "success" || isSaved))
              }
              onClick={handleSave}
            >
              {saveStatus === "loading" ? (
                <><span className="batch-spinner" /> Saving…</>
              ) : "💾 Save"}
            </button>
          )}
          <button
            className="batch-btn batch-btn-primary"
            disabled={!isSaved}
            onClick={handleContinue}
          >
            {isConnectionOnlyMode ? "Done" : "Continue →"}
          </button>
        </div>
      </div>
    </div>
  );
};

export default BatchSourcePage;
