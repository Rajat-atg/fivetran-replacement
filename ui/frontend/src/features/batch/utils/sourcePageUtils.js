// ═══════════════════════════════════════════════════════════
// Source Page Utilities
// ═══════════════════════════════════════════════════════════

import { getDbMeta } from "../constants/dbTypeConstants";

const LS_KEY = "batch_rds_connection_draft";
const PERSIST_FIELDS = [
  "batch_connector_id",
  "connection_id",
  "env_id",
  "name",
  "dbType",
  "connection_mode",
  "hostname",
  "port",
  "database",
  "username",
  "secret_ref",
  "ssh_host",
  "ssh_port",
  "ssh_username",
  "ssh_key_secret_ref",
];

/**
 * Build JDBC URL from connection fields
 */
const normalizeJdbcPart = (value, fallback) => {
  if (value === null || value === undefined) {
    return fallback;
  }

  const normalized = String(value).trim();
  return normalized || fallback;
};

export const buildJdbcUrl = (conn) => {
  const meta = getDbMeta(conn.dbType);
  const host = normalizeJdbcPart(conn.hostname, "<hostname>");
  const port = normalizeJdbcPart(conn.port, "<port>");
  const db = normalizeJdbcPart(conn.database, "<database>");
  return `jdbc:${meta.jdbcPrefix}://${host}:${port}/${db}`;
};

/**
 * Save connection draft to localStorage
 */
export const saveDraftToStorage = (conn) => {
  try {
    const draft = {};
    PERSIST_FIELDS.forEach((k) => {
      draft[k] = conn[k];
    });
    localStorage.setItem(LS_KEY, JSON.stringify(draft));
  } catch (_) {
    // localStorage unavailable - fail silently
  }
};

/**
 * Load connection draft from localStorage
 */
export const loadDraftFromStorage = () => {
  try {
    const raw = localStorage.getItem(LS_KEY);
    return raw ? JSON.parse(raw) : null;
  } catch (_) {
    return null;
  }
};

/**
 * Clear connection draft from localStorage
 */
export const clearConnectionDraft = () => {
  try {
    localStorage.removeItem(LS_KEY);
  } catch (_) {}
};

/**
 * Check if DB connection can be validated
 * SSH tunnel fields are now optional - validation can proceed without them
 */
export const canValidateDb = (conn) => {
  const baseFieldsValid = Boolean(
    conn.hostname &&
      conn.database &&
      conn.port &&
      conn.username &&
      conn.secret_ref
  );

  // SSH tunnel fields are optional for validation
  return baseFieldsValid;
};

/**
 * Check if DB connection can be saved
 * SSH tunnel fields are now optional - save can proceed without them
 */
export const canSaveDb = (conn, isSaved) => {
  const baseFieldsValid = Boolean(
    conn.hostname && conn.database && conn.port && conn.username && !isSaved
  );

  // SSH tunnel fields are optional for saving
  return baseFieldsValid;
};

/**
 * Create save payload for connection
 */
export const createSavePayload = (sourceType, conn, sqs, _meta, isValidated = false) => {
  if (sourceType === "sqs") {
    return { source_type: "sqs", ...sqs };
  }

  const payload = {
    batch_connector_id: conn.batch_connector_id || null,
    env_id: conn.env_id || localStorage.getItem("selected_environment_id") || null,
    name: conn.name || conn.database,
    db_type: conn.dbType,
    jdbc_url: buildJdbcUrl(conn),
    username: conn.username,
    secret_ref: conn.secret_ref || null,
    kms_key_ref: null,
    connection_mode: conn.connection_mode || "direct",
    // Network and auth configuration (optional)
    network_provider: conn.network_provider || null,
    network_region: conn.network_region || null,
    network_account_id: conn.network_account_id || null,
    control_plane_auth_mode: conn.control_plane_auth_mode || "oidc_role",
    control_plane_role_arn: conn.control_plane_role_arn || null,
    is_validated: Boolean(isValidated),
  };

  // Add SSH tunnel fields if connection mode is ssh_tunnel (all fields are optional)
  if (conn.connection_mode === "ssh_tunnel") {
    payload.jump_bastion_id = conn.jump_bastion_id || null;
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
};// In sourcePageUtils.js
export const parseJdbcUrl = (jdbcUrl) => {
  if (!jdbcUrl) return {};
  // Matches: jdbc:<type>://<host>:<port>/<database>
  const match = jdbcUrl.match(/^jdbc:[^:]+:\/\/([^:\/]+):(\d+)\/([^?]+)/);
  if (!match) return {};
  return {
    hostname: match[1],
    port: match[2],
    database: match[3],
  };
};
