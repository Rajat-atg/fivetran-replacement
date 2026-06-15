// ═══════════════════════════════════════════════════════════
// Connection Utilities — Helper functions for connections
// ═══════════════════════════════════════════════════════════

import { DB_TYPE_MAP } from "../constants/connectionConstants";

/**
 * Parse JDBC URL to extract hostname, port, and database
 */
export const parseJdbcUrl = (jdbcUrl) => {
  if (!jdbcUrl) return { hostname: "", port: "", database: "" };

  // Try standard format: jdbc:type://hostname:port/database
  let match = jdbcUrl.match(/jdbc:\w+:\/\/(.+?):(\d+)\/(.+)/);
  if (match) {
    return {
      hostname: match[1],
      port: match[2],
      database: match[3],
    };
  }

  // Try alternative format
  match = jdbcUrl.match(/:\/\/([^\/:]+)(?::(\d+))?(?:\/|:)(.+)/);
  if (match) {
    return {
      hostname: match[1],
      port: match[2] || "",
      database: match[3] || "",
    };
  }

  return { hostname: "", port: "", database: "" };
};

/**
 * Normalize database type to standard format
 */
export const normalizeDbType = (dbType) => {
  if (!dbType) return "postgres";
  
  const normalized = dbType.toLowerCase();
  
  for (const [key, value] of Object.entries(DB_TYPE_MAP)) {
    if (normalized.includes(key)) {
      return value;
    }
  }
  
  return normalized;
};

/**
 * Create connection draft for editing
 */
export const createConnectionDraft = (connection) => {
  const { hostname, port, database } = parseJdbcUrl(connection.jdbc_url);
  
  return {
    batch_connector_id: connection.batch_connector_id || connection.id || null,
    connection_id: connection.batch_connector_id || connection.id || null,
    env_id: connection.env_id || "",
    name: connection.name || "",
    dbType: normalizeDbType(connection.db_type),
    connection_mode: connection.connection_mode || "direct",
    hostname: connection.hostname || hostname,
    port: connection.port || port,
    database: connection.database || database,
    username: connection.username || "",
    jdbc_url_override: connection.jdbc_url || "",
    secret_ref: connection.credential_ref || connection.secret_ref || "",
    network_provider: connection.network_provider || null,
    network_region: connection.network_region || null,
    network_account_id: connection.network_account_id || null,
    control_plane_auth_mode: connection.control_plane_auth_mode || "oidc_role",
    control_plane_role_arn: connection.control_plane_role_arn || null,
    jump_bastion_id: connection.jump_bastion_id || null,
    ssh_host: connection.jump_host || "",
    ssh_port: connection.jump_port || 22,
    ssh_username: connection.jump_user || "",
    ssh_key_secret_ref: connection.jump_private_key_secret_ref || "",
    tunnel_target_host_override: connection.tunnel_target_host_override || null,
    tunnel_target_port_override: connection.tunnel_target_port_override || null,
    tunnel_connect_timeout_sec: connection.tunnel_connect_timeout_sec || 15,
    tunnel_keepalive_sec: connection.tunnel_keepalive_sec || 30,
  };
};

/**
 * Clear batch-related localStorage items
 */
export const clearBatchLocalStorage = () => {
  Object.keys(localStorage).forEach((key) => {
    if (key.startsWith("batch_")) {
      localStorage.removeItem(key);
    }
  });
};

/**
 * Save connection draft to localStorage
 */
export const saveConnectionDraft = (draft, connectionId) => {
  localStorage.setItem("batch_rds_connection_draft", JSON.stringify(draft));
  if (connectionId) {
    localStorage.setItem("batch_connector_id", connectionId);
  }
};

/**
 * Format date for display
 */
export const formatDate = (dateString) => {
  if (!dateString) return "N/A";
  return new Date(dateString).toLocaleDateString();
};

/**
 * Get status display name
 */
export const getStatusName = (status, statusColors) => {
  return (
    Object.keys(statusColors).find(
      (k) => k.toLowerCase() === (status || "active").toLowerCase()
    ) || "Active"
  );
};
