// ═══════════════════════════════════════════════════════════
// Connection Constants — Status colors and filter options
// ═══════════════════════════════════════════════════════════

export const STATUS_COLORS = {
  Active: {
    dot: "#34A853",
    bg: "rgba(52,168,83,0.15)",
    text: "#34A853",
    border: "rgba(52,168,83,0.3)",
  },
  Paused: {
    dot: "#FBBC04",
    bg: "rgba(251,188,4,0.15)",
    text: "#FBBC04",
    border: "rgba(251,188,4,0.3)",
  },
  Running: {
    dot: "#4A90E2",
    bg: "rgba(74,144,226,0.15)",
    text: "#4A90E2",
    border: "rgba(74,144,226,0.3)",
  },
  Failed: {
    dot: "#ef5350",
    bg: "rgba(239,83,80,0.15)",
    text: "#ef5350",
    border: "rgba(239,83,80,0.3)",
  },
};

export const STATUS_FILTER_OPTIONS = [
  { label: "All", value: "All" },
  { label: "Active", value: "Active" },
  { label: "Paused", value: "Paused" },
  { label: "Running", value: "Running" },
  { label: "Failed", value: "Failed" },
];

export const DB_TYPE_MAP = {
  postgres: "postgres",
  postgresql: "postgres",
  mysql: "mysql",
  sqlserver: "mssql",
  mssql: "mssql",
};
