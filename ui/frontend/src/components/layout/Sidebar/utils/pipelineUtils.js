export const STATUS_COLORS = {
  running: "#4A90E2",
  succeeded: "#34A853",
  success: "#34A853",
  failed: "#ef5350",
  error: "#ef5350",
  paused: "#FBBC04",
  pending: "#A8B8CC",
};

export const getRecentStatus = (pipeline) => {
  const raw = (
    pipeline.last_run_status ||
    pipeline.state ||
    pipeline.status ||
    "pending"
  ).toLowerCase();

  if (raw.includes("run")) return "running";
  if (raw.includes("fail") || raw.includes("err")) return "failed";
  if (raw.includes("succ") || raw.includes("comp")) return "succeeded";
  if (raw.includes("paus")) return "paused";
  return "pending";
};

export const timeAgo = (dateStr) => {
  if (!dateStr) return "";

  const diff = Math.floor((Date.now() - new Date(dateStr).getTime()) / 1000);

  if (diff < 60) return `${diff}s ago`;
  if (diff < 3600) return `${Math.floor(diff / 60)}m ago`;
  if (diff < 86400) return `${Math.floor(diff / 3600)}h ago`;
  return `${Math.floor(diff / 86400)}d ago`;
};
