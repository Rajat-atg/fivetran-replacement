
export const FILTER_TABS = ["All", "Running", "Failed", "Succeeded", "Paused"];

export const STATUS_TAG_COLOR = {
  Running:   "success",
  Failed:    "error",
  Paused:    "default",
  Pending:   "warning",
  Succeeded: "success",
};

export const STATUS_TAG_ICON_NAME = {
  Running:   "PlayCircleOutlined",
  Failed:    "CloseCircleOutlined",
  Paused:    "PauseCircleOutlined",
  Pending:   "PauseCircleOutlined",
  Succeeded: "CheckCircleOutlined",
};

export const getStatusInfo = (pipeline) => {
  if (pipeline.rollback) {
    if (pipeline.rollback.auto_triggered && pipeline.rollback.failed_error) {
      return { label: "Failed", cls: "failed", dot: "#ef5350", badge: "error" };
    }
    return { label: "Rolled Back", cls: "paused", dot: "#FBBC04", badge: "paused" };
  }

  const raw = (
    pipeline.last_run_status ||
    pipeline.state ||
    pipeline.status ||
    "pending"
  ).toLowerCase();

  if (raw.includes("run"))                          return { label: "Running",     cls: "running",   dot: "#4A90E2", badge: "running"  };
  if (raw.includes("fail") || raw.includes("err"))  return { label: "Failed",      cls: "failed",    dot: "#ef5350", badge: "error"    };
  if (raw.includes("paus"))                         return { label: "Paused",      cls: "paused",    dot: "#FBBC04", badge: "paused"   };
  if (raw.includes("roll"))                         return { label: "Rolled Back", cls: "paused",    dot: "#FBBC04", badge: "paused"   };
  if (raw.includes("succ") || raw.includes("comp")) return { label: "Succeeded",   cls: "succeeded", dot: "#34A853", badge: "success"  };

  return { label: "Pending", cls: "pending", dot: "#A8B8CC", badge: "pending" };
};