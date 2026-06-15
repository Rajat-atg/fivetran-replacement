import "./ConnectionStatus.css";

const Spinner = () => (
  <svg width="14" height="14" viewBox="0 0 24 24" fill="none" className="connection-status-spinner">
    <circle cx="12" cy="12" r="10" stroke="currentColor" strokeWidth="2.5" strokeOpacity="0.25"/>
    <path d="M12 2a10 10 0 0110 10" stroke="currentColor" strokeWidth="2.5" strokeLinecap="round"/>
  </svg>
);

const CONFIG = {
  testing: {
    className: "connection-status-testing",
    label: "Testing connection…",
    icon: <Spinner />,
  },
  success: {
    className: "connection-status-success",
    label: "Connected",
    icon: (
      <svg width="14" height="14" viewBox="0 0 14 14" fill="none" className="connection-status-icon">
        <circle cx="7" cy="7" r="6" fill="currentColor" fillOpacity="0.2"/>
        <path d="M4 7l2 2 4-4" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
      </svg>
    ),
  },
  created: {
    className: "connection-status-created",
    label: "Source Created",
    icon: (
      <svg width="14" height="14" viewBox="0 0 14 14" fill="none" className="connection-status-icon">
        <circle cx="7" cy="7" r="6" fill="currentColor" fillOpacity="0.2"/>
        <path d="M7 4v6M4 7h6" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
      </svg>
    ),
  },
  error: {
    className: "connection-status-error",
    label: "Connection Failed",
    icon: (
      <svg width="14" height="14" viewBox="0 0 14 14" fill="none" className="connection-status-icon">
        <circle cx="7" cy="7" r="6" fill="currentColor" fillOpacity="0.15"/>
        <path d="M5 5l4 4M9 5l-4 4" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round"/>
      </svg>
    ),
  },
};

const ConnectionStatus = ({ status, message }) => {
  if (!status) return null;
  const cfg = CONFIG[status];
  if (!cfg) return null;

  return (
    <div className={`connection-status ${cfg.className}`}>
      <div className="connection-status-icon-wrapper">{cfg.icon}</div>
      <div className="connection-status-content">
        <div className="connection-status-label">
          {cfg.label}
        </div>
        {message && (
          <div className={`connection-status-message ${status === "success" ? "monospace" : ""}`}>
            {message}
          </div>
        )}
      </div>
    </div>
  );
};

export default ConnectionStatus;