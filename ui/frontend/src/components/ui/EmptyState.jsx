import React from "react";

const EmptyState = ({ icon = "📭", message = "No data found.", action = null }) => (
  <div className="empty-state">
    <span className="empty-state__icon">{icon}</span>
    <span className="empty-state__message">{message}</span>
    {action && <div className="empty-state__action">{action}</div>}
  </div>
);

export default EmptyState;
