import React from "react";
import { getStatusInfo } from "@/utils/statusHelpers";
import { formatDateTime, formatActivityLabel } from "@/utils/helpers";
import spinnerIcon from "@/assets/icons/spinner.svg";

const DashboardActivityPanel = ({ activity, loading, error }) => (
  <section className="overview-panel">
    <div className="overview-panel__header">
      <span className="overview-panel__title">Recent Activity</span>
      {error && <span className="overview-panel__error">Partial data unavailable</span>}
    </div>
    {loading ? (
      <div className="overview-panel__empty">
        <img src={spinnerIcon} width={18} height={18} alt="loading" />
        <span>Loading activity...</span>
      </div>
    ) : activity.length === 0 ? (
      <div className="overview-panel__empty">No recent activity found.</div>
    ) : (
      <div className="activity-list">
        {activity.slice(0, 8).map((item) => (
          <div key={item.id} className="activity-item">
            <div className="activity-item__main">
              <span className={`activity-item__dot activity-item__dot--${getStatusInfo(item).badge}`} />
              <div className="activity-item__text">
                <span className="activity-item__title">{item.pipelineName}</span>
                <span className="activity-item__detail">
                  {formatActivityLabel(item.type)}
                  {item.detail ? ` · ${item.detail}` : ""}
                </span>
              </div>
            </div>
            <span className="activity-item__time">{formatDateTime(item.occurredAt)}</span>
          </div>
        ))}
      </div>
    )}
  </section>
);

export default DashboardActivityPanel;
