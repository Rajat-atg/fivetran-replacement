import React from "react";
import { Tag } from "antd";
import { formatDateTime, formatNumber } from "@/utils/helpers";
import spinnerIcon from "@/assets/icons/spinner.svg";

const PipelineHealthPanel = ({ health, loading, error, selectedId }) => {
  const lastRun = health?.last_run;
  const runStats = health?.run_stats_7d || {};
  const dqHealth = health?.dq_health_7d || {};

  return (
    <section className="overview-panel">
      <div className="overview-panel__header">
        <span className="overview-panel__title">Pipeline Health</span>
        {error && <span className="overview-panel__error">Health unavailable</span>}
      </div>
      {!selectedId ? (
        <div className="overview-panel__empty">Select a stream pipeline to view health.</div>
      ) : loading ? (
        <div className="overview-panel__empty">
          <img src={spinnerIcon} width={18} height={18} alt="loading" />
          <span>Loading health...</span>
        </div>
      ) : !health ? (
        <div className="overview-panel__empty">No health data available.</div>
      ) : (
        <>
          <div className="health-panel__headline">
            <span className="health-panel__name">{health.name}</span>
            <Tag color={health.state === "active" ? "success" : "default"}>{health.state}</Tag>
          </div>
          <div className="health-grid">
            <div className="health-metric">
              <span className="health-metric__label">Last Run</span>
              <span className="health-metric__value">{lastRun?.status || "No runs"}</span>
              <span className="health-metric__hint">{formatDateTime(lastRun?.started_at)}</span>
            </div>
            <div className="health-metric">
              <span className="health-metric__label">7d Success</span>
              <span className="health-metric__value">{runStats.success_rate ?? 0}%</span>
              <span className="health-metric__hint">{formatNumber(runStats.total_runs)} runs</span>
            </div>
            <div className="health-metric">
              <span className="health-metric__label">DQ Pass Rate</span>
              <span className="health-metric__value">
                {dqHealth.pass_rate_pct == null ? "n/a" : `${dqHealth.pass_rate_pct}%`}
              </span>
              <span className="health-metric__hint">{dqHealth.last_run_status || "No DQ run"}</span>
            </div>
            <div className="health-metric">
              <span className="health-metric__label">Alerts</span>
              <span className="health-metric__value">{health.alerts_firing || 0}</span>
              <span className="health-metric__hint">
                {health.last_deployed
                  ? `Deployed ${formatDateTime(health.last_deployed.deployed_at)}`
                  : "No deployment"}
              </span>
            </div>
          </div>
        </>
      )}
    </section>
  );
};

export default PipelineHealthPanel;
