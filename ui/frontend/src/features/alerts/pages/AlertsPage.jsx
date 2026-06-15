import { useState, useEffect, useMemo, useCallback } from "react";
import { useLocation, useNavigate } from "react-router-dom";
import {
  getAllPipelineAlerts,
  getAllPipelines,
  getPipelineAlerts,
  putPipelineAlerts,
  ALERT_TYPES,
  ALERT_SEVERITY,
  ALERT_TYPE_LABELS,
} from "@/services/alertsApi";
import AppModal from "@/components/ui/AppModal";
import "@/styles/alerts.css";
import "./AlertsPage.css";

// ── Helpers ──────────────────────────────────────────────────────────────────

const SEVERITY_ORDER = { critical: 0, warning: 1, info: 2 };

const getSeverity = (alertType) => ALERT_SEVERITY[alertType] || "info";

const formatDate = (iso) => {
  if (!iso) return "—";
  try {
    return new Date(iso).toLocaleString(undefined, {
      month: "short",
      day: "numeric",
      hour: "numeric",
      minute: "2-digit",
    });
  } catch {
    return iso;
  }
};

const formatThreshold = (threshold) => {
  if (!threshold || Object.keys(threshold).length === 0) return "—";
  return Object.entries(threshold)
    .map(([k, v]) => `${k}: ${v}`)
    .join(", ");
};

const Spinner = () => (
  <svg
    width={18}
    height={18}
    viewBox="0 0 24 24"
    fill="none"
    className="alerts-spinner"
  >
    <circle cx="12" cy="12" r="10" stroke="#4e96f5" strokeWidth="2.5" strokeOpacity="0.25" />
    <path d="M12 2a10 10 0 0110 10" stroke="#4e96f5" strokeWidth="2.5" strokeLinecap="round" />
  </svg>
);

// ── Summary Strip ────────────────────────────────────────────────────────────
const SummaryStrip = ({ alerts }) => {
  const total   = alerts.length;
  const critical = alerts.filter((a) => getSeverity(a.alert_type) === "critical" && a.enabled).length;
  const warning  = alerts.filter((a) => getSeverity(a.alert_type) === "warning" && a.enabled).length;
  const disabled = alerts.filter((a) => !a.enabled).length;

  return (
    <div className="alerts-summary-strip">
      <div className="alerts-summary-card">
        <div className="alerts-summary-card__icon alerts-summary-card__icon--critical">🔴</div>
        <div className="alerts-summary-card__text">
          <span className="alerts-summary-card__value alerts-summary-card__value--critical">{critical}</span>
          <span className="alerts-summary-card__label">Critical Alerts</span>
        </div>
      </div>
      <div className="alerts-summary-card">
        <div className="alerts-summary-card__icon alerts-summary-card__icon--warning">⚠️</div>
        <div className="alerts-summary-card__text">
          <span className="alerts-summary-card__value alerts-summary-card__value--warning">{warning}</span>
          <span className="alerts-summary-card__label">Warnings</span>
        </div>
      </div>
      <div className="alerts-summary-card">
        <div className="alerts-summary-card__icon alerts-summary-card__icon--info">📋</div>
        <div className="alerts-summary-card__text">
          <span className="alerts-summary-card__value">{total}</span>
          <span className="alerts-summary-card__label">Total Rules</span>
        </div>
      </div>
      <div className="alerts-summary-card">
        <div className="alerts-summary-card__icon alerts-summary-card__icon--success">✅</div>
        <div className="alerts-summary-card__text">
          <span className="alerts-summary-card__value alerts-summary-card__value--success">{total - disabled}</span>
          <span className="alerts-summary-card__label">Active Rules</span>
        </div>
      </div>
    </div>
  );
};

// ── Alert Card (Active + Critical tabs) ──────────────────────────────────────
const AlertCard = ({ alert, onEdit }) => {
  const severity = getSeverity(alert.alert_type);
  const typeLabel = ALERT_TYPE_LABELS[alert.alert_type] || alert.alert_type;
  const recipients = alert.recipients || [];
  const groups = (alert.notification_groups || []).map((g) => g.name).join(", ");

  return (
    <div
      className={`alert-card alert-card--${severity}`}
      onClick={() => onEdit?.(alert)}
      role="button"
      tabIndex={0}
      onKeyDown={(e) => e.key === "Enter" && onEdit?.(alert)}
    >
      <span className={`alert-card__severity-dot alert-card__severity-dot--${severity}`} />
      <div className="alert-card__body">
        <div className="alert-card__top">
          <span className="alert-card__pipeline-name" title={alert.pipeline_name}>
            {alert.pipeline_name || alert.pipeline_id || "Unknown pipeline"}
          </span>
          <span className={`alert-card__badge alert-card__badge--${severity}`}>
            {severity.toUpperCase()}
          </span>
          <span className="alert-card__type-tag">{typeLabel}</span>
          {alert.pipeline_type && (
            <span className="alert-card__type-tag">{alert.pipeline_type}</span>
          )}
        </div>
        <div className="alert-card__meta">
          {recipients.length > 0 && (
            <span className="alert-card__meta-item">
              📧 {recipients.length} recipient{recipients.length !== 1 ? "s" : ""}
            </span>
          )}
          {groups && (
            <span className="alert-card__meta-item">👥 {groups}</span>
          )}
          {alert.slack_webhook && (
            <span className="alert-card__meta-item alert-card__meta-item--slack">
              💬 Slack
            </span>
          )}
          {alert.updated_at && (
            <span className="alert-card__meta-item">
              🕒 {formatDate(alert.updated_at)}
            </span>
          )}
        </div>
        {recipients.length > 0 && (
          <div className="alert-card__recipients">
            {recipients.slice(0, 3).map((r) => (
              <span key={r} className="alert-card__recipient-chip">{r}</span>
            ))}
            {recipients.length > 3 && (
              <span className="alert-card__recipient-chip">+{recipients.length - 3} more</span>
            )}
          </div>
        )}
      </div>
      <div className="alert-card__right">
        <div
          className={`alert-card__toggle alert-card__toggle--${alert.enabled ? "on" : "off"}`}
          title={alert.enabled ? "Enabled" : "Disabled"}
          onClick={(e) => e.stopPropagation()}
        />
        <span className="alert-card__updated">{alert.enabled ? "Enabled" : "Disabled"}</span>
      </div>
    </div>
  );
};

// ── Alert Rules Table ────────────────────────────────────────────────────────
const AlertRulesTable = ({ alerts, pipelines, onAddRule, onEdit }) => {
  return (
    <div className="alert-rules-table">
      <div className="alert-rules-table__header">
        <span>Pipeline</span>
        <span>Alert Type</span>
        <span>Recipients</span>
        <span>Threshold</span>
        <span>Slack</span>
        <span>Status</span>
      </div>
      {alerts.length === 0 ? (
        <div className="alerts-empty" style={{ padding: "40px 24px" }}>
          <div className="alerts-empty__icon">📋</div>
          <div className="alerts-empty__title">No alert rules configured</div>
          <div className="alerts-empty__desc">
            Select a pipeline from the dropdown above and click "Add Rule" to configure alerts.
          </div>
        </div>
      ) : (
        alerts.map((alert, idx) => {
          const severity = getSeverity(alert.alert_type);
          const recipients = alert.recipients || [];
          const threshold = formatThreshold(alert.threshold);
          return (
            <div
              key={alert.alert_id || `${alert.pipeline_id}-${alert.alert_type}-${idx}`}
              className="alert-rules-table__row"
              onClick={() => onEdit?.(alert)}
              role="button"
              tabIndex={0}
              onKeyDown={(e) => e.key === "Enter" && onEdit?.(alert)}
            >
              <div className="alert-rules-table__cell">
                <div className="alert-rules-table__pipeline">
                  <span className="alert-rules-table__pipeline-name" title={alert.pipeline_name}>
                    {alert.pipeline_name || alert.pipeline_id || "—"}
                  </span>
                  <span className="alert-rules-table__pipeline-type">
                    {alert.pipeline_type || ""}
                  </span>
                </div>
              </div>
              <div className="alert-rules-table__cell">
                <span className={`alert-card__badge alert-card__badge--${severity}`}>
                  {ALERT_TYPE_LABELS[alert.alert_type] || alert.alert_type}
                </span>
              </div>
              <div className="alert-rules-table__cell">
                <span className="alert-rules-table__recipients">
                  {recipients.length > 0
                    ? `${recipients[0]}${recipients.length > 1 ? ` +${recipients.length - 1}` : ""}`
                    : "—"}
                </span>
              </div>
              <div className="alert-rules-table__cell">
                <span className="alert-rules-table__threshold" title={threshold}>
                  {threshold}
                </span>
              </div>
              <div className="alert-rules-table__cell">
                {alert.slack_webhook ? (
                  <span className="alert-rules-table__slack-badge">💬 Configured</span>
                ) : (
                  <span className="alert-rules-table__no-slack">—</span>
                )}
              </div>
              <div className="alert-rules-table__cell">
                <div
                  className={`alert-card__toggle alert-card__toggle--${alert.enabled ? "on" : "off"}`}
                  onClick={(e) => e.stopPropagation()}
                />
              </div>
            </div>
          );
        })
      )}
    </div>
  );
};

// ── Edit Drawer ──────────────────────────────────────────────────────────────
const AlertEditPanel = ({ alert, pipelines, onClose, onSave }) => {
  const [saving, setSaving] = useState(false);
  const [form, setForm] = useState({
    alert_type: alert?.alert_type || "job_failure",
    enabled: alert?.enabled ?? true,
    recipients: (alert?.recipients || []).join(", "),
    slack_webhook: alert?.slack_webhook || "",
    notification_groups: JSON.stringify(alert?.notification_groups || [], null, 2),
    threshold: JSON.stringify(alert?.threshold || {}, null, 2),
  });

  const isNew = !alert?.alert_id;
  const pipelineId = alert?.pipeline_id;
  const pipelineName = alert?.pipeline_name || pipelineId;

  const handleSave = async () => {
    setSaving(true);
    try {
      // Parse recipients
      const recipients = form.recipients
        .split(/[\n,]/)
        .map((s) => s.trim())
        .filter(Boolean);

      let notification_groups = [];
      let threshold = {};
      try { notification_groups = JSON.parse(form.notification_groups); } catch {}
      try { threshold = JSON.parse(form.threshold); } catch {}

      const payload = {
        alert_type: form.alert_type,
        enabled: form.enabled,
        recipients,
        notification_groups,
        slack_webhook: form.slack_webhook || null,
        threshold,
      };

      await putPipelineAlerts(pipelineId, [payload]);
      onSave?.();
    } catch (err) {
      AppModal.error({
        title: "Failed to save alert",
        content: err.message,
      });
    } finally {
      setSaving(false);
    }
  };

  return (
    <>
      <div className="alerts-overlay" onClick={onClose} />
      <aside className="alert-edit-panel">
        <div className="alert-edit-panel__header">
          <div>
            <div className="alert-edit-panel__title">
              {isNew ? "New Alert Rule" : "Edit Alert Rule"}
            </div>
            <div className="alert-edit-panel__subtitle">{pipelineName}</div>
          </div>
          <button className="alert-edit-panel__close" onClick={onClose}>✕</button>
        </div>

        <div className="alert-edit-panel__body">
          {/* Alert Type */}
          <div className="alert-form-group">
            <label className="alert-form-label">Alert Type</label>
            <select
              className="alert-form-input alert-form-select"
              value={form.alert_type}
              onChange={(e) => setForm((f) => ({ ...f, alert_type: e.target.value }))}
            >
              {ALERT_TYPES.map((t) => (
                <option key={t.value} value={t.value}>
                  {t.label} — {t.description}
                </option>
              ))}
            </select>
          </div>

          {/* Enabled Toggle */}
          <div className="alert-form-group">
            <label className="alert-form-label">Status</label>
            <div className="alert-checkbox-row">
              {[true, false].map((val) => (
                <div
                  key={String(val)}
                  className={`alert-checkbox-item ${form.enabled === val ? "selected" : ""}`}
                  onClick={() => setForm((f) => ({ ...f, enabled: val }))}
                >
                  <input
                    type="radio"
                    readOnly
                    checked={form.enabled === val}
                    className="alert-checkbox-input"
                  />
                  <span className="alert-checkbox-item__label">{val ? "✅ Enabled" : "⛔ Disabled"}</span>
                </div>
              ))}
            </div>
          </div>

          {/* Recipients */}
          <div className="alert-form-group">
            <label className="alert-form-label">Recipients (emails)</label>
            <textarea
              className="alert-form-textarea"
              placeholder={"ops@example.com\noncall@example.com"}
              value={form.recipients}
              onChange={(e) => setForm((f) => ({ ...f, recipients: e.target.value }))}
            />
            <span className="alert-form-hint">Comma or newline separated email addresses.</span>
          </div>

          {/* Notification Groups */}
          <div className="alert-form-group">
            <label className="alert-form-label">Notification Groups (JSON)</label>
            <textarea
              className="alert-form-textarea"
              placeholder={'[{"name":"ops-team","emails":["ops@example.com"]}]'}
              value={form.notification_groups}
              onChange={(e) => setForm((f) => ({ ...f, notification_groups: e.target.value }))}
              rows={4}
            />
            <span className="alert-form-hint">JSON array of {"{ name, emails }"} objects.</span>
          </div>

          {/* Slack Webhook */}
          <div className="alert-form-group">
            <label className="alert-form-label">Slack Webhook URL</label>
            <input
              type="url"
              className="alert-form-input"
              placeholder="https://hooks.slack.com/services/..."
              value={form.slack_webhook}
              onChange={(e) => setForm((f) => ({ ...f, slack_webhook: e.target.value }))}
            />
            <span className="alert-form-hint">
              ⚠️ Slack delivery is config-ready but not yet active in the alerting runtime.
            </span>
          </div>

          {/* Threshold */}
          <div className="alert-form-group">
            <label className="alert-form-label">Threshold (JSON)</label>
            <textarea
              className="alert-form-textarea"
              placeholder='{"failure_rate_pct": 10}'
              value={form.threshold}
              onChange={(e) => setForm((f) => ({ ...f, threshold: e.target.value }))}
              rows={3}
            />
            <span className="alert-form-hint">
              e.g. <code>{"{ failure_rate_pct: 10 }"}</code> for DQ, <code>{"{ cost_usd: 1.5 }"}</code> for cost spike.
            </span>
          </div>
        </div>

        <div className="alert-edit-panel__footer">
          <button
            className="alert-btn alert-btn--primary"
            onClick={handleSave}
            disabled={saving}
          >
            {saving ? <Spinner /> : null}
            {saving ? "Saving…" : "Save Rule"}
          </button>
          <button className="alert-btn alert-btn--secondary" onClick={onClose}>
            Cancel
          </button>
        </div>
      </aside>
    </>
  );
};

// ── Add Rule Panel (for Rules tab) ──────────────────────────────────────────
const AddRulePanel = ({ pipelines, onClose, onSave }) => {
  const [selectedPipeline, setSelectedPipeline] = useState(pipelines[0]?.pipeline_id || "");

  const fakeAlert = {
    pipeline_id: selectedPipeline,
    pipeline_name: pipelines.find((p) => p.pipeline_id === selectedPipeline)?.name || selectedPipeline,
    alert_type: "job_failure",
    enabled: true,
    recipients: [],
    notification_groups: [],
    slack_webhook: null,
    threshold: {},
  };

  return (
    <AlertEditPanel
      alert={{ ...fakeAlert, pipeline_id: selectedPipeline }}
      pipelines={pipelines}
      onClose={onClose}
      onSave={onSave}
    />
  );
};

// ── Toolbar ──────────────────────────────────────────────────────────────────
const Toolbar = ({ search, onSearch, severityFilter, onSeverityFilter, extraRight }) => (
  <div className="alerts-toolbar">
    <div className="alerts-toolbar__search">
      <span className="alerts-toolbar__search-icon">🔍</span>
      <input
        placeholder="Search pipeline, type…"
        value={search}
        onChange={(e) => onSearch(e.target.value)}
      />
    </div>
    <div className="alerts-toolbar__filter-group">
      {["All", "Critical", "Warning", "Info"].map((f) => (
        <button
          key={f}
          className={`alerts-toolbar__filter-btn ${
            severityFilter === f ? `active active--${f.toLowerCase()}` : ""
          }`}
          onClick={() => onSeverityFilter(f)}
        >
          {f}
        </button>
      ))}
    </div>
    {extraRight}
  </div>
);

// ── Main Page ────────────────────────────────────────────────────────────────
const TABS = [
  { key: "active",   label: "Active Alerts",   icon: "🔔" },
  { key: "critical", label: "Critical Alerts",  icon: "🚨" },
  { key: "rules",    label: "Alert Rules",      icon: "📋" },
];

const AlertsPage = () => {
  const location = useLocation();
  const navigate = useNavigate();
  const tabFromUrl = new URLSearchParams(location.search).get("tab") || "active";

  const [activeTab, setActiveTab]     = useState(tabFromUrl);
  const [alerts, setAlerts]           = useState([]);
  const [pipelines, setPipelines]     = useState([]);
  const [loading, setLoading]         = useState(true);
  const [error, setError]             = useState(null);
  const [search, setSearch]           = useState("");
  const [severityFilter, setSeverityFilter] = useState("All");
  const [editAlert, setEditAlert]     = useState(null);  // null = closed, obj = open
  const [showAddRule, setShowAddRule] = useState(false);
  const [selectedPipelineFilter, setSelectedPipelineFilter] = useState("all");

  // Load data
  const loadData = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [allAlerts, allPipelines] = await Promise.all([
        getAllPipelineAlerts(),
        getAllPipelines(),
      ]);
      setAlerts(allAlerts);
      setPipelines(allPipelines);
    } catch (err) {
      setError(err.message);
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    loadData();
  }, [loadData]);

  // Sync URL tab
  const handleTabChange = (tab) => {
    setActiveTab(tab);
    navigate(`?tab=${tab}`, { replace: true });
    setSearch("");
    setSeverityFilter("All");
  };

  // Derived alert lists
  const filteredAlerts = useMemo(() => {
    let list = alerts;

    // Tab filter
    if (activeTab === "active") {
      list = list.filter((a) => a.enabled);
    } else if (activeTab === "critical") {
      list = list.filter((a) => getSeverity(a.alert_type) === "critical");
    }

    // Pipeline filter (rules tab)
    if (activeTab === "rules" && selectedPipelineFilter !== "all") {
      list = list.filter((a) => a.pipeline_id === selectedPipelineFilter);
    }

    // Severity filter
    if (severityFilter !== "All") {
      list = list.filter(
        (a) => getSeverity(a.alert_type) === severityFilter.toLowerCase()
      );
    }

    // Search
    if (search.trim()) {
      const q = search.toLowerCase();
      list = list.filter(
        (a) =>
          (a.pipeline_name || "").toLowerCase().includes(q) ||
          (a.alert_type || "").toLowerCase().includes(q) ||
          (ALERT_TYPE_LABELS[a.alert_type] || "").toLowerCase().includes(q) ||
          (a.recipients || []).some((r) => r.toLowerCase().includes(q))
      );
    }

    // Sort: critical first
    list = [...list].sort(
      (a, b) =>
        (SEVERITY_ORDER[getSeverity(a.alert_type)] ?? 9) -
        (SEVERITY_ORDER[getSeverity(b.alert_type)] ?? 9)
    );

    return list;
  }, [alerts, activeTab, search, severityFilter, selectedPipelineFilter]);

  // Badge counts
  const activeBadge  = alerts.filter((a) => a.enabled).length;
  const criticalBadge = alerts.filter((a) => getSeverity(a.alert_type) === "critical").length;
  const rulesBadge   = alerts.length;

  const badgeForTab = (key) => {
    if (key === "active")   return activeBadge;
    if (key === "critical") return criticalBadge;
    if (key === "rules")    return rulesBadge;
    return null;
  };

  const badgeSeverityClass = (key) => {
    if (key === "critical") return "";
    if (key === "active")   return "alerts-tab__badge--warning";
    return "alerts-tab__badge--neutral";
  };

  return (
    <div className="alerts-page">

      {/* ── Header ─────────────────────────────────────────────────────── */}
      <div className="alerts-header">
        <div className="alerts-header__left">
          <div className="alerts-header__title">
            <div className="alerts-header__title-icon">🔔</div>
            Alerts &amp; Notifications
          </div>
          <div className="alerts-header__subtitle">
            Monitor active alerts, critical failures, and manage alert rules across all pipelines.
          </div>
        </div>
        <div className="alerts-header__right">
          <button
            className="alerts-add-rule-btn"
            onClick={() => setShowAddRule(true)}
            disabled={pipelines.length === 0}
            title={pipelines.length === 0 ? "No pipelines available" : "Add a new alert rule"}
          >
            ＋ New Alert Rule
          </button>
          <button
            className="alert-btn alert-btn--secondary"
            onClick={loadData}
            title="Refresh alert data"
          >
            ↻ Refresh
          </button>
        </div>
      </div>

      {/* ── Summary Strip ──────────────────────────────────────────────── */}
      <SummaryStrip alerts={alerts} />

      {/* ── Tabs ───────────────────────────────────────────────────────── */}
      <div className="alerts-tabs">
        {TABS.map((tab) => {
          const badge = badgeForTab(tab.key);
          return (
            <button
              key={tab.key}
              className={`alerts-tab ${activeTab === tab.key ? "active" : ""}`}
              onClick={() => handleTabChange(tab.key)}
              id={`alerts-tab-${tab.key}`}
            >
              {tab.icon} {tab.label}
              {badge !== null && badge > 0 && (
                <span className={`alerts-tab__badge ${badgeSeverityClass(tab.key)}`}>
                  {badge}
                </span>
              )}
            </button>
          );
        })}
      </div>

      {/* ── Content ────────────────────────────────────────────────────── */}
      <div className="alerts-content">
        {/* Error */}
        {error && (
          <div className="alerts-error-banner">
            ⚠️ {error}
            <button
              onClick={loadData}
              className="alerts-error-retry"
            >
              Retry
            </button>
          </div>
        )}

        {/* RULES TAB — extra pipeline selector */}
        {activeTab === "rules" && (
          <div className="alerts-pipeline-filter">
            <select
              className="alerts-pipeline-select"
              value={selectedPipelineFilter}
              onChange={(e) => setSelectedPipelineFilter(e.target.value)}
            >
              <option value="all">All pipelines</option>
              {pipelines.map((p) => (
                <option key={p.pipeline_id} value={p.pipeline_id}>
                  {p.name} ({p.pipeline_type})
                </option>
              ))}
            </select>
          </div>
        )}

        {/* Toolbar */}
        <Toolbar
          search={search}
          onSearch={setSearch}
          severityFilter={severityFilter}
          onSeverityFilter={setSeverityFilter}
        />

        {/* Loading Skeleton */}
        {loading && (
          <div className="alerts-skeleton">
            {[...Array(5)].map((_, i) => (
              <div key={i} className="alert-skeleton-card" />
            ))}
          </div>
        )}

        {/* Alert Cards / Table */}
        {!loading && activeTab !== "rules" && (
          <>
            {filteredAlerts.length === 0 ? (
              <div className="alerts-empty">
                <div className="alerts-empty__icon">
                  {activeTab === "active" ? "🔕" : "✅"}
                </div>
                <div className="alerts-empty__title">
                  {activeTab === "active" ? "No active alerts" : "No critical alerts"}
                </div>
                <div className="alerts-empty__desc">
                  {search
                    ? "No alerts match your search. Try adjusting filters."
                    : activeTab === "active"
                    ? "No alert rules are currently enabled. Configure rules in the Alert Rules tab."
                    : "No critical alerts are currently configured. All pipelines look good!"}
                </div>
              </div>
            ) : (
              <div className="alerts-list">
                {filteredAlerts.map((alert, idx) => (
                  <AlertCard
                    key={alert.alert_id || `${alert.pipeline_id}-${alert.alert_type}-${idx}`}
                    alert={alert}
                    onEdit={setEditAlert}
                  />
                ))}
              </div>
            )}
          </>
        )}

        {!loading && activeTab === "rules" && (
          <AlertRulesTable
            alerts={filteredAlerts}
            pipelines={pipelines}
            onAddRule={() => setShowAddRule(true)}
            onEdit={setEditAlert}
          />
        )}
      </div>

      {/* ── Edit Drawer ─────────────────────────────────────────────────── */}
      {editAlert && (
        <AlertEditPanel
          alert={editAlert}
          pipelines={pipelines}
          onClose={() => setEditAlert(null)}
          onSave={() => {
            setEditAlert(null);
            loadData();
          }}
        />
      )}

      {/* ── Add Rule Drawer ─────────────────────────────────────────────── */}
      {showAddRule && pipelines.length > 0 && (
        <AddRulePanel
          pipelines={pipelines}
          onClose={() => setShowAddRule(false)}
          onSave={() => {
            setShowAddRule(false);
            loadData();
          }}
        />
      )}
    </div>
  );
};

export default AlertsPage;
