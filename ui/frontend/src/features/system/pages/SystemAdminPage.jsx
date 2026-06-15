import { useCallback, useEffect, useMemo, useState } from "react";
import { Alert, Button, Empty, Input, Popconfirm, Select, Space, Spin, Tag, Typography, Upload, message } from "antd";
import { DeleteOutlined, DownloadOutlined, PlusOutlined, ReloadOutlined, SaveOutlined, SettingOutlined, UploadOutlined } from "@ant-design/icons";
import {
  bulkUpsertControlPlaneRuntimeConfig,
  bulkUpsertPlatformConfig,
  deletePlatformConfig,
  exportCurrentControlPlaneManifest,
  listControlPlaneRuntimeConfig,
  listPlatformConfig,
  uploadControlPlaneManifest,
  upsertPlatformConfig,
} from "../../../services/platformConfigApi";
import "../../../styles/systemAdminPage.css";

const { Text, Title } = Typography;

const CONFIG_TYPE_OPTIONS = [
  { label: "String", value: "string" },
  { label: "URL", value: "url" },
  { label: "Resource ID", value: "resource_id" },
  { label: "Email", value: "email" },
  { label: "JSON", value: "json" },
];

const NEW_ITEM_TEMPLATE = {
  id: 1,
  config_key: "",
  config_value: "",
  config_type: "string",
  description: "",
};

const normalizeRow = (item) => ({
  config_key: item.config_key || "",
  config_value: item.config_value ?? "",
  config_type: item.config_type || "string",
  description: item.description ?? "",
  created_at: item.created_at || null,
  updated_at: item.updated_at || null,
});

const normalizeRuntimeRow = (item) => ({
  config_key: item.config_key || "",
  config_value: item.config_value ?? "",
  description: item.description ?? "",
  created_at: item.created_at || null,
  updated_at: item.updated_at || null,
});

const SystemAdminPage = () => {
  const [rows, setRows] = useState([]);
  const [runtimeRows, setRuntimeRows] = useState([]);
  const [draftRows, setDraftRows] = useState({});
  const [runtimeDraftRows, setRuntimeDraftRows] = useState({});
  const [newItems, setNewItems] = useState([NEW_ITEM_TEMPLATE]);
  const [loading, setLoading] = useState(true);
  const [savingKeys, setSavingKeys] = useState({});
  const [savingRuntime, setSavingRuntime] = useState(false);
  const [savingAll, setSavingAll] = useState(false);
  const [exportingManifest, setExportingManifest] = useState(false);
  const [uploadingManifest, setUploadingManifest] = useState(false);
  const [search, setSearch] = useState("");
  const [error, setError] = useState("");

  const syncLocalPlatformConfig = useCallback((items) => {
    try {
      localStorage.setItem(
        "platform_config",
        JSON.stringify({ items, total: items.length })
      );
    } catch {
      // Ignore localStorage sync issues; they should not block admin edits.
    }
  }, []);

  const loadConfig = useCallback(async () => {
    try {
      setLoading(true);
      setError("");
      const [data, runtimeData] = await Promise.all([
        listPlatformConfig(),
        listControlPlaneRuntimeConfig(),
      ]);
      const items = (data.items || []).map(normalizeRow);
      const runtimeItems = (runtimeData.items || []).map(normalizeRuntimeRow);
      setRows(items);
      setRuntimeRows(runtimeItems);
      setDraftRows({});
      setRuntimeDraftRows({});
      syncLocalPlatformConfig(items);
    } catch (err) {
      setError(err.message || "Failed to load admin config.");
    } finally {
      setLoading(false);
    }
  }, [syncLocalPlatformConfig]);

  useEffect(() => {
    loadConfig();
  }, [loadConfig]);

  const updateDraftField = useCallback((configKey, field, value) => {
    setDraftRows((prev) => ({
      ...prev,
      [configKey]: {
        ...(prev[configKey] || {}),
        [field]: value,
      },
    }));
  }, []);

  const getMergedRow = useCallback(
    (row) => ({
      ...row,
      ...(draftRows[row.config_key] || {}),
    }),
    [draftRows]
  );

  const updateRuntimeDraftField = useCallback((configKey, field, value) => {
    setRuntimeDraftRows((prev) => ({
      ...prev,
      [configKey]: {
        ...(prev[configKey] || {}),
        [field]: value,
      },
    }));
  }, []);

  const getMergedRuntimeRow = useCallback(
    (row) => ({
      ...row,
      ...(runtimeDraftRows[row.config_key] || {}),
    }),
    [runtimeDraftRows]
  );

  const isRowDirty = useCallback(
    (row) => {
      const draft = draftRows[row.config_key];
      if (!draft) return false;

      return ["config_value", "config_type", "description"].some((field) => {
        const currentValue = field === "description"
          ? row[field] ?? ""
          : row[field] ?? "";
        const draftValue = draft[field] ?? currentValue;
        return draftValue !== currentValue;
      });
    },
    [draftRows]
  );

  const dirtyCount = useMemo(
    () => rows.filter((row) => isRowDirty(row)).length,
    [rows, isRowDirty]
  );

  const isRuntimeRowDirty = useCallback(
    (row) => {
      const draft = runtimeDraftRows[row.config_key];
      if (!draft) return false;

      return ["config_value", "description"].some((field) => {
        const currentValue = row[field] ?? "";
        const draftValue = draft[field] ?? currentValue;
        return draftValue !== currentValue;
      });
    },
    [runtimeDraftRows]
  );

  const runtimeDirtyCount = useMemo(
    () => runtimeRows.filter((row) => isRuntimeRowDirty(row)).length,
    [runtimeRows, isRuntimeRowDirty]
  );

  const filteredRows = useMemo(() => {
    const query = search.trim().toLowerCase();
    if (!query) return rows;

    return rows.filter((row) => {
      const merged = getMergedRow(row);
      return [
        merged.config_key,
        merged.config_value,
        merged.description,
        merged.config_type,
      ]
        .filter(Boolean)
        .some((value) => String(value).toLowerCase().includes(query));
    });
  }, [getMergedRow, rows, search]);

  const filteredRuntimeRows = useMemo(() => {
    const query = search.trim().toLowerCase();
    if (!query) return runtimeRows;

    return runtimeRows.filter((row) => {
      const merged = getMergedRuntimeRow(row);
      return [merged.config_key, merged.config_value, merged.description]
        .filter(Boolean)
        .some((value) => String(value).toLowerCase().includes(query));
    });
  }, [getMergedRuntimeRow, runtimeRows, search]);

  const saveRow = useCallback(async (row) => {
    const merged = getMergedRow(row);
    if (!merged.config_key.trim()) {
      message.error("Config key is required.");
      return null;
    }

    setSavingKeys((prev) => ({ ...prev, [row.config_key]: true }));
    try {
      const saved = normalizeRow(
        await upsertPlatformConfig({
          config_key: merged.config_key.trim(),
          config_value: merged.config_value,
          config_type: merged.config_type,
          description: merged.description || null,
        })
      );

      setRows((prev) => {
        const next = prev.map((item) =>
          item.config_key === row.config_key ? saved : item
        );
        syncLocalPlatformConfig(next);
        return next;
      });
      setDraftRows((prev) => {
        const next = { ...prev };
        delete next[row.config_key];
        return next;
      });
      message.success(`Saved ${saved.config_key}`);
      return saved;
    } catch (err) {
      message.error(err.message || `Failed to save ${row.config_key}`);
      return null;
    } finally {
      setSavingKeys((prev) => {
        const next = { ...prev };
        delete next[row.config_key];
        return next;
      });
    }
  }, [getMergedRow, syncLocalPlatformConfig]);

  const handleSaveAll = useCallback(async () => {
    const dirtyRows = rows.filter((row) => isRowDirty(row));
    if (dirtyRows.length === 0) {
      message.info("No config changes to save.");
      return;
    }

    setSavingAll(true);
    try {
      for (const row of dirtyRows) {
        // Sequential saves keep the feedback deterministic and avoid duplicate key races.
        // eslint-disable-next-line no-await-in-loop
        await saveRow(row);
      }
    } finally {
      setSavingAll(false);
    }
  }, [isRowDirty, rows, saveRow]);

  const handleSaveRuntimeConfig = useCallback(async () => {
    const dirtyRows = runtimeRows.filter((row) => isRuntimeRowDirty(row));
    if (dirtyRows.length === 0) {
      message.info("No control plane config changes to save.");
      return;
    }

    setSavingRuntime(true);
    try {
      const payload = dirtyRows.map((row) => {
        const merged = getMergedRuntimeRow(row);
        return {
          config_key: row.config_key,
          config_value: merged.config_value,
          description: merged.description || null,
        };
      });
      const data = await bulkUpsertControlPlaneRuntimeConfig(payload);
      const savedRows = (data.items || []).map(normalizeRuntimeRow);
      setRuntimeRows((prev) => {
        const savedByKey = new Map(savedRows.map((item) => [item.config_key, item]));
        return prev.map((item) => savedByKey.get(item.config_key) || item);
      });
      setRuntimeDraftRows((prev) => {
        const next = { ...prev };
        dirtyRows.forEach((row) => delete next[row.config_key]);
        return next;
      });
      message.success(`Saved ${savedRows.length} control plane config ${savedRows.length === 1 ? "entry" : "entries"}.`);
    } catch (err) {
      message.error(err.message || "Failed to save control plane config.");
    } finally {
      setSavingRuntime(false);
    }
  }, [getMergedRuntimeRow, isRuntimeRowDirty, runtimeRows]);

  const updateNewItem = useCallback((id, field, value) => {
    setNewItems((prev) =>
      prev.map((item) => (item.id === id ? { ...item, [field]: value } : item))
    );
  }, []);

  const addNewItemRow = useCallback(() => {
    setNewItems((prev) => [
      ...prev,
      {
        ...NEW_ITEM_TEMPLATE,
        id: Math.max(...prev.map((item) => item.id), 0) + 1,
      },
    ]);
  }, []);

  const removeNewItemRow = useCallback((id) => {
    setNewItems((prev) => {
      const next = prev.filter((item) => item.id !== id);
      return next.length > 0 ? next : [NEW_ITEM_TEMPLATE];
    });
  }, []);

  const handleCreateItems = useCallback(async () => {
    const payload = newItems
      .map((item) => ({
        config_key: item.config_key.trim(),
        config_value: item.config_value,
        config_type: item.config_type,
        description: item.description || null,
      }))
      .filter((item) => item.config_key || item.config_value || item.description);

    if (payload.length === 0) {
      message.error("At least one new config entry is required.");
      return;
    }

    const missingKey = payload.find((item) => !item.config_key);
    if (missingKey) {
      message.error("Every new config entry needs a config key.");
      return;
    }

    const seenKeys = new Set();
    const duplicateInPayload = payload.find((item) => {
      if (seenKeys.has(item.config_key)) return true;
      seenKeys.add(item.config_key);
      return false;
    });
    if (duplicateInPayload) {
      message.error(`Config key '${duplicateInPayload.config_key}' appears more than once.`);
      return;
    }

    const existingKey = payload.find((item) =>
      rows.some((row) => row.config_key === item.config_key)
    );
    if (existingKey) {
      message.error(`Config key '${existingKey.config_key}' already exists. Edit it in the table above.`);
      return;
    }

    setSavingKeys((prev) => ({ ...prev, __new__: true }));
    try {
      const data = await bulkUpsertPlatformConfig(payload);
      const savedRows = (data.items || []).map(normalizeRow);
      setRows((prev) => {
        const savedByKey = new Map(savedRows.map((item) => [item.config_key, item]));
        const retained = prev.filter((item) => !savedByKey.has(item.config_key));
        const next = [...retained, ...savedRows].sort((a, b) => a.config_key.localeCompare(b.config_key));
        syncLocalPlatformConfig(next);
        return next;
      });
      setNewItems([NEW_ITEM_TEMPLATE]);
      message.success(`Added ${savedRows.length} config ${savedRows.length === 1 ? "entry" : "entries"}`);
    } catch (err) {
      message.error(err.message || "Failed to add config entries.");
    } finally {
      setSavingKeys((prev) => {
        const next = { ...prev };
        delete next.__new__;
        return next;
      });
    }
  }, [newItems, rows, syncLocalPlatformConfig]);

  const handleDeleteItem = useCallback(async (row) => {
    setSavingKeys((prev) => ({ ...prev, [`delete:${row.config_key}`]: true }));
    try {
      await deletePlatformConfig(row.config_key);
      setRows((prev) => {
        const next = prev.filter((item) => item.config_key !== row.config_key);
        syncLocalPlatformConfig(next);
        return next;
      });
      setDraftRows((prev) => {
        const next = { ...prev };
        delete next[row.config_key];
        return next;
      });
      message.success(`Deleted ${row.config_key}`);
    } catch (err) {
      message.error(err.message || `Failed to delete ${row.config_key}`);
    } finally {
      setSavingKeys((prev) => {
        const next = { ...prev };
        delete next[`delete:${row.config_key}`];
        return next;
      });
    }
  }, [syncLocalPlatformConfig]);

  const handleExportManifest = useCallback(async () => {
    setExportingManifest(true);
    try {
      const { data, headers } = await exportCurrentControlPlaneManifest();
      const manifestSource = headers?.["x-control-plane-manifest-source"] || "unknown";
      const projectId = data.gcp_project_id || "control-plane";
      const envId = data.env_id || "env";
      const fileName = `${projectId}__${envId}.json`;
      const blob = new Blob([`${JSON.stringify(data, null, 2)}\n`], {
        type: "application/json",
      });
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.download = fileName;
      document.body.appendChild(anchor);
      anchor.click();
      anchor.remove();
      URL.revokeObjectURL(url);
      const sourceLabel = manifestSource === "file"
        ? "runtime manifest file"
        : manifestSource === "metadata"
          ? "metadata tables"
          : "unknown source";
      message.success(`Manifest exported from ${sourceLabel}.`);
    } catch (err) {
      message.error(err.message || "Failed to export manifest.");
    } finally {
      setExportingManifest(false);
    }
  }, []);

  const handleUploadManifest = useCallback(async (file) => {
    if (!file.name.toLowerCase().endsWith(".json")) {
      message.error("Choose an exported manifest JSON file.");
      return Upload.LIST_IGNORE;
    }

    setUploadingManifest(true);
    try {
      const raw = await file.text();
      const manifest = JSON.parse(raw);
      if (!manifest || typeof manifest !== "object" || Array.isArray(manifest)) {
        throw new Error("Manifest JSON must be an object.");
      }
      if (!manifest.env_id || !manifest.gcp_project_id) {
        throw new Error("Manifest must include env_id and gcp_project_id.");
      }

      const result = await uploadControlPlaneManifest(manifest);
      await loadConfig();
      const platformCount = result.platform_config_keys?.length || 0;
      const runtimeCount = result.control_plane_runtime_config_keys?.length || 0;
      message.success(`Manifest uploaded. Refreshed ${platformCount} platform and ${runtimeCount} control plane config entries.`);
    } catch (err) {
      message.error(err.message || "Failed to upload manifest.");
    } finally {
      setUploadingManifest(false);
    }

    return Upload.LIST_IGNORE;
  }, [loadConfig]);

  return (
    <div className="system-admin-page">
      <div className="system-admin-header">
        <div className="system-admin-header-copy">
          <div className="system-admin-icon">
            <SettingOutlined />
          </div>
          <div>
            <Title level={2} className="system-admin-title">System Admin</Title>
            <Text className="system-admin-subtitle">
              Manage platform configuration values used by the control plane and pipeline flows.
            </Text>
          </div>
        </div>

        <Space wrap>
          <Upload
            accept="application/json,.json"
            beforeUpload={handleUploadManifest}
            maxCount={1}
            showUploadList={false}
          >
            <Button
              icon={<UploadOutlined />}
              loading={uploadingManifest}
              disabled={loading || savingAll || uploadingManifest}
            >
              Upload Manifest
            </Button>
          </Upload>
          <Button
            icon={<DownloadOutlined />}
            onClick={handleExportManifest}
            loading={exportingManifest}
            disabled={loading || savingAll || uploadingManifest}
          >
            Export Manifest
          </Button>
          <Button icon={<ReloadOutlined />} onClick={loadConfig} disabled={loading || savingAll}>
            Refresh
          </Button>
          <Button
            type="primary"
            icon={<SaveOutlined />}
            onClick={handleSaveAll}
            loading={savingAll}
            disabled={loading || dirtyCount === 0}
          >
            Save Changes
          </Button>
        </Space>
      </div>

      <Alert
        className="system-admin-banner"
        type="info"
        showIcon
        message="Current scope"
        description="This page edits the current shared platform_config dataset. Existing keys are prefilled, and you can add new keys when needed."
      />

      <div className="system-admin-summary-grid">
        <div className="system-admin-summary-card">
            <span className="system-admin-summary-label">Config Entries</span>
            <strong>{rows.length}</strong>
          </div>
        <div className="system-admin-summary-card">
          <span className="system-admin-summary-label">Control Plane Configs</span>
          <strong>{runtimeRows.length}</strong>
        </div>
        <div className="system-admin-summary-card">
          <span className="system-admin-summary-label">Unsaved Changes</span>
          <strong>{dirtyCount + runtimeDirtyCount}</strong>
        </div>
        <div className="system-admin-summary-card">
          <span className="system-admin-summary-label">Visible Rows</span>
          <strong>{filteredRows.length + filteredRuntimeRows.length}</strong>
        </div>
      </div>

      <div className="system-admin-card">
        <div className="system-admin-card-header">
          <div>
            <h3>Platform Config</h3>
            <p>Edit existing keys and save only the values you changed.</p>
          </div>
          <Input
            allowClear
            className="system-admin-search"
            placeholder="Search keys, values, descriptions..."
            value={search}
            onChange={(event) => setSearch(event.target.value)}
          />
        </div>

        {error ? (
          <Alert type="error" showIcon message={error} />
        ) : loading ? (
          <div className="system-admin-loading">
            <Spin size="large" />
          </div>
        ) : filteredRows.length === 0 ? (
          <Empty description="No platform config rows found." />
        ) : (
          <div className="system-admin-table">
            <div className="system-admin-table-head">
              <span>Config Key</span>
              <span>Value</span>
              <span>Type</span>
              <span>Description</span>
              <span>Status</span>
              <span>Action</span>
            </div>

            {filteredRows.map((row) => {
              const merged = getMergedRow(row);
              const dirty = isRowDirty(row);
              const saving = Boolean(savingKeys[row.config_key]);
              const deleting = Boolean(savingKeys[`delete:${row.config_key}`]);

              return (
                <div key={row.config_key} className="system-admin-table-row">
                  <div className="system-admin-key-cell">
                    <span className="system-admin-key">{row.config_key}</span>
                    <Text type="secondary" className="system-admin-timestamp">
                      Updated {row.updated_at ? new Date(row.updated_at).toLocaleString() : "unknown"}
                    </Text>
                  </div>

                  <Input
                    value={merged.config_value}
                    onChange={(event) =>
                      updateDraftField(row.config_key, "config_value", event.target.value)
                    }
                    placeholder="Config value"
                  />

                  <Select
                    value={merged.config_type}
                    options={CONFIG_TYPE_OPTIONS}
                    onChange={(value) => updateDraftField(row.config_key, "config_type", value)}
                  />

                  <Input
                    value={merged.description}
                    onChange={(event) =>
                      updateDraftField(row.config_key, "description", event.target.value)
                    }
                    placeholder="Description"
                  />

                  <div>
                    {dirty ? <Tag color="gold">Unsaved</Tag> : <Tag color="green">Saved</Tag>}
                  </div>

                  <Space>
                    <Button
                      type="default"
                      onClick={() => saveRow(row)}
                      loading={saving}
                      disabled={!dirty || deleting}
                    >
                      Save
                    </Button>
                    <Popconfirm
                      title="Delete platform config?"
                      description={`Delete ${row.config_key}? This cannot be undone.`}
                      okText="Delete"
                      okButtonProps={{ danger: true }}
                      cancelText="Cancel"
                      onConfirm={() => handleDeleteItem(row)}
                    >
                      <Button
                        danger
                        icon={<DeleteOutlined />}
                        loading={deleting}
                        disabled={saving}
                        aria-label={`Delete ${row.config_key}`}
                      />
                    </Popconfirm>
                  </Space>
                </div>
              );
            })}
          </div>
        )}
      </div>

      <div className="system-admin-card">
        <div className="system-admin-card-header">
          <div>
            <h3>Control Plane Config</h3>
            <p>Environment-scoped runtime settings used by control-plane services.</p>
          </div>
          <Button
            type="primary"
            icon={<SaveOutlined />}
            onClick={handleSaveRuntimeConfig}
            loading={savingRuntime}
            disabled={loading || runtimeDirtyCount === 0}
          >
            Save Control Plane Config
          </Button>
        </div>

        {error ? (
          <Alert type="error" showIcon message={error} />
        ) : loading ? (
          <div className="system-admin-loading">
            <Spin size="large" />
          </div>
        ) : filteredRuntimeRows.length === 0 ? (
          <Empty description="No control plane config rows found." />
        ) : (
          <div className="system-admin-table system-admin-runtime-table">
            <div className="system-admin-table-head">
              <span>Config Key</span>
              <span>Value</span>
              <span>Description</span>
              <span>Status</span>
            </div>

            {filteredRuntimeRows.map((row) => {
              const merged = getMergedRuntimeRow(row);
              const dirty = isRuntimeRowDirty(row);

              return (
                <div key={row.config_key} className="system-admin-table-row">
                  <div className="system-admin-key-cell">
                    <span className="system-admin-key">{row.config_key}</span>
                    <Text type="secondary" className="system-admin-timestamp">
                      Updated {row.updated_at ? new Date(row.updated_at).toLocaleString() : "unknown"}
                    </Text>
                  </div>

                  <Input
                    value={merged.config_value}
                    onChange={(event) =>
                      updateRuntimeDraftField(row.config_key, "config_value", event.target.value)
                    }
                    placeholder="Config value"
                  />

                  <Input
                    value={merged.description}
                    onChange={(event) =>
                      updateRuntimeDraftField(row.config_key, "description", event.target.value)
                    }
                    placeholder="Description"
                  />

                  <div>
                    {dirty ? <Tag color="gold">Unsaved</Tag> : <Tag color="green">Saved</Tag>}
                  </div>
                </div>
              );
            })}
          </div>
        )}
      </div>

      <div className="system-admin-card">
        <div className="system-admin-card-header">
          <div>
            <h3>Add Config Entry</h3>
            <p>Create one or more platform_config rows when the admin needs new keys.</p>
          </div>
          <Button icon={<PlusOutlined />} onClick={addNewItemRow}>
            Add Row
          </Button>
        </div>

        <div className="system-admin-create-list">
          {newItems.map((item) => (
            <div className="system-admin-create-grid" key={item.id}>
              <Input
                value={item.config_key}
                onChange={(event) => updateNewItem(item.id, "config_key", event.target.value)}
                placeholder="config_key"
              />
              <Input
                value={item.config_value}
                onChange={(event) => updateNewItem(item.id, "config_value", event.target.value)}
                placeholder="config_value"
              />
              <Select
                value={item.config_type}
                options={CONFIG_TYPE_OPTIONS}
                onChange={(value) => updateNewItem(item.id, "config_type", value)}
              />
              <Input
                value={item.description}
                onChange={(event) => updateNewItem(item.id, "description", event.target.value)}
                placeholder="description"
              />
              <Button
                danger
                icon={<DeleteOutlined />}
                onClick={() => removeNewItemRow(item.id)}
                disabled={newItems.length === 1}
                aria-label="Remove new config row"
              />
            </div>
          ))}
        </div>

        <div className="system-admin-create-actions">
          <Button
            type="primary"
            icon={<PlusOutlined />}
            onClick={handleCreateItems}
            loading={Boolean(savingKeys.__new__)}
          >
            Add Config Entries
          </Button>
        </div>
      </div>
    </div>
  );
};

export default SystemAdminPage;
