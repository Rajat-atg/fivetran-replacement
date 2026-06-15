import { Input, Select, Alert } from "antd";
import { DB_TYPES } from "../constants/dbTypeConstants";
import { buildJdbcUrl } from "../utils/sourcePageUtils";
import { useEffect } from "react";
import {parseJdbcUrl} from "../utils/sourcePageUtils"

const CONNECTION_MODES = [
  {
    value: "direct",
    label: "Connect directly",
    description: "Connects directly to your database. You must create a rule in a security group that allows access to your database instance.",
  },
  {
    value: "ssh_tunnel",
    label: "SSH tunnel",
    description: "Connects to a separate server in your network which provides an SSH tunnel to your database. You must use this method if your database is in an inaccessible subnet.",
  },
];

const RDSConnectionForm = ({
  conn,
  onFieldChange,
  onDbTypeChange,
  isPreFilled,
}) => {

 useEffect(() => {
    // If hostname is missing but jdbc_url_override exists, parse and back-fill
    if (conn.jdbc_url_override && !conn.hostname) {
      const { hostname, port, database } = parseJdbcUrl(conn.jdbc_url_override);
      if (hostname) onFieldChange("hostname", hostname);
      if (port)     onFieldChange("port", port);
      if (database) onFieldChange("database", database);
    }
  }, [conn.jdbc_url_override]);
  return (
    <>
      {/* Pre-filled banner */}
      {isPreFilled && (
        <Alert
          message={
            <span>
              Fields pre-filled from your last validated connection.{" "}
              <strong style={{ color: "#7dd3fc" }}>Re-validate</strong> to
              confirm before saving.
            </span>
          }
          type="info"
          icon={<span>🔄</span>}
          showIcon
          className="batch-source-prefilled-banner"
          style={{ marginBottom: "1rem" }}
        />
      )}

      {/* Connection Name + Database Type */}
      <div className="batch-source-form-grid">
        <div className="batch-source-form-group">
          <label className="batch-source-label">
            Connection Name
            <span className="batch-source-label-optional">(optional)</span>
          </label>
          <Input
            placeholder="Auto: Dev AWS MySQL Orders"
            value={conn.name}
            onChange={(e) => onFieldChange("name", e.target.value)}
          />
          <p style={{ margin: "5px 0 0", fontSize: 12, color: "#94a3b8", lineHeight: 1.4 }}>
            Auto-updates as details change using &lt;Env&gt; &lt;Cloud&gt; &lt;DB type&gt; &lt;DB name&gt;. You can edit it anytime.
          </p>
        </div>
        <div className="batch-source-form-group">
          <label className="batch-source-label">Database Type</label>
          <Select
            value={conn.dbType}
            onChange={onDbTypeChange}
            options={DB_TYPES.map(({ value, label }) => ({
              value,
              label,
            }))}
            style={{ width: "100%" }}
          />
        </div>
      </div>

      {/* Connection Mode */}
      <div className="batch-source-form-group" style={{ marginBottom: "1.5rem" }}>
        <label className="batch-source-label">Connection method</label>
        <Select
          value={conn.connection_mode || "direct"}
          onChange={(value) => onFieldChange("connection_mode", value)}
          style={{ width: "100%" }}
          dropdownStyle={{ zIndex: 9999 }}
          optionLabelProp="label"
        >
          {CONNECTION_MODES.map((mode) => (
            <Select.Option 
              key={mode.value} 
              value={mode.value}
              label={mode.label}
            >
              <div style={{ padding: "4px 0" }}>
                <div style={{ fontWeight: 500, marginBottom: "4px" }}>{mode.label}</div>
                <div style={{ fontSize: "11px", color: "#94a3b8", lineHeight: "1.4" }}>
                  {mode.description}
                </div>
              </div>
            </Select.Option>
          ))}
        </Select>
      </div>

      {conn.connection_mode === "ssh_tunnel" && (
        <Alert
          type="info"
          showIcon
          style={{ marginBottom: "1.5rem" }}
          message="Managed Bastion Guidance"
          description={
            <div style={{ fontSize: "12px", lineHeight: 1.6 }}>
              <div>
                Standard flow: the backend creates or reuses one managed bastion per database after shared bastion defaults are bootstrapped by an admin.
              </div>
              <div style={{ marginTop: "0.5rem" }}>
                Admins should use bootstrap shell option <strong>13</strong> to create or reuse the shared bastion subnet and security group for the environment.
              </div>
              <div style={{ marginTop: "0.5rem" }}>
                Temporary testing may use SSH CIDR <code>0.0.0.0/0</code>, but the correct long-term setup is to allow only approved admin IPs or the static Cloud NAT egress IPs used by Cloud Run, Cloud Functions, or Cloud Composer.
              </div>
              <div style={{ marginTop: "0.5rem" }}>
                Admin runbook: <code>docs/ui-guides/batch-bastion-admin-guide.md</code>
              </div>
            </div>
          }
        />
      )}

      {/* Hostname / Port / Database */}
      <div className="batch-source-form-grid cols-3">
        <div className="batch-source-form-group">
          <label className="batch-source-label">Hostname / RDS Endpoint</label>
          <Input
            placeholder="orders.us-east-1.rds.amazonaws.com"
            value={conn.hostname}
            onChange={(e) => onFieldChange("hostname", e.target.value)}
          />
        </div>
        <div className="batch-source-form-group">
          <label className="batch-source-label">Port</label>
          <Input
            type="number"
            value={conn.port}
            onChange={(e) => onFieldChange("port", e.target.value)}
          />
        </div>
        <div className="batch-source-form-group">
          <label className="batch-source-label">Database Name</label>
          <Input
            placeholder="e.g. orders_db"
            value={conn.database}
            onChange={(e) => onFieldChange("database", e.target.value)}
          />
        </div>
      </div>

      {/* JDBC URL Preview */}
      <div className="batch-source-jdbc-preview">
        <p className="batch-source-jdbc-label">
          JDBC Connection String (auto-built)
        </p>
        <code className="batch-source-jdbc-url">{buildJdbcUrl(conn)}</code>
      </div>

      {/* Username + Secret Ref */}
      <div className="batch-source-form-grid">
        <div className="batch-source-form-group">
          <label className="batch-source-label">Username</label>
          <Input
            placeholder="pipeline_user"
            autoComplete="username"
            value={conn.username}
            onChange={(e) => onFieldChange("username", e.target.value)}
          />
        </div>
        <div className="batch-source-form-group">
          <label className="batch-source-label">
            GCP Secret Manager Ref
            <span className="batch-source-label-optional">
              (optional - password)
            </span>
          </label>
          <Input
            placeholder="projects/my-project/secrets/rds-creds/versions/latest"
            value={conn.secret_ref}
            onChange={(e) => onFieldChange("secret_ref", e.target.value)}
          />
        </div>
      </div>

      {/* SSH Tunnel Configuration (shown only when ssh_tunnel mode is selected) */}
      {/* {conn.connection_mode === "ssh_tunnel" && (
        <div style={{ 
          marginTop: "1.5rem", 
          padding: "1rem", 
          backgroundColor: "rgba(59, 130, 246, 0.05)",
          border: "1px solid rgba(59, 130, 246, 0.2)",
          borderRadius: "8px"
        }}>
          <div style={{ marginBottom: "1rem" }}>
            <h4 style={{ 
              fontSize: "14px", 
              fontWeight: 600, 
              color: "#e2e8f0", 
              marginBottom: "0.5rem",
              display: "flex",
              alignItems: "center",
              gap: "0.5rem"
            }}>
              <span>🔐</span>
              SSH Tunnel Configuration
            </h4>
            <p style={{ fontSize: "12px", color: "#94a3b8", margin: 0 }}>
              Configure the SSH server that will provide the tunnel to your database.
            </p>
          </div>

          <div className="batch-source-form-grid">
            <div className="batch-source-form-group">
              <label className="batch-source-label">SSH Host</label>
              <Input
                placeholder="bastion.example.com"
                value={conn.ssh_host || ""}
                onChange={(e) => onFieldChange("ssh_host", e.target.value)}
              />
            </div>
            <div className="batch-source-form-group">
              <label className="batch-source-label">SSH Port</label>
              <Input
                type="number"
                placeholder="22"
                value={conn.ssh_port || 22}
                onChange={(e) => onFieldChange("ssh_port", e.target.value)}
              />
            </div>
          </div>

          <div className="batch-source-form-grid">
            <div className="batch-source-form-group">
              <label className="batch-source-label">SSH Username</label>
              <Input
                placeholder="ec2-user"
                value={conn.ssh_username || ""}
                onChange={(e) => onFieldChange("ssh_username", e.target.value)}
              />
            </div>
            <div className="batch-source-form-group">
              <label className="batch-source-label">
                SSH Private Key Secret Ref
                <span className="batch-source-label-optional">
                  (GCP Secret Manager)
                </span>
              </label>
              <Input
                placeholder="projects/my-project/secrets/ssh-key/versions/latest"
                value={conn.ssh_key_secret_ref || ""}
                onChange={(e) => onFieldChange("ssh_key_secret_ref", e.target.value)}
              />
            </div>
          </div>
        </div>
      )} */}
    </>
  );
};

export default RDSConnectionForm;
