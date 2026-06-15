from __future__ import annotations

from datetime import datetime
import ipaddress
from typing import List, Any, Dict, Literal, Optional

from pydantic import BaseModel, Field, model_validator


def _required_nonblank(value: str | None, field_name: str) -> str:
    text = (value or "").strip()
    if not text:
        raise ValueError(f"{field_name} is required")
    return text


class SourceValidationRequest(BaseModel):
    aws_region: str
    sqs_queue_url: str | None = None
    sqs_queue_name: str | None = None
    auth_method: str = "oidc"
    aws_oidc_role_arn: str | None = None
    aws_access_key_id: str | None = None
    aws_secret_access_key: str | None = None
    aws_access_key_secret_id: str | None = None
    aws_secret_access_key_secret_id: str | None = None
    gcp_project_id: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _infer_legacy_auth_method(cls, data):
        if not isinstance(data, dict) or data.get("auth_method"):
            return data
        has_access_key = bool(data.get("aws_access_key_id") or data.get("aws_access_key_secret_id"))
        has_secret_key = bool(data.get("aws_secret_access_key") or data.get("aws_secret_access_key_secret_id"))
        if has_access_key or has_secret_key:
            return {**data, "auth_method": "access_key"}
        return data

    @model_validator(mode="after")
    def _validate_aws_inputs(self) -> "SourceValidationRequest":
        if self.auth_method == "oidc":
            # OIDC path may resolve the role ARN later from platform_config.
            return self
        if self.auth_method == "access_key":
            if not self.aws_access_key_id and not self.aws_access_key_secret_id:
                raise ValueError("Provide aws_access_key_id or aws_access_key_secret_id")
            if not self.aws_secret_access_key and not self.aws_secret_access_key_secret_id:
                raise ValueError("Provide aws_secret_access_key or aws_secret_access_key_secret_id")
            return self
        raise ValueError("auth_method must be 'oidc' or 'access_key'")
        return self


class ConnectorValidationRequest(BaseModel):
    connector_type: str = "aws_sqs_source"
    queue_url: str
    aws_region: str
    auth_method: str = "oidc"        # 'access_key' | 'oidc'
    access_key_id: str | None = None
    secret_access_key: str | None = None
    aws_oidc_role_arn: str | None = None


class PubSubSink(BaseModel):
    gcp_project_id: str
    topic_id: str


class BigQuerySink(BaseModel):
    bq_project_id: str
    dataset_id: str
    table_id: str
    location: str | None = None


class SinkValidationRequest(BaseModel):
    pubsub: PubSubSink | None = None
    bigquery: BigQuerySink | None = None


# ---------------------------------------------------------------------------
# Deployment sub-models  (wizard selections attached to the deployment request)
# ---------------------------------------------------------------------------

class ContractConfig(BaseModel):
    """Data contract for a streaming pipeline. Saved to streaming_data_contracts at deploy time."""
    service_name: str
    service_identifier_field: str
    service_identifier_value: str
    contract_schema: Dict[str, Any]  # JSON Schema (draft-07)


class DedupePolicy(BaseModel):
    """Exactly-once / dedupe policy overrides. Maps to streaming_pipeline_policy."""
    event_id_path: List[str] | str = Field(default_factory=lambda: ["$.event_id"])
    event_time_path: str = "$.event_time"
    dedupe_window_seconds: Optional[int] = None
    generate_event_id: bool = True
    event_id_strategy: str = "sha256"


class StreamingDedupePolicyRequest(DedupePolicy):
    pass


class StreamingDedupePolicyResponse(DedupePolicy):
    pipeline_id: str
    updated_at: datetime


class DQMappingInput(BaseModel):
    """One DQ rule mapping for a streaming pipeline. Saved to dq_rule_mapping at deploy time."""
    rule_id: str  # UUID of a dq_rule_catalog row
    column_name: str  # field path from the contract schema
    config: Dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True


class AlertConfigInput(BaseModel):
    """Alert configuration override for a pipeline. Saved to pipeline_alert_config at deploy time."""
    alert_type: str  # job_failure | batch_failure | dq_failure | daily_summary | ...
    enabled: bool = True
    recipients: List[str] = Field(default_factory=list)  # email addresses
    notification_groups: List[Dict[str, Any]] = Field(default_factory=list)  # [{name, emails}]
    slack_webhook: Optional[str] = None
    threshold: Dict[str, Any] = Field(default_factory=dict)
    report_cron: Optional[str] = None


class DeploymentRequest(BaseModel):
    deployment_id: str = Field(..., description="Unique deployment id")
    project_id: str
    pipeline_id: str | None = None
    project_prefix: str | None = None
    pipeline_prefix: str | None = None
    region: str
    location: str
    vpc_name: str | None = None
    subnet_name: str | None = None
    subnet_cidr: str | None = None
    terraform_deployer_member: str | None = None
    function_name: str | None = None
    shared_streaming_cf_url: str | None = None
    source_bucket_name: str | None = None
    source_object_name: str | None = None
    source_zip_path: str | None = None

    aws_region: str
    aws_sqs_queue_url: str
    runtime_mode: str = "cloud_function"  # "dataflow" | "cloud_function"
    # Auth: OIDC (preferred) or static keys. At least one auth path must be provided.
    auth_method: str = "oidc"          # "oidc" | "access_key"
    aws_oidc_role_arn: str | None = None
    aws_access_key_id: str | None = None
    aws_access_key_secret_id: str | None = None
    aws_secret_access_key: str | None = None
    aws_secret_access_key_secret_id: str | None = None
    aws_token_signing_key: str | None = None
    aws_token_signing_key_secret_id: str | None = None

    pubsub_topic_name: str | None = None
    pubsub_project_id: str | None = None
    bq_project_id: str | None = None
    bq_dataset_id: str | None = None
    bq_table_id: str | None = None
    sql_user_password: str | None = None
    sql_user_password_secret_id: str | None = None
    sql_instance_name: str | None = None
    sql_db_name: str | None = None
    sql_user_name: str | None = None
    scheduler_enabled: bool | None = None
    scheduler_paused: bool | None = None
    scheduler_cron: str | None = None
    scheduler_timezone: str | None = None
    scheduler_job_name: str | None = None
    orchestrator_service_name: str | None = None
    worker_machine_type: str | None = None
    min_workers: int | None = None
    max_workers: int | None = None
    dataflow_template_gcs_path: str | None = None

    # env_name drives the deterministic env_id (uuid5).
    # In an Okta-plugin deployment pass the environment slug from the OIDC
    # context (e.g. "prod", "wip").  Defaults to "default".
    env_name: str = "default"

    # Pipeline display name (shown in the UI). Defaults to a slug derived from
    # the SQS queue name if not provided.
    pipeline_name: str | None = None

    created_by: str

    # ── Wizard selections saved atomically at deploy time ─────────────────
    # All fields are optional. Omitting them falls back to platform defaults.
    contract: Optional[ContractConfig] = None
    contract_id: Optional[str] = None
    dedupe_policy: Optional[DedupePolicy] = None
    dq_mappings: Optional[List[DQMappingInput]] = None
    alert_configs: Optional[List[AlertConfigInput]] = None
    force_dataflow_restart: bool = False

    @model_validator(mode="before")
    @classmethod
    def _infer_legacy_auth_method(cls, data):
        if not isinstance(data, dict) or data.get("auth_method"):
            return data
        has_access_key = bool(data.get("aws_access_key_id") or data.get("aws_access_key_secret_id"))
        has_secret_key = bool(data.get("aws_secret_access_key") or data.get("aws_secret_access_key_secret_id"))
        if has_access_key or has_secret_key:
            return {**data, "auth_method": "access_key"}
        return data

    @model_validator(mode="after")
    def _validate_secret_or_value_pairs(self) -> "DeploymentRequest":
        if self.runtime_mode not in {"dataflow", "cloud_function"}:
            raise ValueError("runtime_mode must be 'dataflow' or 'cloud_function'")

        if self.runtime_mode == "dataflow":
            if self.pubsub_topic_name:
                raise ValueError("runtime_mode='dataflow' does not allow pubsub_topic_name; BigQuery is the only supported user sink")
            if not self.bq_dataset_id or not self.bq_table_id:
                raise ValueError("runtime_mode='dataflow' requires bq_dataset_id and bq_table_id")

        if self.auth_method == "oidc":
            # OIDC path may resolve the role ARN later from platform_config.
            return self
        else:
            # Static key path: must supply key id and secret (value or secret ref)
            if not self.aws_access_key_id and not self.aws_access_key_secret_id:
                raise ValueError("Provide aws_access_key_id or aws_access_key_secret_id")
            if not self.aws_secret_access_key and not self.aws_secret_access_key_secret_id:
                raise ValueError("Provide aws_secret_access_key or aws_secret_access_key_secret_id")
        return self


class DeploymentStatus(BaseModel):
    deployment_id: str
    status: str
    stage: str
    details: dict[str, Any] = Field(default_factory=dict)

class DeploymentStatusUpdateRequest(BaseModel):
    status: str
    stage: str
    pipeline_id: Optional[str] = None
    pipeline_type: Optional[str] = None
    details: Dict[str, Any] = Field(default_factory=dict)
    triggered_by: Optional[str] = None
    error_message: Optional[str] = None
    mark_ended: bool = False

class StopCloudRunRequest(BaseModel):
    project_id: str
    region: str
    service_name: str


class PostDeployCheckRequest(BaseModel):
    project_id: str
    function_name: str
    location: str
    scheduler_job_name: str = "streaming-poller-job"
    orchestrator_service_name: str = "streaming-orchestrator"
    pubsub_topic_name: str | None = None
    bq_dataset_id: str | None = None
    use_vpc_connector: bool = True


class EnsureBucketRequest(BaseModel):
    project_id: str
    location: str
    bucket_name: str | None = None
    prefix: str = "streaming-source"


class SchemaApplyRequest(BaseModel):
    host: str
    database: str = "pipeline_db"
    user: str = "pipeline_user"
    password: str
    port: int = 5432    

class DeploymentInsertRequest(BaseModel):
    pipeline_id: str
    config_version: int
    desired_spec_snapshot: Dict[str, Any]
    status: str
    triggered_by: str


class RollbackRequest(BaseModel):
    delete_secrets: bool = False
    delete_sql_secret: bool = False


# ---------------------------------------------------------------------------
# Auth / login_info models
# ---------------------------------------------------------------------------

class SignupRequest(BaseModel):
    email: str
    password: str
    display_name: Optional[str] = None


class LoginRequest(BaseModel):
    email: str
    password: str


class OAuthLoginRequest(BaseModel):
    email: str
    oauth_id: str
    display_name: Optional[str] = None
    avatar_url: Optional[str] = None


class UpdatePasswordRequest(BaseModel):
    new_password: str


class LoginInfoResponse(BaseModel):
    user_id: str
    login_type: str
    email: str
    okta_policy_id: Optional[str] = None
    display_name: Optional[str] = None
    avatar_url: Optional[str] = None
    is_active: bool
    last_login_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime


class AuthResponse(BaseModel):
    token: str
    token_type: str = "bearer"
    expires_in: int           # seconds until the token expires
    user: LoginInfoResponse
    
    
class DbSourceValidationRequest(BaseModel):
    env_id: str
    db_type: str = Field(..., pattern="^(mysql|postgres|mssql)$")
    jdbc_url: str
    username: str | None = None
    password: str | None = None
    secret_ref: str | None = None   # Secret Manager secret ID containing the password
    db_name: str | None = None      # explicit database name; overrides name parsed from jdbc_url
    connection_mode: str = "ssh_tunnel"
    network_provider: str | None = None
    network_region: str | None = None
    network_account_id: str | None = None
    control_plane_auth_mode: str = "oidc_role"
    control_plane_role_arn: str | None = None
    jump_bastion_id: str | None = None
    jump_host: str | None = None
    jump_port: int | None = 22
    jump_user: str | None = None
    jump_private_key_secret_ref: str | None = None
    tunnel_target_host_override: str | None = None
    tunnel_target_port_override: int | None = None
    tunnel_connect_timeout_sec: int = 15
    tunnel_keepalive_sec: int = 30

    @model_validator(mode="after")
    def _validate_connectivity_mode(self) -> "DbSourceValidationRequest":
        if self.connection_mode not in {"ssh_tunnel", "direct"}:
            raise ValueError("connection_mode must be 'ssh_tunnel' or 'direct'")
        if self.control_plane_auth_mode not in {"oidc_role"}:
            raise ValueError("control_plane_auth_mode must be 'oidc_role'")
        using_catalog = bool((self.jump_bastion_id or "").strip())
        using_custom = bool((self.jump_host or "").strip() or (self.jump_user or "").strip())
        if using_catalog and using_custom:
            raise ValueError("Provide either jump_bastion_id or custom jump host fields, not both")
        return self


class BatchTriggerRequest(BaseModel):
    load_mode: Optional[str] = Field(
        default=None,
        pattern="^(full|incremental)$",
        description="Load mode: 'full' or 'incremental'. Existing clients may use this field.",
    )
    load_type: Optional[str] = Field(
        default=None,
        pattern="^(full|incremental|FULL_LOAD|INCREMENTAL)$",
        description="Requested load type. Accepted values: 'full', 'incremental', 'FULL_LOAD', or 'INCREMENTAL'.",
    )
    triggered_by: str = Field(default="ui")

    @model_validator(mode="after")
    def _resolve_load_mode(self) -> "BatchTriggerRequest":
        raw = (self.load_type or self.load_mode or "").strip()
        if raw == "FULL_LOAD":
            raw = "full"
        elif raw == "INCREMENTAL":
            raw = "incremental"
        raw = raw.lower()
        if raw not in {"full", "incremental"}:
            raise ValueError("load_type/load_mode must be 'full' or 'incremental'")
        self.load_mode = raw
        self.load_type = raw
        return self


class BatchTriggerResponse(BaseModel):
    ok: bool = True
    dag_id: str
    dag_run_id: str
    run_id: str
    gcs_uri: str


class BatchTriggerStatusResponse(BaseModel):
    ok: bool = True
    state: str
    dag_id: str
    dag_run_id: str
    cleaned_up: bool

# ---------------------------------------------------------------------------
# Pipeline detail models
# ---------------------------------------------------------------------------

class RunLogEntry(BaseModel):
    run_id: str
    status: str
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    messages_processed: Optional[int] = None


class DeploymentSummary(BaseModel):
    deployment_id: str
    status: str
    config_version: int
    triggered_by: Optional[str] = None
    created_at: Optional[datetime] = None


class PipelineConfig(BaseModel):
    """
    All editable + read-only pipeline settings, returned as `deployment_config`
    inside PipelineDetailResponse for streaming pipelines.

    Field names are intentionally identical to PipelineUpdateRequest so the UI
    can round-trip: GET detail → pre-fill form → PATCH with the same field names.

    Infrastructure fields (project_id, region, etc.) come from the environments
    table and the latest deployment snapshot; they are read-only post-deploy.
    """
    # ── Infrastructure (read-only after deploy) ──────────────────────────────
    project_id: Optional[str] = None
    region: Optional[str] = None
    location: Optional[str] = None
    vpc_name: Optional[str] = None
    function_name: Optional[str] = None
    orchestrator_service_name: Optional[str] = None
    service_account_email: Optional[str] = None
    # ── Source (matches PipelineUpdateRequest field names) ───────────────────
    aws_region: Optional[str] = None
    aws_sqs_queue_url: Optional[str] = None
    sqs_batch_size: Optional[int] = None
    sqs_wait_time_seconds: Optional[int] = None
    sqs_visibility_timeout: Optional[int] = None
    # Secret IDs only — credential values are never returned
    aws_access_key_secret_id: Optional[str] = None
    aws_secret_access_key_secret_id: Optional[str] = None
    # ── Schedule (matches PipelineUpdateRequest + snapshot-only fields) ──────
    scheduler_cron: Optional[str] = None
    scheduler_timezone: Optional[str] = None   # from deployment snapshot
    scheduler_job_name: Optional[str] = None   # from deployment snapshot
    schedule_minutes: Optional[int] = None
    function_timeout_seconds: Optional[int] = None
    phase_a_seconds: Optional[int] = None
    phase_c_seconds: Optional[int] = None
    instance_check_interval_seconds: Optional[int] = None
    pending_batch_size: Optional[int] = None
    # ── Policy (matches PipelineUpdateRequest field names) ───────────────────
    event_id_path: Optional[List[str] | str] = None
    dedupe_id_path: Optional[List[str] | str] = None
    event_time_path: Optional[str] = None
    dedupe_window_seconds: Optional[int] = None
    generate_event_id: Optional[bool] = None
    event_id_strategy: Optional[str] = None
    # ── Sinks — reuses existing SinkUpdateItem ───────────────────────────────
    sinks: list[SinkUpdateItem] = Field(default_factory=list)
    # Convenience top-level sink fields (mirrors DeploymentRequest)
    pubsub_topic_name: Optional[str] = None
    pubsub_project_id: Optional[str] = None
    bq_project_id: Optional[str] = None
    bq_dataset_id: Optional[str] = None
    bq_table_id: Optional[str] = None


# REPLACE existing PipelineDetailResponse with this (adds deployment_config,
# created_by, created_at, updated_at — everything else unchanged):
class PipelineDetailResponse(BaseModel):
    # --- existing fields (unchanged) ---
    pipeline_id: str
    name: str
    pipeline_type: str
    state: str
    config: Dict[str, Any] = Field(default_factory=dict)
    run_log: list[RunLogEntry] = Field(default_factory=list)
    deployments: list[DeploymentSummary] = Field(default_factory=list)
    # --- new: meta ---
    created_by: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    # --- new: deployment fields (streaming only, mirrors DeploymentRequest) ---
    deployment_id: Optional[str] = None        # latest succeeded deployment
    project_id: Optional[str] = None
    region: Optional[str] = None
    location: Optional[str] = None
    aws_region: Optional[str] = None
    aws_sqs_queue_url: Optional[str] = None
    runtime_mode: Optional[str] = None
    pubsub_topic_name: Optional[str] = None
    pubsub_project_id: Optional[str] = None
    bq_project_id: Optional[str] = None
    bq_dataset_id: Optional[str] = None
    bq_table_id: Optional[str] = None
    scheduler_cron: Optional[str] = None
    scheduler_timezone: Optional[str] = None
    scheduler_job_name: Optional[str] = None



# ---------------------------------------------------------------------------
# Pipeline trigger models
# ---------------------------------------------------------------------------

class PipelineTriggerRequest(BaseModel):
    trigger_reason: str | None = None
    triggered_by: str
    parameters: Dict[str, Any] = Field(default_factory=dict)


class PipelineTriggerResponse(BaseModel):
    pipeline_id: str
    run_id: str
    pipeline_type: str
    dag_id: Optional[str] = None
    trigger_type: str = "manual"
    triggered_by: str
    triggered_at: datetime
    status: str
    airflow_dag_run_id: Optional[str] = None
    tracking_url: Optional[str] = None
    
# ---------------------------------------------------------------------------
# Batch connection models
# ---------------------------------------------------------------------------

BatchConnectorType = Literal["rdbms", "google_sheets", "google_drive", "aws_s3", "webhook_landing"]


class BatchConnectorSummary(BaseModel):
    batch_connector_id: str
    env_id: str
    name: str
    batch_connector_type: BatchConnectorType
    credential_ref: str | None = None
    validation_status: Literal["not_validated", "valid", "invalid"]
    status: Literal["active", "inactive"]
    created_at: datetime
    updated_at: datetime


class BatchRdbmsConnectorRequest(BaseModel):
    batch_connector_id: str | None = None
    env_id: str
    name: str
    db_type: Literal["postgres", "mysql", "mssql"]
    jdbc_url: str
    username: str | None = None
    password: str | None = None
    credential_ref: str | None = None
    kms_key_ref: str | None = None
    connection_mode: Literal["ssh_tunnel", "direct"] = "ssh_tunnel"
    network_provider: str | None = None
    network_region: str | None = None
    network_account_id: str | None = None
    control_plane_auth_mode: str = "oidc_role"
    control_plane_role_arn: str | None = None
    jump_bastion_id: str | None = None
    jump_host: str | None = None
    jump_port: int = 22
    jump_user: str | None = None
    jump_private_key_secret_ref: str | None = None
    tunnel_target_host_override: str | None = None
    tunnel_target_port_override: int | None = None
    tunnel_connect_timeout_sec: int = 15
    tunnel_keepalive_sec: int = 30

    @model_validator(mode="after")
    def _validate_jump_host_selection(self) -> "BatchRdbmsConnectorRequest":
        using_catalog = bool((self.jump_bastion_id or "").strip())
        using_custom = bool((self.jump_host or "").strip() or (self.jump_user or "").strip())
        if using_catalog and using_custom:
            raise ValueError("Provide either jump_bastion_id or custom jump host fields, not both")
        return self


class BatchRdbmsConnectorResponse(BatchConnectorSummary):
    batch_connector_type: Literal["rdbms"] = "rdbms"
    db_type: Literal["postgres", "mysql", "mssql"]
    jdbc_url: str
    username: str | None = None
    kms_key_ref: str | None = None
    connection_mode: Literal["ssh_tunnel", "direct"]
    network_provider: str | None = None
    network_region: str | None = None
    network_account_id: str | None = None
    control_plane_auth_mode: str
    control_plane_role_arn: str | None = None
    jump_bastion_id: str | None = None
    jump_host: str | None = None
    jump_port: int = 22
    jump_user: str | None = None
    jump_private_key_secret_ref: str | None = None
    tunnel_target_host_override: str | None = None
    tunnel_target_port_override: int | None = None
    tunnel_connect_timeout_sec: int = 15
    tunnel_keepalive_sec: int = 30


class BatchGoogleSheetsConnectorRequest(BaseModel):
    env_id: str
    name: str
    spreadsheet_id: str
    credential_ref: str | None = None


class BatchGoogleSheetsConnectorResponse(BatchConnectorSummary):
    batch_connector_type: Literal["google_sheets"] = "google_sheets"
    spreadsheet_id: str


class BatchGoogleDriveConnectorRequest(BaseModel):
    env_id: str
    name: str
    folder_id: str
    credential_ref: str | None = None


class BatchGoogleDriveConnectorResponse(BatchConnectorSummary):
    batch_connector_type: Literal["google_drive"] = "google_drive"
    folder_id: str


class BatchPipelineConnectionRequest(BaseModel):
    batch_connector_id: str
    destination_id: str
    mapping_config: Dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _validate_schema_evolution_mode(self) -> "BatchPipelineConnectionRequest":
        mode = self.mapping_config.get("schema_evolution_mode")
        if mode is not None and str(mode).upper() not in {
            "FIXED",
            "AUTO_COLUMNS_ONLY",
            "AUTO_OBJECTS_AND_COLUMNS",
        }:
            raise ValueError("Invalid mapping_config.schema_evolution_mode")
        return self


class BatchPipelineConnectionResponse(BaseModel):
    connection_id: str
    pipeline_id: str
    batch_connector_id: str
    destination_id: str
    mapping_config: Dict[str, Any]
    status: Literal["active", "inactive"]
    connector: BatchConnectorSummary
    destination_name: str | None = None
    target_project: str | None = None
    target_region: str | None = None
    target_dataset: str | None = None
    target_staging_dataset: str | None = None
    created_at: datetime
    updated_at: datetime


class BatchConnectionRequest(BaseModel):
    env_id: str          # set automatically by UI from the global env selector
    name: str
    db_type: str         # postgres | mysql | mssql — drives JDBC driver resolution
    jdbc_url: str
    username: str | None = None
    password: str | None = None
    secret_ref: str | None = None
    kms_key_ref: Optional[str] = None
    connection_mode: str = "ssh_tunnel"
    network_provider: str | None = None
    network_region: str | None = None
    network_account_id: str | None = None
    control_plane_auth_mode: str = "oidc_role"
    control_plane_role_arn: str | None = None
    jump_bastion_id: str | None = None
    jump_host: str | None = None
    jump_port: int | None = 22
    jump_user: str | None = None
    jump_private_key_secret_ref: str | None = None
    tunnel_target_host_override: str | None = None
    tunnel_target_port_override: int | None = None
    tunnel_connect_timeout_sec: int = 15
    tunnel_keepalive_sec: int = 30
    is_validated: bool = False
    # driver_class and driver_jar_gcs are NOT accepted from users — they are
    # resolved at save time from the platform JDBC driver config (keyed by db_type)

    @model_validator(mode="after")
    def _validate_connection_mode(self) -> "BatchConnectionRequest":
        if self.connection_mode not in {"ssh_tunnel", "direct"}:
            raise ValueError("connection_mode must be 'ssh_tunnel' or 'direct'")
        using_catalog = bool((self.jump_bastion_id or "").strip())
        using_custom = bool((self.jump_host or "").strip() or (self.jump_user or "").strip())
        if using_catalog and using_custom:
            raise ValueError("Provide either jump_bastion_id or custom jump host fields, not both")
        return self


class BatchConnectionResponse(BaseModel):
    connection_id: str
    env_id: str
    name: str
    db_type: str | None = None
    jdbc_url: str | None = None
    username: str | None = None
    secret_ref: str | None = None
    connection_mode: str = "ssh_tunnel"
    network_provider: str | None = None
    network_region: str | None = None
    network_account_id: str | None = None
    control_plane_auth_mode: str = "oidc_role"
    control_plane_role_arn: str | None = None
    jump_bastion_id: str | None = None
    jump_host: str | None = None
    jump_port: int | None = None
    jump_user: str | None = None
    jump_private_key_secret_ref: str | None = None
    tunnel_target_host_override: str | None = None
    tunnel_target_port_override: int | None = None
    tunnel_connect_timeout_sec: int = 15
    tunnel_keepalive_sec: int = 30
    jump_host_summary: Optional[Dict[str, Any]] = None
    destination_id: Optional[str] = None
    destination_name: Optional[str] = None
    target_project: Optional[str] = None
    target_region: Optional[str] = None
    use_source_schema_names: Optional[bool] = None
    target_dataset: Optional[str] = None
    target_staging_dataset: Optional[str] = None
    status: str
    is_validated: bool
    created_at: datetime
    created: bool = True


class BatchConnectionDestinationPatchRequest(BaseModel):
    destination_id: Optional[str] = None


class BatchJumpHostRequest(BaseModel):
    env_id: str
    name: str
    network_provider: str = "aws"
    network_region: str
    network_account_id: str | None = None
    control_plane_auth_mode: str = "oidc_role"
    control_plane_role_arn: str | None = None
    host: str | None = None
    port: int = 22
    username: str = "ec2-user"
    private_key_secret_ref: str | None = None
    instance_id: str | None = None
    instance_type: str | None = None
    vpc_id: str | None = None
    subnet_id: str | None = None
    security_group_id: str | None = None
    status: str = "active"
    health_status: str = "unknown"
    notes: str | None = None


class BatchJumpHostResponse(BaseModel):
    jump_host_id: str
    env_id: str
    name: str
    network_provider: str
    network_region: str
    network_account_id: str | None = None
    control_plane_auth_mode: str = "oidc_role"
    control_plane_role_arn: str | None = None
    host: str | None = None
    port: int
    username: str
    private_key_secret_ref: str | None = None
    instance_id: str | None = None
    instance_type: str | None = None
    vpc_id: str | None = None
    subnet_id: str | None = None
    security_group_id: str | None = None
    status: str
    health_status: str
    notes: str | None = None
    usage_connection_count: int = 0
    usage_connection_names: List[str] = Field(default_factory=list)
    usage_databases: List[str] = Field(default_factory=list)
    compatible: bool = True
    recommendation_reason: str | None = None
    recommended: bool = False
    created_at: datetime
    updated_at: datetime
    created: bool = True


class BatchJumpHostOptionsResponse(BaseModel):
    jump_hosts: List[BatchJumpHostResponse]
    recommended_jump_host_id: str | None = None
    total: int


class BatchJumpHostActionRequest(BaseModel):
    provision: bool = False
    repair_network: bool = False
    start_instance: bool = True


class BatchManagedNetworkBootstrapRequest(BaseModel):
    env_id: str
    network_provider: str = "aws"
    network_region: str
    control_plane_role_arn: str | None = None
    vpc_id: str | None = None
    subnet_id: str | None = None
    subnet_cidr: str | None = None
    subnet_name: str | None = None
    security_group_id: str | None = None
    security_group_name: str | None = None
    allowed_ssh_cidrs: List[str] = Field(default_factory=lambda: ["0.0.0.0/0"])
    min_available_ip_count: int = 16
    persist_as_defaults: bool = True

    @model_validator(mode="after")
    def _validate_bootstrap_inputs(self) -> "BatchManagedNetworkBootstrapRequest":
        if self.network_provider != "aws":
            raise ValueError("network_provider must be 'aws'")
        if self.min_available_ip_count < 8:
            raise ValueError("min_available_ip_count must be at least 8")
        if (self.subnet_cidr or "").strip():
            try:
                ipaddress.ip_network(str(self.subnet_cidr).strip(), strict=False)
            except ValueError as exc:
                raise ValueError("subnet_cidr must be a valid CIDR block") from exc
        for cidr in self.allowed_ssh_cidrs:
            try:
                ipaddress.ip_network(str(cidr).strip(), strict=False)
            except ValueError as exc:
                raise ValueError(f"Invalid SSH ingress CIDR '{cidr}'") from exc
        return self


class BatchManagedNetworkBootstrapResponse(BaseModel):
    env_id: str
    network_provider: str
    network_region: str
    control_plane_role_arn: str
    vpc_id: str
    subnet_id: str
    subnet_cidr: str
    subnet_name: str
    security_group_id: str
    security_group_name: str
    allowed_ssh_cidrs: List[str] = Field(default_factory=list)
    available_ip_address_count: int
    igw_id: str | None = None
    created_subnet: bool = False
    created_security_group: bool = False
    persisted_config_keys: List[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# Batch job models
# ---------------------------------------------------------------------------

class BatchJobResponse(BaseModel):
    job_id: str
    env_id: str
    connection_name: str
    load_type: Optional[str] = None
    schedule: Optional[str] = None
    state: str
    active: bool
    derived_dag_id_prefix: Optional[str]
    created_at: datetime
    created: bool = True  # False when the job already existed (idempotent)


class BatchJobSyncResult(BatchJobResponse):
    table_count: int = 0
    estimated_chunks: int = 0

class TableConflictItem(BaseModel):
    source_schema: str
    source_table: str


class TableConflictsRequest(BaseModel):
    tables: list[TableConflictItem]

# ---------------------------------------------------------------------------
# Batch connection table listing models
# ---------------------------------------------------------------------------

class TableEntry(BaseModel):
    schema_name: str = Field(..., alias="schema")
    table_name: str
    row_count: Optional[int] = None
    estimated_source_bytes: Optional[int] = None
    expected_data_size: Optional[str] = Field(default=None, pattern="^(small|large)$")
    selected: bool = False
    selected_in_job: bool = False
    existing_job_id: Optional[str] = None
    existing_table_config_id: Optional[str] = None
    existing_schedule: Optional[str] = None
    existing_load_type: Optional[str] = None

    model_config = {"populate_by_name": True}


class BatchConnectionTablesResponse(BaseModel):
    batch_connector_id: str
    tables: list[TableEntry]

class BatchJobDetailResponse(BaseModel):
    job_id: str
    env_id: str
    connection_name: str
    load_type: Optional[str] = None
    schedule: Optional[str] = None
    service_account: str
    dataflow_region: str
    machine_type: Optional[str] = None
    num_workers: Optional[int] = None
    max_workers: Optional[int] = None
    small_table_threshold_bytes: Optional[int] = None
    auto_downgrade_enabled: bool = True
    derived_dag_id_prefix: Optional[str] = None
    table_count: int
    active: bool

class BatchJobLookupResponse(BaseModel):
    exists: bool
    job: Optional[BatchJobDetailResponse] = None

class BatchJobFinalizeRequest(BaseModel):
    added_table_count: int = Field(..., ge=1)


class BatchJobFinalizeResponse(BaseModel):
    job_id: str
    dag_id_prefix: Optional[str] = None
    total_table_count: int
    estimated_chunks: int
    
class PipelineDestroyRequest(BaseModel):
    delete_secrets: bool = False
    delete_sql_secret: bool = False
    triggered_by: str = "manual"

class PipelineScheduleRequest(BaseModel):
    paused: bool      #cloud schedule pause & resume


class PipelineRuntimeControlRequest(BaseModel):
    action: str = Field(..., description="'pause' or 'resume'; legacy aliases 'stop' and 'restart' are also accepted")
    triggered_by: Optional[str] = None

    @model_validator(mode="after")
    def _validate_action(self) -> "PipelineRuntimeControlRequest":
        action = (self.action or "").strip().lower()
        aliases = {
            "stop": "pause",
            "restart": "resume",
        }
        action = aliases.get(action, action)
        if action not in {"pause", "resume"}:
            raise ValueError("action must be 'pause' or 'resume'")
        self.action = action
        return self


class ParseDDLRequest(BaseModel):
    ddl: str
    db_type: str   # "mysql" | "postgres" | "postgresql" | "mssql"


class BatchTableItem(BaseModel):
    source_schema:        str
    source_table:         str
    target_project:       Optional[str] = None
    target_dataset:       Optional[str] = None
    target_table:         Optional[str] = None
    target_staging_dataset: Optional[str] = None
    target_staging_table: Optional[str] = None
    load_type:            str                  # FULL_LOAD | INCREMENTAL
    schedule:             Optional[str] = None # cron expression; NULL = inherit job default
    scd_type:             Optional[str] = None # SCD1 | SCD2 | None
    merge_key:            Optional[str] = None
    incremental_column:   Optional[str] = None
    incremental_bq_aggr:  Optional[str] = None
    incremental_default:  Optional[str] = None
    filter_condition:     Optional[str] = None

    @model_validator(mode="after")
    def _validate_required_target_fields(self) -> "BatchTableItem":
        self.source_schema = _required_nonblank(self.source_schema, "source_schema")
        self.source_table = _required_nonblank(self.source_table, "source_table")
        self.target_project = _required_nonblank(self.target_project, "target_project")
        self.target_dataset = _required_nonblank(self.target_dataset, "target_dataset")
        self.target_table = _required_nonblank(self.target_table, "target_table")
        self.target_staging_dataset = _required_nonblank(self.target_staging_dataset, "target_staging_dataset")
        self.load_type = _required_nonblank(self.load_type, "load_type")
        return self


class BatchColumnConfigItem(BaseModel):
    column_name: str
    target_data_type: str
    is_primary_key: bool = False
    is_nullable: bool = True
    is_incremental_col: bool = False
    is_partition_key: bool = False
    is_active: bool = True
    include: bool = True
    source_cast_expr: Optional[str] = None
    column_order: int


class BatchTableSelectionItem(BatchTableItem):
    source_query_override: Optional[str] = None
    source_config: Dict[str, Any] = Field(default_factory=dict)
    scd2_effective_from_col: Optional[str] = None
    scd2_effective_to_col: Optional[str] = None
    scd2_is_current_col: Optional[str] = None
    scd2_is_active_col: Optional[str] = None
    expected_data_size: Optional[str] = Field(
        default=None,
        pattern="^(small|large)$",
        description="Per-table runtime route hint: small = Cloud Function, large = Dataflow.",
    )
    num_workers_override: Optional[int] = None
    machine_type_override: Optional[str] = None
    columns: list[BatchColumnConfigItem]


class BatchTableConfigsRequest(BaseModel):
    job_id:        str
    connection_id: str
    tables:        list[BatchTableItem]

class ColumnConfigItem(BaseModel):
    column_name: str
    target_data_type: str                          # INT64 | STRING | FLOAT64 | NUMERIC | BOOL | etc
    is_primary_key: bool = False               # batch_column_config.is_primary_key
    is_nullable: bool = True                   # batch_column_config.is_nullable
    is_incremental_col: bool = False           # batch_column_config.is_incremental_col
    is_partition_key: bool = False             # batch_column_config.is_partition_key [v2]
    is_active: bool = True                     # batch_column_config.is_active [v2]
    include: bool = True                       # batch_column_config.include
    source_cast_expr: Optional[str] = None     # batch_column_config.source_cast_expr
    column_order: int                          # batch_column_config.column_order NOT NULL
 
 
class SaveColumnsRequest(BaseModel):
    columns: list[ColumnConfigItem] = Field(..., min_length=1)
 
 
class SaveColumnsResponse(BaseModel):
    table_config_id: str
    saved_columns: int                         # how many columns were inserted


class BulkSaveColumnsItem(BaseModel):
    table_config_id: str
    columns: list[ColumnConfigItem] = Field(..., min_length=1)


class BulkSaveColumnsRequest(BaseModel):
    tables: list[BulkSaveColumnsItem] = Field(..., min_length=1)


class BulkSaveColumnsResult(BaseModel):
    table_config_id: str
    saved_columns: int


class BulkSaveColumnsResponse(BaseModel):
    tables: list[BulkSaveColumnsResult] = Field(default_factory=list)
    saved_tables: int = 0
    saved_columns: int = 0


class BatchJobTablesSyncRequest(BaseModel):
    connection_id: str
    tables: list[BatchTableSelectionItem]
    gcp_project_id: Optional[str] = None
    composer_dags_bucket: Optional[str] = None


class BatchJobTablesSyncResponse(BaseModel):
    job_id: str
    added_tables: int = 0
    moved_tables: int = 0
    updated_tables: int = 0
    deactivated_tables: int = 0
    updated_columns: int = 0
    archived_job_ids: list[str] = []
    dags_regenerated: list[str] = []
    dags_deployed: bool = False


class BatchJobSessionTableItem(BatchTableSelectionItem):
    columns: Optional[list[BatchColumnConfigItem]] = None
    env_id: str
    connection_name: str
    connection_id: Optional[str] = None
    service_account: Optional[str] = None
    dataflow_region: Optional[str] = None
    temp_bucket: Optional[str] = None
    dataflow_template_gcs_path: Optional[str] = None
    subnetwork: Optional[str] = None
    machine_type: Optional[str] = None
    num_workers: Optional[int] = Field(default=None, ge=1)
    max_workers: Optional[int] = Field(default=None, ge=1)
    small_table_threshold_bytes: Optional[int] = None
    auto_downgrade_enabled: Optional[bool] = None
    selected: bool = True


class BatchJobsUpsertRequest(BaseModel):
    source_connection: Optional[Dict[str, Any]] = None
    tables: list[BatchJobSessionTableItem] = Field(..., min_length=1)
    service_account: Optional[str] = None
    dataflow_region: Optional[str] = None
    temp_bucket: Optional[str] = None
    dataflow_template_gcs_path: Optional[str] = None
    subnetwork: Optional[str] = None
    machine_type: Optional[str] = None
    num_workers: Optional[int] = Field(default=None, ge=1)
    max_workers: Optional[int] = Field(default=None, ge=1)
    small_table_threshold_bytes: Optional[int] = None
    auto_downgrade_enabled: Optional[bool] = None
    gcp_project_id: Optional[str] = None
    composer_dags_bucket: Optional[str] = None


class BatchJobTableAssignmentResult(BaseModel):
    env_id: str
    connection_name: str
    connection_id: str
    job_id: str
    table_config_id: Optional[str] = None
    source_schema: str
    source_table: str
    load_type: str
    schedule: Optional[str] = None
    selected: bool = True
    action: str


class BatchJobsUpsertResponse(BaseModel):
    jobs: list[BatchJobSyncResult] = Field(default_factory=list)
    table_assignments: list[BatchJobTableAssignmentResult] = Field(default_factory=list)
    created_jobs: int = 0
    reused_jobs: int = 0
    added_tables: int = 0
    moved_tables: int = 0
    updated_tables: int = 0
    deactivated_tables: int = 0
    archived_job_ids: list[str] = Field(default_factory=list)
    dags_regenerated: list[str] = Field(default_factory=list)
    dags_deployed: bool = False

class BQColumnDefinition(BaseModel):
    column_name: str
    target_data_type: str  # e.g. "INT64", "STRING", "TIMESTAMP", "BOOL", "FLOAT64", "NUMERIC", "BYTES"

class EnsureBQTablesRequest(BaseModel):
    target_project: str
    target_region: Optional[str] = "asia-south1"
    target_dataset: str
    target_table: str
    target_staging_dataset: str
    target_staging_table: Optional[str] = None   # defaults to <target_table>_stg
    load_type: str                            # "INCREMENTAL" | "FULL_LOAD"
    scd_type: str                             # "SCD1" | "SCD2"
    columns: List[BQColumnDefinition]

class BQTableEnsureResult(BaseModel):
    created: bool
    table_ref: str

class EnsureBQTablesResponse(BaseModel):
    destination: BQTableEnsureResult
    staging: BQTableEnsureResult

# ---------------------------------------------------------------------------
# DAG generation models
# ---------------------------------------------------------------------------

class DagGenerateRequest(BaseModel):
    """Request body for POST /api/v1/batch/dags/generate."""

    # Scope
    job_id: Optional[str] = Field(
        default=None,
        description="Generate DAGs for this batch_job.job_id only. Omit to regenerate all active jobs.",
    )
    dag_id: Optional[str] = Field(
        default=None,
        description="Generate DAGs for the batch job with this derived DAG id/prefix. Used by dashboard redeploy.",
    )
    dry_run: bool = Field(
        default=False,
        description="Plan without connecting to DB or writing files.",
    )

    # Generation settings
    max_tables_per_dag: int = Field(
        default=50, ge=1,
        description="Maximum tables per generated DAG file before chunking.",
    )
    size_history_window: int = Field(
        default=4, ge=1,
        description="How many recent byte-size observations to evaluate before flipping expected_data_size.",
    )
    size_downgrade_safety_factor: float = Field(
        default=0.8, gt=0, le=1,
        description="Safety factor applied when deciding large-to-small downgrades from recent observed sizes.",
    )
    dag_start_date: str = Field(
        default="2024-01-01",
        description="start_date for generated DAGs (YYYY-MM-DD).",
    )
    output_dir: Optional[str] = Field(
        default=None,
        description="Output directory for generated .py files. Defaults to batch/dags/generated relative to repo root.",
    )

    # Placeholders embedded in generated DAG file headers
    pg_conn_str_env_var: str = Field(
        default="CONTROL_PLANE_PG_URL",
        description="Name of the Airflow Variable / env var holding the control-plane PostgreSQL DSN inside Composer.",
    )
    repo_root_env_var: str = Field(
        default="BATCH_REPO_ROOT",
        description="Name of the env var pointing to the repo root on Composer workers.",
    )
    schedule_labels: Dict[str, str] = Field(
        default_factory=dict,
        description="Mapping of cron expressions to human-readable labels used in DAG IDs.",
    )
    guard_retries: int = Field(
        default=0, ge=0,
        description="Retry attempts for the target-guard acquire task when blocked by an active lock or pending bootstrap.",
    )
    guard_retry_delay_minutes: int = Field(
        default=5, ge=1,
        description="Minutes Airflow waits between target-guard retries.",
    )

    # Deployment (optional)
    deploy: bool = Field(
        default=False,
        description="Upload generated DAGs to Cloud Composer after generation.",
    )
    gcp_project_id: str = Field(
        default="",
        description="GCP project ID embedded in generated DAG headers. When omitted, the backend resolves it from the job environment metadata.",
    )
    composer_dags_bucket: Optional[str] = Field(
        default=None,
        description="GCS DAGs bucket path (e.g. gs://my-bucket/dags). When omitted, the backend resolves it from runtime/platform metadata.",
    )


class DagGenerateResponse(BaseModel):
    """Response from POST /api/v1/batch/dags/generate."""
    ok: bool
    dag_ids: list[str]
    files_written: list[str]
    job_count: int
    dry_run: bool
    deployed: bool = False
    errors: list[str] = Field(default_factory=list)


class DagFileEntry(BaseModel):
    filename: str
    path: str
    chunk: Optional[int] = None
    table_count: Optional[int] = None
    size_bytes: int
    created_at: datetime
    deployed: bool = False
    deployed_at: Optional[datetime] = None


class DagFilesResponse(BaseModel):
    job_id: str
    dag_id_prefix: str
    files: list[DagFileEntry]
    total_files: int
    total_tables: int

# ---------------------------------------------------------------------------
# Data Quality Check Models
# ---------------------------------------------------------------------------

class DQRuleMapping(BaseModel):
    pipeline_id: Optional[str] = None
    table_config_id: Optional[str] = None
    dataset_id: Optional[str] = None

    rule_id: str
    column_name: Optional[str] = None   # <-- FIX
    config: Dict = {}


class CreateDQMappingsRequest(BaseModel):
    mappings: List[DQRuleMapping]
    


class UpdateDQRuleMappingRequest(BaseModel):
    config: Optional[Dict[str, Any]] = None
    enabled: Optional[bool] = None


class UpdateDQRuleMappingResponse(BaseModel):
    mapping_id: str
    rule_code: str
    column_name: Optional[str]
    config: Dict[str, Any]
    enabled: bool
    

class DeleteDQRuleMappingResponse(BaseModel):
    deleted: bool
    mapping_id: str

class DQMappingItem(BaseModel):
    mapping_id:     str
    rule_id:        str
    rule_code:      str              #rule_type from dq_rule_catalog
    rule_name:      str
    column_name:    Optional[str] = None
    config:         Dict[str, Any] = Field(default_factory=dict)
    enabled:        bool
    inherited:      bool = False
    inherited_from: Optional[str] = None   #"target_project.target_dataset"


class DQMappingsResponse(BaseModel):
    mappings: list[DQMappingItem]
# ---------------------------------------------------------------------------
# Batch table conflicts models
# ---------------------------------------------------------------------------

class ConflictEntry(BaseModel):
    source_schema: str
    source_table: str
    existing_job_id: str
    existing_dag_id_prefix: Optional[str] = None
    existing_schedule: str


class TableConflictsResponse(BaseModel):
    conflicts: list[ConflictEntry]


# ---------------------------------------------------------------------------
# Batch job edit models
# ---------------------------------------------------------------------------

class TableConfigUpdate(BaseModel):
    table_config_id: str
    scd_type: Optional[str] = None
    merge_key: Optional[str] = None
    incremental_column: Optional[str] = None
    incremental_bq_aggr: Optional[str] = None
    incremental_default: Optional[str] = None
    filter_condition: Optional[str] = None
    expected_data_size: Optional[str] = Field(default=None, pattern="^(small|large)$")
    num_workers_override: Optional[int] = None
    machine_type_override: Optional[str] = None
    load_type: Optional[str] = None
    schedule: Optional[str] = None   # per-table cron override
    target_project: Optional[str] = None
    target_dataset: Optional[str] = None
    target_table: Optional[str] = None
    target_staging_dataset: Optional[str] = None
    target_staging_table: Optional[str] = None


class BatchJobUpdateRequest(BaseModel):
    # Non-grouping-key job-level fields
    machine_type: Optional[str] = None
    num_workers: Optional[int] = None
    max_workers: Optional[int] = None
    small_table_threshold_bytes: Optional[int] = None
    auto_downgrade_enabled: Optional[bool] = None
    # Job-level default schedule (does not migrate tables — tables keep per-table overrides)
    new_schedule: Optional[str] = None
    # Infrastructure changes — trigger pipeline re-evaluation
    new_service_account: Optional[str] = None
    new_dataflow_region: Optional[str] = None
    # Table-level config updates (load_type and schedule are per-table now)
    table_updates: Optional[list[TableConfigUpdate]] = None
    # DAG deployment overrides (fall back to env vars when omitted)
    gcp_project_id: Optional[str] = None
    composer_dags_bucket: Optional[str] = None


class BatchJobUpdateResponse(BaseModel):
    job_id: str
    updated_fields: list[str]
    migrated_job_id: Optional[str] = None
    tables_migrated: int = 0
    tables_skipped_no_change: int = 0
    tables_config_updated: int = 0
    archived_job_ids: list[str] = []
    dags_regenerated: list[str] = []
    dags_deployed: bool = False


class BatchTableConfigPatchRequest(BaseModel):
    """Patch individual fields on a single batch_table_config row."""
    scd_type: Optional[str] = None
    merge_key: Optional[str] = None
    incremental_column: Optional[str] = None
    incremental_bq_aggr: Optional[str] = None
    incremental_default: Optional[str] = None
    filter_condition: Optional[str] = None
    source_query_override: Optional[str] = None
    expected_data_size: Optional[str] = Field(default=None, pattern="^(small|large)$")
    num_workers_override: Optional[int] = None
    machine_type_override: Optional[str] = None
    load_type: Optional[str] = None
    schedule: Optional[str] = None   # per-table cron override (NULL = inherit job default)
    target_project: Optional[str] = None
    target_dataset: Optional[str] = None
    target_table: Optional[str] = None
    target_staging_dataset: Optional[str] = None
    target_staging_table: Optional[str] = None
    # DAG deployment overrides
    gcp_project_id: Optional[str] = None
    composer_dags_bucket: Optional[str] = None

    @model_validator(mode="after")
    def _validate_optional_target_fields(self) -> "BatchTableConfigPatchRequest":
        for field_name in ("target_project", "target_dataset", "target_table", "target_staging_dataset"):
            value = getattr(self, field_name)
            if value is not None:
                setattr(self, field_name, _required_nonblank(value, field_name))
        if self.target_staging_table is not None:
            self.target_staging_table = self.target_staging_table.strip() or None
        return self


class BatchTableConfigPatchResponse(BaseModel):
    table_config_id: str
    job_id: str
    updated_fields: list[str]
    dags_regenerated: list[str] = []
    dags_deployed: bool = False


class BatchColumnConfigsRefreshRequest(BaseModel):
    """Replace the full column list for a batch_table_config.

    Columns in the request are upserted; any previously-active columns whose
    names are absent from this list are deactivated (is_active = FALSE).
    """
    columns: list[BatchColumnConfigItem]
    # DAG deployment overrides
    gcp_project_id: Optional[str] = None
    composer_dags_bucket: Optional[str] = None


class BatchColumnConfigsRefreshResponse(BaseModel):
    table_config_id: str
    job_id: str
    upserted_columns: int = 0
    deactivated_columns: int = 0
    dags_regenerated: list[str] = []
    dags_deployed: bool = False


# ---------------------------------------------------------------------------
# Batch connection column listing models
# ---------------------------------------------------------------------------

class ColumnEntry(BaseModel):
    column_name: str
    source_type: str
    bq_type: str
    cast_expr: Optional[str] = None
    is_primary_key: bool = False
    is_nullable: bool = True
    ordinal_position: int


class BatchConnectionColumnsResponse(BaseModel):
    batch_connector_id: str
    source_schema: str
    source_table: str
    columns: list[ColumnEntry]


class BatchTableConfigColumnsResponse(BaseModel):
    table_config_id: str
    connection_id: str
    source_schema: str
    source_table: str
    columns: list[ColumnEntry]


# ---------------------------------------------------------------------------
# Pipeline update (edit) models
# ---------------------------------------------------------------------------

class SinkUpdateItem(BaseModel):
    sink_type: str
    enabled: bool
    order_index: int = 0
    transformations: Optional[Dict[str, Any]] = None
    project_id: Optional[str] = None
    topic: Optional[str] = None
    dataset_id: Optional[str] = None
    table_id: Optional[str] = None


class PipelineUpdateRequest(BaseModel):
    # pipelines table
    state: Optional[str] = None
    runtime_mode: Optional[str] = None
    # streaming_connectors (source)
    sqs_queue_url: Optional[str] = None
    aws_region: Optional[str] = None
    sqs_batch_size: Optional[int] = None
    sqs_wait_time_seconds: Optional[int] = None
    sqs_visibility_timeout: Optional[int] = None
    # streaming_pipeline_schedule
    scheduler_cron: Optional[str] = None
    schedule_minutes: Optional[int] = None
    function_timeout_seconds: Optional[int] = None
    phase_a_seconds: Optional[int] = None
    phase_c_seconds: Optional[int] = None
    instance_check_interval_seconds: Optional[int] = None
    pending_batch_size: Optional[int] = None
    # streaming_pipeline_policy
    event_id_path: Optional[List[str] | str] = None
    dedupe_id_path: Optional[List[str] | str] = None   # legacy alias for event_id_path
    event_time_path: Optional[str] = None
    dedupe_window_seconds: Optional[int] = None
    generate_event_id: Optional[bool] = None
    event_id_strategy: Optional[str] = None
    # streaming_pipeline_scaling_policy
    enable_pubsub: Optional[bool] = None
    backlog_threshold: Optional[int] = None
    lag_seconds_threshold: Optional[int] = None
    error_rate_threshold: Optional[float] = None
    throughput_threshold_eps: Optional[int] = None
    evaluation_window_seconds: Optional[int] = None
    worker_machine_type: Optional[str] = None
    min_workers: Optional[int] = None
    max_workers: Optional[int] = None
    # streaming_pipeline_runtime edit-time metadata. Resolved cloud resources are still owned by redeploy.
    dataflow_template_gcs_path: Optional[str] = None
    # Contract link only. Contract creation/update is handled outside pipeline patch.
    contract_id: Optional[str] = None
    contract_service_name: Optional[str] = None
    # streaming_pipeline_sinks
    sinks: Optional[list[SinkUpdateItem]] = None


class PipelineUpdateResponse(BaseModel):
    pipeline_id: str
    updated_tables: list[str]
    updated_at: datetime


# ---------------------------------------------------------------------------
# Environements models
# ---------------------------------------------------------------------------

class CreateEnvironmentRequest(BaseModel):
    name: str
    gcp_project_id: str
    region: str
    default_network: Optional[str] = None


class EnvironmentResponse(BaseModel):
    env_id: str
    name: str
    gcp_project_id: str
    region: str
    default_network: Optional[str] = None
    pipeline_count: int
    created_by: str
    created_at: datetime


class ListEnvironmentsResponse(BaseModel):
    environments: List[EnvironmentResponse]
    total: int


class ControlPlaneManifestConfigEntry(BaseModel):
    value: Any
    config_type: Optional[str] = None
    description: Optional[str] = None


class ControlPlaneDeploymentManifest(BaseModel):
    env_id: str
    gcp_project_id: str
    env_name: Optional[str] = None
    region: Optional[str] = None
    source: Dict[str, Any] = Field(default_factory=dict)
    terraform_entities: Dict[str, Any] = Field(default_factory=dict)
    terraform_outputs: Dict[str, Any] = Field(default_factory=dict)
    platform_config: Dict[str, Any] = Field(default_factory=dict)
    control_plane_runtime_config: Dict[str, Any] = Field(default_factory=dict)


class ControlPlaneManifestUploadResponse(BaseModel):
    env_id: str
    gcp_project_id: str
    manifest_path: str
    updated_at: datetime
    platform_config_keys: List[str] = Field(default_factory=list)
    control_plane_runtime_config_keys: List[str] = Field(default_factory=list)

# ===================================================================== 
# PIPELINE HEALTH DETAILS
# =====================================================================

# GET /api/v1/dashboard/summary
# ---------------------------------------------------------------------------

class DashboardPipelineCounts(BaseModel):
    total: int
    active: int
    paused: int
    failed_last_24h: int


class DashboardRunStats(BaseModel):
    total: int
    successful: int
    failed: int
    success_rate: float


class DashboardDQHealth(BaseModel):
    rules_evaluated_last_24h: int
    pass_rate_pct: float
    pipelines_with_failures: int


class DashboardSummaryResponse(BaseModel):
    environments: int
    pipelines: DashboardPipelineCounts
    runs_last_24h: DashboardRunStats
    dq: DashboardDQHealth
    cost_this_week_usd: float
    alerts_firing: int


# ---------------------------------------------------------------------------
# GET /api/v1/pipelines/{pipeline_id}/health
# ---------------------------------------------------------------------------

class PipelineHealthLastRun(BaseModel):
    run_id: str
    status: str
    started_at: Optional[datetime] = None
    duration_seconds: Optional[int] = None
    events_processed: Optional[int] = None


class PipelineHealthRunStats7d(BaseModel):
    total_runs: int
    success_rate: float
    avg_duration_seconds: Optional[float] = None


class PipelineHealthDQHealth7d(BaseModel):
    pass_rate_pct: Optional[float] = None
    last_run_status: Optional[str] = None


class PipelineHealthLastDeployed(BaseModel):
    deployment_id: str
    config_version: int
    triggered_by: Optional[str] = None
    deployed_at: Optional[datetime] = None


class PipelineHealthResponse(BaseModel):
    pipeline_id: str
    name: str
    state: str
    last_run: Optional[PipelineHealthLastRun] = None
    run_stats_7d: PipelineHealthRunStats7d
    dq_health_7d: PipelineHealthDQHealth7d
    alerts_firing: int
    last_deployed: Optional[PipelineHealthLastDeployed] = None


class OverallPipelineHealthResponse(BaseModel):
    count: int
    pipelines: list[PipelineHealthResponse] = Field(default_factory=list)


class SchemaRefreshResponse(BaseModel):
    table_config_id: str
    added: list[dict]
    removed: list[str]
    type_changed: list[dict]
    unchanged_count: int


class BatchTableConfigValidateRequest(BaseModel):
    load_type: str
    scd_type: Optional[str] = None
    merge_key: Optional[str] = None
    incremental_column: Optional[str] = None
    filter_condition: Optional[str] = None
    expected_data_size: Optional[str] = Field(default=None, pattern="^(small|large)$")
    columns: Optional[list[BatchColumnConfigItem]] = None


class BatchTableConfigValidateResponse(BaseModel):
    valid: bool
    warnings: list[str] = []


class DeployBQSPsRequest(BaseModel):
    target_project: str
    dq_dataset: str = "DataQuality"


class DeployBQSPsResponse(BaseModel):
    ok: bool
    sps_deployed: list[str]


# ---------------------------------------------------------------------------
# Batch destination models
# ---------------------------------------------------------------------------

class BatchDestinationRequest(BaseModel):
    env_id: str
    name: str
    destination_type: str = "BigQuery"
    target_project: Optional[str] = None
    target_region: Optional[str] = "asia-south1"
    use_source_schema_names: bool = True
    # Legacy/default fields remain optional. Actual per-schema target datasets
    # are stored on batch_table_config rows.
    target_dataset: Optional[str] = None
    target_staging_dataset: Optional[str] = None
    target_config: Dict[str, Any] = Field(default_factory=dict)
    created_by: str = "api"

    @model_validator(mode="after")
    def _normalize_destination_fields(self) -> "BatchDestinationRequest":
        destination_type = (self.destination_type or "BigQuery").strip() or "BigQuery"
        canonical_types = {
            "bigquery": "BigQuery",
            "snowflake": "Snowflake",
            "postgresql": "PostgreSQL",
            "postgres": "PostgreSQL",
            "s3": "S3",
        }
        self.destination_type = canonical_types.get(destination_type.lower(), destination_type)
        self.target_project = self.target_project.strip() if self.target_project else None
        self.target_region = (self.target_region or "asia-south1").strip() or "asia-south1"
        self.target_dataset = self.target_dataset.strip() if self.target_dataset else None
        self.target_staging_dataset = (
            self.target_staging_dataset.strip() if self.target_staging_dataset else None
        )
        self.target_config = dict(self.target_config or {})
        self.target_config["use_source_schema_names"] = self.use_source_schema_names

        if self.destination_type.lower() == "bigquery":
            if not self.target_project:
                raise ValueError("target_project is required for BigQuery destinations")
            if not self.target_staging_dataset and self.target_dataset:
                self.target_staging_dataset = f"{self.target_dataset}_stg"
        elif not self.target_dataset:
            raise ValueError("target_dataset is required for batch destinations")

        return self


class BatchDestinationResponse(BaseModel):
    destination_id: str
    env_id: str
    name: str
    destination_type: str = "BigQuery"
    target_project: Optional[str] = None
    target_region: Optional[str] = None
    use_source_schema_names: bool = True
    target_dataset: Optional[str] = None
    target_staging_dataset: Optional[str] = None
    target_config: Dict[str, Any] = Field(default_factory=dict)
    is_validated: bool
    status: str
    created_at: datetime
    already_exists: bool = False


class PlatformConfigItem(BaseModel):
    config_key: str
    config_value: Optional[str] = None
    config_type: str
    description: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class PlatformConfigListResponse(BaseModel):
    items: list[PlatformConfigItem]
    total: int


class PlatformConfigUpsertRequest(BaseModel):
    config_key: str
    config_value: Optional[str] = None
    config_type: str = "string"
    description: Optional[str] = None


class PlatformConfigUpsertResponse(PlatformConfigItem):
    created: bool = True


class PlatformConfigBulkUpsertRequest(BaseModel):
    items: List[PlatformConfigUpsertRequest]


class PlatformConfigBulkUpsertResponse(BaseModel):
    items: List[PlatformConfigUpsertResponse]
    total: int


class PlatformConfigDeleteResponse(BaseModel):
    config_key: str
    deleted: bool


class ControlPlaneRuntimeConfigItem(BaseModel):
    config_key: str
    config_value: str
    description: Optional[str] = None
    created_at: datetime
    updated_at: datetime


class ControlPlaneRuntimeConfigListResponse(BaseModel):
    items: List[ControlPlaneRuntimeConfigItem]
    total: int


class ControlPlaneRuntimeConfigUpsertRequest(BaseModel):
    config_key: str
    config_value: str
    description: Optional[str] = None


class ControlPlaneRuntimeConfigBulkUpsertRequest(BaseModel):
    items: List[ControlPlaneRuntimeConfigUpsertRequest]


class ControlPlaneRuntimeConfigBulkUpsertResponse(BaseModel):
    items: List[ControlPlaneRuntimeConfigItem]
    total: int


# ---------------------------------------------------------------------------
# Streaming source models (standalone; not tied to a pipeline)
# ---------------------------------------------------------------------------

class StreamingSourceRequest(BaseModel):
    env_id: str
    name: str
    source_type: str                        # currently "aws_sqs" only
    queue_url: str                          # SQS queue URL
    aws_region: str
    auth_method: str = "oidc"              # "oidc" | "access_key"
    aws_oidc_role_arn: Optional[str] = None
    aws_access_key_secret_id: Optional[str] = None
    aws_secret_key_secret_id: Optional[str] = None
    created_by: str = "api"
    is_validated: bool = False


class StreamingSourceResponse(BaseModel):
    connector_id: str
    name: str
    source_type: str
    queue_url: str
    aws_region: str
    auth_method: str
    aws_oidc_role_arn: Optional[str] = None
    is_validated: bool
    status: str
    created_at: datetime
    already_exists: bool = False


# ---------------------------------------------------------------------------
# Streaming destination models (standalone; not tied to a pipeline)
# ---------------------------------------------------------------------------

class StreamingDestinationRequest(BaseModel):
    env_id: str
    name: str
    destination_type: str                   # "pubsub" | "bigquery"
    transformations: Dict[str, Any] = Field(default_factory=dict)
    # Pub/Sub fields
    topic: Optional[str] = None
    project_id: Optional[str] = None
    # BigQuery fields
    target_project: Optional[str] = None
    target_dataset: Optional[str] = None
    target_table: Optional[str] = None
    created_by: str = "api"
    is_validated: bool = False


class StreamingDestinationResponse(BaseModel):
    connector_id: str
    name: str
    destination_type: str
    config: dict
    is_validated: bool
    status: str
    created_at: datetime
    already_exists: bool = False


class StreamingPipelineSinkRequest(StreamingDestinationRequest):
    pipeline_id: str
    enabled: bool = True
    order_index: int = 0


class StreamingPipelineSinkResponse(StreamingDestinationResponse):
    pipeline_id: str
    sink_id: str
    sink_type: str
    transformations: Dict[str, Any] = Field(default_factory=dict)
    enabled: bool
    order_index: int = 0


class StreamingPipelineDraftSink(BaseModel):
    destination_type: str
    connector_id: Optional[str] = None
    name: Optional[str] = None
    transformations: Dict[str, Any] = Field(default_factory=dict)
    project_id: Optional[str] = None
    topic: Optional[str] = None
    target_project: Optional[str] = None
    target_dataset: Optional[str] = None
    target_table: Optional[str] = None
    enabled: bool = True
    is_validated: bool = False
    order_index: int = 0
    routing_field: Optional[str] = None      # ← add
    routing_value: Optional[str] = None      # ← add
    apply_flattening: Optional[bool] = None  # ← add



class StreamingPipelineDraftRequest(BaseModel):
    env_id: str
    source_connector_id: str
    pipeline_name: Optional[str] = None
    runtime_mode: str = "cloud_function"
    sinks: List[StreamingPipelineDraftSink]
    created_by: str = "ui"


class StreamingPipelineDraftResponse(BaseModel):
    pipeline_id: str
    already_exists: bool = False
    message: Optional[str] = None
    sink_ids: List[str] = Field(default_factory=list)
    sink_connector_ids: List[str] = Field(default_factory=list)
    pipeline_name: Optional[str] = None


class RbacPermissionItem(BaseModel):
    role: str
    capability: str
    scopes: List[str] = Field(default_factory=list)


class RbacPermissionsUpsertRequest(BaseModel):
    permissions: Optional[List[RbacPermissionItem]] = None


class RbacCapabilitiesResponse(BaseModel):
    capabilities: List[str]


class RbacRolesCapabilitiesResponse(BaseModel):
    roles: Dict[str, List[str]]


class RbacMyCapabilitiesResponse(BaseModel):
    role: str
    capabilities: List[str]



class PipelineRunCreateRequest(BaseModel):
    instance_id: str
    runtime_type: str
    status: str
    events_processed: Optional[int] = 0
    failures: Optional[int] = 0
    log_path: Optional[str] = None
    started_at: datetime
    ended_at: datetime
    duration_seconds: Optional[int] = 0
    triggered_by: Optional[str] = "system"
    cpu_seconds: Optional[float] = 0.0
    memory_gb_seconds: Optional[float] = 0.0
    egress_bytes: Optional[int] = 0
    api_calls: Optional[Dict[str, int]] = {}
    estimated_cost_usd: Optional[float] = 0.0


class PipelineRunCreateResponse(BaseModel):
    run_id: str
    recorded: bool

class MetricsTimeseries(BaseModel):
    ts:                    str
    runs:                  int
    events_processed:      int
    success_rate:          float
    avg_duration_seconds:  Optional[float] = None
    cost_usd:              Optional[float] = None


class MetricsSummary(BaseModel):
    total_runs:              int
    successful_runs:         int
    failed_runs:             int
    success_rate:            float
    total_events_processed:  int
    avg_duration_seconds:    Optional[float] = None
    p95_duration_seconds:    Optional[float] = None
    total_cost_usd:          Optional[float] = None


class PipelineMetricsResponse(BaseModel):
    pipeline_id: str
    period:      str
    summary:     MetricsSummary
    timeseries:  list[MetricsTimeseries]

class CostActuals(BaseModel):
    total_cost_usd: float
    total_runs: int
    avg_cost_per_run_usd: float
    max_cost_per_run_usd: Optional[float] = None
    # batch only — streaming has cpu_seconds not cpu_hours, no shuffle
    total_cpu_hours: Optional[float] = None
    total_shuffle_gb: Optional[float] = None


class CostPrediction(BaseModel):
    next_run_est_cost_usd: float
    confidence: str            # high | medium | low
    based_on_runs: int
    model: str                 # always "historical_avg"
    note: str                  # describes machine + workers used


class CostTimeseriesEntry(BaseModel):
    date: str                  # "2026-03-01"
    cost_usd: float
    # batch only
    cpu_hours: Optional[float] = None
    shuffle_gb: Optional[float] = None


class PipelineCostResponse(BaseModel):
    pipeline_id: str
    pipeline_type: str         # streaming | batch
    period: str                # 7d | 30d | 90d
    actuals: CostActuals
    prediction: Optional[CostPrediction] = None   # batch only
    timeseries: list[CostTimeseriesEntry]

# Google Sheets connection models

class GoogleSheetsConnectionRequest(BaseModel):
    """Request to create/validate a Google Sheets connection."""
    name: str = Field(..., description="Connection name (e.g., 'Sales Data')")
    spreadsheet_id: str = Field(..., description="Google Sheets ID (raw ID or full URL)")
    description: Optional[str] = None    


class GoogleSheetsConnectionResponse(BaseModel):
    connection_id: str
    name: str
    spreadsheet_id: str
    status: str
    is_validated: bool
    created_at: datetime
    notes: Optional[str] = None  # ✨ NEW: Tell user about auto-sharing status


class GoogleSheetsConnectionQuickRequest(BaseModel):
    env_id: str
    name: str
    spreadsheet_url: str
    destination_id: str
    sheet_name: str | None = None     
    target_project: str
    target_dataset: str | None = None 
    target_table: str | None = None    
    job_id: str | None = None
    created_by: str = "api"

class GoogleSheetsDiscoverSheetsResponse(BaseModel):
    """Response from discovering sheets in a spreadsheet."""
    spreadsheet_id: str
    sheets: List[Dict[str, Any]] = Field(
        ...,
        description="List of sheets with metadata",
        example=[
            {
                "sheet_name": "Sheet1",
                "sheet_id": 0,
                "row_count": 1000,
                "column_count": 10,
            },
            {
                "sheet_name": "Sales Data",
                "sheet_id": 123,
                "row_count": 5000,
                "column_count": 15,
            },
        ],
    )
    named_ranges: List[Dict[str, Any]] = Field(
        default=[],
        description="List of named ranges in the spreadsheet",
        example=[
            {"name": "sales_range", "a1_notation": "Sheet1!A1:Z100"},
        ],
    )
 


class GoogleSheetsDiscoverColumnsRequest(BaseModel):
    connection_id: str
    sheet_name: str
    cell_range: str | None = None
    header_row_offset: int = 0

class GoogleSheetsDiscoverColumnsResponse(BaseModel):
    """Response from discovering columns in a sheet."""
    header_row_offset: int = Field(
        ...,
        description="Row index of the header (0-indexed)",
    )
    header_row_detected: bool = Field(
        ...,
        description="Whether header was auto-detected or manually specified",
    )
    header_row_confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description="Confidence score for auto-detected header (0.0-1.0)",
    )
    columns: List[Dict[str, Any]] = Field(
        ...,
        description="List of discovered columns",
        example=[
            {
                "bq_column": "order_id",
                "suggested_bq_type": "INT64",
                "source_name": "Order ID",
                "column_index": 0,
            },
            {
                "bq_column": "customer_email",
                "suggested_bq_type": "STRING",
                "source_name": "Customer Email",
                "column_index": 1,
            },
            {
                "bq_column": "created_at",
                "suggested_bq_type": "TIMESTAMP",
                "source_name": "Created At",
                "column_index": 2,
            },
        ],
    )
 

class GoogleSheetsColumnConfigItem(BaseModel):
    column_name: str
    target_data_type: str = "STRING"
    include: bool = True
    column_order: int


class GoogleSheetsTableConfigRequest(BaseModel):
    """Request to save a table config (sheet + columns)."""
    sheet_name: str = Field(..., description="Sheet tab name")
    cell_range: Optional[str] = Field(
        default=None,
        description="Cell range to read (e.g. A1:Z1000). Defaults to full sheet if None.",
    )
    header_row_offset: int = Field(
        default=0,
        description="Row number of header (0-indexed)",
    )
    load_type: str = Field(
        default="FULL_LOAD",
        description="FULL_LOAD or INCREMENTAL",
    )
    incremental_column: Optional[str] = Field(
        default=None,
        description="Column name for watermark (required if load_type=INCREMENTAL)",
    )
    target_project: str = Field(
        default="atg-event-streaming-platform",
        description="GCP project ID for BQ target",
    )
    target_dataset: str = Field(..., description="BQ dataset name")
    target_table: str = Field(..., description="BQ table name")
    target_staging_dataset: Optional[str] = Field(
        default=None,
        description="Staging dataset name. Defaults to 'work' if not provided.",
    )
    columns: List[GoogleSheetsColumnConfigItem] = Field(
        ...,
        description="Column list to include/exclude",
    )


class GoogleSheetsTableConfigResponse(BaseModel):
    """Response after saving table config."""
    table_config_id: str
    connection_id: str
    sheet_name: str
    header_row_offset: int
    load_type: str
    incremental_column: Optional[str]
    target_dataset: str
    target_table: str
    columns: List[GoogleSheetsColumnConfigItem]
    created_at: datetime
 

class GoogleSheetsColumnToggleRequest(BaseModel):
    """Request to toggle a column's include flag."""
    include: bool = Field(..., description="Include this column in extraction?")

class GoogleSheetsExtractRequest(BaseModel):
    """Request to extract data from a sheet."""
    table_config_id: str = Field(..., description="Which table config to extract")
    load_type: Optional[str] = Field(
        default=None,
        description="Override load_type (FULL_LOAD or INCREMENTAL). If not set, uses config's load_type",
    )
 
 
class GoogleSheetsExtractResponse(BaseModel):
    """Response from extraction."""
    connection_id: str
    table_config_id: str
    status: str
    rows_extracted: int
    bytes_written: int
    message: Optional[str] = None
 

 
class GoogleSheetsQuickExtractResponse(BaseModel):
    """Response from quick-extract."""
    connection_id: str
    table_config_id: str
    status: str
    discovered_columns: int
    included_columns: int
    rows_extracted: int
    bytes_written: int
    message: Optional[str] = None
 
# ---------------------------------------------------------------------------
# Google Drive connection models
# ---------------------------------------------------------------------------

class GoogleDriveConnectionRequest(BaseModel):
    env_id: str
    name: str
    folder_url: str
    destination_id: str
    parent_bq_dataset: str
    header_row_offset: int = 0
    auto_extract: bool = False
    created_by: str = "api"


class GoogleDriveConnectionResponse(BaseModel):
    connection_id: str
    env_id: str
    name: str
    db_type: str
    folder_id: str
    folder_url: str | None = None
    secret_ref: str | None = None
    destination_id: str | None = None
    destination_name: str | None = None
    target_project: str | None = None
    parent_bq_dataset: str | None = None
    status: str
    is_validated: bool
    created_at: datetime
    created: bool = True


class GoogleDriveDiscoverFolderResponse(BaseModel):
    connection_id: str
    folder_id: str
    parent_bq_dataset: str
    tables_to_create: int
    incompatible_files: List[str]
    mapping: List[Dict[str, Any]]


class GoogleDriveFileRegistryItem(BaseModel):
    file_registry_id: str
    connection_id: str
    drive_file_id: str
    file_name: str
    file_type: str
    drive_parent_type: str
    bq_dataset: str | None = None
    bq_table: str | None = None
    sheet_name: str | None = None
    header_row_offset: int
    display_name: str
    include: bool
    last_row_count: int | None = None
    last_bytes_written: int | None = None
    last_extracted_at: datetime | None = None
    first_seen_at: datetime


class GoogleDriveFileRegistryResponse(BaseModel):
    connection_id: str
    files: List[GoogleDriveFileRegistryItem]
    total: int


class GoogleDriveFileToggleRequest(BaseModel):
    include: bool


class GoogleDriveExtractResponse(BaseModel):
    connection_id: str
    status: str
    tables_loaded: int
    tables_failed: int
    total_rows: int
    total_bytes: int
    loaded: List[str]
    failed: List[Dict[str, Any]]
    message: str

class GoogleDriveFileDestinationPatchRequest(BaseModel):
    target_project: str | None = None
    target_dataset: str | None = None
    target_table:   str | None = None
    include:        bool | None = None  # optional — can toggle + set destination in one call



# ─────────────────────────────────────────────────────────────────────────
# Batch Job Configuration (for future DAG generation)
# ─────────────────────────────────────────────────────────────────────────
 
class BatchJobConfigRequest(BaseModel):
    """Request to create a batch job for scheduling."""
    name: str
    job_type: str = Field(
        default="batch",
        description="'batch' (RDS), 'sheets', or 'drive'",
    )
    schedule_interval: str = Field(
        default="0 2 * * *",
        description="Cron expression for scheduling",
    )
 
 
class BatchJobConfigResponse(BaseModel):
    """Response after creating a batch job."""
    job_id: str
    name: str
    job_type: str
    schedule_interval: str
    status: str
    created_at: datetime
 
 
# ─────────────────────────────────────────────────────────────────────────
# Error Response
# ─────────────────────────────────────────────────────────────────────────
 
class ErrorResponse(BaseModel):
    """Standard error response."""
    status: str = "error"
    code: str
    message: str
    details: Optional[Dict[str, Any]] = None
