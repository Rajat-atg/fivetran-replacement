# Route → required capability mapping
# Method is included to distinguish read vs write on same path
# 
# CAPABILITY NAMING CONVENTION:
# - <resource>.read   → GET operations (list, detail, view)
# - <resource>.write  → POST, PUT, PATCH, DELETE operations (create, update, delete)
# - <resource>.execute → Special operations like trigger, deploy, destroy
#
# UNMAPPED ROUTES: Routes not in this map are UNRESTRICTED (allow by default)
# Add routes here to enforce RBAC protection

ROUTE_PERMISSION_MAP: dict[tuple[str, str], str] = {
    # ═══════════════════════════════════════════════════════════════════════
    # AUTHENTICATION & USER MANAGEMENT
    # ═══════════════════════════════════════════════════════════════════════
    # Auth routes are typically whitelisted in _AUTH_WHITELIST, but can be added here if needed
    # ("POST",   "/api/v1/auth/signup"):                    "auth.write",
    # ("POST",   "/api/v1/auth/login"):                     "auth.write",
    # ("POST",   "/api/v1/auth/oauth/google"):              "auth.write",
    # ("POST",   "/api/v1/auth/oauth/okta"):                "auth.write",
    # ("GET",    "/api/v1/auth/okta/login"):                "auth.read",
    # ("GET",    "/api/v1/auth/okta/callback"):             "auth.read",

    # ═══════════════════════════════════════════════════════════════════════
    # ENVIRONMENTS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/environments"):                     "env.read",
    ("POST",   "/api/v1/environments"):                     "env.write",
    ("POST",   "/api/v1/environments/ensure-current"):      "env.write",

    # ═══════════════════════════════════════════════════════════════════════
    # PIPELINES (Streaming & Batch)
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/pipelines"):                        "pipeline.read",
    ("GET",    "/api/v1/pipelines/{pipeline_id}"):          "pipeline.read",
    ("PATCH",  "/api/v1/pipelines/{pipeline_id}/runtime"):  "pipeline.execute",
    ("POST",   "/api/v1/pipelines/{pipeline_id}/destroy"):  "pipeline.write",
    
    # Pipeline Runs
    ("GET",    "/api/v1/pipelines/{pipeline_id}/runs"):     "pipeline.read",
    ("GET",    "/api/v1/pipelines/{pipeline_id}/runs/{run_id}"): "pipeline.read",
    ("POST",   "/api/v1/pipelines/{pipeline_id}/runs"):     "pipeline.execute",
    
    # Pipeline Health & Metrics
    ("GET",    "/api/v1/pipelines/health"):                 "pipeline.read",
    ("GET",    "/api/v1/pipelines/{pipeline_id}/health"):   "pipeline.read",
    ("GET",    "/api/v1/pipelines/{pipeline_id}/metrics"):  "pipeline.read",
    ("GET",    "/api/v1/pipelines/{pipeline_id}/cost"):     "pipeline.read",
    
    # Pipeline Alerts
    ("GET",    "/api/v1/pipelines/{pipeline_id}/alerts"):   "alerts.read",
    ("PUT",    "/api/v1/pipelines/{pipeline_id}/alerts"):   "alerts.write",

    # ═══════════════════════════════════════════════════════════════════════
    # DEPLOYMENTS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/deployments"):                      "deployment.read",
    ("POST",   "/api/v1/deployments"):                      "deployment.write",
    ("GET",    "/api/v1/deployments/stats"):                "deployment.read",
    ("GET",    "/api/v1/deployments/{deployment_id}"):      "deployment.read",
    ("POST",   "/api/v1/deployments/{deployment_id}/status"): "deployment.write",
    ("POST",   "/api/v1/deployments/{deployment_id}/rollback"): "deployment.write",
    ("POST",   "/api/v1/deployments/insert"):               "deployment.write",
    ("GET",    "/api/v1/streaming/contracts/catalog"):      "pipeline.read",
    ("GET",    "/api/v1/streaming/contracts/catalog/{service_name}"): "pipeline.read",
    ("GET",    "/api/v1/streaming/pipelines/{pipeline_id}/contract"): "pipeline.read",
    ("POST",   "/api/v1/streaming/pipelines/{pipeline_id}/dedupe-policy"): "pipeline.write",
    ("GET",    "/api/v1/streaming/dashboard"):             "pipeline.read",
    ("POST",   "/api/v1/streaming/sources"):                "pipeline.write",
    ("GET",    "/api/v1/streaming/sources"):                "pipeline.read",
    ("POST",   "/api/v1/streaming/destinations"):           "pipeline.write",
    ("GET",    "/api/v1/streaming/destinations"):           "pipeline.read",
    ("POST",   "/api/v1/streaming/sinks"):                  "pipeline.write",
    ("POST",   "/api/v1/streaming/pipeline-sinks"):         "pipeline.write",
    ("POST",   "/api/v1/streaming/connectors/validate"):    "validation.execute",
    ("POST",   "/api/v1/streaming/connectors/{connector_id}/validate"): "validation.execute",
    ("GET",    "/api/v1/connectors/{connector_id}"):           "pipeline.read",
    ("PUT",    "/api/v1/connectors/{connector_id}"):           "pipeline.write",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - CONNECTIONS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/batch/connections"):                "batch.read",
    ("POST",   "/api/v1/batch/connections"):                "batch.write",
    ("DELETE", "/api/v1/batch/connections/{connection_id}"): "batch.write",
    ("PATCH",  "/api/v1/batch/connections/{connection_id}/destination"): "batch.write",
    ("POST",   "/api/v1/batch/connections/{connection_id}/validate"): "batch.read",
    ("POST",   "/api/v1/batch/connections/{connection_id}/trigger"): "batch.execute",
    
    # Connection Tables & Columns
    ("GET",    "/api/v1/batch/connections/{connection_id}/tables"): "batch.read",
    ("GET",    "/api/v1/batch/connections/{connection_id}/tables/{table}/columns"): "batch.read",
    ("POST",   "/api/v1/batch/connections/{connection_id}/tables/conflicts"): "batch.read",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - DESTINATIONS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/batch/destinations"):               "batch.read",
    ("POST",   "/api/v1/batch/destinations"):               "batch.write",
    ("GET",    "/api/v1/batch/destinations/{destination_id}"): "batch.read",
    ("PATCH",  "/api/v1/batch/destinations/{destination_id}"): "batch.write",
    ("POST",   "/api/v1/batch/destinations/{destination_id}/validate"): "batch.read",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - JUMP HOSTS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/batch/jump-hosts"):                 "batch.read",
    ("POST",   "/api/v1/batch/jump-hosts"):                 "batch.write",
    ("GET",    "/api/v1/batch/jump-hosts/options"):         "batch.read",
    ("GET",    "/api/v1/batch/jump-hosts/{jump_host_id}"):  "batch.read",
    ("POST",   "/api/v1/batch/jump-hosts/ensure-managed"):  "batch.write",
    ("POST",   "/api/v1/batch/jump-hosts/{jump_host_id}/validate"): "batch.read",
    ("POST",   "/api/v1/batch/jump-hosts/{jump_host_id}/repair"): "batch.write",
    ("POST",   "/api/v1/batch/jump-hosts/{jump_host_id}/provision"): "batch.write",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - JOBS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/batch/jobs/{job_id}"):              "batch.read",
    ("GET",    "/api/v1/batch/jobs/{job_id}/tables"):       "batch.read",
    ("POST",   "/api/v1/batch/jobs"):                       "batch.write",
    ("PATCH",  "/api/v1/batch/jobs/{job_id}"):              "batch.write",
    ("POST",   "/api/v1/batch/jobs/{job_id}/finalize"):     "batch.write",
    ("PUT",    "/api/v1/batch/jobs/{job_id}/tables"):       "batch.write",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - TABLE CONFIGS
    # ═══════════════════════════════════════════════════════════════════════
    ("POST",   "/api/v1/batch/table-configs"):              "batch.write",
    ("PATCH",  "/api/v1/batch/table-configs/{table_config_id}"): "batch.write",
    ("GET",    "/api/v1/batch/table-configs/{table_config_id}/columns"): "batch.read",
    ("POST",   "/api/v1/batch/table-configs/{table_config_id}/columns"): "batch.write",
    ("POST",   "/api/v1/batch/table-configs/columns"):      "batch.write",
    ("POST",   "/api/v1/batch/table-configs/{table_config_id}/refresh-schema"): "batch.write",
    ("POST",   "/api/v1/batch/table-configs/{table_config_id}/trigger"): "batch.execute",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - COLUMN CONFIGS
    # ═══════════════════════════════════════════════════════════════════════
    ("PATCH",  "/api/v1/batch/column-configs/{table_config_id}"): "batch.write",
    ("POST",   "/api/v1/batch/columns/parse-ddl"):          "batch.read",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - DAGS
    # ═══════════════════════════════════════════════════════════════════════
    ("POST",   "/api/v1/batch/dags/generate"):              "batch.write",

    # ═══════════════════════════════════════════════════════════════════════
    # BATCH - DASHBOARD
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/batch/dashboard"):                  "batch.read",

    # ═══════════════════════════════════════════════════════════════════════
    # DATA QUALITY (DQ)
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/dq/rules"):                         "dq.read",
    ("GET",    "/api/v1/dq/mappings"):                      "dq.read",
    ("GET",    "/api/v1/dq/mappings/{mapping_id}"):         "dq.read",
    ("POST",   "/api/v1/dq/mappings"):                      "dq.write",
    ("PUT",    "/api/v1/dq/mappings/{mapping_id}"):         "dq.write",
    ("DELETE", "/api/v1/dq/mappings/{mapping_id}"):         "dq.write",
    ("GET",    "/api/v1/dq/results"):                       "dq.read",
    ("GET",    "/api/v1/dq/runs"):                          "dq.read",
    ("POST",   "/api/v1/dq/runs"):                          "dq.execute",

    # ═══════════════════════════════════════════════════════════════════════
    # PLATFORM CONFIGURATION
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/platform-config"):                  "platform.read",
    ("GET",    "/api/v1/platform-config/{config_key}"):     "platform.read",
    ("POST",   "/api/v1/platform-config"):                  "platform.write",
    ("POST",   "/api/v1/platform-config/bulk"):             "platform.write",
    ("DELETE", "/api/v1/platform-config/{config_key}"):     "platform.write",
    ("POST",   "/api/v1/control-plane/manifests"):          "platform.write",
    ("GET",    "/api/v1/control-plane/manifests/current"):  "platform.read",
    ("GET",    "/api/v1/control-plane/runtime-config"):     "platform.read",
    ("POST",   "/api/v1/control-plane/runtime-config/bulk"): "platform.write",
    ("GET",    "/api/v1/rbac/capabilities"):                "platform.read",
    ("GET",    "/api/v1/rbac/roles"):                       "platform.read",
    ("GET",    "/api/v1/rbac/me/capabilities"):             "platform.read",
    ("POST",   "/api/v1/rbac/permissions"):                 "platform.write",

    # ═══════════════════════════════════════════════════════════════════════
    # STORAGE & VALIDATION
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/storage/buckets"):                  "storage.read",
    ("POST",   "/api/v1/storage/buckets/ensure"):           "storage.write",
    
    ("POST",   "/api/v1/validate/source/sqs"):              "validation.execute",
    ("POST",   "/api/v1/validate/source/db"):               "validation.execute",
    ("POST",   "/api/v1/validate/sinks"):                   "validation.execute",
    ("POST",   "/api/v1/validate/batch/table-config"):      "validation.execute",

    # ═══════════════════════════════════════════════════════════════════════
    # SCHEMA MANAGEMENT
    # ═══════════════════════════════════════════════════════════════════════
    ("POST",   "/api/v1/schema/apply"):                     "schema.write",

    # ═══════════════════════════════════════════════════════════════════════
    # AUDIT LOGS
    # ═══════════════════════════════════════════════════════════════════════
    ("GET",    "/api/v1/audit-logs"):                       "audit.read",
}


# ═══════════════════════════════════════════════════════════════════════════
# CAPABILITY GROUPS - For easier role assignment
# ═══════════════════════════════════════════════════════════════════════════

CAPABILITY_GROUPS = {
    "pipeline_full": [
        "pipeline.read",
        "pipeline.write",
        "pipeline.execute",
    ],
    "batch_full": [
        "batch.read",
        "batch.write",
        "batch.execute",
    ],
    "dq_full": [
        "dq.read",
        "dq.write",
        "dq.execute",
    ],
    "alerts_full": [
        "alerts.read",
        "alerts.write",
    ],
    "deployment_full": [
        "deployment.read",
        "deployment.write",
    ],
    "platform_full": [
        "platform.read",
        "platform.write",
    ],
    "readonly_all": [
        "pipeline.read",
        "batch.read",
        "dq.read",
        "alerts.read",
        "deployment.read",
        "platform.read",
        "env.read",
        "storage.read",
        "audit.read",
    ],
}


# ═══════════════════════════════════════════════════════════════════════════
# HELPER FUNCTIONS
# ═══════════════════════════════════════════════════════════════════════════

def get_all_capabilities() -> set[str]:
    """Return all unique capabilities defined in the permission map."""
    return set(ROUTE_PERMISSION_MAP.values())


def get_routes_for_capability(capability: str) -> list[tuple[str, str]]:
    """Return all (method, path) tuples that require the given capability."""
    return [
        (method, path)
        for (method, path), cap in ROUTE_PERMISSION_MAP.items()
        if cap == capability
    ]


def expand_capability_groups(capabilities: list[str]) -> set[str]:
    """Expand capability group names into individual capabilities."""
    expanded = set()
    for cap in capabilities:
        if cap in CAPABILITY_GROUPS:
            expanded.update(CAPABILITY_GROUPS[cap])
        else:
            expanded.add(cap)
    return expanded
