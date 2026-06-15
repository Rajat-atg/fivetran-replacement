#!/usr/bin/env bash

if [ -z "${BASH_VERSION:-}" ]; then
  exec bash "$0" "$@"
fi

set -euo pipefail

# Cross-platform CRLF guard — Windows gcloud (Python binary run from Git Bash)
# can emit \r\n. Strip \r from all gcloud stdout so every string comparison works
# identically on macOS, Linux, WSL, and Git Bash.
gcloud() { command gcloud "$@" | tr -d '\r'; }

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="$ROOT_DIR/terraform"
VENV_DIR="$ROOT_DIR/ui/backend/.venv"
CONTROL_PLANE_WORKSPACE="control-plane"
PIPELINE_WORKSPACE="pipeline"
ALERTING_WORKSPACE="alerting"
CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID="sa-streaming-control-build"
ORCHESTRATOR_VPC_CONNECTOR_NAME="orc-default"
ORCHESTRATOR_SERVICE_NAME="streaming-orchestrator"
FRONTEND_SERVICE_NAME="streaming-ui"
BACKEND_ALLOWED_ORIGINS_FILE="$ROOT_DIR/ui/backend/app/config/allowed_origins.json"
PERMISSION_MATRIX_FILE="$ROOT_DIR/ui/backend/app/config/permission_matrix.json"
CONTROL_PLANE_MANIFESTS_DIR="$ROOT_DIR/ui/backend/app/state/control_plane_manifests"
CONTROL_PLANE_TFVARS_FILE="$TF_DIR/terraform.control-plane.auto.tfvars"  # $TF_DIR = $ROOT_DIR/terraform
ALERTING_TFVARS_FILE="$TF_DIR/terraform.alerting.tfvars"

# Alerting config — populated by prompt_alerting_config().
ALERTING_ENABLED="false"
ALERTING_FUNCTION_NAME=""
ALERTING_FROM_EMAIL=""
ALERTING_SMTP_HOST_SECRET_ID=""
ALERTING_SMTP_USER_SECRET_ID=""
ALERTING_SMTP_PASSWORD_SECRET_ID=""
ALERTING_SOURCE_ZIP_PATH=""

# Shared PostgreSQL — resolved by resolve_shared_db_config during prompt_common.
# SQL_USER_PASSWORD is intentionally left blank: Terraform auto-generates a
# strong random password on first deployment (random_password resource in sql.tf)
# and stores it in Secret Manager.  It is never written to tfvars files.
SQL_INSTANCE_NAME=""
SQL_DB_NAME=""
SQL_USER_NAME=""
SQL_USER_PASSWORD=""
SOURCE_BUCKET_NAME=""
CONTROL_PLANE_ENV_NAME="dev"

required_cloud_build_roles=()
required_deployer_roles=()
ORCHESTRATOR_USE_VPC_CONNECTOR="true"
CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
FRONTEND_BUILD_API_BASE_URL=""

# Reuse decisions populated by check_and_prompt_existing_resources().
# Values: "true" (reuse existing), "false" (delete and recreate), "unknown" (not yet checked).
REUSE_SQL="unknown"
REUSE_ORCHESTRATOR="unknown"
REUSE_FRONTEND="unknown"

# VPC connector CIDR — confirmed during prompt_common; written to tfvars.
CONNECTOR_CIDR="10.8.0.0/28"
CONTROL_PLANE_INTERACTIVE_APPROVALS="false"
DEPLOY_COMPOSER="false"
COMPOSER_ENV_NAME=""
EXISTING_COMPOSER_NAME=""
EXISTING_COMPOSER_LOCATION=""
COMPOSER_IMAGE=""
COMPOSER_SIZE=""
COMPOSER_WORKER_MIN_COUNT=""
COMPOSER_WORKER_MAX_COUNT=""
COMPOSER_WORKER_CPU=""
COMPOSER_WORKER_MEMORY_GB=""
COMPOSER_SCHEDULER_CPU=""
COMPOSER_SCHEDULER_MEMORY_GB=""
COMPOSER_WEB_SERVER_CPU=""
COMPOSER_WEB_SERVER_MEMORY_GB=""
DEPLOY_SMALL_EXTRACTOR="false"
DEPLOY_WORKSPACE_EXTRACTOR="false"
BATCH_RUNTIME_REGIONS_HCL="[]"
BATCH_RUNTIME_VPC_CONNECTOR_IDS_HCL="{}"
DEPLOY_API_GATEWAY="false"
API_GATEWAY_REGION=""
SMALL_EXTRACTOR_FUNCTION_NAME="batch-small-extractor"
SMALL_EXTRACTOR_SOURCE_ZIP_PATH=""
SMALL_EXTRACTOR_SOURCE_OBJECT_NAME="artifacts/small_extractor.zip"
DEPLOY_BATCH_DATAFLOW_TEMPLATE="false"
DEPLOY_STREAMING_DATAFLOW_TEMPLATE="false"
DEPLOY_BATCH_DATAFLOW_NETWORK="true"
BATCH_DATAFLOW_TEMPLATE_GCS_PATH=""
BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME="dataflow-templates/batch/metadata.json"
BATCH_DATAFLOW_TEMPLATE_IMAGE_REPO_NAME="batch-dataflow-template"
BATCH_DATAFLOW_ARTIFACT_REPO_NAME=""
STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH=""
STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME="dataflow-templates/streaming/metadata.json"
STREAMING_DATAFLOW_TEMPLATE_IMAGE_REPO_NAME="streaming-dataflow-template"
STREAMING_DATAFLOW_ARTIFACT_REPO_NAME=""
BATCH_DATAFLOW_NETWORK_NAME="batch-dataflow-vpc"
BATCH_DATAFLOW_SUBNET_NAME="batch-dataflow-subnet"
BATCH_DATAFLOW_SUBNET_CIDR="10.80.0.0/20"
BATCH_DATAFLOW_ROUTER_NAME="batch-nat-router"
BATCH_DATAFLOW_NAT_NAME="batch-dataflow-nat"
BATCH_DATAFLOW_NAT_IP_NAME="batch-dataflow-nat-ip"
BATCH_DATAFLOW_FIREWALL_RULE_NAME="batch-dataflow-workers-internal"
ARTIFACT_REPO_NAME_SELECTED=""
ARTIFACT_IMAGE_TAG_SELECTED=""
BOOTSTRAP_MANAGED_BASTION_NETWORK="false"
BATCH_JUMP_HOST_NETWORK_REGION=""
BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN=""
BATCH_JUMP_HOST_VPC_ID=""
BATCH_JUMP_HOST_SUBNET_ID=""
BATCH_JUMP_HOST_SUBNET_CIDR=""
BATCH_JUMP_HOST_SUBNET_NAME=""
BATCH_JUMP_HOST_SECURITY_GROUP_ID=""
BATCH_JUMP_HOST_SECURITY_GROUP_NAME=""
BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS="0.0.0.0/0"
BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT="16"
OPTION1_COMPOSER_MODE_CHOICE=""
OPTION1_SETUP_ALERTING_SMTP_SECRETS="false"
OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR="true"
OPTION1_BUILD_IMAGES_NOW="true"
BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-script"

build_project_service_name() {
  local base="$1"
  local project_id="$2"
  local project_prefix="$3"
  local pipeline_prefix="$4"
  local sanitized_project_id id_suffix name
  sanitized_project_id="$(printf '%s' "$project_id" | tr '[:upper:]' '[:lower:]' | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/^-+|-+$//g')"
  id_suffix="$(printf '%s' "$sanitized_project_id" | cut -c1-8)"
  [[ -z "$id_suffix" ]] && id_suffix="project"
  name="${base}-${project_prefix}-${pipeline_prefix}-${id_suffix}"
  name="$(printf '%s' "$name" | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g')"
  printf '%s' "$(printf '%s' "$name" | cut -c1-63)"
}

build_project_prefix() {
  local project_id="$1"
  local sanitized compact
  sanitized="$(printf '%s' "$project_id" | tr '[:upper:]' '[:lower:]' | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/^-+|-+$//g')"
  compact="$(printf '%s' "$sanitized" | awk -F'-' '
    {
      out=""
      count=0
      for (i=1; i<=NF; i++) {
        if ($i == "") continue
        count++
        piece=substr($i,1,3)
        if (out == "") out=piece
        else out=out "-" piece
        if (count >= 3) break
      }
      print out
    }'
  )"
  compact="$(printf '%s' "$compact" | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g' | cut -c1-14)"
  [[ -z "$compact" ]] && compact="project"
  printf '%s' "$compact"
}

build_pipeline_prefix() {
  local project_prefix="$1"
  local sanitized
  sanitized="$(printf '%s' "$project_prefix" | tr '[:upper:]' '[:lower:]' | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/^-+|-+$//g')"
  sanitized="$(printf '%s' "$sanitized" | cut -c1-12)"
  [[ -z "$sanitized" ]] && sanitized="project"
  printf '%s-pipe' "$sanitized"
}

build_shared_vpc_name() {
  local project_prefix="$1"
  local pipeline_prefix="$2"
  local name
  name="vpc-${pipeline_prefix}"
  name="$(printf '%s' "$name" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g')"
  printf '%s' "$(printf '%s' "$name" | cut -c1-63)"
}

build_shared_subnet_name() {
  local project_prefix="$1"
  local pipeline_prefix="$2"
  local name
  name="subnet-${pipeline_prefix}"
  name="$(printf '%s' "$name" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g')"
  printf '%s' "$(printf '%s' "$name" | cut -c1-63)"
}

build_orchestrator_service_name() {
  local project_id="$1"
  local project_prefix="$2"
  local pipeline_prefix="$3"
  local name
  name="orchestrator-${pipeline_prefix}"
  name="$(printf '%s' "$name" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g')"
  printf '%s' "$(printf '%s' "$name" | cut -c1-63)"
}

build_frontend_service_name() {
  local project_id="$1"
  local project_prefix="$2"
  local pipeline_prefix="$3"
  local name
  name="ui-${pipeline_prefix}"
  name="$(printf '%s' "$name" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g')"
  printf '%s' "$(printf '%s' "$name" | cut -c1-63)"
}

build_orchestrator_connector_name() {
  local project_prefix="$1"
  local pipeline_prefix="$2"
  local compact name
  compact="$(printf '%s' "$pipeline_prefix" | tr -cd 'a-z0-9' | cut -c1-11)"
  [[ -z "$compact" ]] && compact="default"
  name="orc-${compact}"
  name="$(printf '%s' "$name" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g')"
  printf '%s' "$name"
}

build_artifact_repo_name() {
  local project_prefix="$1"
  local pipeline_prefix="$2"
  local compact name
  compact="$(printf '%s' "$pipeline_prefix" | tr -cd 'a-z0-9' | cut -c1-16)"
  [[ -z "$compact" ]] && compact="streaming"
  name="repo-${compact}"
  name="$(printf '%s' "$name" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g' | cut -c1-63)"
  printf '%s' "$name"
}

resolve_effective_vpc_name() {
  local current_vpc_name="$1"
  local project_prefix="$2"
  local pipeline_prefix="$3"
  local derived legacy_derived
  derived="$(build_shared_vpc_name "$project_prefix" "$pipeline_prefix")"
  legacy_derived="vpc-${project_prefix}-${pipeline_prefix}"
  legacy_derived="$(printf '%s' "$legacy_derived" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g' | cut -c1-63)"

  # Migrate legacy/default names to the pipeline-prefix-based default.
  if [[ -z "$current_vpc_name" || "$current_vpc_name" == "pipeline-vpc" || "$current_vpc_name" == "$legacy_derived" ]]; then
    printf '%s' "$derived"
    return 0
  fi

  # Keep user-provided/custom vpc names unchanged.
  printf '%s' "$current_vpc_name"
}

resolve_effective_subnet_name() {
  local current_subnet_name="$1"
  local project_prefix="$2"
  local pipeline_prefix="$3"
  local derived legacy_derived
  derived="$(build_shared_subnet_name "$project_prefix" "$pipeline_prefix")"
  legacy_derived="subnet-${project_prefix}-${pipeline_prefix}"
  legacy_derived="$(printf '%s' "$legacy_derived" | sed -E 's/[^a-z0-9-]+/-/g' | sed -E 's/-+/-/g' | sed -E 's/^-+|-+$//g' | cut -c1-63)"

  # Migrate legacy/default names to the pipeline-prefix-based default.
  if [[ -z "$current_subnet_name" || "$current_subnet_name" == "pipeline-subnet" || "$current_subnet_name" == "$legacy_derived" ]]; then
    printf '%s' "$derived"
    return 0
  fi

  # Keep user-provided/custom subnet names unchanged.
  printf '%s' "$current_subnet_name"
}

resolve_effective_orchestrator_service_name() {
  local current_service_name="$1"
  local project_id="$2"
  local project_prefix="$3"
  local pipeline_prefix="$4"
  local derived legacy_derived
  derived="$(build_orchestrator_service_name "$project_id" "$project_prefix" "$pipeline_prefix")"
  legacy_derived="$(build_project_service_name "streaming-orchestrator" "$project_id" "$project_prefix" "$pipeline_prefix")"

  # Migrate legacy/default names (including auto-rotated suffixes) to the pipeline-prefix-based default.
  if [[ -z "$current_service_name" || "$current_service_name" == "streaming-orchestrator" || "$current_service_name" == "$legacy_derived" || "$current_service_name" =~ ^${derived}-[0-9]{4}(-[0-9]{4})?$ ]]; then
    printf '%s' "$derived"
    return 0
  fi

  # Keep user-provided/custom service names unchanged.
  printf '%s' "$current_service_name"
}

resolve_effective_frontend_service_name() {
  local current_service_name="$1"
  local project_id="$2"
  local project_prefix="$3"
  local pipeline_prefix="$4"
  local derived legacy_derived
  derived="$(build_frontend_service_name "$project_id" "$project_prefix" "$pipeline_prefix")"
  legacy_derived="$(build_project_service_name "streaming-ui" "$project_id" "$project_prefix" "$pipeline_prefix")"

  # Migrate legacy/default names (including auto-rotated suffixes) to the pipeline-prefix-based default.
  if [[ -z "$current_service_name" || "$current_service_name" == "streaming-ui" || "$current_service_name" == "$legacy_derived" || "$current_service_name" =~ ^${derived}-[0-9]{4}(-[0-9]{4})?$ ]]; then
    printf '%s' "$derived"
    return 0
  fi

  # Keep user-provided/custom service names unchanged.
  printf '%s' "$current_service_name"
}

resolve_effective_orchestrator_connector_name() {
  local current_connector_name="$1"
  local project_prefix="$2"
  local pipeline_prefix="$3"
  local derived
  derived="$(build_orchestrator_connector_name "$project_prefix" "$pipeline_prefix")"

  # Migrate legacy/default connector names to the pipeline-prefix-based default.
  if [[ -z "$current_connector_name" || "$current_connector_name" == "strm-orch-conn" || "$current_connector_name" =~ ^strm-orch-c[0-9]+$ ]]; then
    printf '%s' "$derived"
    return 0
  fi

  # Keep user-provided/custom connector names unchanged.
  printf '%s' "$current_connector_name"
}

resolve_effective_artifact_repo_name() {
  local current_repo_name="$1"
  local project_prefix="$2"
  local pipeline_prefix="$3"
  local derived
  derived="$(build_artifact_repo_name "$project_prefix" "$pipeline_prefix")"

  # Migrate legacy/default repo names to the pipeline-prefix-based default.
  if [[ -z "$current_repo_name" || "$current_repo_name" == "streaming" ]]; then
    printf '%s' "$derived"
    return 0
  fi

  # Keep user-provided/custom repo names unchanged.
  printf '%s' "$current_repo_name"
}

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Missing required command: $1" >&2
    exit 1
  fi
}

ensure_base_shell_tools() {
  local required_tools tool missing=()
  required_tools=(awk sed grep sort comm tr mktemp)
  for tool in "${required_tools[@]}"; do
    command -v "$tool" >/dev/null 2>&1 || missing+=("$tool")
  done
  if [[ ${#missing[@]} -gt 0 ]]; then
    echo "Missing required shell tools: ${missing[*]}" >&2
    echo "Install them and rerun the script." >&2
    exit 1
  fi
}

to_lower() {
  printf '%s' "$1" | tr '[:upper:]' '[:lower:]'
}

prompt_with_default() {
  local prompt="$1"
  local default_value="$2"
  local var_name="$3"
  local input

  if [[ -n "$default_value" ]]; then
    read -r -p "$prompt [$default_value]: " input
    input="${input:-$default_value}"
  else
    read -r -p "$prompt: " input
  fi

  printf -v "$var_name" "%s" "$input"
}

prompt_frontend_okta_build_config() {
  local prompt_context="${1:-frontend build}"
  local default_enabled default_issuer default_client_id default_redirect_uri
  local enable_okta

  default_issuer="${VITE_OKTA_ISSUER:-${OKTA_ISSUER:-}}"
  default_client_id="${VITE_OKTA_CLIENT_ID:-${OKTA_CLIENT_ID:-}}"
  default_redirect_uri="${VITE_OKTA_REDIRECT_URI:-${OKTA_REDIRECT_URI:-}}"
  if [[ -z "$default_issuer" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
    default_issuer="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_issuer" || true)"
  fi
  if [[ -z "$default_client_id" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
    default_client_id="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_client_id" || true)"
  fi
  if [[ -z "$default_redirect_uri" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
    default_redirect_uri="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_redirect_uri" || true)"
  fi
  default_issuer="${default_issuer:-https://integrator-5846226.okta.com/oauth2/default}"

  if [[ -n "$default_issuer" && -n "$default_client_id" ]]; then
    default_enabled="true"
  else
    default_enabled="false"
  fi

  echo ""
  echo "=== Frontend Okta Configuration (${prompt_context}) ==="
  echo "  These values are baked into the React frontend at image build time."
  read -r -p "Enable Okta sign-in in this frontend build? ($( [[ "$default_enabled" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " enable_okta
  enable_okta="$(to_lower "${enable_okta:-}")"
  if [[ "$default_enabled" == "true" ]]; then
    [[ -z "$enable_okta" || "$enable_okta" == "y" ]] && enable_okta="y" || enable_okta="n"
  else
    [[ "$enable_okta" == "y" ]] && enable_okta="y" || enable_okta="n"
  fi

  if [[ "$enable_okta" != "y" ]]; then
    unset VITE_OKTA_ISSUER VITE_OKTA_CLIENT_ID VITE_OKTA_REDIRECT_URI
    FRONTEND_OKTA_BUILD_ENABLED="false"
    export FRONTEND_OKTA_BUILD_ENABLED
    echo "  Okta sign-in will be disabled for this frontend build."
    return 0
  fi

  prompt_with_default "Okta issuer for frontend" "$default_issuer" VITE_OKTA_ISSUER
  prompt_with_default "Okta client ID for frontend SPA" "$default_client_id" VITE_OKTA_CLIENT_ID
  prompt_with_default "Okta redirect URI (blank = frontend origin + /callback)" "$default_redirect_uri" VITE_OKTA_REDIRECT_URI

  if [[ -z "$VITE_OKTA_ISSUER" || -z "$VITE_OKTA_CLIENT_ID" ]]; then
    echo "ERROR: Okta frontend build requires VITE_OKTA_ISSUER and VITE_OKTA_CLIENT_ID." >&2
    return 1
  fi

  FRONTEND_OKTA_BUILD_ENABLED="true"
  export FRONTEND_OKTA_BUILD_ENABLED VITE_OKTA_ISSUER VITE_OKTA_CLIENT_ID VITE_OKTA_REDIRECT_URI
}

prompt_bastion_min_available_ip_count() {
  local default_value="$1"
  local var_name="$2"
  local choice input resolved default_choice

  case "${default_value:-16}" in
    8) default_choice="1" ;;
    16) default_choice="2" ;;
    32) default_choice="3" ;;
    64) default_choice="4" ;;
    *) default_choice="5" ;;
  esac

  echo "Minimum available IP count for bastion subnet:"
  echo "  1) 8   - very small dev/test"
  echo "  2) 16  - standard default"
  echo "  3) 32  - larger shared env"
  echo "  4) 64  - high headroom"
  echo "  5) Custom value"
  read -r -p "Choice [1/2/3/4/5, default ${default_choice}]: " choice
  choice="${choice:-$default_choice}"

  case "$choice" in
    1) resolved="8" ;;
    2) resolved="16" ;;
    3) resolved="32" ;;
    4) resolved="64" ;;
    5)
      prompt_with_default "Minimum available IP count for bastion subnet" "${default_value:-16}" input
      resolved="$input"
      ;;
    *)
      if [[ "$choice" =~ ^[0-9]+$ ]]; then
        resolved="$choice"
      else
        echo "  Invalid choice '$choice'; using default ${default_value:-16}."
        resolved="${default_value:-16}"
      fi
      ;;
  esac

  printf -v "$var_name" "%s" "$resolved"
}

prompt_managed_bastion_network_fields() {
  local default_region="$1"
  local default_role_arn="$2"
  local default_vpc_id="$3"
  local default_subnet_id="$4"
  local default_subnet_name="$5"
  local default_subnet_cidr="$6"
  local default_security_group_id="$7"
  local default_security_group_name="$8"
  local default_ssh_cidrs="$9"
  local default_min_available="${10}"

  prompt_with_default "Managed bastion AWS region" "${default_region:-ap-south-1}" BATCH_JUMP_HOST_NETWORK_REGION
  prompt_with_default "Managed bastion control-plane AWS role ARN (blank uses batch-rds-aws-oidc-role-arn when available)" "${default_role_arn:-}" BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN
  prompt_with_default "Managed bastion AWS VPC ID" "${default_vpc_id:-}" BATCH_JUMP_HOST_VPC_ID
  prompt_with_default "Existing bastion subnet ID (leave blank to reuse/create by name)" "${default_subnet_id:-}" BATCH_JUMP_HOST_SUBNET_ID
  prompt_with_default "Managed bastion subnet name" "${default_subnet_name:-extfr-batch-bastion-${CONTROL_PLANE_ENV_NAME}-public}" BATCH_JUMP_HOST_SUBNET_NAME
  prompt_with_default "Managed bastion subnet CIDR (leave blank to auto-pick)" "${default_subnet_cidr:-}" BATCH_JUMP_HOST_SUBNET_CIDR
  prompt_with_default "Existing bastion security group ID (leave blank to reuse/create by name)" "${default_security_group_id:-}" BATCH_JUMP_HOST_SECURITY_GROUP_ID
  prompt_with_default "Managed bastion security group name" "${default_security_group_name:-extfr-batch-bastion-${CONTROL_PLANE_ENV_NAME}-sg}" BATCH_JUMP_HOST_SECURITY_GROUP_NAME
  prompt_with_default "Allowed SSH CIDRs for bastion SG (comma-separated)" "${default_ssh_cidrs:-0.0.0.0/0}" BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS
  prompt_bastion_min_available_ip_count "${default_min_available:-16}" BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT
}

aws_r() {
  local region="$1"
  shift
  aws --region "$region" "$@"
}

ensure_public_subnet_route_aws() {
  local region="$1"
  local vpc_id="$2"
  local subnet_id="$3"
  local route_table_name="$4"
  local igw_id route_table_id current_gateway current_state

  igw_id="$(aws_r "$region" ec2 describe-internet-gateways \
    --filters "Name=attachment.vpc-id,Values=$vpc_id" \
    --query 'InternetGateways[0].InternetGatewayId' --output text 2>/dev/null || true)"

  if [[ -z "$igw_id" || "$igw_id" == "None" ]]; then
    igw_id="$(aws_r "$region" ec2 create-internet-gateway \
      --query 'InternetGateway.InternetGatewayId' --output text)"
    aws_r "$region" ec2 attach-internet-gateway --internet-gateway-id "$igw_id" --vpc-id "$vpc_id" >/dev/null
  fi

  route_table_id="$(aws_r "$region" ec2 describe-route-tables \
    --filters "Name=association.subnet-id,Values=$subnet_id" \
    --query 'RouteTables[0].RouteTableId' --output text 2>/dev/null || true)"

  if [[ -z "$route_table_id" || "$route_table_id" == "None" ]]; then
    route_table_id="$(aws_r "$region" ec2 create-route-table \
      --vpc-id "$vpc_id" --query 'RouteTable.RouteTableId' --output text)"
    aws_r "$region" ec2 create-tags \
      --resources "$route_table_id" \
      --tags "Key=Name,Value=$route_table_name" >/dev/null
    aws_r "$region" ec2 associate-route-table \
      --route-table-id "$route_table_id" \
      --subnet-id "$subnet_id" >/dev/null
  fi

  current_gateway="$(aws_r "$region" ec2 describe-route-tables \
    --route-table-ids "$route_table_id" \
    --query 'RouteTables[0].Routes[?DestinationCidrBlock==`0.0.0.0/0`][0].GatewayId' \
    --output text 2>/dev/null || true)"
  current_state="$(aws_r "$region" ec2 describe-route-tables \
    --route-table-ids "$route_table_id" \
    --query 'RouteTables[0].Routes[?DestinationCidrBlock==`0.0.0.0/0`][0].State' \
    --output text 2>/dev/null || true)"

  if [[ "$current_gateway" == "$igw_id" && "$current_state" == "active" ]]; then
    printf '%s\n' "$igw_id"
    return 0
  fi

  if [[ -n "$current_gateway" && "$current_gateway" != "None" ]]; then
    aws_r "$region" ec2 replace-route \
      --route-table-id "$route_table_id" \
      --destination-cidr-block "0.0.0.0/0" \
      --gateway-id "$igw_id" >/dev/null
  else
    aws_r "$region" ec2 create-route \
      --route-table-id "$route_table_id" \
      --destination-cidr-block "0.0.0.0/0" \
      --gateway-id "$igw_id" >/dev/null
  fi

  printf '%s\n' "$igw_id"
}

pick_available_subnet_cidr() {
  local vpc_cidr="$1"
  local existing_cidrs="$2"
  local min_available_ip_count="$3"

  VPC_CIDR="$vpc_cidr" EXISTING_CIDRS="$existing_cidrs" MIN_AVAILABLE_IP_COUNT="$min_available_ip_count" \
    python3 - <<'PY'
import ipaddress
import os
import sys

vpc_cidr = os.environ["VPC_CIDR"].strip()
existing_cidrs = [item.strip() for item in os.environ.get("EXISTING_CIDRS", "").splitlines() if item.strip()]
min_available = int(os.environ.get("MIN_AVAILABLE_IP_COUNT", "16"))

vpc = ipaddress.ip_network(vpc_cidr, strict=False)
target_prefix = None
for prefix in range(28, 15, -1):
    if (2 ** (32 - prefix)) - 5 >= min_available:
        target_prefix = prefix
        break
if target_prefix is None:
    raise SystemExit("Could not determine subnet prefix")
if target_prefix <= vpc.prefixlen:
    raise SystemExit(f"VPC CIDR {vpc_cidr} is too small for at least {min_available} usable AWS IPs")

existing = [ipaddress.ip_network(item, strict=False) for item in existing_cidrs]
for candidate in vpc.subnets(new_prefix=target_prefix):
    if any(candidate.overlaps(entry) for entry in existing):
        continue
    print(candidate)
    raise SystemExit(0)

raise SystemExit(f"No free subnet CIDR available inside VPC {vpc_cidr}")
PY
}

validate_bastion_network_cidr() {
  local vpc_cidr="$1"
  local subnet_cidr="$2"
  local min_available_ip_count="$3"

  VPC_CIDR="$vpc_cidr" SUBNET_CIDR="$subnet_cidr" MIN_AVAILABLE_IP_COUNT="$min_available_ip_count" \
    python3 - <<'PY'
import ipaddress
import os

vpc = ipaddress.ip_network(os.environ["VPC_CIDR"].strip(), strict=False)
subnet = ipaddress.ip_network(os.environ["SUBNET_CIDR"].strip(), strict=False)
min_available = int(os.environ.get("MIN_AVAILABLE_IP_COUNT", "16"))
if not subnet.subnet_of(vpc):
    raise SystemExit(f"Subnet CIDR {subnet} is not within VPC CIDR {vpc}")
if subnet.num_addresses - 5 < min_available:
    raise SystemExit(
        f"Subnet CIDR {subnet} provides only {subnet.num_addresses - 5} usable AWS IPs; "
        f"requires at least {min_available}"
    )
PY
}

ensure_managed_bastion_network_defaults() {
  local region="$BATCH_JUMP_HOST_NETWORK_REGION"
  local vpc_id="$BATCH_JUMP_HOST_VPC_ID"
  local env_slug subnet_name security_group_name subnet_id security_group_id subnet_cidr
  local vpc_cidr existing_cidrs az subnet_vpc actual_sg_vpc available_ip_count

  [[ "$BOOTSTRAP_MANAGED_BASTION_NETWORK" == "true" ]] || return 0

  command -v aws >/dev/null 2>&1 || {
    echo "AWS CLI is required to bootstrap managed bastion network defaults." >&2
    return 1
  }

  [[ -n "$region" && -n "$vpc_id" && -n "$BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN" ]] || {
    echo "Managed bastion bootstrap requires network region, VPC ID, and control-plane role ARN." >&2
    return 1
  }
  if ! [[ "$BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT" =~ ^[0-9]+$ ]]; then
    echo "Managed bastion minimum available IP count must be a whole number." >&2
    return 1
  fi

  env_slug="$CONTROL_PLANE_ENV_NAME"
  [[ "$env_slug" == "stg" ]] && env_slug="stage"
  subnet_name="${BATCH_JUMP_HOST_SUBNET_NAME:-extfr-batch-bastion-${env_slug}-public}"
  security_group_name="${BATCH_JUMP_HOST_SECURITY_GROUP_NAME:-extfr-batch-bastion-${env_slug}-sg}"

  echo ""
  echo "=== Managed batch bastion network defaults ==="

  vpc_cidr="$(aws_r "$region" ec2 describe-vpcs \
    --vpc-ids "$vpc_id" \
    --query 'Vpcs[0].CidrBlock' --output text 2>/dev/null || true)"
  if [[ -z "$vpc_cidr" || "$vpc_cidr" == "None" ]]; then
    echo "  ERROR: could not resolve VPC CIDR for $vpc_id in $region" >&2
    return 1
  fi

  subnet_id="${BATCH_JUMP_HOST_SUBNET_ID:-}"
  if [[ -z "$subnet_id" ]]; then
    subnet_id="$(aws_r "$region" ec2 describe-subnets \
      --filters "Name=vpc-id,Values=$vpc_id" "Name=tag:Name,Values=$subnet_name" \
      --query 'Subnets[0].SubnetId' --output text 2>/dev/null || true)"
    [[ "$subnet_id" == "None" ]] && subnet_id=""
  fi

  if [[ -n "$subnet_id" ]]; then
    subnet_vpc="$(aws_r "$region" ec2 describe-subnets \
      --subnet-ids "$subnet_id" \
      --query 'Subnets[0].VpcId' --output text 2>/dev/null || true)"
    if [[ "$subnet_vpc" != "$vpc_id" ]]; then
      echo "  ERROR: subnet $subnet_id does not belong to VPC $vpc_id" >&2
      return 1
    fi
    subnet_cidr="$(aws_r "$region" ec2 describe-subnets \
      --subnet-ids "$subnet_id" \
      --query 'Subnets[0].CidrBlock' --output text 2>/dev/null || true)"
  else
    subnet_cidr="${BATCH_JUMP_HOST_SUBNET_CIDR:-}"
    if [[ -n "$subnet_cidr" ]]; then
      if ! validate_bastion_network_cidr "$vpc_cidr" "$subnet_cidr" "$BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT"; then
        echo "  ERROR: invalid managed bastion subnet CIDR: $subnet_cidr" >&2
        return 1
      fi
    else
      existing_cidrs="$(aws_r "$region" ec2 describe-subnets \
        --filters "Name=vpc-id,Values=$vpc_id" \
        --query 'Subnets[].CidrBlock' --output text 2>/dev/null | tr '\t' '\n' || true)"
      subnet_cidr="$(pick_available_subnet_cidr "$vpc_cidr" "$existing_cidrs" "$BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT")" || {
        echo "  ERROR: could not determine a free bastion subnet CIDR in VPC $vpc_id" >&2
        return 1
      }
    fi

    az="$(aws_r "$region" ec2 describe-availability-zones \
      --filters "Name=region-name,Values=$region" "Name=state,Values=available" \
      --query 'AvailabilityZones[0].ZoneName' --output text 2>/dev/null || true)"
    if [[ -z "$az" || "$az" == "None" ]]; then
      echo "  ERROR: could not resolve an available AZ in $region" >&2
      return 1
    fi

    subnet_id="$(aws_r "$region" ec2 create-subnet \
      --vpc-id "$vpc_id" \
      --cidr-block "$subnet_cidr" \
      --availability-zone "$az" \
      --tag-specifications "ResourceType=subnet,Tags=[{Key=Name,Value=$subnet_name},{Key=ManagedBy,Value=ext-fr-event-streaming},{Key=ResourceType,Value=batch-bastion-subnet},{Key=Env,Value=$env_slug},{Key=EnvId,Value=$(compute_control_plane_env_id "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME")}]" \
      --query 'Subnet.SubnetId' --output text)"
    echo "  Created bastion subnet: $subnet_id ($subnet_cidr)"
  fi

  aws_r "$region" ec2 modify-subnet-attribute \
    --subnet-id "$subnet_id" \
    --map-public-ip-on-launch >/dev/null
  ensure_public_subnet_route_aws "$region" "$vpc_id" "$subnet_id" "${subnet_name}-rt" >/dev/null || return 1

  available_ip_count="$(aws_r "$region" ec2 describe-subnets \
    --subnet-ids "$subnet_id" \
    --query 'Subnets[0].AvailableIpAddressCount' --output text 2>/dev/null || true)"
  if [[ -z "$available_ip_count" || "$available_ip_count" == "None" ]]; then
    echo "  ERROR: could not resolve available IP count for subnet $subnet_id" >&2
    return 1
  fi
  if (( available_ip_count < BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT )); then
    echo "  ERROR: subnet $subnet_id has only $available_ip_count available IPs; requires at least $BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT" >&2
    return 1
  fi

  security_group_id="${BATCH_JUMP_HOST_SECURITY_GROUP_ID:-}"
  if [[ -z "$security_group_id" ]]; then
    security_group_id="$(aws_r "$region" ec2 describe-security-groups \
      --filters "Name=vpc-id,Values=$vpc_id" "Name=group-name,Values=$security_group_name" \
      --query 'SecurityGroups[0].GroupId' --output text 2>/dev/null || true)"
    [[ "$security_group_id" == "None" ]] && security_group_id=""
  fi

  if [[ -n "$security_group_id" ]]; then
    actual_sg_vpc="$(aws_r "$region" ec2 describe-security-groups \
      --group-ids "$security_group_id" \
      --query 'SecurityGroups[0].VpcId' --output text 2>/dev/null || true)"
    if [[ "$actual_sg_vpc" != "$vpc_id" ]]; then
      echo "  ERROR: security group $security_group_id does not belong to VPC $vpc_id" >&2
      return 1
    fi
  else
    security_group_id="$(aws_r "$region" ec2 create-security-group \
      --group-name "$security_group_name" \
      --description "Managed batch bastion SSH access for ${env_slug}" \
      --vpc-id "$vpc_id" \
      --tag-specifications "ResourceType=security-group,Tags=[{Key=Name,Value=$security_group_name},{Key=ManagedBy,Value=ext-fr-event-streaming},{Key=ResourceType,Value=batch-bastion-sg},{Key=Env,Value=$env_slug},{Key=EnvId,Value=$(compute_control_plane_env_id "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME")}]" \
      --query 'GroupId' --output text)"
    echo "  Created bastion security group: $security_group_id"
  fi

  local cidr
  IFS=',' read -r -a _cidr_list <<< "$BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS"
  for cidr in "${_cidr_list[@]}"; do
    cidr="$(printf '%s' "$cidr" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//')"
    [[ -n "$cidr" ]] || continue
    if ! python3 - "$cidr" <<'PY'
import ipaddress
import sys
ipaddress.ip_network(sys.argv[1], strict=False)
PY
    then
      echo "  ERROR: invalid SSH CIDR '$cidr'" >&2
      return 1
    fi
    aws_r "$region" ec2 authorize-security-group-ingress \
      --group-id "$security_group_id" \
      --ip-permissions "[{\"IpProtocol\":\"tcp\",\"FromPort\":22,\"ToPort\":22,\"IpRanges\":[{\"CidrIp\":\"$cidr\"}]}]" >/dev/null 2>&1 || true
  done

  BATCH_JUMP_HOST_SUBNET_ID="$subnet_id"
  BATCH_JUMP_HOST_SUBNET_CIDR="$subnet_cidr"
  BATCH_JUMP_HOST_SUBNET_NAME="$subnet_name"
  BATCH_JUMP_HOST_SECURITY_GROUP_ID="$security_group_id"
  BATCH_JUMP_HOST_SECURITY_GROUP_NAME="$security_group_name"

  echo "  Bastion subnet        : $BATCH_JUMP_HOST_SUBNET_ID"
  echo "  Bastion subnet CIDR   : $BATCH_JUMP_HOST_SUBNET_CIDR"
  echo "  Available IPs         : $available_ip_count"
  echo "  Bastion security group: $BATCH_JUMP_HOST_SECURITY_GROUP_ID"
}

confirm_control_plane_step() {
  local step_label="$1"
  local detail="${2:-}"
  local input

  if [[ "$CONTROL_PLANE_INTERACTIVE_APPROVALS" != "true" ]]; then
    return 0
  fi

  echo ""
  echo "=== Approval required ==="
  echo "  Step   : $step_label"
  [[ -n "$detail" ]] && echo "  Details: $detail"
  read -r -p "Proceed? (y/N): " input
  [[ "$(to_lower "${input:-}")" == "y" ]]
}

zip_small_extractor_source() {
  local _src_dir="$ROOT_DIR/batch/src/small_extractor"
  local _zip_out="/tmp/small-extractor-src.zip"

  if [[ ! -d "$_src_dir" ]]; then
    echo "ERROR: small extractor source directory not found at $_src_dir" >&2
    return 1
  fi

  echo "  Zipping small extractor source ..."
  rm -f "$_zip_out"
  (
    cd "$_src_dir"
    zip -r "$_zip_out" . -x "*.pyc" -x "__pycache__/*" >/dev/null
  )

  if [[ -f "$ROOT_DIR/batch/src/small_extractor/requirements.txt" ]]; then
    (cd "$ROOT_DIR/batch/src/small_extractor" && zip -u "$_zip_out" requirements.txt >/dev/null)
  fi

  SMALL_EXTRACTOR_SOURCE_ZIP_PATH="$_zip_out"
  echo "  Small extractor source zipped to: $SMALL_EXTRACTOR_SOURCE_ZIP_PATH"
}

zip_streaming_source() {
  local _zip_script="$ROOT_DIR/scripts/zip_streaming_source.sh"

  if [[ ! -x "$_zip_script" ]]; then
    echo "ERROR: streaming source zip helper not found or not executable at $_zip_script" >&2
    return 1
  fi

  echo "  Zipping streaming source ..."
  "$_zip_script"
}

publish_batch_dataflow_template() {
  local project_id="$1"
  local region="$2"
  local repo_name="$3"
  local image_tag="$4"
  local source_bucket="$5"
  local template_object="$6"
  local image_repo image_ref template_image_ref build_tag

  [[ -n "$project_id" && -n "$region" && -n "$repo_name" && -n "$source_bucket" && -n "$template_object" ]] || {
    echo "ERROR: publish_batch_dataflow_template missing required arguments." >&2
    return 1
  }

  image_repo="${region}-docker.pkg.dev/${project_id}/${repo_name}/${BATCH_DATAFLOW_TEMPLATE_IMAGE_REPO_NAME}"
  if [[ -z "$image_tag" || "$image_tag" == "auto" ]]; then
    build_tag="h-$(compute_source_hash "batch/dataflow")"
  else
    build_tag="$image_tag"
  fi
  image_ref="${image_repo}:${build_tag}"

  if artifact_tag_exists "$image_repo" "$build_tag"; then
    echo "Batch Dataflow template image unchanged; reusing existing tag: ${image_ref}"
  else
    echo "Building batch Dataflow template image with Cloud Build: ${image_ref}"
    build_single_image_with_cache "$project_id" "$image_repo" "$build_tag" "batch/dataflow/Dockerfile"
  fi
  template_image_ref="$(artifact_image_uri_with_digest "$image_repo" "$build_tag")"

  BATCH_DATAFLOW_TEMPLATE_GCS_PATH="gs://${source_bucket}/${template_object}"

  echo "Publishing batch Dataflow Flex Template spec: $BATCH_DATAFLOW_TEMPLATE_GCS_PATH"
  gcloud dataflow flex-template build "$BATCH_DATAFLOW_TEMPLATE_GCS_PATH" \
    --project="$project_id" \
    --sdk-language=PYTHON \
    --image="$template_image_ref" \
    --metadata-file="$ROOT_DIR/batch/dataflow/metadata.json" \
    --cloud-build-service-account="projects/${project_id}/serviceAccounts/${CLOUD_BUILD_CUSTOM_SA_EMAIL}"

  validate_dataflow_template_image "$project_id" "$BATCH_DATAFLOW_TEMPLATE_GCS_PATH" "$template_image_ref"

  echo "  Batch Dataflow Flex Template published:"
  echo "    image: $template_image_ref"
  echo "    spec:  $BATCH_DATAFLOW_TEMPLATE_GCS_PATH"
}

publish_streaming_dataflow_template() {
  local project_id="$1"
  local region="$2"
  local repo_name="$3"
  local image_tag="$4"
  local source_bucket="$5"
  local template_object="$6"
  local image_repo image_ref template_image_ref build_tag

  [[ -n "$project_id" && -n "$region" && -n "$repo_name" && -n "$source_bucket" && -n "$template_object" ]] || {
    echo "ERROR: publish_streaming_dataflow_template missing required arguments." >&2
    return 1
  }

  image_repo="${region}-docker.pkg.dev/${project_id}/${repo_name}/${STREAMING_DATAFLOW_TEMPLATE_IMAGE_REPO_NAME}"
  if [[ -z "$image_tag" || "$image_tag" == "auto" ]]; then
    build_tag="h-$(compute_source_hash "streaming/dataflow")"
  else
    build_tag="$image_tag"
  fi
  image_ref="${image_repo}:${build_tag}"

  if artifact_tag_exists "$image_repo" "$build_tag"; then
    echo "Streaming Dataflow template image unchanged; reusing existing tag: ${image_ref}"
  else
    echo "Building streaming Dataflow template image with Cloud Build: ${image_ref}"
    build_single_image_with_cache "$project_id" "$image_repo" "$build_tag" "streaming/dataflow/Dockerfile"
  fi
  template_image_ref="$(artifact_image_uri_with_digest "$image_repo" "$build_tag")"

  STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH="gs://${source_bucket}/${template_object}"

  echo "Publishing streaming Dataflow Flex Template spec: $STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH"
  gcloud dataflow flex-template build "$STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH" \
    --project="$project_id" \
    --sdk-language=PYTHON \
    --image="$template_image_ref" \
    --metadata-file="$ROOT_DIR/streaming/dataflow/metadata.json" \
    --cloud-build-service-account="projects/${project_id}/serviceAccounts/${CLOUD_BUILD_CUSTOM_SA_EMAIL}"

  validate_dataflow_template_image "$project_id" "$STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH" "$template_image_ref"

  echo "  Streaming Dataflow Flex Template published:"
  echo "    image: $template_image_ref"
  echo "    spec:  $STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH"
}

ensure_batch_dataflow_network_resources() {
  local project_id="$1"
  local region="$2"
  local network_name="$3"
  local subnet_name="$4"
  local subnet_cidr="$5"
  local router_name="$6"
  local nat_name="$7"
  local nat_ip_name="$8"
  local firewall_rule_name="$9"
  local dataflow_sa="${10:-}"
  local existing_subnet_cidr existing_router_network nat_ip_address

  if [[ -z "$project_id" || -z "$region" || -z "$network_name" || -z "$subnet_name" || -z "$subnet_cidr" || -z "$router_name" || -z "$nat_name" || -z "$nat_ip_name" ]]; then
    echo "ERROR: missing required Dataflow network inputs." >&2
    return 1
  fi

  echo "=== Batch Dataflow deployment resources ==="
  echo "  Network : $network_name"
  echo "  Subnet  : $subnet_name ($subnet_cidr)"
  echo "  Router  : $router_name"
  echo "  NAT     : $nat_name"
  echo "  NAT IP  : $nat_ip_name"

  if gcloud compute networks describe "$network_name" --project="$project_id" >/dev/null 2>&1; then
    echo "  Reusing Dataflow VPC: $network_name"
  else
    gcloud compute networks create "$network_name" \
      --project="$project_id" \
      --subnet-mode=custom >/dev/null
    echo "  Created Dataflow VPC: $network_name"
  fi

  if gcloud compute networks subnets describe "$subnet_name" --region="$region" --project="$project_id" >/dev/null 2>&1; then
    existing_subnet_cidr="$(
      gcloud compute networks subnets describe "$subnet_name" \
        --region="$region" \
        --project="$project_id" \
        --format='value(ipCidrRange)' 2>/dev/null || true
    )"
    if [[ -n "$existing_subnet_cidr" && "$existing_subnet_cidr" != "$subnet_cidr" ]]; then
      echo "ERROR: Dataflow subnet $subnet_name already exists with CIDR $existing_subnet_cidr, expected $subnet_cidr." >&2
      return 1
    fi
    gcloud compute networks subnets update "$subnet_name" \
      --region="$region" \
      --project="$project_id" \
      --enable-private-ip-google-access >/dev/null
    echo "  Reusing Dataflow subnet with Private Google Access enabled: $subnet_name"
  else
    gcloud compute networks subnets create "$subnet_name" \
      --project="$project_id" \
      --network="$network_name" \
      --region="$region" \
      --range="$subnet_cidr" \
      --enable-private-ip-google-access >/dev/null
    echo "  Created Dataflow subnet: $subnet_name"
  fi

  if [[ -n "$firewall_rule_name" ]]; then
    if gcloud compute firewall-rules describe "$firewall_rule_name" --project="$project_id" >/dev/null 2>&1; then
      echo "  Reusing Dataflow worker firewall rule: $firewall_rule_name"
    else
      gcloud compute firewall-rules create "$firewall_rule_name" \
        --project="$project_id" \
        --network="$network_name" \
        --action=allow \
        --direction=ingress \
        --target-tags=dataflow \
        --source-tags=dataflow \
        --rules=tcp:12345-12346 >/dev/null
      echo "  Created Dataflow worker firewall rule: $firewall_rule_name"
    fi
  fi

  if gcloud compute addresses describe "$nat_ip_name" --region="$region" --project="$project_id" >/dev/null 2>&1; then
    echo "  Reusing Dataflow NAT IP: $nat_ip_name"
  else
    gcloud compute addresses create "$nat_ip_name" \
      --project="$project_id" \
      --region="$region" >/dev/null
    echo "  Reserved Dataflow NAT IP: $nat_ip_name"
  fi
  nat_ip_address="$(
    gcloud compute addresses describe "$nat_ip_name" \
      --project="$project_id" \
      --region="$region" \
      --format='value(address)' 2>/dev/null || true
  )"

  if gcloud compute routers describe "$router_name" --region="$region" --project="$project_id" >/dev/null 2>&1; then
    existing_router_network="$(
      gcloud compute routers describe "$router_name" \
        --region="$region" \
        --project="$project_id" \
        --format='value(network)' 2>/dev/null | awk -F/ '{print $NF}' || true
    )"
    if [[ -n "$existing_router_network" && "$existing_router_network" != "$network_name" ]]; then
      echo "ERROR: router $router_name already exists on VPC $existing_router_network, expected $network_name." >&2
      echo "       Delete or rename the old router/NAT, then rerun Option 1." >&2
      return 1
    fi
    echo "  Reusing Dataflow router: $router_name"
  else
    gcloud compute routers create "$router_name" \
      --project="$project_id" \
      --region="$region" \
      --network="$network_name" >/dev/null
    echo "  Created Dataflow router: $router_name"
  fi

  if gcloud compute routers nats describe "$nat_name" --router="$router_name" --region="$region" --project="$project_id" >/dev/null 2>&1; then
    gcloud compute routers nats update "$nat_name" \
      --project="$project_id" \
      --router="$router_name" \
      --region="$region" \
      --nat-external-ip-pool="$nat_ip_name" \
      --nat-custom-subnet-ip-ranges="$subnet_name" >/dev/null
    echo "  Updated Dataflow Cloud NAT: $nat_name"
  else
    gcloud compute routers nats create "$nat_name" \
      --project="$project_id" \
      --router="$router_name" \
      --region="$region" \
      --nat-external-ip-pool="$nat_ip_name" \
      --nat-custom-subnet-ip-ranges="$subnet_name" >/dev/null
    echo "  Created Dataflow Cloud NAT: $nat_name"
  fi

  if [[ -n "$dataflow_sa" ]]; then
    gcloud compute networks subnets add-iam-policy-binding "$subnet_name" \
      --project="$project_id" \
      --region="$region" \
      --member="serviceAccount:${dataflow_sa}" \
      --role=roles/compute.networkUser >/dev/null
    echo "  Granted subnet networkUser to Dataflow worker SA: $dataflow_sa"
  else
    echo "  WARNING: batch Dataflow worker SA not resolved; subnet networkUser grant skipped." >&2
  fi

  echo "  Dataflow NAT egress IP: ${nat_ip_address:-not-resolved}"
}

write_control_plane_tfvars() {
  local pipeline_function_name="$1"
  local pipeline_scheduler_job_name="$2"
  local deploy_pipeline_flag="false"
  local deploy_alerting_flag="${ALERTING_ENABLED:-false}"
  local deploy_api_gateway_flag="${DEPLOY_API_GATEWAY:-false}"
  local api_gateway_region="${API_GATEWAY_REGION:-}"
  local alerting_scheduler_enabled="false"
  local alerting_function_name="${ALERTING_FUNCTION_NAME:-streaming-alerting-fn}"
  local alerting_source_zip_path="${ALERTING_SOURCE_ZIP_PATH:-}"
  local alerting_source_object_name="artifacts/${alerting_function_name}.zip"
  local composer_environment_name_value="${COMPOSER_ENV_NAME:-batch-airflow}"
  local composer_image_value="${COMPOSER_IMAGE:-composer-2.16.9-airflow-2.9.3}"
  local composer_size_value="${COMPOSER_SIZE:-ENVIRONMENT_SIZE_MEDIUM}"

  if [[ "$deploy_api_gateway_flag" == "true" ]]; then
    deploy_pipeline_flag="true"
    if [[ -z "$api_gateway_region" ]]; then
      api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" 2>/dev/null || true)"
      api_gateway_region="${api_gateway_region:-$REGION}"
    fi
  fi

  if [[ "$deploy_alerting_flag" == "true" ]]; then
    alerting_scheduler_enabled="true"
  fi

  cat > "$TF_DIR/terraform.control-plane.auto.tfvars" <<VARS
project_id = "$PROJECT_ID"
project_prefix = "$PROJECT_PREFIX"
pipeline_prefix = "$PIPELINE_PREFIX"
region = "$REGION"
location = "$LOCATION"
control_plane_env_name = "$CONTROL_PLANE_ENV_NAME"
vpc_name = "$VPC_NAME"
subnet_name = "$SUBNET_NAME"
subnet_cidr = "$SUBNET_CIDR"
terraform_deployer_member = "$TF_MEMBER"
create_shared_network_resources = $CREATE_SHARED_NETWORK_RESOURCES

batch_jump_host_network_region = "$BATCH_JUMP_HOST_NETWORK_REGION"
batch_jump_host_control_plane_role_arn = "$BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN"
batch_jump_host_vpc_id = "$BATCH_JUMP_HOST_VPC_ID"
batch_jump_host_subnet_id = "$BATCH_JUMP_HOST_SUBNET_ID"
batch_jump_host_subnet_cidr = "$BATCH_JUMP_HOST_SUBNET_CIDR"
batch_jump_host_subnet_name = "$BATCH_JUMP_HOST_SUBNET_NAME"
batch_jump_host_security_group_id = "$BATCH_JUMP_HOST_SECURITY_GROUP_ID"
batch_jump_host_security_group_name = "$BATCH_JUMP_HOST_SECURITY_GROUP_NAME"
batch_jump_host_allowed_ssh_cidrs = "$BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS"
batch_jump_host_min_available_ip_count = $BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT

sql_instance_name = "$SQL_INSTANCE_NAME"
sql_db_name = "$SQL_DB_NAME"
sql_user_name = "$SQL_USER_NAME"
# sql_user_password is auto-generated by Terraform on first deployment.
# Do not set it here. Retrieve it with: terraform output -raw sql_user_password
aws_sqs_queue_url = "https://sqs.<region>.amazonaws.com/<account>/<queue>"
aws_region = "ap-south-1"
function_name = "$pipeline_function_name"
source_bucket_name = "$SOURCE_BUCKET_NAME"
source_object_name = "artifacts/${pipeline_function_name}.zip"
source_zip_path = "../streaming/export/code.zip"

aws_access_key_token = ""
aws_secret_key_token = ""
aws_token_signing_key = ""

deploy_control_plane = true
deploy_pipeline = $deploy_pipeline_flag
deploy_alerting = $deploy_alerting_flag
deploy_api_gateway = $deploy_api_gateway_flag
api_gateway_region = "$api_gateway_region"
orchestrator_enabled = true
frontend_enabled = true
orchestrator_service_name = "$ORCHESTRATOR_SERVICE_NAME"
frontend_service_name = "$FRONTEND_SERVICE_NAME"
orchestrator_image = "$BACKEND_IMAGE"
frontend_image = "$FRONTEND_IMAGE"
orchestrator_use_vpc_connector = $ORCHESTRATOR_USE_VPC_CONNECTOR
orchestrator_vpc_connector_name = "$ORCHESTRATOR_VPC_CONNECTOR_NAME"
orchestrator_vpc_connector_cidr = "$CONNECTOR_CIDR"
create_orchestrator_vpc_connector = $CREATE_ORCHESTRATOR_VPC_CONNECTOR
allow_unauthenticated_orchestrator = true
allow_unauthenticated_frontend = true
orchestrator_ingress = "INGRESS_TRAFFIC_ALL"

scheduler_enabled = true
scheduler_paused = true
scheduler_job_name = "$pipeline_scheduler_job_name"
cloud_build_custom_sa_account_id = "$CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID"
deploy_composer = $DEPLOY_COMPOSER
composer_environment_name = "$composer_environment_name_value"
existing_composer_environment_name = "$EXISTING_COMPOSER_NAME"
existing_composer_location = "$EXISTING_COMPOSER_LOCATION"
composer_image_version = "$composer_image_value"
composer_environment_size = "$composer_size_value"
composer_worker_min_count = ${COMPOSER_WORKER_MIN_COUNT:-1}
composer_worker_max_count = ${COMPOSER_WORKER_MAX_COUNT:-3}
composer_worker_cpu = ${COMPOSER_WORKER_CPU:-0.5}
composer_worker_memory_gb = ${COMPOSER_WORKER_MEMORY_GB:-1.875}
composer_scheduler_cpu = ${COMPOSER_SCHEDULER_CPU:-0.5}
composer_scheduler_memory_gb = ${COMPOSER_SCHEDULER_MEMORY_GB:-1.875}
composer_web_server_cpu = ${COMPOSER_WEB_SERVER_CPU:-0.5}
composer_web_server_memory_gb = ${COMPOSER_WEB_SERVER_MEMORY_GB:-1.875}
batch_dataflow_template_gcs_path = "$BATCH_DATAFLOW_TEMPLATE_GCS_PATH"
batch_dataflow_artifact_registry_repo_name = "$BATCH_DATAFLOW_ARTIFACT_REPO_NAME"
streaming_dataflow_artifact_registry_repo_name = "$STREAMING_DATAFLOW_ARTIFACT_REPO_NAME"
deploy_small_extractor = $DEPLOY_SMALL_EXTRACTOR
deploy_workspace_extractor = $DEPLOY_WORKSPACE_EXTRACTOR
batch_runtime_regions = $BATCH_RUNTIME_REGIONS_HCL
batch_runtime_vpc_connector_ids = $BATCH_RUNTIME_VPC_CONNECTOR_IDS_HCL
small_extractor_function_name = "$SMALL_EXTRACTOR_FUNCTION_NAME"
small_extractor_source_zip_path = "$SMALL_EXTRACTOR_SOURCE_ZIP_PATH"
small_extractor_source_object_name = "$SMALL_EXTRACTOR_SOURCE_OBJECT_NAME"
alerting_function_name = "$alerting_function_name"
alerting_source_zip_path = "$alerting_source_zip_path"
alerting_source_object_name = "$alerting_source_object_name"
alerting_from_email = "${ALERTING_FROM_EMAIL:-}"
alerting_smtp_host_secret_id = "${ALERTING_SMTP_HOST_SECRET_ID:-}"
alerting_smtp_user_secret_id = "${ALERTING_SMTP_USER_SECRET_ID:-}"
alerting_smtp_password_secret_id = "${ALERTING_SMTP_PASSWORD_SECRET_ID:-}"
alerting_scheduler_enabled = $alerting_scheduler_enabled
alerting_scheduler_target_uri = ""
alerting_scheduler_cron = "0 9 * * *"
VARS
}

composer_size_profile_defaults() {
  local composer_size="$1"

  case "$composer_size" in
    ENVIRONMENT_SIZE_SMALL)
      COMPOSER_PROFILE_WORKER_MIN_DEFAULT="1"
      COMPOSER_PROFILE_WORKER_MAX_DEFAULT="3"
      COMPOSER_PROFILE_WORKER_CPU_DEFAULT="0.5"
      COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT="1.875"
      COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT="0.5"
      COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT="1.875"
      COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT="0.5"
      COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT="1.875"
      ;;
    ENVIRONMENT_SIZE_LARGE)
      COMPOSER_PROFILE_WORKER_MIN_DEFAULT="3"
      COMPOSER_PROFILE_WORKER_MAX_DEFAULT="9"
      COMPOSER_PROFILE_WORKER_CPU_DEFAULT="2.0"
      COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT="7.5"
      COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT="2.0"
      COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT="7.5"
      COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT="2.0"
      COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT="7.5"
      ;;
    ENVIRONMENT_SIZE_MEDIUM|*)
      COMPOSER_PROFILE_WORKER_MIN_DEFAULT="1"
      COMPOSER_PROFILE_WORKER_MAX_DEFAULT="5"
      COMPOSER_PROFILE_WORKER_CPU_DEFAULT="1.0"
      COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT="3.75"
      COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT="1.0"
      COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT="3.75"
      COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT="1.0"
      COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT="3.75"
      ;;
  esac
}

prompt_control_plane_batch_resources() {
  local default_deploy_composer default_existing_composer default_existing_composer_location
  local default_composer_name default_composer_image default_composer_size
  local default_worker_min default_worker_max default_worker_cpu default_worker_mem
  local default_scheduler_cpu default_scheduler_mem
  local default_web_server_cpu default_web_server_mem
  local default_deploy_small_extractor default_small_extractor_function_name
  local default_small_extractor_zip default_small_extractor_object default_source_bucket
  local default_batch_template_path default_batch_template_object default_batch_template_repo
  local default_streaming_template_path default_streaming_template_object default_streaming_template_repo
  local default_composer_mode composer_mode_choice

  default_deploy_composer="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_composer" || true)"
  default_existing_composer="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_environment_name" || true)"
  default_existing_composer_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_location" || true)"
  default_composer_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name" || true)"
  default_composer_image="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_image_version" || true)"
  default_composer_size="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_size" || true)"
  default_worker_min="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_min_count" || true)"
  default_worker_max="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_max_count" || true)"
  default_worker_cpu="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_cpu" || true)"
  default_worker_mem="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_memory_gb" || true)"
  default_scheduler_cpu="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_scheduler_cpu" || true)"
  default_scheduler_mem="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_scheduler_memory_gb" || true)"
  default_web_server_cpu="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_web_server_cpu" || true)"
  default_web_server_mem="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_web_server_memory_gb" || true)"
  default_deploy_small_extractor="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor" || true)"
  default_small_extractor_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name" || true)"
  default_small_extractor_zip="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_source_zip_path" || true)"
  default_small_extractor_object="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_source_object_name" || true)"
  default_batch_template_path="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_dataflow_template_gcs_path" || true)"
  default_batch_template_repo="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_dataflow_artifact_registry_repo_name" || true)"
  default_batch_template_object="${BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME}"
  default_streaming_template_path="$(manifest_platform_config_value "${PROJECT_ID:-$default_project_id}" "$CONTROL_PLANE_ENV_NAME" "streaming_dataflow_flex_template_gcs_path" || true)"
  default_streaming_template_path="${STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH:-$default_streaming_template_path}"
  default_streaming_template_repo="${STREAMING_DATAFLOW_ARTIFACT_REPO_NAME:-}"
  default_streaming_template_object="${STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME}"
  default_source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" || true)"

  default_composer_name="${default_composer_name:-batch-airflow}"
  default_composer_image="${default_composer_image:-composer-2.16.9-airflow-2.9.3}"
  default_composer_size="${default_composer_size:-ENVIRONMENT_SIZE_MEDIUM}"
  composer_size_profile_defaults "$default_composer_size"
  default_worker_min="${default_worker_min:-$COMPOSER_PROFILE_WORKER_MIN_DEFAULT}"
  default_worker_max="${default_worker_max:-$COMPOSER_PROFILE_WORKER_MAX_DEFAULT}"
  default_worker_cpu="${default_worker_cpu:-$COMPOSER_PROFILE_WORKER_CPU_DEFAULT}"
  default_worker_mem="${default_worker_mem:-$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT}"
  default_scheduler_cpu="${default_scheduler_cpu:-$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT}"
  default_scheduler_mem="${default_scheduler_mem:-$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT}"
  default_web_server_cpu="${default_web_server_cpu:-$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT}"
  default_web_server_mem="${default_web_server_mem:-$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT}"
  default_small_extractor_function_name="${default_small_extractor_function_name:-batch-small-extractor}"
  default_small_extractor_object="${default_small_extractor_object:-artifacts/small_extractor.zip}"

  if [[ -n "$default_existing_composer" ]]; then
    default_composer_mode="3"
  elif [[ "$default_deploy_composer" == "true" ]]; then
    default_composer_mode="2"
  else
    default_composer_mode="1"
  fi

  echo ""
  echo "=== Batch orchestration resources for Option 1 ==="
  echo "  Option 1 can also provision batch-side dependencies used by Composer and Dataflow."
  composer_mode_choice="${OPTION1_COMPOSER_MODE_CHOICE:-$default_composer_mode}"

  DEPLOY_COMPOSER="false"
  COMPOSER_ENV_NAME=""
  EXISTING_COMPOSER_NAME=""
  EXISTING_COMPOSER_LOCATION=""
  COMPOSER_IMAGE=""
  COMPOSER_SIZE=""
  COMPOSER_WORKER_MIN_COUNT=""
  COMPOSER_WORKER_MAX_COUNT=""
  COMPOSER_WORKER_CPU=""
  COMPOSER_WORKER_MEMORY_GB=""
  COMPOSER_SCHEDULER_CPU=""
  COMPOSER_SCHEDULER_MEMORY_GB=""
  COMPOSER_WEB_SERVER_CPU=""
  COMPOSER_WEB_SERVER_MEMORY_GB=""

  case "$composer_mode_choice" in
    2)
      local size_based_worker_min size_based_worker_max size_based_worker_cpu size_based_worker_mem
      local size_based_scheduler_cpu size_based_scheduler_mem
      local size_based_web_server_cpu size_based_web_server_mem
      DEPLOY_COMPOSER="true"
      prompt_with_default "New Composer environment name" "$default_composer_name" COMPOSER_ENV_NAME
      prompt_with_default "Composer image version" "$default_composer_image" COMPOSER_IMAGE
      echo "  Size options: ENVIRONMENT_SIZE_SMALL | ENVIRONMENT_SIZE_MEDIUM | ENVIRONMENT_SIZE_LARGE"
      prompt_with_default "Composer environment size" "$default_composer_size" COMPOSER_SIZE
      composer_size_profile_defaults "$COMPOSER_SIZE"
      if [[ "$COMPOSER_SIZE" == "$default_composer_size" ]]; then
        size_based_worker_min="${default_worker_min:-$COMPOSER_PROFILE_WORKER_MIN_DEFAULT}"
        size_based_worker_max="${default_worker_max:-$COMPOSER_PROFILE_WORKER_MAX_DEFAULT}"
        size_based_worker_cpu="${default_worker_cpu:-$COMPOSER_PROFILE_WORKER_CPU_DEFAULT}"
        size_based_worker_mem="${default_worker_mem:-$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT}"
        size_based_scheduler_cpu="${default_scheduler_cpu:-$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT}"
        size_based_scheduler_mem="${default_scheduler_mem:-$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT}"
        size_based_web_server_cpu="${default_web_server_cpu:-$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT}"
        size_based_web_server_mem="${default_web_server_mem:-$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT}"
      else
        size_based_worker_min="$COMPOSER_PROFILE_WORKER_MIN_DEFAULT"
        size_based_worker_max="$COMPOSER_PROFILE_WORKER_MAX_DEFAULT"
        size_based_worker_cpu="$COMPOSER_PROFILE_WORKER_CPU_DEFAULT"
        size_based_worker_mem="$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT"
        size_based_scheduler_cpu="$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT"
        size_based_scheduler_mem="$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT"
        size_based_web_server_cpu="$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT"
        size_based_web_server_mem="$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT"
      fi
      echo "  Worker sizing (Composer 2 minimums: 0.5 vCPU, 1.875 GB):"
      prompt_with_default "Worker min count" "$size_based_worker_min" COMPOSER_WORKER_MIN_COUNT
      prompt_with_default "Worker max count" "$size_based_worker_max" COMPOSER_WORKER_MAX_COUNT
      prompt_with_default "Worker CPU (vCPU)" "$size_based_worker_cpu" COMPOSER_WORKER_CPU
      prompt_with_default "Worker memory (GB)" "$size_based_worker_mem" COMPOSER_WORKER_MEMORY_GB
      echo "  Scheduler sizing (Composer 2 minimums: 0.5 vCPU, 1.875 GB):"
      prompt_with_default "Scheduler CPU (vCPU)" "$size_based_scheduler_cpu" COMPOSER_SCHEDULER_CPU
      prompt_with_default "Scheduler memory (GB)" "$size_based_scheduler_mem" COMPOSER_SCHEDULER_MEMORY_GB
      echo "  Web server sizing (Composer 2 minimums: 0.5 vCPU, 1.875 GB):"
      prompt_with_default "Web server CPU (vCPU)" "$size_based_web_server_cpu" COMPOSER_WEB_SERVER_CPU
      prompt_with_default "Web server memory (GB)" "$size_based_web_server_mem" COMPOSER_WEB_SERVER_MEMORY_GB
      ;;
    3)
      prompt_with_default "Existing Composer environment name" "${default_existing_composer:-}" EXISTING_COMPOSER_NAME
      prompt_with_default "Existing Composer environment region (leave blank to use project region)" "${default_existing_composer_location:-}" EXISTING_COMPOSER_LOCATION
      ;;
    *)
      ;;
  esac

  DEPLOY_SMALL_EXTRACTOR="${DEPLOY_SMALL_EXTRACTOR:-$default_deploy_small_extractor}"
  [[ "$DEPLOY_SMALL_EXTRACTOR" != "true" ]] && DEPLOY_SMALL_EXTRACTOR="false"

  SMALL_EXTRACTOR_FUNCTION_NAME="$default_small_extractor_function_name"
  SMALL_EXTRACTOR_SOURCE_ZIP_PATH=""
  SMALL_EXTRACTOR_SOURCE_OBJECT_NAME="$default_small_extractor_object"
  SOURCE_BUCKET_NAME="${SOURCE_BUCKET_NAME:-$default_source_bucket}"

  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    if [[ -z "$SOURCE_BUCKET_NAME" ]]; then
      echo "  ERROR: source_bucket_name is required when deploy_small_extractor=true." >&2
      return 1
    fi
    echo "  Small extractor/JDBC artifacts bucket: gs://$SOURCE_BUCKET_NAME"
    prompt_with_default "Small extractor function name" "$default_small_extractor_function_name" SMALL_EXTRACTOR_FUNCTION_NAME
    prompt_with_default "Small extractor source object path" "$default_small_extractor_object" SMALL_EXTRACTOR_SOURCE_OBJECT_NAME
    if [[ "${OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR:-true}" == "true" ]]; then
      zip_small_extractor_source || return 1
    else
      prompt_with_default "Local path to the small extractor source zip" "${default_small_extractor_zip:-}" SMALL_EXTRACTOR_SOURCE_ZIP_PATH
      if [[ -z "$SMALL_EXTRACTOR_SOURCE_ZIP_PATH" ]]; then
        echo "  ERROR: small_extractor_source_zip_path is required when deploy_small_extractor=true." >&2
        return 1
      fi
    fi
  fi

  BATCH_DATAFLOW_TEMPLATE_GCS_PATH="${default_batch_template_path:-}"
  BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME="$default_batch_template_object"
  BATCH_DATAFLOW_ARTIFACT_REPO_NAME="${default_batch_template_repo:-}"
  if [[ "$DEPLOY_BATCH_DATAFLOW_TEMPLATE" == "true" ]]; then
    if [[ -z "$SOURCE_BUCKET_NAME" ]]; then
      echo "  ERROR: source_bucket_name is required when publishing the batch Dataflow template." >&2
      return 1
    fi
    echo "  Batch Dataflow template bucket: gs://$SOURCE_BUCKET_NAME"
    prompt_with_default "Batch Dataflow template object path" "$default_batch_template_object" BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME
  fi

  STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH="${default_streaming_template_path:-}"
  STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME="$default_streaming_template_object"
  STREAMING_DATAFLOW_ARTIFACT_REPO_NAME="${default_streaming_template_repo:-}"
  if [[ "$DEPLOY_STREAMING_DATAFLOW_TEMPLATE" == "true" ]]; then
    if [[ -z "$SOURCE_BUCKET_NAME" ]]; then
      echo "  ERROR: source_bucket_name is required when publishing the streaming Dataflow template." >&2
      return 1
    fi
    echo "  Streaming Dataflow template bucket: gs://$SOURCE_BUCKET_NAME"
    prompt_with_default "Streaming Dataflow template object path" "$default_streaming_template_object" STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME
  fi

  if [[ "$DEPLOY_BATCH_DATAFLOW_NETWORK" == "true" ]]; then
    echo ""
    echo "=== Batch Dataflow deployment resources ==="
    echo "  These resources give Dataflow private workers stable NAT egress for AWS bastion SSH."
    prompt_with_default "Batch Dataflow VPC name" "${BATCH_DATAFLOW_NETWORK_NAME:-batch-dataflow-vpc}" BATCH_DATAFLOW_NETWORK_NAME
    prompt_with_default "Batch Dataflow subnet name" "${BATCH_DATAFLOW_SUBNET_NAME:-batch-dataflow-subnet}" BATCH_DATAFLOW_SUBNET_NAME
    prompt_with_default "Batch Dataflow subnet CIDR" "${BATCH_DATAFLOW_SUBNET_CIDR:-10.80.0.0/20}" BATCH_DATAFLOW_SUBNET_CIDR
    prompt_with_default "Batch Dataflow router name" "${BATCH_DATAFLOW_ROUTER_NAME:-batch-nat-router}" BATCH_DATAFLOW_ROUTER_NAME
    prompt_with_default "Batch Dataflow NAT name" "${BATCH_DATAFLOW_NAT_NAME:-batch-dataflow-nat}" BATCH_DATAFLOW_NAT_NAME
    prompt_with_default "Batch Dataflow NAT IP name" "${BATCH_DATAFLOW_NAT_IP_NAME:-batch-dataflow-nat-ip}" BATCH_DATAFLOW_NAT_IP_NAME
    prompt_with_default "Batch Dataflow worker firewall rule name" "${BATCH_DATAFLOW_FIREWALL_RULE_NAME:-batch-dataflow-workers-internal}" BATCH_DATAFLOW_FIREWALL_RULE_NAME
  fi
}

prompt_managed_bastion_network_defaults() {
  local prompt_mode="${1:-optional}"
  local default_enabled default_region default_role_arn default_vpc_id
  local default_subnet_id default_subnet_cidr default_subnet_name
  local default_security_group_id default_security_group_name default_ssh_cidrs
  local default_min_available enabled_input shared_oidc_role_arn manifest_shared_oidc_role_arn
  local effective_region effective_role_arn missing_required missing_required_label

  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_network_region" || true)"
  default_role_arn="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_control_plane_role_arn" || true)"
  shared_oidc_role_arn="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_rds_aws_oidc_role_arn" || true)"
  if [[ -z "$shared_oidc_role_arn" ]]; then
    shared_oidc_role_arn="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "aws_oidc_role_arn" || true)"
  fi
  if [[ -z "$shared_oidc_role_arn" ]]; then
    shared_oidc_role_arn="${BATCH_RDS_AWS_OIDC_ROLE_ARN:-${AWS_OIDC_ROLE_ARN:-}}"
  fi
  if [[ -z "$shared_oidc_role_arn" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
    manifest_shared_oidc_role_arn="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "batch-rds-aws-oidc-role-arn" || true)"
    if [[ -z "$manifest_shared_oidc_role_arn" ]]; then
      manifest_shared_oidc_role_arn="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "batch_rds_aws_oidc_role_arn" || true)"
    fi
    if [[ -z "$manifest_shared_oidc_role_arn" ]]; then
      manifest_shared_oidc_role_arn="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "aws_oidc_role_arn" || true)"
    fi
    shared_oidc_role_arn="${manifest_shared_oidc_role_arn:-}"
  fi
  if [[ -z "$default_role_arn" ]]; then
    default_role_arn="$shared_oidc_role_arn"
  fi
  default_vpc_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_vpc_id" || true)"
  default_subnet_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_subnet_id" || true)"
  default_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_subnet_cidr" || true)"
  default_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_subnet_name" || true)"
  default_security_group_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_security_group_id" || true)"
  default_security_group_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_security_group_name" || true)"
  default_ssh_cidrs="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_allowed_ssh_cidrs" || true)"
  default_min_available="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_min_available_ip_count" || true)"
  effective_region="${default_region:-}"
  effective_role_arn="${default_role_arn:-$shared_oidc_role_arn}"
  missing_required=()
  [[ -z "$effective_region" ]] && missing_required+=("batch_jump_host_network_region")
  [[ -z "$effective_role_arn" ]] && missing_required+=("batch_jump_host_control_plane_role_arn or batch-rds-aws-oidc-role-arn")
  [[ -z "$default_subnet_id" ]] && missing_required+=("batch_jump_host_subnet_id")
  [[ -z "$default_security_group_id" ]] && missing_required+=("batch_jump_host_security_group_id")

  if [[ -n "$default_vpc_id" || -n "$default_subnet_id" || -n "$default_security_group_id" ]]; then
    default_enabled="true"
  else
    default_enabled="false"
  fi

  echo ""
  echo "=== Managed batch bastion network defaults ==="
  echo "  This setup can create or reuse the shared AWS bastion subnet and security group."
  echo "  You can do this either during full bootstrap (Option 1) or later with the bastion-only menu option (Option 13)."
  echo "  The control-plane role ARN is used by bootstrap/backend to call AWS APIs."
  echo "  It is not an EC2 instance role requirement on the bastion host itself."
  if [[ -n "$shared_oidc_role_arn" ]]; then
    echo "  Shared batch-rds AWS OIDC role detected (from tfvars, env, or manifest) and will be used by default unless you override it."
  fi
  if [[ "$prompt_mode" == "required" ]]; then
    prompt_managed_bastion_network_fields \
      "$default_region" \
      "$default_role_arn" \
      "$default_vpc_id" \
      "$default_subnet_id" \
      "$default_subnet_name" \
      "$default_subnet_cidr" \
      "$default_security_group_id" \
      "$default_security_group_name" \
      "$default_ssh_cidrs" \
      "$default_min_available"

    if [[ -z "$BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN" && -n "$shared_oidc_role_arn" ]]; then
      BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN="$shared_oidc_role_arn"
    fi

    return 0
  fi
  if (( ${#missing_required[@]} > 0 )); then
    missing_required_label="$(printf '%s, ' "${missing_required[@]}")"
    missing_required_label="${missing_required_label%, }"
    echo "  Required bastion defaults are still missing: ${missing_required_label}"
    echo "  If you skip setup now, the UI cannot create managed bastion hosts for ssh_tunnel mode."
  fi
  read -r -p "Enable shared AWS bastion network setup during this bootstrap run? ($( [[ "$default_enabled" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " enabled_input
  enabled_input="$(to_lower "${enabled_input:-}")"
  if [[ "$default_enabled" == "true" ]]; then
    [[ -z "$enabled_input" || "$enabled_input" == "y" ]] && BOOTSTRAP_MANAGED_BASTION_NETWORK="true" || BOOTSTRAP_MANAGED_BASTION_NETWORK="false"
  else
    [[ "$enabled_input" == "y" ]] && BOOTSTRAP_MANAGED_BASTION_NETWORK="true" || BOOTSTRAP_MANAGED_BASTION_NETWORK="false"
  fi

  if [[ "$BOOTSTRAP_MANAGED_BASTION_NETWORK" != "true" && ${#missing_required[@]} -gt 0 ]]; then
    while true; do
      read -r -p "Missing required bastion defaults. Enable bastion setup now instead? (Y/n): " enabled_input
      enabled_input="$(to_lower "${enabled_input:-y}")"
      if [[ -z "$enabled_input" || "$enabled_input" == "y" ]]; then
        BOOTSTRAP_MANAGED_BASTION_NETWORK="true"
        break
      fi
      if [[ "$enabled_input" == "n" ]]; then
        echo "  Skipping bastion setup. Managed ssh_tunnel bastion creation from the UI will remain unavailable until those defaults are configured."
        break
      fi
    done
  fi

  if [[ "$BOOTSTRAP_MANAGED_BASTION_NETWORK" != "true" ]]; then
    BATCH_JUMP_HOST_NETWORK_REGION=""
    BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN=""
    BATCH_JUMP_HOST_VPC_ID=""
    BATCH_JUMP_HOST_SUBNET_ID=""
    BATCH_JUMP_HOST_SUBNET_CIDR=""
    BATCH_JUMP_HOST_SUBNET_NAME=""
    BATCH_JUMP_HOST_SECURITY_GROUP_ID=""
    BATCH_JUMP_HOST_SECURITY_GROUP_NAME=""
    return 0
  fi

  prompt_managed_bastion_network_fields \
    "$default_region" \
    "$default_role_arn" \
    "$default_vpc_id" \
    "$default_subnet_id" \
    "$default_subnet_name" \
    "$default_subnet_cidr" \
    "$default_security_group_id" \
    "$default_security_group_name" \
    "$default_ssh_cidrs" \
    "$default_min_available"

  if [[ -z "$BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN" && -n "$shared_oidc_role_arn" ]]; then
    BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN="$shared_oidc_role_arn"
  fi

  if [[ -z "$BATCH_JUMP_HOST_NETWORK_REGION" || -z "$BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN" || -z "$BATCH_JUMP_HOST_VPC_ID" ]]; then
    echo "  ERROR: region, VPC ID, and an AWS API role ARN are required for managed bastion bootstrap." >&2
    echo "         You can provide a bastion-specific role ARN or rely on batch-rds-aws-oidc-role-arn." >&2
    return 1
  fi
}

apply_control_plane_phase() {
  local phase_label="$1"
  shift || true
  local before_state="" after_state=""

  before_state="$(mktemp)"
  after_state="$(mktemp)"
  capture_workspace_state_snapshot "$CONTROL_PLANE_WORKSPACE" "$before_state"
  apply_tfvars \
    "$CONTROL_PLANE_WORKSPACE" \
    "terraform.control-plane.auto.tfvars" \
    "$@"
  capture_workspace_state_snapshot "$CONTROL_PLANE_WORKSPACE" "$after_state"
  print_workspace_state_diff_summary "$CONTROL_PLANE_WORKSPACE" "$before_state" "$after_state" "$phase_label"
  rm -f "${before_state:-}" "${after_state:-}"
}

print_control_plane_rerun_summary() {
  local sql_action orchestrator_action frontend_action connector_action
  local composer_action small_extractor_action composer_name

  case "$REUSE_SQL" in
    true)  sql_action="reuse existing" ;;
    false) sql_action="create missing or recreate unhealthy" ;;
    *)     sql_action="undetermined" ;;
  esac

  case "$REUSE_ORCHESTRATOR" in
    true)  orchestrator_action="reuse existing" ;;
    false) orchestrator_action="create missing or recreate unhealthy" ;;
    *)     orchestrator_action="undetermined" ;;
  esac

  case "$REUSE_FRONTEND" in
    true)  frontend_action="reuse existing" ;;
    false) frontend_action="create missing or recreate unhealthy" ;;
    *)     frontend_action="undetermined" ;;
  esac

  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" && "$CREATE_ORCHESTRATOR_VPC_CONNECTOR" == "true" ]]; then
    if gcp_vpc_connector_exists "$ORCHESTRATOR_VPC_CONNECTOR_NAME" "$REGION" "$PROJECT_ID"; then
      connector_action="reuse existing or update in place"
    else
      connector_action="create missing"
    fi
  elif [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" ]]; then
    connector_action="reuse existing external connector"
  else
    connector_action="not used"
  fi

  if [[ "$DEPLOY_COMPOSER" == "true" ]]; then
    composer_name="${COMPOSER_ENV_NAME:-$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name" || true)}"
    if [[ -n "$composer_name" ]] && gcloud composer environments describe "$composer_name" \
      --location="$REGION" --project="$PROJECT_ID" --format="value(name)" >/dev/null 2>&1; then
      composer_action="reuse existing or update in place"
    else
      composer_action="create missing"
    fi
  elif [[ -n "$EXISTING_COMPOSER_NAME" ]]; then
    composer_action="reuse existing external environment"
  else
    composer_action="skipped"
  fi

  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    if gcp_cloud_function_exists "$SMALL_EXTRACTOR_FUNCTION_NAME" "$REGION" "$PROJECT_ID"; then
      small_extractor_action="reuse existing or update in place"
    else
      small_extractor_action="create missing"
    fi
  else
    small_extractor_action="skipped"
  fi

  echo "=== Planned resource actions ==="
  echo "  Cloud SQL            : $sql_action"
  echo "  Orchestrator service : $orchestrator_action"
  echo "  Frontend service     : $frontend_action"
  echo "  VPC connector        : $connector_action"
  echo "  Composer             : $composer_action"
  echo "  Small extractor      : $small_extractor_action"
  echo ""
}

print_control_plane_phase_failure_remediation() {
  local phase_key="$1"
  echo ""
  echo "Remediation:"
  case "$phase_key" in
    control-plane-core)
      echo "  - Fix the reported error, then rerun Option 1."
      echo "  - Successful shared/stateful resources were kept intentionally."
      echo "  - Use Option 4 or 5 only if you want an explicit full reset."
      ;;
    small-extractor)
      echo "  - Fix the small extractor packaging/deployment issue, then rerun Option 1."
      echo "  - If the control plane is already up, rerunning Option 1 is safe."
      ;;
    composer)
      echo "  - Fix the Composer-specific issue, then rerun Option 1 or Option 11."
      echo "  - Use Option 11 when only Composer needs to be retried."
      ;;
    composer-variables)
      echo "  - Verify the Composer environment is healthy and reachable, then rerun Option 1."
      echo "  - You can also set the Airflow variables manually in Composer."
      ;;
    *)
      echo "  - Fix the reported error, then rerun the relevant bootstrap option."
      ;;
  esac
}

maybe_rollback_control_plane_phase() {
  local phase_key="$1"
  local prompt_label="$2"
  shift 2 || true
  local targets=("$@")
  local rollback_confirm

  if [[ "$CONTROL_PLANE_INTERACTIVE_APPROVALS" != "true" ]]; then
    echo "Skipping rollback prompt for failed phase '${prompt_label}' because interactive approvals are disabled." >&2
    return 0
  fi

  [[ ${#targets[@]} -gt 0 ]] || return 0

  echo ""
  read -r -p "Rollback resources created in this failed phase (${prompt_label})? (y/N): " rollback_confirm
  if [[ "$(to_lower "${rollback_confirm:-}")" != "y" ]]; then
    echo "Leaving resources from the failed phase in place."
    return 0
  fi

  echo "Rolling back phase '${prompt_label}' ..."
  if destroy_tfvars \
    "$CONTROL_PLANE_WORKSPACE" \
    "terraform.control-plane.auto.tfvars" \
    "${targets[@]}"; then
    echo "Rollback completed for phase '${prompt_label}'."
  else
    echo "WARNING: rollback failed for phase '${prompt_label}'. Review Terraform output and clean up manually if needed." >&2
  fi
}

handle_control_plane_phase_failure() {
  local phase_key="$1"
  local prompt_label="$2"
  local rollback_mode="$3"
  shift 3 || true
  local targets=("$@")

  echo ""
  echo "Phase failed: ${prompt_label}" >&2
  print_control_plane_phase_failure_remediation "$phase_key"

  case "$rollback_mode" in
    prompt)
      maybe_rollback_control_plane_phase "$phase_key" "$prompt_label" "${targets[@]}"
      ;;
    never|*)
      echo "Rollback is not offered automatically for this phase."
      ;;
  esac

  return 1
}

tfvars_read_value() {
  local file_path="$1"
  local key="$2"
  local line raw

  [[ -f "$file_path" ]] || return 0
  line="$(grep -E "^${key}[[:space:]]*=" "$file_path" | head -n 1 || true)"
  [[ -n "$line" ]] || return 0
  raw="${line#*=}"
  raw="$(printf '%s' "$raw" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//')"
  raw="${raw#\"}"
  raw="${raw%\"}"
  printf '%s' "$raw"
}

upsert_tfvars_string() {
  local tfvars_file="$1"
  local key="$2"
  local value="$3"
  local tmp_file
  tmp_file="$(mktemp)"

  if grep -q "^[[:space:]]*${key}[[:space:]]*=" "$tfvars_file"; then
    awk -v key="$key" -v value="$value" '
      BEGIN { pattern = "^[[:space:]]*" key "[[:space:]]*="; replaced = 0 }
      $0 ~ pattern {
        if (!replaced) {
          print key " = \"" value "\""
          replaced = 1
        }
        next
      }
      { print }
    ' "$tfvars_file" > "$tmp_file"
  else
    cat "$tfvars_file" > "$tmp_file"
    printf '\n%s = "%s"\n' "$key" "$value" >> "$tmp_file"
  fi

  mv "$tmp_file" "$tfvars_file"
}

upsert_tfvars_bool() {
  local tfvars_file="$1"
  local key="$2"
  local value="$3"
  local tmp_file
  tmp_file="$(mktemp)"

  if grep -q "^[[:space:]]*${key}[[:space:]]*=" "$tfvars_file"; then
    awk -v key="$key" -v value="$value" '
      BEGIN { pattern = "^[[:space:]]*" key "[[:space:]]*="; replaced = 0 }
      $0 ~ pattern {
        if (!replaced) {
          print key " = " value
          replaced = 1
        }
        next
      }
      { print }
    ' "$tfvars_file" > "$tmp_file"
  else
    cat "$tfvars_file" > "$tmp_file"
    printf '\n%s = %s\n' "$key" "$value" >> "$tmp_file"
  fi

  mv "$tmp_file" "$tfvars_file"
}

ensure_orchestrator_jwt_secret() {
  local project_id="$1"
  local tfvars_file="$2"
  local pipeline_prefix jwt_secret_id jwt_secret_value

  pipeline_prefix="$(tfvars_read_value "$tfvars_file" "pipeline_prefix" 2>/dev/null || true)"
  [[ -z "$pipeline_prefix" ]] && pipeline_prefix="streaming"
  pipeline_prefix="$(to_lower "$pipeline_prefix")"
  jwt_secret_id="${pipeline_prefix}-${project_id}-jwt-secret"

  if gcloud secrets describe "$jwt_secret_id" --project="$project_id" >/dev/null 2>&1; then
    if gcloud secrets versions access latest --secret="$jwt_secret_id" --project="$project_id" >/dev/null 2>&1; then
      echo "JWT secret present in Secret Manager: $jwt_secret_id"
      return 0
    fi
  fi

  jwt_secret_value="$(
    cd "$TF_DIR"
    terraform init >/dev/null 2>&1 || true
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
    terraform output -raw jwt_secret 2>/dev/null || true
  )"

  if [[ -z "$jwt_secret_value" ]]; then
    jwt_secret_value="$(python3 - <<'PY'
import secrets
print(secrets.token_urlsafe(48))
PY
)"
  fi

  if ! gcloud secrets describe "$jwt_secret_id" --project="$project_id" >/dev/null 2>&1; then
    gcloud secrets create "$jwt_secret_id" \
      --replication-policy="automatic" \
      --project="$project_id" >/dev/null
  fi

  printf '%s' "$jwt_secret_value" | gcloud secrets versions add "$jwt_secret_id" \
    --data-file=- \
    --project="$project_id" >/dev/null

  echo "JWT secret created or backfilled in Secret Manager: $jwt_secret_id"
}

update_orchestrator_connector_name_in_tfvars() {
  local tfvars_file="$1"
  local tmp_file
  tmp_file="$(mktemp)"

  if grep -q '^orchestrator_vpc_connector_name = ' "$tfvars_file"; then
    awk -v connector_name="$ORCHESTRATOR_VPC_CONNECTOR_NAME" '
      /^orchestrator_vpc_connector_name = / { print "orchestrator_vpc_connector_name = \"" connector_name "\""; next }
      { print }
    ' "$tfvars_file" > "$tmp_file"
  else
    cat "$tfvars_file" > "$tmp_file"
    printf '\norchestrator_vpc_connector_name = "%s"\n' "$ORCHESTRATOR_VPC_CONNECTOR_NAME" >> "$tmp_file"
  fi

  mv "$tmp_file" "$tfvars_file"
}

update_control_plane_images_in_tfvars() {
  local tfvars_file="$1"
  local backend_image="$2"
  local frontend_image="$3"
  local tmp_file
  tmp_file="$(mktemp)"

  awk -v backend_image="$backend_image" -v frontend_image="$frontend_image" '
    BEGIN {
      saw_orchestrator = 0
      saw_frontend = 0
    }
    /^[[:space:]]*orchestrator_image[[:space:]]*=/ {
      if (!saw_orchestrator) {
        print "orchestrator_image = \"" backend_image "\""
        saw_orchestrator = 1
      }
      next
    }
    /^[[:space:]]*frontend_image[[:space:]]*=/ {
      if (!saw_frontend) {
        print "frontend_image = \"" frontend_image "\""
        saw_frontend = 1
      }
      next
    }
    { print }
    END {
      if (!saw_orchestrator) print "orchestrator_image = \"" backend_image "\""
      if (!saw_frontend) print "frontend_image = \"" frontend_image "\""
    }
  ' "$tfvars_file" > "$tmp_file"

  mv "$tmp_file" "$tfvars_file"
}

update_control_plane_selected_images_in_tfvars() {
  local tfvars_file="$1"
  local deploy_component="$2"
  local backend_image="$3"
  local frontend_image="$4"
  local tmp_file
  tmp_file="$(mktemp)"

  awk \
    -v deploy_component="$deploy_component" \
    -v backend_image="$backend_image" \
    -v frontend_image="$frontend_image" '
    BEGIN {
      update_backend = (deploy_component == "backend" || deploy_component == "both")
      update_frontend = (deploy_component == "frontend" || deploy_component == "both")
      saw_orchestrator = 0
      saw_frontend = 0
    }
    /^[[:space:]]*orchestrator_image[[:space:]]*=/ {
      if (!saw_orchestrator) {
        if (update_backend) {
          print "orchestrator_image = \"" backend_image "\""
        } else {
          print
        }
        saw_orchestrator = 1
      }
      next
    }
    /^[[:space:]]*frontend_image[[:space:]]*=/ {
      if (!saw_frontend) {
        if (update_frontend) {
          print "frontend_image = \"" frontend_image "\""
        } else {
          print
        }
        saw_frontend = 1
      }
      next
    }
    { print }
    END {
      if (update_backend && !saw_orchestrator) print "orchestrator_image = \"" backend_image "\""
      if (update_frontend && !saw_frontend) print "frontend_image = \"" frontend_image "\""
    }
  ' "$tfvars_file" > "$tmp_file"

  mv "$tmp_file" "$tfvars_file"
}

update_control_plane_service_names_in_tfvars() {
  local tfvars_file="$1"
  local orchestrator_name="$2"
  local frontend_name="$3"
  local tmp_file
  tmp_file="$(mktemp)"

  awk -v orchestrator_name="$orchestrator_name" -v frontend_name="$frontend_name" '
    BEGIN {
      saw_orchestrator = 0
      saw_frontend = 0
    }
    /^[[:space:]]*orchestrator_service_name[[:space:]]*=/ {
      if (!saw_orchestrator) {
        print "orchestrator_service_name = \"" orchestrator_name "\""
        saw_orchestrator = 1
      }
      next
    }
    /^[[:space:]]*frontend_service_name[[:space:]]*=/ {
      if (!saw_frontend) {
        print "frontend_service_name = \"" frontend_name "\""
        saw_frontend = 1
      }
      next
    }
    { print }
    END {
      if (!saw_orchestrator) print "orchestrator_service_name = \"" orchestrator_name "\""
      if (!saw_frontend) print "frontend_service_name = \"" frontend_name "\""
    }
  ' "$tfvars_file" > "$tmp_file"

  mv "$tmp_file" "$tfvars_file"
}

reset_control_plane_name_defaults_in_tfvars() {
  local tfvars_file="$1"
  local project_id="$2"
  local project_prefix="$3"
  local pipeline_prefix="$4"
  local base_orchestrator_service_name base_frontend_service_name base_connector_name
  local tmp_file

  [[ -f "$tfvars_file" ]] || return 0

  base_orchestrator_service_name="$(build_orchestrator_service_name "$project_id" "$project_prefix" "$pipeline_prefix")"
  base_frontend_service_name="$(build_frontend_service_name "$project_id" "$project_prefix" "$pipeline_prefix")"
  base_connector_name="$(build_orchestrator_connector_name "$project_prefix" "$pipeline_prefix")"

  tmp_file="$(mktemp)"
  awk \
    -v orchestrator_name="$base_orchestrator_service_name" \
    -v frontend_name="$base_frontend_service_name" \
    -v connector_name="$base_connector_name" \
    '
      BEGIN {
        saw_orchestrator = 0
        saw_frontend = 0
        saw_connector = 0
      }
      /^[[:space:]]*orchestrator_service_name[[:space:]]*=/ {
        if (!saw_orchestrator) {
          print "orchestrator_service_name = \"" orchestrator_name "\""
          saw_orchestrator = 1
        }
        next
      }
      /^[[:space:]]*frontend_service_name[[:space:]]*=/ {
        if (!saw_frontend) {
          print "frontend_service_name = \"" frontend_name "\""
          saw_frontend = 1
        }
        next
      }
      /^orchestrator_vpc_connector_name = / {
        print "orchestrator_vpc_connector_name = \"" connector_name "\""
        saw_connector = 1
        next
      }
      { print }
      END {
        if (!saw_orchestrator) print "orchestrator_service_name = \"" orchestrator_name "\""
        if (!saw_frontend) print "frontend_service_name = \"" frontend_name "\""
        if (!saw_connector) print "orchestrator_vpc_connector_name = \"" connector_name "\""
      }
    ' "$tfvars_file" > "$tmp_file"

  mv "$tmp_file" "$tfvars_file"
  echo "Reset control-plane default names in tfvars to base values."
}

generate_fresh_connector_name() {
  local base suffix
  base="$(build_orchestrator_connector_name "${PROJECT_PREFIX:-project}" "${PIPELINE_PREFIX:-project-pipe}")"
  suffix="$(date +%H%M%S)"
  suffix="${suffix:2:4}"
  ORCHESTRATOR_VPC_CONNECTOR_NAME="$(printf '%s%s' "$base" "$suffix" | cut -c1-20)"
}

delete_connector_if_exists() {
  local connector_name="$1"
  local attempts=0

  if ! gcloud compute networks vpc-access connectors describe "$connector_name" \
    --region="$REGION" \
    --project="$PROJECT_ID" \
    >/dev/null 2>&1; then
    return 0
  fi

  echo "Deleting connector '$connector_name' in $REGION ..."
  gcloud compute networks vpc-access connectors delete "$connector_name" \
    --region="$REGION" \
    --project="$PROJECT_ID" \
    --quiet >/dev/null || true

  until ! gcloud compute networks vpc-access connectors describe "$connector_name" \
    --region="$REGION" \
    --project="$PROJECT_ID" \
    >/dev/null 2>&1; do
    attempts=$((attempts + 1))
    if [[ $attempts -ge 24 ]]; then
      echo "Connector '$connector_name' did not delete within timeout." >&2
      return 1
    fi
    sleep 5
  done
  return 0
}

infer_artifact_repo_name_from_tfvars() {
  local image_uri repo_part tfvars_project_prefix tfvars_pipeline_prefix
  local derived_default_repo
  tfvars_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
  tfvars_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"
  if [[ -z "$tfvars_project_prefix" || -z "$tfvars_pipeline_prefix" ]]; then
    derived_default_repo="repo-streaming"
  else
    derived_default_repo="$(build_artifact_repo_name "$tfvars_project_prefix" "$tfvars_pipeline_prefix")"
  fi

  image_uri="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_image")"
  if [[ -z "$image_uri" ]]; then
    echo "$derived_default_repo"
    return 0
  fi

  # Expected format: <region>-docker.pkg.dev/<project>/<repo>/<image>:<tag>
  if [[ "$image_uri" != *"docker.pkg.dev/"* ]]; then
    echo "$derived_default_repo"
    return 0
  fi
  repo_part="$(printf '%s' "$image_uri" | awk -F'/' '{print $3}')"
  if [[ -n "$repo_part" ]]; then
    echo "$repo_part"
  else
    echo "$derived_default_repo"
  fi
}

delete_artifact_registry_repo_if_exists() {
  local repo_name="$1"
  if gcloud artifacts repositories describe "$repo_name" \
    --project="$PROJECT_ID" \
    --location="$REGION" \
    >/dev/null 2>&1; then
    echo "Deleting Artifact Registry repo '$repo_name' in $REGION..."
    gcloud artifacts repositories delete "$repo_name" \
      --project="$PROJECT_ID" \
      --location="$REGION" \
      --quiet
  else
    echo "Artifact Registry repo '$repo_name' not found in $REGION (skipping)."
  fi
}

delete_cloudbuild_source_bucket_if_exists() {
  local project_id="$1"
  local bucket_name
  bucket_name="${project_id}_cloudbuild"

  if ! gcloud storage buckets describe "gs://${bucket_name}" --project="$project_id" >/dev/null 2>&1; then
    echo "Cloud Build source bucket 'gs://${bucket_name}' not found (skipping)."
    return 0
  fi

  echo "Deleting Cloud Build source bucket 'gs://${bucket_name}' and all contained objects..."
  gcloud storage rm --recursive "gs://${bucket_name}" >/dev/null || true
  gcloud storage buckets delete "gs://${bucket_name}" --project="$project_id" --quiet >/dev/null || true
}

delete_project_pipeline_secrets() {
  local project_id="$1"
  local pipeline_prefix="$2"
  local secret_prefix secrets_file secret_count
  local secret_name

  secret_prefix="${pipeline_prefix}-${project_id}-"
  secrets_file="$(mktemp)"

  gcloud secrets list \
    --project="$project_id" \
    --format="value(name)" 2>/dev/null \
    | grep -E "^${secret_prefix}" >"$secrets_file" || true

  secret_count="$(wc -l < "$secrets_file" | tr -d ' ')"
  if [[ "$secret_count" == "0" ]]; then
    echo "No matching secrets found for prefix: ${secret_prefix}"
    rm -f "$secrets_file"
    return 0
  fi

  echo "Found ${secret_count} secret(s) matching prefix '${secret_prefix}':"
  sed 's/^/  - /' "$secrets_file"
  read -r -p "Delete these secrets now? This cannot be undone. (y/N): " delete_confirm
  if [[ "$(to_lower "${delete_confirm}")" != "y" ]]; then
    echo "Secret deletion skipped."
    rm -f "$secrets_file"
    return 0
  fi

  while IFS= read -r secret_name; do
    [[ -z "$secret_name" ]] && continue
    echo "Deleting secret: $secret_name"
    gcloud secrets delete "$secret_name" --project="$project_id" --quiet >/dev/null || true
  done < "$secrets_file"

  rm -f "$secrets_file"
}

capture_workspace_state_snapshot() {
  local workspace="$1"
  local output_file="$2"
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    terraform workspace select -or-create "$workspace" >/dev/null
    terraform state list 2>/dev/null | sort -u >"$output_file" || true
  )
}

print_workspace_state_diff_summary() {
  local workspace="$1"
  local before_file="$2"
  local after_file="$3"
  local action_label="${4:-changes}"
  local added_file removed_file
  added_file="$(mktemp)"
  removed_file="$(mktemp)"

  comm -13 "$before_file" "$after_file" >"$added_file" || true
  comm -23 "$before_file" "$after_file" >"$removed_file" || true

  echo
  echo "Terraform state summary for workspace '$workspace' ($action_label):"
  if [[ -s "$added_file" ]]; then
    echo "  Deployed/Created:"
    sed 's/^/    - /' "$added_file"
  else
    echo "  Deployed/Created: none"
  fi

  if [[ -s "$removed_file" ]]; then
    echo "  Destroyed/Removed:"
    sed 's/^/    - /' "$removed_file"
  else
    echo "  Destroyed/Removed: none"
  fi

  rm -f "$added_file" "$removed_file"
}

detect_platform() {
  local uname_out
  uname_out="$(uname -s 2>/dev/null || echo unknown)"
  case "${uname_out}" in
    Darwin*) echo "macos" ;;
    Linux*) echo "linux" ;;
    MINGW*|MSYS*|CYGWIN*|Windows_NT) echo "windows" ;;
    *) echo "unknown" ;;
  esac
}

is_wsl() {
  grep -qiE "(microsoft|wsl)" /proc/version 2>/dev/null
}

open_url_in_browser() {
  local url="$1"
  local platform
  platform="$(detect_platform)"

  case "$platform" in
    macos)
      open "$url" >/dev/null 2>&1 || true
      ;;
    linux)
      if command -v xdg-open >/dev/null 2>&1; then
        xdg-open "$url" >/dev/null 2>&1 || true
      fi
      ;;
    windows)
      if command -v cmd.exe >/dev/null 2>&1; then
        cmd.exe /c start "" "$url" >/dev/null 2>&1 || true
      fi
      ;;
  esac
}

update_backend_allowed_origins_file() {
  local frontend_url="${1:-}"

  mkdir -p "$(dirname "$BACKEND_ALLOWED_ORIGINS_FILE")"

  if [[ -n "$frontend_url" ]]; then
    cat > "$BACKEND_ALLOWED_ORIGINS_FILE" <<EOF
[
  "http://localhost:5173",
  "http://localhost:3000",
  "$frontend_url"
]
EOF
  else
    cat > "$BACKEND_ALLOWED_ORIGINS_FILE" <<'EOF'
[
  "http://localhost:5173",
  "http://localhost:3000"
]
EOF
  fi

  echo "Updated backend CORS origins file: $BACKEND_ALLOWED_ORIGINS_FILE"
}

scale_down_cloud_run_service() {
  local service_name="$1"
  if ! gcloud run services describe "$service_name" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
    echo "Service not found (skipping): $service_name"
    return 0
  fi

  echo "Scaling down service to min instances 0: $service_name"
  gcloud run services update "$service_name" \
    --region="$REGION" \
    --project="$PROJECT_ID" \
    --min-instances=0 \
    >/dev/null
}

scale_up_cloud_run_service() {
  local service_name="$1"
  if ! gcloud run services describe "$service_name" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
    echo "Service not found (skipping): $service_name"
    return 0
  fi

  echo "Scaling up service to min instances 1: $service_name"
  gcloud run services update "$service_name" \
    --region="$REGION" \
    --project="$PROJECT_ID" \
    --min-instances=1 \
    >/dev/null
}

start_control_plane_services_non_destructive() {
  scale_up_cloud_run_service "$ORCHESTRATOR_SERVICE_NAME"
  scale_up_cloud_run_service "$FRONTEND_SERVICE_NAME"
  echo "Control-plane services kept in place and scaled up (min instances = 1)."
}

stop_control_plane_services_non_destructive() {
  scale_down_cloud_run_service "$ORCHESTRATOR_SERVICE_NAME"
  scale_down_cloud_run_service "$FRONTEND_SERVICE_NAME"
  echo "Control-plane services kept in place and scaled to zero baseline (min instances = 0)."
}

have_sudo() {
  command -v sudo >/dev/null 2>&1
}

install_terraform_macos() {
  if ! command -v brew >/dev/null 2>&1; then
    echo "Homebrew is required on macOS to auto-install terraform." >&2
    return 1
  fi
  brew install terraform
}

install_gcloud_macos() {
  if ! command -v brew >/dev/null 2>&1; then
    echo "Homebrew is required on macOS to auto-install gcloud CLI." >&2
    return 1
  fi
  brew install --cask google-cloud-sdk
}

install_terraform_linux_binary_fallback() {
  local version arch zip_arch tmpdir zip_file install_target
  version="${TERRAFORM_VERSION:-1.9.8}"
  arch="$(uname -m)"
  case "$arch" in
    x86_64|amd64) zip_arch="amd64" ;;
    aarch64|arm64) zip_arch="arm64" ;;
    *)
      echo "Unsupported architecture for Terraform binary fallback: $arch" >&2
      return 1
      ;;
  esac

  tmpdir="$(mktemp -d)"
  zip_file="$tmpdir/terraform.zip"
  install_target="/usr/local/bin"

  curl -fsSL -o "$zip_file" "https://releases.hashicorp.com/terraform/${version}/terraform_${version}_linux_${zip_arch}.zip"
  if have_sudo; then
    sudo unzip -o "$zip_file" -d "$install_target"
    sudo chmod +x "$install_target/terraform"
  else
    unzip -o "$zip_file" -d "$install_target"
    chmod +x "$install_target/terraform"
  fi

  rm -rf "$tmpdir"
}

install_terraform_linux() {
  if command -v apt-get >/dev/null 2>&1; then
    local codename
    codename="$(lsb_release -cs 2>/dev/null || true)"
    if [[ -z "$codename" ]]; then
      codename="$(awk -F= '/^VERSION_CODENAME=/{print $2}' /etc/os-release 2>/dev/null || true)"
    fi
    codename="${codename:-stable}"

    if have_sudo; then
      sudo apt-get update
      sudo apt-get install -y apt-transport-https ca-certificates curl gnupg lsb-release unzip
      curl -fsSL https://apt.releases.hashicorp.com/gpg | sudo gpg --dearmor -o /usr/share/keyrings/hashicorp-archive-keyring.gpg
      echo "deb [signed-by=/usr/share/keyrings/hashicorp-archive-keyring.gpg] https://apt.releases.hashicorp.com ${codename} main" \
        | sudo tee /etc/apt/sources.list.d/hashicorp.list >/dev/null
      sudo apt-get update
      if ! sudo apt-get install -y terraform; then
        echo "Apt install failed; trying Terraform binary fallback..."
        install_terraform_linux_binary_fallback
      fi
    else
      apt-get update
      apt-get install -y apt-transport-https ca-certificates curl gnupg lsb-release unzip
      curl -fsSL https://apt.releases.hashicorp.com/gpg | gpg --dearmor -o /usr/share/keyrings/hashicorp-archive-keyring.gpg
      echo "deb [signed-by=/usr/share/keyrings/hashicorp-archive-keyring.gpg] https://apt.releases.hashicorp.com ${codename} main" \
        > /etc/apt/sources.list.d/hashicorp.list
      apt-get update
      if ! apt-get install -y terraform; then
        echo "Apt install failed; trying Terraform binary fallback..."
        install_terraform_linux_binary_fallback
      fi
    fi
    return 0
  fi
  if command -v dnf >/dev/null 2>&1; then
    if have_sudo; then sudo dnf install -y terraform; else dnf install -y terraform; fi
    return $?
  fi
  if command -v yum >/dev/null 2>&1; then
    if have_sudo; then sudo yum install -y terraform; else yum install -y terraform; fi
    return $?
  fi
  echo "Unsupported Linux package manager for terraform auto-install." >&2
  return 1
}

install_gcloud_linux() {
  if command -v apt-get >/dev/null 2>&1; then
    if have_sudo; then
      sudo apt-get update
      sudo apt-get install -y apt-transport-https ca-certificates gnupg curl
      echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" | sudo tee /etc/apt/sources.list.d/google-cloud-sdk.list >/dev/null
      curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | sudo gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg
      sudo apt-get update
      sudo apt-get install -y google-cloud-cli
    else
      apt-get update
      apt-get install -y apt-transport-https ca-certificates gnupg curl
      echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" > /etc/apt/sources.list.d/google-cloud-sdk.list
      curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg
      apt-get update
      apt-get install -y google-cloud-cli
    fi
    return $?
  fi
  if command -v dnf >/dev/null 2>&1 || command -v yum >/dev/null 2>&1; then
    echo "Auto-install for gcloud on this Linux distro is not scripted here."
    echo "Install manually: https://cloud.google.com/sdk/docs/install"
    return 1
  fi
  echo "Unsupported Linux package manager for gcloud auto-install." >&2
  return 1
}

install_with_winget() {
  local package_id="$1"
  winget install --id "$package_id" -e --accept-package-agreements --accept-source-agreements
}

install_terraform_windows() {
  if command -v winget >/dev/null 2>&1; then
    install_with_winget "Hashicorp.Terraform"
    return $?
  fi
  if command -v choco >/dev/null 2>&1; then
    choco install terraform -y
    return $?
  fi
  if command -v scoop >/dev/null 2>&1; then
    scoop install terraform
    return $?
  fi
  echo "No supported Windows package manager found (winget/choco/scoop)." >&2
  return 1
}

install_gcloud_windows() {
  if command -v winget >/dev/null 2>&1; then
    install_with_winget "Google.CloudSDK"
    return $?
  fi
  if command -v choco >/dev/null 2>&1; then
    choco install gcloudsdk -y
    return $?
  fi
  if command -v scoop >/dev/null 2>&1; then
    scoop install gcloud
    return $?
  fi
  echo "No supported Windows package manager found (winget/choco/scoop)." >&2
  return 1
}

install_python_venv_support_linux() {
  local python_cmd pkg_exact pkg_fallback
  if ! command -v apt-get >/dev/null 2>&1; then
    echo "Auto-install for python venv support is only implemented for apt-based Linux." >&2
    return 1
  fi

  if ! python_cmd="$(get_python_cmd)"; then
    echo "Python executable not found while trying to install venv support." >&2
    return 1
  fi

  pkg_exact="$("$python_cmd" - <<'PY'
import sys
print(f"python{sys.version_info.major}.{sys.version_info.minor}-venv")
PY
)"
  pkg_fallback="python3-venv"

  if have_sudo; then
    sudo apt-get update
    if ! sudo apt-get install -y "$pkg_exact"; then
      sudo apt-get install -y "$pkg_fallback"
    fi
  else
    apt-get update
    if ! apt-get install -y "$pkg_exact"; then
      apt-get install -y "$pkg_fallback"
    fi
  fi
}

install_command() {
  local cmd="$1"
  local platform="$2"

  case "$platform" in
    macos)
      if [[ "$cmd" == "terraform" ]]; then install_terraform_macos; else install_gcloud_macos; fi
      ;;
    linux)
      if [[ "$cmd" == "terraform" ]]; then install_terraform_linux; else install_gcloud_linux; fi
      ;;
    windows)
      if [[ "$cmd" == "terraform" ]]; then install_terraform_windows; else install_gcloud_windows; fi
      ;;
    *)
      echo "Unsupported platform for auto-install: $platform" >&2
      return 1
      ;;
  esac
}

ensure_required_commands() {
  local platform missing=()
  platform="$(detect_platform)"

  if [[ "$platform" == "linux" ]] && is_wsl; then
    echo "Detected WSL/Linux shell on a Windows host."
    echo "Tool installation will follow Linux/WSL flow for this shell environment."
  fi

  command -v terraform >/dev/null 2>&1 || missing+=("terraform")
  command -v gcloud >/dev/null 2>&1 || missing+=("gcloud")

  if [[ ${#missing[@]} -eq 0 ]]; then
    return 0
  fi

  echo "Missing required tools: ${missing[*]}"
  read -r -p "Attempt to install missing tools automatically on $platform? (y/N): " AUTO_INSTALL
  if [[ "$(to_lower "${AUTO_INSTALL}")" != "y" ]]; then
    echo "Install required tools manually and rerun script." >&2
    exit 1
  fi

  local tool log_file
  for tool in "${missing[@]}"; do
    echo "Installing $tool..."
    log_file="$(mktemp)"
    if ! install_command "$tool" "$platform" >"$log_file" 2>&1; then
      echo "Failed to install $tool automatically. Please install it manually." >&2
      echo "Installer output for $tool:" >&2
      sed 's/^/  /' "$log_file" >&2
      rm -f "$log_file"
      exit 1
    fi
    rm -f "$log_file"
  done

  # Re-check
  require_cmd terraform
  require_cmd gcloud
}

load_permission_matrix_roles() {
  local py_cmd
  if [[ ! -f "$PERMISSION_MATRIX_FILE" ]]; then
    echo "Permission matrix file not found: $PERMISSION_MATRIX_FILE" >&2
    exit 1
  fi

  if ! py_cmd="$(get_python_cmd)"; then
    echo "Python is required to parse permission matrix: $PERMISSION_MATRIX_FILE" >&2
    exit 1
  fi

  local deployer_roles_raw cloud_build_roles_raw
  deployer_roles_raw="$(
    "$py_cmd" - <<'PY' "$PERMISSION_MATRIX_FILE"
import json, sys
p = sys.argv[1]
with open(p, "r", encoding="utf-8") as f:
    d = json.load(f)
for r in d.get("bootstrap", {}).get("deployer_project_roles", []):
    print(r)
PY
  )"
  cloud_build_roles_raw="$(
    "$py_cmd" - <<'PY' "$PERMISSION_MATRIX_FILE"
import json, sys
p = sys.argv[1]
with open(p, "r", encoding="utf-8") as f:
    d = json.load(f)
for r in d.get("bootstrap", {}).get("cloud_build_custom_project_roles", []):
    print(r)
PY
  )"

  if [[ -z "$deployer_roles_raw" || -z "$cloud_build_roles_raw" ]]; then
    echo "Permission matrix bootstrap role definitions are missing or empty in $PERMISSION_MATRIX_FILE" >&2
    exit 1
  fi

  required_deployer_roles=()
  while IFS= read -r role; do
    role="${role//$'\r'/}"   # strip CRLF from Windows Git checkout
    [[ -n "$role" ]] && required_deployer_roles+=("$role")
  done <<EOF
$deployer_roles_raw
EOF

  required_cloud_build_roles=()
  while IFS= read -r role; do
    role="${role//$'\r'/}"   # strip CRLF from Windows Git checkout
    [[ -n "$role" ]] && required_cloud_build_roles+=("$role")
  done <<EOF
$cloud_build_roles_raw
EOF
}

get_python_cmd() {
  if command -v python3 >/dev/null 2>&1; then
    echo "python3"
    return 0
  fi
  if command -v python >/dev/null 2>&1; then
    echo "python"
    return 0
  fi
  if command -v py >/dev/null 2>&1; then
    echo "py"
    return 0
  fi
  return 1
}

get_venv_python() {
  local platform="$1"
  if [[ "$platform" == "windows" ]]; then
    echo "$VENV_DIR/Scripts/python.exe"
  else
    echo "$VENV_DIR/bin/python"
  fi
}

setup_python_venv() {
  local platform python_cmd venv_python venv_log
  platform="$(detect_platform)"

  if ! python_cmd="$(get_python_cmd)"; then
    echo "Python is required to create a virtual environment." >&2
    echo "Install Python 3 and rerun the script." >&2
    exit 1
  fi

  if [[ ! -d "$VENV_DIR" ]]; then
    echo "Creating virtual environment at $VENV_DIR ..."
    venv_log="$(mktemp)"
    if ! "$python_cmd" -m venv "$VENV_DIR" >"$venv_log" 2>&1; then
      if [[ "$platform" == "linux" ]] && grep -qi "ensurepip is not available" "$venv_log"; then
        echo "Python venv support is missing (ensurepip unavailable). Attempting to install python venv package..."
        if install_python_venv_support_linux; then
          if ! "$python_cmd" -m venv "$VENV_DIR" >>"$venv_log" 2>&1; then
            echo "Failed to create virtual environment after installing venv support. Details:" >&2
            sed 's/^/  /' "$venv_log" >&2
            rm -f "$venv_log"
            exit 1
          fi
        else
          echo "Failed to auto-install Python venv support. Details:" >&2
          sed 's/^/  /' "$venv_log" >&2
          rm -f "$venv_log"
          exit 1
        fi
      else
        echo "Failed to create virtual environment. Details:" >&2
        sed 's/^/  /' "$venv_log" >&2
        rm -f "$venv_log"
        exit 1
      fi
    fi
    rm -f "$venv_log"
  else
    echo "Using existing virtual environment at $VENV_DIR"
  fi

  venv_python="$(get_venv_python "$platform")"
  if [[ ! -x "$venv_python" ]]; then
    echo "Could not find venv Python at $venv_python" >&2
    exit 1
  fi

  if ! "$venv_python" -m pip --version >/tmp/streaming_pip_check.log 2>&1; then
    echo "pip is missing in virtual environment. Attempting repair with ensurepip..."
    if ! "$venv_python" -m ensurepip --upgrade >/tmp/streaming_ensurepip.log 2>&1; then
      if [[ "$platform" == "linux" ]]; then
        echo "ensurepip failed. Attempting to install Linux venv support packages and retry..."
        install_python_venv_support_linux || true
        if ! "$venv_python" -m ensurepip --upgrade >>/tmp/streaming_ensurepip.log 2>&1; then
          echo "Failed to repair pip in virtual environment. Details:" >&2
          cat /tmp/streaming_ensurepip.log >&2
          exit 1
        fi
      else
        echo "Failed to repair pip in virtual environment. Details:" >&2
        cat /tmp/streaming_ensurepip.log >&2
        exit 1
      fi
    fi
  fi

  echo "Installing Python dependencies into virtual environment..."
  if "$venv_python" -m pip install -q --upgrade pip >/tmp/streaming_pip_upgrade.log 2>&1; then
    echo "pip upgraded successfully."
  else
    echo "Failed to upgrade pip. Details:" >&2
    cat /tmp/streaming_pip_upgrade.log >&2
    exit 1
  fi

  local req_file
  for req_file in \
    "$ROOT_DIR/ui/backend/requirements.txt"; do
    if [[ -f "$req_file" ]]; then
      local log_file
      log_file="/tmp/streaming_pip_$(basename "$req_file").log"
      echo "Installing dependencies from $(basename "$req_file") ..."
      if "$venv_python" -m pip install -q -r "$req_file" >"$log_file" 2>&1; then
        echo "Installed $(basename "$req_file")."
      else
        echo "Failed installing $(basename "$req_file"). Details:" >&2
        cat "$log_file" >&2
        exit 1
      fi
    fi
  done
}

collect_control_plane_required_apis() {
  local deploy_composer_flag="$1"
  local existing_composer_name="$2"
  local deploy_small_extractor_flag="$3"
  local deploy_api_gateway_flag="${4:-false}"

  printf '%s\n' \
    artifactregistry.googleapis.com \
    cloudbuild.googleapis.com \
    compute.googleapis.com \
    dataflow.googleapis.com \
    logging.googleapis.com \
    run.googleapis.com \
    servicenetworking.googleapis.com \
    vpcaccess.googleapis.com

  if [[ "$deploy_composer_flag" == "true" && -z "$existing_composer_name" ]]; then
    printf '%s\n' composer.googleapis.com
  fi

  if [[ "$deploy_small_extractor_flag" == "true" ]]; then
    printf '%s\n' \
      bigquery.googleapis.com \
      cloudfunctions.googleapis.com \
      secretmanager.googleapis.com \
      sqladmin.googleapis.com
  fi

  if [[ "$deploy_api_gateway_flag" == "true" ]]; then
    printf '%s\n' apigateway.googleapis.com
  fi
}

load_required_apis_array() {
  local __target_var="${1:-}"
  local deploy_composer_flag="${2:-false}"
  local existing_composer_name="${3:-}"
  local deploy_small_extractor_flag="${4:-false}"
  local deploy_api_gateway_flag="${5:-false}"
  local __api

  if [[ -z "$__target_var" ]]; then
    echo "ERROR: target variable is required for API collection." >&2
    return 1
  fi

  eval "$__target_var=()"
  while IFS= read -r __api; do
    [[ -z "$__api" ]] && continue
    eval "$__target_var+=(\"\$__api\")"
  done < <(
    collect_control_plane_required_apis \
      "$deploy_composer_flag" \
      "$existing_composer_name" \
      "$deploy_small_extractor_flag" \
      "$deploy_api_gateway_flag"
  )
}

enable_required_apis() {
  local project_id="${1:-}"
  shift || true
  local required_apis=("$@")
  local enabled_services missing_apis=()
  local api

  if [[ -z "$project_id" ]]; then
    echo "ERROR: project_id is required for API preflight." >&2
    return 1
  fi

  if [[ ${#required_apis[@]} -eq 0 ]]; then
    echo "No required APIs provided for preflight; skipping."
    return 0
  fi

  echo "Checking required Google APIs..."
  enabled_services="$(gcloud services list \
    --enabled \
    --project="$project_id" \
    --format='value(config.name)' 2>/dev/null || true)"

  for api in "${required_apis[@]}"; do
    if ! printf '%s\n' "$enabled_services" | grep -Fxq "$api"; then
      missing_apis+=("$api")
    fi
  done

  if [[ ${#missing_apis[@]} -eq 0 ]]; then
    echo "All required APIs are already enabled."
    return 0
  fi

  echo "Enabling missing APIs:"
  for api in "${missing_apis[@]}"; do
    echo "  - $api"
  done

  gcloud services enable "${missing_apis[@]}" --project="$project_id" >/dev/null
  echo "Required APIs are now enabled."
}

order_apis_for_disable() {
  local __target_var="${1:-}"
  shift || true
  local input_apis=("$@")
  local ordered=()
  local seen="|"
  local preferred_order=(
    artifactregistry.googleapis.com
    cloudbuild.googleapis.com
    bigquery.googleapis.com
    secretmanager.googleapis.com
    sqladmin.googleapis.com
    cloudscheduler.googleapis.com
    pubsub.googleapis.com
    cloudfunctions.googleapis.com
    run.googleapis.com
    composer.googleapis.com
    dataflow.googleapis.com
    vpcaccess.googleapis.com
    servicenetworking.googleapis.com
    logging.googleapis.com
    container.googleapis.com
    compute.googleapis.com
  )
  local api

  if [[ -z "$__target_var" ]]; then
    echo "ERROR: target variable is required for API disable ordering." >&2
    return 1
  fi

  for api in "${preferred_order[@]}"; do
    if printf '%s\n' "${input_apis[@]}" | grep -Fxq "$api"; then
      ordered+=("$api")
      seen="${seen}${api}|"
    fi
  done

  for api in "${input_apis[@]}"; do
    [[ "$seen" == *"|${api}|"* ]] && continue
    ordered+=("$api")
    seen="${seen}${api}|"
  done

  eval "$__target_var=()"
  for api in "${ordered[@]}"; do
    eval "$__target_var+=(\"\$api\")"
  done
}

disable_required_apis() {
  local project_id="${1:-}"
  local disable_dependents="${2:-false}"
  shift 2 || true
  local required_apis=("$@")
  local enabled_services selected_apis=() ordered_selected_apis=()
  local pending_apis=() next_pending_apis=()
  local api disable_output pass progress

  if [[ -z "$project_id" ]]; then
    echo "ERROR: project_id is required for API disable." >&2
    return 1
  fi

  if [[ ${#required_apis[@]} -eq 0 ]]; then
    echo "No APIs provided for disable; skipping."
    return 0
  fi

  echo "Checking selected Google APIs before disable..."
  enabled_services="$(gcloud services list \
    --enabled \
    --project="$project_id" \
    --format='value(config.name)' 2>/dev/null || true)"

  for api in "${required_apis[@]}"; do
    if printf '%s\n' "$enabled_services" | grep -Fxq "$api"; then
      selected_apis+=("$api")
    fi
  done

  if [[ ${#selected_apis[@]} -eq 0 ]]; then
    echo "None of the selected APIs are currently enabled."
    return 0
  fi

  order_apis_for_disable ordered_selected_apis "${selected_apis[@]}"

  echo "Disabling APIs in dependency-aware order:"
  for api in "${ordered_selected_apis[@]}"; do
    echo "  - $api"
  done

  pending_apis=("${ordered_selected_apis[@]}")
  pass=1
  while [[ ${#pending_apis[@]} -gt 0 ]]; do
    progress="false"
    next_pending_apis=()
    echo ""
    echo "Disable pass $pass:"

    for api in "${pending_apis[@]}"; do
      echo "  Disabling $api ..."
      if [[ "$disable_dependents" == "true" ]]; then
        disable_output="$(gcloud services disable "$api" \
          --project="$project_id" \
          --force 2>&1)" && {
          echo "    disabled"
          progress="true"
          continue
        }
      else
        disable_output="$(gcloud services disable "$api" \
          --project="$project_id" 2>&1)" && {
          echo "    disabled"
          progress="true"
          continue
        }
      fi

      echo "    blocked: $(printf '%s' "$disable_output" | tr '\n' ' ' | sed -E 's/[[:space:]]+/ /g' | cut -c1-220)"
      next_pending_apis+=("$api")
    done

    if [[ "$progress" != "true" ]]; then
      break
    fi

    pending_apis=("${next_pending_apis[@]}")
    if [[ ${#pending_apis[@]} -gt 0 ]]; then
      echo "Retrying APIs still blocked after earlier disables..."
    fi
    pass=$((pass + 1))
  done

  if [[ ${#pending_apis[@]} -eq 0 ]]; then
    echo ""
    echo "Selected APIs have been disabled."
    return 0
  fi

  echo ""
  echo "Some APIs could not be disabled:"
  for api in "${pending_apis[@]}"; do
    echo "  - $api"
  done
  echo "These are still blocked by dependent services or live resources."
  return 1
}

manage_required_apis_only() {
  local default_project_id default_existing_composer_name default_deploy_small_extractor
  local include_composer include_small_extractor mode disable_dependents confirm_disable
  local project_id required_apis=()

  default_project_id=""
  default_existing_composer_name=""
  default_deploy_small_extractor="false"

  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
    default_existing_composer_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_environment_name")"
    default_deploy_small_extractor="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor")"
  fi

  prompt_with_default "GCP project_id" "$default_project_id" project_id

  echo ""
  echo "API mode:"
  echo "  1) Enable required APIs"
  echo "  2) Disable selected APIs"
  read -r -p "Choice [1/2, default 1]: " mode
  mode="${mode:-1}"

  read -r -p "Include Composer API in this set? ($( [[ -z "$default_existing_composer_name" ]] && printf 'y/N' || printf 'y/N' )): " include_composer
  include_composer="$(to_lower "${include_composer:-n}")"

  read -r -p "Include small extractor APIs in this set? ($( [[ "$default_deploy_small_extractor" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " include_small_extractor
  if [[ -z "${include_small_extractor:-}" ]]; then
    include_small_extractor="$( [[ "$default_deploy_small_extractor" == "true" ]] && printf 'y' || printf 'n' )"
  else
    include_small_extractor="$(to_lower "$include_small_extractor")"
  fi

  read -r -p "Include API Gateway API in this set? ($( [[ "${DEPLOY_API_GATEWAY:-false}" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " include_api_gateway
  if [[ -z "${include_api_gateway:-}" ]]; then
    include_api_gateway="$( [[ "${DEPLOY_API_GATEWAY:-false}" == "true" ]] && printf 'y' || printf 'n' )"
  else
    include_api_gateway="$(to_lower "$include_api_gateway")"
  fi

  load_required_apis_array \
    required_apis \
    "$( [[ "$include_composer" == "y" ]] && printf 'true' || printf 'false' )" \
    "" \
    "$( [[ "$include_small_extractor" == "y" ]] && printf 'true' || printf 'false' )" \
    "$( [[ "$include_api_gateway" == "y" ]] && printf 'true' || printf 'false' )"

  echo ""
  echo "Selected API set:"
  for api in "${required_apis[@]}"; do
    echo "  - $api"
  done

  case "$mode" in
    1)
      enable_required_apis "$project_id" "${required_apis[@]}"
      ;;
    2)
      echo ""
      read -r -p "Disable dependent services too if required? (y/N): " disable_dependents
      echo ""
      read -r -p "Disable the selected APIs for project '$project_id'? (y/N): " confirm_disable
      if [[ "$(to_lower "${confirm_disable:-}")" != "y" ]]; then
        echo "Skipped."
        return 0
      fi
      disable_required_apis \
        "$project_id" \
        "$( [[ "$(to_lower "${disable_dependents:-}")" == "y" ]] && printf 'true' || printf 'false' )" \
        "${required_apis[@]}"
      ;;
    *)
      echo "Invalid choice"
      return 1
      ;;
  esac
}

detect_network_mode() {
  local existing_subnet_cidr suffix requested_vpc_name requested_subnet_name
  requested_vpc_name="$VPC_NAME"
  requested_subnet_name="$SUBNET_NAME"
  CREATE_SHARED_NETWORK_RESOURCES="true"

  if gcloud compute networks describe "$VPC_NAME" --project="$PROJECT_ID" >/dev/null 2>&1; then
    if gcloud compute networks subnets describe "$SUBNET_NAME" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
      existing_subnet_cidr="$(
        gcloud compute networks subnets describe "$SUBNET_NAME" \
          --region="$REGION" \
          --project="$PROJECT_ID" \
          --format="value(ipCidrRange)" 2>/dev/null || true
      )"

      if [[ "$existing_subnet_cidr" == "$SUBNET_CIDR" ]]; then
        CREATE_SHARED_NETWORK_RESOURCES="false"
        echo "Reusing existing VPC/subnet with matching CIDR: $requested_vpc_name / $requested_subnet_name ($SUBNET_CIDR)"
        remove_control_plane_network_from_state
      else
        suffix="$(date +%H%M%S)"
        VPC_NAME="${requested_vpc_name}-c${suffix}"
        SUBNET_NAME="${requested_subnet_name}-c${suffix}"
        CREATE_SHARED_NETWORK_RESOURCES="true"
        echo "Existing subnet CIDR mismatch for $requested_vpc_name/$requested_subnet_name (found: ${existing_subnet_cidr:-unknown}, expected: $SUBNET_CIDR)."
        echo "Creating new VPC/subnet instead: $VPC_NAME / $SUBNET_NAME"
      fi
    else
      suffix="$(date +%H%M%S)"
      VPC_NAME="${requested_vpc_name}-n${suffix}"
      SUBNET_NAME="${requested_subnet_name}-n${suffix}"
      CREATE_SHARED_NETWORK_RESOURCES="true"
      echo "VPC '$requested_vpc_name' exists but subnet '$requested_subnet_name' was not found in region '$REGION'."
      echo "Creating new VPC/subnet instead: $VPC_NAME / $SUBNET_NAME"
    fi
  fi
}

validate_deployer_permissions_for_control_plane() {
  local roles_file missing role
  roles_file="$(mktemp)"

  gcloud projects get-iam-policy "$PROJECT_ID" \
    --flatten="bindings[].members" \
    --filter="bindings.members=${TF_MEMBER}" \
    --format="value(bindings.role)" \
    | tr -d '\r' | sort -u > "$roles_file"

  missing=()
  for role in "${required_deployer_roles[@]}"; do
    if grep -Fxq "$role" "$roles_file"; then
      continue
    fi

    # Accept broad project-level supersets.
    if grep -Fxq "roles/owner" "$roles_file" || grep -Fxq "roles/editor" "$roles_file"; then
      continue
    fi

    # Accept explicit equivalent/superset roles.
    case "$role" in
      "roles/cloudfunctions.developer")
        if grep -Fxq "roles/cloudfunctions.admin" "$roles_file"; then
          continue
        fi
        ;;
      "roles/cloudbuild.builds.editor")
        if grep -Fxq "roles/cloudbuild.builds.builder" "$roles_file"; then
          continue
        fi
        ;;
    esac

    missing+=("$role")
  done

  rm -f "$roles_file"

  if [[ ${#missing[@]} -gt 0 ]]; then
    echo "Error: active deployer SA is missing required project roles in $PROJECT_ID." >&2
    echo "Member: $TF_MEMBER" >&2
    printf 'Missing roles:\n' >&2
    printf '  - %s\n' "${missing[@]}" >&2
    echo "Grant the missing roles and rerun bootstrap." >&2
    exit 1
  fi

  # Explicit connector guard (kept for clearer error semantics).
  local has_vpcaccess_admin
  has_vpcaccess_admin="$(
    gcloud projects get-iam-policy "$PROJECT_ID" \
      --flatten="bindings[].members" \
      --filter="bindings.members=${TF_MEMBER} AND bindings.role=roles/vpcaccess.admin" \
      --format="value(bindings.role)"
  )"

  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" ]] && [[ "$has_vpcaccess_admin" != "roles/vpcaccess.admin" ]]; then
    echo "Error: active deployer SA does not have roles/vpcaccess.admin in project $PROJECT_ID." >&2
    echo "Mandatory role missing on $TF_MEMBER: roles/vpcaccess.admin" >&2
    echo "Grant the role and rerun bootstrap." >&2
    exit 1
  fi
}

post_apply_verify_orchestrator_connector_and_iam() {
  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" != "true" ]]; then
    return 0
  fi

  local connector_state vpcaccess_binding orchestrator_runtime_sa_email
  connector_state="$(
    gcloud compute networks vpc-access connectors describe "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
      --region="$REGION" \
      --project="$PROJECT_ID" \
      --format="value(state)" 2>/dev/null || true
  )"

  if [[ -z "$connector_state" || "$connector_state" != "READY" ]]; then
    echo "Post-apply check failed: connector '$ORCHESTRATOR_VPC_CONNECTOR_NAME' is not READY (state='${connector_state:-NOT_FOUND}')." >&2
    echo "Remediation:" >&2
    echo "  1) Verify connector exists and reaches READY:" >&2
    echo "     gcloud compute networks vpc-access connectors describe $ORCHESTRATOR_VPC_CONNECTOR_NAME --region=$REGION --project=$PROJECT_ID" >&2
    echo "  2) If stuck/failed, delete and recreate by rerunning option 1." >&2
    exit 1
  fi

  orchestrator_runtime_sa_email="$(
    cd "$TF_DIR" && terraform init >/dev/null && select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null && terraform output -raw orchestrator_runtime_sa_email 2>/dev/null || true
  )"
  if [[ -z "$orchestrator_runtime_sa_email" ]]; then
    orchestrator_runtime_sa_email="$(
      gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --format="value(template.serviceAccount)" 2>/dev/null || true
    )"
  fi
  if [[ -z "$orchestrator_runtime_sa_email" ]]; then
    echo "Post-apply check failed: could not resolve orchestrator runtime service account email." >&2
    echo "Remediation: verify Cloud Run service '$ORCHESTRATOR_SERVICE_NAME' exists and Terraform output 'orchestrator_runtime_sa_email' is available." >&2
    exit 1
  fi

  vpcaccess_binding="$(
    gcloud projects get-iam-policy "$PROJECT_ID" \
      --flatten="bindings[].members" \
      --filter="bindings.members=serviceAccount:${orchestrator_runtime_sa_email} AND bindings.role=roles/vpcaccess.user" \
      --format="value(bindings.role)" 2>/dev/null || true
  )"
  if [[ "$vpcaccess_binding" != "roles/vpcaccess.user" ]]; then
    echo "Post-apply check failed: orchestrator runtime SA is missing roles/vpcaccess.user." >&2
    echo "Expected member: serviceAccount:${orchestrator_runtime_sa_email}" >&2
    echo "Remediation:" >&2
    echo "  1) Re-run option 1 (it should apply IAM binding)." >&2
    echo "  2) If still missing, grant manually:" >&2
    echo "     gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:${orchestrator_runtime_sa_email} --role=roles/vpcaccess.user" >&2
    exit 1
  fi
}

prepare_custom_cloud_build_sa() {
  local cloud_build_custom_sa_email
  local import_existing_sa="false"
  cloud_build_custom_sa_email="${CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID}@${PROJECT_ID}.iam.gserviceaccount.com"

  # If SA already exists (for example created in a previous run/workspace),
  # import it into current control-plane workspace so apply stays idempotent.
  if gcloud iam service-accounts describe "$cloud_build_custom_sa_email" --project="$PROJECT_ID" >/dev/null 2>&1; then
    if ! validate_existing_cloud_build_sa_roles "$cloud_build_custom_sa_email"; then
      remove_cloud_build_custom_from_state
      use_fresh_cloud_build_sa_id
      cloud_build_custom_sa_email="${CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID}@${PROJECT_ID}.iam.gserviceaccount.com"
    else
      import_existing_sa="true"
    fi

    (
      cd "$TF_DIR"
      terraform init >/dev/null
      select_workspace "$CONTROL_PLANE_WORKSPACE"
      if [[ "$import_existing_sa" == "true" ]] && ! terraform state show 'google_service_account.cloud_build_custom[0]' >/dev/null 2>&1; then
        echo "Importing existing Cloud Build SA into Terraform state: $cloud_build_custom_sa_email"
        terraform import \
          -var-file "terraform.control-plane.auto.tfvars" \
          'google_service_account.cloud_build_custom[0]' \
          "projects/${PROJECT_ID}/serviceAccounts/${cloud_build_custom_sa_email}" \
          >/dev/null
      fi
    )
  fi

  echo "Preparing custom Cloud Build service account via Terraform..."
  apply_tfvars \
    "$CONTROL_PLANE_WORKSPACE" \
    "terraform.control-plane.auto.tfvars" \
    -target=google_service_account.cloud_build_custom \
    -target=google_project_iam_member.cloud_build_custom_required_roles \
    -target=google_service_account_iam_member.deployer_act_as_cloud_build_custom_sa

  CLOUD_BUILD_CUSTOM_SA_EMAIL="$(
    cd "$TF_DIR" && terraform init >/dev/null && select_workspace "$CONTROL_PLANE_WORKSPACE" && terraform output -raw cloud_build_custom_sa_email 2>/dev/null || true
  )"
  if [[ -z "$CLOUD_BUILD_CUSTOM_SA_EMAIL" ]]; then
    echo "Could not resolve cloud_build_custom_sa_email from Terraform outputs." >&2
    exit 1
  fi
  echo "Using custom Cloud Build SA: $CLOUD_BUILD_CUSTOM_SA_EMAIL"
}

detect_orchestrator_connector_mode() {
  local connector_state connector_network_raw connector_subnet_raw connector_network_name connector_subnet_name
  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" != "true" ]]; then
    return 0
  fi

  connector_managed_in_state() {
    (
      cd "$TF_DIR"
      terraform init >/dev/null
      select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
      terraform state list 2>/dev/null | grep -qx 'google_vpc_access_connector.orchestrator\[0\]'
    )
  }

  if gcloud compute networks vpc-access connectors describe "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
    --region="$REGION" \
    --project="$PROJECT_ID" \
    >/dev/null 2>&1; then
    connector_state="$(
      gcloud compute networks vpc-access connectors describe "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --format="value(state)" 2>/dev/null || true
    )"
    if [[ "$connector_state" == "READY" ]]; then
      connector_network_raw="$(
        gcloud compute networks vpc-access connectors describe "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
          --region="$REGION" \
          --project="$PROJECT_ID" \
          --format="value(network)" 2>/dev/null || true
      )"
      connector_subnet_raw="$(
        gcloud compute networks vpc-access connectors describe "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
          --region="$REGION" \
          --project="$PROJECT_ID" \
          --format="value(subnet.name)" 2>/dev/null || true
      )"
      if [[ -z "$connector_subnet_raw" ]]; then
        connector_subnet_raw="$(
          gcloud compute networks vpc-access connectors describe "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
            --region="$REGION" \
            --project="$PROJECT_ID" \
            --format="value(subnet)" 2>/dev/null || true
        )"
      fi
      connector_network_name="${connector_network_raw##*/}"
      connector_subnet_name="${connector_subnet_raw##*/}"

      if [[ -n "$connector_network_name" && -n "${VPC_NAME:-}" && "$connector_network_name" != "$VPC_NAME" ]]; then
        echo "Connector '$ORCHESTRATOR_VPC_CONNECTOR_NAME' is attached to VPC '$connector_network_name' but requested VPC is '$VPC_NAME'."
        generate_fresh_connector_name
        echo "Using fresh connector name for recreate: $ORCHESTRATOR_VPC_CONNECTOR_NAME"
        CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
        return 0
      fi
      if [[ -n "$connector_subnet_name" && -n "${SUBNET_NAME:-}" && "$connector_subnet_name" != "$SUBNET_NAME" ]]; then
        echo "Connector '$ORCHESTRATOR_VPC_CONNECTOR_NAME' is attached to subnet '$connector_subnet_name' but requested subnet is '$SUBNET_NAME'."
        generate_fresh_connector_name
        echo "Using fresh connector name for recreate: $ORCHESTRATOR_VPC_CONNECTOR_NAME"
        CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
        return 0
      fi

      if connector_managed_in_state; then
        CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
        echo "Connector is already Terraform-managed in workspace '$CONTROL_PLANE_WORKSPACE'; keeping create_orchestrator_vpc_connector=true."
      else
        CREATE_ORCHESTRATOR_VPC_CONNECTOR="false"
        echo "Reusing existing VPC connector: $ORCHESTRATOR_VPC_CONNECTOR_NAME"
      fi
      return 0
    fi

    if [[ "$connector_state" == "ERROR" || "$connector_state" == "FAILED" || "$connector_state" == "DELETING" ]]; then
      echo "Connector '$ORCHESTRATOR_VPC_CONNECTOR_NAME' is in state '$connector_state'. Attempting self-heal."
      delete_connector_if_exists "$ORCHESTRATOR_VPC_CONNECTOR_NAME" || true
      generate_fresh_connector_name
      echo "Using fresh connector name for recreate: $ORCHESTRATOR_VPC_CONNECTOR_NAME"
      CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
      return 0
    fi

    echo "Existing connector '$ORCHESTRATOR_VPC_CONNECTOR_NAME' is not ready (state='$connector_state'). Recreating it."
    delete_connector_if_exists "$ORCHESTRATOR_VPC_CONNECTOR_NAME" || true
    generate_fresh_connector_name
    echo "Using fresh connector name for recreate: $ORCHESTRATOR_VPC_CONNECTOR_NAME"
    CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
    return 0
  else
    CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
  fi
}

ensure_artifact_registry_repo() {
  local project_id="$1"
  local region="$2"
  local repo_name="$3"

  if gcloud artifacts repositories describe "$repo_name" \
    --project="$project_id" \
    --location="$region" \
    >/dev/null 2>&1; then
    echo "Artifact Registry repo '$repo_name' already exists in $region."
    return 0
  fi

  echo "Creating Artifact Registry repo '$repo_name' in $region..."
  gcloud artifacts repositories create "$repo_name" \
    --project="$project_id" \
    --location="$region" \
    --repository-format=docker \
    --description="Streaming control-plane images"
}

ensure_cloudbuild_source_bucket_access() {
  local project_id="$1"
  local build_sa_email="$2"
  local cloudbuild_bucket
  cloudbuild_bucket="gs://${project_id}_cloudbuild"

  # Bucket is typically auto-created by Cloud Build. If it doesn't exist yet,
  # skip and let first build attempt create it; subsequent run will bind IAM.
  if ! gcloud storage buckets describe "$cloudbuild_bucket" --project="$project_id" >/dev/null 2>&1; then
    echo "Cloud Build source bucket not found yet ($cloudbuild_bucket); continuing without bucket IAM binding."
    return 0
  fi

  echo "Ensuring Cloud Build source bucket access for $build_sa_email on $cloudbuild_bucket ..."
  gcloud storage buckets add-iam-policy-binding "$cloudbuild_bucket" \
    --project="$project_id" \
    --member="serviceAccount:${build_sa_email}" \
    --role="roles/storage.objectViewer" \
    >/dev/null
}

compute_source_hash() {
  local rel_dir="$1"
  local py_cmd
  if ! py_cmd="$(get_python_cmd)"; then
    echo "Python is required to compute source hash for $rel_dir" >&2
    exit 1
  fi

  "$py_cmd" - <<'PY' "$ROOT_DIR" "$rel_dir"
import hashlib
import os
import sys

root = os.path.abspath(sys.argv[1])
rel_dir = sys.argv[2]
target = os.path.join(root, rel_dir)

if not os.path.isdir(target):
    print("missing")
    sys.exit(0)

h = hashlib.sha256()
paths = []
for base, _, files in os.walk(target):
    for name in files:
        p = os.path.join(base, name)
        if ".git" in p:
            continue
        paths.append(p)

paths.sort()
for p in paths:
    rel = os.path.relpath(p, root).replace(os.sep, "/")
    h.update(rel.encode("utf-8"))
    with open(p, "rb") as f:
        while True:
            chunk = f.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)

print(h.hexdigest()[:12])
PY
}

compute_frontend_build_hash() {
  local source_hash py_cmd frontend_okta_issuer frontend_okta_client_id frontend_okta_redirect_uri
  source_hash="$(compute_source_hash "ui")"
  if ! py_cmd="$(get_python_cmd)"; then
    echo "Python is required to compute frontend build hash" >&2
    exit 1
  fi

  if [[ "${FRONTEND_OKTA_BUILD_ENABLED:-}" == "false" ]]; then
    frontend_okta_issuer=""
    frontend_okta_client_id=""
    frontend_okta_redirect_uri=""
  else
    frontend_okta_issuer="${VITE_OKTA_ISSUER:-${OKTA_ISSUER:-}}"
    frontend_okta_client_id="${VITE_OKTA_CLIENT_ID:-${OKTA_CLIENT_ID:-}}"
    frontend_okta_redirect_uri="${VITE_OKTA_REDIRECT_URI:-${OKTA_REDIRECT_URI:-}}"
    if [[ -z "$frontend_okta_issuer" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
      frontend_okta_issuer="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_issuer" || true)"
    fi
    if [[ -z "$frontend_okta_client_id" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
      frontend_okta_client_id="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_client_id" || true)"
    fi
    if [[ -z "$frontend_okta_redirect_uri" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
      frontend_okta_redirect_uri="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_redirect_uri" || true)"
    fi
  fi

  "$py_cmd" - <<'PY' "$source_hash" "$frontend_okta_issuer" "$frontend_okta_client_id" "$frontend_okta_redirect_uri"
import hashlib
import sys

h = hashlib.sha256()
for value in sys.argv[1:]:
    h.update(value.encode("utf-8"))
    h.update(b"\0")
print(h.hexdigest()[:12])
PY
}

artifact_tag_exists() {
  local image_repo="$1"
  local image_tag="$2"
  local found
  found="$(
    gcloud artifacts docker tags list "$image_repo" \
      --project="$PROJECT_ID" \
      --format="value(tag)" \
      --filter="tag=${image_tag}" 2>/dev/null || true
  )"
  [[ "$found" == "$image_tag" ]]
}

artifact_image_uri_with_digest() {
  local image_repo="$1"
  local image_tag="$2"
  local digest
  digest="$(
    gcloud artifacts docker images describe "${image_repo}:${image_tag}" \
      --project="$PROJECT_ID" \
      --format="value(image_summary.digest)" 2>/dev/null || true
  )"
  if [[ -n "$digest" ]]; then
    printf '%s@%s\n' "$image_repo" "$digest"
  else
    printf '%s:%s\n' "$image_repo" "$image_tag"
  fi
}

validate_dataflow_template_image() {
  local project_id="$1"
  local template_gcs_path="$2"
  local expected_image_ref="$3"
  local py_cmd template_image

  if ! py_cmd="$(get_python_cmd)"; then
    echo "Python is required to validate Dataflow Flex Template metadata." >&2
    return 1
  fi

  template_image="$(
    gcloud storage cat "$template_gcs_path" 2>/dev/null \
      | "$py_cmd" -c 'import json,sys; print((json.load(sys.stdin).get("image") or "").strip())'
  )"

  if [[ -z "$template_image" ]]; then
    echo "ERROR: Flex Template spec does not contain a top-level image: $template_gcs_path" >&2
    return 1
  fi

  if [[ -n "$expected_image_ref" && "$template_image" != "$expected_image_ref" ]]; then
    echo "ERROR: Flex Template image mismatch." >&2
    echo "  Expected: $expected_image_ref" >&2
    echo "  Actual  : $template_image" >&2
    return 1
  fi

  if ! gcloud artifacts docker images describe "$template_image" \
      --project="$project_id" >/dev/null 2>&1; then
    echo "ERROR: Flex Template image does not exist or is not visible in Artifact Registry:" >&2
    echo "  $template_image" >&2
    return 1
  fi

  echo "Validated Flex Template image:"
  echo "  spec : $template_gcs_path"
  echo "  image: $template_image"
}

build_single_image_with_cache() {
  local project_id="$1"
  local image_repo="$2"
  local image_tag="$3"
  local dockerfile_path="$4"
  local frontend_api_base_url="${5:-}"
  local frontend_okta_issuer frontend_okta_client_id frontend_okta_redirect_uri
  local build_config
  if [[ "${FRONTEND_OKTA_BUILD_ENABLED:-}" == "false" ]]; then
    frontend_okta_issuer=""
    frontend_okta_client_id=""
    frontend_okta_redirect_uri=""
  else
    frontend_okta_issuer="${VITE_OKTA_ISSUER:-${OKTA_ISSUER:-}}"
    frontend_okta_client_id="${VITE_OKTA_CLIENT_ID:-${OKTA_CLIENT_ID:-}}"
    frontend_okta_redirect_uri="${VITE_OKTA_REDIRECT_URI:-${OKTA_REDIRECT_URI:-}}"
    if [[ -z "$frontend_okta_issuer" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
      frontend_okta_issuer="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_issuer" || true)"
    fi
    if [[ -z "$frontend_okta_client_id" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
      frontend_okta_client_id="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_client_id" || true)"
    fi
    if [[ -z "$frontend_okta_redirect_uri" && -n "${PROJECT_ID:-}" && -n "${CONTROL_PLANE_ENV_NAME:-}" ]]; then
      frontend_okta_redirect_uri="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "okta_redirect_uri" || true)"
    fi
  fi
  build_config="$(mktemp)"

  {
    cat <<EOF
steps:
  - name: gcr.io/cloud-builders/docker
    allowFailure: true
    args:
      - pull
      - ${image_repo}:latest
  - name: gcr.io/cloud-builders/docker
    args:
      - build
      - -f
      - ${dockerfile_path}
      - --cache-from
      - ${image_repo}:latest
      - -t
      - ${image_repo}:${image_tag}
      - -t
      - ${image_repo}:latest
EOF
    if [[ -n "$frontend_api_base_url" ]]; then
      cat <<EOF
      - --build-arg
      - VITE_API_BASE_URL=${frontend_api_base_url}
EOF
    fi
    if [[ "$dockerfile_path" == "ui/frontend/Dockerfile" && -n "$frontend_okta_issuer" ]]; then
      cat <<EOF
      - --build-arg
      - VITE_OKTA_ISSUER=${frontend_okta_issuer}
EOF
    fi
    if [[ "$dockerfile_path" == "ui/frontend/Dockerfile" && -n "$frontend_okta_client_id" ]]; then
      cat <<EOF
      - --build-arg
      - VITE_OKTA_CLIENT_ID=${frontend_okta_client_id}
EOF
    fi
    if [[ "$dockerfile_path" == "ui/frontend/Dockerfile" && -n "$frontend_okta_redirect_uri" ]]; then
      cat <<EOF
      - --build-arg
      - VITE_OKTA_REDIRECT_URI=${frontend_okta_redirect_uri}
EOF
    fi
    cat <<EOF
      - .
images:
  - ${image_repo}:${image_tag}
  - ${image_repo}:latest
options:
  logging: CLOUD_LOGGING_ONLY
EOF
  } > "$build_config"

  gcloud builds submit "$ROOT_DIR" \
    --project="$project_id" \
    --service-account="projects/${project_id}/serviceAccounts/${CLOUD_BUILD_CUSTOM_SA_EMAIL}" \
    --config="$build_config"

  rm -f "$build_config"
}

build_and_push_images_cloud_build() {
  local project_id="$1"
  local region="$2"
  local repo_name="$3"
  local image_tag="$4"

  local backend_repo frontend_repo backend_tag frontend_tag auto_mode
  local frontend_api_base_url
  backend_repo="${region}-docker.pkg.dev/${project_id}/${repo_name}/streaming-backend"
  frontend_repo="${region}-docker.pkg.dev/${project_id}/${repo_name}/streaming-frontend"
  auto_mode="false"
  frontend_api_base_url="/api/v1"
  FRONTEND_BUILD_API_BASE_URL=""

  if [[ -z "$image_tag" || "$image_tag" == "auto" ]]; then
    auto_mode="true"
    backend_tag="h-$(compute_source_hash "ui/backend")"
    frontend_tag="h-$(compute_frontend_build_hash)"
  else
    backend_tag="$image_tag"
    frontend_tag="$image_tag"
  fi

  if [[ "$auto_mode" == "true" ]] && artifact_tag_exists "$backend_repo" "$backend_tag"; then
    echo "Backend image unchanged; reusing existing tag: ${backend_repo}:${backend_tag}"
  else
    echo "Building backend image with Cloud Build: ${backend_repo}:${backend_tag}"
    build_single_image_with_cache "$project_id" "$backend_repo" "$backend_tag" "ui/backend/Dockerfile"
  fi

  if [[ "$auto_mode" == "true" ]] && artifact_tag_exists "$frontend_repo" "$frontend_tag"; then
    echo "Frontend image unchanged; reusing existing tag: ${frontend_repo}:${frontend_tag}"
  else
    FRONTEND_BUILD_API_BASE_URL="$frontend_api_base_url"
    echo "Using frontend API base URL: $frontend_api_base_url (nginx /api proxy)"
    echo "Building frontend image with Cloud Build: ${frontend_repo}:${frontend_tag}"
    build_single_image_with_cache \
      "$project_id" \
      "$frontend_repo" \
      "$frontend_tag" \
      "ui/frontend/Dockerfile" \
      "$frontend_api_base_url"
  fi

  BACKEND_IMAGE="$(artifact_image_uri_with_digest "$backend_repo" "$backend_tag")"
  FRONTEND_IMAGE="$(artifact_image_uri_with_digest "$frontend_repo" "$frontend_tag")"
}

build_and_push_selected_control_plane_images_cloud_build() {
  local project_id="$1"
  local region="$2"
  local repo_name="$3"
  local image_tag="$4"
  local deploy_component="$5"

  local backend_repo frontend_repo backend_tag frontend_tag auto_mode
  local frontend_api_base_url
  backend_repo="${region}-docker.pkg.dev/${project_id}/${repo_name}/streaming-backend"
  frontend_repo="${region}-docker.pkg.dev/${project_id}/${repo_name}/streaming-frontend"
  auto_mode="false"
  frontend_api_base_url="/api/v1"
  FRONTEND_BUILD_API_BASE_URL=""
  BACKEND_IMAGE=""
  FRONTEND_IMAGE=""

  if [[ -z "$image_tag" || "$image_tag" == "auto" ]]; then
    auto_mode="true"
    backend_tag="h-$(compute_source_hash "ui/backend")"
    frontend_tag="h-$(compute_frontend_build_hash)"
  else
    backend_tag="$image_tag"
    frontend_tag="$image_tag"
  fi

  if [[ "$deploy_component" == "backend" || "$deploy_component" == "both" ]]; then
    if [[ "$auto_mode" == "true" ]] && artifact_tag_exists "$backend_repo" "$backend_tag"; then
      echo "Backend image unchanged; reusing existing tag: ${backend_repo}:${backend_tag}"
    else
      echo "Building backend image with Cloud Build: ${backend_repo}:${backend_tag}"
      build_single_image_with_cache "$project_id" "$backend_repo" "$backend_tag" "ui/backend/Dockerfile"
    fi
    BACKEND_IMAGE="$(artifact_image_uri_with_digest "$backend_repo" "$backend_tag")"
  fi

  if [[ "$deploy_component" == "frontend" || "$deploy_component" == "both" ]]; then
    if [[ "$auto_mode" == "true" ]] && artifact_tag_exists "$frontend_repo" "$frontend_tag"; then
      echo "Frontend image unchanged; reusing existing tag: ${frontend_repo}:${frontend_tag}"
    else
      FRONTEND_BUILD_API_BASE_URL="$frontend_api_base_url"
      echo "Using frontend API base URL: $frontend_api_base_url (nginx /api proxy)"
      echo "Building frontend image with Cloud Build: ${frontend_repo}:${frontend_tag}"
      build_single_image_with_cache \
        "$project_id" \
        "$frontend_repo" \
        "$frontend_tag" \
        "ui/frontend/Dockerfile" \
        "$frontend_api_base_url"
    fi
    FRONTEND_IMAGE="$(artifact_image_uri_with_digest "$frontend_repo" "$frontend_tag")"
  fi
}

select_workspace() {
  local workspace="$1"
  terraform workspace select "$workspace" >/dev/null 2>&1 || terraform workspace new "$workspace" >/dev/null
}

terraform_output_raw_control_plane() {
  local output_name="$1"
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
    terraform output -raw "$output_name" 2>/dev/null || true
  )
}

update_cloud_build_sa_account_id_in_tfvars() {
  local tfvars_file="$1"
  local tmp_file
  tmp_file="$(mktemp)"

  if grep -q '^cloud_build_custom_sa_account_id = ' "$tfvars_file"; then
    awk -v sa_id="$CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID" '
      /^cloud_build_custom_sa_account_id = / { print "cloud_build_custom_sa_account_id = \"" sa_id "\""; next }
      { print }
    ' "$tfvars_file" > "$tmp_file"
  else
    cat "$tfvars_file" > "$tmp_file"
    printf '\ncloud_build_custom_sa_account_id = "%s"\n' "$CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID" >> "$tmp_file"
  fi

  mv "$tmp_file" "$tfvars_file"
}

validate_existing_cloud_build_sa_roles() {
  local sa_email="$1"
  local member actual_file required_file missing extra
  member="serviceAccount:${sa_email}"
  actual_file="$(mktemp)"
  required_file="$(mktemp)"

  gcloud projects get-iam-policy "$PROJECT_ID" \
    --flatten="bindings[].members" \
    --filter="bindings.members=${member}" \
    --format="value(bindings.role)" \
    | sort -u > "$actual_file"

  printf '%s\n' "${required_cloud_build_roles[@]}" | sort -u > "$required_file"

  missing="$(comm -23 "$required_file" "$actual_file" | tr '\n' ' ' | sed 's/[[:space:]]*$//')"
  extra="$(comm -13 "$required_file" "$actual_file" | tr '\n' ' ' | sed 's/[[:space:]]*$//')"

  rm -f "$actual_file" "$required_file"

  if [[ -n "$missing" || -n "$extra" ]]; then
    echo "Existing SA $sa_email does not match strict required role set."
    [[ -n "$missing" ]] && echo "Missing roles: $missing"
    [[ -n "$extra" ]] && echo "Extra roles: $extra"
    return 1
  fi
  return 0
}

use_fresh_cloud_build_sa_id() {
  local suffix
  suffix="$(date +%H%M%S)"
  CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID="sa-streaming-control-b${suffix}"
  echo "Switching to new Cloud Build SA account id: $CLOUD_BUILD_CUSTOM_SA_ACCOUNT_ID"
  update_cloud_build_sa_account_id_in_tfvars "$TF_DIR/terraform.control-plane.auto.tfvars"
}

remove_cloud_build_custom_from_state() {
  local state_addrs_file
  state_addrs_file="$(mktemp)"
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE"
    if terraform state show 'google_service_account.cloud_build_custom[0]' >/dev/null 2>&1; then
      echo "Removing existing cloud_build_custom resources from Terraform state before rotating SA id..."
      terraform state rm 'google_service_account.cloud_build_custom[0]' >/dev/null || true
      terraform state list | grep '^google_project_iam_member.cloud_build_custom_required_roles\[' >"$state_addrs_file" || true
      while IFS= read -r addr; do
        terraform state rm "$addr" >/dev/null || true
      done < "$state_addrs_file"
      terraform state rm 'google_service_account_iam_member.deployer_act_as_cloud_build_custom_sa[0]' >/dev/null || true
    fi
  )
  rm -f "$state_addrs_file"
}

remove_control_plane_network_from_state() {
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    if terraform state show 'google_compute_subnetwork.subnet[0]' >/dev/null 2>&1; then
      echo "Removing subnetwork from Terraform state for reuse mode: $SUBNET_NAME"
      terraform state rm 'google_compute_subnetwork.subnet[0]' >/dev/null || true
    fi

    if terraform state show 'google_compute_network.vpc[0]' >/dev/null 2>&1; then
      echo "Removing VPC from Terraform state for reuse mode: $VPC_NAME"
      terraform state rm 'google_compute_network.vpc[0]' >/dev/null || true
    fi
  )
}

apply_tfvars() {
  local workspace="$1"
  local tfvars_file="$2"
  shift || true
  shift || true
  (
    cd "$TF_DIR"
    terraform init
    select_workspace "$workspace"
    local attempt=0
    local max_retries=5
    local apply_log status
    apply_log="$(mktemp)"
    while true; do
      set +e
      terraform apply -auto-approve -var-file "$tfvars_file" "$@" 2>&1 | tee "$apply_log"
      status=${PIPESTATUS[0]}
      set -e
      if [[ $status -eq 0 ]]; then
        if [[ "$workspace" == "$CONTROL_PLANE_WORKSPACE" ]]; then
          refresh_control_plane_manifest_from_console "${BOOTSTRAP_MANIFEST_JOB_NAME:-bootstrap-script}" || true
        fi
        rm -f "$apply_log"
        return 0
      fi
      if [[ $attempt -lt $max_retries ]] && is_transient_oauth_transport_error "$apply_log"; then
        attempt=$((attempt + 1))
        sleep $((5 * attempt))
        continue
      fi
      if [[ $attempt -lt $max_retries ]] && is_transient_iam_propagation_error "$apply_log"; then
        attempt=$((attempt + 1))
        sleep $((30 * attempt))
        continue
      fi
      if [[ $attempt -lt $max_retries ]] && is_transient_function_operation_timeout "$apply_log"; then
        attempt=$((attempt + 1))
        sleep $((20 * attempt))
        continue
      fi
      rm -f "$apply_log"
      return $status
    done
  )
}

destroy_tfvars() {
  local workspace="$1"
  local tfvars_file="$2"
  shift || true
  shift || true
  (
    cd "$TF_DIR"
    terraform init
    select_workspace "$workspace"
    terraform destroy -auto-approve -var-file "$tfvars_file" "$@"
  )
}

# ── GCP existence checks ────────────────────────────────────────────────────
# Each function returns 0 if the resource is found in GCP, 1 otherwise.
# Used by safe_destroy_phase to skip terraform destroy for already-gone resources.

gcp_cloud_run_service_exists() {
  local service="$1" region="$2" project="$3"
  [[ -n "$service" && -n "$region" && -n "$project" ]] || return 1
  gcloud run services describe "$service" --region="$region" --project="$project" \
      --format="value(metadata.name)" >/dev/null 2>&1
}

get_cloud_run_ready_status() {
  local service="$1" region="$2" project="$3"
  [[ -n "$service" && -n "$region" && -n "$project" ]] || return 1
  gcloud run services describe "$service" --region="$region" --project="$project" --format=json 2>/dev/null \
    | python3 - <<'PY'
import json, sys
try:
    data = json.load(sys.stdin)
except Exception:
    raise SystemExit(1)
conditions = (((data.get("status") or {}).get("conditions")) or [])
for item in conditions:
    if item.get("type") == "Ready":
        print(item.get("status") or "")
        raise SystemExit(0)
raise SystemExit(1)
PY
}

get_sql_instance_state() {
  local instance="$1" project="$2"
  [[ -n "$instance" && -n "$project" ]] || return 1
  gcloud sql instances describe "$instance" --project="$project" --format="value(state)" 2>/dev/null
}

gcp_cloud_function_exists() {
  local fn="$1" region="$2" project="$3"
  [[ -n "$fn" && -n "$region" && -n "$project" ]] || return 1
  gcloud functions describe "$fn" --gen2 --region="$region" --project="$project" \
      --format="value(name)" >/dev/null 2>&1
}

is_transient_oauth_transport_error() {
  local log_file="$1"
  [[ -f "$log_file" ]] || return 1
  grep -qi "oauth2: cannot fetch token" "$log_file" || \
    grep -qi "oauth2.googleapis.com/token.*unexpected eof" "$log_file"
}

is_transient_iam_propagation_error() {
  local log_file="$1"
  [[ -f "$log_file" ]] || return 1
  grep -qi "Access to bucket gcf-v2-sources.*Storage Object Viewer permission" "$log_file" || \
    grep -qi "permission denied.*storage object viewer" "$log_file"
}

is_transient_function_operation_timeout() {
  local log_file="$1"
  [[ -f "$log_file" ]] || return 1
  grep -qi "Error waiting to create function: Error code 3, message: Could not get operation details because code=DEADLINE_EXCEEDED" "$log_file" || \
    grep -qi "error waiting to create function.*deadline exceeded" "$log_file"
}

import_tf_resource_if_missing() {
  local tfvars_file="$1"
  local address="$2"
  local label="$3"
  shift 3 || true
  local import_id

  if (cd "$TF_DIR" && terraform state show "$address" >/dev/null 2>&1); then
    return 0
  fi

  for import_id in "$@"; do
    [[ -n "$import_id" ]] || continue
    echo "Importing existing ${label} into Terraform state: $import_id"
    if (cd "$TF_DIR" && terraform import -var-file "$tfvars_file" "$address" "$import_id"); then
      return 0
    fi
  done

  echo "ERROR: ${label} exists in GCP but could not be imported into Terraform state at ${address}." >&2
  echo "       Resolve the Terraform import error above, then rerun bootstrap." >&2
  return 1
}

import_existing_gen2_function_if_present() {
  local tfvars_file="$1"
  local project_id="$2"
  local region="$3"
  local function_name="$4"
  local address="$5"
  local label="$6"

  [[ -n "$project_id" && -n "$region" && -n "$function_name" ]] || return 0
  if ! gcp_cloud_function_exists "$function_name" "$region" "$project_id"; then
    return 0
  fi

  import_tf_resource_if_missing \
    "$tfvars_file" \
    "$address" \
    "$label" \
    "projects/${project_id}/locations/${region}/functions/${function_name}" \
    "${project_id}/${region}/${function_name}" \
    "${region}/${function_name}"
}

import_existing_service_account_if_present() {
  local tfvars_file="$1"
  local project_id="$2"
  local account_email="$3"
  local address="$4"
  local label="$5"

  [[ -n "$project_id" && -n "$account_email" ]] || return 0
  if ! gcloud iam service-accounts describe "$account_email" --project="$project_id" >/dev/null 2>&1; then
    return 0
  fi

  import_tf_resource_if_missing \
    "$tfvars_file" \
    "$address" \
    "$label" \
    "projects/${project_id}/serviceAccounts/${account_email}" \
    "$account_email"
}

import_streaming_function_sas_if_present() {
  local tfvars_file="$1"
  local project_id runtime_account_id build_account_id

  project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  runtime_account_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "streaming_cf_runtime_sa_account_id" 2>/dev/null || true)"
  build_account_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "streaming_cf_build_sa_account_id" 2>/dev/null || true)"
  runtime_account_id="${runtime_account_id:-sa-streaming-cf-rt}"
  build_account_id="${build_account_id:-sa-streaming-cf-bd}"

  import_existing_service_account_if_present \
    "$tfvars_file" \
    "$project_id" \
    "${runtime_account_id}@${project_id}.iam.gserviceaccount.com" \
    'google_service_account.fn_runtime[0]' \
    "shared streaming CF runtime service account"

  import_existing_service_account_if_present \
    "$tfvars_file" \
    "$project_id" \
    "${build_account_id}@${project_id}.iam.gserviceaccount.com" \
    'google_service_account.fn_build[0]' \
    "shared streaming CF build service account"
}

import_control_plane_cloud_functions_if_present() {
  local tfvars_file="$1"
  local project_id region pipeline_prefix function_name alerting_name small_extractor_name
  local deploy_alerting_flag deploy_small_extractor_flag deploy_pipeline_flag deploy_streaming_function_flag
  project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"
  pipeline_prefix="${pipeline_prefix:-streaming}"
  function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "function_name")"
  alerting_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_function_name")"
  small_extractor_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name")"
  deploy_alerting_flag="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting")"
  deploy_small_extractor_flag="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor")"
  deploy_pipeline_flag="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_pipeline")"
  deploy_streaming_function_flag="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_streaming_function")"

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    if [[ "$deploy_pipeline_flag" == "true" || "$deploy_streaming_function_flag" == "true" ]]; then
      import_existing_gen2_function_if_present \
        "$tfvars_file" \
        "$project_id" \
        "$region" \
        "$function_name" \
        'google_cloudfunctions2_function.fn[0]' \
        "streaming function"
    fi

    import_existing_service_account_if_present \
      "$tfvars_file" \
      "$project_id" \
      "${pipeline_prefix}-apigw-sa@${project_id}.iam.gserviceaccount.com" \
      'google_service_account.api_gateway_sa[0]' \
      "API Gateway invoker service account"

    if [[ "$deploy_alerting_flag" == "true" ]]; then
      import_existing_service_account_if_present \
        "$tfvars_file" \
        "$project_id" \
        "sa-alerting-fn-rt@${project_id}.iam.gserviceaccount.com" \
        'google_service_account.alerting_fn_runtime[0]' \
        "alerting runtime service account"

      import_existing_gen2_function_if_present \
        "$tfvars_file" \
        "$project_id" \
        "$region" \
        "$alerting_name" \
        'google_cloudfunctions2_function.alerting_fn[0]' \
        "alerting function"
    fi

    if [[ "$deploy_small_extractor_flag" == "true" ]]; then
      import_existing_service_account_if_present \
        "$tfvars_file" \
        "$project_id" \
        "sa-batch-small-ext@${project_id}.iam.gserviceaccount.com" \
        'google_service_account.small_extractor_runtime[0]' \
        "small extractor runtime service account"

      import_existing_gen2_function_if_present \
        "$tfvars_file" \
        "$project_id" \
        "$region" \
        "$small_extractor_name" \
        'google_cloudfunctions2_function.small_extractor[0]' \
        "small extractor function"
    fi
  )
}

gcp_vpc_connector_exists() {
  local connector="$1" region="$2" project="$3"
  [[ -n "$connector" && -n "$region" && -n "$project" ]] || return 1
  gcloud compute networks vpc-access connectors describe "$connector" \
      --region="$region" --project="$project" --format="value(name)" >/dev/null 2>&1
}

gcp_vpc_network_exists() {
  local network="$1" project="$2"
  [[ -n "$network" && -n "$project" ]] || return 1
  gcloud compute networks describe "$network" --project="$project" \
      --format="value(name)" >/dev/null 2>&1
}

# safe_destroy_phase WORKSPACE TFVARS LABEL RESOURCE_EXISTS [targets...]
# If RESOURCE_EXISTS=true  → run terraform destroy; on failure → state rm.
# If RESOURCE_EXISTS=false → skip destroy, go straight to state rm.
# Only runs state rm when destroy was skipped or failed (not on success).
safe_destroy_phase() {
  local workspace="$1" tfvars_file="$2" label="$3" resource_exists="$4"
  shift 4
  [[ $# -eq 0 ]] && return 0

  local needs_state_rm=false

  if [[ "$resource_exists" == "true" ]]; then
    if ! destroy_tfvars_targets "$workspace" "$tfvars_file" "$label" "$@"; then
      echo "  Phase '$label' destroy failed — resource may already be gone. Removing stale state."
      needs_state_rm=true
    fi
  else
    echo "  Skipping phase '$label' — primary resource not found in GCP."
    needs_state_rm=true
  fi

  if [[ "$needs_state_rm" == "true" ]]; then
    (
      cd "$TF_DIR"
      terraform init >/dev/null
      select_workspace "$workspace" >/dev/null
      for arg in "$@"; do
        [[ "$arg" == -target=* ]] || continue
        local addr="${arg#-target=}"
        terraform state rm "$addr"      2>/dev/null || true
        terraform state rm "${addr}[0]" 2>/dev/null || true
      done
    )
  fi
}

destroy_tfvars_targets() {
  local workspace="$1"
  local tfvars_file="$2"
  local phase_label="$3"
  shift 3 || true

  if [[ $# -eq 0 ]]; then
    return 0
  fi

  echo "Destroy phase: $phase_label"
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$workspace" >/dev/null
    terraform destroy -auto-approve -var-file "$tfvars_file" "$@"
  )
}

destroy_control_plane_in_phases() {
  local tfvars_file="$1"

  # Read resource identifiers needed for GCP existence checks.
  local _project _region _orch_svc _fe_svc _connector _vpc
  _project="$(tfvars_read_value "$tfvars_file" "project_id")"
  _region="$(tfvars_read_value "$tfvars_file" "region")"
  _orch_svc="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  _fe_svc="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  _connector="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_vpc_connector_name")"
  _vpc="$(tfvars_read_value "$tfvars_file" "vpc_name")"

  # Phase 0: Cloud Composer environment and its SA/IAM (independent of Cloud Run).
  local _composer_name _composer_exists=false
  _composer_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name")"
  if [[ -n "$_composer_name" ]]; then
    if gcloud composer environments describe "$_composer_name" \
        --location="$_region" --project="$_project" \
        --format="value(name)" >/dev/null 2>&1; then
      _composer_exists=true
    fi
  fi
  if [[ "$_composer_exists" == "true" ]]; then
    safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "composer-environment" "true" \
      -target=google_composer_environment.batch
    safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "composer-iam" "true" \
      -target=google_project_iam_member.composer_service_agent_v2_ext \
      -target=google_service_account_iam_member.composer_deployer_act_as \
      -target=google_service_account_iam_member.composer_runtime_token_creator_self \
      -target=google_service_account_iam_member.composer_act_as_batch_dataflow_worker \
      -target=google_service_account_iam_member.composer_token_creator_batch_dataflow_worker \
      -target=google_project_iam_member.composer_worker \
      -target=google_project_iam_member.composer_sql_client \
      -target=google_project_iam_member.composer_secret_accessor \
      -target=google_project_iam_member.composer_bq_data_editor \
      -target=google_project_iam_member.composer_bq_job_user \
      -target=google_project_iam_member.composer_dataflow_developer \
      -target=google_project_iam_member.composer_dataflow_worker \
      -target=google_project_iam_member.composer_storage_object_admin
    safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "composer-sa" "true" \
      -target=google_service_account.composer_runtime
  fi

  # Phase 1: remove Cloud Run services and public invoker bindings.
  # Check if either service still exists before attempting destroy.
  local _run_exists=false
  if gcp_cloud_run_service_exists "$_orch_svc" "$_region" "$_project" || \
     gcp_cloud_run_service_exists "$_fe_svc"  "$_region" "$_project"; then
    _run_exists=true
  fi
  safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "cloud-run" "$_run_exists" \
    -target=google_cloud_run_v2_service_iam_member.frontend_unauth \
    -target=google_cloud_run_v2_service_iam_member.orchestrator_unauth \
    -target=google_cloud_run_v2_service.frontend \
    -target=google_cloud_run_v2_service.orchestrator

  # Phase 2: remove IAM edges that block SA/connector deletion.
  # IAM bindings are idempotent — always attempt; fall back to state rm on failure.
  safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "iam-bindings" "true" \
    -target=google_service_account_iam_member.deployer_act_as_frontend_runtime_sa \
    -target=google_service_account_iam_member.deployer_act_as_orchestrator_runtime_sa \
    -target=google_project_iam_member.orchestrator_vpcaccess_user \
    -target=google_project_iam_member.orchestrator_cloudsql_client \
    -target=google_project_iam_member.orchestrator_secret_accessor \
    -target=google_project_iam_member.orchestrator_required_roles \
    -target=google_project_iam_member.orchestrator_sink_validation_roles \
    -target=google_project_iam_member.frontend_sink_validation_roles \
    -target=google_service_account_iam_member.deployer_act_as_cloud_build_custom_sa \
    -target=google_project_iam_member.cloud_build_custom_required_roles

  # Phase 3: VPC connector after workloads are detached.
  local _connector_exists=false
  gcp_vpc_connector_exists "$_connector" "$_region" "$_project" && _connector_exists=true
  safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "vpc-connector" "$_connector_exists" \
    -target=google_vpc_access_connector.orchestrator

  # Phase 4: service accounts after IAM removal.
  # Step 4a: Terraform-managed destroy (covers SAs that are in state).
  safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "service-accounts" "true" \
    -target=google_service_account.frontend_runtime \
    -target=google_service_account.orchestrator_runtime \
    -target=google_service_account.cloud_build_custom

  # Step 4b: Explicit gcloud cleanup for any SAs that survived (e.g. were
  # never in Terraform state, or state rm was used as fallback above).
  # SA emails are computed using the same formula as the Terraform locals.
  local _orch_svc_name _fe_svc_name _cb_sa_id
  _orch_svc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  _fe_svc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  _cb_sa_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "cloud_build_custom_sa_account_id")"

  local _orch_account_id _fe_account_id
  _orch_account_id="$(compute_cp_sa_account_id "$_orch_svc_name" "or" 2>/dev/null || true)"
  _fe_account_id="$(compute_cp_sa_account_id "$_fe_svc_name" "ui" 2>/dev/null || true)"

  local _sa_emails=()
  [[ -n "$_orch_account_id" ]] && _sa_emails+=("${_orch_account_id}@${_project}.iam.gserviceaccount.com")
  [[ -n "$_fe_account_id"   ]] && _sa_emails+=("${_fe_account_id}@${_project}.iam.gserviceaccount.com")
  [[ -n "$_cb_sa_id"        ]] && _sa_emails+=("${_cb_sa_id}@${_project}.iam.gserviceaccount.com")

  local _sa_email
  for _sa_email in "${_sa_emails[@]}"; do
    if gcloud iam service-accounts describe "$_sa_email" \
        --project="$_project" --format="value(email)" >/dev/null 2>&1; then
      echo "  Deleting service account: $_sa_email"
      gcloud iam service-accounts delete "$_sa_email" \
        --project="$_project" --quiet 2>/dev/null || \
        echo "  WARNING: could not delete $_sa_email (may require manual cleanup)"
    fi
  done

  # Phase 4c: Mark deployment as destroyed in cp_deployments (while DB is still alive).
  # Runs in a subshell so any failure here cannot abort Phase 5 (SQL deletion).
  local _destroy_sql_instance _destroy_sql_db _destroy_sql_user _destroy_sql_password
  _destroy_sql_instance="$(tfvars_read_value "$tfvars_file" "sql_instance_name")"
  _destroy_sql_db="$(tfvars_read_value "$tfvars_file" "sql_db_name")"
  _destroy_sql_user="$(tfvars_read_value "$tfvars_file" "sql_user_name")"
  _destroy_sql_password="$(get_sql_password 2>/dev/null || true)"
  if [[ -n "$_destroy_sql_instance" && -n "$_destroy_sql_password" ]]; then
    (
      _destroy_pub_ip_added=false
      if ! sql_instance_has_public_ip "$_destroy_sql_instance" "$_project" 2>/dev/null; then
        enable_sql_public_ip "$_destroy_sql_instance" "$_project" 2>/dev/null && \
          _destroy_pub_ip_added=true || true
      fi
      _active_dep_id="$(read_active_cp_deployment \
        "$_project" "$_region" "$_destroy_sql_instance" \
        "$_destroy_sql_db" "$_destroy_sql_user" "$_destroy_sql_password" 2>/dev/null | \
        grep '^CP_DEP_ID=' | cut -d= -f2- || true)"
      if [[ -n "$_active_dep_id" ]]; then
        echo "  Marking deployment #${_active_dep_id} as destroyed in cp_deployments ..."
        mark_cp_deployment_destroyed \
          "$_active_dep_id" "$_project" "$_region" "$_destroy_sql_instance" \
          "$_destroy_sql_db" "$_destroy_sql_user" "$_destroy_sql_password" || true
      fi
      if [[ "$_destroy_pub_ip_added" == "true" ]]; then
        disable_sql_public_ip "$_destroy_sql_instance" "$_project" 2>/dev/null || true
      fi
    ) || echo "  WARNING: Phase 4c (deployment record update) failed — continuing destroy."
  fi

  # Phase 5: Cloud SQL stack.
  # Must run before network destroy; check if instance still exists first.
  local _cp_instance _cp_project_id _cp_sql_alive=false
  _cp_instance="$(tfvars_read_value "$tfvars_file" "sql_instance_name")"
  _cp_project_id="$_project"
  if [[ -n "$_cp_instance" && -n "$_cp_project_id" ]]; then
    if gcloud sql instances describe "$_cp_instance" --project="$_cp_project_id" \
        --format="value(name)" >/dev/null 2>&1; then
      _cp_sql_alive=true
    fi
  fi
  if [[ "$_cp_sql_alive" == "true" ]]; then
    safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "sql" "true" \
      -target=google_sql_user.user \
      -target=google_sql_database.db \
      -target=google_sql_database_instance.pg
    # Explicit gcloud fallback: if TF destroy failed and state was rm'd, the
    # instance may still be running.  Delete it directly.
    if gcloud sql instances describe "$_cp_instance" \
        --project="$_cp_project_id" --format="value(name)" >/dev/null 2>&1; then
      echo "  SQL instance still exists after TF destroy — deleting via gcloud ..."
      gcloud sql instances delete "$_cp_instance" \
        --project="$_cp_project_id" --quiet 2>/dev/null || \
        echo "  WARNING: gcloud SQL delete failed — manual cleanup required for $_cp_instance"
    fi
  else
    echo "  Cloud SQL instance not found in GCP — skipping SQL destroy, removing state entries."
    (
      cd "$TF_DIR"
      terraform init >/dev/null
      select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
      for addr in \
          'google_sql_user.user' 'google_sql_user.user[0]' \
          'google_sql_database.db' 'google_sql_database.db[0]' \
          'google_sql_database_instance.pg' 'google_sql_database_instance.pg[0]'; do
        terraform state rm "$addr" 2>/dev/null || true
      done
    )
  fi

  # Phase 6: network resources last.
  local _vpc_exists=false
  gcp_vpc_network_exists "$_vpc" "$_project" && _vpc_exists=true
  safe_destroy_phase "$CONTROL_PLANE_WORKSPACE" "$tfvars_file" "network" "$_vpc_exists" \
    -target=google_compute_subnetwork.subnet \
    -target=google_compute_network.vpc

  # Final pass: catch any remaining control-plane resources in state.
  echo "Destroy phase: final-cleanup"
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
    terraform destroy -auto-approve -var-file "$tfvars_file"
  )
}

destroy_pipeline_in_phases() {
  local tfvars_file="$1"

  # Read resource identifiers needed for GCP existence checks.
  local _project _region _fn_name
  _project="$(tfvars_read_value "$tfvars_file" "project_id")"
  _region="$(tfvars_read_value "$tfvars_file" "region")"
  _fn_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "function_name")"

  # Phase 1: remove scheduler, invoker bindings, then Cloud Function.
  # Check if the Cloud Function still exists before attempting destroy.
  local _fn_exists=false
  gcp_cloud_function_exists "$_fn_name" "$_region" "$_project" && _fn_exists=true
  safe_destroy_phase "$PIPELINE_WORKSPACE" "$tfvars_file" "pipeline-workloads" "$_fn_exists" \
    -target=google_cloud_scheduler_job.function_trigger \
    -target=google_cloud_run_v2_service_iam_member.scheduler_invoker_run \
    -target=google_cloud_run_v2_service_iam_member.function_invoker_members \
    -target=google_cloudfunctions2_function.fn

  # Phase 2: remove pipeline IAM edges.
  # IAM bindings are idempotent — always attempt; fall back to state rm on failure.
  safe_destroy_phase "$PIPELINE_WORKSPACE" "$tfvars_file" "pipeline-iam-bindings" "true" \
    -target=google_service_account_iam_member.deployer_act_as_scheduler_invoker_sa \
    -target=google_service_account_iam_member.deployer_act_as_runtime_sa \
    -target=google_service_account_iam_member.deployer_act_as_build_sa \
    -target=google_service_account_iam_member.orchestrator_act_as_runtime_sa \
    -target=google_service_account_iam_member.orchestrator_act_as_build_sa \
    -target=google_project_iam_member.fn_cloudsql_client \
    -target=google_project_iam_member.fn_secret_accessor \
    -target=google_project_iam_member.fn_bq_job_user \
    -target=google_project_iam_member.fn_vpcaccess_user \
    -target=google_project_iam_member.fn_build_cloudbuild_builder \
    -target=google_project_iam_member.fn_build_artifactregistry_writer \
    -target=google_project_iam_member.fn_build_log_writer \
    -target=google_project_iam_member.fn_build_storage_object_viewer \
    -target=google_pubsub_topic_iam_member.fn_pubsub_publisher \
    -target=google_bigquery_dataset_iam_member.fn_bq_data_editor

  # Phase 3: source artifact object.
  safe_destroy_phase "$PIPELINE_WORKSPACE" "$tfvars_file" "pipeline-artifacts" "true" \
    -target=google_storage_bucket_object.fn_source_zip

  # Phase 3.5: drop all objects owned by the DB user before Terraform deletes
  # the user.  Cloud SQL rejects deletion if any objects remain owned by the
  # role.  Connect as the app user and run DROP OWNED BY CURRENT_USER CASCADE
  # so every table, sequence, schema, etc. is removed first.
  local _instance _db _user _password _project_id _region
  _instance="$(tfvars_read_value "$tfvars_file" "sql_instance_name")"
  _db="$(tfvars_read_value "$tfvars_file" "sql_db_name")"
  _user="$(tfvars_read_value "$tfvars_file" "sql_user_name")"
  _password="$(get_sql_password 2>/dev/null || true)"
  _project_id="$(tfvars_read_value "$tfvars_file" "project_id")"
  _region="$(tfvars_read_value "$tfvars_file" "region")"

  if [[ -n "$_instance" && -n "$_db" && -n "$_user" && -n "$_password" ]]; then
    if gcloud sql instances describe "$_instance" --project="$_project_id" \
        --format="value(name)" >/dev/null 2>&1; then
      echo ""
      echo "=== Pre-destroy: drop objects owned by '$_user' in '$_db' ==="
      local _sql_file
      _sql_file="$(mktemp)"
      printf 'DROP OWNED BY CURRENT_USER CASCADE;\n' > "$_sql_file"

      local _proxy_cmd=""
      if command -v cloud-sql-proxy >/dev/null 2>&1; then
        _proxy_cmd="cloud-sql-proxy"
      elif command -v cloud_sql_proxy >/dev/null 2>&1; then
        _proxy_cmd="cloud_sql_proxy"
      fi

      local _connection_name="${_project_id}:${_region}:${_instance}"
      local _proxy_port=15433

      if [[ -n "$_proxy_cmd" ]] && command -v psql >/dev/null 2>&1; then
        local _proxy_pid _proxy_log
        _proxy_log="$(mktemp)"
        if [[ "$_proxy_cmd" == "cloud-sql-proxy" ]]; then
          "$_proxy_cmd" "$_connection_name" --port="$_proxy_port" >"$_proxy_log" 2>&1 &
        else
          "$_proxy_cmd" -instances="${_connection_name}=tcp:${_proxy_port}" >"$_proxy_log" 2>&1 &
        fi
        _proxy_pid=$!
        local _attempts=0
        while ! (echo >/dev/tcp/127.0.0.1/"$_proxy_port") 2>/dev/null && [[ $_attempts -lt 15 ]]; do
          sleep 1
          ((_attempts++))
        done
        if (echo >/dev/tcp/127.0.0.1/"$_proxy_port") 2>/dev/null; then
          PGPASSWORD="$_password" psql \
            --host=127.0.0.1 --port="$_proxy_port" \
            --username="$_user" --dbname="$_db" \
            --no-password --file="$_sql_file" || true
        else
          echo "  WARNING: proxy did not start; skipping DROP OWNED BY step."
          cat "$_proxy_log" >&2
        fi
        kill "$_proxy_pid" 2>/dev/null || true
        wait "$_proxy_pid" 2>/dev/null || true
        rm -f "$_proxy_log"
      elif command -v psql >/dev/null 2>&1; then
        PGPASSWORD="$_password" gcloud sql connect "$_instance" \
          --user="$_user" --database="$_db" \
          --project="$_project_id" --quiet < "$_sql_file" || true
      else
        echo "  WARNING: neither cloud-sql-proxy nor psql found."
        echo "  If destroy fails, run manually before retrying:"
        echo "    gcloud sql connect $_instance --user=$_user --database=$_db --project=$_project_id"
        echo "    => DROP OWNED BY CURRENT_USER CASCADE;"
      fi
      rm -f "$_sql_file"
      echo "  Done."
    else
      echo "  SQL instance '$_instance' not found — skipping DROP OWNED BY step."
    fi
  fi

  # Phase 4: SQL stack (user can now be deleted cleanly).
  # Check whether the Cloud SQL instance still exists before attempting destroy.
  # If it is already gone (deleted out-of-band or by a previous partial destroy),
  # skip the terraform destroy entirely — it would only produce a 404 error —
  # and go straight to state rm to clean up stale state entries.
  local _sql_instance_alive=false
  if [[ -n "$_instance" && -n "$_project_id" ]]; then
    if gcloud sql instances describe "$_instance" --project="$_project_id" \
        --format="value(name)" >/dev/null 2>&1; then
      _sql_instance_alive=true
    fi
  fi

  if [[ "$_sql_instance_alive" == "true" ]]; then
    destroy_tfvars_targets "$PIPELINE_WORKSPACE" "$tfvars_file" "pipeline-sql" \
        -target=google_sql_user.user \
        -target=google_sql_database.db \
        -target=google_sql_database_instance.pg
  else
    echo "  Cloud SQL instance not found in GCP — skipping SQL destroy, removing state entries."
  fi

  # Always clean up state entries after destroy (or skip) so the final-cleanup
  # pass is not blocked by stale references.
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$PIPELINE_WORKSPACE" >/dev/null
    for addr in \
        'google_sql_user.user' 'google_sql_user.user[0]' \
        'google_sql_database.db' 'google_sql_database.db[0]' \
        'google_sql_database_instance.pg' 'google_sql_database_instance.pg[0]'; do
      terraform state rm "$addr" 2>/dev/null || true
    done
  )

  # Phase 5: private service networking resources.
  # These are GCP API-managed resources; always attempt and fall back to state rm.
  safe_destroy_phase "$PIPELINE_WORKSPACE" "$tfvars_file" "pipeline-service-networking" "true" \
    -target=google_service_networking_connection.private_vpc_connection \
    -target=google_compute_global_address.private_service_range

  # Phase 6: pipeline service accounts.
  # Service accounts are simple IAM resources — always attempt and fall back to state rm.
  safe_destroy_phase "$PIPELINE_WORKSPACE" "$tfvars_file" "pipeline-service-accounts" "true" \
    -target=google_service_account.scheduler_invoker \
    -target=google_service_account.fn_runtime \
    -target=google_service_account.fn_build

  # Final pass: catch any remaining pipeline resources in state.
  echo "Destroy phase: pipeline-final-cleanup"
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$PIPELINE_WORKSPACE" >/dev/null
    terraform destroy -auto-approve -var-file "$tfvars_file"
  )
}

compute_cp_sa_account_id() {
  # Replicates the Terraform local:
  #   orchestrator: "sa-cp-${substr(md5(service_name), 0, 10)}-or"
  #   frontend:     "sa-cp-${substr(md5(service_name), 0, 10)}-ui"
  local service_name="$1"
  local suffix="$2"   # "or" or "ui"
  local py_cmd hash
  py_cmd="$(get_python_cmd)" || return 1
  hash="$(printf '%s' "$service_name" | "$py_cmd" -c \
    'import sys, hashlib; print(hashlib.md5(sys.stdin.read().encode()).hexdigest()[:10])')"
  printf 'sa-cp-%s-%s' "$hash" "$suffix"
}

import_control_plane_runtime_sas_if_present() {
  local orchestrator_sa_email frontend_sa_email
  local orchestrator_account_id frontend_account_id

  # Primary: read SA email from the existing Cloud Run service (if still live).
  orchestrator_sa_email="$(
    gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" \
      --region="$REGION" \
      --project="$PROJECT_ID" \
      --format="value(template.serviceAccount)" 2>/dev/null || true
  )"
  frontend_sa_email="$(
    gcloud run services describe "$FRONTEND_SERVICE_NAME" \
      --region="$REGION" \
      --project="$PROJECT_ID" \
      --format="value(template.serviceAccount)" 2>/dev/null || true
  )"

  # Fallback: compute the expected SA email from the TF naming formula.
  # This handles the case where the Cloud Run service was deleted but the SA still exists.
  if [[ -z "$orchestrator_sa_email" ]]; then
    orchestrator_account_id="$(compute_cp_sa_account_id "$ORCHESTRATOR_SERVICE_NAME" "or" 2>/dev/null || true)"
    [[ -n "$orchestrator_account_id" ]] && \
      orchestrator_sa_email="${orchestrator_account_id}@${PROJECT_ID}.iam.gserviceaccount.com"
  fi
  if [[ -z "$frontend_sa_email" ]]; then
    frontend_account_id="$(compute_cp_sa_account_id "$FRONTEND_SERVICE_NAME" "ui" 2>/dev/null || true)"
    [[ -n "$frontend_account_id" ]] && \
      frontend_sa_email="${frontend_account_id}@${PROJECT_ID}.iam.gserviceaccount.com"
  fi

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    if [[ -n "$orchestrator_sa_email" ]] && \
        gcloud iam service-accounts describe "$orchestrator_sa_email" --project="$PROJECT_ID" >/dev/null 2>&1; then
      if ! terraform state show 'google_service_account.orchestrator_runtime[0]' >/dev/null 2>&1; then
        echo "Importing existing orchestrator runtime SA into Terraform state: $orchestrator_sa_email"
        terraform import -var-file "terraform.control-plane.auto.tfvars" \
          'google_service_account.orchestrator_runtime[0]' \
          "projects/${PROJECT_ID}/serviceAccounts/${orchestrator_sa_email}" >/dev/null
      fi
    fi

    if [[ -n "$frontend_sa_email" ]] && \
        gcloud iam service-accounts describe "$frontend_sa_email" --project="$PROJECT_ID" >/dev/null 2>&1; then
      if ! terraform state show 'google_service_account.frontend_runtime[0]' >/dev/null 2>&1; then
        echo "Importing existing frontend runtime SA into Terraform state: $frontend_sa_email"
        terraform import -var-file "terraform.control-plane.auto.tfvars" \
          'google_service_account.frontend_runtime[0]' \
          "projects/${PROJECT_ID}/serviceAccounts/${frontend_sa_email}" >/dev/null
      fi
    fi
  )
}

# Imports google_compute_global_address.private_service_range and
# google_service_networking_connection.private_vpc_connection into Terraform
# state when they already exist in GCP.  Both are created by the first deploy
# and must survive across re-deploys; without importing them Terraform errors
# with 409 alreadyExists on every subsequent run.
import_networking_prereqs_if_present() {
  local range_name vpc_self_link

  # The range name comes from var.service_networking_range_name (default: google-managed-services-range).
  range_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "service_networking_range_name")"
  range_name="${range_name:-google-managed-services-range}"

  vpc_self_link="projects/${PROJECT_ID}/global/networks/${VPC_NAME}"

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    # Global address
    if gcloud compute addresses describe "$range_name" \
        --global \
        --project="$PROJECT_ID" \
        --format="value(name)" >/dev/null 2>&1; then
      if ! terraform state show 'google_compute_global_address.private_service_range[0]' >/dev/null 2>&1; then
        echo "Importing existing private-service-range global address into Terraform state: $range_name"
        terraform import -var-file "terraform.control-plane.auto.tfvars" \
          'google_compute_global_address.private_service_range[0]' \
          "projects/${PROJECT_ID}/global/addresses/${range_name}" >/dev/null || true
      fi
    fi

    # Private VPC peering connection
    local has_peering
    has_peering="$(
      gcloud services vpc-peerings list \
        --network="$VPC_NAME" \
        --project="$PROJECT_ID" \
        --format="value(service)" 2>/dev/null \
        | grep -c "servicenetworking.googleapis.com" || true
    )"
    if [[ "${has_peering:-0}" -gt 0 ]]; then
      if ! terraform state show 'google_service_networking_connection.private_vpc_connection[0]' >/dev/null 2>&1; then
        echo "Importing existing private VPC connection into Terraform state"
        terraform import -var-file "terraform.control-plane.auto.tfvars" \
          'google_service_networking_connection.private_vpc_connection[0]' \
          "${vpc_self_link}:servicenetworking.googleapis.com" >/dev/null || true
      fi
    fi
  )
}

import_control_plane_cloud_run_services_if_present() {
  local tfvars_file="$1"
  local orchestrator_id frontend_id
  orchestrator_id="projects/${PROJECT_ID}/locations/${REGION}/services/${ORCHESTRATOR_SERVICE_NAME}"
  frontend_id="projects/${PROJECT_ID}/locations/${REGION}/services/${FRONTEND_SERVICE_NAME}"

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    if gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
      if ! terraform state show 'google_cloud_run_v2_service.orchestrator[0]' >/dev/null 2>&1; then
        echo "Importing existing Cloud Run service into Terraform state: $ORCHESTRATOR_SERVICE_NAME"
        if ! terraform import -var-file "$tfvars_file" \
          'google_cloud_run_v2_service.orchestrator[0]' \
          "$orchestrator_id" >/dev/null; then
          echo "Terraform import failed for $ORCHESTRATOR_SERVICE_NAME; deleting service directly via gcloud."
          gcloud run services delete "$ORCHESTRATOR_SERVICE_NAME" \
            --region="$REGION" \
            --project="$PROJECT_ID" \
            --quiet >/dev/null || true
        fi
      fi
    fi

    if gcloud run services describe "$FRONTEND_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
      if ! terraform state show 'google_cloud_run_v2_service.frontend[0]' >/dev/null 2>&1; then
        echo "Importing existing Cloud Run service into Terraform state: $FRONTEND_SERVICE_NAME"
        if ! terraform import -var-file "$tfvars_file" \
          'google_cloud_run_v2_service.frontend[0]' \
          "$frontend_id" >/dev/null; then
          echo "Terraform import failed for $FRONTEND_SERVICE_NAME; deleting service directly via gcloud."
          gcloud run services delete "$FRONTEND_SERVICE_NAME" \
            --region="$REGION" \
            --project="$PROJECT_ID" \
            --quiet >/dev/null || true
        fi
      fi
    fi
  )
}

import_control_plane_cloud_run_services_for_deploy() {
  local tfvars_file="$1"
  local orchestrator_id frontend_id
  local existing_orchestrator_connector configured_connector_name
  orchestrator_id="projects/${PROJECT_ID}/locations/${REGION}/services/${ORCHESTRATOR_SERVICE_NAME}"
  frontend_id="projects/${PROJECT_ID}/locations/${REGION}/services/${FRONTEND_SERVICE_NAME}"

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    if gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
      if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" ]]; then
        existing_orchestrator_connector="$(
          gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" \
            --region="$REGION" \
            --project="$PROJECT_ID" \
            --format='value(template.vpcAccess.connector)' 2>/dev/null || true
        )"
        configured_connector_name="${ORCHESTRATOR_VPC_CONNECTOR_NAME##*/}"
        existing_orchestrator_connector="${existing_orchestrator_connector##*/}"

        if [[ -z "$existing_orchestrator_connector" ]]; then
          echo "Existing orchestrator service '$ORCHESTRATOR_SERVICE_NAME' has no VPC connector. Terraform will attach '$configured_connector_name'."
        elif [[ "$existing_orchestrator_connector" != "$configured_connector_name" ]]; then
          echo "Existing orchestrator service '$ORCHESTRATOR_SERVICE_NAME' uses connector '$existing_orchestrator_connector'. Terraform will switch to '$configured_connector_name'."
        fi
      fi

      if ! terraform state show 'google_cloud_run_v2_service.orchestrator[0]' >/dev/null 2>&1; then
        echo "Importing existing Cloud Run service into Terraform state: $ORCHESTRATOR_SERVICE_NAME"
        if ! terraform import -var-file "$tfvars_file" \
          'google_cloud_run_v2_service.orchestrator[0]' \
          "$orchestrator_id" >/dev/null; then
          echo "Terraform import failed for $ORCHESTRATOR_SERVICE_NAME. Resolve import drift and retry." >&2
          return 1
        fi
      fi
    fi

    if gcloud run services describe "$FRONTEND_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
      if ! terraform state show 'google_cloud_run_v2_service.frontend[0]' >/dev/null 2>&1; then
        echo "Importing existing Cloud Run service into Terraform state: $FRONTEND_SERVICE_NAME"
        if ! terraform import -var-file "$tfvars_file" \
          'google_cloud_run_v2_service.frontend[0]' \
          "$frontend_id" >/dev/null; then
          echo "Terraform import failed for $FRONTEND_SERVICE_NAME. Resolve import drift and retry." >&2
          return 1
        fi
      fi
    fi
  )
}

build_unique_service_name_from_base() {
  local base_name="$1"
  local suffix
  suffix="$(date +%H%M%S)"
  suffix="${suffix:2:4}"
  printf '%s' "$(printf '%s-%s' "$base_name" "$suffix" | cut -c1-63)"
}

is_cloud_run_service_public() {
  local service_name="$1"
  local public_binding
  public_binding="$(
    gcloud run services get-iam-policy "$service_name" \
      --region="$REGION" \
      --project="$PROJECT_ID" \
      --flatten="bindings[].members" \
      --filter="bindings.role=roles/run.invoker AND bindings.members=allUsers" \
      --format="value(bindings.members)" 2>/dev/null || true
  )"
  [[ "$public_binding" == "allUsers" ]]
}

resolve_existing_service_name_for_deploy() {
  local current_name="$1"
  local use_connector="$2"
  local connector_name="$3"
  local allow_unauthenticated="$4"
  local role_label="$5"
  local existing_connector actual_public expected_public rotated

  if ! gcloud run services describe "$current_name" --region="$REGION" --project="$PROJECT_ID" >/dev/null 2>&1; then
    printf '%s' "$current_name"
    return 0
  fi

  expected_public="false"
  [[ "$allow_unauthenticated" == "true" ]] && expected_public="true"

  actual_public="false"
  if is_cloud_run_service_public "$current_name"; then
    actual_public="true"
  fi

  if [[ "$use_connector" == "true" ]]; then
    existing_connector="$(
      gcloud run services describe "$current_name" \
        --region="$REGION" \
        --project="$PROJECT_ID" \
        --format='value(template.vpcAccess.connector)' 2>/dev/null || true
    )"
    if [[ -z "$existing_connector" ]]; then
      existing_connector="$(
        gcloud run services describe "$current_name" \
          --region="$REGION" \
          --project="$PROJECT_ID" \
          --format='value(spec.template.metadata.annotations."run.googleapis.com/vpc-access-connector")' 2>/dev/null || true
      )"
    fi
    existing_connector="${existing_connector##*/}"
    connector_name="${connector_name##*/}"

    if [[ -z "$existing_connector" || "$existing_connector" != "$connector_name" ]]; then
      rotated="$(build_unique_service_name_from_base "$current_name")"
      echo "Existing $role_label service '$current_name' has different connector config; using new service name '$rotated'." >&2
      printf '%s' "$rotated"
      return 0
    fi
  fi

  if [[ "$actual_public" != "$expected_public" ]]; then
    rotated="$(build_unique_service_name_from_base "$current_name")"
    echo "Existing $role_label service '$current_name' has different public access config; using new service name '$rotated'." >&2
    printf '%s' "$rotated"
    return 0
  fi

  printf '%s' "$current_name"
}

resolve_control_plane_service_names_for_deploy() {
  local original_orchestrator original_frontend
  original_orchestrator="$ORCHESTRATOR_SERVICE_NAME"
  original_frontend="$FRONTEND_SERVICE_NAME"

  ORCHESTRATOR_SERVICE_NAME="$(
    resolve_existing_service_name_for_deploy \
      "$ORCHESTRATOR_SERVICE_NAME" \
      "false" \
      "$ORCHESTRATOR_VPC_CONNECTOR_NAME" \
      "true" \
      "orchestrator"
  )"
  FRONTEND_SERVICE_NAME="$(
    resolve_existing_service_name_for_deploy \
      "$FRONTEND_SERVICE_NAME" \
      "false" \
      "" \
      "true" \
      "frontend"
  )"

  if [[ "$ORCHESTRATOR_SERVICE_NAME" != "$original_orchestrator" ]]; then
    echo "Resolved orchestrator service name: $ORCHESTRATOR_SERVICE_NAME"
  fi
  if [[ "$FRONTEND_SERVICE_NAME" != "$original_frontend" ]]; then
    echo "Resolved frontend service name: $FRONTEND_SERVICE_NAME"
  fi
}

is_connector_failure() {
  local log_file="$1"
  grep -Eiq 'google_vpc_access_connector\.orchestrator|Serverless VPC Access|vpc-access connector|vpc-access connectors' "$log_file"
}

is_connector_cidr_conflict() {
  local log_file="$1"
  grep -iq 'Invalid IP CIDR range.*conflicts\|CIDR range was provided.*conflicts' "$log_file"
}

update_connector_cidr_in_tfvars() {
  local tfvars_file="$1"
  local cidr="$2"
  local tmp_file
  tmp_file="$(mktemp)"

  if grep -q '^orchestrator_vpc_connector_cidr = ' "$tfvars_file"; then
    awk -v cidr="$cidr" '
      /^orchestrator_vpc_connector_cidr = / { print "orchestrator_vpc_connector_cidr = \"" cidr "\""; next }
      { print }
    ' "$tfvars_file" > "$tmp_file"
  else
    cat "$tfvars_file" > "$tmp_file"
    printf '\norchestrator_vpc_connector_cidr = "%s"\n' "$cidr" >> "$tmp_file"
  fi

  mv "$tmp_file" "$tfvars_file"
}

upsert_tfvars_key() {
  local tfvars_file="$1"
  local key="$2"
  local rendered_value="$3"
  local tmp_file
  tmp_file="$(mktemp)"

  if [[ -f "$tfvars_file" ]]; then
    awk -v key="$key" -v rendered_value="$rendered_value" '
      BEGIN { pattern = "^[[:space:]]*" key "[[:space:]]*="; saw = 0 }
      $0 ~ pattern {
        if (!saw) {
          print key " = " rendered_value
          saw = 1
        }
        next
      }
      { print }
      END {
        if (!saw) print key " = " rendered_value
      }
    ' "$tfvars_file" > "$tmp_file"
  else
    printf '%s = %s\n' "$key" "$rendered_value" > "$tmp_file"
  fi

  mv "$tmp_file" "$tfvars_file"
}

sanitize_skipped_composer_tfvars() {
  local tfvars_file="$1"
  local deploy_composer composer_name composer_image composer_size

  [[ -f "$tfvars_file" ]] || return 0
  deploy_composer="$(tfvars_read_value "$tfvars_file" "deploy_composer" 2>/dev/null || true)"
  [[ "$deploy_composer" == "true" ]] && return 0

  composer_name="$(tfvars_read_value "$tfvars_file" "composer_environment_name" 2>/dev/null || true)"
  composer_image="$(tfvars_read_value "$tfvars_file" "composer_image_version" 2>/dev/null || true)"
  composer_size="$(tfvars_read_value "$tfvars_file" "composer_environment_size" 2>/dev/null || true)"

  [[ -n "$composer_name" ]] || upsert_tfvars_key "$tfvars_file" "composer_environment_name" "\"batch-airflow\""
  [[ -n "$composer_image" ]] || upsert_tfvars_key "$tfvars_file" "composer_image_version" "\"composer-2.16.9-airflow-2.9.3\""
  case "$composer_size" in
    ENVIRONMENT_SIZE_SMALL|ENVIRONMENT_SIZE_MEDIUM|ENVIRONMENT_SIZE_LARGE) ;;
    *) upsert_tfvars_key "$tfvars_file" "composer_environment_size" "\"ENVIRONMENT_SIZE_MEDIUM\"" ;;
  esac
}

api_gateway_apply_targets() {
  printf '%s\n' \
    -target=google_project_service.apis \
    -target=google_project_iam_member.orchestrator_required_roles \
    -target=google_service_account.api_gateway_sa \
    -target=google_service_account_iam_member.deployer_act_as_api_gateway_sa \
    -target=google_service_account_iam_member.orchestrator_act_as_api_gateway_sa \
    -target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming \
    -target=google_cloud_run_v2_service_iam_member.gateway_invoker_alerting \
    -target=google_cloud_run_v2_service_iam_member.gateway_invoker_small_extractor \
    -target=google_api_gateway_api.platform \
    -target=google_api_gateway_api_config.platform \
    -target=google_api_gateway_gateway.platform
}

refresh_api_gateway_backend_url() {
  local backend_label="$1"
  local function_name_key="$2"
  local function_name="$3"
  local url_key="$4"
  local backend_url="$5"
  local deploy_gateway api_gateway_region targets=()

  [[ -n "$backend_url" ]] || return 0
  [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]] || return 0

  deploy_gateway="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_api_gateway" || true)"
  if [[ "$deploy_gateway" != "true" ]]; then
    echo "API Gateway is not enabled in control-plane tfvars; skipping ${backend_label} route update."
    return 0
  fi

  api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" || true)"
  if [[ -z "$api_gateway_region" ]]; then
    echo "API Gateway region is not set in control-plane tfvars; skipping ${backend_label} route update."
    return 0
  fi

  [[ -n "$function_name" ]] && upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "$function_name_key" "\"$function_name\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "$url_key" "\"$backend_url\""

  # These functions are deployed outside the control-plane workspace. Keep the
  # route URL in tfvars, but do not let the gateway refresh recreate them.
  case "$url_key" in
    api_gateway_streaming_cf_url) upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_pipeline" "false" ;;
    api_gateway_alerting_cf_url) upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting" "false" ;;
  esac

  if [[ "$url_key" == "api_gateway_alerting_cf_url" ]]; then
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_from_email" "\"$ALERTING_FROM_EMAIL\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_host_secret_id" "\"$ALERTING_SMTP_HOST_SECRET_ID\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_user_secret_id" "\"$ALERTING_SMTP_USER_SECRET_ID\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_password_secret_id" "\"$ALERTING_SMTP_PASSWORD_SECRET_ID\""
  fi

  echo "Refreshing API Gateway route for ${backend_label}: ${backend_url}"
  import_control_plane_cloud_functions_if_present "terraform.control-plane.auto.tfvars" || true
  while IFS= read -r target; do
    [[ -n "$target" ]] && targets+=("$target")
  done < <(api_gateway_apply_targets)
  apply_tfvars \
    "$CONTROL_PLANE_WORKSPACE" \
    "terraform.control-plane.auto.tfvars" \
    "${targets[@]}"
}

control_plane_state_has_resource() {
  local resource_address="$1"

  [[ -n "$resource_address" ]] || return 1
  (
    cd "$TF_DIR"
    terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
    terraform state list 2>/dev/null | grep -Fxq "$resource_address"
  )
}

update_managed_bastion_defaults_in_tfvars() {
  local tfvars_file="$1"

  upsert_tfvars_key "$tfvars_file" "project_id" "\"$PROJECT_ID\""
  upsert_tfvars_key "$tfvars_file" "region" "\"$REGION\""
  upsert_tfvars_key "$tfvars_file" "location" "\"${LOCATION:-$REGION}\""
  upsert_tfvars_key "$tfvars_file" "control_plane_env_name" "\"$CONTROL_PLANE_ENV_NAME\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_network_region" "\"$BATCH_JUMP_HOST_NETWORK_REGION\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_control_plane_role_arn" "\"$BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_vpc_id" "\"$BATCH_JUMP_HOST_VPC_ID\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_subnet_id" "\"$BATCH_JUMP_HOST_SUBNET_ID\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_subnet_cidr" "\"$BATCH_JUMP_HOST_SUBNET_CIDR\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_subnet_name" "\"$BATCH_JUMP_HOST_SUBNET_NAME\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_security_group_id" "\"$BATCH_JUMP_HOST_SECURITY_GROUP_ID\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_security_group_name" "\"$BATCH_JUMP_HOST_SECURITY_GROUP_NAME\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_allowed_ssh_cidrs" "\"$BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS\""
  upsert_tfvars_key "$tfvars_file" "batch_jump_host_min_available_ip_count" "$BATCH_JUMP_HOST_MIN_AVAILABLE_IP_COUNT"
}

is_valid_connector_cidr() {
  local cidr="$1"
  python3 - "$cidr" <<'PY'
import ipaddress, sys
value = sys.argv[1].strip()
try:
    net = ipaddress.ip_network(value, strict=True)
except Exception:
    raise SystemExit(1)
if net.version != 4 or net.prefixlen != 28:
    raise SystemExit(1)
PY
}

# Checks the subnets in the VPC and returns the connector CIDR from tfvars
# (or the default 10.8.0.0/28), warning if it conflicts with existing subnets.
# prompt_connector_cidr
#
# Lists all existing subnet CIDRs across the entire VPC (all regions), shows
# the current connector CIDR, and prompts the user to confirm or change it.
# If the current CIDR already conflicts, a new value is REQUIRED before
# proceeding.  Sets the CONNECTOR_CIDR global.
#
# Called from prompt_common so the CIDR is locked in before the first apply.
prompt_connector_cidr() {
  local existing_cidrs conflict input_cidr
  CONNECTOR_CIDR="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_vpc_connector_cidr")"
  CONNECTOR_CIDR="${CONNECTOR_CIDR:-10.8.0.0/28}"

  # Query all subnet CIDRs across ALL regions so we catch connectors / subnets
  # in other regions that still count against the same VPC namespace.
  existing_cidrs="$(
    gcloud compute networks subnets list \
      --network="$VPC_NAME" \
      --project="$PROJECT_ID" \
      --format="value(ipCidrRange)" 2>/dev/null || true
  )"

  conflict="false"
  if [[ -n "$existing_cidrs" ]] && echo "$existing_cidrs" | grep -Fxq "$CONNECTOR_CIDR"; then
    conflict="true"
  fi

  echo ""
  echo "=== VPC Connector CIDR ==="
  if [[ -n "$existing_cidrs" ]]; then
    echo "  Existing subnet CIDRs in VPC '$VPC_NAME': $(printf '%s' "$existing_cidrs" | tr '\n' ' ')"
  fi

  if [[ "$conflict" == "true" ]]; then
    echo "  ERROR: '$CONNECTOR_CIDR' conflicts with an existing subnet."
    echo "  Enter a /28 that does not overlap any CIDR listed above."
    while true; do
      read -r -p "  New connector CIDR (required): " input_cidr
      if [[ -n "$input_cidr" ]] && is_valid_connector_cidr "$input_cidr"; then
        CONNECTOR_CIDR="$input_cidr"
        break
      fi
      echo "  Enter a valid IPv4 /28 CIDR — press Ctrl-C to abort."
    done
  else
    read -r -p "  VPC connector CIDR [$CONNECTOR_CIDR]: " input_cidr
    if [[ -n "$input_cidr" ]]; then
      if ! is_valid_connector_cidr "$input_cidr"; then
        echo "  Invalid connector CIDR '$input_cidr'. Expected an IPv4 /28, e.g. 10.8.0.0/28."
        exit 1
      fi
      CONNECTOR_CIDR="$input_cidr"
    fi
  fi

  echo "  Using connector CIDR: $CONNECTOR_CIDR"
}

# Alias kept for the call inside check_and_prompt_existing_resources.
check_connector_cidr_conflict() {
  prompt_connector_cidr
}

# resolve_connector_cidr_interactively
#
# Called from the retry block when a CIDR conflict is detected at apply time.
# Unlike prompt_connector_cidr it does NOT list all subnets (we're mid-apply);
# it simply requires a non-empty value, updates the tfvars, and updates
# CONNECTOR_CIDR so the caller can use the new value immediately.
resolve_connector_cidr_interactively() {
  echo ""
  echo "  CIDR conflict detected. Enter a /28 that does not overlap any existing subnet."
  echo "  (Run: gcloud compute networks subnets list --network=$VPC_NAME --project=$PROJECT_ID)"
  while true; do
    read -r -p "  New connector CIDR (required): " _resolved_cidr
    if [[ -n "$_resolved_cidr" ]] && is_valid_connector_cidr "$_resolved_cidr"; then
      CONNECTOR_CIDR="$_resolved_cidr"
      update_connector_cidr_in_tfvars "$CONTROL_PLANE_TFVARS_FILE" "$CONNECTOR_CIDR"
      echo "  Using connector CIDR: $CONNECTOR_CIDR"
      break
    fi
    echo "  Enter a valid IPv4 /28 CIDR — press Ctrl-C to abort."
  done
}

# ---------------------------------------------------------------------------
# Cloud SQL public-IP helpers
#
# The Cloud SQL Auth Proxy requires a routable path to the instance.  Private-
# IP-only instances are unreachable from a local machine, so we temporarily
# enable a public IP before each proxy session and remove it afterwards.
# ---------------------------------------------------------------------------

sql_instance_has_public_ip() {
  local instance="$1" project="$2"
  local result
  result="$(gcloud sql instances describe "$instance" --project="$project" \
    --format='value(settings.ipConfiguration.ipv4Enabled)' 2>/dev/null | tr -d '\r' || true)"
  [[ "$(printf '%s' "$result" | tr '[:upper:]' '[:lower:]')" == "true" ]]
}

enable_sql_public_ip() {
  local instance="$1" project="$2"
  echo "  Enabling public IP on Cloud SQL instance '$instance' (required for proxy) ..."
  gcloud sql instances patch "$instance" --project="$project" \
    --assign-ip --quiet
  echo "  Public IP enabled."
}

disable_sql_public_ip() {
  local instance="$1" project="$2"
  echo "  Removing public IP from Cloud SQL instance '$instance' ..."
  gcloud sql instances patch "$instance" --project="$project" \
    --no-assign-ip --quiet
  echo "  Public IP removed."
}

# ---------------------------------------------------------------------------
# run_sql_via_proxy  project region instance db user password sql_string
#
# Starts cloud-sql-proxy, pipes sql_string through psql, then kills proxy.
# Returns the psql exit code.  Caller is responsible for error handling.
# ---------------------------------------------------------------------------
run_sql_via_proxy() {
  local project_id="$1"
  local region="$2"
  local instance_name="$3"
  local db_name="$4"
  local db_user="$5"
  local db_password="$6"
  local sql_input="$7"   # SQL text to execute

  local proxy_cmd=""
  if command -v cloud-sql-proxy >/dev/null 2>&1; then
    proxy_cmd="cloud-sql-proxy"
  else
    local sdk_bin
    sdk_bin="$(gcloud info --format='value(installation.sdk_root)' 2>/dev/null)/bin"
    [[ -x "$sdk_bin/cloud-sql-proxy" ]] && proxy_cmd="$sdk_bin/cloud-sql-proxy"
  fi

  if [[ -z "$proxy_cmd" ]]; then
    echo "  ERROR: cloud-sql-proxy not found. Install with: gcloud components install cloud-sql-proxy" >&2
    return 1
  fi
  if ! command -v psql >/dev/null 2>&1; then
    echo "  ERROR: psql not found. Install postgresql-client." >&2
    return 1
  fi
  if [[ -z "$db_password" ]]; then
    echo "  ERROR: DB password resolved empty; refusing to invoke psql without credentials." >&2
    return 1
  fi

  local connection_name="${project_id}:${region}:${instance_name}"
  local proxy_port=15432
  local proxy_pid proxy_log sql_tmp
  proxy_log="$(mktemp)"
  sql_tmp="$(mktemp /tmp/cp_sql_XXXXXX.sql)"
  printf '%s' "$sql_input" > "$sql_tmp"

  "$proxy_cmd" "$connection_name" --port="$proxy_port" >"$proxy_log" 2>&1 &
  proxy_pid=$!

  local attempts=0
  while ! (echo >/dev/tcp/127.0.0.1/"$proxy_port") 2>/dev/null && [[ $attempts -lt 20 ]]; do
    sleep 1
    ((attempts++))
  done

  local psql_exit=0
  if (echo >/dev/tcp/127.0.0.1/"$proxy_port") 2>/dev/null; then
    PGPASSWORD="$db_password" psql \
      --host=127.0.0.1 --port="$proxy_port" \
      --username="$db_user" --dbname="$db_name" \
      --no-password -v ON_ERROR_STOP=1 \
      -f "$sql_tmp" || psql_exit=$?
  else
    echo "  ERROR: cloud-sql-proxy did not become ready." >&2
    cat "$proxy_log" >&2
    psql_exit=1
  fi

  kill "$proxy_pid" 2>/dev/null || true
  wait "$proxy_pid" 2>/dev/null || true
  rm -f "$proxy_log" "$sql_tmp"
  return $psql_exit
}

# run_sql_query_via_proxy  project region instance db user password sql_query
# Like run_sql_via_proxy but returns stdout (query results), not exit code.
run_sql_query_via_proxy() {
  local project_id="$1"
  local region="$2"
  local instance_name="$3"
  local db_name="$4"
  local db_user="$5"
  local db_password="$6"
  local sql_query="$7"

  local proxy_cmd=""
  if command -v cloud-sql-proxy >/dev/null 2>&1; then
    proxy_cmd="cloud-sql-proxy"
  else
    local sdk_bin
    sdk_bin="$(gcloud info --format='value(installation.sdk_root)' 2>/dev/null)/bin"
    [[ -x "$sdk_bin/cloud-sql-proxy" ]] && proxy_cmd="$sdk_bin/cloud-sql-proxy"
  fi

  [[ -z "$proxy_cmd" ]] && return 1
  command -v psql >/dev/null 2>&1 || return 1

  local connection_name="${project_id}:${region}:${instance_name}"
  local proxy_port=15433
  local proxy_pid proxy_log
  proxy_log="$(mktemp)"

  "$proxy_cmd" "$connection_name" --port="$proxy_port" >"$proxy_log" 2>&1 &
  proxy_pid=$!

  local attempts=0
  while ! (echo >/dev/tcp/127.0.0.1/"$proxy_port") 2>/dev/null && [[ $attempts -lt 20 ]]; do
    sleep 1
    ((attempts++))
  done

  local output=""
  if (echo >/dev/tcp/127.0.0.1/"$proxy_port") 2>/dev/null; then
    output="$(PGPASSWORD="$db_password" psql \
      --host=127.0.0.1 --port="$proxy_port" \
      --username="$db_user" --dbname="$db_name" \
      --no-password --tuples-only --no-align \
      -c "$sql_query" 2>/dev/null || true)"
  fi

  kill "$proxy_pid" 2>/dev/null || true
  wait "$proxy_pid" 2>/dev/null || true
  rm -f "$proxy_log"
  printf '%s' "$output"
}

# ---------------------------------------------------------------------------
# cp_deployment helpers — track infrastructure deployments in cp_deployments.
# ---------------------------------------------------------------------------

# insert_cp_deployment_record
# Inserts a row into cp_deployments after a successful control-plane deploy.
# Uses globals: PROJECT_ID REGION PROJECT_PREFIX PIPELINE_PREFIX VPC_NAME
#               SUBNET_NAME SQL_INSTANCE_NAME SQL_DB_NAME SQL_USER_NAME
#               SQL_USER_PASSWORD ORCHESTRATOR_SERVICE_NAME FRONTEND_SERVICE_NAME
#               ORCHESTRATOR_VPC_CONNECTOR_NAME TF_SA_EMAIL
insert_cp_deployment_record() {
  # Globals are only populated during a full deploy run. When called from a
  # standalone schema-init (option 1), they may be unset — skip gracefully.
  if [[ -z "${PROJECT_ID:-}" ]]; then
    return 0
  fi

  local deployer
  deployer="$(gcloud config get-value account 2>/dev/null | tr -d '\r' || true)"
  deployer="${deployer:-${TF_SA_EMAIL:-unknown}}"

  local sql
  sql="INSERT INTO cp_deployments
    (project_id, region, project_prefix, pipeline_prefix,
     vpc_name, subnet_name,
     sql_instance_name, sql_db_name, sql_user_name,
     orchestrator_service, frontend_service, connector_name, deployed_by)
  VALUES
    ('${PROJECT_ID}', '${REGION:-}', '${PROJECT_PREFIX:-}', '${PIPELINE_PREFIX:-}',
     '${VPC_NAME:-}', '${SUBNET_NAME:-}',
     '${SQL_INSTANCE_NAME:-}', '${SQL_DB_NAME:-}', '${SQL_USER_NAME:-}',
     '${ORCHESTRATOR_SERVICE_NAME:-}', '${FRONTEND_SERVICE_NAME:-}',
     '${ORCHESTRATOR_VPC_CONNECTOR_NAME:-}', '${deployer}')
  ON CONFLICT DO NOTHING;"

  echo "  Recording deployment in cp_deployments ..."
  if run_sql_via_proxy \
      "$PROJECT_ID" "$REGION" "$SQL_INSTANCE_NAME" \
      "$SQL_DB_NAME" "$SQL_USER_NAME" "$SQL_USER_PASSWORD" \
      "$sql"; then
    echo "  Deployment record saved."
  else
    echo "  WARNING: Could not save deployment record (non-fatal)." >&2
  fi
}

upsert_control_plane_environment_metadata() {
  local project_id="$1"
  local region="$2"
  local instance_name="$3"
  local db_name="$4"
  local db_user="$5"
  local db_password="$6"
  local env_name="$7"
  local env_id deployer sql

  [[ -n "$project_id" && -n "$region" && -n "$instance_name" && -n "$db_name" && -n "$db_user" && -n "$db_password" && -n "$env_name" ]] || return 0

  env_name="$(to_lower "$env_name")"
  env_id="$(compute_control_plane_env_id "$project_id" "$env_name")"
  deployer="$(gcloud config get-value account 2>/dev/null | tr -d '\r' || true)"
  deployer="${deployer:-${TF_SA_EMAIL:-bootstrap}}"

  read -r -d '' sql <<SQL || true
INSERT INTO environments (
  env_id, name, gcp_project_id, region, default_network, created_at, created_by
)
VALUES (
  '${env_id}'::uuid, '${env_name}', '${project_id}', '${region}', NULL, NOW(), '${deployer}'
)
ON CONFLICT (gcp_project_id, name) DO UPDATE SET
  region = EXCLUDED.region,
  default_network = COALESCE(EXCLUDED.default_network, environments.default_network);
SQL

  echo "=== Control-plane environment metadata ==="
  if run_sql_via_proxy \
      "$project_id" "$region" "$instance_name" \
      "$db_name" "$db_user" "$db_password" \
      "$sql"; then
    echo "  environments row ensured: ${env_name} (${env_id})"
  else
    echo "  WARNING: could not upsert environments row (non-fatal)." >&2
  fi
}

# read_active_cp_deployment
# Prints the latest active cp_deployments row as KEY=VALUE lines on stdout.
# Caller can eval the output to load the values into local vars.
# Returns 1 if no record found or proxy unavailable.
read_active_cp_deployment() {
  local project_id="$1"
  local region="$2"
  local instance_name="$3"
  local db_name="$4"
  local db_user="$5"
  local db_password="$6"

  # Single column with embedded newlines — psql prints it verbatim with --tuples-only --no-align.
  local sql="SELECT
    'CP_DEP_ID='           || id::text                            || E'\n' ||
    'CP_DEP_PROJECT_ID='   || coalesce(project_id,'')             || E'\n' ||
    'CP_DEP_REGION='       || coalesce(region,'')                 || E'\n' ||
    'CP_DEP_SQL_INSTANCE=' || coalesce(sql_instance_name,'')      || E'\n' ||
    'CP_DEP_SQL_DB='       || coalesce(sql_db_name,'')            || E'\n' ||
    'CP_DEP_SQL_USER='     || coalesce(sql_user_name,'')          || E'\n' ||
    'CP_DEP_ORCHESTRATOR=' || coalesce(orchestrator_service,'')   || E'\n' ||
    'CP_DEP_FRONTEND='     || coalesce(frontend_service,'')       || E'\n' ||
    'CP_DEP_CONNECTOR='    || coalesce(connector_name,'')         || E'\n' ||
    'CP_DEP_VPC_NAME='     || coalesce(vpc_name,'')
  FROM cp_deployments WHERE status = 'active'
  ORDER BY deployed_at DESC LIMIT 1;"

  local raw
  raw="$(run_sql_query_via_proxy \
    "$project_id" "$region" "$instance_name" \
    "$db_name" "$db_user" "$db_password" \
    "$sql" 2>/dev/null || true)"

  [[ -z "$raw" ]] && return 1
  # psql --tuples-only --no-align returns one value per line for each column in a row
  printf '%s\n' "$raw"
}

# mark_cp_deployment_destroyed  dep_id project region instance db user password
mark_cp_deployment_destroyed() {
  local dep_id="$1"
  local project_id="$2"
  local region="$3"
  local instance_name="$4"
  local db_name="$5"
  local db_user="$6"
  local db_password="$7"

  [[ -z "$dep_id" ]] && return 0

  local sql="UPDATE cp_deployments
    SET status = 'destroyed', destroyed_at = now()
    WHERE id = ${dep_id}::bigint AND status = 'active';"

  run_sql_via_proxy \
    "$project_id" "$region" "$instance_name" \
    "$db_name" "$db_user" "$db_password" \
    "$sql" 2>/dev/null || true
}

ensure_gcloud_auth() {
  # ── Option A: service account key file (preferred) ──────────────────────────
  # If GOOGLE_APPLICATION_CREDENTIALS already points to a valid key, derive the
  # SA email from it and activate — no prompts needed.
  local _key_file="${GOOGLE_APPLICATION_CREDENTIALS:-}"
  if [[ -n "$_key_file" && -f "$_key_file" ]]; then
    local _sa_email_from_key
    _sa_email_from_key="$(python3 -c \
      "import json,sys; print(json.load(open('$_key_file')).get('client_email',''))" \
      2>/dev/null || true)"
    if [[ -n "$_sa_email_from_key" ]]; then
      echo "Found GOOGLE_APPLICATION_CREDENTIALS: $_key_file"
      echo "Activating service account: $_sa_email_from_key"
      command gcloud auth activate-service-account "$_sa_email_from_key" \
        --key-file="$_key_file" >/dev/null
      TF_SA_EMAIL="$_sa_email_from_key"
      echo "Authenticated as: $TF_SA_EMAIL"
      return 0
    fi
  fi

  # ── Prompt: pick an auth method ─────────────────────────────────────────────
  local current_account
  current_account="$(command gcloud config get-value account 2>/dev/null | tr -d '\r' || true)"
  local _has_current=false
  [[ -n "$current_account" && "$current_account" != "(unset)" ]] && _has_current=true

  echo ""
  echo "Authentication options:"
  echo "  1) Service account key file (recommended for CI / automation)"
  if [[ "$_has_current" == "true" ]]; then
    echo "  2) Use current gcloud account ($current_account)"
  fi
  echo "  3) Personal login via browser (gcloud auth login)"
  echo ""

  local _choices="1/3"
  [[ "$_has_current" == "true" ]] && _choices="1/2/3"
  read -r -p "Choice [$_choices]: " _auth_choice
  _auth_choice="${_auth_choice:-1}"

  case "$_auth_choice" in

    2)
      # ── Option B: existing gcloud account ──────────────────────────────────
      if [[ "$_has_current" != "true" ]]; then
        echo "No active gcloud account found. Choose option 1 or 3." >&2
        exit 1
      fi
      echo "Verifying credentials for: $current_account ..."
      if ! gcloud projects list --limit=1 --account="$current_account" >/dev/null 2>&1; then
        echo ""
        echo "ERROR: gcloud credentials for '$current_account' are invalid or expired."
        echo "Choose option 3 to log in again."
        echo ""
        exit 1
      fi
      TF_SA_EMAIL="$current_account"
      echo "Using existing gcloud login for: $TF_SA_EMAIL"

      # Need a key file for GOOGLE_APPLICATION_CREDENTIALS (Terraform ADC).
      read -r -p "Path to service account key JSON for GOOGLE_APPLICATION_CREDENTIALS: " _key_file
      if [[ -z "$_key_file" || ! -f "$_key_file" ]]; then
        echo "Service account key file not found: $_key_file" >&2
        exit 1
      fi
      export GOOGLE_APPLICATION_CREDENTIALS="$_key_file"
      echo "Using GOOGLE_APPLICATION_CREDENTIALS=$GOOGLE_APPLICATION_CREDENTIALS"
      return 0
      ;;

    3)
      # ── Option C: personal browser login ───────────────────────────────────
      echo ""
      echo "Opening browser for gcloud authentication ..."
      command gcloud auth login --update-adc 2>&1
      # --update-adc also writes application default credentials, so Terraform
      # will pick them up automatically without a key file.
      local _logged_in_account
      _logged_in_account="$(command gcloud config get-value account 2>/dev/null | tr -d '\r' || true)"
      if [[ -z "$_logged_in_account" || "$_logged_in_account" == "(unset)" ]]; then
        echo "ERROR: gcloud auth login did not complete successfully." >&2
        exit 1
      fi
      echo "Verifying credentials for: $_logged_in_account ..."
      if ! gcloud projects list --limit=1 >/dev/null 2>&1; then
        echo "ERROR: credentials appear invalid after login." >&2
        exit 1
      fi
      TF_SA_EMAIL="$_logged_in_account"
      echo "Authenticated as: $TF_SA_EMAIL"
      # Unset key-file ADC so Terraform uses the user ADC written by --update-adc.
      unset GOOGLE_APPLICATION_CREDENTIALS
      return 0
      ;;

    *)
      # ── Option A (default): SA key file ────────────────────────────────────
      read -r -p "Path to Terraform deployer service account key JSON: " _key_file
      if [[ -z "$_key_file" || ! -f "$_key_file" ]]; then
        echo "Service account key file not found: $_key_file" >&2
        exit 1
      fi

      local _sa_email
      _sa_email="$(python3 -c \
        "import json,sys; print(json.load(open('$_key_file')).get('client_email',''))" \
        2>/dev/null || true)"
      if [[ -z "$_sa_email" ]]; then
        echo "Could not read client_email from key file — is it a valid service account JSON key?" >&2
        exit 1
      fi

      echo "Activating service account: $_sa_email"
      command gcloud auth activate-service-account "$_sa_email" --key-file="$_key_file" >/dev/null

      export GOOGLE_APPLICATION_CREDENTIALS="$_key_file"
      TF_SA_EMAIL="$_sa_email"
      echo "Authenticated as: $TF_SA_EMAIL"
      echo "Using GOOGLE_APPLICATION_CREDENTIALS=$GOOGLE_APPLICATION_CREDENTIALS"
      ;;
  esac
}

build_shared_db_instance_name() {
  # Cloud SQL instance names: lowercase letters, numbers, hyphens; ≤ 98 chars.
  # Pattern: <project_prefix>-pg-control-plane-db
  printf '%s-pg-control-plane-db' "$1" | tr '[:upper:]' '[:lower:]' | cut -c1-80
}

build_shared_db_name() {
  # Postgres identifiers: replace hyphens with underscores.
  printf '%s_db' "${1//-/_}" | tr '[:upper:]' '[:lower:]'
}

build_shared_db_user_name() {
  printf '%s_user' "${1//-/_}" | tr '[:upper:]' '[:lower:]'
}

generate_db_password() {
  if command -v openssl >/dev/null 2>&1; then
    openssl rand -base64 32 | tr -d '+/=\n' | head -c 24
  else
    python3 -c "import secrets, string; print(''.join(secrets.choice(string.ascii_letters + string.digits) for _ in range(24)), end='')"
  fi
}

compute_control_plane_env_id() {
  local project_id="$1"
  local env_name="$2"
  python3 - "$project_id" "$env_name" <<'PY'
import sys
import uuid

project_id = sys.argv[1].strip()
env_name = sys.argv[2].strip().lower()
print(uuid.uuid5(uuid.NAMESPACE_DNS, f"environment:{project_id}:{env_name}"))
PY
}

manifest_platform_config_value() {
  local project_id="$1"
  local env_name="$2"
  local config_key="$3"
  local env_id manifest_path

  [[ -n "$project_id" && -n "$env_name" && -n "$config_key" ]] || return 0
  env_id="$(compute_control_plane_env_id "$project_id" "$env_name")"
  manifest_path="$CONTROL_PLANE_MANIFESTS_DIR/${project_id}__${env_id}.json"
  [[ -f "$manifest_path" ]] || return 0

  MANIFEST_PATH="$manifest_path" CONFIG_KEY="$config_key" python3 - <<'PY'
import json
import os
from pathlib import Path

manifest_path = Path(os.environ["MANIFEST_PATH"])
config_key = os.environ["CONFIG_KEY"]

try:
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
except Exception:
    raise SystemExit(0)

entry = (payload.get("platform_config") or {}).get(config_key)
if isinstance(entry, dict):
    value = str(entry.get("value") or "").strip()
    if value:
        print(value)
elif isinstance(entry, str):
    value = entry.strip()
    if value:
        print(value)
PY
}

refresh_control_plane_manifest_from_console() {
  local source_job="${1:-${BOOTSTRAP_MANIFEST_JOB_NAME:-bootstrap-script}}"
  local project_id region env_name env_id source_bucket dq_dataset pipeline_prefix
  local orchestrator_service_name frontend_service_name function_name small_extractor_function_name
  local alerting_function_name composer_env_name composer_location api_gateway_id api_gateway_region
  local orchestrator_url frontend_url orchestrator_sa
  local streaming_cf_url streaming_cf_sa small_extractor_url alerting_url
  local small_extractor_urls_by_region workspace_extractor_urls_by_region
  local composer_dags_bucket composer_airflow_url api_gateway_url
  local bastion_network_region bastion_role_arn bastion_vpc_id bastion_subnet_id
  local bastion_subnet_cidr bastion_subnet_name bastion_security_group_id
  local bastion_security_group_name bastion_allowed_ssh_cidrs
  local alerting_from_email alerting_smtp_host_secret_id alerting_smtp_user_secret_id alerting_smtp_password_secret_id
  local okta_issuer okta_client_id okta_redirect_uri

  project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" 2>/dev/null || true)"
  region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region" 2>/dev/null || true)"
  env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "control_plane_env_name" 2>/dev/null || true)"
  source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" 2>/dev/null || true)"
  dq_dataset="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "dq_bq_dataset" 2>/dev/null || true)"
  pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix" 2>/dev/null || true)"
  orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name" 2>/dev/null || true)"
  frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name" 2>/dev/null || true)"
  function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "function_name" 2>/dev/null || true)"
  small_extractor_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name" 2>/dev/null || true)"
  alerting_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_function_name" 2>/dev/null || true)"
  if [[ -z "$alerting_function_name" ]]; then
    alerting_function_name="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_function_name" 2>/dev/null || true)"
  fi
  api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" 2>/dev/null || true)"
  composer_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_environment_name" 2>/dev/null || true)"
  if [[ -z "$composer_env_name" ]]; then
    composer_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name" 2>/dev/null || true)"
  fi
  composer_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_location" 2>/dev/null || true)"
  bastion_network_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_network_region" 2>/dev/null || true)"
  bastion_role_arn="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_control_plane_role_arn" 2>/dev/null || true)"
  bastion_vpc_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_vpc_id" 2>/dev/null || true)"
  bastion_subnet_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_subnet_id" 2>/dev/null || true)"
  bastion_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_subnet_cidr" 2>/dev/null || true)"
  bastion_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_subnet_name" 2>/dev/null || true)"
  bastion_security_group_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_security_group_id" 2>/dev/null || true)"
  bastion_security_group_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_security_group_name" 2>/dev/null || true)"
  bastion_allowed_ssh_cidrs="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jump_host_allowed_ssh_cidrs" 2>/dev/null || true)"
  alerting_from_email="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_from_email" 2>/dev/null || true)"
  alerting_smtp_host_secret_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_host_secret_id" 2>/dev/null || true)"
  alerting_smtp_user_secret_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_user_secret_id" 2>/dev/null || true)"
  alerting_smtp_password_secret_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_password_secret_id" 2>/dev/null || true)"
  if [[ -f "$ALERTING_TFVARS_FILE" ]]; then
    alerting_from_email="${alerting_from_email:-$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_from_email" 2>/dev/null || true)}"
    alerting_smtp_host_secret_id="${alerting_smtp_host_secret_id:-$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_host_secret_id" 2>/dev/null || true)}"
    alerting_smtp_user_secret_id="${alerting_smtp_user_secret_id:-$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_user_secret_id" 2>/dev/null || true)}"
    alerting_smtp_password_secret_id="${alerting_smtp_password_secret_id:-$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_password_secret_id" 2>/dev/null || true)}"
  fi
  if [[ "${FRONTEND_OKTA_BUILD_ENABLED:-}" != "false" ]]; then
    okta_issuer="${VITE_OKTA_ISSUER:-${OKTA_ISSUER:-}}"
    okta_client_id="${VITE_OKTA_CLIENT_ID:-${OKTA_CLIENT_ID:-}}"
    okta_redirect_uri="${VITE_OKTA_REDIRECT_URI:-${OKTA_REDIRECT_URI:-}}"
  fi

  project_id="${project_id:-${PROJECT_ID:-}}"
  region="${region:-${REGION:-}}"
  api_gateway_region="${api_gateway_region:-$region}"
  env_name="${env_name:-${CONTROL_PLANE_ENV_NAME:-dev}}"
  dq_dataset="${dq_dataset:-DataQuality}"
  composer_location="${composer_location:-$region}"
  api_gateway_id="${pipeline_prefix:+${pipeline_prefix}-platform-gw}"

  if [[ -z "$project_id" ]]; then
    echo "=== Control-plane manifest refresh ==="
    echo "  Skipping manifest update: project_id is not available yet."
    return 0
  fi

  env_id="$(compute_control_plane_env_id "$project_id" "$env_name")"

  if [[ -n "$orchestrator_service_name" ]] && gcp_cloud_run_service_exists "$orchestrator_service_name" "$region" "$project_id"; then
    orchestrator_url="$(gcloud run services describe "$orchestrator_service_name" --region="$region" --project="$project_id" --format='value(status.url)' 2>/dev/null || true)"
    orchestrator_sa="$(gcloud run services describe "$orchestrator_service_name" --region="$region" --project="$project_id" --format='value(spec.template.spec.serviceAccountName)' 2>/dev/null || true)"
    if [[ -z "$orchestrator_sa" ]]; then
      orchestrator_sa="$(gcloud run services describe "$orchestrator_service_name" --region="$region" --project="$project_id" --format='value(template.serviceAccount)' 2>/dev/null || true)"
    fi
  fi

  if [[ -n "$frontend_service_name" ]] && gcp_cloud_run_service_exists "$frontend_service_name" "$region" "$project_id"; then
    frontend_url="$(gcloud run services describe "$frontend_service_name" --region="$region" --project="$project_id" --format='value(status.url)' 2>/dev/null || true)"
  fi

  if [[ -n "$function_name" ]] && gcp_cloud_function_exists "$function_name" "$region" "$project_id"; then
    streaming_cf_url="$(gcloud functions describe "$function_name" --gen2 --region="$region" --project="$project_id" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
    streaming_cf_sa="$(gcloud functions describe "$function_name" --gen2 --region="$region" --project="$project_id" --format='value(serviceConfig.serviceAccountEmail)' 2>/dev/null || true)"
  fi

  if [[ -n "$small_extractor_function_name" ]] && gcp_cloud_function_exists "$small_extractor_function_name" "$region" "$project_id"; then
    small_extractor_url="$(gcloud functions describe "$small_extractor_function_name" --gen2 --region="$region" --project="$project_id" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
  fi
  small_extractor_urls_by_region="$(
    cd "$TF_DIR"
    terraform output -json batch_small_extractor_urls_by_region 2>/dev/null || printf '{}'
  )"
  workspace_extractor_urls_by_region="$(
    cd "$TF_DIR"
    terraform output -json batch_workspace_extractor_urls_by_region 2>/dev/null || printf '{}'
  )"

  if [[ -n "$alerting_function_name" ]] && gcp_cloud_function_exists "$alerting_function_name" "$region" "$project_id"; then
    alerting_url="$(gcloud functions describe "$alerting_function_name" --gen2 --region="$region" --project="$project_id" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
  fi

  if [[ -n "$composer_env_name" ]] && gcloud composer environments describe "$composer_env_name" --location="$composer_location" --project="$project_id" >/dev/null 2>&1; then
    composer_dags_bucket="$(gcloud composer environments describe "$composer_env_name" --location="$composer_location" --project="$project_id" --format='value(config.dagGcsPrefix)' 2>/dev/null || true)"
    composer_airflow_url="$(gcloud composer environments describe "$composer_env_name" --location="$composer_location" --project="$project_id" --format='value(config.airflowUri)' 2>/dev/null || true)"
  fi

  if [[ -n "$api_gateway_id" ]] && gcloud api-gateway gateways describe "$api_gateway_id" --location="$api_gateway_region" --project="$project_id" >/dev/null 2>&1; then
    local _gateway_hostname
    _gateway_hostname="$(gcloud api-gateway gateways describe "$api_gateway_id" --location="$api_gateway_region" --project="$project_id" --format='value(defaultHostname)' 2>/dev/null || true)"
    [[ -n "$_gateway_hostname" ]] && api_gateway_url="https://${_gateway_hostname}"
  fi

  mkdir -p "$CONTROL_PLANE_MANIFESTS_DIR"

  local manifest_path
  manifest_path="$(
    MANIFEST_DIR="$CONTROL_PLANE_MANIFESTS_DIR" \
    MANIFEST_SOURCE_JOB="$source_job" \
    MANIFEST_UPDATED_BY="bootstrap-script" \
    MANIFEST_PROJECT_ID="$project_id" \
    MANIFEST_REGION="$region" \
    MANIFEST_ENV_NAME="$env_name" \
    MANIFEST_ENV_ID="$env_id" \
    MANIFEST_PIPELINE_PREFIX="$pipeline_prefix" \
    MANIFEST_SOURCE_BUCKET="$source_bucket" \
    MANIFEST_DQ_DATASET="$dq_dataset" \
    MANIFEST_STREAMING_DATAFLOW_TEMPLATE_GCS_PATH="${STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH:-}" \
    MANIFEST_BATCH_DATAFLOW_TEMPLATE_GCS_PATH="${BATCH_DATAFLOW_TEMPLATE_GCS_PATH:-}" \
    MANIFEST_ORCHESTRATOR_SERVICE_NAME="$orchestrator_service_name" \
    MANIFEST_ORCHESTRATOR_URL="$orchestrator_url" \
    MANIFEST_ORCHESTRATOR_SA="$orchestrator_sa" \
    MANIFEST_FRONTEND_SERVICE_NAME="$frontend_service_name" \
    MANIFEST_FRONTEND_URL="$frontend_url" \
    MANIFEST_STREAMING_FUNCTION_NAME="$function_name" \
    MANIFEST_STREAMING_CF_URL="$streaming_cf_url" \
    MANIFEST_STREAMING_CF_SA="$streaming_cf_sa" \
    MANIFEST_SMALL_EXTRACTOR_FUNCTION_NAME="$small_extractor_function_name" \
    MANIFEST_SMALL_EXTRACTOR_URL="$small_extractor_url" \
    MANIFEST_SMALL_EXTRACTOR_URLS_BY_REGION="$small_extractor_urls_by_region" \
    MANIFEST_WORKSPACE_EXTRACTOR_URLS_BY_REGION="$workspace_extractor_urls_by_region" \
    MANIFEST_ALERTING_FUNCTION_NAME="$alerting_function_name" \
    MANIFEST_ALERTING_URL="$alerting_url" \
    MANIFEST_COMPOSER_ENV_NAME="$composer_env_name" \
    MANIFEST_COMPOSER_LOCATION="$composer_location" \
    MANIFEST_COMPOSER_DAGS_BUCKET="$composer_dags_bucket" \
    MANIFEST_COMPOSER_AIRFLOW_URL="$composer_airflow_url" \
    MANIFEST_API_GATEWAY_ID="$api_gateway_id" \
    MANIFEST_API_GATEWAY_REGION="$api_gateway_region" \
    MANIFEST_API_GATEWAY_URL="$api_gateway_url" \
    MANIFEST_BATCH_JUMP_HOST_NETWORK_REGION="$bastion_network_region" \
    MANIFEST_BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN="$bastion_role_arn" \
    MANIFEST_BATCH_JUMP_HOST_VPC_ID="$bastion_vpc_id" \
    MANIFEST_BATCH_JUMP_HOST_SUBNET_ID="$bastion_subnet_id" \
    MANIFEST_BATCH_JUMP_HOST_SUBNET_CIDR="$bastion_subnet_cidr" \
    MANIFEST_BATCH_JUMP_HOST_SUBNET_NAME="$bastion_subnet_name" \
    MANIFEST_BATCH_JUMP_HOST_SECURITY_GROUP_ID="$bastion_security_group_id" \
    MANIFEST_BATCH_JUMP_HOST_SECURITY_GROUP_NAME="$bastion_security_group_name" \
    MANIFEST_BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS="$bastion_allowed_ssh_cidrs" \
    MANIFEST_ALERTING_FROM_EMAIL="$alerting_from_email" \
    MANIFEST_ALERTING_SMTP_HOST_SECRET_ID="$alerting_smtp_host_secret_id" \
    MANIFEST_ALERTING_SMTP_USER_SECRET_ID="$alerting_smtp_user_secret_id" \
    MANIFEST_ALERTING_SMTP_PASSWORD_SECRET_ID="$alerting_smtp_password_secret_id" \
    MANIFEST_FRONTEND_OKTA_BUILD_ENABLED="${FRONTEND_OKTA_BUILD_ENABLED:-}" \
    MANIFEST_OKTA_ISSUER="$okta_issuer" \
    MANIFEST_OKTA_CLIENT_ID="$okta_client_id" \
    MANIFEST_OKTA_REDIRECT_URI="$okta_redirect_uri" \
    python3 - <<'PY'
import json
import os
import re
import subprocess
from datetime import datetime, timezone
from pathlib import Path


def config_entry(value, config_type=None, description=None):
    entry = {"value": value}
    if config_type:
        entry["config_type"] = config_type
    if description:
        entry["description"] = description
    return entry


def runtime_entry(value, description=None):
    entry = {"value": value}
    if description:
        entry["description"] = description
    return entry


def merge(existing, incoming):
    merged = {}
    if isinstance(existing, dict):
        merged.update(existing)
    if isinstance(incoming, dict):
        for key, value in incoming.items():
            if value is None or value == "":
                continue
            if isinstance(value, dict) and isinstance(merged.get(key), dict):
                nested = merge(merged.get(key), value)
                if nested:
                    merged[key] = nested
                continue
            if isinstance(value, dict) and not value:
                continue
            merged[key] = value
    return merged


def gcloud_exists(args):
    result = subprocess.run(
        ["gcloud", *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    return result.returncode == 0


def service_account_exists(project_id, email):
    email = (email or "").strip()
    if not email:
        return False
    return gcloud_exists(["iam", "service-accounts", "describe", email, f"--project={project_id}"])


def bucket_exists(project_id, bucket):
    bucket = (bucket or "").strip()
    if not bucket:
        return False
    bucket_ref = bucket if bucket.startswith("gs://") else f"gs://{bucket}"
    return gcloud_exists(["storage", "buckets", "describe", bucket_ref, f"--project={project_id}"])


project_id = os.environ.get("MANIFEST_PROJECT_ID", "").strip()
env_name = os.environ.get("MANIFEST_ENV_NAME", "").strip() or "dev"
env_id = os.environ.get("MANIFEST_ENV_ID", "").strip()
region = os.environ.get("MANIFEST_REGION", "").strip() or None
pipeline_prefix = os.environ.get("MANIFEST_PIPELINE_PREFIX", "").strip()
source_bucket = os.environ.get("MANIFEST_SOURCE_BUCKET", "").strip()
dq_dataset = os.environ.get("MANIFEST_DQ_DATASET", "").strip() or "DataQuality"
streaming_template = os.environ.get("MANIFEST_STREAMING_DATAFLOW_TEMPLATE_GCS_PATH", "").strip()
batch_template = os.environ.get("MANIFEST_BATCH_DATAFLOW_TEMPLATE_GCS_PATH", "").strip()
source_job = os.environ.get("MANIFEST_SOURCE_JOB", "").strip() or "bootstrap-script"
updated_by = os.environ.get("MANIFEST_UPDATED_BY", "").strip() or "bootstrap-script"
manifest_dir = Path(os.environ["MANIFEST_DIR"])

orchestrator_name = os.environ.get("MANIFEST_ORCHESTRATOR_SERVICE_NAME", "").strip()
orchestrator_url = os.environ.get("MANIFEST_ORCHESTRATOR_URL", "").strip()
orchestrator_sa = os.environ.get("MANIFEST_ORCHESTRATOR_SA", "").strip()
frontend_name = os.environ.get("MANIFEST_FRONTEND_SERVICE_NAME", "").strip()
frontend_url = os.environ.get("MANIFEST_FRONTEND_URL", "").strip()
streaming_function_name = os.environ.get("MANIFEST_STREAMING_FUNCTION_NAME", "").strip()
streaming_cf_url = os.environ.get("MANIFEST_STREAMING_CF_URL", "").strip()
streaming_cf_sa = os.environ.get("MANIFEST_STREAMING_CF_SA", "").strip()
small_extractor_name = os.environ.get("MANIFEST_SMALL_EXTRACTOR_FUNCTION_NAME", "").strip()
small_extractor_url = os.environ.get("MANIFEST_SMALL_EXTRACTOR_URL", "").strip()
try:
    small_extractor_urls_by_region = json.loads(
        os.environ.get("MANIFEST_SMALL_EXTRACTOR_URLS_BY_REGION", "{}") or "{}"
    )
except (TypeError, ValueError):
    small_extractor_urls_by_region = {}
try:
    workspace_extractor_urls_by_region = json.loads(
        os.environ.get("MANIFEST_WORKSPACE_EXTRACTOR_URLS_BY_REGION", "{}") or "{}"
    )
except (TypeError, ValueError):
    workspace_extractor_urls_by_region = {}
alerting_name = os.environ.get("MANIFEST_ALERTING_FUNCTION_NAME", "").strip()
alerting_url = os.environ.get("MANIFEST_ALERTING_URL", "").strip()
composer_name = os.environ.get("MANIFEST_COMPOSER_ENV_NAME", "").strip()
composer_location = os.environ.get("MANIFEST_COMPOSER_LOCATION", "").strip() or region or ""
composer_dags_bucket = os.environ.get("MANIFEST_COMPOSER_DAGS_BUCKET", "").strip()
composer_airflow_url = os.environ.get("MANIFEST_COMPOSER_AIRFLOW_URL", "").strip().rstrip("/")
api_gateway_id = os.environ.get("MANIFEST_API_GATEWAY_ID", "").strip()
api_gateway_region = os.environ.get("MANIFEST_API_GATEWAY_REGION", "").strip()
api_gateway_url = os.environ.get("MANIFEST_API_GATEWAY_URL", "").strip()
bastion_network_region = os.environ.get("MANIFEST_BATCH_JUMP_HOST_NETWORK_REGION", "").strip()
bastion_role_arn = os.environ.get("MANIFEST_BATCH_JUMP_HOST_CONTROL_PLANE_ROLE_ARN", "").strip()
bastion_vpc_id = os.environ.get("MANIFEST_BATCH_JUMP_HOST_VPC_ID", "").strip()
bastion_subnet_id = os.environ.get("MANIFEST_BATCH_JUMP_HOST_SUBNET_ID", "").strip()
bastion_subnet_cidr = os.environ.get("MANIFEST_BATCH_JUMP_HOST_SUBNET_CIDR", "").strip()
bastion_subnet_name = os.environ.get("MANIFEST_BATCH_JUMP_HOST_SUBNET_NAME", "").strip()
bastion_security_group_id = os.environ.get("MANIFEST_BATCH_JUMP_HOST_SECURITY_GROUP_ID", "").strip()
bastion_security_group_name = os.environ.get("MANIFEST_BATCH_JUMP_HOST_SECURITY_GROUP_NAME", "").strip()
bastion_allowed_ssh_cidrs = os.environ.get("MANIFEST_BATCH_JUMP_HOST_ALLOWED_SSH_CIDRS", "").strip()
alerting_from_email = os.environ.get("MANIFEST_ALERTING_FROM_EMAIL", "").strip()
alerting_smtp_host_secret_id = os.environ.get("MANIFEST_ALERTING_SMTP_HOST_SECRET_ID", "").strip()
alerting_smtp_user_secret_id = os.environ.get("MANIFEST_ALERTING_SMTP_USER_SECRET_ID", "").strip()
alerting_smtp_password_secret_id = os.environ.get("MANIFEST_ALERTING_SMTP_PASSWORD_SECRET_ID", "").strip()
frontend_okta_build_enabled = os.environ.get("MANIFEST_FRONTEND_OKTA_BUILD_ENABLED", "").strip().lower()
okta_issuer = os.environ.get("MANIFEST_OKTA_ISSUER", "").strip()
okta_client_id = os.environ.get("MANIFEST_OKTA_CLIENT_ID", "").strip()
okta_redirect_uri = os.environ.get("MANIFEST_OKTA_REDIRECT_URI", "").strip()

platform_config = {}
runtime_config = {}
terraform_entities = {}
terraform_outputs = {}

if orchestrator_name or orchestrator_url:
    terraform_entities["orchestrator_service"] = {
        "name": orchestrator_name,
        "url": orchestrator_url,
    }
if frontend_name or frontend_url:
    terraform_entities["frontend_service"] = {
        "name": frontend_name,
        "url": frontend_url,
    }
if streaming_function_name:
    terraform_entities["streaming_function"] = {
        "name": streaming_function_name,
        "url": streaming_cf_url,
    }
if small_extractor_name:
    terraform_entities["small_extractor_function"] = {
        "name": small_extractor_name,
        "url": small_extractor_url,
    }
if alerting_name:
    terraform_entities["alerting_function"] = {
        "name": alerting_name,
        "url": alerting_url,
    }
if composer_name:
    terraform_entities["composer_environment"] = {
        "name": composer_name,
        "location": composer_location,
        "dags_bucket": composer_dags_bucket,
        "airflow_url": composer_airflow_url,
    }
if api_gateway_id:
    terraform_entities["api_gateway"] = {
        "gateway_id": api_gateway_id,
        "region": api_gateway_region or region,
        "url": api_gateway_url,
    }
if source_bucket:
    terraform_entities["source_bucket"] = {
        "name": source_bucket,
    }

safe_project = re.sub(r"[^A-Za-z0-9._-]+", "-", project_id).strip("-") or "project"
safe_env = re.sub(r"[^A-Za-z0-9._-]+", "-", env_id).strip("-") or "env"
manifest_path = manifest_dir / f"{safe_project}__{safe_env}.json"

existing = {}
if manifest_path.exists():
    try:
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        if isinstance(payload, dict):
            existing = payload
    except Exception:
        existing = {}

terraform_entities = merge(existing.get("terraform_entities"), terraform_entities)
platform_config = merge(existing.get("platform_config"), platform_config)
runtime_config = merge(existing.get("control_plane_runtime_config"), runtime_config)
terraform_outputs = merge(existing.get("terraform_outputs"), terraform_outputs)

platform_config.pop("bq_project", None)
platform_config["target_project"] = config_entry(project_id, "resource_id", "Default BigQuery target project ID")
platform_config["bq_dq_dataset"] = config_entry(dq_dataset, "resource_id", "BigQuery dataset for DQ stored procedures")
platform_config["control_plane_env_name"] = config_entry(env_name, "string", "Control-plane environment name")
platform_config["control_plane_env_id"] = config_entry(env_id, "string", "Deterministic environment UUID for control-plane scope")

if streaming_template:
    platform_config["streaming_dataflow_flex_template_gcs_path"] = config_entry(
        streaming_template,
        "resource_id",
        "Streaming Dataflow Flex Template metadata path used for per-pipeline Dataflow jobs",
    )
if batch_template:
    platform_config["batch_dataflow_template_gcs_path"] = config_entry(
        batch_template,
        "resource_id",
        "Batch JDBC-to-BigQuery Dataflow template GCS path",
    )

if any([
    bastion_network_region,
    bastion_role_arn,
    bastion_vpc_id,
    bastion_subnet_id,
    bastion_subnet_cidr,
    bastion_subnet_name,
    bastion_security_group_id,
    bastion_security_group_name,
    bastion_allowed_ssh_cidrs,
]):
    if bastion_network_region:
        platform_config["batch_jump_host_network_region"] = config_entry(
            bastion_network_region,
            "resource_id",
            "Managed batch bastion AWS region",
        )
    if bastion_role_arn:
        platform_config["batch_jump_host_control_plane_role_arn"] = config_entry(
            bastion_role_arn,
            "resource_id",
            "Managed batch bastion control-plane AWS role ARN",
        )
    if bastion_vpc_id:
        platform_config["batch_jump_host_vpc_id"] = config_entry(
            bastion_vpc_id,
            "resource_id",
            "Managed batch bastion AWS VPC ID",
        )
    if bastion_subnet_id:
        platform_config["batch_jump_host_subnet_id"] = config_entry(
            bastion_subnet_id,
            "resource_id",
            "Managed batch bastion subnet ID",
        )
    if bastion_subnet_cidr:
        platform_config["batch_jump_host_subnet_cidr"] = config_entry(
            bastion_subnet_cidr,
            "string",
            "Managed batch bastion subnet CIDR",
        )
    if bastion_subnet_name:
        platform_config["batch_jump_host_subnet_name"] = config_entry(
            bastion_subnet_name,
            "string",
            "Managed batch bastion subnet name",
        )
    if bastion_security_group_id:
        platform_config["batch_jump_host_security_group_id"] = config_entry(
            bastion_security_group_id,
            "resource_id",
            "Managed batch bastion security group ID",
        )
    if bastion_security_group_name:
        platform_config["batch_jump_host_security_group_name"] = config_entry(
            bastion_security_group_name,
            "string",
            "Managed batch bastion security group name",
        )
    if bastion_allowed_ssh_cidrs:
        platform_config["batch_jump_host_allowed_ssh_cidrs"] = config_entry(
            bastion_allowed_ssh_cidrs,
            "string",
            "Allowed SSH CIDRs for the shared managed batch bastion security group",
        )
if frontend_okta_build_enabled != "false":
    if okta_issuer:
        platform_config["okta_issuer"] = config_entry(
            okta_issuer,
            "url",
            "Okta issuer used by the frontend SPA",
        )
    if okta_client_id:
        platform_config["okta_client_id"] = config_entry(
            okta_client_id,
            "string",
            "Okta OIDC SPA client ID used by the frontend",
        )
    if okta_redirect_uri:
        platform_config["okta_redirect_uri"] = config_entry(
            okta_redirect_uri,
            "url",
            "Okta sign-in redirect URI used by the frontend SPA",
        )

if alerting_from_email:
    platform_config["alerting_from_email"] = config_entry(
        alerting_from_email,
        "email",
        "Sender address used by the alerting Cloud Function",
    )
if alerting_smtp_host_secret_id:
    platform_config["alerting_smtp_host_secret_id"] = config_entry(
        alerting_smtp_host_secret_id,
        "resource_id",
        "Secret Manager secret ID containing the alerting SMTP host",
    )
if alerting_smtp_user_secret_id:
    platform_config["alerting_smtp_user_secret_id"] = config_entry(
        alerting_smtp_user_secret_id,
        "resource_id",
        "Secret Manager secret ID containing the alerting SMTP user",
    )
if alerting_smtp_password_secret_id:
    platform_config["alerting_smtp_password_secret_id"] = config_entry(
        alerting_smtp_password_secret_id,
        "resource_id",
        "Secret Manager secret ID containing the alerting SMTP password",
    )

if streaming_cf_url:
    platform_config["streaming_cf_url"] = config_entry(streaming_cf_url, "url", "Main streaming Cloud Function URL")
    terraform_outputs["function_http_url"] = streaming_cf_url

if small_extractor_url:
    platform_config["small_extractor_cf_url"] = config_entry(small_extractor_url, "url", "Small-table extractor Cloud Function URL")
    runtime_config["small_extractor_cf_url"] = runtime_entry(small_extractor_url, "Small-table extractor Cloud Function URL for this environment")
    terraform_outputs["small_extractor_cf_url"] = small_extractor_url

if isinstance(small_extractor_urls_by_region, dict):
    terraform_outputs["batch_small_extractor_urls_by_region"] = small_extractor_urls_by_region
    for runtime_region, runtime_url in small_extractor_urls_by_region.items():
        if runtime_region and runtime_url:
            runtime_config[f"small_extractor_cf_url.{runtime_region}"] = runtime_entry(
                runtime_url,
                f"Small-table extractor URL in destination region {runtime_region}",
            )

if isinstance(workspace_extractor_urls_by_region, dict):
    terraform_outputs["batch_workspace_extractor_urls_by_region"] = workspace_extractor_urls_by_region
    for runtime_region, runtime_url in workspace_extractor_urls_by_region.items():
        if runtime_region and runtime_url:
            runtime_config[f"workspace_extractor_url.{runtime_region}"] = runtime_entry(
                runtime_url,
                f"Google Workspace extractor URL in destination region {runtime_region}",
            )

if alerting_url:
    platform_config["alerting_cf_url"] = config_entry(alerting_url, "url", "Alerting Cloud Function URL")
    terraform_outputs["alerting_cf_url"] = alerting_url

if composer_dags_bucket:
    platform_config["composer_dags_bucket"] = config_entry(composer_dags_bucket, "resource_id", "Cloud Composer DAGs GCS bucket prefix")
    runtime_config["composer_dags_bucket"] = runtime_entry(composer_dags_bucket, "Cloud Composer DAGs GCS bucket prefix for this environment")
    terraform_outputs["composer_dags_bucket"] = composer_dags_bucket

if composer_airflow_url:
    platform_config["composer_airflow_url"] = config_entry(composer_airflow_url, "url", "Cloud Composer Airflow web server URL")
    runtime_config["composer_airflow_url"] = runtime_entry(composer_airflow_url, "Cloud Composer Airflow web server URL for this environment")
    terraform_outputs["composer_airflow_url"] = composer_airflow_url

if composer_name and composer_dags_bucket:
    platform_config["composer_env_name"] = config_entry(composer_name, "resource_id", "Cloud Composer environment name")
    terraform_outputs["composer_environment_name"] = composer_name

if api_gateway_url:
    platform_config["api_gateway_url"] = config_entry(api_gateway_url, "url", "API Gateway base URL")
    terraform_outputs["api_gateway_url"] = api_gateway_url

if api_gateway_region:
    platform_config["api_gateway_region"] = config_entry(
        api_gateway_region,
        "string",
        "API Gateway region. Backend Cloud Functions and Cloud Run services keep the top-level manifest region.",
    )

if source_bucket and bucket_exists(project_id, source_bucket):
    bucket_ref = source_bucket if source_bucket.startswith("gs://") else f"gs://{source_bucket}"
    platform_config["cf_source_bucket"] = config_entry(bucket_ref, "resource_id", "GCS bucket for CF source ZIPs and JDBC JARs")
    platform_config["dataflow_staging_bucket"] = config_entry(bucket_ref, "resource_id", "GCS bucket for Dataflow staging (same as cf_source_bucket)")

if orchestrator_sa and service_account_exists(project_id, orchestrator_sa):
    platform_config["control_plane_api_sa_email"] = config_entry(orchestrator_sa, "email", "Control plane API (FastAPI backend) service account")
    terraform_outputs["orchestrator_runtime_sa_email"] = orchestrator_sa

if orchestrator_url:
    platform_config["control_plane_api_url"] = config_entry(orchestrator_url, "url", "Control plane API (FastAPI backend) URL")
    terraform_outputs["orchestrator_url"] = orchestrator_url

if streaming_cf_sa and service_account_exists(project_id, streaming_cf_sa):
    platform_config["streaming_exec_sa_email"] = config_entry(streaming_cf_sa, "email", "Shared streaming CF runtime service account (sa-streaming-cf-rt)")
    platform_config["streaming_cf_runtime_sa_email"] = config_entry(streaming_cf_sa, "email", "Shared streaming CF runtime SA (sa-streaming-cf-rt)")
    terraform_outputs["streaming_cf_runtime_sa_email"] = streaming_cf_sa

now = datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
source = merge(existing.get("source"), {
    "job_name": source_job,
    "build_id": now,
})

merged = {
    "env_id": env_id,
    "gcp_project_id": project_id,
    "env_name": env_name or existing.get("env_name") or None,
    "region": region or existing.get("region") or None,
    "source": source,
    "terraform_entities": terraform_entities,
    "terraform_outputs": terraform_outputs,
    "platform_config": platform_config,
    "control_plane_runtime_config": runtime_config,
    "updated_at": now,
    "updated_by": updated_by,
}

manifest_dir.mkdir(parents=True, exist_ok=True)
manifest_path.write_text(json.dumps(merged, indent=2, sort_keys=True) + "\n", encoding="utf-8")
print(manifest_path)
PY
  )"

  echo "=== Control-plane manifest refresh ==="
  echo "  Manifest updated: $manifest_path"
}

# ---------------------------------------------------------------------------
# get_sql_password
#
# Retrieves the Cloud SQL user password — which is now auto-generated by
# Terraform's random_password resource (sql.tf) and stored in Secret Manager.
# It is never written to tfvars files.
#
# Resolution order:
#   1. terraform output -raw sql_user_password  (reads from Terraform state;
#      available immediately after 'terraform apply' in the control-plane workspace)
#   2. gcloud secrets versions access (reads from Secret Manager; works after
#      apply even if Terraform state is not local)
#   3. SQL_USER_PASSWORD global if already set (backward compat / caller override)
#
# Prints the password to stdout; returns 1 if none of the sources succeed.
# ---------------------------------------------------------------------------
get_sql_password() {
  # 1. Try Terraform state output
  local _pw
  _pw="$(cd "$TF_DIR" && terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1; \
         terraform output -raw sql_user_password 2>/dev/null)" || _pw=""
  if [[ -n "$_pw" ]]; then
    printf '%s' "$_pw"
    return 0
  fi

  # 2. Try Secret Manager — accept both the shared SQL secret id used across
  #    the repo and the older orchestrator-specific alias:
  #    a) sql_user_password_secret_id from tfvars
  #    b) orchestrator_db_password_secret_id from tfvars
  #    c) derived name: <pipeline_prefix>-<project_id>-sql-user-password
  local _project_id _prefix _secret_id _secret_id_override _legacy_secret_id_override _gcloud_err
  _project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" 2>/dev/null || true)"
  _prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix" 2>/dev/null || true)"
  _prefix="${_prefix:-streaming}"
  _prefix="$(to_lower "$_prefix")"
  _secret_id="${_prefix}-${_project_id}-sql-user-password"
  _secret_id_override="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_user_password_secret_id" 2>/dev/null || true)"
  _legacy_secret_id_override="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_db_password_secret_id" 2>/dev/null || true)"

  if [[ -n "$_project_id" ]]; then
    local _ids_to_try=()
    [[ -n "$_secret_id_override" ]] && _ids_to_try+=("$_secret_id_override")
    [[ -n "$_legacy_secret_id_override" && "$_legacy_secret_id_override" != "$_secret_id_override" ]] && _ids_to_try+=("$_legacy_secret_id_override")
    _ids_to_try+=("$_secret_id")

    for _sid in "${_ids_to_try[@]}"; do
      _gcloud_err="$(mktemp)"
      _pw="$(gcloud secrets versions access latest \
        --secret="$_sid" --project="$_project_id" 2>"$_gcloud_err")" || _pw=""
      if [[ -n "$_pw" ]]; then
        rm -f "$_gcloud_err"
        printf '%s' "$_pw"
        return 0
      fi
      echo "  DEBUG: Secret Manager lookup failed for '$_sid': $(cat "$_gcloud_err")" >&2
      rm -f "$_gcloud_err"
    done
  fi

  # 3. Fall back to in-memory global (set by caller or legacy flow)
  if [[ -n "${SQL_USER_PASSWORD:-}" ]]; then
    printf '%s' "$SQL_USER_PASSWORD"
    return 0
  fi

  echo "  WARNING: could not retrieve SQL password from Terraform state or Secret Manager." >&2
  return 1
}

# ---------------------------------------------------------------------------
# Resolves shared DB config into SQL_INSTANCE_NAME / SQL_DB_NAME /
# SQL_USER_NAME globals.  Must be called after PROJECT_PREFIX is set.
#
# The DB password is NOT resolved here — it is auto-generated by Terraform
# (random_password in sql.tf) and stored in Secret Manager.  Use
# get_sql_password() to retrieve it after 'terraform apply'.
# ---------------------------------------------------------------------------
resolve_shared_db_config() {
  local default_instance_name default_db_name default_user_name

  default_instance_name="$(build_shared_db_instance_name "$PROJECT_PREFIX")"
  default_db_name="$(build_shared_db_name "$PROJECT_PREFIX")"
  default_user_name="$(build_shared_db_user_name "$PROJECT_PREFIX")"

  # Prefer values already stored in the control-plane tfvars.
  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    local existing_instance existing_db existing_user
    existing_instance="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_instance_name")"
    existing_db="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_db_name")"
    existing_user="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_user_name")"
    [[ -n "$existing_instance" ]] && default_instance_name="$existing_instance"
    [[ -n "$existing_db" ]]       && default_db_name="$existing_db"
    [[ -n "$existing_user" ]]     && default_user_name="$existing_user"
  fi

  echo ""
  echo "=== Shared PostgreSQL Database ==="
  echo "  One instance per project, shared by all pipelines."
  echo "  To reuse an existing manually-created instance, enter its name below."
  echo "  The DB password is auto-generated by Terraform and stored in Secret Manager."
  echo "  Retrieve it after apply with: terraform output -raw sql_user_password"
  prompt_with_default "Shared DB instance name" "$default_instance_name" SQL_INSTANCE_NAME
  SQL_DB_NAME="$default_db_name"
  SQL_USER_NAME="$default_user_name"
  echo "  DB name : $SQL_DB_NAME"
  echo "  DB user : $SQL_USER_NAME"
}

# Imports an existing Cloud SQL instance (and its database + user) into the
# Terraform control-plane workspace state so Terraform manages rather than
# recreates it on the next apply.
import_shared_db_if_exists() {
  local project_id="$1"
  local instance_name="$2"
  local db_name="$3"
  local user_name="$4"

  echo "Checking if Cloud SQL instance '$instance_name' already exists..."
  if ! gcloud sql instances describe "$instance_name" --project="$project_id" \
      --format="value(name)" >/dev/null 2>&1; then
    echo "  Instance not found in GCP — Terraform will create it."
    return 0
  fi

  echo "  Found existing instance. Importing into Terraform control-plane state..."
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    if ! terraform state show 'google_sql_database_instance.pg[0]' >/dev/null 2>&1; then
      echo "  Importing instance: $instance_name"
      terraform import -var-file "terraform.control-plane.auto.tfvars" \
        'google_sql_database_instance.pg[0]' \
        "projects/${project_id}/instances/${instance_name}" >/dev/null
    else
      echo "  Instance already in Terraform state — skipping import."
    fi

    if [[ -n "$db_name" ]] && ! terraform state show 'google_sql_database.db[0]' >/dev/null 2>&1; then
      echo "  Importing database: $db_name"
      terraform import -var-file "terraform.control-plane.auto.tfvars" \
        'google_sql_database.db[0]' \
        "${project_id}/${instance_name}/${db_name}" >/dev/null 2>/dev/null || true
    fi

    if [[ -n "$user_name" ]] && ! terraform state show 'google_sql_user.user[0]' >/dev/null 2>&1; then
      echo "  Importing user: $user_name"
      terraform import -var-file "terraform.control-plane.auto.tfvars" \
        'google_sql_user.user[0]' \
        "${project_id}/${instance_name}/${user_name}" >/dev/null 2>/dev/null || true
    fi
  )
  echo "  Import complete."
}

# Imports existing Secret Manager secrets (DB credentials) into Terraform
# state if they were created outside Terraform. Also adds a fresh secret
# version for db_password if the current stored value looks like a placeholder.
import_db_secrets_if_present() {
  local project_id="$1"
  local pipeline_prefix="$2"
  local secret_prefix db_host_id db_name_id db_user_id db_password_id

  secret_prefix="${pipeline_prefix}-${project_id}"
  db_host_id="${secret_prefix}-db-host"
  db_name_id="${secret_prefix}-db-name"
  db_user_id="${secret_prefix}-db-user"
  db_password_id="${secret_prefix}-sql-user-password"

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null

    local addr resource_id
    for pair in \
      "google_secret_manager_secret.db_host[0]:projects/${project_id}/secrets/${db_host_id}" \
      "google_secret_manager_secret.db_name[0]:projects/${project_id}/secrets/${db_name_id}" \
      "google_secret_manager_secret.db_user[0]:projects/${project_id}/secrets/${db_user_id}" \
      "google_secret_manager_secret.db_password[0]:projects/${project_id}/secrets/${db_password_id}"
    do
      addr="${pair%%:*}"
      resource_id="${pair#*:}"
      if gcloud secrets describe "${resource_id##*/secrets/}" --project="$project_id" >/dev/null 2>&1; then
        if ! terraform state show "$addr" >/dev/null 2>&1; then
          echo "  Importing secret: ${resource_id##*/secrets/}"
          terraform import -var-file "terraform.control-plane.auto.tfvars" \
            "$addr" "$resource_id" >/dev/null 2>/dev/null || true
        fi
      fi
    done
  )
}

# ---------------------------------------------------------------------------
# Ensure the PostgreSQL JDBC driver JAR is present in GCS.
#
# Checks gs://<bucket>/batch/drivers/postgresql-<version>.jar.
# If the object already exists, skips. Otherwise downloads from Maven Central
# and uploads via gsutil.
#
# Args: project_id  bucket_name  [drivers_prefix]  [driver_version]
# ---------------------------------------------------------------------------
ensure_postgres_jdbc_driver_in_gcs() {
  local project_id="$1"
  local bucket="$2"
  local prefix="${3:-batch/drivers}"
  local version="${4:-42.7.3}"

  if [[ -z "$bucket" ]]; then
    echo "  WARNING: source_bucket_name not set — skipping JDBC driver check." >&2
    return 0
  fi

  local jar_name="postgresql-${version}.jar"
  local gcs_path="gs://${bucket}/${prefix}/${jar_name}"

  echo ""
  echo "=== PostgreSQL JDBC driver ==="
  echo "  Checking $gcs_path ..."

  if gsutil -q stat "$gcs_path" 2>/dev/null; then
    echo "  Already present — skipping download."
    return 0
  fi

  echo "  Not found. Downloading postgresql-${version}.jar from Maven Central ..."
  local maven_url="https://repo1.maven.org/maven2/org/postgresql/postgresql/${version}/${jar_name}"
  local tmp_jar
  tmp_jar="$(mktemp "${TMPDIR:-/tmp}/pg_jdbc_XXXXXX.jar")"

  if ! curl -fsSL "$maven_url" -o "$tmp_jar"; then
    echo "  ERROR: Failed to download $maven_url" >&2
    rm -f "$tmp_jar"
    return 1
  fi

  echo "  Uploading to $gcs_path ..."
  if gsutil -q cp "$tmp_jar" "$gcs_path"; then
    echo "  JDBC driver uploaded: $gcs_path"
  else
    echo "  ERROR: gsutil upload failed." >&2
    rm -f "$tmp_jar"
    return 1
  fi

  rm -f "$tmp_jar"
}

# ---------------------------------------------------------------------------
# Initialise the control-plane PostgreSQL schema.
#
# Runs db/schema/control_plane_data_plane.sql via Cloud SQL Auth
# Proxy (preferred) or gcloud sql connect (fallback).  Every DDL statement
# uses IF NOT EXISTS / ON CONFLICT DO NOTHING, so this is safe to re-run.
#
# Args: project_id  region  instance_name  db_name  db_user  db_password
# ---------------------------------------------------------------------------
init_control_plane_db_schema() {
  local project_id="$1"
  local region="$2"
  local instance_name="$3"
  local db_name="$4"
  local db_user="$5"
  local db_password="$6"
  local is_fresh_db="${7:-true}"
  local drop_file="$ROOT_DIR/db/schema/drop_all_tables.sql"
  local schema_file="$ROOT_DIR/db/schema/control_plane_data_plane.sql"
  local seed_file="$ROOT_DIR/batch/dag_generator/samples/seed_batch_test_data.sql"

  echo ""
  echo "=== Control-plane DB schema initialisation ==="

  if [[ ! -f "$schema_file" ]]; then
    echo "  WARNING: Schema file not found: $schema_file"
    echo "  Skipping automatic schema init."
    return 0
  fi

  # For a reused DB, ask the user whether to re-apply schema and/or seed.
  local apply_schema="true"
  local apply_seed="true"
  if [[ "$is_fresh_db" != "true" ]]; then
    if [[ "$CONTROL_PLANE_INTERACTIVE_APPROVALS" == "true" ]]; then
      echo "  Existing DB detected. Schema uses IF NOT EXISTS and is safe to re-apply."
      read -r -p "  Re-apply schema (control_plane_data_plane.sql)? (Y/n): " reapply_schema_input
      if [[ -n "$reapply_schema_input" && "$(to_lower "$reapply_schema_input")" != "y" ]]; then
        apply_schema="false"
      fi
      echo "  WARNING: Seed data (seed_batch_test_data.sql) uses plain INSERTs with fixed UUIDs."
      echo "           Re-seeding will fail if those rows already exist."
      read -r -p "  Re-run seed data anyway? (y/N): " reapply_seed_input
      if [[ -z "$reapply_seed_input" || "$(to_lower "$reapply_seed_input")" != "y" ]]; then
        apply_seed="false"
      fi
    else
      echo "  Existing DB detected. Interactive approvals are disabled; re-applying schema and skipping seed data."
      apply_schema="true"
      apply_seed="false"
    fi
    if [[ "$apply_schema" == "false" && "$apply_seed" == "false" ]]; then
      echo "  Skipping schema init (both schema and seed declined)."
      return 0
    fi
  fi

  # Build a single SQL stream.
  # Fresh DB: drop all tables → schema → seed.
  # Reused DB: only the steps the user confirmed.
  _build_sql_stream() {
    if [[ "$is_fresh_db" == "true" ]]; then
      cat "$drop_file" "$schema_file"
      if [[ -f "$seed_file" ]]; then
        cat "$seed_file"
      else
        echo "  WARNING: Seed file not found, skipping: $seed_file" >&2
      fi
    else
      [[ "$apply_schema" == "true" ]] && cat "$schema_file"
      if [[ "$apply_seed" == "true" ]]; then
        if [[ -f "$seed_file" ]]; then
          cat "$seed_file"
        else
          echo "  WARNING: Seed file not found, skipping: $seed_file" >&2
        fi
      fi
    fi
  }

  local steps_label
  if [[ "$is_fresh_db" == "true" ]]; then
    steps_label="drop_all_tables → schema → seed_batch_test_data"
  else
    local step_parts=()
    [[ "$apply_schema" == "true" ]] && step_parts+=("schema")
    [[ "$apply_seed"   == "true" ]] && step_parts+=("seed_batch_test_data")
    steps_label="$(IFS=" → "; echo "${step_parts[*]}")"
  fi

  local sql_content
  sql_content="$(_build_sql_stream)"

  echo "  Connecting via cloud-sql-proxy ..."
  echo "  Instance : ${project_id}:${region}:${instance_name}"
  echo "  Database : $db_name   User: $db_user"
  echo "  Steps    : $steps_label"

  # Enable public IP once for the entire SQL session (schema + deployment record).
  local _pub_ip_added=false
  if ! sql_instance_has_public_ip "$instance_name" "$project_id"; then
    enable_sql_public_ip "$instance_name" "$project_id" || return 1
    _pub_ip_added=true
  fi

  local _init_rc=0
  run_sql_via_proxy \
      "$project_id" "$region" "$instance_name" \
      "$db_name" "$db_user" "$db_password" \
      "$sql_content" || _init_rc=$?

  if [[ $_init_rc -eq 0 ]]; then
    echo "  DB schema initialised successfully ($steps_label)."
    # Record deployment while public IP is still up (avoids a second enable/disable cycle).
    insert_cp_deployment_record || true
  else
    echo "  ERROR: Schema init failed."
  fi

  if [[ "$_pub_ip_added" == "true" ]]; then
    disable_sql_public_ip "$instance_name" "$project_id" || true
  fi

  return $_init_rc
}

# ---------------------------------------------------------------------------
# check_and_prompt_existing_resources
#
# Called after prompt_common (which resolves all resource names) but before
# Terraform apply. Existing resources are handled automatically:
#
# - if present and healthy/ready, reuse them
# - if present but not healthy/ready, delete and recreate them
#
# Globals set:
#   REUSE_SQL          – "true" | "false"
#   REUSE_ORCHESTRATOR – "true" | "false"
#   REUSE_FRONTEND     – "true" | "false"
#
# For "false" entries the existing GCP resource is deleted and its Terraform
# state entry is removed so that the subsequent apply creates it fresh.
# ---------------------------------------------------------------------------
check_and_prompt_existing_resources() {
  echo ""
  echo "=== Checking for existing GCP resources ==="
  local _sql_state _ready_status

  # ── Previous deployment record from cp_deployments ─────────────────────
  # Only query cp_deployments if the instance already has a public IP — we
  # don't enable/disable public IP here just for a display-only read.
  # Public IP will be managed later when DDL/DML actually runs.
  if [[ -n "$SQL_INSTANCE_NAME" && -n "$SQL_USER_PASSWORD" ]]; then
    local _dep_lines=""
    if sql_instance_has_public_ip "$SQL_INSTANCE_NAME" "$PROJECT_ID" 2>/dev/null; then
      _dep_lines="$(read_active_cp_deployment \
        "$PROJECT_ID" "$REGION" "$SQL_INSTANCE_NAME" \
        "$SQL_DB_NAME" "$SQL_USER_NAME" "$SQL_USER_PASSWORD" 2>/dev/null || true)"
    fi
    if [[ -n "$_dep_lines" ]]; then
      echo ""
      echo "  Last active deployment found in cp_deployments:"
      # Extract individual values for display
      local _dep_orch _dep_fe _dep_sql _dep_at _dep_id
      _dep_orch="$(printf '%s\n' "$_dep_lines" | grep '^CP_DEP_ORCHESTRATOR=' | cut -d= -f2-)"
      _dep_fe="$(printf '%s\n' "$_dep_lines" | grep '^CP_DEP_FRONTEND=' | cut -d= -f2-)"
      _dep_sql="$(printf '%s\n' "$_dep_lines" | grep '^CP_DEP_SQL_INSTANCE=' | cut -d= -f2-)"
      _dep_id="$(printf '%s\n' "$_dep_lines" | grep '^CP_DEP_ID=' | cut -d= -f2-)"
      [[ -n "$_dep_sql"  ]] && echo "    SQL instance  : $_dep_sql"
      [[ -n "$_dep_orch" ]] && echo "    Orchestrator  : $_dep_orch"
      [[ -n "$_dep_fe"   ]] && echo "    Frontend      : $_dep_fe"
      [[ -n "$_dep_id"   ]] && echo "    Deployment ID : $_dep_id"
    fi
  fi

  # ── VPC connector CIDR pre-flight check ────────────────────────────────
  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" && "$CREATE_ORCHESTRATOR_VPC_CONNECTOR" == "true" ]]; then
    check_connector_cidr_conflict
    # Persist the confirmed CIDR to tfvars so the first apply uses it.
    update_connector_cidr_in_tfvars "$CONTROL_PLANE_TFVARS_FILE" "$CONNECTOR_CIDR"
  fi

  # ── Cloud SQL instance ──────────────────────────────────────────────────
  if gcloud sql instances describe "$SQL_INSTANCE_NAME" \
      --project="$PROJECT_ID" \
      --format="value(name)" >/dev/null 2>&1; then
    echo ""
    echo "  Found existing Cloud SQL instance: $SQL_INSTANCE_NAME"
    _sql_state="$(get_sql_instance_state "$SQL_INSTANCE_NAME" "$PROJECT_ID" || true)"
    if [[ "$_sql_state" == "RUNNABLE" ]]; then
      REUSE_SQL="true"
      echo "  Cloud SQL instance is RUNNABLE and will be reused."
    else
      REUSE_SQL="false"
      echo "  Cloud SQL instance is not ready (state='${_sql_state:-unknown}') and will be recreated."
      echo "  Removing Terraform state entries for SQL instance..."
      (
        cd "$TF_DIR"
        terraform init >/dev/null
        select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
        for addr in \
            'google_sql_user.user' 'google_sql_user.user[0]' \
            'google_sql_database.db' 'google_sql_database.db[0]' \
            'google_sql_database_instance.pg' 'google_sql_database_instance.pg[0]'; do
          terraform state rm "$addr" 2>/dev/null || true
        done
      )
      echo "  Deleting Cloud SQL instance '$SQL_INSTANCE_NAME'..."
      gcloud sql instances delete "$SQL_INSTANCE_NAME" \
        --project="$PROJECT_ID" --quiet 2>/dev/null || true
    fi
  else
    REUSE_SQL="false"
    echo "  Cloud SQL instance '$SQL_INSTANCE_NAME' not found — will be created."
  fi

  # ── Cloud Run: orchestrator ─────────────────────────────────────────────
  if gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" \
      --region="$REGION" \
      --project="$PROJECT_ID" \
      --format="value(metadata.name)" >/dev/null 2>&1; then
    echo ""
    echo "  Found existing Cloud Run service: $ORCHESTRATOR_SERVICE_NAME"
    _ready_status="$(get_cloud_run_ready_status "$ORCHESTRATOR_SERVICE_NAME" "$REGION" "$PROJECT_ID" || true)"
    if [[ "$_ready_status" == "True" ]]; then
      REUSE_ORCHESTRATOR="true"
      echo "  Orchestrator service is READY and will be reused (updated in-place)."
    else
      REUSE_ORCHESTRATOR="false"
      echo "  Orchestrator service is not READY (Ready='${_ready_status:-unknown}') and will be recreated."
      (
        cd "$TF_DIR"
        terraform init >/dev/null
        select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
        terraform state rm 'google_cloud_run_v2_service.orchestrator[0]' 2>/dev/null || true
      )
      gcloud run services delete "$ORCHESTRATOR_SERVICE_NAME" \
        --region="$REGION" --project="$PROJECT_ID" --quiet 2>/dev/null || true
    fi
  else
    REUSE_ORCHESTRATOR="false"
    echo "  Orchestrator service '$ORCHESTRATOR_SERVICE_NAME' not found — will be created."
  fi

  # ── Cloud Run: frontend ─────────────────────────────────────────────────
  if gcloud run services describe "$FRONTEND_SERVICE_NAME" \
      --region="$REGION" \
      --project="$PROJECT_ID" \
      --format="value(metadata.name)" >/dev/null 2>&1; then
    echo ""
    echo "  Found existing Cloud Run service: $FRONTEND_SERVICE_NAME"
    _ready_status="$(get_cloud_run_ready_status "$FRONTEND_SERVICE_NAME" "$REGION" "$PROJECT_ID" || true)"
    if [[ "$_ready_status" == "True" ]]; then
      REUSE_FRONTEND="true"
      echo "  Frontend service is READY and will be reused (updated in-place)."
    else
      REUSE_FRONTEND="false"
      echo "  Frontend service is not READY (Ready='${_ready_status:-unknown}') and will be recreated."
      (
        cd "$TF_DIR"
        terraform init >/dev/null
        select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
        terraform state rm 'google_cloud_run_v2_service.frontend[0]' 2>/dev/null || true
      )
      gcloud run services delete "$FRONTEND_SERVICE_NAME" \
        --region="$REGION" --project="$PROJECT_ID" --quiet 2>/dev/null || true
    fi
  else
    REUSE_FRONTEND="false"
    echo "  Frontend service '$FRONTEND_SERVICE_NAME' not found — will be created."
  fi

  echo ""
  print_control_plane_rerun_summary
}

prompt_common() {
  local default_project_id default_region default_location default_vpc_name default_subnet_name default_subnet_cidr
  local default_connector_name default_orchestrator_service_name default_frontend_service_name
  local default_project_prefix default_pipeline_prefix default_control_plane_env_name
  local default_source_bucket
  local default_deploy_api_gateway default_api_gateway_region pipeline_function_name pipeline_scheduler_job_name
  local default_enable_alerting default_deploy_small_extractor default_batch_template_path default_streaming_template_path
  local default_build_images default_setup_smtp default_auto_package_small_extractor default_composer_mode
  local enable_api_gateway enable_alerting enable_small_extractor enable_batch_template enable_streaming_template enable_batch_dataflow_network build_images_now setup_smtp_now
  local auto_package_small_extractor feature_confirm
  local required_apis=()

  default_project_id=""
  default_region="asia-south1"
  default_location=""
  default_vpc_name=""
  default_subnet_name=""
  default_subnet_cidr="10.10.0.0/24"

  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
    default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
    default_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
    default_vpc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "vpc_name")"
    default_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_name")"
    default_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_cidr")"
    default_connector_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_vpc_connector_name")"
    default_orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
    default_frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
    default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
    default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"
    default_control_plane_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "control_plane_env_name")"
    default_source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name")"
    default_deploy_api_gateway="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_api_gateway")"
    default_api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region")"
    default_enable_alerting="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting")"
    default_deploy_small_extractor="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor")"
    default_batch_template_path="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_dataflow_template_gcs_path")"
    default_region="${default_region:-asia-south1}"
    default_location="${default_location:-$default_region}"
    default_vpc_name="${default_vpc_name:-}"
    default_subnet_name="${default_subnet_name:-}"
    default_subnet_cidr="${default_subnet_cidr:-10.10.0.0/24}"
  fi
  default_deploy_api_gateway="${default_deploy_api_gateway:-false}"
  default_enable_alerting="${default_enable_alerting:-false}"
  default_deploy_small_extractor="${default_deploy_small_extractor:-false}"
  default_build_images="true"
  default_setup_smtp="false"
  default_auto_package_small_extractor="true"

  prompt_with_default "GCP project_id" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  default_location="${default_location:-$REGION}"
  prompt_with_default "Location (usually same as region)" "$default_location" LOCATION
  default_project_prefix="${default_project_prefix:-$(build_project_prefix "$PROJECT_ID")}"
  default_pipeline_prefix="${default_pipeline_prefix:-$(build_pipeline_prefix "$default_project_prefix")}"
  prompt_with_default "Project prefix" "$default_project_prefix" PROJECT_PREFIX
  prompt_with_default "Pipeline prefix" "$default_pipeline_prefix" PIPELINE_PREFIX
  default_control_plane_env_name="${default_control_plane_env_name:-dev}"
  while true; do
    echo "Available control-plane environment names: dev / stg / prod"
    prompt_with_default "Control-plane environment name" "$default_control_plane_env_name" CONTROL_PLANE_ENV_NAME
    CONTROL_PLANE_ENV_NAME="$(to_lower "$CONTROL_PLANE_ENV_NAME")"
    if [[ "$CONTROL_PLANE_ENV_NAME" == "dev" || "$CONTROL_PLANE_ENV_NAME" == "stg" || "$CONTROL_PLANE_ENV_NAME" == "prod" ]]; then
      break
    fi
    echo "  Invalid environment name. Choose one of: dev, stg, prod." >&2
  done
  default_streaming_template_path="$(manifest_platform_config_value "$PROJECT_ID" "$CONTROL_PLANE_ENV_NAME" "streaming_dataflow_flex_template_gcs_path" || true)"
  default_streaming_template_path="${default_streaming_template_path:-${STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH:-}}"
  default_source_bucket="${default_source_bucket:-${PROJECT_ID}-source-code}"
  default_vpc_name="$(resolve_effective_vpc_name "$default_vpc_name" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  default_subnet_name="$(resolve_effective_subnet_name "$default_subnet_name" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  pipeline_function_name="${PIPELINE_PREFIX}-event-streaming-platform-fn"
  pipeline_scheduler_job_name="${PIPELINE_PREFIX}-event-streaming-platform-job"
  echo ""
  echo "=== Shared GCS source bucket ==="
  echo "  This bucket is selected once during control-plane deployment and reused"
  echo "  by streaming deployments for source artifacts and Dataflow staging/temp paths."
  echo "  Enter the bucket name only, without gs://."
  prompt_with_default "GCS source bucket name" "$default_source_bucket" SOURCE_BUCKET_NAME
  SOURCE_BUCKET_NAME="${SOURCE_BUCKET_NAME#gs://}"
  SOURCE_BUCKET_NAME="${SOURCE_BUCKET_NAME%%/*}"
  if [[ -z "$SOURCE_BUCKET_NAME" ]]; then
    echo "  ERROR: source_bucket_name is required for control-plane deployment." >&2
    return 1
  fi
  prompt_with_default "Shared VPC name" "$default_vpc_name" VPC_NAME
  prompt_with_default "Shared subnet name" "$default_subnet_name" SUBNET_NAME
  prompt_with_default "Shared subnet CIDR" "$default_subnet_cidr" SUBNET_CIDR
  default_orchestrator_service_name="$(resolve_effective_orchestrator_service_name "$default_orchestrator_service_name" "$PROJECT_ID" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  default_frontend_service_name="$(resolve_effective_frontend_service_name "$default_frontend_service_name" "$PROJECT_ID" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  default_connector_name="$(resolve_effective_orchestrator_connector_name "$default_connector_name" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  prompt_with_default "Orchestrator service name" "$default_orchestrator_service_name" ORCHESTRATOR_SERVICE_NAME
  prompt_with_default "Frontend service name" "$default_frontend_service_name" FRONTEND_SERVICE_NAME
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  echo "Using terraform_deployer_member = $TF_MEMBER"
  ORCHESTRATOR_USE_VPC_CONNECTOR="true"
  ORCHESTRATOR_VPC_CONNECTOR_NAME="${default_connector_name:-$ORCHESTRATOR_VPC_CONNECTOR_NAME}"
  CREATE_ORCHESTRATOR_VPC_CONNECTOR="true"
  detect_network_mode
  detect_orchestrator_connector_mode
  resolve_control_plane_service_names_for_deploy
  validate_deployer_permissions_for_control_plane
  resolve_shared_db_config

  if [[ -n "$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_environment_name" || true)" ]]; then
    default_composer_mode="3"
  elif [[ "$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_composer" || true)" == "true" ]]; then
    default_composer_mode="2"
  else
    default_composer_mode="1"
  fi

  echo ""
  echo "=== Option 1 Feature Selection ==="
  read -r -p "Deploy API Gateway in Option 1 as well? ($( [[ "$default_deploy_api_gateway" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " enable_api_gateway
  enable_api_gateway="$(to_lower "${enable_api_gateway:-}")"
  if [[ "$default_deploy_api_gateway" == "true" ]]; then
    [[ -z "$enable_api_gateway" || "$enable_api_gateway" == "y" ]] && DEPLOY_API_GATEWAY="true" || DEPLOY_API_GATEWAY="false"
  else
    [[ "$enable_api_gateway" == "y" ]] && DEPLOY_API_GATEWAY="true" || DEPLOY_API_GATEWAY="false"
  fi
  if [[ "$DEPLOY_API_GATEWAY" == "true" ]]; then
    default_api_gateway_region="${default_api_gateway_region:-asia-northeast1}"
    echo "  API Gateway supported regions include: asia-northeast1, australia-southeast1, europe-west1, europe-west2, us-east1, us-east4, us-central1, us-west2, us-west3, us-west4"
    prompt_with_default "API Gateway region" "$default_api_gateway_region" API_GATEWAY_REGION
  else
    API_GATEWAY_REGION=""
  fi

  read -r -p "Enable alerting Cloud Function in Option 1? ($( [[ "$default_enable_alerting" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " enable_alerting
  enable_alerting="$(to_lower "${enable_alerting:-}")"
  if [[ "$default_enable_alerting" == "true" ]]; then
    [[ -z "$enable_alerting" || "$enable_alerting" == "y" ]] && ALERTING_ENABLED="true" || ALERTING_ENABLED="false"
  else
    [[ "$enable_alerting" == "y" ]] && ALERTING_ENABLED="true" || ALERTING_ENABLED="false"
  fi

  echo "Composer mode:"
  echo "  1) Skip Composer in Option 1"
  echo "  2) Create a new Composer environment"
  echo "  3) Reuse an existing Composer environment"
  read -r -p "Choice [1/2/3, default ${default_composer_mode}]: " OPTION1_COMPOSER_MODE_CHOICE
  OPTION1_COMPOSER_MODE_CHOICE="${OPTION1_COMPOSER_MODE_CHOICE:-$default_composer_mode}"

  read -r -p "Deploy the batch small-table extractor Cloud Function in Option 1? ($( [[ "$default_deploy_small_extractor" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " enable_small_extractor
  enable_small_extractor="$(to_lower "${enable_small_extractor:-}")"
  if [[ "$default_deploy_small_extractor" == "true" ]]; then
    [[ -z "$enable_small_extractor" || "$enable_small_extractor" == "y" ]] && DEPLOY_SMALL_EXTRACTOR="true" || DEPLOY_SMALL_EXTRACTOR="false"
  else
    [[ "$enable_small_extractor" == "y" ]] && DEPLOY_SMALL_EXTRACTOR="true" || DEPLOY_SMALL_EXTRACTOR="false"
  fi

  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    read -r -p "Auto-package small extractor source from batch/src/small_extractor now? ($( [[ "$default_auto_package_small_extractor" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " auto_package_small_extractor
    auto_package_small_extractor="$(to_lower "${auto_package_small_extractor:-}")"
    if [[ "$default_auto_package_small_extractor" == "true" ]]; then
      [[ -z "$auto_package_small_extractor" || "$auto_package_small_extractor" == "y" ]] && OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR="true" || OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR="false"
    else
      [[ "$auto_package_small_extractor" == "y" ]] && OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR="true" || OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR="false"
    fi
  else
    OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR="false"
  fi

  local enable_workspace_extractor batch_runtime_regions_csv batch_runtime_vpc_map
  local default_deploy_workspace_extractor default_batch_runtime_regions
  local default_batch_runtime_regions_csv default_batch_runtime_vpc_map
  default_deploy_workspace_extractor="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_workspace_extractor" 2>/dev/null || true)"
  read -r -p "Deploy regional Google Workspace extractor functions in Option 1? ($( [[ "$default_deploy_workspace_extractor" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " enable_workspace_extractor
  enable_workspace_extractor="$(to_lower "${enable_workspace_extractor:-}")"
  if [[ "$default_deploy_workspace_extractor" == "true" ]]; then
    [[ -z "$enable_workspace_extractor" || "$enable_workspace_extractor" == "y" ]] && DEPLOY_WORKSPACE_EXTRACTOR="true" || DEPLOY_WORKSPACE_EXTRACTOR="false"
  else
    [[ "$enable_workspace_extractor" == "y" ]] && DEPLOY_WORKSPACE_EXTRACTOR="true" || DEPLOY_WORKSPACE_EXTRACTOR="false"
  fi

  default_batch_runtime_regions="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_runtime_regions" 2>/dev/null || true)"
  default_batch_runtime_regions_csv="$(
    python3 - "${default_batch_runtime_regions:-[]}" "${LOCATION:-$REGION}" <<'PY'
import json
import sys

raw, primary_region = sys.argv[1:3]
try:
    regions = json.loads(raw)
except (TypeError, ValueError):
    regions = []
if not isinstance(regions, list):
    regions = []
regions = [str(region).strip() for region in regions if str(region).strip()]
if not regions and primary_region:
    regions = [primary_region]
print(",".join(sorted(set(regions))))
PY
  )"
  prompt_with_default \
    "Batch runtime destination regions (comma-separated)" \
    "$default_batch_runtime_regions_csv" \
    batch_runtime_regions_csv
  BATCH_RUNTIME_REGIONS_HCL="$(
    python3 - "$batch_runtime_regions_csv" <<'PY'
import json
import sys

regions = sorted({
    item.strip()
    for item in (sys.argv[1] or "").split(",")
    if item.strip()
})
print(json.dumps(regions))
PY
  )"

  if python3 - "$batch_runtime_regions_csv" "${LOCATION:-$REGION}" <<'PY'
import sys

regions = {
    item.strip()
    for item in (sys.argv[1] or "").split(",")
    if item.strip()
}
primary_region = (sys.argv[2] or "").strip()
raise SystemExit(0 if any(region != primary_region for region in regions) else 1)
PY
  then
    default_batch_runtime_vpc_map="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_runtime_vpc_connector_ids" 2>/dev/null || true)"
    echo "  Non-primary regions require region-local Serverless VPC connectors."
    echo '  Example: {"us-central1" = "projects/PROJECT/locations/us-central1/connectors/CONNECTOR"}'
    prompt_with_default \
      "batch_runtime_vpc_connector_ids Terraform map" \
      "${default_batch_runtime_vpc_map:-{}}" \
      batch_runtime_vpc_map
    BATCH_RUNTIME_VPC_CONNECTOR_IDS_HCL="${batch_runtime_vpc_map:-{}}"
  else
    BATCH_RUNTIME_VPC_CONNECTOR_IDS_HCL="{}"
  fi

  read -r -p "Publish the shared batch Dataflow Flex Template in Option 1? ($( [[ -n "$default_batch_template_path" ]] && printf 'Y/n' || printf 'y/N' )): " enable_batch_template
  enable_batch_template="$(to_lower "${enable_batch_template:-}")"
  if [[ -n "$default_batch_template_path" ]]; then
    [[ -z "$enable_batch_template" || "$enable_batch_template" == "y" ]] && DEPLOY_BATCH_DATAFLOW_TEMPLATE="true" || DEPLOY_BATCH_DATAFLOW_TEMPLATE="false"
  else
    [[ "$enable_batch_template" == "y" ]] && DEPLOY_BATCH_DATAFLOW_TEMPLATE="true" || DEPLOY_BATCH_DATAFLOW_TEMPLATE="false"
  fi

  read -r -p "Publish the shared streaming Dataflow Flex Template in Option 1? ($( [[ -n "$default_streaming_template_path" ]] && printf 'Y/n' || printf 'y/N' )): " enable_streaming_template
  enable_streaming_template="$(to_lower "${enable_streaming_template:-}")"
  if [[ -n "$default_streaming_template_path" ]]; then
    [[ -z "$enable_streaming_template" || "$enable_streaming_template" == "y" ]] && DEPLOY_STREAMING_DATAFLOW_TEMPLATE="true" || DEPLOY_STREAMING_DATAFLOW_TEMPLATE="false"
  else
    [[ "$enable_streaming_template" == "y" ]] && DEPLOY_STREAMING_DATAFLOW_TEMPLATE="true" || DEPLOY_STREAMING_DATAFLOW_TEMPLATE="false"
  fi
  STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH="${default_streaming_template_path:-}"

  read -r -p "Create/update dedicated batch Dataflow subnet, router, and Cloud NAT in Option 1? (Y/n): " enable_batch_dataflow_network
  enable_batch_dataflow_network="$(to_lower "${enable_batch_dataflow_network:-}")"
  [[ -z "$enable_batch_dataflow_network" || "$enable_batch_dataflow_network" == "y" ]] && DEPLOY_BATCH_DATAFLOW_NETWORK="true" || DEPLOY_BATCH_DATAFLOW_NETWORK="false"

  read -r -p "Build and push backend/frontend images now via Cloud Build? ($( [[ "$default_build_images" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " build_images_now
  build_images_now="$(to_lower "${build_images_now:-}")"
  if [[ "$default_build_images" == "true" ]]; then
    [[ -z "$build_images_now" || "$build_images_now" == "y" ]] && OPTION1_BUILD_IMAGES_NOW="true" || OPTION1_BUILD_IMAGES_NOW="false"
  else
    [[ "$build_images_now" == "y" ]] && OPTION1_BUILD_IMAGES_NOW="true" || OPTION1_BUILD_IMAGES_NOW="false"
  fi

  if [[ "$OPTION1_BUILD_IMAGES_NOW" == "true" ]]; then
    prompt_frontend_okta_build_config "Option 1 frontend image" || return 1
  fi

  if [[ "$ALERTING_ENABLED" == "true" ]]; then
    read -r -p "Create/update alerting SMTP secrets in Secret Manager now? ($( [[ "$default_setup_smtp" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " setup_smtp_now
    setup_smtp_now="$(to_lower "${setup_smtp_now:-}")"
    if [[ "$default_setup_smtp" == "true" ]]; then
      [[ -z "$setup_smtp_now" || "$setup_smtp_now" == "y" ]] && OPTION1_SETUP_ALERTING_SMTP_SECRETS="true" || OPTION1_SETUP_ALERTING_SMTP_SECRETS="false"
    else
      [[ "$setup_smtp_now" == "y" ]] && OPTION1_SETUP_ALERTING_SMTP_SECRETS="true" || OPTION1_SETUP_ALERTING_SMTP_SECRETS="false"
    fi
  else
    OPTION1_SETUP_ALERTING_SMTP_SECRETS="false"
  fi

  echo ""
  echo "=== Option 1 Summary ==="
  echo "  Source bucket        : gs://$SOURCE_BUCKET_NAME"
  echo "  API Gateway          : $DEPLOY_API_GATEWAY"
  if [[ "$DEPLOY_API_GATEWAY" == "true" ]]; then
    echo "  API Gateway region   : $API_GATEWAY_REGION"
  fi
  echo "  Alerting             : $ALERTING_ENABLED"
  case "$OPTION1_COMPOSER_MODE_CHOICE" in
    2) echo "  Composer             : create new" ;;
    3) echo "  Composer             : reuse existing" ;;
    *) echo "  Composer             : skip" ;;
  esac
  echo "  Small extractor      : $DEPLOY_SMALL_EXTRACTOR"
  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    echo "  Small extractor zip  : auto-package=$OPTION1_AUTO_PACKAGE_SMALL_EXTRACTOR"
  fi
  echo "  Workspace extractor  : $DEPLOY_WORKSPACE_EXTRACTOR"
  echo "  Batch runtime regions: $BATCH_RUNTIME_REGIONS_HCL"
  echo "  Batch Dataflow spec  : $DEPLOY_BATCH_DATAFLOW_TEMPLATE"
  echo "  Streaming DF spec    : $DEPLOY_STREAMING_DATAFLOW_TEMPLATE"
  echo "  Batch Dataflow NAT   : $DEPLOY_BATCH_DATAFLOW_NETWORK"
  echo "  Build images now     : $OPTION1_BUILD_IMAGES_NOW"
  if [[ "$OPTION1_BUILD_IMAGES_NOW" == "true" ]]; then
    echo "  Frontend Okta        : $( [[ -n "${VITE_OKTA_ISSUER:-}" && -n "${VITE_OKTA_CLIENT_ID:-}" ]] && printf 'enabled' || printf 'disabled' )"
  fi
  if [[ "$ALERTING_ENABLED" == "true" ]]; then
    echo "  Setup SMTP secrets   : $OPTION1_SETUP_ALERTING_SMTP_SECRETS"
  fi
  read -r -p "Proceed with this Option 1 plan? (Y/n): " feature_confirm
  if [[ -n "$feature_confirm" && "$(to_lower "$feature_confirm")" != "y" ]]; then
    echo "Aborting before deployment work starts."
    return 1
  fi

  if [[ "$ALERTING_ENABLED" == "true" ]]; then
    if [[ "$DEPLOY_API_GATEWAY" == "true" ]]; then
      echo "  API Gateway will front the streaming Cloud Function plus any optional backends you enable below."
    fi
    prompt_alerting_config || return 1
  fi
  prompt_control_plane_batch_resources
  prompt_managed_bastion_network_defaults || return 1
  ensure_managed_bastion_network_defaults || return 1
  if [[ "$DEPLOY_API_GATEWAY" == "true" ]]; then
    zip_streaming_source || return 1
    if [[ "$ALERTING_ENABLED" == "true" ]]; then
      zip_alerting_source || return 1
    fi
  fi

  # Write an initial tfvars so Terraform can create custom Cloud Build SA/IAM
  # before we build and push images. Use safe placeholder images for this phase.
  BACKEND_IMAGE="gcr.io/cloudrun/placeholder"
  FRONTEND_IMAGE="gcr.io/cloudrun/placeholder"
  write_control_plane_tfvars "$pipeline_function_name" "$pipeline_scheduler_job_name"

  if [[ "${OPTION1_BUILD_IMAGES_NOW:-true}" == "true" ]]; then
    local repo_name image_tag default_repo_name
    local existing_frontend_url
    default_repo_name="$(resolve_effective_artifact_repo_name "$(infer_artifact_repo_name_from_tfvars)" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
    read -r -p "Artifact Registry repo name [$default_repo_name]: " repo_name
    repo_name="${repo_name:-$default_repo_name}"
    read -r -p "Image tag [auto]: " image_tag
    image_tag="${image_tag:-auto}"

    existing_frontend_url="$(
      gcloud run services describe "$FRONTEND_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true
    )"
    update_backend_allowed_origins_file "$existing_frontend_url"

    load_required_apis_array required_apis "$DEPLOY_COMPOSER" "$EXISTING_COMPOSER_NAME" "$DEPLOY_SMALL_EXTRACTOR" "${DEPLOY_API_GATEWAY:-false}" || return 1
    enable_required_apis "$PROJECT_ID" "${required_apis[@]}" || return 1
    ensure_artifact_registry_repo "$PROJECT_ID" "$REGION" "$repo_name"
    prepare_custom_cloud_build_sa
    ensure_cloudbuild_source_bucket_access "$PROJECT_ID" "$CLOUD_BUILD_CUSTOM_SA_EMAIL"
    build_and_push_images_cloud_build "$PROJECT_ID" "$REGION" "$repo_name" "$image_tag"
    ARTIFACT_REPO_NAME_SELECTED="$repo_name"
    ARTIFACT_IMAGE_TAG_SELECTED="$image_tag"
  else
    read -r -p "Cloud Run backend image URI: " BACKEND_IMAGE
    read -r -p "Cloud Run frontend image URI: " FRONTEND_IMAGE
  fi

  echo "Using backend image: $BACKEND_IMAGE"
  echo "Using frontend image: $FRONTEND_IMAGE"

  if [[ "$DEPLOY_BATCH_DATAFLOW_TEMPLATE" == "true" ]]; then
    local batch_template_repo_name batch_template_tag default_batch_repo_name
    default_batch_repo_name="${ARTIFACT_REPO_NAME_SELECTED:-$(resolve_effective_artifact_repo_name "$(infer_artifact_repo_name_from_tfvars)" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")}"
    prompt_with_default "Artifact Registry repo name for batch Dataflow template" "$default_batch_repo_name" batch_template_repo_name
    read -r -p "Batch Dataflow template image tag [${ARTIFACT_IMAGE_TAG_SELECTED:-auto}]: " batch_template_tag
    batch_template_tag="${batch_template_tag:-${ARTIFACT_IMAGE_TAG_SELECTED:-auto}}"
    BATCH_DATAFLOW_ARTIFACT_REPO_NAME="$batch_template_repo_name"
    ensure_artifact_registry_repo "$PROJECT_ID" "$REGION" "$batch_template_repo_name"
    prepare_custom_cloud_build_sa
    ensure_cloudbuild_source_bucket_access "$PROJECT_ID" "$CLOUD_BUILD_CUSTOM_SA_EMAIL"
    publish_batch_dataflow_template \
      "$PROJECT_ID" \
      "$REGION" \
      "$batch_template_repo_name" \
      "$batch_template_tag" \
      "$SOURCE_BUCKET_NAME" \
      "$BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME" || return 1
  fi

  if [[ "$DEPLOY_STREAMING_DATAFLOW_TEMPLATE" == "true" ]]; then
    local streaming_template_repo_name streaming_template_tag default_streaming_repo_name
    default_streaming_repo_name="${STREAMING_DATAFLOW_ARTIFACT_REPO_NAME:-${ARTIFACT_REPO_NAME_SELECTED:-$(resolve_effective_artifact_repo_name "$(infer_artifact_repo_name_from_tfvars)" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")}}"
    prompt_with_default "Artifact Registry repo name for streaming Dataflow template" "$default_streaming_repo_name" streaming_template_repo_name
    read -r -p "Streaming Dataflow template image tag [${ARTIFACT_IMAGE_TAG_SELECTED:-auto}]: " streaming_template_tag
    streaming_template_tag="${streaming_template_tag:-${ARTIFACT_IMAGE_TAG_SELECTED:-auto}}"
    STREAMING_DATAFLOW_ARTIFACT_REPO_NAME="$streaming_template_repo_name"
    ensure_artifact_registry_repo "$PROJECT_ID" "$REGION" "$streaming_template_repo_name"
    prepare_custom_cloud_build_sa
    ensure_cloudbuild_source_bucket_access "$PROJECT_ID" "$CLOUD_BUILD_CUSTOM_SA_EMAIL"
    publish_streaming_dataflow_template \
      "$PROJECT_ID" \
      "$REGION" \
      "$streaming_template_repo_name" \
      "$streaming_template_tag" \
      "$SOURCE_BUCKET_NAME" \
      "$STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME" || return 1
  fi

  write_control_plane_tfvars "$pipeline_function_name" "$pipeline_scheduler_job_name"

  echo "Generated $TF_DIR/terraform.control-plane.auto.tfvars"
  if [[ -n "$BATCH_DATAFLOW_TEMPLATE_GCS_PATH" ]]; then
    echo "Batch Dataflow template path: $BATCH_DATAFLOW_TEMPLATE_GCS_PATH"
  fi
  if [[ -n "$STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH" ]]; then
    echo "Streaming Dataflow template path: $STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH"
  fi
}

start_control_plane() {
  local core_tf_targets small_extractor_targets small_extractor_rollback_targets composer_tf_targets composer_rollback_targets
  local gateway_tf_targets gateway_rollback_targets
  local frontend_url backend_url
  local apply_log
  local require_interactive _composer_env_name _effective_composer_env_name _effective_composer_location
  local required_apis=()
  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-1"
  read -r -p "Require approval before each deployment/configuration step in Option 1? (y/N): " require_interactive
  if [[ "$(to_lower "${require_interactive:-}")" == "y" ]]; then
    CONTROL_PLANE_INTERACTIVE_APPROVALS="true"
  else
    CONTROL_PLANE_INTERACTIVE_APPROVALS="false"
  fi
  prompt_common
  load_required_apis_array required_apis "$DEPLOY_COMPOSER" "$EXISTING_COMPOSER_NAME" "$DEPLOY_SMALL_EXTRACTOR" "${DEPLOY_API_GATEWAY:-false}"
  enable_required_apis "$PROJECT_ID" "${required_apis[@]}" || return 1
  check_and_prompt_existing_resources
  # Service accounts and networking prereqs must always be imported when they
  # exist — they survive Cloud Run service deletion and cause 409 errors if
  # Terraform tries to recreate them without importing first.
  import_control_plane_runtime_sas_if_present
  import_streaming_function_sas_if_present "terraform.control-plane.auto.tfvars"
  import_networking_prereqs_if_present
  # Only import Cloud Run services into state when the user chose to reuse them.
  if [[ "$REUSE_ORCHESTRATOR" == "true" || "$REUSE_FRONTEND" == "true" ]]; then
    import_control_plane_cloud_run_services_for_deploy "terraform.control-plane.auto.tfvars"
  fi
  if [[ "$REUSE_SQL" == "true" ]]; then
    import_shared_db_if_exists "$PROJECT_ID" "$SQL_INSTANCE_NAME" "$SQL_DB_NAME" "$SQL_USER_NAME"
  fi
  import_db_secrets_if_present "$PROJECT_ID" "$PIPELINE_PREFIX"
  import_control_plane_cloud_functions_if_present "terraform.control-plane.auto.tfvars" || return 1
  _composer_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name" || true)"
  if [[ "$DEPLOY_COMPOSER" == "true" && -n "$_composer_env_name" ]]; then
    import_composer_runtime_sa_if_present "$PROJECT_ID"
    import_composer_if_present "$PROJECT_ID" "$REGION" "$_composer_env_name"
  fi
  apply_log="$(mktemp)"
  core_tf_targets=(
    -target=google_project_service.apis
    -target=google_compute_global_address.private_service_range
    -target=google_service_networking_connection.private_vpc_connection
    -target=google_sql_database_instance.pg
    -target=google_sql_database.db
    -target=google_sql_user.user
    -target=google_secret_manager_secret.db_host
    -target=google_secret_manager_secret_version.db_host
    -target=google_secret_manager_secret.db_name
    -target=google_secret_manager_secret_version.db_name
    -target=google_secret_manager_secret.db_user
    -target=google_secret_manager_secret_version.db_user
    -target=google_secret_manager_secret.db_password
    -target=google_secret_manager_secret_version.db_password
    -target=google_service_account.orchestrator_runtime
    -target=google_service_account.frontend_runtime
    -target=google_cloud_run_v2_service.orchestrator
    -target=google_cloud_run_v2_service.frontend
    -target=google_cloud_run_v2_service_iam_member.orchestrator_unauth
    -target=google_cloud_run_v2_service_iam_member.frontend_unauth
    -target=google_project_iam_member.orchestrator_required_roles
    -target=google_project_iam_member.orchestrator_sink_validation_roles
    -target=google_project_iam_member.frontend_sink_validation_roles
    -target=google_project_iam_member.orchestrator_cloudsql_client
    -target=google_project_iam_member.orchestrator_secret_accessor
    -target=google_project_iam_member.orchestrator_vpcaccess_user
    -target=google_service_account_iam_member.deployer_act_as_orchestrator_runtime_sa
    -target=google_service_account_iam_member.deployer_act_as_frontend_runtime_sa
    # Batch Dataflow worker SA (needed by Composer DAGs to run Flex Template jobs)
    -target=google_service_account.batch_dataflow_worker
    -target=google_project_iam_member.batch_dataflow_worker_roles
    -target=google_artifact_registry_repository_iam_member.batch_dataflow_worker_template_image_reader
    -target=google_service_account_iam_member.deployer_act_as_batch_dataflow_worker
    -target=google_service_account_iam_member.orchestrator_act_as_batch_dataflow_worker
    # Streaming Dataflow worker SA used by per-pipeline relay jobs
    -target=google_service_account.streaming_dataflow_worker
    -target=google_project_iam_member.streaming_dataflow_worker_roles
    -target=google_service_account_iam_member.deployer_act_as_streaming_dataflow_worker
    -target=google_service_account_iam_member.orchestrator_act_as_streaming_dataflow_worker
  )
  if [[ "$CREATE_SHARED_NETWORK_RESOURCES" == "true" ]]; then
    core_tf_targets+=(
      -target=google_compute_network.vpc
      -target=google_compute_subnetwork.subnet
    )
  fi
  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" && "$CREATE_ORCHESTRATOR_VPC_CONNECTOR" == "true" ]]; then
    core_tf_targets+=(-target=google_vpc_access_connector.orchestrator)
  fi

  if ! confirm_control_plane_step \
    "core control-plane infrastructure" \
    "Apply Terraform for shared network/SQL, backend/frontend Cloud Run, and batch/streaming Dataflow service accounts."; then
    echo "Aborting Option 1 before any service deployment."
    rm -f "$apply_log"
    return 1
  fi

  if ! apply_control_plane_phase "control-plane-core" "${core_tf_targets[@]}" 2>&1 | tee "$apply_log"; then
    if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" && "$CREATE_ORCHESTRATOR_VPC_CONNECTOR" == "true" ]] && is_connector_failure "$apply_log"; then
      echo "Initial apply failed due to connector-related error. Retrying once with a fresh connector name..."
      delete_connector_if_exists "$ORCHESTRATOR_VPC_CONNECTOR_NAME" || true
      generate_fresh_connector_name
      echo "Retry connector name: $ORCHESTRATOR_VPC_CONNECTOR_NAME"
      update_orchestrator_connector_name_in_tfvars "$CONTROL_PLANE_TFVARS_FILE"
      if is_connector_cidr_conflict "$apply_log"; then
        resolve_connector_cidr_interactively
      fi
      if ! apply_control_plane_phase "control-plane-core" "${core_tf_targets[@]}"; then
        rm -f "$apply_log"
        handle_control_plane_phase_failure "control-plane-core" "core control-plane infrastructure" "never"
        return 1
      fi
    else
      rm -f "$apply_log"
      handle_control_plane_phase_failure "control-plane-core" "core control-plane infrastructure" "never"
      return 1
    fi
  fi
  rm -f "$apply_log"

  post_apply_verify_orchestrator_connector_and_iam
  ensure_orchestrator_jwt_secret "$PROJECT_ID" "$CONTROL_PLANE_TFVARS_FILE"
  SQL_USER_PASSWORD="$(get_sql_password || true)"

  if [[ "$DEPLOY_BATCH_DATAFLOW_NETWORK" == "true" ]]; then
    local _batch_dataflow_sa
    _batch_dataflow_sa="$(
      cd "$TF_DIR"
      terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
      terraform output -raw batch_dataflow_sa_email 2>/dev/null || true
    )"
    if confirm_control_plane_step \
      "batch Dataflow network deployment" \
      "Create or update the dedicated Dataflow VPC/subnet, worker firewall rule, static NAT IP, Cloud Router, Cloud NAT, and subnet IAM."; then
      ensure_batch_dataflow_network_resources \
        "$PROJECT_ID" \
        "$REGION" \
        "$BATCH_DATAFLOW_NETWORK_NAME" \
        "$BATCH_DATAFLOW_SUBNET_NAME" \
        "$BATCH_DATAFLOW_SUBNET_CIDR" \
        "$BATCH_DATAFLOW_ROUTER_NAME" \
        "$BATCH_DATAFLOW_NAT_NAME" \
        "$BATCH_DATAFLOW_NAT_IP_NAME" \
        "$BATCH_DATAFLOW_FIREWALL_RULE_NAME" \
        "$_batch_dataflow_sa" || return 1
    else
      echo "Skipping batch Dataflow network deployment."
    fi
  fi

  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    small_extractor_targets=(
      -target=google_project_service.apis
      -target=google_storage_bucket_object.small_extractor_source
      -target=google_service_account.small_extractor_runtime
      -target=google_project_iam_member.small_extractor_sql_client
      -target=google_project_iam_member.small_extractor_secret_accessor
      -target=google_project_iam_member.small_extractor_bq_data_editor
      -target=google_project_iam_member.small_extractor_bq_job_user
      -target=google_service_account_iam_member.small_extractor_deployer_act_as
      -target=google_cloudfunctions2_function.small_extractor
      -target=google_cloud_run_v2_service_iam_member.small_extractor_invoker
    )
    small_extractor_rollback_targets=(
      -target=google_cloud_run_v2_service_iam_member.small_extractor_invoker
      -target=google_cloudfunctions2_function.small_extractor
      -target=google_service_account_iam_member.small_extractor_deployer_act_as
      -target=google_project_iam_member.small_extractor_bq_job_user
      -target=google_project_iam_member.small_extractor_bq_data_editor
      -target=google_project_iam_member.small_extractor_secret_accessor
      -target=google_project_iam_member.small_extractor_sql_client
      -target=google_service_account.small_extractor_runtime
      -target=google_storage_bucket_object.small_extractor_source
    )
    if [[ "$DEPLOY_API_GATEWAY" == "true" ]] || confirm_control_plane_step \
      "batch small-table extractor deployment" \
      "Upload the packaged small-extractor zip and deploy the Gen2 Cloud Function used by batch DAGs."; then
      if ! apply_control_plane_phase "small-extractor" "${small_extractor_targets[@]}"; then
        handle_control_plane_phase_failure \
          "small-extractor" \
          "batch small-table extractor deployment" \
          "prompt" \
          "${small_extractor_rollback_targets[@]}"
        return 1
      fi
    else
      echo "Skipping small extractor deployment."
    fi
  fi

  if [[ "$DEPLOY_COMPOSER" == "true" ]]; then
    composer_tf_targets=(
      -target=google_project_service.apis
      -target=google_service_account.composer_runtime
      -target=google_project_iam_member.composer_worker
      -target=google_project_iam_member.composer_sql_client
      -target=google_project_iam_member.composer_secret_accessor
      -target=google_project_iam_member.composer_bq_data_editor
      -target=google_project_iam_member.composer_bq_job_user
      -target=google_project_iam_member.composer_dataflow_developer
      -target=google_project_iam_member.composer_dataflow_worker
      -target=google_project_iam_member.composer_storage_object_admin
      -target=google_project_iam_member.composer_service_agent_v2_ext
      -target=google_service_account_iam_member.composer_deployer_act_as
      -target=google_service_account_iam_member.composer_runtime_token_creator_self
      -target=google_service_account_iam_member.composer_act_as_batch_dataflow_worker
      -target=google_service_account_iam_member.composer_token_creator_batch_dataflow_worker
      -target=google_composer_environment.batch
    )
    composer_rollback_targets=(
      -target=google_composer_environment.batch
      -target=google_service_account_iam_member.composer_token_creator_batch_dataflow_worker
      -target=google_service_account_iam_member.composer_act_as_batch_dataflow_worker
      -target=google_service_account_iam_member.composer_runtime_token_creator_self
      -target=google_service_account_iam_member.composer_deployer_act_as
      -target=google_project_iam_member.composer_service_agent_v2_ext
      -target=google_project_iam_member.composer_secret_accessor
      -target=google_project_iam_member.composer_sql_client
      -target=google_project_iam_member.composer_worker
      -target=google_project_iam_member.composer_storage_object_admin
      -target=google_project_iam_member.composer_dataflow_worker
      -target=google_project_iam_member.composer_dataflow_developer
      -target=google_project_iam_member.composer_bq_job_user
      -target=google_project_iam_member.composer_bq_data_editor
      -target=google_service_account.composer_runtime
    )
    if confirm_control_plane_step \
      "Cloud Composer deployment" \
      "Create or update the Cloud Composer environment for batch orchestration."; then
      if ! apply_control_plane_phase "composer" "${composer_tf_targets[@]}"; then
        handle_control_plane_phase_failure \
          "composer" \
          "Cloud Composer deployment" \
          "prompt" \
          "${composer_rollback_targets[@]}"
        return 1
      fi
    else
      echo "Skipping Composer deployment."
    fi
  fi

  if [[ "$DEPLOY_API_GATEWAY" == "true" ]]; then
    gateway_tf_targets=(
      -target=google_project_service.apis
      -target=google_storage_bucket_object.fn_source_zip
      -target=google_service_account.fn_runtime
      -target=google_service_account.fn_build
      -target=google_project_iam_member.fn_cloudsql_client
      -target=google_project_iam_member.fn_secret_accessor
      -target=google_project_iam_member.fn_bq_job_user
      -target=google_project_iam_member.fn_vpcaccess_user
      -target=google_project_iam_member.fn_build_cloudbuild_builder
      -target=google_project_iam_member.fn_build_artifactregistry_writer
      -target=google_project_iam_member.fn_build_log_writer
      -target=google_project_iam_member.fn_build_storage_object_viewer
      -target=google_service_account_iam_member.deployer_act_as_runtime_sa
      -target=google_service_account_iam_member.deployer_act_as_build_sa
      -target=google_service_account_iam_member.orchestrator_act_as_runtime_sa
      -target=google_service_account_iam_member.orchestrator_act_as_build_sa
      -target=google_cloudfunctions2_function.fn
      -target=google_cloud_run_v2_service_iam_member.function_invoker_members
      -target=google_service_account.api_gateway_sa
      -target=google_service_account_iam_member.deployer_act_as_api_gateway_sa
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming
      -target=google_api_gateway_api.platform
      -target=google_api_gateway_api_config.platform
      -target=google_api_gateway_gateway.platform
    )
    gateway_rollback_targets=(
      -target=google_api_gateway_gateway.platform
      -target=google_api_gateway_api_config.platform
      -target=google_api_gateway_api.platform
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming
      -target=google_service_account_iam_member.deployer_act_as_api_gateway_sa
      -target=google_service_account.api_gateway_sa
      -target=google_cloudfunctions2_function.fn
      -target=google_service_account_iam_member.orchestrator_act_as_build_sa
      -target=google_service_account_iam_member.orchestrator_act_as_runtime_sa
      -target=google_service_account_iam_member.deployer_act_as_build_sa
      -target=google_service_account_iam_member.deployer_act_as_runtime_sa
      -target=google_project_iam_member.fn_build_storage_object_viewer
      -target=google_project_iam_member.fn_build_log_writer
      -target=google_project_iam_member.fn_build_artifactregistry_writer
      -target=google_project_iam_member.fn_build_cloudbuild_builder
      -target=google_project_iam_member.fn_vpcaccess_user
      -target=google_project_iam_member.fn_bq_job_user
      -target=google_project_iam_member.fn_secret_accessor
      -target=google_project_iam_member.fn_cloudsql_client
      -target=google_service_account.fn_build
      -target=google_service_account.fn_runtime
      -target=google_storage_bucket_object.fn_source_zip
    )
    if [[ "$ALERTING_ENABLED" == "true" ]]; then
      gateway_tf_targets+=(
        -target=google_storage_bucket_object.alerting_source
        -target=google_service_account.alerting_fn_runtime
        -target=google_project_iam_member.alerting_secret_accessor
        -target=google_project_iam_member.alerting_sql_client
        -target=google_service_account_iam_member.alerting_deployer_act_as
        -target=google_cloudfunctions2_function.alerting_fn
        -target=google_cloud_scheduler_job.alerting_daily_summary
        -target=google_cloud_run_v2_service_iam_member.gateway_invoker_alerting
      )
      gateway_rollback_targets+=(
        -target=google_cloud_run_v2_service_iam_member.gateway_invoker_alerting
        -target=google_cloud_scheduler_job.alerting_daily_summary
        -target=google_cloudfunctions2_function.alerting_fn
        -target=google_service_account_iam_member.alerting_deployer_act_as
        -target=google_project_iam_member.alerting_sql_client
        -target=google_project_iam_member.alerting_secret_accessor
        -target=google_service_account.alerting_fn_runtime
        -target=google_storage_bucket_object.alerting_source
      )
    fi
    if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
      gateway_tf_targets+=(-target=google_cloud_run_v2_service_iam_member.gateway_invoker_small_extractor)
      gateway_rollback_targets+=(-target=google_cloud_run_v2_service_iam_member.gateway_invoker_small_extractor)
    fi
    if confirm_control_plane_step \
      "API Gateway and dependent function deployment" \
      "Package and deploy the streaming CF and any enabled optional backends behind the API Gateway in the control-plane workspace."; then
      if ! apply_control_plane_phase "api-gateway" "${gateway_tf_targets[@]}"; then
        handle_control_plane_phase_failure \
          "api-gateway" \
          "API Gateway and dependent function deployment" \
          "prompt" \
          "${gateway_rollback_targets[@]}"
        return 1
      fi
      refresh_control_plane_manifest_from_console "${BOOTSTRAP_MANIFEST_JOB_NAME:-bootstrap-api-gateway}" || true
    else
      echo "Skipping API Gateway deployment."
    fi
  fi

  local _source_bucket _drivers_prefix _pg_driver_version _stage_jdbc_drivers
  _source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" || true)"
  _drivers_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jdbc_drivers_prefix" || true)"
  _pg_driver_version="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "postgres_driver_version" || true)"
  _stage_jdbc_drivers="false"

  if confirm_control_plane_step \
    "JDBC driver staging" \
    "Download PostgreSQL/MySQL/MSSQL JDBC jars if missing and upload them to gs://${_source_bucket:-<source_bucket_name>}/${_drivers_prefix:-batch/drivers}."; then
    _stage_jdbc_drivers="true"
    # Ensure the PostgreSQL JDBC driver is in GCS before schema init.
    ensure_postgres_jdbc_driver_in_gcs \
      "$PROJECT_ID" \
      "${_source_bucket}" \
      "${_drivers_prefix:-batch/drivers}" \
      "${_pg_driver_version:-42.7.3}" || true
  else
    echo "Skipping JDBC driver staging."
  fi

  # Automatic metadata DB bootstrap is intentionally disabled.
  # The Cloud SQL instance is still created by Terraform, but schema creation,
  # seed loading, and deployment metadata writes are handled manually outside
  # this script.
  echo "=== Control-plane DB schema initialisation ==="
  echo "  Skipping automatic PostgreSQL metadata DB connection/schema/seed step."
  echo "  Create and seed the metadata tables manually before using DB-backed flows."

  # ── JDBC JAR upload (all drivers) ────────────────────────────────────────
  # PostgreSQL driver is handled by ensure_postgres_jdbc_driver_in_gcs above.
  # Upload MySQL and MSSQL drivers as well so generate_dags.py JDBC_DRIVER_CONFIG
  # can reference them without manual intervention.
  local _jdbc_bucket _jdbc_prefix
  _jdbc_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" || true)"
  _jdbc_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_jdbc_drivers_prefix" || true)"
  _jdbc_prefix="${_jdbc_prefix:-batch/drivers}"

  if [[ "$_stage_jdbc_drivers" == "true" && -n "$_jdbc_bucket" ]]; then
    local _mysql_jar="mysql-connector-java-8.0.33.jar"
    local _mysql_gcs="gs://${_jdbc_bucket}/${_jdbc_prefix}/${_mysql_jar}"
    if ! gsutil -q stat "$_mysql_gcs" 2>/dev/null; then
      echo "=== MySQL JDBC driver ==="
      local _mysql_url="https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.0.33/mysql-connector-j-8.0.33.jar"
      local _mysql_tmp; _mysql_tmp="$(mktemp "${TMPDIR:-/tmp}/mysql_jdbc_XXXXXX.jar")"
      curl -fsSL "$_mysql_url" -o "$_mysql_tmp" \
        && gsutil -q cp "$_mysql_tmp" "$_mysql_gcs" \
        && echo "  MySQL JDBC uploaded: $_mysql_gcs" \
        || echo "  WARNING: MySQL JDBC upload failed — skipping" >&2
      rm -f "$_mysql_tmp"
    fi

    local _mssql_jar="mssql-jdbc-12.4.2.jre11.jar"
    local _mssql_gcs="gs://${_jdbc_bucket}/${_jdbc_prefix}/${_mssql_jar}"
    if ! gsutil -q stat "$_mssql_gcs" 2>/dev/null; then
      echo "=== MSSQL JDBC driver ==="
      local _mssql_url="https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar"
      local _mssql_tmp; _mssql_tmp="$(mktemp "${TMPDIR:-/tmp}/mssql_jdbc_XXXXXX.jar")"
      curl -fsSL "$_mssql_url" -o "$_mssql_tmp" \
        && gsutil -q cp "$_mssql_tmp" "$_mssql_gcs" \
        && echo "  MSSQL JDBC uploaded: $_mssql_gcs" \
        || echo "  WARNING: MSSQL JDBC upload failed — skipping" >&2
      rm -f "$_mssql_tmp"
    fi
  fi

  # ── BQ Stored Procedures deployment ──────────────────────────────────────
  local _bq_project _dq_dataset
  _bq_project="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" || true)"
  _dq_dataset="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "dq_bq_dataset" || true)"
  _dq_dataset="${_dq_dataset:-DataQuality}"

  if [[ -n "$_bq_project" ]]; then
    echo "=== Deploying BQ Stored Procedures ==="
    if ! python3 "$ROOT_DIR/scripts/render_sp_templates.py" \
      --project-id "$_bq_project" \
      --dq-dataset "$_dq_dataset" \
      --output-dir "/tmp"; then
      echo "ERROR: SP deployment failed — check render_sp_templates.py output above" >&2
      return 1
    fi
  fi

  frontend_url="$(gcloud run services describe "$FRONTEND_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true)"
  backend_url="$(gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true)"

  update_backend_allowed_origins_file "$frontend_url"

  echo "Frontend URL: ${frontend_url:-not-available}"
  echo "Backend URL : ${backend_url:-not-available}"

  local _dags_bucket _dataflow_sa
  _effective_composer_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_environment_name" || true)"
  if [[ -z "$_effective_composer_env_name" ]]; then
    _effective_composer_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name" || true)"
  fi
  _effective_composer_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_location" || true)"
  _effective_composer_location="${_effective_composer_location:-$REGION}"
  if [[ "$DEPLOY_COMPOSER" == "true" ]]; then
    _dags_bucket="$(
      cd "$TF_DIR"
      terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
      terraform output -raw composer_dags_bucket 2>/dev/null || true
    )"
  elif [[ -n "$_effective_composer_env_name" ]]; then
    _dags_bucket="$(gcloud composer environments describe "$_effective_composer_env_name" --location="$_effective_composer_location" --project="$PROJECT_ID" --format='value(config.dagGcsPrefix)' 2>/dev/null || true)"
  else
    _dags_bucket=""
  fi
  _dataflow_sa="$(
    cd "$TF_DIR"
    terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
    terraform output -raw batch_dataflow_sa_email 2>/dev/null || true
  )"
  [[ -n "$_dags_bucket"  ]] && echo "Composer DAGs bucket  : ${_dags_bucket}"
  [[ -n "$_dataflow_sa"  ]] && echo "Dataflow worker SA    : ${_dataflow_sa}"
  if [[ -n "$_dags_bucket" ]]; then
    upload_batch_dag_runtime_dependencies "$PROJECT_ID" "$_dags_bucket" || true
  fi

  # ── Set Airflow Variables in Composer ────────────────────────────────────
  if [[ -n "$_dags_bucket" ]]; then
    local _pg_conn_str _small_cf_url
    # Build pg conn string from resolved DB config
    _pg_conn_str="postgresql+psycopg2://${SQL_USER_NAME}:${SQL_USER_PASSWORD}@127.0.0.1:5432/${SQL_DB_NAME}"
    _small_cf_url="$(gcloud run services describe "small-extractor" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true)"

    if [[ -n "$_effective_composer_env_name" ]] && confirm_control_plane_step \
      "Composer Airflow variable updates" \
      "Set CONTROL_PLANE_PG_URL and small_extractor_cf_url in Composer '${_effective_composer_env_name}'."; then
      echo "=== Setting Airflow Variables in Composer '$_effective_composer_env_name' ==="
      if ! gcloud composer environments run "$_effective_composer_env_name" \
        --location="$_effective_composer_location" --project="$PROJECT_ID" \
        variables -- set CONTROL_PLANE_PG_URL "$_pg_conn_str"
      then
        echo "  WARNING: failed to set CONTROL_PLANE_PG_URL" >&2
        print_control_plane_phase_failure_remediation "composer-variables"
      fi

      if [[ -n "$_small_cf_url" ]]; then
        if ! gcloud composer environments run "$_effective_composer_env_name" \
          --location="$_effective_composer_location" --project="$PROJECT_ID" \
          variables -- set small_extractor_cf_url "$_small_cf_url"
        then
          echo "  WARNING: failed to set small_extractor_cf_url" >&2
          print_control_plane_phase_failure_remediation "composer-variables"
        fi
      fi
    fi
  fi

  if [[ -n "$frontend_url" ]]; then
    echo "Opening frontend URL in your default browser..."
    open_url_in_browser "$frontend_url"
  fi

  echo
  read -r -p "Do you want to scale down control-plane services now (non-destructive)? (y/N): " STOP_NOW
  if [[ "$(to_lower "${STOP_NOW}")" == "y" ]]; then
    stop_control_plane_services_non_destructive
  fi

  # Backend owns the metadata DB sync for environments/platform_config/runtime_config.
  # The bootstrap shell may not have DB reachability, so do not attempt DB writes here.
  echo ""
  echo "=== Metadata DB sync ==="
  echo "  Skipping bootstrap-owned metadata update."
  echo "  Backend will ensure environments, platform_config, and control_plane_runtime_config."

  # ── Upsert API Gateway URL (if gateway was deployed) ─────────────────────
  local _gw_url
  _gw_url="$(cd "$TF_DIR" && terraform output -raw api_gateway_url 2>/dev/null || true)"
  if [[ -n "$_gw_url" ]]; then
    echo ""
    echo "  API Gateway URL: $_gw_url"
  fi

  # ── Alerting CF (optional) ────────────────────────────────────────────────
  if [[ "$DEPLOY_API_GATEWAY" != "true" ]]; then
    prompt_alerting_config
  fi
  if [[ "$ALERTING_ENABLED" == "true" && "$DEPLOY_API_GATEWAY" != "true" ]]; then
    apply_alerting_workspace
  fi
}

stop_control_plane_only() {
  local default_project_id default_region default_location default_vpc_name default_subnet_name default_subnet_cidr
  local default_orchestrator_service_name default_frontend_service_name
  local default_project_prefix default_pipeline_prefix
  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  default_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
  default_vpc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "vpc_name")"
  default_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_name")"
  default_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_cidr")"
  default_orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  default_frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"

  default_region="${default_region:-asia-south1}"
  default_location="${default_location:-$default_region}"
  default_vpc_name="${default_vpc_name:-}"
  default_subnet_name="${default_subnet_name:-}"
  default_subnet_cidr="${default_subnet_cidr:-10.10.0.0/24}"

  prompt_with_default "Existing project_id" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  prompt_with_default "Location (usually same as region)" "$default_location" LOCATION
  default_project_prefix="${default_project_prefix:-$(build_project_prefix "$PROJECT_ID")}"
  default_pipeline_prefix="${default_pipeline_prefix:-$(build_pipeline_prefix "$default_project_prefix")}"
  default_vpc_name="$(resolve_effective_vpc_name "$default_vpc_name" "$default_project_prefix" "$default_pipeline_prefix")"
  default_subnet_name="$(resolve_effective_subnet_name "$default_subnet_name" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Shared VPC name" "$default_vpc_name" VPC_NAME
  prompt_with_default "Shared subnet name" "$default_subnet_name" SUBNET_NAME
  prompt_with_default "Shared subnet CIDR" "$default_subnet_cidr" SUBNET_CIDR
  default_orchestrator_service_name="$(resolve_effective_orchestrator_service_name "$default_orchestrator_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  default_frontend_service_name="$(resolve_effective_frontend_service_name "$default_frontend_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Orchestrator service name" "$default_orchestrator_service_name" ORCHESTRATOR_SERVICE_NAME
  prompt_with_default "Frontend service name" "$default_frontend_service_name" FRONTEND_SERVICE_NAME
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  echo "Using terraform_deployer_member = $TF_MEMBER"
  stop_control_plane_services_non_destructive
}

start_control_plane_only() {
  local default_project_id default_region default_location default_vpc_name default_subnet_name default_subnet_cidr
  local default_orchestrator_service_name default_frontend_service_name
  local default_project_prefix default_pipeline_prefix
  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  default_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
  default_vpc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "vpc_name")"
  default_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_name")"
  default_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_cidr")"
  default_orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  default_frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"

  default_region="${default_region:-asia-south1}"
  default_location="${default_location:-$default_region}"
  default_vpc_name="${default_vpc_name:-}"
  default_subnet_name="${default_subnet_name:-}"
  default_subnet_cidr="${default_subnet_cidr:-10.10.0.0/24}"

  prompt_with_default "Existing project_id" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  prompt_with_default "Location (usually same as region)" "$default_location" LOCATION
  default_project_prefix="${default_project_prefix:-$(build_project_prefix "$PROJECT_ID")}"
  default_pipeline_prefix="${default_pipeline_prefix:-$(build_pipeline_prefix "$default_project_prefix")}"
  default_vpc_name="$(resolve_effective_vpc_name "$default_vpc_name" "$default_project_prefix" "$default_pipeline_prefix")"
  default_subnet_name="$(resolve_effective_subnet_name "$default_subnet_name" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Shared VPC name" "$default_vpc_name" VPC_NAME
  prompt_with_default "Shared subnet name" "$default_subnet_name" SUBNET_NAME
  prompt_with_default "Shared subnet CIDR" "$default_subnet_cidr" SUBNET_CIDR
  default_orchestrator_service_name="$(resolve_effective_orchestrator_service_name "$default_orchestrator_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  default_frontend_service_name="$(resolve_effective_frontend_service_name "$default_frontend_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Orchestrator service name" "$default_orchestrator_service_name" ORCHESTRATOR_SERVICE_NAME
  prompt_with_default "Frontend service name" "$default_frontend_service_name" FRONTEND_SERVICE_NAME
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  echo "Using terraform_deployer_member = $TF_MEMBER"
  start_control_plane_services_non_destructive
}

destroy_all_resources() {
  local default_project_id default_region default_location default_vpc_name default_subnet_name default_subnet_cidr
  local default_orchestrator_service_name default_frontend_service_name
  local default_project_prefix default_pipeline_prefix
  local delete_repo_confirm repo_name
  local delete_cloudbuild_bucket_confirm
  local delete_secrets_confirm
  local before_state="" after_state=""
  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  default_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
  default_vpc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "vpc_name")"
  default_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_name")"
  default_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_cidr")"
  default_orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  default_frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"

  default_region="${default_region:-asia-south1}"
  default_location="${default_location:-$default_region}"
  default_vpc_name="${default_vpc_name:-}"
  default_subnet_name="${default_subnet_name:-}"
  default_subnet_cidr="${default_subnet_cidr:-10.10.0.0/24}"

  prompt_with_default "Project to destroy resources from" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  prompt_with_default "Location (usually same as region)" "$default_location" LOCATION
  default_project_prefix="${default_project_prefix:-$(build_project_prefix "$PROJECT_ID")}"
  default_pipeline_prefix="${default_pipeline_prefix:-$(build_pipeline_prefix "$default_project_prefix")}"
  default_vpc_name="$(resolve_effective_vpc_name "$default_vpc_name" "$default_project_prefix" "$default_pipeline_prefix")"
  default_subnet_name="$(resolve_effective_subnet_name "$default_subnet_name" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Shared VPC name" "$default_vpc_name" VPC_NAME
  prompt_with_default "Shared subnet name" "$default_subnet_name" SUBNET_NAME
  prompt_with_default "Shared subnet CIDR" "$default_subnet_cidr" SUBNET_CIDR
  default_orchestrator_service_name="$(resolve_effective_orchestrator_service_name "$default_orchestrator_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  default_frontend_service_name="$(resolve_effective_frontend_service_name "$default_frontend_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Orchestrator service name" "$default_orchestrator_service_name" ORCHESTRATOR_SERVICE_NAME
  prompt_with_default "Frontend service name" "$default_frontend_service_name" FRONTEND_SERVICE_NAME
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  detect_network_mode

  cat > "$TF_DIR/terraform.destroy.auto.tfvars" <<VARS
project_id = "$PROJECT_ID"
region = "$REGION"
location = "$LOCATION"
vpc_name = "$VPC_NAME"
subnet_name = "$SUBNET_NAME"
subnet_cidr = "$SUBNET_CIDR"
terraform_deployer_member = "$TF_MEMBER"
create_shared_network_resources = $CREATE_SHARED_NETWORK_RESOURCES

# sql_user_password is auto-generated by Terraform — not stored in tfvars.
# Retrieved at runtime via: terraform output -raw sql_user_password
aws_sqs_queue_url = "https://sqs.<region>.amazonaws.com/<account>/<queue>"
aws_region = "ap-south-1"
aws_access_key_token = ""
aws_secret_key_token = ""
aws_token_signing_key = ""
source_bucket_name = ""
source_zip_path = ""
deploy_control_plane = true
deploy_pipeline = false
VARS

  read -r -p "Type DESTROY to confirm full terraform destroy: " CONFIRM
  if [[ "$CONFIRM" != "DESTROY" ]]; then
    echo "Destroy cancelled."
    return 0
  fi

  import_control_plane_cloud_run_services_if_present "terraform.destroy.auto.tfvars"

  before_state="$(mktemp)"
  after_state="$(mktemp)"
  (
    cd "$TF_DIR"
    terraform init
    select_workspace "$CONTROL_PLANE_WORKSPACE"
    terraform state list 2>/dev/null | sort -u >"$before_state" || true
    destroy_control_plane_in_phases "terraform.destroy.auto.tfvars"
    terraform state list 2>/dev/null | sort -u >"$after_state" || true
  )

  print_workspace_state_diff_summary "$CONTROL_PLANE_WORKSPACE" "$before_state" "$after_state" "destroy-control-plane"
  rm -f "${before_state:-}" "${after_state:-}"

  repo_name="$(infer_artifact_repo_name_from_tfvars)"
  read -r -p "Also delete Artifact Registry repo/images ('$repo_name' in $REGION)? (y/N): " delete_repo_confirm
  if [[ "$(to_lower "${delete_repo_confirm}")" == "y" ]]; then
    delete_artifact_registry_repo_if_exists "$repo_name"
  fi

  read -r -p "Also delete Cloud Build source bucket 'gs://${PROJECT_ID}_cloudbuild' (includes all source .tgz files)? (y/N): " delete_cloudbuild_bucket_confirm
  if [[ "$(to_lower "${delete_cloudbuild_bucket_confirm}")" == "y" ]]; then
    delete_cloudbuild_source_bucket_if_exists "$PROJECT_ID"
  fi

  read -r -p "Also discover/delete project+pipeline secrets now (prefix '${default_pipeline_prefix}-${PROJECT_ID}-')? (y/N): " delete_secrets_confirm
  if [[ "$(to_lower "${delete_secrets_confirm}")" == "y" ]]; then
    delete_project_pipeline_secrets "$PROJECT_ID" "$default_pipeline_prefix"
  fi

  echo ""
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "  Post-destroy resource review"
  echo "  Terraform may have left behind resources it did not manage."
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  read -r -p "  Review and clean up remaining project resources? (y/N): " _ans_review
  if [[ "$(to_lower "${_ans_review}")" == "y" ]]; then
    view_and_purge_project_resources
  fi

  reset_control_plane_name_defaults_in_tfvars \
    "$CONTROL_PLANE_TFVARS_FILE" \
    "$PROJECT_ID" \
    "$default_project_prefix" \
    "$default_pipeline_prefix"
}

destroy_all_resources_including_pipeline() {
  local default_project_id default_region default_location default_vpc_name default_subnet_name default_subnet_cidr
  local default_orchestrator_service_name default_frontend_service_name
  local default_project_prefix default_pipeline_prefix
  local default_sql_instance_name default_sql_db_name default_sql_user_name
  local repo_name
  local delete_cloudbuild_bucket_confirm
  local delete_secrets_confirm
  local before_pipeline after_pipeline before_control after_control
  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  default_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
  default_vpc_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "vpc_name")"
  default_subnet_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_name")"
  default_subnet_cidr="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "subnet_cidr")"
  default_orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  default_frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"
  default_sql_instance_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_instance_name")"
  default_sql_db_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_db_name")"
  default_sql_user_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_user_name")"

  default_region="${default_region:-asia-south1}"
  default_location="${default_location:-$default_region}"
  default_vpc_name="${default_vpc_name:-}"
  default_subnet_name="${default_subnet_name:-}"
  default_subnet_cidr="${default_subnet_cidr:-10.10.0.0/24}"

  prompt_with_default "Project to destroy resources from" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  prompt_with_default "Location (usually same as region)" "$default_location" LOCATION
  default_project_prefix="${default_project_prefix:-$(build_project_prefix "$PROJECT_ID")}"
  default_pipeline_prefix="${default_pipeline_prefix:-$(build_pipeline_prefix "$default_project_prefix")}"
  default_vpc_name="$(resolve_effective_vpc_name "$default_vpc_name" "$default_project_prefix" "$default_pipeline_prefix")"
  default_subnet_name="$(resolve_effective_subnet_name "$default_subnet_name" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Shared VPC name" "$default_vpc_name" VPC_NAME
  prompt_with_default "Shared subnet name" "$default_subnet_name" SUBNET_NAME
  prompt_with_default "Shared subnet CIDR" "$default_subnet_cidr" SUBNET_CIDR
  default_orchestrator_service_name="$(resolve_effective_orchestrator_service_name "$default_orchestrator_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  default_frontend_service_name="$(resolve_effective_frontend_service_name "$default_frontend_service_name" "$PROJECT_ID" "$default_project_prefix" "$default_pipeline_prefix")"
  prompt_with_default "Orchestrator service name" "$default_orchestrator_service_name" ORCHESTRATOR_SERVICE_NAME
  prompt_with_default "Frontend service name" "$default_frontend_service_name" FRONTEND_SERVICE_NAME
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  detect_network_mode

  cat > "$TF_DIR/terraform.destroy.full.auto.tfvars" <<VARS
project_id = "$PROJECT_ID"
region = "$REGION"
location = "$LOCATION"
vpc_name = "$VPC_NAME"
subnet_name = "$SUBNET_NAME"
subnet_cidr = "$SUBNET_CIDR"
terraform_deployer_member = "$TF_MEMBER"
create_shared_network_resources = $CREATE_SHARED_NETWORK_RESOURCES

sql_instance_name = "${default_sql_instance_name:-}"
sql_db_name = "${default_sql_db_name:-}"
sql_user_name = "${default_sql_user_name:-}"
# sql_user_password is auto-generated by Terraform — not stored in tfvars.
# Retrieved at runtime via: terraform output -raw sql_user_password
aws_sqs_queue_url = "https://sqs.<region>.amazonaws.com/<account>/<queue>"
aws_region = "ap-south-1"
aws_access_key_token = ""
aws_secret_key_token = ""
aws_token_signing_key = ""
source_bucket_name = ""
source_zip_path = ""
deploy_control_plane = true
deploy_pipeline = true
VARS

  read -r -p "Type DESTROY_ALL to confirm full destroy including pipeline workspace: " CONFIRM
  if [[ "$CONFIRM" != "DESTROY_ALL" ]]; then
    echo "Full destroy cancelled."
    return 0
  fi

  import_control_plane_cloud_run_services_if_present "terraform.destroy.full.auto.tfvars"

  before_pipeline="$(mktemp)"
  after_pipeline="$(mktemp)"
  before_control="$(mktemp)"
  after_control="$(mktemp)"
  (
    cd "$TF_DIR"
    terraform init
    terraform workspace select -or-create "$PIPELINE_WORKSPACE"
    terraform state list 2>/dev/null | sort -u >"$before_pipeline" || true
    destroy_pipeline_in_phases "terraform.destroy.full.auto.tfvars" || true
    terraform state list 2>/dev/null | sort -u >"$after_pipeline" || true
    terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE"
    terraform state list 2>/dev/null | sort -u >"$before_control" || true
    destroy_control_plane_in_phases "terraform.destroy.full.auto.tfvars"
    terraform state list 2>/dev/null | sort -u >"$after_control" || true
  )

  print_workspace_state_diff_summary "$PIPELINE_WORKSPACE" "$before_pipeline" "$after_pipeline" "destroy-all"
  print_workspace_state_diff_summary "$CONTROL_PLANE_WORKSPACE" "$before_control" "$after_control" "destroy-all"
  rm -f "$before_pipeline" "$after_pipeline" "$before_control" "$after_control"

  repo_name="$(infer_artifact_repo_name_from_tfvars)"
  delete_artifact_registry_repo_if_exists "$repo_name"

  read -r -p "Also delete Cloud Build source bucket 'gs://${PROJECT_ID}_cloudbuild' (includes all source .tgz files)? (y/N): " delete_cloudbuild_bucket_confirm
  if [[ "$(to_lower "${delete_cloudbuild_bucket_confirm}")" == "y" ]]; then
    delete_cloudbuild_source_bucket_if_exists "$PROJECT_ID"
  fi

  read -r -p "Also discover/delete project+pipeline secrets now (prefix '${default_pipeline_prefix}-${PROJECT_ID}-')? (y/N): " delete_secrets_confirm
  if [[ "$(to_lower "${delete_secrets_confirm}")" == "y" ]]; then
    delete_project_pipeline_secrets "$PROJECT_ID" "$default_pipeline_prefix"
  fi

  echo ""
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "  Post-destroy resource review"
  echo "  Terraform may have left behind resources it did not manage."
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  read -r -p "  Review and clean up remaining project resources? (y/N): " _ans_review
  if [[ "$(to_lower "${_ans_review}")" == "y" ]]; then
    view_and_purge_project_resources
  fi

  reset_control_plane_name_defaults_in_tfvars \
    "$CONTROL_PLANE_TFVARS_FILE" \
    "$PROJECT_ID" \
    "$default_project_prefix" \
    "$default_pipeline_prefix"
}

rebuild_and_redeploy_control_plane_cloud_run() {
  local default_project_id default_region default_project_prefix default_pipeline_prefix
  local default_repo_name repo_name image_tag existing_frontend_url
  local deploy_component_choice deploy_component deploy_label
  local tf_targets frontend_url backend_url
  local canonical_orchestrator_service_name canonical_frontend_service_name
  local required_apis=()
  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-6"

  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"
  ORCHESTRATOR_SERVICE_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  FRONTEND_SERVICE_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  ORCHESTRATOR_VPC_CONNECTOR_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_vpc_connector_name")"
  ORCHESTRATOR_USE_VPC_CONNECTOR="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_use_vpc_connector")"

  default_region="${default_region:-asia-south1}"
  prompt_with_default "Existing project_id" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  default_project_prefix="${default_project_prefix:-$(build_project_prefix "$PROJECT_ID")}"
  default_pipeline_prefix="${default_pipeline_prefix:-$(build_pipeline_prefix "$default_project_prefix")}"
  prompt_with_default "Project prefix" "$default_project_prefix" PROJECT_PREFIX
  prompt_with_default "Pipeline prefix" "$default_pipeline_prefix" PIPELINE_PREFIX

  canonical_orchestrator_service_name="$(build_orchestrator_service_name "$PROJECT_ID" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  canonical_frontend_service_name="$(build_frontend_service_name "$PROJECT_ID" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  ORCHESTRATOR_SERVICE_NAME="$canonical_orchestrator_service_name"
  FRONTEND_SERVICE_NAME="$canonical_frontend_service_name"
  echo "Option 6 will use canonical control-plane service names:"
  echo "  Orchestrator: $ORCHESTRATOR_SERVICE_NAME"
  echo "  Frontend    : $FRONTEND_SERVICE_NAME"
  update_control_plane_service_names_in_tfvars \
    "$CONTROL_PLANE_TFVARS_FILE" \
    "$ORCHESTRATOR_SERVICE_NAME" \
    "$FRONTEND_SERVICE_NAME"
  ORCHESTRATOR_VPC_CONNECTOR_NAME="$(resolve_effective_orchestrator_connector_name "$ORCHESTRATOR_VPC_CONNECTOR_NAME" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  ORCHESTRATOR_USE_VPC_CONNECTOR="${ORCHESTRATOR_USE_VPC_CONNECTOR:-true}"
  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" != "true" && "$ORCHESTRATOR_USE_VPC_CONNECTOR" != "false" ]]; then
    ORCHESTRATOR_USE_VPC_CONNECTOR="true"
  fi
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"

  default_repo_name="$(resolve_effective_artifact_repo_name "$(infer_artifact_repo_name_from_tfvars)" "$PROJECT_PREFIX" "$PIPELINE_PREFIX")"
  prompt_with_default "Artifact Registry repo name" "$default_repo_name" repo_name
  prompt_with_default "Image tag" "auto" image_tag
  echo "Select control-plane component to redeploy:"
  echo "  1) Backend only (orchestrator Cloud Run)"
  echo "  2) Frontend only (UI Cloud Run)"
  echo "  3) Both backend and frontend"
  read -r -p "Choice [1/2/3, default 3]: " deploy_component_choice
  deploy_component_choice="${deploy_component_choice:-3}"
  case "$deploy_component_choice" in
    1|backend|Backend|BACKEND) deploy_component="backend"; deploy_label="backend" ;;
    2|frontend|Frontend|FRONTEND) deploy_component="frontend"; deploy_label="frontend" ;;
    3|both|Both|BOTH) deploy_component="both"; deploy_label="backend and frontend" ;;
    *)
      echo "Invalid component choice: $deploy_component_choice" >&2
      return 1
      ;;
  esac
  echo "Option 6 will redeploy: $deploy_label"

  if [[ "$deploy_component" == "frontend" || "$deploy_component" == "both" ]]; then
    prompt_frontend_okta_build_config "Option 6 frontend redeploy" || return 1
  fi

  existing_frontend_url="$(
    gcloud run services describe "$FRONTEND_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true
  )"
  update_backend_allowed_origins_file "$existing_frontend_url"

  load_required_apis_array required_apis "false" "" "false" "false" || return 1
  enable_required_apis "$PROJECT_ID" "${required_apis[@]}" || return 1
  ensure_artifact_registry_repo "$PROJECT_ID" "$REGION" "$repo_name"

  # The backend image copies ui/backend/app/state at build time. Refresh before
  # Cloud Build so manifest-backed platform_config defaults are present in the
  # container that option 6 is about to deploy.
  refresh_control_plane_manifest_from_console "$BOOTSTRAP_MANIFEST_JOB_NAME" || true

  prepare_custom_cloud_build_sa
  ensure_cloudbuild_source_bucket_access "$PROJECT_ID" "$CLOUD_BUILD_CUSTOM_SA_EMAIL"
  build_and_push_selected_control_plane_images_cloud_build "$PROJECT_ID" "$REGION" "$repo_name" "$image_tag" "$deploy_component"

  update_control_plane_selected_images_in_tfvars "$CONTROL_PLANE_TFVARS_FILE" "$deploy_component" "$BACKEND_IMAGE" "$FRONTEND_IMAGE"
  sanitize_skipped_composer_tfvars "$CONTROL_PLANE_TFVARS_FILE"

  import_control_plane_runtime_sas_if_present
  import_control_plane_cloud_run_services_for_deploy "terraform.control-plane.auto.tfvars"

  # Option 6 is a Cloud Run redeploy. Required APIs are enabled above via
  # gcloud, so do not target google_project_service.apis here: changing the
  # service for_each set can plan unrelated API/service changes, including
  # Composer resources when deploy_composer=false.
  tf_targets=()
  if [[ "$deploy_component" == "backend" || "$deploy_component" == "both" ]]; then
    tf_targets+=(
      -target=google_service_account.orchestrator_runtime
      -target=google_cloud_run_v2_service.orchestrator
      -target=google_cloud_run_v2_service_iam_member.orchestrator_unauth
      -target=google_project_iam_member.orchestrator_required_roles
      -target=google_project_iam_member.orchestrator_sink_validation_roles
      -target=google_project_iam_member.orchestrator_cloudsql_client
      -target=google_project_iam_member.orchestrator_secret_accessor
      -target=google_project_iam_member.orchestrator_vpcaccess_user
      -target=google_service_account_iam_member.deployer_act_as_orchestrator_runtime_sa
    )
  fi
  if [[ "$deploy_component" == "frontend" || "$deploy_component" == "both" ]]; then
    tf_targets+=(
      -target=google_service_account.frontend_runtime
      -target=google_cloud_run_v2_service.frontend
      -target=google_cloud_run_v2_service_iam_member.frontend_unauth
      -target=google_project_iam_member.frontend_sink_validation_roles
      -target=google_service_account_iam_member.deployer_act_as_frontend_runtime_sa
    )
  fi
  if [[ "$ORCHESTRATOR_USE_VPC_CONNECTOR" == "true" && ( "$deploy_component" == "backend" || "$deploy_component" == "both" ) ]]; then
    tf_targets+=(-target=google_vpc_access_connector.orchestrator)
  fi

  apply_tfvars \
    "$CONTROL_PLANE_WORKSPACE" \
    "terraform.control-plane.auto.tfvars" \
    "${tf_targets[@]}"

  frontend_url="$(gcloud run services describe "$FRONTEND_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true)"
  backend_url="$(gcloud run services describe "$ORCHESTRATOR_SERVICE_NAME" --region="$REGION" --project="$PROJECT_ID" --format='value(status.url)' 2>/dev/null || true)"
  update_backend_allowed_origins_file "$frontend_url"

  echo "Redeployed control-plane $deploy_label."
  echo "Frontend URL: ${frontend_url:-not-available}"
  echo "Backend URL : ${backend_url:-not-available}"

  if [[ -n "$frontend_url" ]]; then
    echo "Opening frontend URL in your default browser..."
    open_url_in_browser "$frontend_url"
  fi
}

init_db_schema_only() {
  local project_id region instance_name db_name db_user db_password

  if [[ ! -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    echo "ERROR: $CONTROL_PLANE_TFVARS_FILE not found."
    echo "Run option 1 first to create the control-plane environment."
    exit 1
  fi

  project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  instance_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_instance_name")"
  db_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_db_name")"
  db_user="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_user_name")"
  # Password is auto-generated by Terraform — retrieve from state or Secret Manager.
  db_password="$(get_sql_password 2>/dev/null || true)"

  if [[ -z "$project_id" || -z "$instance_name" || -z "$db_name" || -z "$db_user" || -z "$db_password" ]]; then
    echo "ERROR: One or more DB fields are missing in $CONTROL_PLANE_TFVARS_FILE."
    echo "  project_id    : ${project_id:-(empty)}"
    echo "  sql_instance  : ${instance_name:-(empty)}"
    echo "  sql_db_name   : ${db_name:-(empty)}"
    echo "  sql_user_name : ${db_user:-(empty)}"
    echo "  sql_password  : ${db_password:+(set)}"
    exit 1
  fi

  init_control_plane_db_schema \
    "$project_id" "$region" "$instance_name" \
    "$db_name" "$db_user" "$db_password"
}

# ---------------------------------------------------------------------------
# Shared helpers for granular per-item selection inside purge categories.
# _PURGE_ITEMS  — array of display labels loaded by each category function.
# _PURGE_KEYS   — parallel array of delete-keys (name, or "name\tregion", etc.)
#                 When the key equals the label, set the same value in both.
# _purge_list_and_prompt  — prints numbered list, reads selection into
#                           _PURGE_SELECTED_STR.
# _purge_item_selected N  — returns 0 if item N was selected.
# ---------------------------------------------------------------------------
_PURGE_ITEMS=()
_PURGE_KEYS=()
_PURGE_SELECTED_STR=""

_purge_list_and_prompt() {
  local _label="${1:-items}"
  local _count=${#_PURGE_ITEMS[@]}
  _PURGE_SELECTED_STR=""
  if [[ $_count -eq 0 ]]; then
    echo "  (none)"
    return 1
  fi
  local _i=1
  while [[ $_i -le $_count ]]; do
    printf "  %3d) %s\n" "$_i" "${_PURGE_ITEMS[$((_i-1))]}"
    _i=$((_i+1))
  done
  echo ""
  read -r -p "  Select $_label to delete [e.g. 1,3 or all, Enter to skip]: " _psel
  [[ -z "$_psel" ]] && return 0
  if [[ "$(to_lower "$_psel")" == "all" ]]; then
    _i=1
    while [[ $_i -le $_count ]]; do
      _PURGE_SELECTED_STR="$_PURGE_SELECTED_STR $_i"
      _i=$((_i+1))
    done
  else
    local _prest="${_psel},"
    local _ptok
    while [[ -n "$_prest" ]]; do
      _ptok="${_prest%%,*}"
      _prest="${_prest#*,}"
      _ptok="$(printf '%s' "$_ptok" | tr -d ' ')"
      if [[ "$_ptok" =~ ^[0-9]+$ ]] && [[ $_ptok -ge 1 ]] && [[ $_ptok -le $_count ]]; then
        _PURGE_SELECTED_STR="$_PURGE_SELECTED_STR $_ptok"
      fi
    done
  fi
}

_purge_item_selected() { echo " $_PURGE_SELECTED_STR " | grep -q " $1 "; }

# ---------------------------------------------------------------------------
# Per-category purge functions — each lists resources with numbers so the user
# can select individual items to delete.
# ---------------------------------------------------------------------------
_purge_category_cloud_run() {
  local project_id="$1"
  echo ""
  echo "── Cloud Run services ──"

  # Cloud Functions Gen2 are backed by Cloud Run services owned by the
  # Functions API.  Deleting them via 'gcloud run services delete' always
  # fails.  Detect these and delete the parent CF via 'gcloud functions
  # delete --gen2' instead, which removes the backing Cloud Run service.
  #
  # Cloud Functions Gen2 back their own Cloud Run services.  Deleting via
  # 'gcloud run services delete' always fails — must use 'gcloud functions
  # delete --gen2'.  Build a temp-file lookup to detect CF-backed services.
  #
  # Format: one line per CF Gen2, tab-separated:
  #   <run_svc_short_name> TAB <fn_short_name> TAB <fn_region>
  #
  # Avoids declare -A which requires bash 4+ (macOS ships bash 3.2).
  local _cf_map
  _cf_map="$(mktemp)"
  while IFS=$'\t' read -r _fn_full _fn_region _run_svc_full; do
    [[ -z "$_fn_full" || -z "$_run_svc_full" ]] && continue
    local _fn_short="${_fn_full##*/}"
    local _svc_short="${_run_svc_full##*/}"
    [[ -n "$_svc_short" ]] && printf '%s\t%s\t%s\n' "$_svc_short" "$_fn_short" "$_fn_region" >> "$_cf_map"
  done < <(gcloud functions list --gen2 --project="$project_id" \
    --format="value(name,location,serviceConfig.service)" 2>/dev/null || true)

  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _name _region; do
    [[ -z "$_name" ]] && continue
    # Use awk field matching (avoids tab-in-pattern portability issues).
    local _fn_label
    _fn_label="$(awk -F'\t' -v s="$_name" '$1==s{print $2; exit}' "$_cf_map")"
    if [[ -n "$_fn_label" ]]; then
      _PURGE_ITEMS+=("$_name  (region: $_region) [CF Gen2: $_fn_label — deleted via Functions API]")
    else
      _PURGE_ITEMS+=("$_name  (region: $_region)")
    fi
    _PURGE_KEYS+=("${_name}	${_region}")
  done < <(gcloud run services list --project="$project_id" \
    --format="value(metadata.name,metadata.labels['cloud.googleapis.com/location'])" \
    2>/dev/null || true)

  _purge_list_and_prompt "services" || { rm -f "$_cf_map"; return 0; }
  if [[ -z "$_PURGE_SELECTED_STR" ]]; then
    rm -f "$_cf_map"
    return 0
  fi

  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _key="${_PURGE_KEYS[$((_i-1))]}"
      local _name _region
      _name="$(printf '%s' "$_key" | awk -F'\t' '{print $1}')"
      _region="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
      echo "  Deleting: $_name"
      # Look up whether this is a CF-backed service.
      local _fn_name _fn_region
      _fn_name="$(awk -F'\t' -v s="$_name" '$1==s{print $2; exit}' "$_cf_map")"
      _fn_region="$(awk -F'\t' -v s="$_name" '$1==s{print $3; exit}' "$_cf_map")"
      if [[ -n "$_fn_name" ]]; then
        echo "    (CF Gen2 — deleting via Functions API: $_fn_name in $_fn_region)"
        gcloud functions delete "$_fn_name" --gen2 --region="$_fn_region" \
          --project="$project_id" --quiet 2>/dev/null || \
          echo "  WARNING: could not delete function $_fn_name"
      else
        gcloud run services delete "$_name" --region="$_region" \
          --project="$project_id" --quiet 2>/dev/null || \
          echo "  WARNING: could not delete service $_name"
      fi
    fi
    _i=$((_i+1))
  done
  rm -f "$_cf_map"
}

_purge_category_sql() {
  local project_id="$1"
  echo ""
  echo "── Cloud SQL instances ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _name _region _ver _state; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("$_name  ($_ver, $_state, region: $_region)")
    _PURGE_KEYS+=("$_name")
  done < <(gcloud sql instances list --project="$project_id" \
    --format="value(name,region,databaseVersion,state)" 2>/dev/null || true)
  _purge_list_and_prompt "instances" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _inst="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_inst"
      gcloud sql instances delete "$_inst" --project="$project_id" --quiet 2>/dev/null || \
        echo "  WARNING: could not delete $_inst"
    fi
    _i=$((_i+1))
  done
}

_purge_category_vpc_connectors() {
  local project_id="$1" region="$2"
  echo ""
  echo "── VPC Access Connectors (region: $region) ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _name _net _cidr _state; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("$_name  (network: $_net, cidr: $_cidr, state: $_state)")
    _PURGE_KEYS+=("$_name")
  done < <(gcloud compute networks vpc-access connectors list \
    --region="$region" --project="$project_id" \
    --format="value(name,network,ipCidrRange,state)" 2>/dev/null || true)
  _purge_list_and_prompt "connectors" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _conn="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_conn"
      gcloud compute networks vpc-access connectors delete "$_conn" \
        --region="$region" --project="$project_id" --quiet 2>/dev/null || \
        echo "  WARNING: could not delete $_conn"
    fi
    _i=$((_i+1))
  done
}

_purge_category_service_accounts() {
  local project_id="$1"
  # Always exclude GCP-managed system SAs and the Terraform deployer SA —
  # deleting the deployer SA breaks all future script runs.
  local _tf_deployer_email=""
  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    local _tf_member
    _tf_member="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member")"
    # Strip "serviceAccount:" prefix if present.
    _tf_deployer_email="${_tf_member#serviceAccount:}"
  fi
  local _sa_filter="NOT (email~'${project_id}@appspot' OR email~'@developer.gserviceaccount' OR email~'@cloudservices.gserviceaccount' OR email~'@cloudbuild.gserviceaccount'${_tf_deployer_email:+ OR email='${_tf_deployer_email}'})"
  echo ""
  echo "── Service accounts (project-created) ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _display _email; do
    [[ -z "$_email" ]] && continue
    _PURGE_ITEMS+=("$_email${_display:+  ($_display)}")
    _PURGE_KEYS+=("$_email")
  done < <(gcloud iam service-accounts list --project="$project_id" \
    --filter="$_sa_filter" --format="value(displayName,email)" 2>/dev/null || true)
  _purge_list_and_prompt "service accounts" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _sa="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_sa"
      gcloud iam service-accounts delete "$_sa" --project="$project_id" --quiet 2>/dev/null || \
        echo "  WARNING: could not delete $_sa"
    fi
    _i=$((_i+1))
  done
}

_purge_category_stale_iam_bindings() {
  local project_id="$1"
  echo ""
  echo "── Stale IAM bindings (deleted service accounts) ──"

  # Fetch the IAM policy once and keep it in a temp file for reuse.
  local _policy_file
  _policy_file="$(mktemp)"
  gcloud projects get-iam-policy "$project_id" --format="json" 2>/dev/null \
    > "$_policy_file" || { rm -f "$_policy_file"; return 0; }

  # Extract unique stale members from the cached policy.
  local _stale_members=()
  while IFS= read -r _member; do
    [[ -z "$_member" ]] && continue
    _stale_members+=("$_member")
  done < <(python3 -c "
import json, sys
policy = json.load(open('$_policy_file'))
members = set()
for binding in policy.get('bindings', []):
    for m in binding.get('members', []):
        if m.startswith('deleted:serviceAccount:'):
            members.add(m)
for m in sorted(members):
    print(m)
" 2>/dev/null || true)

  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  local _m
  for _m in "${_stale_members[@]+"${_stale_members[@]}"}"; do
    _PURGE_ITEMS+=("$_m")
    _PURGE_KEYS+=("$_m")
  done
  _purge_list_and_prompt "stale bindings" || { rm -f "$_policy_file"; return 0; }
  if [[ -z "$_PURGE_SELECTED_STR" ]]; then
    rm -f "$_policy_file"
    return 0
  fi

  # Build the list of members to remove from the selections.
  local _members_to_remove=()
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      _members_to_remove+=("${_PURGE_KEYS[$((_i-1))]}")
    fi
    _i=$((_i+1))
  done

  echo "  Rewriting IAM policy (single API call) ..."

  # Write the members-to-remove to a temp file so Python can read them
  # without any shell-quoting issues.
  local _remove_file _new_policy_file
  _remove_file="$(mktemp)"
  _new_policy_file="$(mktemp)"
  printf '%s\n' "${_members_to_remove[@]+"${_members_to_remove[@]}"}" > "$_remove_file"

  # Strip all selected stale members from every binding in one Python pass,
  # drop any bindings that become empty, then push back with set-iam-policy.
  python3 - "$_policy_file" "$_remove_file" "$_new_policy_file" <<'PYEOF'
import json, sys
policy_file, remove_file, out_file = sys.argv[1], sys.argv[2], sys.argv[3]
policy = json.load(open(policy_file))
to_remove = set(l.strip() for l in open(remove_file) if l.strip())
new_bindings = []
for binding in policy.get('bindings', []):
    members = [m for m in binding.get('members', []) if m not in to_remove]
    if members:
        binding['members'] = members
        new_bindings.append(binding)
policy['bindings'] = new_bindings
json.dump(policy, open(out_file, 'w'), indent=2)
PYEOF

  if [[ -s "$_new_policy_file" ]]; then
    gcloud projects set-iam-policy "$project_id" "$_new_policy_file" --quiet 2>/dev/null && \
      echo "  Done — removed ${#_members_to_remove[@]} stale member(s)." || \
      echo "  WARNING: set-iam-policy failed — no bindings were changed."
  else
    echo "  WARNING: failed to generate updated policy — no changes made."
  fi

  rm -f "$_policy_file" "$_remove_file" "$_new_policy_file"
}

_purge_category_secrets() {
  local project_id="$1"
  echo ""
  echo "── Secret Manager secrets (excludes alerting SMTP secrets — see category 12) ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS= read -r _s; do
    [[ -z "$_s" ]] && continue
    _PURGE_ITEMS+=("$_s")
    _PURGE_KEYS+=("$_s")
  done < <(gcloud secrets list --project="$project_id" \
    --filter="NOT labels.component=alerting-smtp" \
    --format="value(name)" 2>/dev/null || true)
  _purge_list_and_prompt "secrets" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _s="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_s"
      gcloud secrets delete "$_s" --project="$project_id" --quiet 2>/dev/null || \
        echo "  WARNING: could not delete $_s"
    fi
    _i=$((_i+1))
  done
}

_purge_category_alerting_smtp_secrets() {
  local project_id="$1"
  echo ""
  echo "── Alerting SMTP secrets (label: component=alerting-smtp) ──"
  echo "  These are the SMTP credentials created by the alerting setup."
  echo "  Deleting them will break the alerting Cloud Function until new"
  echo "  secrets are created and the alerting workspace is redeployed."
  echo ""
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS= read -r _s; do
    [[ -z "$_s" ]] && continue
    _PURGE_ITEMS+=("$_s")
    _PURGE_KEYS+=("$_s")
  done < <(gcloud secrets list --project="$project_id" \
    --filter="labels.component=alerting-smtp" \
    --format="value(name)" 2>/dev/null || true)
  _purge_list_and_prompt "SMTP secrets" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _s="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_s"
      gcloud secrets delete "$_s" --project="$project_id" --quiet 2>/dev/null || \
        echo "  WARNING: could not delete $_s"
    fi
    _i=$((_i+1))
  done
}

_purge_category_scheduler() {
  local project_id="$1" region="$2"
  echo ""
  echo "── Cloud Scheduler jobs ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _name _sched _state _tz _http_uri _pubsub_topic; do
    [[ -z "$_name" ]] && continue
    local _target="none"
    if [[ -n "$_http_uri" ]]; then
      _target="http: $_http_uri"
    elif [[ -n "$_pubsub_topic" ]]; then
      _target="pubsub: ${_pubsub_topic##*/}"
    fi
    _PURGE_ITEMS+=("$_name  (schedule: $_sched, timezone: ${_tz:-default}, state: $_state, target: $_target)")
    _PURGE_KEYS+=("$_name")
  done < <(gcloud scheduler jobs list --project="$project_id" --location="$region" \
    --format="value(name,schedule,state,timeZone,httpTarget.uri,pubsubTarget.topicName)" 2>/dev/null || true)
  _purge_list_and_prompt "jobs" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _j="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_j"
      gcloud scheduler jobs delete "$_j" --location="$region" \
        --project="$project_id" --quiet 2>/dev/null || echo "  WARNING: could not delete $_j"
    fi
    _i=$((_i+1))
  done
}

_purge_category_dataflow_jobs() {
  local project_id="$1" region="$2"
  echo ""
  echo "── Dataflow jobs (region: $region) ──"
  echo "  Showing non-terminal jobs only. Selected jobs will be cancelled."
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _id _name _type _state _created; do
    [[ -z "$_id" ]] && continue
    case "$_state" in
      JOB_STATE_DONE|JOB_STATE_FAILED|JOB_STATE_CANCELLED|JOB_STATE_DRAINED|JOB_STATE_UPDATED)
        continue
        ;;
    esac
    _PURGE_ITEMS+=("$_name  (id: $_id, type: ${_type:-unknown}, state: ${_state:-unknown}, created: ${_created:-unknown})")
    _PURGE_KEYS+=("${_id}	${_name}	${_state}")
  done < <(gcloud dataflow jobs list --project="$project_id" --region="$region" \
    --status=all --format="value(id,name,type,currentState,createTime)" 2>/dev/null || true)
  _purge_list_and_prompt "Dataflow jobs" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _key _job_id _job_name _state
      _key="${_PURGE_KEYS[$((_i-1))]}"
      _job_id="$(printf '%s' "$_key" | awk -F'\t' '{print $1}')"
      _job_name="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
      _state="$(printf '%s' "$_key" | awk -F'\t' '{print $3}')"
      case "$_state" in
        JOB_STATE_DONE|JOB_STATE_FAILED|JOB_STATE_CANCELLED|JOB_STATE_DRAINED|JOB_STATE_UPDATED)
          echo "  Skipping terminal Dataflow job: $_job_name ($_state)"
          ;;
        *)
          echo "  Cancelling Dataflow job: $_job_name ($_job_id, state: ${_state:-unknown})"
          gcloud dataflow jobs cancel "$_job_id" --region="$region" \
            --project="$project_id" --quiet 2>/dev/null || \
            echo "  WARNING: could not cancel $_job_name ($_job_id)"
          ;;
      esac
    fi
    _i=$((_i+1))
  done
}

_purge_category_pubsub() {
  local project_id="$1"
  echo ""
  echo "── Pub/Sub topics and subscriptions ──"
  echo "  Relay topics are marked when the topic name contains 'relay'."
  _PURGE_ITEMS=()
  _PURGE_KEYS=()

  while IFS=$'\t' read -r _short _labels _kms _regions; do
    [[ -z "$_short" ]] && continue
    local _relay=""
    [[ "$(to_lower "$_short")" == *relay* ]] && _relay=" [relay]"
    _PURGE_ITEMS+=("[topic] $_short$_relay  (labels: ${_labels:-none}, kms: ${_kms:-none}, regions: ${_regions:-default})")
    _PURGE_KEYS+=("topic	$_short")
  done < <(gcloud pubsub topics list --project="$project_id" --format="json" 2>/dev/null | python3 -c "
import json, sys
try:
    rows = json.load(sys.stdin)
except Exception:
    rows = []
for r in rows:
    name = r.get('name','').split('/')[-1]
    labels = r.get('labels') or {}
    label_s = ','.join(f'{k}={v}' for k, v in sorted(labels.items()))
    kms = r.get('kmsKeyName','')
    regions = ','.join((r.get('messageStoragePolicy') or {}).get('allowedPersistenceRegions') or [])
    print(name + '\t' + label_s + '\t' + kms + '\t' + regions)
" 2>/dev/null || true)

  while IFS=$'\t' read -r _short _topic _ack _retention _push; do
    [[ -z "$_short" ]] && continue
    local _topic_short="${_topic##*/}"
    local _mode="pull"
    [[ -n "$_push" ]] && _mode="push: $_push"
    _PURGE_ITEMS+=("[subscription] $_short  (topic: ${_topic_short:-detached}, ack: ${_ack:-default}s, retention: ${_retention:-default}, mode: $_mode)")
    _PURGE_KEYS+=("subscription	$_short")
  done < <(gcloud pubsub subscriptions list --project="$project_id" --format="json" 2>/dev/null | python3 -c "
import json, sys
try:
    rows = json.load(sys.stdin)
except Exception:
    rows = []
for r in rows:
    name = r.get('name','').split('/')[-1]
    topic = r.get('topic','')
    ack = str(r.get('ackDeadlineSeconds',''))
    retention = r.get('messageRetentionDuration','')
    push = (r.get('pushConfig') or {}).get('pushEndpoint','')
    print(name + '\t' + topic + '\t' + ack + '\t' + retention + '\t' + push)
" 2>/dev/null || true)

  _purge_list_and_prompt "Pub/Sub resources" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _key _type _name
      _key="${_PURGE_KEYS[$((_i-1))]}"
      _type="$(printf '%s' "$_key" | awk -F'\t' '{print $1}')"
      _name="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
      case "$_type" in
        topic)
          echo "  Deleting Pub/Sub topic: $_name"
          gcloud pubsub topics delete "$_name" --project="$project_id" --quiet 2>/dev/null || \
            echo "  WARNING: could not delete topic $_name"
          ;;
        subscription)
          echo "  Deleting Pub/Sub subscription: $_name"
          gcloud pubsub subscriptions delete "$_name" --project="$project_id" --quiet 2>/dev/null || \
            echo "  WARNING: could not delete subscription $_name"
          ;;
      esac
    fi
    _i=$((_i+1))
  done
}

_purge_category_functions() {
  local project_id="$1"
  echo ""
  echo "── Cloud Functions (Gen1 and Gen2) ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  # List Gen1 functions (no --gen2 flag)
  while IFS=$'\t' read -r _name _region _status; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("$_name  (gen1, region: $_region, status: $_status)")
    _PURGE_KEYS+=("$_name	$_region	gen1")
  done < <(gcloud functions list --no-gen2 --project="$project_id" \
    --format="value(name,region,status)" 2>/dev/null || true)
  # List Gen2 functions separately — they require --gen2 on delete
  while IFS=$'\t' read -r _name _region _status; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("$_name  (gen2, region: $_region, status: $_status)")
    _PURGE_KEYS+=("$_name	$_region	gen2")
  done < <(gcloud functions list --gen2 --project="$project_id" \
    --format="value(name,location,state)" 2>/dev/null || true)
  _purge_list_and_prompt "functions" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _key="${_PURGE_KEYS[$((_i-1))]}"
      local _fn _fr _gen
      _fn="$(printf '%s' "$_key" | awk -F'\t' '{print $1}')"
      _fr="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
      _gen="$(printf '%s' "$_key" | awk -F'\t' '{print $3}')"
      echo "  Deleting: $_fn ($_gen)"
      if [[ "$_gen" == "gen2" ]]; then
        gcloud functions delete "$_fn" --gen2 --region="$_fr" \
          --project="$project_id" --quiet 2>/dev/null || \
          echo "  WARNING: could not delete $_fn"
      else
        gcloud functions delete "$_fn" --region="$_fr" \
          --project="$project_id" --quiet 2>/dev/null || \
          echo "  WARNING: could not delete $_fn"
      fi
    fi
    _i=$((_i+1))
  done
}

_purge_category_artifact_registry() {
  local project_id="$1"
  echo ""
  echo "── Artifact Registry repositories ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  # Use JSON format so we can reliably extract location + short name from the
  # full resource path (projects/P/locations/L/repositories/R).
  while IFS=$'\t' read -r _short _loc _fmt; do
    [[ -z "$_short" || -z "$_loc" ]] && continue
    local _label="$_short  (format: $_fmt, location: $_loc)"
    # gcf-artifacts is GCF-managed; flag it so the user knows it may not be deletable.
    [[ "$_short" == "gcf-artifacts" ]] && _label="$_label  [GCF-managed — delete Cloud Functions first]"
    _PURGE_ITEMS+=("$_label")
    _PURGE_KEYS+=("${_short}	${_loc}")
  done < <(gcloud artifacts repositories list --project="$project_id" \
    --format="json" 2>/dev/null | \
    python3 -c "
import json, sys
repos = json.load(sys.stdin)
for r in repos:
    parts = r.get('name','').split('/')
    if len(parts) < 6:
        continue
    short, loc, fmt = parts[5], parts[3], r.get('format','')
    print(short + '\t' + loc + '\t' + fmt)
" 2>/dev/null || true)
  _purge_list_and_prompt "repositories" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _key="${_PURGE_KEYS[$((_i-1))]}"
      local _rn _rloc
      _rn="$(printf '%s' "$_key" | awk -F'\t' '{print $1}')"
      _rloc="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
      echo "  Deleting: $_rn"
      gcloud artifacts repositories delete "$_rn" --location="$_rloc" \
        --project="$project_id" --quiet 2>&1 || echo "  WARNING: could not delete $_rn"
    fi
    _i=$((_i+1))
  done
}

_purge_category_gcs() {
  local project_id="$1"
  echo ""
  echo "── GCS buckets ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  while IFS=$'\t' read -r _name _loc _class; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("$_name  (location: $_loc, class: $_class)")
    _PURGE_KEYS+=("$_name")
  done < <(gcloud storage buckets list --project="$project_id" \
    --format="value(name,location,storageClass)" 2>/dev/null || true)
  _purge_list_and_prompt "buckets" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _b="${_PURGE_KEYS[$((_i-1))]}"
      echo "  Deleting: $_b"
      gcloud storage rm -r "gs://$_b" 2>/dev/null || echo "  WARNING: could not delete $_b"
    fi
    _i=$((_i+1))
  done
}

_purge_category_networking() {
  local project_id="$1"
  echo ""
  echo "── Networking resources (global addresses, VPC networks, subnets) ──"
  _PURGE_ITEMS=()
  _PURGE_KEYS=()
  # Global addresses
  while IFS=$'\t' read -r _name _addr _status _purpose; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("[global-address] $_name  ($_addr, $_status, $_purpose)")
    _PURGE_KEYS+=("global-address	$_name")
  done < <(gcloud compute addresses list --project="$project_id" --global \
    --format="value(name,address,status,purpose)" 2>/dev/null || true)
  # VPC networks (non-default)
  while IFS= read -r _name; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("[vpc-network] $_name")
    _PURGE_KEYS+=("vpc-network	$_name")
  done < <(gcloud compute networks list --project="$project_id" \
    --filter="name!=default" --format="value(name)" 2>/dev/null || true)
  # Subnets (non-default network)
  while IFS=$'\t' read -r _name _region; do
    [[ -z "$_name" ]] && continue
    _PURGE_ITEMS+=("[subnet] $_name  (region: $_region)")
    _PURGE_KEYS+=("subnet	$_name	$_region")
  done < <(gcloud compute subnetworks list --project="$project_id" \
    --filter="network.name!=default" \
    --format="value(name,region)" 2>/dev/null || true)
  _purge_list_and_prompt "networking resources" || return 0
  [[ -z "$_PURGE_SELECTED_STR" ]] && return 0
  local _i=1
  while [[ $_i -le ${#_PURGE_KEYS[@]} ]]; do
    if _purge_item_selected "$_i"; then
      local _key="${_PURGE_KEYS[$((_i-1))]}"
      local _type
      _type="$(printf '%s' "$_key" | awk -F'\t' '{print $1}')"
      case "$_type" in
        global-address)
          local _aname
          _aname="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
          echo "  Deleting global address: $_aname"
          gcloud compute addresses delete "$_aname" --global \
            --project="$project_id" --quiet 2>/dev/null || echo "  WARNING: could not delete $_aname"
          ;;
        vpc-network)
          local _nname
          _nname="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
          # 0. Delete Cloud SQL instances using private IP on this VPC.
          #    The private services (servicenetworking) peering cannot be removed
          #    while any Cloud SQL instance is still attached to it.
          echo "  Checking for Cloud SQL instances on: $_nname"
          while IFS= read -r _sql_inst; do
            [[ -z "$_sql_inst" ]] && continue
            echo "    Deleting Cloud SQL instance: $_sql_inst (this may take a few minutes)"
            gcloud sql instances delete "$_sql_inst" \
              --project="$project_id" --quiet 2>&1 || \
              echo "    WARNING: could not delete Cloud SQL instance $_sql_inst"
          done < <(gcloud sql instances list --project="$project_id" \
            --format="value(name,settings.ipConfiguration.privateNetwork)" 2>/dev/null | \
            awk -F'\t' -v n="$_nname" '$2 ~ "/"n"$" || $2 == n {print $1}' || true)
          # 1. Delete VPC access connectors attached to this VPC (blocks network delete)
          echo "  Deleting VPC connectors on: $_nname"
          while IFS=$'\t' read -r _cname _cregion; do
            [[ -z "$_cname" ]] && continue
            echo "    connector: $_cname ($_cregion)"
            gcloud compute networks vpc-access connectors delete "$_cname" \
              --region="$_cregion" --project="$project_id" --quiet 2>&1 || true
          done < <(gcloud compute networks vpc-access connectors list \
            --project="$project_id" --format="value(name,region,network)" 2>/dev/null | \
            awk -F'\t' -v n="$_nname" '$3 ~ "/"n"$" || $3 == n {print $1"\t"$2}' || true)
          # 2. Delete Cloud Routers on this VPC (blocks network delete)
          echo "  Deleting Cloud Routers on: $_nname"
          while IFS=$'\t' read -r _rname _rregion; do
            [[ -z "$_rname" ]] && continue
            echo "    router: $_rname ($_rregion)"
            gcloud compute routers delete "$_rname" --region="$_rregion" \
              --project="$project_id" --quiet 2>&1 || true
          done < <(gcloud compute routers list --project="$project_id" \
            --format="value(name,region,network)" 2>/dev/null | \
            awk -F'\t' -v n="$_nname" '$3 ~ "/"n"$" || $3 == n {print $1"\t"$2}' || true)
          # 3. Remove VPC peering (Cloud SQL private services access)
          echo "  Removing VPC peering for: $_nname"
          gcloud services vpc-peerings delete --network="$_nname" \
            --service=servicenetworking.googleapis.com \
            --project="$project_id" --quiet 2>&1 || true
          # 4. Delete firewall rules on this VPC (required before network delete)
          echo "  Deleting firewall rules on: $_nname"
          while IFS= read -r _fw; do
            [[ -z "$_fw" ]] && continue
            echo "    firewall: $_fw"
            gcloud compute firewall-rules delete "$_fw" \
              --project="$project_id" --quiet 2>&1 || true
          done < <(gcloud compute firewall-rules list --project="$project_id" \
            --format="value(name,network)" 2>/dev/null | \
            awk -F'\t' -v n="$_nname" '$2 ~ "/"n"$" {print $1}' || true)
          # 5. Delete subnets on this VPC (required before network delete)
          echo "  Deleting subnets on: $_nname"
          while IFS=$'\t' read -r _sname _sregion; do
            [[ -z "$_sname" ]] && continue
            echo "    subnet: $_sname ($_sregion)"
            gcloud compute subnetworks delete "$_sname" --region="$_sregion" \
              --project="$project_id" --quiet 2>&1 || true
          done < <(gcloud compute subnetworks list --project="$project_id" \
            --format="value(name,region,network)" 2>/dev/null | \
            awk -F'\t' -v n="$_nname" '$3 ~ "/"n"$" {print $1"\t"$2}' || true)
          # 6. Delete the VPC network — show actual error if it still fails
          echo "  Deleting VPC network: $_nname"
          gcloud compute networks delete "$_nname" \
            --project="$project_id" --quiet 2>&1 || \
            echo "  WARNING: could not delete $_nname (check for remaining dependencies above)"
          ;;
        subnet)
          local _sname _sregion
          _sname="$(printf '%s' "$_key" | awk -F'\t' '{print $2}')"
          _sregion="$(printf '%s' "$_key" | awk -F'\t' '{print $3}')"
          echo "  Deleting subnet: $_sname"
          gcloud compute subnetworks delete "$_sname" --region="$_sregion" \
            --project="$project_id" --quiet 2>/dev/null || echo "  WARNING: could not delete $_sname"
          ;;
      esac
    fi
    _i=$((_i+1))
  done
}

# ---------------------------------------------------------------------------
# prompt_alerting_config
# Prompts the user for all alerting CF settings with plain-language descriptions.
# Populates the ALERTING_* globals.
# ---------------------------------------------------------------------------
prompt_alerting_config() {
  echo ""
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "  Alerting Cloud Function (optional)"
  echo ""
  echo "  When enabled, a Cloud Function is deployed that:"
  echo "    • Receives failure alerts from streaming CFs and Composer DAGs"
  echo "      via HTTP POST and immediately sends an email."
  echo "    • Runs a daily summary email at 9 AM UTC covering all jobs"
  echo "      from the previous 24 hours (events, failures, cost, DQ)."
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo ""
  if [[ "${ALERTING_ENABLED:-false}" != "true" ]]; then
    ALERTING_ENABLED="false"
    echo "  Alerting skipped."
    return 0
  fi

  ALERTING_ENABLED="true"

  local _default_fn_name ALERTING_FROM_EMAIL_INPUT
  _default_fn_name="${ALERTING_FUNCTION_NAME:-alerting-fn-${PROJECT_PREFIX:-streaming}}"
  prompt_with_default "  Alerting CF name" "$_default_fn_name" ALERTING_FUNCTION_NAME

  echo ""
  echo "  From email address"
  echo "  (The 'From' address shown on outbound alert emails.)"
  read -r -p "  From email [${ALERTING_FROM_EMAIL:-noreply@company.com}]: " ALERTING_FROM_EMAIL_INPUT
  ALERTING_FROM_EMAIL="${ALERTING_FROM_EMAIL_INPUT:-${ALERTING_FROM_EMAIL:-noreply@company.com}}"

  # SMTP secrets: offer to create them or enter existing secret IDs.
  echo ""
  echo "  SMTP credentials are stored in Secret Manager."
  if [[ "${OPTION1_SETUP_ALERTING_SMTP_SECRETS:-false}" == "true" ]]; then
    setup_alerting_smtp_secrets || return 1
  else
    echo ""
    echo "  Enter existing Secret Manager secret IDs."
    echo ""
    echo "  SMTP host — Secret Manager secret ID"
    echo "  (Secret containing the SMTP relay hostname,"
    echo "   e.g. smtp-relay.gmail.com for Google Workspace.)"
    prompt_with_default "  Secret ID" "${ALERTING_SMTP_HOST_SECRET_ID:-}" ALERTING_SMTP_HOST_SECRET_ID

    echo ""
    echo "  SMTP user — Secret Manager secret ID"
    echo "  (Secret containing the SMTP auth username / sender address.)"
    prompt_with_default "  Secret ID" "${ALERTING_SMTP_USER_SECRET_ID:-}" ALERTING_SMTP_USER_SECRET_ID

    echo ""
    echo "  SMTP password — Secret Manager secret ID"
    echo "  (Secret containing the SMTP auth password or app password.)"
    prompt_with_default "  Secret ID" "${ALERTING_SMTP_PASSWORD_SECRET_ID:-}" ALERTING_SMTP_PASSWORD_SECRET_ID
  fi

  echo ""
  echo "  Alerting config collected."
}

# ---------------------------------------------------------------------------
# setup_alerting_smtp_secrets
# Interactively collects SMTP credentials and creates/updates the three
# Secret Manager secrets needed by the alerting CF.
# Sets ALERTING_SMTP_HOST_SECRET_ID, ALERTING_SMTP_USER_SECRET_ID,
# ALERTING_SMTP_PASSWORD_SECRET_ID to the secret IDs that were created.
# ---------------------------------------------------------------------------
setup_alerting_smtp_secrets() {
  local _project="${PROJECT_ID:-}"

  # If all three secrets already exist in Secret Manager, offer to reuse them
  # without prompting for new credentials.
  local _prefix="${PROJECT_PREFIX:-alerting}"
  local _default_host_id="${_prefix}-alerting-smtp-host"
  local _default_user_id="${_prefix}-alerting-smtp-user"
  local _default_pass_id="${_prefix}-alerting-smtp-password"
  local _chk_host="${ALERTING_SMTP_HOST_SECRET_ID:-$_default_host_id}"
  local _chk_user="${ALERTING_SMTP_USER_SECRET_ID:-$_default_user_id}"
  local _chk_pass="${ALERTING_SMTP_PASSWORD_SECRET_ID:-$_default_pass_id}"

  if gcloud secrets describe "$_chk_host" --project="$_project" &>/dev/null && \
     gcloud secrets describe "$_chk_user" --project="$_project" &>/dev/null && \
     gcloud secrets describe "$_chk_pass" --project="$_project" &>/dev/null; then
    echo ""
    echo "  Existing SMTP secrets found in project $_project:"
    echo "    host:     $_chk_host"
    echo "    user:     $_chk_user"
    echo "    password: $_chk_pass"
    read -r -p "  Reuse these secrets as-is? (Y/n): " _ans_reuse
    if [[ "$(to_lower "${_ans_reuse:-y}")" != "n" ]]; then
      ALERTING_SMTP_HOST_SECRET_ID="$_chk_host"
      ALERTING_SMTP_USER_SECRET_ID="$_chk_user"
      ALERTING_SMTP_PASSWORD_SECRET_ID="$_chk_pass"
      echo "  Reusing existing SMTP secrets."
      return 0
    fi
    echo "  Proceeding to update secrets with new credentials ..."
  fi

  echo ""
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo "  SMTP Provider Selection"
  echo ""
  echo "  A) Gmail App Password  (testing / dev environments)"
  echo "     Host: smtp.gmail.com — any personal or Workspace Gmail account."
  echo "     Requires 2-Step Verification. Generate an App Password at:"
  echo "     myaccount.google.com/apppasswords  (select Mail → Other)"
  echo ""
  echo "  B) Google Workspace SMTP Relay  (production / client integration)"
  echo "     Host: smtp-relay.gmail.com — sends as your org domain."
  echo "     Requires a Workspace admin to enable SMTP relay in:"
  echo "     Admin Console → Apps → Google Workspace → Gmail → Routing → SMTP relay"
  echo ""
  echo "  C) Custom SMTP Provider"
  echo "     Use any relay host, username, and password supported by your provider."
  echo "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━"
  echo ""
  read -r -p "  Select SMTP option [A/B/C]: " _smtp_choice

  local _smtp_host
  case "$(to_lower "${_smtp_choice:-}")" in
    a)
      _smtp_host="smtp.gmail.com"
      echo ""
      echo "  Gmail App Password selected."
      echo "  If you haven't generated an App Password yet, go to:"
      echo "    myaccount.google.com/apppasswords"
      echo "  and create one for Mail → Other (name it 'alerting-cf')."
      ;;
    b)
      _smtp_host="smtp-relay.gmail.com"
      echo ""
      echo "  Google Workspace SMTP Relay selected."
      echo "  Ensure your Workspace admin has enabled SMTP relay for your domain"
      echo "  and that the sender address belongs to your Workspace org."
      ;;
    c)
      _smtp_host="${SMTP_HOST:-}"
      echo ""
      echo "  Custom SMTP host selected."
      echo "  Enter the relay hostname exactly as required by your provider."
      ;;
    *)
      echo "  ERROR: Please enter A, B, or C." >&2
      return 1
      ;;
  esac

  echo ""
  read -r -p "  SMTP host [${_smtp_host:-smtp.example.com}]: " _smtp_host_input
  _smtp_host="${_smtp_host_input:-${_smtp_host:-smtp.example.com}}"
  if [[ -z "$_smtp_host" ]]; then
    echo "  ERROR: SMTP host is required." >&2
    return 1
  fi

  echo ""
  local _smtp_user _smtp_pass
  read -r -p "  Sender email address / SMTP user [${SMTP_USER:-}]: " _smtp_user
  _smtp_user="${_smtp_user:-${SMTP_USER:-}}"
  if [[ -z "$_smtp_user" ]]; then
    echo "  ERROR: Sender email is required." >&2
    return 1
  fi

  local _pass_label
  [[ "$(to_lower "${_smtp_choice:-}")" == "a" ]] && _pass_label="App Password" || _pass_label="password / credential"
  read -r -s -p "  SMTP ${_pass_label}: " _smtp_pass
  echo ""
  if [[ -z "$_smtp_pass" ]]; then
    echo "  ERROR: SMTP password is required." >&2
    return 1
  fi

  # Secret IDs — defaults already set at top of function; allow override.
  prompt_with_default "  Secret ID for SMTP host" "${ALERTING_SMTP_HOST_SECRET_ID:-$_default_host_id}" ALERTING_SMTP_HOST_SECRET_ID
  prompt_with_default "  Secret ID for SMTP user" "${ALERTING_SMTP_USER_SECRET_ID:-$_default_user_id}" ALERTING_SMTP_USER_SECRET_ID
  prompt_with_default "  Secret ID for SMTP password" "${ALERTING_SMTP_PASSWORD_SECRET_ID:-$_default_pass_id}" ALERTING_SMTP_PASSWORD_SECRET_ID

  # Helper: upsert a secret with the alerting-smtp label so it can be listed
  # and deleted separately from other project secrets in option 8, category 12.
  _upsert_alerting_secret() {
    local _sid="$1" _val="$2"
    if ! gcloud secrets describe "$_sid" --project="$_project" &>/dev/null; then
      echo "  Creating secret $_sid ..."
      gcloud secrets create "$_sid" \
        --project="$_project" \
        --replication-policy="automatic" \
        --labels="component=alerting-smtp" \
        --quiet
    else
      # Ensure label is present on pre-existing secrets.
      gcloud secrets update "$_sid" \
        --project="$_project" \
        --update-labels="component=alerting-smtp" \
        --quiet 2>/dev/null || true
    fi
    echo "  Adding secret version to $_sid ..."
    printf '%s' "$_val" | gcloud secrets versions add "$_sid" \
      --project="$_project" \
      --data-file=- \
      --quiet
    echo "  ✓ $_sid"
  }

  echo ""
  echo "  Creating/updating secrets in project $_project ..."
  _upsert_alerting_secret "$ALERTING_SMTP_HOST_SECRET_ID"     "$_smtp_host" || return 1
  _upsert_alerting_secret "$ALERTING_SMTP_USER_SECRET_ID"     "$_smtp_user" || return 1
  _upsert_alerting_secret "$ALERTING_SMTP_PASSWORD_SECRET_ID" "$_smtp_pass" || return 1

  echo ""
  echo "  SMTP secrets created (label: component=alerting-smtp). Secret IDs:"
  echo "    host:     $ALERTING_SMTP_HOST_SECRET_ID"
  echo "    user:     $ALERTING_SMTP_USER_SECRET_ID"
  echo "    password: $ALERTING_SMTP_PASSWORD_SECRET_ID"
}

# ---------------------------------------------------------------------------
# zip_alerting_source
# Zips alerting/src/ + alerting/requirements.txt into /tmp/alerting-src.zip
# and sets ALERTING_SOURCE_ZIP_PATH.
# ---------------------------------------------------------------------------
zip_alerting_source() {
  local _alert_src="$ROOT_DIR/alerting"
  local _zip_out="/tmp/alerting-src.zip"

  if [[ ! -d "$_alert_src/src" ]]; then
    echo "ERROR: alerting source directory not found at $_alert_src/src" >&2
    return 1
  fi

  echo "  Zipping alerting source ..."
  rm -f "$_zip_out"
  (
    cd "$_alert_src/src"
    zip -r "$_zip_out" . -x "*.pyc" -x "__pycache__/*" >/dev/null
  )
  # Include requirements.txt at zip root so Cloud Build can install it.
  if [[ -f "$_alert_src/requirements.txt" ]]; then
    (cd "$_alert_src" && zip -u "$_zip_out" requirements.txt >/dev/null)
  fi

  ALERTING_SOURCE_ZIP_PATH="$_zip_out"
  echo "  Alerting source zipped to: $ALERTING_SOURCE_ZIP_PATH"
}

# ---------------------------------------------------------------------------
# write_alerting_tfvars
# Writes terraform.alerting.auto.tfvars from the current globals.
# ---------------------------------------------------------------------------
write_alerting_tfvars() {
  echo "  Writing alerting tfvars: $ALERTING_TFVARS_FILE"
  cat > "$ALERTING_TFVARS_FILE" <<VARS
# Auto-generated by bootstrap script — do not edit manually.

deploy_control_plane = false
deploy_pipeline      = false
deploy_alerting      = true

project_id  = "$PROJECT_ID"
region      = "$REGION"
location    = "$LOCATION"

# Shared resources — created by control-plane workspace.
source_bucket_name              = "$SOURCE_BUCKET_NAME"
orchestrator_vpc_connector_name = "$ORCHESTRATOR_VPC_CONNECTOR_NAME"
sql_instance_name               = "$SQL_INSTANCE_NAME"
sql_db_name                     = "$SQL_DB_NAME"
sql_user_name                   = "$SQL_USER_NAME"
sql_user_password_secret_id     = "$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_user_password_secret_id")"

# Alerting CF config.
alerting_function_name          = "$ALERTING_FUNCTION_NAME"
alerting_source_zip_path        = "$ALERTING_SOURCE_ZIP_PATH"
alerting_source_object_name     = "artifacts/${ALERTING_FUNCTION_NAME}.zip"
alerting_from_email             = "$ALERTING_FROM_EMAIL"
alerting_smtp_host_secret_id    = "$ALERTING_SMTP_HOST_SECRET_ID"
alerting_smtp_user_secret_id    = "$ALERTING_SMTP_USER_SECRET_ID"
alerting_smtp_password_secret_id = "$ALERTING_SMTP_PASSWORD_SECRET_ID"
alerting_scheduler_cron         = "0 9 * * *"

terraform_deployer_member        = "$TF_MEMBER"
cloud_build_custom_sa_account_id = "$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "cloud_build_custom_sa_account_id" 2>/dev/null || echo "sa-streaming-control-build")"
alerting_scheduler_enabled        = false
alerting_scheduler_target_uri     = ""
VARS
}

# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# _populate_platform_config  project_id region instance db_name db_user db_password
# Reads Terraform outputs and upserts platform_config plus regional
# control_plane_runtime_config rows so runtime callers can resolve resource
# URLs and references without hardcoded environment variables.
# ---------------------------------------------------------------------------
_populate_platform_config() {
  local project_id="$1"
  local region="$2"
  local instance="$3"
  local db_name="$4"
  local db_user="$5"
  local db_password="$6"

  echo ""
  echo "=== Populating platform and regional runtime metadata ==="

  # Collect Terraform outputs (best-effort; null outputs are filtered below).
  local _streaming_cf_url _small_cf_url _composer_dag_bucket _composer_airflow_url _composer_env
  local _small_cf_urls_by_region _workspace_cf_urls_by_region
  local _streaming_sa _orchestrator_sa _source_bucket _bq_project
  local _streaming_df_sa _streaming_cf_rt_sa _streaming_template_path _control_plane_env_name _control_plane_env_id
  _streaming_cf_url="$(cd "$TF_DIR" && terraform output -raw function_http_url 2>/dev/null || true)"
  _small_cf_url="$(cd "$TF_DIR" && terraform output -raw small_extractor_cf_url 2>/dev/null || true)"
  _small_cf_urls_by_region="$(cd "$TF_DIR" && terraform output -json batch_small_extractor_urls_by_region 2>/dev/null || printf '{}')"
  _workspace_cf_urls_by_region="$(cd "$TF_DIR" && terraform output -json batch_workspace_extractor_urls_by_region 2>/dev/null || printf '{}')"
  _composer_dag_bucket="$(cd "$TF_DIR" && terraform output -raw composer_dags_bucket 2>/dev/null || true)"
  _composer_airflow_url="$(cd "$TF_DIR" && terraform output -raw composer_airflow_url 2>/dev/null || true)"
  _composer_env="$(cd "$TF_DIR" && terraform output -raw composer_environment_name 2>/dev/null || true)"
  _streaming_sa="$(cd "$TF_DIR" && terraform output -raw streaming_cf_runtime_sa_email 2>/dev/null || true)"
  _orchestrator_sa="$(cd "$TF_DIR" && terraform output -raw orchestrator_runtime_sa_email 2>/dev/null || true)"
  _source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" 2>/dev/null || true)"
  _bq_project="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" 2>/dev/null || printf '%s' "$project_id")"
  # New Dataflow SAs — read after Dataflow SA resources are deployed.
  _streaming_df_sa="$(cd "$TF_DIR" && terraform output -raw streaming_dataflow_sa_email 2>/dev/null || true)"
  _streaming_cf_rt_sa="$(cd "$TF_DIR" && terraform output -raw streaming_cf_runtime_sa_email 2>/dev/null || true)"
  _streaming_template_path="${STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH:-$(manifest_platform_config_value "$project_id" "${CONTROL_PLANE_ENV_NAME:-dev}" "streaming_dataflow_flex_template_gcs_path" || true)}"
  _control_plane_env_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "control_plane_env_name" 2>/dev/null || true)"
  _control_plane_env_name="${_control_plane_env_name:-dev}"
  _control_plane_env_id="$(compute_control_plane_env_id "$project_id" "$_control_plane_env_name")"

  # Build a SQL script that upserts each non-empty value.
  local _sql=""
  _sql_upsert() {
    local key="$1" value="$2" type="$3" desc="$4"
    [[ -z "$value" || "$value" == "null" ]] && return
    # Escape single quotes in value (double them for SQL literal safety)
    local escaped_value="${value//\'/\'\'}"
    _sql+="
INSERT INTO platform_config (config_key, config_value, config_type, description, updated_at)
VALUES ('${key}', '${escaped_value}', '${type}', '${desc}', NOW())
ON CONFLICT (config_key) DO UPDATE
  SET config_value = EXCLUDED.config_value,
      updated_at   = NOW();"
  }

  _sql_upsert "streaming_cf_url"              "$_streaming_cf_url"     "url"         "Main streaming Cloud Function URL"
  _sql_upsert "small_extractor_cf_url"        "$_small_cf_url"         "url"         "Small-table extractor Cloud Function URL"
  _sql_upsert "composer_dags_bucket"          "$_composer_dag_bucket"  "resource_id" "Cloud Composer DAGs GCS bucket prefix"
  _sql_upsert "composer_airflow_url"          "$_composer_airflow_url" "url"         "Cloud Composer Airflow web server URL"
  _sql_upsert "composer_env_name"             "$_composer_env"         "resource_id" "Cloud Composer environment name"
  _sql_upsert "streaming_exec_sa_email"       "$_streaming_sa"         "email"       "Shared streaming CF runtime service account (sa-streaming-cf-rt)"
  _sql_upsert "control_plane_api_sa_email"    "$_orchestrator_sa"      "email"       "Control plane API (FastAPI backend) service account"
  _sql_upsert "cf_source_bucket"              "$_source_bucket"        "resource_id" "GCS bucket for CF source ZIPs and JDBC JARs"
  _sql_upsert "dataflow_staging_bucket"       "$_source_bucket"        "resource_id" "GCS bucket for Dataflow staging (same as cf_source_bucket)"
  _sql_upsert "target_project"               "$_bq_project"           "resource_id" "Default BigQuery target project ID"
  _sql_upsert "bq_dq_dataset"               "DataQuality"             "resource_id" "BigQuery dataset for DQ stored procedures"
  _sql_upsert "control_plane_env_name"        "$_control_plane_env_name" "metadata"    "Control-plane environment name"
  _sql_upsert "control_plane_env_id"          "$_control_plane_env_id"   "uuid"        "Deterministic environment UUID for control-plane scope"
  # Streaming Dataflow shared SA — populated after streaming Dataflow SA resources deploy.
  _sql_upsert "streaming_dataflow_sa_email"   "$_streaming_df_sa"      "email"       "Shared streaming Dataflow relay worker SA (sa-streaming-df-relay)"
  _sql_upsert "streaming_cf_runtime_sa_email" "$_streaming_cf_rt_sa"   "email"       "Shared streaming CF runtime SA (sa-streaming-cf-rt)"
  _sql_upsert "streaming_dataflow_flex_template_gcs_path" "$_streaming_template_path" "resource_id" "Streaming Dataflow Flex Template metadata path used for per-pipeline Dataflow jobs"

  local _regional_runtime_sql
  _regional_runtime_sql="$(
    python3 - "$_control_plane_env_id" "$_small_cf_urls_by_region" "$_workspace_cf_urls_by_region" <<'PY'
import json
import sys

env_id, small_raw, workspace_raw = sys.argv[1:4]

def load(raw):
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}
    return value if isinstance(value, dict) else {}

def quote(value):
    return str(value).replace("'", "''")

entries = {}
for region, url in load(small_raw).items():
    if region and url:
        entries[f"small_extractor_cf_url.{region}"] = (
            str(url),
            f"Small-table extractor URL in destination region {region}",
        )
for region, url in load(workspace_raw).items():
    if region and url:
        entries[f"workspace_extractor_url.{region}"] = (
            str(url),
            f"Google Workspace extractor URL in destination region {region}",
        )

for key, (value, description) in sorted(entries.items()):
    print(
        "INSERT INTO control_plane_runtime_config "
        "(env_id, config_key, config_value, description, created_at, updated_at, created_by) "
        f"VALUES ('{quote(env_id)}'::uuid, '{quote(key)}', '{quote(value)}', "
        f"'{quote(description)}', NOW(), NOW(), 'bootstrap-script') "
        "ON CONFLICT (env_id, config_key) DO UPDATE SET "
        "config_value = EXCLUDED.config_value, "
        "description = EXCLUDED.description, updated_at = NOW();"
    )
PY
  )"
  [[ -n "$_regional_runtime_sql" ]] && _sql+=$'\n'"$_regional_runtime_sql"

  if [[ -z "$_sql" ]]; then
    echo "  No Terraform outputs available yet — skipping metadata update."
    return 0
  fi

  run_sql_via_proxy \
    "$project_id" "$region" "$instance" \
    "$db_name" "$db_user" "$db_password" \
    "$_sql" \
    && echo "  Platform and regional runtime metadata updated." \
    || echo "  WARNING: failed to update platform/runtime metadata (non-fatal)." >&2
}

# ---------------------------------------------------------------------------
# apply_alerting_workspace
# Zips source, writes tfvars, then applies the alerting TF workspace.
# ---------------------------------------------------------------------------
apply_alerting_workspace() {
  local _alerting_url _scheduler_uri

  zip_alerting_source || return 1
  write_alerting_tfvars

  echo ""
  echo "=== Applying alerting workspace (phase 1: function) ==="
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$ALERTING_WORKSPACE"
    terraform apply -auto-approve \
      -var-file="$(basename "$ALERTING_TFVARS_FILE")"
  )
  refresh_control_plane_manifest_from_console "${BOOTSTRAP_MANIFEST_JOB_NAME:-bootstrap-alerting}" || true

  _alerting_url="$(cd "$TF_DIR" && terraform output -raw alerting_cf_url 2>/dev/null || true)"
  _scheduler_uri="$_alerting_url"
  if [[ -z "$_scheduler_uri" ]]; then
    echo "WARNING: alerting function URL could not be resolved after phase 1; skipping scheduler creation." >&2
  else
    upsert_tfvars_bool "$ALERTING_TFVARS_FILE" "alerting_scheduler_enabled" "true"
    upsert_tfvars_string "$ALERTING_TFVARS_FILE" "alerting_scheduler_target_uri" "$_scheduler_uri"

    echo ""
    echo "=== Applying alerting workspace (phase 2: scheduler) ==="
    (
      cd "$TF_DIR"
      terraform init >/dev/null
      select_workspace "$ALERTING_WORKSPACE"
      terraform apply -auto-approve \
        -var-file="$(basename "$ALERTING_TFVARS_FILE")"
    )
    refresh_control_plane_manifest_from_console "${BOOTSTRAP_MANIFEST_JOB_NAME:-bootstrap-alerting}" || true
  fi

  echo ""
  echo "=== Alerting CF deployed ==="
  if [[ -n "$_alerting_url" ]]; then
    echo "  Alerting CF URL: $_alerting_url"
    refresh_api_gateway_backend_url \
      "alerting function" \
      "alerting_function_name" \
      "$ALERTING_FUNCTION_NAME" \
      "api_gateway_alerting_cf_url" \
      "$_alerting_url" || echo "  WARNING: API Gateway alerting route update failed (non-fatal)." >&2
  fi
}

# ---------------------------------------------------------------------------
# deploy_alerting_only
# Option 9 — prompts for alerting config then deploys the alerting workspace.
# ---------------------------------------------------------------------------
deploy_alerting_only() {
  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-9"
  # Load shared config from control-plane tfvars if available.
  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    PROJECT_ID="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
    REGION="$(tfvars_read_value    "$CONTROL_PLANE_TFVARS_FILE" "region")"
    LOCATION="$(tfvars_read_value  "$CONTROL_PLANE_TFVARS_FILE" "location")"
    PROJECT_PREFIX="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix")"
    SQL_INSTANCE_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "sql_instance_name")"
    SQL_DB_NAME="$(tfvars_read_value      "$CONTROL_PLANE_TFVARS_FILE" "sql_db_name")"
    SQL_USER_NAME="$(tfvars_read_value    "$CONTROL_PLANE_TFVARS_FILE" "sql_user_name")"
    ORCHESTRATOR_VPC_CONNECTOR_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_vpc_connector_name")"
    TF_SA_EMAIL="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member")"
    TF_SA_EMAIL="${TF_SA_EMAIL#serviceAccount:}"
    TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  fi

  # Allow override from existing alerting tfvars.
  if [[ -f "$ALERTING_TFVARS_FILE" ]]; then
    ALERTING_FUNCTION_NAME="$(tfvars_read_value  "$ALERTING_TFVARS_FILE" "alerting_function_name")"
    ALERTING_FROM_EMAIL="$(tfvars_read_value      "$ALERTING_TFVARS_FILE" "alerting_from_email")"
    ALERTING_SMTP_HOST_SECRET_ID="$(tfvars_read_value     "$ALERTING_TFVARS_FILE" "alerting_smtp_host_secret_id")"
    ALERTING_SMTP_USER_SECRET_ID="$(tfvars_read_value     "$ALERTING_TFVARS_FILE" "alerting_smtp_user_secret_id")"
    ALERTING_SMTP_PASSWORD_SECRET_ID="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_password_secret_id")"
  fi

  prompt_with_default "GCP project_id" "${PROJECT_ID:-}" PROJECT_ID
  prompt_with_default "Region"         "${REGION:-asia-south1}" REGION
  prompt_with_default "Location"       "${LOCATION:-$REGION}" LOCATION

  # Resolve source bucket name — the GCS bucket where CF source zips are stored.
  # Try: control-plane tfvars → gcloud autodetect → prompt.
  if [[ -z "$SOURCE_BUCKET_NAME" ]]; then
    SOURCE_BUCKET_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" 2>/dev/null || true)"
  fi
  if [[ -z "$SOURCE_BUCKET_NAME" && -n "$PROJECT_ID" ]]; then
    # Look for a GCS bucket whose name contains the project id (common naming convention).
    local _detected_bucket
    _detected_bucket="$(gcloud storage buckets list \
      --project="$PROJECT_ID" \
      --format="value(name)" 2>/dev/null \
      | grep -v "^${PROJECT_ID}_cloudbuild$" \
      | head -1 || true)"
    [[ -n "$_detected_bucket" ]] && SOURCE_BUCKET_NAME="$_detected_bucket"
  fi
  echo ""
  prompt_with_default "  GCS source bucket name (stores CF zip)" "${SOURCE_BUCKET_NAME:-}" SOURCE_BUCKET_NAME
  if [[ -z "$SOURCE_BUCKET_NAME" ]]; then
    echo "  ERROR: source bucket name is required." >&2
    return 1
  fi

  # Collect alerting config — skip the enable y/N, user is here to deploy.
  ALERTING_ENABLED="true"

  local _default_fn_name
  _default_fn_name="alerting-fn-${PROJECT_PREFIX:-streaming}"
  prompt_with_default "  Alerting CF name" "${ALERTING_FUNCTION_NAME:-$_default_fn_name}" ALERTING_FUNCTION_NAME

  echo ""
  echo "  From email address (the 'From' address on outbound alert emails)."
  read -r -p "  From email [${ALERTING_FROM_EMAIL:-noreply@company.com}]: " _ans_from
  ALERTING_FROM_EMAIL="${_ans_from:-${ALERTING_FROM_EMAIL:-noreply@company.com}}"

  # SMTP secrets: offer to create them or enter existing secret IDs.
  echo ""
  echo "  SMTP credentials are stored in Secret Manager."
  local _has_secrets="false"
  if [[ -n "$ALERTING_SMTP_HOST_SECRET_ID" && -n "$ALERTING_SMTP_USER_SECRET_ID" && -n "$ALERTING_SMTP_PASSWORD_SECRET_ID" ]]; then
    echo "  Existing secret IDs found:"
    echo "    host:     $ALERTING_SMTP_HOST_SECRET_ID"
    echo "    user:     $ALERTING_SMTP_USER_SECRET_ID"
    echo "    password: $ALERTING_SMTP_PASSWORD_SECRET_ID"
    _has_secrets="true"
  fi
  read -r -p "  Create/update SMTP secrets in Secret Manager now? (y/N): " _ans_setup_smtp
  if [[ "$(to_lower "${_ans_setup_smtp:-}")" == "y" ]]; then
    setup_alerting_smtp_secrets || return 1
  else
    echo ""
    echo "  Enter existing Secret Manager secret IDs (leave blank to keep current)."
    echo ""
    echo "  SMTP host — Secret Manager secret ID"
    echo "  (Secret containing the SMTP relay hostname, e.g. smtp-relay.gmail.com.)"
    read -r -p "  Secret ID [${ALERTING_SMTP_HOST_SECRET_ID:-}]: " _ans_host
    ALERTING_SMTP_HOST_SECRET_ID="${_ans_host:-$ALERTING_SMTP_HOST_SECRET_ID}"

    echo ""
    echo "  SMTP user — Secret Manager secret ID"
    echo "  (Secret containing the SMTP auth username / sender address.)"
    read -r -p "  Secret ID [${ALERTING_SMTP_USER_SECRET_ID:-}]: " _ans_user
    ALERTING_SMTP_USER_SECRET_ID="${_ans_user:-$ALERTING_SMTP_USER_SECRET_ID}"

    echo ""
    echo "  SMTP password — Secret Manager secret ID"
    echo "  (Secret containing the SMTP auth password or app password.)"
    read -r -p "  Secret ID [${ALERTING_SMTP_PASSWORD_SECRET_ID:-}]: " _ans_pass
    ALERTING_SMTP_PASSWORD_SECRET_ID="${_ans_pass:-$ALERTING_SMTP_PASSWORD_SECRET_ID}"
  fi

  apply_alerting_workspace
}

bootstrap_managed_bastion_network_only() {
  local bastion_action_choice
  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-13"

  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    PROJECT_ID="${PROJECT_ID:-$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" 2>/dev/null || true)}"
    REGION="${REGION:-$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region" 2>/dev/null || true)}"
    LOCATION="${LOCATION:-$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location" 2>/dev/null || true)}"
    CONTROL_PLANE_ENV_NAME="${CONTROL_PLANE_ENV_NAME:-$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "control_plane_env_name" 2>/dev/null || true)}"
  fi

  echo ""
  echo "=== Shared Managed Bastion Network Setup ==="
  prompt_with_default "GCP project_id" "${PROJECT_ID:-}" PROJECT_ID
  prompt_with_default "Region" "${REGION:-asia-south1}" REGION
  prompt_with_default "Location" "${LOCATION:-$REGION}" LOCATION
  prompt_with_default "Control-plane environment name" "${CONTROL_PLANE_ENV_NAME:-dev}" CONTROL_PLANE_ENV_NAME
  CONTROL_PLANE_ENV_NAME="$(to_lower "$CONTROL_PLANE_ENV_NAME")"

  case "$CONTROL_PLANE_ENV_NAME" in
    dev|stg|prod) ;;
    *)
      echo "  ERROR: control-plane environment name must be one of: dev, stg, prod." >&2
      return 1
      ;;
  esac

  echo ""
  echo "Choose bastion configuration mode:"
  echo "  1) Create or reuse AWS bastion subnet/security group and save the resolved defaults"
  echo "  2) Edit and save bastion defaults only (no AWS calls)"
  read -r -p "Choice [1/2, default 1]: " bastion_action_choice
  bastion_action_choice="${bastion_action_choice:-1}"

  case "$bastion_action_choice" in
    1)
      BOOTSTRAP_MANAGED_BASTION_NETWORK="true"
      prompt_managed_bastion_network_defaults required || return 1
      ensure_managed_bastion_network_defaults || return 1
      ;;
    2)
      BOOTSTRAP_MANAGED_BASTION_NETWORK="false"
      prompt_managed_bastion_network_defaults required || return 1
      ;;
    *)
      echo "  ERROR: choose 1 or 2." >&2
      return 1
      ;;
  esac

  update_managed_bastion_defaults_in_tfvars "$CONTROL_PLANE_TFVARS_FILE"

  echo "Managed bastion defaults written to $CONTROL_PLANE_TFVARS_FILE"
}

view_and_purge_project_resources() {
  local project_id region

  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
    region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  fi
  prompt_with_default "GCP project_id" "${project_id:-}" project_id
  prompt_with_default "Region" "${region:-asia-south1}" region

  echo ""
  echo "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"
  echo "  WARNING: USE WITH EXTREME CAUTION"
  echo ""
  echo "  Project : $project_id"
  echo ""
  echo "  Deletions are permanent and may affect services used by"
  echo "  other team members. Coordinate before proceeding."
  echo "  IAM users and the default VPC will NOT be touched."
  echo "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!"
  echo ""
  read -r -p "Acknowledge and proceed? (yes/N): " _ack
  if [[ "$(to_lower "$_ack")" != "yes" ]]; then
    echo "Cancelled."
    return 0
  fi

  # ── Category selection menu ─────────────────────────────────────────────────
  echo ""
  echo "Select categories to review and delete."
  echo "Enter numbers separated by commas, or 'all' for everything."
  echo ""
  echo "   1) Cloud Run services  (CF Gen2-backed services are detected and deleted"
  echo "                          via the Functions API automatically)"
  echo "   2) Cloud Scheduler jobs"
  echo "      • Shows schedule, timezone, state, and HTTP/Pub/Sub target before selection."
  echo "   3) Dataflow jobs"
  echo "      • Shows job name, id, type, state, and create time. Active jobs are cancelled."
  echo "   4) Pub/Sub topics and subscriptions"
  echo "      • Shows topic labels/KMS/regions and subscription topic/ack/retention."
  echo "        Relay topics are marked when the name contains 'relay'."
  echo "   5) Cloud Functions     (Gen1 and Gen2 listed separately; Gen2 deleted"
  echo "                          with --gen2 flag)"
  echo "   6) VPC connectors"
  echo "   7) Cloud SQL instances"
  echo "   8) Secret Manager secrets  (excludes alerting SMTP)"
  echo "   9) Service accounts"
  echo "  10) Stale IAM bindings (deleted service accounts)"
  echo "  11) Artifact Registry repositories"
  echo "  12) Cloud Storage buckets"
  echo "  13) Networking (VPC / subnets / firewall / peerings)"
  echo "  14) Alerting SMTP secrets   (component=alerting-smtp label)"
  echo "  15) Cloud Composer environments"
  echo "  16) API Gateway (gateway + API config + API resource)"
  echo "      • Prompts separately for API Gateway region."
  echo ""
  read -r -p "Categories [e.g. 1,3,5 or all]: " _selection

  # Build a space-separated string of selected indices.
  # Avoids declare -A which requires bash 4+ (macOS ships bash 3.2).
  local _selected=""
  _sel_has() { echo " $_selected " | grep -q " $1 "; }

  if [[ "$(to_lower "$_selection")" == "all" ]]; then
    _selected="1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16"
  else
    local _rest="${_selection},"
    while [[ -n "$_rest" ]]; do
      _tok="${_rest%%,*}"
      _rest="${_rest#*,}"
      _tok="$(printf '%s' "$_tok" | tr -d ' ')"
      [[ "$_tok" =~ ^[0-9]+$ ]] && _selected="$_selected $_tok"
    done
  fi

  if [[ -z "$(echo "$_selected" | tr -d ' ')" ]]; then
    echo "No categories selected. Exiting."
    return 0
  fi

  echo ""
  echo "Each selected category will show a numbered resource list before deletion."
  echo ""

  # Run only the selected categories, in safe deletion order.
  _sel_has 1  && _purge_category_cloud_run             "$project_id"
  _sel_has 2  && _purge_category_scheduler             "$project_id" "$region"
  _sel_has 3  && _purge_category_dataflow_jobs         "$project_id" "$region"
  _sel_has 4  && _purge_category_pubsub                "$project_id"
  _sel_has 5  && _purge_category_functions             "$project_id"
  _sel_has 6  && _purge_category_vpc_connectors        "$project_id" "$region"
  _sel_has 7  && _purge_category_sql                   "$project_id"
  _sel_has 8  && _purge_category_secrets               "$project_id"
  _sel_has 9  && _purge_category_service_accounts      "$project_id"
  _sel_has 10 && _purge_category_stale_iam_bindings    "$project_id"
  _sel_has 11 && _purge_category_artifact_registry     "$project_id"
  _sel_has 12 && _purge_category_gcs                   "$project_id"
  _sel_has 13 && _purge_category_networking            "$project_id"
  _sel_has 14 && _purge_category_alerting_smtp_secrets "$project_id"
  _sel_has 15 && _purge_category_composer_environments "$project_id" "$region"
  _sel_has 16 && _purge_category_api_gateway           "$project_id" "$region"

  echo ""
  echo "=== Done. ==="
}

# ---------------------------------------------------------------------------
# _purge_category_composer_environments  project_id  region
# Option 8 category 13 — list and optionally delete Cloud Composer environments.
# ---------------------------------------------------------------------------
_purge_category_composer_environments() {
  local project_id="$1"
  local region="$2"

  echo ""
  echo "--- Category 13: Cloud Composer environments ---"

  local envs _envs_status=0
  envs="$(gcloud composer environments list \
    --locations="$region" \
    --project="$project_id" \
    --format='value(name)' \
    --quiet </dev/null 2>/dev/null)" || _envs_status=$?

  if [[ $_envs_status -ne 0 ]]; then
    echo "  WARNING: unable to query Composer environments. Check gcloud auth/components and rerun." >&2
    return 0
  fi

  if [[ -z "$envs" ]]; then
    echo "  No Composer environments found in $region."
    return 0
  fi

  echo "  Found Composer environments:"
  while IFS= read -r env_name; do
    echo "    • $env_name"
  done <<< "$envs"

  read -r -p "  Delete ALL listed Composer environments? (y/N): " _confirm_composer
  if [[ "$(to_lower "${_confirm_composer}")" != "y" ]]; then
    echo "  Skipped."
    return 0
  fi

  while IFS= read -r env_name; do
    echo "  Deleting $env_name ..."
    gcloud composer environments delete "$env_name" \
      --location="$region" \
      --project="$project_id" \
      --quiet </dev/null || echo "  WARNING: failed to delete $env_name" >&2
  done <<< "$envs"

  # Clear Composer-related platform_config rows if DB is reachable.
  if [[ -n "${SQL_INSTANCE_NAME:-}" && -n "${SQL_USER_PASSWORD:-}" ]]; then
    local _sql="DELETE FROM platform_config WHERE config_key IN ('composer_env_name','composer_dags_bucket','composer_airflow_url');"
    run_sql_via_proxy "$project_id" "$region" "$SQL_INSTANCE_NAME" \
      "$SQL_DB_NAME" "$SQL_USER_NAME" "$SQL_USER_PASSWORD" "$_sql" \
      && echo "  Cleared composer_env_name, composer_dags_bucket, and composer_airflow_url from platform_config." \
      || echo "  WARNING: could not clear platform_config rows (non-fatal)." >&2
  fi
}

# ---------------------------------------------------------------------------
# _purge_category_api_gateway  project_id  backend_region
# Option 8 category 16 — list and optionally delete GCP Cloud API Gateway
# resources (gateway, API config, API).  Also clears api_gateway_url from
# platform_config.
# ---------------------------------------------------------------------------
_purge_category_api_gateway() {
  local project_id="$1"
  local backend_region="$2"
  local default_api_gateway_region api_gateway_region

  echo ""
  echo "--- Category 16: API Gateway ---"
  echo "  API Gateway may be deployed in a different region than backend services."
  if [[ -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    default_api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" 2>/dev/null || true)"
  fi
  prompt_with_default "  API Gateway region" "${default_api_gateway_region:-asia-northeast1}" api_gateway_region

  local gateways _gateways_status=0 _gateways_err="" _gateways_err_file=""
  _gateways_err_file="$(mktemp)"
  gateways="$(gcloud api-gateway gateways list \
    --location="$api_gateway_region" \
    --project="$project_id" \
    --format='value(name)' \
    --quiet </dev/null 2>"$_gateways_err_file")" || _gateways_status=$?
  _gateways_err="$(cat "$_gateways_err_file" 2>/dev/null || true)"
  rm -f "$_gateways_err_file"

  if [[ $_gateways_status -ne 0 ]]; then
    if [[ "$_gateways_err" == *"Location ${api_gateway_region} is not found or access is unauthorized."* ]]; then
      echo "  Skipping API Gateway cleanup in ${api_gateway_region}: region unsupported or caller lacks access."
      return 0
    fi
    echo "  WARNING: unable to query API Gateway gateways." >&2
    if [[ -n "$_gateways_err" ]]; then
      echo "           gcloud said: $_gateways_err" >&2
    else
      echo "           Check gcloud auth, API Gateway support in your gcloud install, and whether the API is enabled." >&2
    fi
    return 0
  fi

  if [[ -z "$gateways" ]]; then
    echo "  No API Gateway gateways found in $api_gateway_region."
    return 0
  fi

  echo "  Found API Gateway gateways in $api_gateway_region:"
  while IFS= read -r gw; do
    echo "    • $gw"
  done <<< "$gateways"

  read -r -p "  Delete ALL listed API Gateway resources? (y/N): " _confirm_gw
  if [[ "$(to_lower "${_confirm_gw}")" != "y" ]]; then
    echo "  Skipped."
    return 0
  fi

  while IFS= read -r gw_full; do
    local gw_id
    gw_id="$(basename "$gw_full")"
    echo "  Deleting gateway $gw_id ..."
    gcloud api-gateway gateways delete "$gw_id" \
      --location="$api_gateway_region" \
      --project="$project_id" \
      --quiet </dev/null 2>/dev/null || echo "  WARNING: failed to delete gateway $gw_id" >&2
  done <<< "$gateways"

  # Also delete API configs and APIs (best-effort; configs must go before APIs).
  local apis _apis_status=0 _apis_err="" _apis_err_file=""
  _apis_err_file="$(mktemp)"
  apis="$(gcloud api-gateway apis list \
    --project="$project_id" \
    --format='value(name)' \
    --quiet </dev/null 2>"$_apis_err_file")" || _apis_status=$?
  _apis_err="$(cat "$_apis_err_file" 2>/dev/null || true)"
  rm -f "$_apis_err_file"
  if [[ $_apis_status -ne 0 ]]; then
    echo "  WARNING: unable to query API Gateway APIs. Some API Gateway resources may remain." >&2
    [[ -n "$_apis_err" ]] && echo "           gcloud said: $_apis_err" >&2
    return 0
  fi
  while IFS= read -r api_full; do
    [[ -z "$api_full" ]] && continue
    local api_id
    api_id="$(basename "$api_full")"
    # Delete all configs for this API first.
    local configs _configs_status=0 _configs_err="" _configs_err_file=""
    _configs_err_file="$(mktemp)"
    configs="$(gcloud api-gateway api-configs list \
      --api="$api_id" \
      --project="$project_id" \
      --format='value(name)' \
      --quiet </dev/null 2>"$_configs_err_file")" || _configs_status=$?
    _configs_err="$(cat "$_configs_err_file" 2>/dev/null || true)"
    rm -f "$_configs_err_file"
    if [[ $_configs_status -ne 0 ]]; then
      echo "  WARNING: unable to query API configs for $api_id; skipping." >&2
      [[ -n "$_configs_err" ]] && echo "           gcloud said: $_configs_err" >&2
      continue
    fi
    while IFS= read -r cfg_full; do
      [[ -z "$cfg_full" ]] && continue
      local cfg_id
      cfg_id="$(basename "$cfg_full")"
      echo "  Deleting API config $cfg_id ..."
      gcloud api-gateway api-configs delete "$cfg_id" \
        --api="$api_id" \
        --project="$project_id" \
        --quiet </dev/null 2>/dev/null || echo "  WARNING: failed to delete config $cfg_id" >&2
    done <<< "$configs"
    echo "  Deleting API $api_id ..."
    gcloud api-gateway apis delete "$api_id" \
      --project="$project_id" \
      --quiet </dev/null 2>/dev/null || echo "  WARNING: failed to delete API $api_id" >&2
  done <<< "$apis"

  # Clear api_gateway_url from platform_config.
  if [[ -n "${SQL_INSTANCE_NAME:-}" && -n "${SQL_USER_PASSWORD:-}" ]]; then
    local _sql="DELETE FROM platform_config WHERE config_key = 'api_gateway_url';"
    run_sql_via_proxy "$project_id" "$backend_region" "$SQL_INSTANCE_NAME" \
      "$SQL_DB_NAME" "$SQL_USER_NAME" "$SQL_USER_PASSWORD" "$_sql" \
      && echo "  Cleared api_gateway_url from platform_config." \
      || echo "  WARNING: could not clear platform_config row (non-fatal)." >&2
  fi
}

# ---------------------------------------------------------------------------
# redeploy_streaming_functions
# Option 10 — redeploys the shared streaming Cloud Function through Terraform
# and ensures API Gateway has the /streaming/poll backend route. Uses targeted
# applies only; it does not destroy or broadly reconcile unrelated resources.
# ---------------------------------------------------------------------------
redeploy_streaming_functions() {
  local project_id region location api_gateway_region function_name source_bucket source_object source_zip tf_member
  local pipeline_prefix orchestrator_service_name frontend_service_name confirm_redeploy
  local function_url api_gateway_url deploy_alerting_flag deploy_small_extractor_flag
  local previous_gateway_streaming_cf_url previous_shared_streaming_cf_url
  local alerting_function_name small_extractor_function_name alerting_cf_url small_extractor_cf_url
  local tf_targets=()
  local required_apis=(
    apigateway.googleapis.com
    artifactregistry.googleapis.com
    cloudbuild.googleapis.com
    cloudfunctions.googleapis.com
    logging.googleapis.com
    run.googleapis.com
    secretmanager.googleapis.com
    sqladmin.googleapis.com
    vpcaccess.googleapis.com
  )

  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-10-streaming-cf-gateway"

  if [[ ! -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    echo "ERROR: $CONTROL_PLANE_TFVARS_FILE not found."
    echo "Run option 1 first to create the control-plane tfvars file."
    return 1
  fi

  project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
  api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region")"
  function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "function_name")"
  source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name")"
  source_object="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_object_name")"
  source_zip="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_zip_path")"
  tf_member="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member")"
  pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix")"
  orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"
  deploy_alerting_flag="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting")"
  deploy_small_extractor_flag="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor")"
  previous_gateway_streaming_cf_url="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_streaming_cf_url")"
  previous_shared_streaming_cf_url="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "shared_streaming_cf_url")"
  alerting_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_function_name")"
  small_extractor_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name")"

  prompt_with_default "Project ID" "${project_id:-}" project_id
  prompt_with_default "Backend region" "${region:-asia-south1}" region
  prompt_with_default "Backend location" "${location:-$region}" location
  echo "  API Gateway supported regions include: asia-northeast1, australia-southeast1, europe-west1, europe-west2, us-east1, us-east4, us-central1, us-west2, us-west3, us-west4"
  prompt_with_default "API Gateway region" "${api_gateway_region:-asia-northeast1}" api_gateway_region
  prompt_with_default "Streaming Cloud Function name" "${function_name:-streaming-event-platform-fn}" function_name
  prompt_with_default "GCS source bucket name" "${source_bucket:-}" source_bucket
  prompt_with_default "Streaming source object path" "${source_object:-artifacts/${function_name}.zip}" source_object
  source_zip="${source_zip:-../streaming/export/code.zip}"
  tf_member="${tf_member:-serviceAccount:${TF_SA_EMAIL}}"

  if [[ -z "$project_id" || -z "$region" || -z "$location" || -z "$api_gateway_region" || -z "$function_name" || -z "$source_bucket" ]]; then
    echo "ERROR: project, backend region/location, API Gateway region, function name, and source bucket are required." >&2
    return 1
  fi

  echo ""
  echo "=== Shared streaming Cloud Function + API Gateway redeploy ==="
  echo "  Project       : $project_id"
  echo "  Backend region: $region"
  echo "  Function      : $function_name"
  echo "  Source object : gs://$source_bucket/$source_object"
  echo "  Gateway region: $api_gateway_region"
  echo ""
  echo "This uses Terraform targets for the streaming CF, its source object/IAM, and API Gateway only."
  echo "Pipeline schedulers and pipeline-specific resources are not targeted."
  read -r -p "Package/redeploy the shared streaming function and ensure API Gateway route? (Y/n): " confirm_redeploy
  if [[ -n "$confirm_redeploy" && "$(to_lower "$confirm_redeploy")" != "y" ]]; then
    echo "No changes made."
    return 0
  fi

  PROJECT_ID="$project_id"
  REGION="$region"
  LOCATION="$location"
  API_GATEWAY_REGION="$api_gateway_region"
  PIPELINE_PREFIX="${pipeline_prefix:-$(build_pipeline_prefix "$(build_project_prefix "$PROJECT_ID")")}"
  ORCHESTRATOR_SERVICE_NAME="${orchestrator_service_name:-$ORCHESTRATOR_SERVICE_NAME}"
  FRONTEND_SERVICE_NAME="${frontend_service_name:-$FRONTEND_SERVICE_NAME}"
  TF_MEMBER="$tf_member"

  enable_required_apis "$project_id" "${required_apis[@]}" || return 1
  zip_streaming_source || return 1

  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "project_id" "\"$project_id\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "region" "\"$region\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "location" "\"$location\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" "\"$api_gateway_region\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member" "\"$tf_member\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_control_plane" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_pipeline" "false"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_streaming_function" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "use_shared_streaming_function" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_api_gateway" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "function_name" "\"$function_name\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" "\"$source_bucket\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "source_object_name" "\"$source_object\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "source_zip_path" "\"$source_zip\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_streaming_cf_url" "\"\""

  if [[ "$deploy_alerting_flag" != "true" ]] && control_plane_state_has_resource "google_cloudfunctions2_function.alerting_fn[0]"; then
    echo "Preserving Terraform-managed alerting Cloud Function during option 10 apply."
    deploy_alerting_flag="true"
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting" "true"
  fi

  if [[ "$deploy_small_extractor_flag" != "true" ]] && control_plane_state_has_resource "google_cloudfunctions2_function.small_extractor[0]"; then
    echo "Preserving Terraform-managed small-extractor Cloud Function during option 10 apply."
    deploy_small_extractor_flag="true"
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor" "true"
  fi

  if [[ "$deploy_alerting_flag" == "true" && -z "$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_alerting_cf_url")" ]]; then
    alerting_function_name="${alerting_function_name:-streaming-alerting-fn}"
    alerting_cf_url="$(gcloud functions describe "$alerting_function_name" --gen2 --region="$region" --project="$project_id" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
    if [[ -n "$alerting_cf_url" ]]; then
      upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_alerting_cf_url" "\"$alerting_cf_url\""
    fi
  fi

  if [[ "$deploy_small_extractor_flag" == "true" && -z "$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_small_extractor_cf_url")" ]]; then
    small_extractor_function_name="${small_extractor_function_name:-batch-small-extractor}"
    small_extractor_cf_url="$(gcloud functions describe "$small_extractor_function_name" --gen2 --region="$region" --project="$project_id" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
    if [[ -n "$small_extractor_cf_url" ]]; then
      upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_small_extractor_cf_url" "\"$small_extractor_cf_url\""
    fi
  fi

  import_control_plane_runtime_sas_if_present
  import_streaming_function_sas_if_present "terraform.control-plane.auto.tfvars"
  import_control_plane_cloud_functions_if_present "terraform.control-plane.auto.tfvars" || return 1

  tf_targets=(
    -target=google_project_service.apis
    -target=google_storage_bucket_object.fn_source_zip
    -target=google_service_account.fn_runtime
    -target=google_service_account.fn_build
    -target=google_project_iam_member.fn_cloudsql_client
    -target=google_project_iam_member.fn_secret_accessor
    -target=google_project_iam_member.fn_bq_job_user
    -target=google_project_iam_member.fn_vpcaccess_user
    -target=google_project_iam_member.fn_build_cloudbuild_builder
    -target=google_project_iam_member.fn_build_artifactregistry_writer
    -target=google_project_iam_member.fn_build_log_writer
    -target=google_project_iam_member.fn_build_storage_object_viewer
    -target=google_service_account_iam_member.deployer_act_as_runtime_sa
    -target=google_service_account_iam_member.deployer_act_as_build_sa
    -target=google_cloudfunctions2_function.fn
    -target=google_service_account.api_gateway_sa
    -target=google_service_account_iam_member.deployer_act_as_api_gateway_sa
    -target=google_service_account_iam_member.orchestrator_act_as_api_gateway_sa
    -target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming
  )

  tf_targets+=(
    -target=google_api_gateway_api.platform
    -target=google_api_gateway_api_config.platform
    -target=google_api_gateway_gateway.platform
  )

  echo ""
  echo "Applying targeted Terraform changes for shared streaming CF and API Gateway..."
  if ! apply_control_plane_phase "streaming-cf-api-gateway" "${tf_targets[@]}"; then
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_streaming_cf_url" "\"$previous_gateway_streaming_cf_url\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "shared_streaming_cf_url" "\"$previous_shared_streaming_cf_url\""
    return 1
  fi

  function_url="$(
    cd "$TF_DIR"
    terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
    terraform output -raw function_http_url 2>/dev/null || true
  )"
  api_gateway_url="$(
    cd "$TF_DIR"
    terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
    terraform output -raw api_gateway_url 2>/dev/null || true
  )"

  if [[ -n "$function_url" ]]; then
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_streaming_cf_url" "\"$function_url\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "shared_streaming_cf_url" "\"$function_url\""
    echo "Streaming Cloud Function URL: $function_url"
  else
    echo "WARNING: streaming Cloud Function redeployed, but function_http_url output was empty." >&2
  fi

  if [[ -n "$api_gateway_url" ]]; then
    echo "API Gateway URL: $api_gateway_url"
  else
    echo "WARNING: API Gateway apply completed, but api_gateway_url output was empty." >&2
  fi

  if [[ "$deploy_alerting_flag" == "true" || "$deploy_small_extractor_flag" == "true" ]]; then
    echo "Note: existing alerting/small-extractor gateway settings were preserved in tfvars."
  fi
}

rebuild_streaming_cloud_function_only() {
  local project_id region location function_name source_bucket source_object source_zip tf_member
  local orchestrator_service_name frontend_service_name confirm_rebuild
  local tf_targets=()
  local required_apis=(
    artifactregistry.googleapis.com
    cloudbuild.googleapis.com
    cloudfunctions.googleapis.com
    logging.googleapis.com
    run.googleapis.com
  )

  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-16-streaming-cf"

  if [[ ! -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    echo "ERROR: $CONTROL_PLANE_TFVARS_FILE not found."
    echo "Run option 1 first to create the control-plane tfvars file."
    return 1
  fi

  project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location")"
  function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "function_name")"
  source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name")"
  source_object="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_object_name")"
  source_zip="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_zip_path")"
  tf_member="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member")"
  orchestrator_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "orchestrator_service_name")"
  frontend_service_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "frontend_service_name")"

  prompt_with_default "Project ID" "${project_id:-}" project_id
  prompt_with_default "Region" "${region:-asia-south1}" region
  prompt_with_default "Location" "${location:-$region}" location
  prompt_with_default "Streaming Cloud Function name" "${function_name:-streaming-event-platform-fn}" function_name
  prompt_with_default "GCS source bucket name" "${source_bucket:-}" source_bucket
  prompt_with_default "Streaming source object path" "${source_object:-artifacts/${function_name}.zip}" source_object
  source_zip="${source_zip:-../streaming/export/code.zip}"
  tf_member="${tf_member:-serviceAccount:${TF_SA_EMAIL}}"

  if [[ -z "$project_id" || -z "$region" || -z "$function_name" || -z "$source_bucket" ]]; then
    echo "ERROR: project, region, function name, and source bucket are required." >&2
    return 1
  fi

  echo ""
  echo "=== Streaming Cloud Function rebuild ==="
  echo "  Project       : $project_id"
  echo "  Region        : $region"
  echo "  Function      : $function_name"
  echo "  Source bucket : gs://$source_bucket/$source_object"
  read -r -p "Package and redeploy this streaming Cloud Function with Terraform? (Y/n): " confirm_rebuild
  if [[ -n "$confirm_rebuild" && "$(to_lower "$confirm_rebuild")" != "y" ]]; then
    echo "No changes made."
    return 0
  fi

  PROJECT_ID="$project_id"
  REGION="$region"
  LOCATION="$location"
  ORCHESTRATOR_SERVICE_NAME="${orchestrator_service_name:-$ORCHESTRATOR_SERVICE_NAME}"
  FRONTEND_SERVICE_NAME="${frontend_service_name:-$FRONTEND_SERVICE_NAME}"
  TF_MEMBER="$tf_member"

  enable_required_apis "$project_id" "${required_apis[@]}" || return 1
  zip_streaming_source || return 1

  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "project_id" "\"$project_id\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "region" "\"$region\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "location" "\"$location\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member" "\"$tf_member\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_control_plane" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_pipeline" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "grant_orchestrator_act_as_on_function_sas" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "function_name" "\"$function_name\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" "\"$source_bucket\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "source_object_name" "\"$source_object\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "source_zip_path" "\"$source_zip\""

  import_control_plane_runtime_sas_if_present
  import_streaming_function_sas_if_present "terraform.control-plane.auto.tfvars"
  import_control_plane_cloud_functions_if_present "terraform.control-plane.auto.tfvars" || return 1

  tf_targets=(
    -target=google_project_service.apis
    -target=google_storage_bucket_object.fn_source_zip
    -target=google_service_account.fn_runtime
    -target=google_service_account.fn_build
    -target=google_project_iam_member.fn_cloudsql_client
    -target=google_project_iam_member.fn_secret_accessor
    -target=google_project_iam_member.fn_bq_job_user
    -target=google_project_iam_member.fn_vpcaccess_user
    -target=google_project_iam_member.fn_build_cloudbuild_builder
    -target=google_project_iam_member.fn_build_artifactregistry_writer
    -target=google_project_iam_member.fn_build_log_writer
    -target=google_project_iam_member.fn_build_storage_object_viewer
    -target=google_service_account_iam_member.deployer_act_as_runtime_sa
    -target=google_service_account_iam_member.deployer_act_as_build_sa
    -target=google_service_account_iam_member.orchestrator_act_as_runtime_sa
    -target=google_service_account_iam_member.orchestrator_act_as_build_sa
    -target=google_cloudfunctions2_function.fn
    -target=google_cloud_run_v2_service_iam_member.function_invoker_members
  )

  apply_control_plane_phase "streaming-cloud-function" "${tf_targets[@]}"
  echo "Streaming Cloud Function redeployed: $function_name"
}

deploy_bq_stored_procedures_only() {
  local default_project_id default_dq_dataset project_id dq_dataset output_dir

  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" 2>/dev/null || true)"
  default_dq_dataset="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "dq_bq_dataset" 2>/dev/null || true)"
  default_dq_dataset="${default_dq_dataset:-DataQuality}"

  prompt_with_default "GCP project_id" "$default_project_id" project_id
  prompt_with_default "DQ BigQuery dataset" "$default_dq_dataset" dq_dataset
  output_dir="${TMPDIR:-/tmp}"

  if [[ -z "$project_id" ]]; then
    echo "ERROR: project_id is required." >&2
    return 1
  fi

  if ! command -v bq >/dev/null 2>&1; then
    echo "ERROR: bq CLI is required to deploy DQ stored procedures. Install Google Cloud SDK BigQuery components and rerun." >&2
    return 1
  fi

  echo "Deploying DQ BigQuery stored procedures to ${project_id}.${dq_dataset} ..."
  python3 "$ROOT_DIR/scripts/render_sp_templates.py" \
    --project-id "$project_id" \
    --dq-dataset "$dq_dataset" \
    --output-dir "$output_dir"
}

deploy_api_gateway_only() {
  local default_project_id default_region default_location default_api_gateway_region default_pipeline_prefix default_deploy_pipeline default_deploy_alerting default_deploy_small_extractor
  local default_function_name default_alerting_function_name default_small_extractor_function_name
  local streaming_default_enabled alerting_tfvars_enabled alerting_default_enabled small_extractor_default_enabled
  local streaming_cf_url alerting_cf_url small_extractor_cf_url gateway_streaming_cf_url gateway_alerting_cf_url
  local project_id api_gateway_region pipeline_prefix deploy_streaming_flag deploy_alerting_flag deploy_small_extractor_flag
  local required_apis=() gateway_tf_targets=() gateway_rollback_targets=()
  local api_gateway_url

  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-15-api-gateway"

  if [[ ! -f "$CONTROL_PLANE_TFVARS_FILE" ]]; then
    echo "ERROR: control-plane tfvars file not found: $CONTROL_PLANE_TFVARS_FILE" >&2
    echo "Run Option 1 first, or create terraform.control-plane.auto.tfvars before deploying API Gateway." >&2
    return 1
  fi

  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" || true)"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region" || true)"
  default_location="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "location" || true)"
  default_api_gateway_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" || true)"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix" || true)"
  default_deploy_pipeline="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_pipeline" || true)"
  default_deploy_alerting="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting" || true)"
  default_deploy_small_extractor="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor" || true)"
  default_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "function_name" || true)"
  default_small_extractor_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name" || true)"
  default_alerting_function_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "alerting_function_name" || true)"
  if [[ -f "$ALERTING_TFVARS_FILE" ]]; then
    alerting_tfvars_enabled="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "deploy_alerting" || true)"
    if [[ -z "$default_alerting_function_name" || "$default_alerting_function_name" == "streaming-alerting-fn" ]]; then
      default_alerting_function_name="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_function_name" || true)"
    fi
    ALERTING_FROM_EMAIL="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_from_email" || true)"
    ALERTING_SMTP_HOST_SECRET_ID="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_host_secret_id" || true)"
    ALERTING_SMTP_USER_SECRET_ID="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_user_secret_id" || true)"
    ALERTING_SMTP_PASSWORD_SECRET_ID="$(tfvars_read_value "$ALERTING_TFVARS_FILE" "alerting_smtp_password_secret_id" || true)"
  fi

  prompt_with_default "GCP project_id" "$default_project_id" project_id
  echo "  Backend region from tfvars : ${default_region:-not set}"
  echo "  Backend location from tfvars: ${default_location:-not set}"
  echo "  API Gateway supported regions include: asia-northeast1, australia-southeast1, europe-west1, europe-west2, us-east1, us-east4, us-central1, us-west2, us-west3, us-west4"
  prompt_with_default "API Gateway region" "${default_api_gateway_region:-asia-northeast1}" api_gateway_region

  if [[ -z "$project_id" || -z "$default_region" || -z "$default_location" || -z "$api_gateway_region" ]]; then
    echo "ERROR: project_id, existing backend region/location, and API Gateway region are required." >&2
    echo "       Run Option 1 first if region/location are missing from terraform.control-plane.auto.tfvars." >&2
    return 1
  fi

  PROJECT_ID="$project_id"
  REGION="$default_region"
  LOCATION="$default_location"
  API_GATEWAY_REGION="$api_gateway_region"
  PIPELINE_PREFIX="${default_pipeline_prefix:-$(build_pipeline_prefix "$(build_project_prefix "$PROJECT_ID")")}"
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"
  DEPLOY_API_GATEWAY="true"
  streaming_default_enabled="false"
  if [[ -n "$default_function_name" ]] && gcp_cloud_function_exists "$default_function_name" "$REGION" "$PROJECT_ID"; then
    streaming_default_enabled="true"
    streaming_cf_url="$(gcloud functions describe "$default_function_name" --gen2 --region="$REGION" --project="$PROJECT_ID" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
  fi
  alerting_default_enabled="false"
  if [[ -n "$default_alerting_function_name" ]] && gcp_cloud_function_exists "$default_alerting_function_name" "$REGION" "$PROJECT_ID"; then
    alerting_default_enabled="true"
    alerting_cf_url="$(gcloud functions describe "$default_alerting_function_name" --gen2 --region="$REGION" --project="$PROJECT_ID" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
  fi
  small_extractor_default_enabled="false"
  if [[ "$default_deploy_small_extractor" == "true" || -n "$default_small_extractor_function_name" ]]; then
    small_extractor_default_enabled="true"
    if [[ -n "$default_small_extractor_function_name" ]] && gcp_cloud_function_exists "$default_small_extractor_function_name" "$REGION" "$PROJECT_ID"; then
      small_extractor_cf_url="$(gcloud functions describe "$default_small_extractor_function_name" --gen2 --region="$REGION" --project="$PROJECT_ID" --format='value(serviceConfig.uri)' 2>/dev/null || true)"
    fi
  fi
  ALERTING_ENABLED="$alerting_default_enabled"
  DEPLOY_SMALL_EXTRACTOR="$small_extractor_default_enabled"

  echo ""
  echo "API Gateway backend functions:"
  echo "  /streaming/poll  -> streaming Cloud Function      : ${default_function_name:-not set} ($( [[ "$streaming_default_enabled" == "true" ]] && printf 'exists' || printf 'not deployed' ))"
  echo "  /alerts          -> alerting Cloud Function       : ${default_alerting_function_name:-not set} ($( [[ "$ALERTING_ENABLED" == "true" ]] && printf 'exists' || printf 'not deployed' ))"
  echo "  /extraction/run  -> batch small extractor function: ${default_small_extractor_function_name:-batch-small-extractor}"

  read -r -p "Include existing streaming Cloud Function behind this API Gateway? ($( [[ "$streaming_default_enabled" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " deploy_streaming_flag
  deploy_streaming_flag="$(to_lower "${deploy_streaming_flag:-}")"
  if [[ "$streaming_default_enabled" == "true" ]]; then
    [[ -z "$deploy_streaming_flag" || "$deploy_streaming_flag" == "y" ]] && DEPLOY_PIPELINE_FOR_GATEWAY="true" || DEPLOY_PIPELINE_FOR_GATEWAY="false"
  else
    [[ "$deploy_streaming_flag" == "y" ]] && DEPLOY_PIPELINE_FOR_GATEWAY="true" || DEPLOY_PIPELINE_FOR_GATEWAY="false"
  fi
  if [[ "$DEPLOY_PIPELINE_FOR_GATEWAY" == "true" && "$streaming_default_enabled" != "true" ]]; then
    echo "  Streaming Cloud Function is not deployed yet; leaving /streaming/poll out of this gateway run."
    DEPLOY_PIPELINE_FOR_GATEWAY="false"
  fi

  read -r -p "Include existing alerting Cloud Function behind this API Gateway? ($( [[ "$ALERTING_ENABLED" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " deploy_alerting_flag
  deploy_alerting_flag="$(to_lower "${deploy_alerting_flag:-}")"
  if [[ "$ALERTING_ENABLED" == "true" ]]; then
    [[ -z "$deploy_alerting_flag" || "$deploy_alerting_flag" == "y" ]] && ALERTING_ENABLED="true" || ALERTING_ENABLED="false"
  else
    [[ "$deploy_alerting_flag" == "y" ]] && ALERTING_ENABLED="true" || ALERTING_ENABLED="false"
  fi

  read -r -p "Include batch small-table extractor behind this API Gateway? ($( [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]] && printf 'Y/n' || printf 'y/N' )): " deploy_small_extractor_flag
  deploy_small_extractor_flag="$(to_lower "${deploy_small_extractor_flag:-}")"
  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    [[ -z "$deploy_small_extractor_flag" || "$deploy_small_extractor_flag" == "y" ]] && DEPLOY_SMALL_EXTRACTOR="true" || DEPLOY_SMALL_EXTRACTOR="false"
  else
    [[ "$deploy_small_extractor_flag" == "y" ]] && DEPLOY_SMALL_EXTRACTOR="true" || DEPLOY_SMALL_EXTRACTOR="false"
  fi

  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "project_id" "\"$PROJECT_ID\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_region" "\"$API_GATEWAY_REGION\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "terraform_deployer_member" "\"$TF_MEMBER\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_api_gateway" "true"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_pipeline" "false"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_alerting" "false"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "deploy_small_extractor" "$DEPLOY_SMALL_EXTRACTOR"
  gateway_streaming_cf_url=""
  gateway_alerting_cf_url=""
  [[ "$DEPLOY_PIPELINE_FOR_GATEWAY" == "true" ]] && gateway_streaming_cf_url="$streaming_cf_url"
  [[ "$ALERTING_ENABLED" == "true" ]] && gateway_alerting_cf_url="$alerting_cf_url"
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_streaming_cf_url" "\"$gateway_streaming_cf_url\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_alerting_cf_url" "\"$gateway_alerting_cf_url\""
  upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_small_extractor_cf_url" "\"$small_extractor_cf_url\""

  if [[ "$ALERTING_ENABLED" == "true" && -z "$gateway_alerting_cf_url" ]]; then
    echo "  Alerting Cloud Function URL is not available; leaving /alerts out of this gateway run."
    ALERTING_ENABLED="false"
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "api_gateway_alerting_cf_url" "\"\""
  fi

  if [[ "$DEPLOY_PIPELINE_FOR_GATEWAY" != "true" && "$ALERTING_ENABLED" != "true" && "$DEPLOY_SMALL_EXTRACTOR" != "true" ]]; then
    echo "ERROR: API Gateway requires at least one deployed backend. Enable small extractor or deploy a function first." >&2
    return 1
  fi

  load_required_apis_array \
    required_apis \
    "false" \
    "" \
    "$( [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" || "$ALERTING_ENABLED" == "true" ]] && printf 'true' || printf 'false' )" \
    "true"
  enable_required_apis "$PROJECT_ID" "${required_apis[@]}" || return 1

  if [[ "$ALERTING_ENABLED" == "true" ]]; then
    ALERTING_FUNCTION_NAME="${default_alerting_function_name:-$ALERTING_FUNCTION_NAME}"
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_function_name" "\"$ALERTING_FUNCTION_NAME\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_from_email" "\"$ALERTING_FROM_EMAIL\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_host_secret_id" "\"$ALERTING_SMTP_HOST_SECRET_ID\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_user_secret_id" "\"$ALERTING_SMTP_USER_SECRET_ID\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "alerting_smtp_password_secret_id" "\"$ALERTING_SMTP_PASSWORD_SECRET_ID\""
  fi
  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    SMALL_EXTRACTOR_FUNCTION_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name" || true)"
    SMALL_EXTRACTOR_FUNCTION_NAME="${SMALL_EXTRACTOR_FUNCTION_NAME:-batch-small-extractor}"
    SMALL_EXTRACTOR_SOURCE_OBJECT_NAME="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_source_object_name" || true)"
    SMALL_EXTRACTOR_SOURCE_OBJECT_NAME="${SMALL_EXTRACTOR_SOURCE_OBJECT_NAME:-artifacts/small_extractor.zip}"
    zip_small_extractor_source || return 1
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_function_name" "\"$SMALL_EXTRACTOR_FUNCTION_NAME\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_source_zip_path" "\"$SMALL_EXTRACTOR_SOURCE_ZIP_PATH\""
    upsert_tfvars_key "$CONTROL_PLANE_TFVARS_FILE" "small_extractor_source_object_name" "\"$SMALL_EXTRACTOR_SOURCE_OBJECT_NAME\""
  fi

  import_control_plane_cloud_functions_if_present "terraform.control-plane.auto.tfvars" || return 1

  gateway_tf_targets=(
    -target=google_project_service.apis
    -target=google_project_iam_member.orchestrator_required_roles
    -target=google_service_account.api_gateway_sa
    -target=google_service_account_iam_member.deployer_act_as_api_gateway_sa
    -target=google_service_account_iam_member.orchestrator_act_as_api_gateway_sa
    -target=google_api_gateway_api.platform
    -target=google_api_gateway_api_config.platform
    -target=google_api_gateway_gateway.platform
  )
  gateway_rollback_targets=(
    -target=google_api_gateway_gateway.platform
    -target=google_api_gateway_api_config.platform
    -target=google_api_gateway_api.platform
    -target=google_service_account_iam_member.orchestrator_act_as_api_gateway_sa
    -target=google_service_account_iam_member.deployer_act_as_api_gateway_sa
    -target=google_service_account.api_gateway_sa
  )

  if [[ "$DEPLOY_PIPELINE_FOR_GATEWAY" == "true" ]]; then
    gateway_tf_targets+=(
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming
    )
    gateway_rollback_targets+=(
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_streaming
    )
  fi

  if [[ "$ALERTING_ENABLED" == "true" ]]; then
    gateway_tf_targets+=(
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_alerting
    )
    gateway_rollback_targets+=(
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_alerting
    )
  fi

  if [[ "$DEPLOY_SMALL_EXTRACTOR" == "true" ]]; then
    gateway_tf_targets+=(
      -target=google_storage_bucket_object.small_extractor_source
      -target=google_service_account.small_extractor_runtime
      -target=google_project_iam_member.small_extractor_sql_client
      -target=google_project_iam_member.small_extractor_secret_accessor
      -target=google_project_iam_member.small_extractor_bq_data_editor
      -target=google_project_iam_member.small_extractor_bq_job_user
      -target=google_service_account_iam_member.small_extractor_deployer_act_as
      -target=google_cloudfunctions2_function.small_extractor
      -target=google_cloud_run_v2_service_iam_member.small_extractor_invoker
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_small_extractor
    )
    gateway_rollback_targets+=(
      -target=google_cloud_run_v2_service_iam_member.gateway_invoker_small_extractor
      -target=google_cloud_run_v2_service_iam_member.small_extractor_invoker
      -target=google_cloudfunctions2_function.small_extractor
      -target=google_service_account_iam_member.small_extractor_deployer_act_as
      -target=google_project_iam_member.small_extractor_bq_job_user
      -target=google_project_iam_member.small_extractor_bq_data_editor
      -target=google_project_iam_member.small_extractor_secret_accessor
      -target=google_project_iam_member.small_extractor_sql_client
      -target=google_service_account.small_extractor_runtime
      -target=google_storage_bucket_object.small_extractor_source
    )
  fi

  echo ""
  echo "Deploying API Gateway and required backend/IAM resources..."
  if ! apply_control_plane_phase "api-gateway" "${gateway_tf_targets[@]}"; then
    handle_control_plane_phase_failure \
      "api-gateway" \
      "API Gateway and dependent function deployment" \
      "prompt" \
      "${gateway_rollback_targets[@]}"
    return 1
  fi

  refresh_control_plane_manifest_from_console "$BOOTSTRAP_MANIFEST_JOB_NAME" || true
  api_gateway_url="$(
    cd "$TF_DIR"
    terraform workspace select -or-create "$CONTROL_PLANE_WORKSPACE" >/dev/null 2>&1 || true
    terraform output -raw api_gateway_url 2>/dev/null || true
  )"
  if [[ -n "$api_gateway_url" ]]; then
    echo "API Gateway URL: $api_gateway_url"
  else
    echo "WARNING: API Gateway deployed, but api_gateway_url output was empty." >&2
  fi
}

publish_dataflow_templates_only() {
  local project_id region source_bucket
  local publish_batch publish_streaming
  local enable_batch_template enable_streaming_template
  local batch_repo_name batch_template_object streaming_repo_name streaming_template_object
  local batch_image_tag streaming_image_tag
  local default_project_id default_region default_source_bucket default_project_prefix default_pipeline_prefix
  local default_batch_repo_name default_streaming_repo_name default_batch_template_path default_streaming_template_path
  local default_batch_template_object default_streaming_template_object

  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id" 2>/dev/null || true)"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region" 2>/dev/null || true)"
  default_source_bucket="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "source_bucket_name" 2>/dev/null || true)"
  default_project_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_prefix" 2>/dev/null || true)"
  default_pipeline_prefix="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "pipeline_prefix" 2>/dev/null || true)"
  default_batch_repo_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_dataflow_artifact_registry_repo_name" 2>/dev/null || true)"
  default_streaming_repo_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "streaming_dataflow_artifact_registry_repo_name" 2>/dev/null || true)"
  default_batch_template_path="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "batch_dataflow_template_gcs_path" 2>/dev/null || true)"
  default_streaming_template_path="$(manifest_platform_config_value "${PROJECT_ID:-$default_project_id}" "${CONTROL_PLANE_ENV_NAME:-dev}" "streaming_dataflow_flex_template_gcs_path" 2>/dev/null || true)"

  default_batch_repo_name="${default_batch_repo_name:-$(infer_artifact_repo_name_from_tfvars)}"
  default_streaming_repo_name="${default_streaming_repo_name:-${default_batch_repo_name:-$(infer_artifact_repo_name_from_tfvars)}}"
  default_batch_repo_name="$(resolve_effective_artifact_repo_name "$default_batch_repo_name" "${PROJECT_PREFIX:-$default_project_prefix}" "${PIPELINE_PREFIX:-$default_pipeline_prefix}")"
  default_streaming_repo_name="$(resolve_effective_artifact_repo_name "$default_streaming_repo_name" "${PROJECT_PREFIX:-$default_project_prefix}" "${PIPELINE_PREFIX:-$default_pipeline_prefix}")"

  default_batch_template_object="$BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME"
  if [[ "$default_batch_template_path" == gs://*/* ]]; then
    default_batch_template_object="${default_batch_template_path#gs://}"
    default_batch_template_object="${default_batch_template_object#*/}"
  fi
  default_streaming_template_object="$STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME"
  if [[ "$default_streaming_template_path" == gs://*/* ]]; then
    default_streaming_template_object="${default_streaming_template_path#gs://}"
    default_streaming_template_object="${default_streaming_template_object#*/}"
  fi

  prompt_with_default "Project ID" "${PROJECT_ID:-$default_project_id}" project_id
  prompt_with_default "Region" "${REGION:-${default_region:-asia-south1}}" region
  prompt_with_default "GCS source bucket name for Dataflow template metadata" "${SOURCE_BUCKET_NAME:-$default_source_bucket}" source_bucket

  read -r -p "Publish/redeploy batch Dataflow Flex Template? (y/N): " enable_batch_template
  read -r -p "Publish/redeploy streaming Dataflow Flex Template? (y/N): " enable_streaming_template
  publish_batch="false"
  publish_streaming="false"
  [[ "$(to_lower "${enable_batch_template:-}")" == "y" ]] && publish_batch="true"
  [[ "$(to_lower "${enable_streaming_template:-}")" == "y" ]] && publish_streaming="true"

  if [[ "$publish_batch" != "true" && "$publish_streaming" != "true" ]]; then
    echo "No Dataflow templates selected. No changes made."
    return 0
  fi

  if [[ "$publish_batch" == "true" ]]; then
    prompt_with_default "Artifact Registry repo name for batch Dataflow template" "${BATCH_DATAFLOW_ARTIFACT_REPO_NAME:-$default_batch_repo_name}" batch_repo_name
    prompt_with_default "Batch Dataflow template object path" "$default_batch_template_object" batch_template_object
    read -r -p "Batch Dataflow template image tag [${ARTIFACT_IMAGE_TAG_SELECTED:-auto}]: " batch_image_tag
    batch_image_tag="${batch_image_tag:-${ARTIFACT_IMAGE_TAG_SELECTED:-auto}}"
  fi

  if [[ "$publish_streaming" == "true" ]]; then
    prompt_with_default "Artifact Registry repo name for streaming Dataflow template" "${STREAMING_DATAFLOW_ARTIFACT_REPO_NAME:-$default_streaming_repo_name}" streaming_repo_name
    prompt_with_default "Streaming Dataflow template object path" "$default_streaming_template_object" streaming_template_object
    read -r -p "Streaming Dataflow template image tag [${ARTIFACT_IMAGE_TAG_SELECTED:-auto}]: " streaming_image_tag
    streaming_image_tag="${streaming_image_tag:-${ARTIFACT_IMAGE_TAG_SELECTED:-auto}}"
  fi

  if [[ -z "$project_id" || -z "$region" || -z "$source_bucket" ]]; then
    echo "ERROR: project, region, and source bucket are required." >&2
    return 1
  fi
  if [[ "$publish_batch" == "true" && ( -z "$batch_repo_name" || -z "$batch_template_object" ) ]]; then
    echo "ERROR: batch repository and template object are required." >&2
    return 1
  fi
  if [[ "$publish_streaming" == "true" && ( -z "$streaming_repo_name" || -z "$streaming_template_object" ) ]]; then
    echo "ERROR: streaming repository and template object are required." >&2
    return 1
  fi

  echo ""
  echo "=== Dataflow Flex Template publish only ==="
  echo "  Project       : $project_id"
  echo "  Region        : $region"
  if [[ "$publish_batch" == "true" ]]; then
    echo "  Batch repo    : $batch_repo_name"
    echo "  Batch tag     : $batch_image_tag"
    echo "  Batch spec    : gs://${source_bucket}/${batch_template_object}"
  fi
  if [[ "$publish_streaming" == "true" ]]; then
    echo "  Streaming repo: $streaming_repo_name"
    echo "  Streaming tag : $streaming_image_tag"
    echo "  Streaming spec: gs://${source_bucket}/${streaming_template_object}"
  fi
  read -r -p "Build/push selected template image(s) and republish Flex Template spec(s)? (Y/n): " confirm_publish
  if [[ -n "$confirm_publish" && "$(to_lower "$confirm_publish")" != "y" ]]; then
    echo "No changes made."
    return 0
  fi

  PROJECT_ID="$project_id"
  REGION="$region"
  SOURCE_BUCKET_NAME="$source_bucket"

  prepare_custom_cloud_build_sa
  ensure_cloudbuild_source_bucket_access "$project_id" "$CLOUD_BUILD_CUSTOM_SA_EMAIL"

  if [[ "$publish_batch" == "true" ]]; then
    BATCH_DATAFLOW_ARTIFACT_REPO_NAME="$batch_repo_name"
    BATCH_DATAFLOW_TEMPLATE_OBJECT_NAME="$batch_template_object"
    ensure_artifact_registry_repo "$project_id" "$region" "$batch_repo_name"
    publish_batch_dataflow_template \
      "$project_id" \
      "$region" \
      "$batch_repo_name" \
      "$batch_image_tag" \
      "$source_bucket" \
      "$batch_template_object"
    echo "Batch Dataflow Flex Template republished: $BATCH_DATAFLOW_TEMPLATE_GCS_PATH"
  fi

  if [[ "$publish_streaming" == "true" ]]; then
    STREAMING_DATAFLOW_ARTIFACT_REPO_NAME="$streaming_repo_name"
    STREAMING_DATAFLOW_TEMPLATE_OBJECT_NAME="$streaming_template_object"
    ensure_artifact_registry_repo "$project_id" "$region" "$streaming_repo_name"
    publish_streaming_dataflow_template \
      "$project_id" \
      "$region" \
      "$streaming_repo_name" \
      "$streaming_image_tag" \
      "$source_bucket" \
      "$streaming_template_object"
    echo "Streaming Dataflow Flex Template republished: $STREAMING_DATAFLOW_FLEX_TEMPLATE_GCS_PATH"
  fi
}

main() {
  local action_status=0
  ensure_base_shell_tools
  ensure_required_commands
  load_permission_matrix_roles
  setup_python_venv
  ensure_gcloud_auth

  echo "Select action:"
  echo "  1) Create/Update control plane (backend + frontend Cloud Run)"
  echo "     • Provisions VPC, Cloud SQL (auto-generates DB password), Secret Manager,"
  echo "       orchestrator + frontend Cloud Run services."
  echo "     • Can also create or reuse a Cloud Composer (Airflow) environment,"
  echo "       deploy the batch small-table extractor Cloud Function, publish the"
  echo "       shared batch/streaming Dataflow Flex Templates, and create the shared"
  echo "       batch/streaming Dataflow worker service accounts."
  echo "     • Does NOT initialise or seed the PostgreSQL metadata DB automatically."
  echo "       Create the schema and seed data manually after bootstrap."
  echo "     • Prompts for Okta frontend build settings when building images."
  echo "  2) Scale up existing control-plane Cloud Run services (non-destructive)"
  echo "     • Sets min-instances > 0 so orchestrator + frontend stay warm."
  echo "       No Terraform changes — safe to run on a live environment."
  echo "  3) Scale down existing control-plane Cloud Run services (non-destructive)"
  echo "     • Sets min-instances = 0 to reduce idle costs."
  echo "       No Terraform changes — safe to run on a live environment."
  echo "  4) Destroy control-plane Terraform-managed resources"
  echo "     • Runs 'terraform destroy' on the control-plane workspace only."
  echo "       Pipeline workspace is left intact."
  echo "  5) Destroy ALL resources (pipeline + control-plane workspaces)"
  echo "     • Destroys both workspaces in order (pipeline first, then control-plane)."
  echo "       Use with caution — this removes Cloud SQL, secrets, and all services."
  echo "  6) Rebuild images and redeploy existing control-plane Cloud Run services"
  echo "     • Lets you choose backend only, frontend only, or both."
  echo "     • Triggers Cloud Build for the selected image(s) and updates only"
  echo "       the selected running Cloud Run service(s)."
  echo "     • Prompts for Okta frontend build settings when rebuilding frontend."
  echo "  7) Initialise / re-run DB schema on existing Cloud SQL instance"
  echo "     • Connects to Cloud SQL (via Cloud SQL Proxy or public IP) and applies"
  echo "       the control-plane schema migrations. Safe to re-run (idempotent)."
  echo "  8) View and delete all project resources (except IAM users)"
  echo "     • Lists resources by category; you choose which to delete."
  echo "     • Categories: Cloud Run, Scheduler, Dataflow jobs, Pub/Sub topics"
  echo "       and subscriptions, Cloud Functions (Gen1+Gen2), VPC connectors,"
  echo "       Cloud SQL, Secret Manager, service accounts, stale IAM bindings,"
  echo "       Artifact Registry, GCS buckets, networking, alerting SMTP secrets,"
  echo "       Composer, and API Gateway."
  echo "     • Scheduler, Dataflow, and Pub/Sub lists include target/job/topic"
  echo "       details before you select item numbers to delete."
  echo "     • API Gateway cleanup prompts for its own region because it can be"
  echo "       deployed outside the backend/service region."
  echo "     • CF Gen2-backed Cloud Run services are auto-detected and deleted"
  echo "       via the Functions API. Deployer SA is never deleted."
  echo "  9) Deploy / redeploy alerting Cloud Function"
  echo "     • Packages and deploys the alerting CF (Gen2) using Terraform."
  echo "       Use after updating alerting logic or rotating SMTP credentials."
  echo " 10) Redeploy shared streaming Cloud Function + API Gateway"
  echo "     • Packages streaming/src, applies targeted Terraform for the shared CF,"
  echo "       and creates/updates the API Gateway /streaming/poll route."
  echo "       Pipeline schedulers and pipeline-specific resources are not targeted."
  echo " 11) Create / update Cloud Composer (Airflow) environment"
  echo "     • Provisions or updates the Composer environment and DAGs GCS bucket."
  echo "       Patches the existing tfvars in place — all other settings preserved."
  echo "       Supports creating a new environment or pointing to an existing one."
  echo " 12) Enable / disable required Google APIs only"
  echo "     • API-only preflight utility. No Terraform apply, no resource creation."
  echo "       Lets you enable the selected API set or disable it with optional"
  echo "       dependent-service shutdown."
  echo " 13) Create / update shared managed bastion network defaults"
  echo "     • Creates or reuses the shared AWS bastion subnet and security group."
  echo "       Validates subnet IP capacity, updates control-plane tfvars, and"
  echo "       refreshes the manifest so the backend can consume batch_jump_host_* defaults."
  echo " 14) Deploy / redeploy DQ BigQuery stored procedures"
  echo "     • Renders data_quality/src/batch/*.sql.tmpl and deploys them to the"
  echo "       configured BigQuery DQ dataset."
  echo " 15) Create / update API Gateway"
  echo "     • Enables required APIs, deploys the streaming CF backend and gateway"
  echo "       invoker service account/IAM, then refreshes the control-plane manifest."
  echo " 16) Rebuild / redeploy Terraform-managed streaming Cloud Function"
  echo "     • Packages streaming/src, uploads the source ZIP, applies streaming CF"
  echo "       IAM/runtime targets, and refreshes the control-plane manifest."
  echo " 17) Publish Dataflow Flex Template(s) only"
  echo "     • Builds/pushes batch and/or streaming Dataflow Dockerfiles,"
  echo "       republishes Flex Template metadata, and validates the image reference."
  echo "       No Terraform apply, no Composer changes."
  read -r -p "Choice [1-17]: " CHOICE

  case "$CHOICE" in
    1) start_control_plane || action_status=$? ;;
    2) start_control_plane_only || action_status=$? ;;
    3) stop_control_plane_only || action_status=$? ;;
    4) destroy_all_resources || action_status=$? ;;
    5) destroy_all_resources_including_pipeline || action_status=$? ;;
    6) rebuild_and_redeploy_control_plane_cloud_run || action_status=$? ;;
    7) init_db_schema_only || action_status=$? ;;
    8) view_and_purge_project_resources || action_status=$? ;;
    9) deploy_alerting_only || action_status=$? ;;
   10) redeploy_streaming_functions || action_status=$? ;;
   11) deploy_or_update_composer || action_status=$? ;;
   12) manage_required_apis_only || action_status=$? ;;
   13) bootstrap_managed_bastion_network_only || action_status=$? ;;
   14) deploy_bq_stored_procedures_only || action_status=$? ;;
   15) deploy_api_gateway_only || action_status=$? ;;
   16) rebuild_streaming_cloud_function_only || action_status=$? ;;
   17) publish_dataflow_templates_only || action_status=$? ;;
    *) echo "Invalid choice"; exit 1 ;;
  esac

  BOOTSTRAP_MANIFEST_JOB_NAME="${BOOTSTRAP_MANIFEST_JOB_NAME:-bootstrap-option-${CHOICE}}"
  refresh_control_plane_manifest_from_console "$BOOTSTRAP_MANIFEST_JOB_NAME" || true
  return "$action_status"
}

# import_composer_if_present  project region env_name
# Imports an existing Cloud Composer environment into Terraform state so that
# a subsequent apply does not hit a 409 alreadyExists error.
import_composer_if_present() {
  local project="$1" region="$2" env_name="$3"
  [[ -n "$env_name" ]] || return 0

  echo "Checking if Composer environment '$env_name' already exists in GCP..."
  if ! gcloud composer environments describe "$env_name" \
      --location="$region" --project="$project" \
      --format="value(name)" >/dev/null 2>&1; then
    echo "  Not found — Terraform will create it."
    return 0
  fi

  echo "  Found existing environment. Importing into Terraform state..."
  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
    if ! terraform state show 'google_composer_environment.batch[0]' >/dev/null 2>&1; then
      echo "  Importing: google_composer_environment.batch[0]"
      terraform import -var-file "terraform.control-plane.auto.tfvars" \
        'google_composer_environment.batch[0]' \
        "projects/${project}/locations/${region}/environments/${env_name}"
    else
      echo "  Already in Terraform state — skipping import."
    fi
  )
}

# import_composer_runtime_sa_if_present project
# Imports the fixed Composer runtime service account when it already exists in
# GCP but is not yet tracked in Terraform state. This avoids a 409
# alreadyExists error before Terraform reaches the Composer environment create.
import_composer_runtime_sa_if_present() {
  local project="$1"
  local composer_sa_email="sa-batch-composer@${project}.iam.gserviceaccount.com"
  [[ -n "$project" ]] || return 0

  if ! gcloud iam service-accounts describe "$composer_sa_email" --project="$project" >/dev/null 2>&1; then
    return 0
  fi

  (
    cd "$TF_DIR"
    terraform init >/dev/null
    select_workspace "$CONTROL_PLANE_WORKSPACE" >/dev/null
    if ! terraform state show 'google_service_account.composer_runtime[0]' >/dev/null 2>&1; then
      echo "Importing existing Composer runtime SA into Terraform state: $composer_sa_email"
      terraform import -var-file "terraform.control-plane.auto.tfvars" \
        'google_service_account.composer_runtime[0]' \
        "projects/${project}/serviceAccounts/${composer_sa_email}" >/dev/null
    else
      echo "Composer runtime SA already in Terraform state — skipping import."
    fi
  )
}

upload_batch_dag_runtime_dependencies() {
  local project="$1"
  local composer_dags_bucket="$2"
  local bucket dag_util_src dq_handlers_dir src rel uploaded=0

  bucket="$(printf '%s' "$composer_dags_bucket" | sed 's#/*$##')"
  [[ -n "$project" && -n "$bucket" ]] || return 0

  dag_util_src="$ROOT_DIR/batch/utilities/dag_util.py"
  dq_handlers_dir="$ROOT_DIR/data_quality/src/dq_handlers"

  if [[ ! -f "$dag_util_src" ]]; then
    echo "WARNING: batch DAG runtime dependency missing: $dag_util_src" >&2
    return 1
  fi

  echo "Uploading batch DAG runtime dependencies to $bucket"
  gcloud storage cp "$dag_util_src" "$bucket/dag_util.py" --project "$project"
  uploaded=$((uploaded + 1))

  if [[ -d "$dq_handlers_dir" ]]; then
    while IFS= read -r src; do
      rel="${src#$dq_handlers_dir/}"
      gcloud storage cp "$src" "$bucket/dq_handlers/$rel" --project "$project"
      uploaded=$((uploaded + 1))
    done < <(find "$dq_handlers_dir" -type f -name '*.py' | sort)
  else
    echo "WARNING: DQ handlers directory not found: $dq_handlers_dir" >&2
    return 1
  fi

  echo "Uploaded $uploaded batch DAG runtime dependency file(s)."
}

# deploy_or_update_composer
# Option 11 — creates or updates the Cloud Composer (Airflow) environment and
# its DAGs GCS bucket without touching any other control-plane resources.
# Prompts for Composer-specific config, patches the existing tfvars file in
# place (so all other settings are preserved), then runs a targeted apply.
deploy_or_update_composer() {
  local default_project_id default_region default_composer_name default_existing_composer
  local default_composer_image default_composer_size
  local default_worker_min default_worker_max default_worker_cpu default_worker_mem
  local default_scheduler_cpu default_scheduler_mem
  local default_web_server_cpu default_web_server_mem
  local DEPLOY_NEW_COMPOSER COMPOSER_ENV_NAME EXISTING_COMPOSER_NAME EXISTING_COMPOSER_LOCATION
  local COMPOSER_IMAGE COMPOSER_SIZE
  local WORKER_MIN WORKER_MAX WORKER_CPU WORKER_MEM SCHEDULER_CPU SCHEDULER_MEM WEB_SERVER_CPU WEB_SERVER_MEM
  local before_state="" after_state="" tmp_tfvars=""
  local required_apis=()
  BOOTSTRAP_MANIFEST_JOB_NAME="bootstrap-option-11"

  # Read existing tfvars as defaults
  default_project_id="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "project_id")"
  default_region="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "region")"
  default_composer_name="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_name")"
  default_existing_composer="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "existing_composer_environment_name")"
  default_composer_image="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_image_version")"
  default_composer_size="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_environment_size")"
  default_worker_min="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_min_count")"
  default_worker_max="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_max_count")"
  default_worker_cpu="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_cpu")"
  default_worker_mem="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_worker_memory_gb")"
  default_scheduler_cpu="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_scheduler_cpu")"
  default_scheduler_mem="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_scheduler_memory_gb")"
  default_web_server_cpu="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_web_server_cpu")"
  default_web_server_mem="$(tfvars_read_value "$CONTROL_PLANE_TFVARS_FILE" "composer_web_server_memory_gb")"

  default_composer_name="${default_composer_name:-batch-airflow}"
  default_composer_image="${default_composer_image:-composer-2.16.9-airflow-2.9.3}"
  default_composer_size="${default_composer_size:-ENVIRONMENT_SIZE_MEDIUM}"
  composer_size_profile_defaults "$default_composer_size"
  default_worker_min="${default_worker_min:-$COMPOSER_PROFILE_WORKER_MIN_DEFAULT}"
  default_worker_max="${default_worker_max:-$COMPOSER_PROFILE_WORKER_MAX_DEFAULT}"
  default_worker_cpu="${default_worker_cpu:-$COMPOSER_PROFILE_WORKER_CPU_DEFAULT}"
  default_worker_mem="${default_worker_mem:-$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT}"
  default_scheduler_cpu="${default_scheduler_cpu:-$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT}"
  default_scheduler_mem="${default_scheduler_mem:-$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT}"
  default_web_server_cpu="${default_web_server_cpu:-$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT}"
  default_web_server_mem="${default_web_server_mem:-$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT}"

  prompt_with_default "GCP project_id" "$default_project_id" PROJECT_ID
  prompt_with_default "Region" "$default_region" REGION
  TF_MEMBER="serviceAccount:${TF_SA_EMAIL}"

  echo
  echo "Composer mode:"
  echo "  1) Create a new Composer environment"
  echo "  2) Use an existing Composer environment (data-source only)"
  read -r -p "Choice [1/2, default 1]: " COMPOSER_MODE_CHOICE
  COMPOSER_MODE_CHOICE="${COMPOSER_MODE_CHOICE:-1}"

  if [[ "$COMPOSER_MODE_CHOICE" == "2" ]]; then
    DEPLOY_NEW_COMPOSER="false"
    prompt_with_default "Existing Composer environment name" "${default_existing_composer:-}" EXISTING_COMPOSER_NAME
    prompt_with_default "Existing Composer environment region (leave blank to use project region)" "" EXISTING_COMPOSER_LOCATION
    COMPOSER_ENV_NAME=""
    COMPOSER_IMAGE="${default_composer_image:-composer-2.16.9-airflow-2.9.3}"
    COMPOSER_SIZE="${default_composer_size:-ENVIRONMENT_SIZE_SMALL}"
    WORKER_MIN="${default_worker_min:-$COMPOSER_PROFILE_WORKER_MIN_DEFAULT}"
    WORKER_MAX="${default_worker_max:-$COMPOSER_PROFILE_WORKER_MAX_DEFAULT}"
    WORKER_CPU="${default_worker_cpu:-$COMPOSER_PROFILE_WORKER_CPU_DEFAULT}"
    WORKER_MEM="${default_worker_mem:-$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT}"
    SCHEDULER_CPU="${default_scheduler_cpu:-$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT}"
    SCHEDULER_MEM="${default_scheduler_mem:-$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT}"
    WEB_SERVER_CPU="${default_web_server_cpu:-$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT}"
    WEB_SERVER_MEM="${default_web_server_mem:-$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT}"
  else
    local size_based_worker_min size_based_worker_max size_based_worker_cpu size_based_worker_mem
    local size_based_scheduler_cpu size_based_scheduler_mem
    local size_based_web_server_cpu size_based_web_server_mem
    DEPLOY_NEW_COMPOSER="true"
    prompt_with_default "New Composer environment name" "$default_composer_name" COMPOSER_ENV_NAME
    prompt_with_default "Composer image version" "$default_composer_image" COMPOSER_IMAGE
    echo "  Size options: ENVIRONMENT_SIZE_SMALL | ENVIRONMENT_SIZE_MEDIUM | ENVIRONMENT_SIZE_LARGE"
    prompt_with_default "Composer environment size" "$default_composer_size" COMPOSER_SIZE
    composer_size_profile_defaults "$COMPOSER_SIZE"
    if [[ "$COMPOSER_SIZE" == "$default_composer_size" ]]; then
      size_based_worker_min="${default_worker_min:-$COMPOSER_PROFILE_WORKER_MIN_DEFAULT}"
      size_based_worker_max="${default_worker_max:-$COMPOSER_PROFILE_WORKER_MAX_DEFAULT}"
      size_based_worker_cpu="${default_worker_cpu:-$COMPOSER_PROFILE_WORKER_CPU_DEFAULT}"
      size_based_worker_mem="${default_worker_mem:-$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT}"
      size_based_scheduler_cpu="${default_scheduler_cpu:-$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT}"
      size_based_scheduler_mem="${default_scheduler_mem:-$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT}"
      size_based_web_server_cpu="${default_web_server_cpu:-$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT}"
      size_based_web_server_mem="${default_web_server_mem:-$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT}"
    else
      size_based_worker_min="$COMPOSER_PROFILE_WORKER_MIN_DEFAULT"
      size_based_worker_max="$COMPOSER_PROFILE_WORKER_MAX_DEFAULT"
      size_based_worker_cpu="$COMPOSER_PROFILE_WORKER_CPU_DEFAULT"
      size_based_worker_mem="$COMPOSER_PROFILE_WORKER_MEMORY_DEFAULT"
      size_based_scheduler_cpu="$COMPOSER_PROFILE_SCHEDULER_CPU_DEFAULT"
      size_based_scheduler_mem="$COMPOSER_PROFILE_SCHEDULER_MEMORY_DEFAULT"
      size_based_web_server_cpu="$COMPOSER_PROFILE_WEB_SERVER_CPU_DEFAULT"
      size_based_web_server_mem="$COMPOSER_PROFILE_WEB_SERVER_MEMORY_DEFAULT"
    fi
    echo
    echo "  Worker sizing (Composer 2 minimums: 0.5 vCPU, 1.875 GB):"
    prompt_with_default "Worker min count" "$size_based_worker_min" WORKER_MIN
    prompt_with_default "Worker max count" "$size_based_worker_max" WORKER_MAX
    prompt_with_default "Worker CPU (vCPU)" "$size_based_worker_cpu" WORKER_CPU
    prompt_with_default "Worker memory (GB)" "$size_based_worker_mem" WORKER_MEM
    echo "  Scheduler sizing (Composer 2 minimums: 0.5 vCPU, 1.875 GB):"
    prompt_with_default "Scheduler CPU (vCPU)" "$size_based_scheduler_cpu" SCHEDULER_CPU
    prompt_with_default "Scheduler memory (GB)" "$size_based_scheduler_mem" SCHEDULER_MEM
    echo "  Web server sizing (Composer 2 minimums: 0.5 vCPU, 1.875 GB):"
    prompt_with_default "Web server CPU (vCPU)" "$size_based_web_server_cpu" WEB_SERVER_CPU
    prompt_with_default "Web server memory (GB)" "$size_based_web_server_mem" WEB_SERVER_MEM
    EXISTING_COMPOSER_NAME=""
    EXISTING_COMPOSER_LOCATION=""
  fi

  load_required_apis_array required_apis "$DEPLOY_NEW_COMPOSER" "$EXISTING_COMPOSER_NAME" "false" "${DEPLOY_API_GATEWAY:-false}"
  enable_required_apis "$PROJECT_ID" "${required_apis[@]}" || return 1

  # Patch tfvars in place — update or append each Composer-related key so all
  # other settings (Cloud Run images, SQL config, etc.) are preserved.
  tmp_tfvars="$(mktemp)"
  cp "$CONTROL_PLANE_TFVARS_FILE" "$tmp_tfvars"

  _tfvars_upsert() {
    local key="$1" val="$2" file="$3" tmp
    tmp="$(mktemp)"
    if grep -q "^${key}[[:space:]]*=" "$file"; then
      awk -v k="$key" -v v="$val" '
        BEGIN { p = "^" k "[[:space:]]*="; replaced = 0 }
        $0 ~ p {
          if (!replaced) {
            print k " = " v
            replaced = 1
          }
          next
        }
        { print }
      ' "$file" > "$tmp"
    else
      cat "$file" > "$tmp"
      printf '%s = %s\n' "$key" "$val" >> "$tmp"
    fi
    mv "$tmp" "$file"
  }

  _tfvars_upsert "deploy_composer"                    "$DEPLOY_NEW_COMPOSER"             "$tmp_tfvars"
  _tfvars_upsert "composer_environment_name"          "\"${COMPOSER_ENV_NAME}\""          "$tmp_tfvars"
  _tfvars_upsert "existing_composer_environment_name" "\"${EXISTING_COMPOSER_NAME}\""     "$tmp_tfvars"
  _tfvars_upsert "existing_composer_location"         "\"${EXISTING_COMPOSER_LOCATION}\"" "$tmp_tfvars"
  [[ -n "$COMPOSER_IMAGE" ]] && _tfvars_upsert "composer_image_version"      "\"${COMPOSER_IMAGE}\"" "$tmp_tfvars"
  [[ -n "$COMPOSER_SIZE"  ]] && _tfvars_upsert "composer_environment_size"   "\"${COMPOSER_SIZE}\""  "$tmp_tfvars"
  [[ -n "$WORKER_MIN"     ]] && _tfvars_upsert "composer_worker_min_count"   "$WORKER_MIN"           "$tmp_tfvars"
  [[ -n "$WORKER_MAX"     ]] && _tfvars_upsert "composer_worker_max_count"   "$WORKER_MAX"           "$tmp_tfvars"
  [[ -n "$WORKER_CPU"     ]] && _tfvars_upsert "composer_worker_cpu"         "$WORKER_CPU"           "$tmp_tfvars"
  [[ -n "$WORKER_MEM"     ]] && _tfvars_upsert "composer_worker_memory_gb"   "$WORKER_MEM"           "$tmp_tfvars"
  [[ -n "$SCHEDULER_CPU"  ]] && _tfvars_upsert "composer_scheduler_cpu"      "$SCHEDULER_CPU"        "$tmp_tfvars"
  [[ -n "$SCHEDULER_MEM"  ]] && _tfvars_upsert "composer_scheduler_memory_gb" "$SCHEDULER_MEM"       "$tmp_tfvars"
  [[ -n "$WEB_SERVER_CPU" ]] && _tfvars_upsert "composer_web_server_cpu"      "$WEB_SERVER_CPU"      "$tmp_tfvars"
  [[ -n "$WEB_SERVER_MEM" ]] && _tfvars_upsert "composer_web_server_memory_gb" "$WEB_SERVER_MEM"     "$tmp_tfvars"

  cp "$tmp_tfvars" "$CONTROL_PLANE_TFVARS_FILE"
  [[ -n "${tmp_tfvars:-}" ]] && rm -f "$tmp_tfvars"
  echo "Updated $CONTROL_PLANE_TFVARS_FILE with Composer config."

  # Import the environment if it already exists in GCP (e.g. from a previous
  # failed run) so Terraform does not hit a 409 alreadyExists error.
  if [[ "$DEPLOY_NEW_COMPOSER" == "true" ]]; then
    import_composer_runtime_sa_if_present "$PROJECT_ID"
    import_composer_if_present "$PROJECT_ID" "$REGION" "$COMPOSER_ENV_NAME"
  fi

  before_state="$(mktemp)"
  after_state="$(mktemp)"
  capture_workspace_state_snapshot "$CONTROL_PLANE_WORKSPACE" "$before_state"

  apply_tfvars \
    "$CONTROL_PLANE_WORKSPACE" \
    "terraform.control-plane.auto.tfvars" \
    -target=google_service_account.composer_runtime \
    -target=google_project_iam_member.composer_worker \
    -target=google_project_iam_member.composer_sql_client \
    -target=google_project_iam_member.composer_secret_accessor \
    -target=google_project_iam_member.composer_bq_data_editor \
    -target=google_project_iam_member.composer_bq_job_user \
    -target=google_project_iam_member.composer_dataflow_developer \
    -target=google_project_iam_member.composer_dataflow_worker \
    -target=google_project_iam_member.composer_storage_object_admin \
    -target=google_project_iam_member.composer_service_agent_v2_ext \
    -target=google_service_account_iam_member.composer_deployer_act_as \
    -target=google_service_account_iam_member.composer_runtime_token_creator_self \
    -target=google_service_account_iam_member.composer_act_as_batch_dataflow_worker \
    -target=google_service_account_iam_member.composer_token_creator_batch_dataflow_worker \
    -target=google_composer_environment.batch

  capture_workspace_state_snapshot "$CONTROL_PLANE_WORKSPACE" "$after_state"
  print_workspace_state_diff_summary "$CONTROL_PLANE_WORKSPACE" "$before_state" "$after_state" "composer"
  rm -f "${before_state:-}" "${after_state:-}"

  local dags_bucket
  dags_bucket="$(terraform_output_raw_control_plane composer_dags_bucket || true)"
  if [[ -n "$dags_bucket" ]]; then
    echo "Composer DAGs bucket: $dags_bucket"
    upload_batch_dag_runtime_dependencies "$PROJECT_ID" "$dags_bucket"
  fi
}

main "$@"
