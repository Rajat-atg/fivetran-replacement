#!/usr/bin/env bash
# =============================================================================
# setup_rds_source.sh
#
# Idempotently provisions an AWS RDS PostgreSQL 15 instance in ap-south-1
# (the AWS equivalent of GCP asia-south1) for batch pipeline testing.
#
# For each resource it checks whether it already exists:
#   - If yes  → reuses it
#   - If no   → creates it
#
# After provisioning, seeds the RDS instance with test source data
# (from batch/tests/source_data/rds_postgres_source_seed.sql) via an
# SSH tunnel through the EC2 bastion.
#
# Usage:
#   RDS_PASSWORD=<password> ./scripts/setup_rds_source.sh          # provisions + seeds all rows
#   SEED_BATCH=A RDS_PASSWORD=<password> ./scripts/setup_rds_source.sh   # seed Batch A only
#   SEED_BATCH=B RDS_PASSWORD=<password> ./scripts/setup_rds_source.sh   # seed Batch B only
#   SKIP_SEED=true RDS_PASSWORD=<password> ./scripts/setup_rds_source.sh # infra only, no seed
#   DESTROY=true ./scripts/setup_rds_source.sh                     # deletes all AWS resources created by this script
#
#   If your SSH key is not at ~/.ssh/batch-bastion-key.pem:
#   SSH_KEY_FILE=/path/to/your/key.pem RDS_PASSWORD=<password> ./scripts/setup_rds_source.sh
#
# Requirements:
#   - AWS CLI v2 configured for ap-south-1 (see bottom of this file)
#   - psql installed  (brew install postgresql  OR  apt install postgresql-client)
#     for provision+seed mode only; destroy mode does not need psql
#
# =============================================================================

if [ -z "${BASH_VERSION:-}" ]; then exec bash "$0" "$@"; fi

set -euo pipefail

# ── Config ────────────────────────────────────────────────────────────────────
REGION="ap-south-1"
AZ1="ap-south-1a"
AZ2="ap-south-1b"

VPC_NAME="batch-test-vpc"
VPC_CIDR="10.0.0.0/16"
PUBLIC_CIDR="10.0.1.0/24"
PRIVATE_CIDR1="10.0.2.0/24"
PRIVATE_CIDR2="10.0.3.0/24"

BASTION_SG_NAME="bastion-sg"
RDS_SG_NAME="rds-sg"
DB_SUBNET_GROUP="batch-test-subnet-group"

RDS_INSTANCE_ID="batch-test-db"
RDS_DB_NAME="app_db"
RDS_USER="dbadmin"
RDS_PORT=5432

BASTION_NAME="batch-bastion"
BASTION_INSTANCE_TYPE="t3.micro"   # free tier: 750 hrs/month for 12 months (t4g.nano is NOT free tier)
KEY_NAME="batch-bastion-key"
KEY_FILE="${SSH_KEY_FILE:-$HOME/.ssh/batch-bastion-key.pem}"  # override with SSH_KEY_FILE=... if key is elsewhere

LOCAL_TUNNEL_PORT=15432   # avoids collision with any local postgres on 5432
SSH_LOG_FILE="/tmp/setup_rds_source_ssh.log"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
SOURCE_DATA_DIR="$ROOT_DIR/batch/tests/source_data"

# ── Helpers ───────────────────────────────────────────────────────────────────
log()  { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
ok()   { printf '  \033[1;32m✓\033[0m %s\n' "$*"; }
warn() { printf '  \033[1;33m⚠\033[0m %s\n' "$*"; }
die()  { printf '\n\033[1;31mERROR: %s\033[0m\n' "$*" >&2; exit 1; }

# Wrapper so every aws call targets the right region without repeating --region
aws_r() { aws --region "$REGION" "$@"; }

delete_local_key_if_present() {
  if [ -f "$KEY_FILE" ]; then
    rm -f "$KEY_FILE"
    ok "Deleted local SSH key: $KEY_FILE"
  else
    ok "Local SSH key already absent: $KEY_FILE"
  fi
}

ensure_subnet_has_active_igw_route() {
  local subnet_id="$1"
  local vpc_id="$2"
  local igw_id="$3"
  local route_table_id current_gateway current_state

  route_table_id="$(aws_r ec2 describe-route-tables \
    --filters "Name=association.subnet-id,Values=$subnet_id" \
    --query 'RouteTables[0].RouteTableId' --output text 2>/dev/null || true)"

  if [ -z "$route_table_id" ] || [ "$route_table_id" = "None" ]; then
    route_table_id="$(aws_r ec2 describe-route-tables \
      --filters "Name=vpc-id,Values=$vpc_id" "Name=association.main,Values=true" \
      --query 'RouteTables[0].RouteTableId' --output text 2>/dev/null || true)"
  fi

  [ -n "$route_table_id" ] && [ "$route_table_id" != "None" ] \
    || die "Could not resolve a route table for subnet $subnet_id in VPC $vpc_id"

  current_gateway="$(aws_r ec2 describe-route-tables \
    --route-table-ids "$route_table_id" \
    --query 'RouteTables[0].Routes[?DestinationCidrBlock==`0.0.0.0/0`][0].GatewayId' \
    --output text 2>/dev/null || true)"
  current_state="$(aws_r ec2 describe-route-tables \
    --route-table-ids "$route_table_id" \
    --query 'RouteTables[0].Routes[?DestinationCidrBlock==`0.0.0.0/0`][0].State' \
    --output text 2>/dev/null || true)"

  if [ "$current_gateway" = "$igw_id" ] && [ "$current_state" = "active" ]; then
    ok "Public route is active on $route_table_id via $igw_id"
    return
  fi

  if [ -n "$current_gateway" ] && [ "$current_gateway" != "None" ]; then
    warn "Repairing default route on $route_table_id (current gateway: $current_gateway, state: ${current_state:-unknown})"
    aws_r ec2 replace-route \
      --route-table-id "$route_table_id" \
      --destination-cidr-block "0.0.0.0/0" \
      --gateway-id "$igw_id" > /dev/null
    ok "Default route repaired on $route_table_id → $igw_id"
    return
  fi

  warn "Creating default route on $route_table_id → $igw_id"
  aws_r ec2 create-route \
    --route-table-id "$route_table_id" \
    --destination-cidr-block "0.0.0.0/0" \
    --gateway-id "$igw_id" > /dev/null
  ok "Default route created on $route_table_id → $igw_id"
}

print_tunnel_diagnostics() {
  local bastion_json bastion_vpc bastion_subnet bastion_sgs

  printf '\n\033[1;33mTunnel diagnostics\033[0m\n' >&2
  printf '  Bastion instance : %s\n' "${BASTION_INSTANCE_ID:-unknown}" >&2
  printf '  Bastion public IP: %s\n' "${BASTION_IP:-unknown}" >&2
  printf '  SSH key          : %s\n' "${KEY_FILE:-unknown}" >&2
  printf '  SSH log          : %s\n' "$SSH_LOG_FILE" >&2

  if [ -f "$SSH_LOG_FILE" ]; then
    printf '\n%s\n' "--- ssh stderr (tail -n 40) ---" >&2
    tail -n 40 "$SSH_LOG_FILE" >&2 || true
  fi

  if [ -z "${BASTION_INSTANCE_ID:-}" ]; then
    return
  fi

  bastion_json="$(aws_r ec2 describe-instances \
    --instance-ids "$BASTION_INSTANCE_ID" \
    --query 'Reservations[0].Instances[0].{VpcId:VpcId,SubnetId:SubnetId,PublicIpAddress:PublicIpAddress,State:State.Name,SecurityGroupIds:SecurityGroups[*].GroupId,SecurityGroupNames:SecurityGroups[*].GroupName}' \
    --output json 2>/dev/null || true)"

  if [ -n "$bastion_json" ]; then
    printf '\n%s\n' "--- bastion instance ---" >&2
    printf '%s\n' "$bastion_json" >&2
  fi

  bastion_vpc="$(aws_r ec2 describe-instances \
    --instance-ids "$BASTION_INSTANCE_ID" \
    --query 'Reservations[0].Instances[0].VpcId' \
    --output text 2>/dev/null || true)"
  bastion_subnet="$(aws_r ec2 describe-instances \
    --instance-ids "$BASTION_INSTANCE_ID" \
    --query 'Reservations[0].Instances[0].SubnetId' \
    --output text 2>/dev/null || true)"
  bastion_sgs="$(aws_r ec2 describe-instances \
    --instance-ids "$BASTION_INSTANCE_ID" \
    --query 'Reservations[0].Instances[0].SecurityGroups[*].GroupId' \
    --output text 2>/dev/null || true)"

  if [ -n "$bastion_subnet" ] && [ "$bastion_subnet" != "None" ]; then
    printf '\n%s\n' "--- bastion subnet ---" >&2
    aws_r ec2 describe-subnets \
      --subnet-ids "$bastion_subnet" \
      --query 'Subnets[0].{SubnetId:SubnetId,VpcId:VpcId,AvailabilityZone:AvailabilityZone,CidrBlock:CidrBlock,MapPublicIpOnLaunch:MapPublicIpOnLaunch,Name:Tags[?Key==`Name`].Value|[0]}' \
      --output json >&2 || true

    printf '\n%s\n' "--- route tables affecting bastion subnet/VPC ---" >&2
    aws_r ec2 describe-route-tables \
      --filters "Name=vpc-id,Values=$bastion_vpc" \
      --query "RouteTables[?Associations[?SubnetId=='$bastion_subnet'] || Associations[?Main==\`true\`]].{RouteTableId:RouteTableId,Associations:Associations[*].{SubnetId:SubnetId,Main:Main},Routes:Routes[*].{DestinationCidrBlock:DestinationCidrBlock,GatewayId:GatewayId,NatGatewayId:NatGatewayId,State:State}}" \
      --output json >&2 || true
  fi

  if [ -n "$bastion_sgs" ] && [ "$bastion_sgs" != "None" ]; then
    printf '\n%s\n' "--- bastion security groups ---" >&2
    aws_r ec2 describe-security-groups \
      --group-ids $bastion_sgs \
      --query 'SecurityGroups[*].{GroupId:GroupId,GroupName:GroupName,VpcId:VpcId,Inbound:IpPermissions,Outbound:IpPermissionsEgress}' \
      --output json >&2 || true
  fi
}

confirm_destroy() {
  if [ "${CONFIRM_DESTROY:-}" = "DELETE" ]; then
    return
  fi

  if [ -t 0 ]; then
    printf '\nThis will delete the AWS RDS test environment created by this script in %s.\n' "$REGION"
    printf 'Type DELETE to continue: '
    read -r confirm
    [ "$confirm" = "DELETE" ] || die "Destroy cancelled"
    return
  fi

  die "Destroy mode requires confirmation. Re-run with CONFIRM_DESTROY=DELETE DESTROY=true $0"
}

destroy_stack() {
  confirm_destroy

  log "Destroy mode enabled — deleting AWS resources created by this script"

  local bastion_info bastion_id bastion_state
  bastion_info="$(aws_r ec2 describe-instances \
    --filters \
      "Name=tag:Name,Values=$BASTION_NAME" \
      "Name=instance-state-name,Values=pending,running,stopping,stopped,shutting-down" \
    --query 'Reservations[0].Instances[0].[InstanceId,State.Name]' \
    --output text 2>/dev/null || echo "None")"
  bastion_id="$(echo "$bastion_info" | awk '{print $1}')"
  bastion_state="$(echo "$bastion_info" | awk '{print $2}')"

  if [ -n "$bastion_id" ] && [ "$bastion_id" != "None" ]; then
    warn "Deleting bastion instance: $bastion_id ($bastion_state)"
    aws_r ec2 terminate-instances --instance-ids "$bastion_id" > /dev/null || true
    aws_r ec2 wait instance-terminated --instance-ids "$bastion_id" || true
    ok "Bastion deleted: $bastion_id"
  else
    ok "Bastion already absent"
  fi

  if aws_r ec2 describe-key-pairs --key-names "$KEY_NAME" > /dev/null 2>&1; then
    aws_r ec2 delete-key-pair --key-name "$KEY_NAME"
    ok "Deleted EC2 key pair: $KEY_NAME"
  else
    ok "EC2 key pair already absent: $KEY_NAME"
  fi
  delete_local_key_if_present

  local rds_status
  rds_status="$(aws_r rds describe-db-instances \
    --db-instance-identifier "$RDS_INSTANCE_ID" \
    --query 'DBInstances[0].DBInstanceStatus' --output text 2>/dev/null || echo "not-found")"
  case "$rds_status" in
    available|creating|modifying|backing-up|rebooting|starting|stopping|stopped)
      warn "Deleting RDS instance: $RDS_INSTANCE_ID ($rds_status)"
      aws_r rds delete-db-instance \
        --db-instance-identifier "$RDS_INSTANCE_ID" \
        --skip-final-snapshot \
        --delete-automated-backups > /dev/null
      aws_r rds wait db-instance-deleted --db-instance-identifier "$RDS_INSTANCE_ID" || true
      ok "RDS instance deleted: $RDS_INSTANCE_ID"
      ;;
    deleting)
      warn "RDS instance is already deleting — waiting for completion"
      aws_r rds wait db-instance-deleted --db-instance-identifier "$RDS_INSTANCE_ID" || true
      ok "RDS instance deleted: $RDS_INSTANCE_ID"
      ;;
    not-found|None|"")
      ok "RDS instance already absent: $RDS_INSTANCE_ID"
      ;;
    *)
      die "RDS instance '$RDS_INSTANCE_ID' is in unexpected state '$rds_status'"
      ;;
  esac

  if aws_r rds describe-db-subnet-groups \
       --db-subnet-group-name "$DB_SUBNET_GROUP" > /dev/null 2>&1; then
    aws_r rds delete-db-subnet-group --db-subnet-group-name "$DB_SUBNET_GROUP"
    ok "Deleted DB subnet group: $DB_SUBNET_GROUP"
  else
    ok "DB subnet group already absent: $DB_SUBNET_GROUP"
  fi

  local vpc_id
  vpc_id="$(aws_r ec2 describe-vpcs \
    --filters "Name=tag:Name,Values=$VPC_NAME" \
    --query 'Vpcs[0].VpcId' --output text)"

  if [ "$vpc_id" = "None" ] || [ -z "$vpc_id" ]; then
    ok "VPC already absent: $VPC_NAME"
    return
  fi

  local rds_sg_id bastion_sg_id
  rds_sg_id="$(aws_r ec2 describe-security-groups \
    --filters "Name=vpc-id,Values=$vpc_id" "Name=group-name,Values=$RDS_SG_NAME" \
    --query 'SecurityGroups[0].GroupId' --output text)"
  bastion_sg_id="$(aws_r ec2 describe-security-groups \
    --filters "Name=vpc-id,Values=$vpc_id" "Name=group-name,Values=$BASTION_SG_NAME" \
    --query 'SecurityGroups[0].GroupId' --output text)"

  if [ "$rds_sg_id" != "None" ] && [ -n "$rds_sg_id" ]; then
    aws_r ec2 delete-security-group --group-id "$rds_sg_id" > /dev/null || true
    ok "Deleted security group: $RDS_SG_NAME"
  else
    ok "Security group already absent: $RDS_SG_NAME"
  fi

  if [ "$bastion_sg_id" != "None" ] && [ -n "$bastion_sg_id" ]; then
    aws_r ec2 delete-security-group --group-id "$bastion_sg_id" > /dev/null || true
    ok "Deleted security group: $BASTION_SG_NAME"
  else
    ok "Security group already absent: $BASTION_SG_NAME"
  fi

  local public_rtb_id assoc_ids
  public_rtb_id="$(aws_r ec2 describe-route-tables \
    --filters "Name=vpc-id,Values=$vpc_id" "Name=tag:Name,Values=batch-test-public-rtb" \
    --query 'RouteTables[0].RouteTableId' --output text)"
  if [ "$public_rtb_id" != "None" ] && [ -n "$public_rtb_id" ]; then
    assoc_ids="$(aws_r ec2 describe-route-tables \
      --route-table-ids "$public_rtb_id" \
      --query 'RouteTables[0].Associations[?Main==`false`].RouteTableAssociationId' \
      --output text)"
    for assoc_id in $assoc_ids; do
      [ -n "$assoc_id" ] && [ "$assoc_id" != "None" ] || continue
      aws_r ec2 disassociate-route-table --association-id "$assoc_id" > /dev/null || true
    done
    aws_r ec2 delete-route-table --route-table-id "$public_rtb_id" > /dev/null || true
    ok "Deleted route table: batch-test-public-rtb"
  else
    ok "Route table already absent: batch-test-public-rtb"
  fi

  local subnet_id
  for subnet_name in batch-test-public-1 batch-test-private-1 batch-test-private-2; do
    subnet_id="$(aws_r ec2 describe-subnets \
      --filters "Name=vpc-id,Values=$vpc_id" "Name=tag:Name,Values=$subnet_name" \
      --query 'Subnets[0].SubnetId' --output text)"
    if [ "$subnet_id" != "None" ] && [ -n "$subnet_id" ]; then
      aws_r ec2 delete-subnet --subnet-id "$subnet_id" > /dev/null || true
      ok "Deleted subnet: $subnet_name"
    else
      ok "Subnet already absent: $subnet_name"
    fi
  done

  local igw_id
  igw_id="$(aws_r ec2 describe-internet-gateways \
    --filters "Name=attachment.vpc-id,Values=$vpc_id" \
    --query 'InternetGateways[0].InternetGatewayId' --output text)"
  if [ "$igw_id" != "None" ] && [ -n "$igw_id" ]; then
    aws_r ec2 detach-internet-gateway --internet-gateway-id "$igw_id" --vpc-id "$vpc_id" > /dev/null || true
    aws_r ec2 delete-internet-gateway --internet-gateway-id "$igw_id" > /dev/null || true
    ok "Deleted internet gateway: $igw_id"
  else
    ok "Internet gateway already absent"
  fi

  aws_r ec2 delete-vpc --vpc-id "$vpc_id" > /dev/null || true
  ok "Deleted VPC: $VPC_NAME ($vpc_id)"

  cat <<EOF

══════════════════════════════════════════════════════
  RDS Source Deleted
══════════════════════════════════════════════════════
  Region : $REGION
  VPC    : $VPC_NAME
  RDS    : $RDS_INSTANCE_ID
  Bastion: $BASTION_NAME
══════════════════════════════════════════════════════
EOF
}

# ── Pre-flight checks ─────────────────────────────────────────────────────────
command -v aws  >/dev/null 2>&1 || die "AWS CLI not found. See setup instructions at the bottom of this script."

if [ "${DESTROY:-false}" = "true" ]; then
  destroy_stack
  exit 0
fi

command -v psql >/dev/null 2>&1 || die "psql not found. Install: brew install postgresql  OR  apt install postgresql-client"

# ── Resolve seed file from SEED_BATCH ─────────────────────────────────────────
# SEED_BATCH=A   → Batch A only (schema + full-load rows + incremental baseline)
# SEED_BATCH=B   → Batch B only (new/updated incremental rows — upsert, no truncate)
# SEED_BATCH=all → Both batches combined in one file (default)
case "${SEED_BATCH:-all}" in
  [Aa])
    SEED_SQL="$SOURCE_DATA_DIR/rds_postgres_source_seed_batch_a.sql"
    SEED_DESC="Batch A — schema + full-load rows + incremental baseline"
    ;;
  [Bb])
    SEED_SQL="$SOURCE_DATA_DIR/rds_postgres_source_seed_batch_b.sql"
    SEED_DESC="Batch B — new/updated incremental rows (upsert, no truncate)"
    ;;
  all)
    SEED_SQL="$SOURCE_DATA_DIR/rds_postgres_source_seed.sql"
    SEED_DESC="All rows — Batch A + Batch B combined"
    ;;
  *)
    die "SEED_BATCH must be 'A', 'B', or 'all' (got: ${SEED_BATCH})"
    ;;
esac
[ -f "$SEED_SQL" ] || die "Seed SQL not found: $SEED_SQL"

# ── Password ──────────────────────────────────────────────────────────────────
if [ -z "${RDS_PASSWORD:-}" ]; then
  read -rsp "Enter RDS master password (min 8 chars, no / @ \" spaces): " RDS_PASSWORD
  echo
fi
[ "${#RDS_PASSWORD}" -lt 8 ] && die "Password must be at least 8 characters"

# ── VPC ───────────────────────────────────────────────────────────────────────
log "VPC: $VPC_NAME"

VPC_ID="$(aws_r ec2 describe-vpcs \
  --filters "Name=tag:Name,Values=$VPC_NAME" \
  --query 'Vpcs[0].VpcId' --output text)"

if [ "$VPC_ID" = "None" ] || [ -z "$VPC_ID" ]; then
  VPC_ID="$(aws_r ec2 create-vpc \
    --cidr-block "$VPC_CIDR" \
    --query 'Vpc.VpcId' --output text)"
  aws_r ec2 create-tags --resources "$VPC_ID" --tags "Key=Name,Value=$VPC_NAME"
  # Both settings must be on for RDS endpoints to resolve inside the VPC
  aws_r ec2 modify-vpc-attribute --vpc-id "$VPC_ID" --enable-dns-support   "{\"Value\":true}"
  aws_r ec2 modify-vpc-attribute --vpc-id "$VPC_ID" --enable-dns-hostnames "{\"Value\":true}"
  ok "Created VPC: $VPC_ID"
else
  ok "Reusing VPC: $VPC_ID"
fi

# ── Internet Gateway ──────────────────────────────────────────────────────────
log "Internet Gateway"

IGW_ID="$(aws_r ec2 describe-internet-gateways \
  --filters "Name=attachment.vpc-id,Values=$VPC_ID" \
  --query 'InternetGateways[0].InternetGatewayId' --output text)"

if [ "$IGW_ID" = "None" ] || [ -z "$IGW_ID" ]; then
  IGW_ID="$(aws_r ec2 create-internet-gateway \
    --query 'InternetGateway.InternetGatewayId' --output text)"
  aws_r ec2 attach-internet-gateway --internet-gateway-id "$IGW_ID" --vpc-id "$VPC_ID"
  ok "Created + attached IGW: $IGW_ID"
else
  ok "Reusing IGW: $IGW_ID"
fi

# ── Public Subnet + Route Table ───────────────────────────────────────────────
# Strategy: Name tag wildcard "*public*" first (catches VPC-wizard-created subnets),
# then map-public-ip-on-launch=true as fallback, then create as last resort.
log "Public subnet (AZ: $AZ1)"

# Try: Name tag contains "public", in AZ1
PUBLIC_SUBNET_ID="$(aws_r ec2 describe-subnets \
  --filters \
    "Name=vpc-id,Values=$VPC_ID" \
    "Name=tag:Name,Values=*public*" \
    "Name=availability-zone,Values=$AZ1" \
  --query 'Subnets[0].SubnetId' --output text)"

# Try: any subnet with Name containing "public" in the VPC (any AZ)
if [ "$PUBLIC_SUBNET_ID" = "None" ] || [ -z "$PUBLIC_SUBNET_ID" ]; then
  PUBLIC_SUBNET_ID="$(aws_r ec2 describe-subnets \
    --filters \
      "Name=vpc-id,Values=$VPC_ID" \
      "Name=tag:Name,Values=*public*" \
    --query 'Subnets[0].SubnetId' --output text)"
fi

# Try: map-public-ip-on-launch=true
if [ "$PUBLIC_SUBNET_ID" = "None" ] || [ -z "$PUBLIC_SUBNET_ID" ]; then
  PUBLIC_SUBNET_ID="$(aws_r ec2 describe-subnets \
    --filters \
      "Name=vpc-id,Values=$VPC_ID" \
      "Name=map-public-ip-on-launch,Values=true" \
    --query 'Subnets[0].SubnetId' --output text)"
fi

if [ "$PUBLIC_SUBNET_ID" = "None" ] || [ -z "$PUBLIC_SUBNET_ID" ]; then
  # No public subnet at all — create one with our CIDR
  PUBLIC_SUBNET_ID="$(aws_r ec2 create-subnet \
    --vpc-id "$VPC_ID" --cidr-block "$PUBLIC_CIDR" \
    --availability-zone "$AZ1" \
    --query 'Subnet.SubnetId' --output text)"
  aws_r ec2 create-tags --resources "$PUBLIC_SUBNET_ID" \
    --tags "Key=Name,Value=batch-test-public-1"
  aws_r ec2 modify-subnet-attribute \
    --subnet-id "$PUBLIC_SUBNET_ID" --map-public-ip-on-launch
  ok "Created public subnet: $PUBLIC_SUBNET_ID"

  # Route table with default route to IGW
  PUBLIC_RTB_ID="$(aws_r ec2 create-route-table \
    --vpc-id "$VPC_ID" --query 'RouteTable.RouteTableId' --output text)"
  aws_r ec2 create-tags --resources "$PUBLIC_RTB_ID" \
    --tags "Key=Name,Value=batch-test-public-rtb"
  aws_r ec2 create-route \
    --route-table-id "$PUBLIC_RTB_ID" \
    --destination-cidr-block "0.0.0.0/0" \
    --gateway-id "$IGW_ID" > /dev/null
  aws_r ec2 associate-route-table \
    --route-table-id "$PUBLIC_RTB_ID" \
    --subnet-id "$PUBLIC_SUBNET_ID" > /dev/null
  ok "Created public route table: $PUBLIC_RTB_ID"
else
  ok "Reusing public subnet: $PUBLIC_SUBNET_ID"
fi

ensure_subnet_has_active_igw_route "$PUBLIC_SUBNET_ID" "$VPC_ID" "$IGW_ID"

# ── Private Subnets ───────────────────────────────────────────────────────────
# Strategy: Name tag wildcard "*private*" per AZ, then map-public-ip-on-launch=false,
# then create as last resort.
log "Private subnets (RDS requires 2 AZs)"

PRIVATE_SUBNET1_ID="$(aws_r ec2 describe-subnets \
  --filters \
    "Name=vpc-id,Values=$VPC_ID" \
    "Name=tag:Name,Values=*private*" \
    "Name=availability-zone,Values=$AZ1" \
  --query 'Subnets[0].SubnetId' --output text)"

if [ "$PRIVATE_SUBNET1_ID" = "None" ] || [ -z "$PRIVATE_SUBNET1_ID" ]; then
  PRIVATE_SUBNET1_ID="$(aws_r ec2 describe-subnets \
    --filters \
      "Name=vpc-id,Values=$VPC_ID" \
      "Name=map-public-ip-on-launch,Values=false" \
      "Name=availability-zone,Values=$AZ1" \
    --query 'Subnets[0].SubnetId' --output text)"
fi

if [ "$PRIVATE_SUBNET1_ID" = "None" ] || [ -z "$PRIVATE_SUBNET1_ID" ]; then
  PRIVATE_SUBNET1_ID="$(aws_r ec2 create-subnet \
    --vpc-id "$VPC_ID" --cidr-block "$PRIVATE_CIDR1" \
    --availability-zone "$AZ1" \
    --query 'Subnet.SubnetId' --output text)"
  aws_r ec2 create-tags --resources "$PRIVATE_SUBNET1_ID" \
    --tags "Key=Name,Value=batch-test-private-1"
  ok "Created private subnet 1: $PRIVATE_SUBNET1_ID"
else
  ok "Reusing private subnet 1: $PRIVATE_SUBNET1_ID"
fi

PRIVATE_SUBNET2_ID="$(aws_r ec2 describe-subnets \
  --filters \
    "Name=vpc-id,Values=$VPC_ID" \
    "Name=tag:Name,Values=*private*" \
    "Name=availability-zone,Values=$AZ2" \
  --query 'Subnets[0].SubnetId' --output text)"

if [ "$PRIVATE_SUBNET2_ID" = "None" ] || [ -z "$PRIVATE_SUBNET2_ID" ]; then
  PRIVATE_SUBNET2_ID="$(aws_r ec2 describe-subnets \
    --filters \
      "Name=vpc-id,Values=$VPC_ID" \
      "Name=map-public-ip-on-launch,Values=false" \
      "Name=availability-zone,Values=$AZ2" \
    --query 'Subnets[0].SubnetId' --output text)"
fi

if [ "$PRIVATE_SUBNET2_ID" = "None" ] || [ -z "$PRIVATE_SUBNET2_ID" ]; then
  PRIVATE_SUBNET2_ID="$(aws_r ec2 create-subnet \
    --vpc-id "$VPC_ID" --cidr-block "$PRIVATE_CIDR2" \
    --availability-zone "$AZ2" \
    --query 'Subnet.SubnetId' --output text)"
  aws_r ec2 create-tags --resources "$PRIVATE_SUBNET2_ID" \
    --tags "Key=Name,Value=batch-test-private-2"
  ok "Created private subnet 2: $PRIVATE_SUBNET2_ID"
else
  ok "Reusing private subnet 2: $PRIVATE_SUBNET2_ID"
fi

# ── Security Groups ───────────────────────────────────────────────────────────
log "Security group: $BASTION_SG_NAME"

BASTION_SG_ID="$(aws_r ec2 describe-security-groups \
  --filters "Name=vpc-id,Values=$VPC_ID" "Name=group-name,Values=$BASTION_SG_NAME" \
  --query 'SecurityGroups[0].GroupId' --output text)"

if [ "$BASTION_SG_ID" = "None" ] || [ -z "$BASTION_SG_ID" ]; then
  BASTION_SG_ID="$(aws_r ec2 create-security-group \
    --group-name "$BASTION_SG_NAME" \
    --description "SSH inbound for batch-test bastion" \
    --vpc-id "$VPC_ID" \
    --query 'GroupId' --output text)"
  aws_r ec2 authorize-security-group-ingress \
    --group-id "$BASTION_SG_ID" \
    --protocol tcp --port 22 --cidr "0.0.0.0/0" > /dev/null
  ok "Created bastion-sg: $BASTION_SG_ID"
else
  ok "Reusing bastion-sg: $BASTION_SG_ID"
fi

log "Security group: $RDS_SG_NAME"

RDS_SG_ID="$(aws_r ec2 describe-security-groups \
  --filters "Name=vpc-id,Values=$VPC_ID" "Name=group-name,Values=$RDS_SG_NAME" \
  --query 'SecurityGroups[0].GroupId' --output text)"

if [ "$RDS_SG_ID" = "None" ] || [ -z "$RDS_SG_ID" ]; then
  RDS_SG_ID="$(aws_r ec2 create-security-group \
    --group-name "$RDS_SG_NAME" \
    --description "PostgreSQL from bastion for batch-test" \
    --vpc-id "$VPC_ID" \
    --query 'GroupId' --output text)"
  # Allow port 5432 from the bastion SG (not from a CIDR — tighter scope)
  aws_r ec2 authorize-security-group-ingress \
    --group-id "$RDS_SG_ID" \
    --protocol tcp --port "$RDS_PORT" \
    --source-group "$BASTION_SG_ID" > /dev/null
  ok "Created rds-sg: $RDS_SG_ID"
else
  ok "Reusing rds-sg: $RDS_SG_ID"
fi

# ── DB Subnet Group ───────────────────────────────────────────────────────────
log "DB subnet group: $DB_SUBNET_GROUP"

if ! aws_r rds describe-db-subnet-groups \
     --db-subnet-group-name "$DB_SUBNET_GROUP" > /dev/null 2>&1; then
  aws_r rds create-db-subnet-group \
    --db-subnet-group-name "$DB_SUBNET_GROUP" \
    --db-subnet-group-description "Private subnets for batch-test RDS" \
    --subnet-ids "$PRIVATE_SUBNET1_ID" "$PRIVATE_SUBNET2_ID" > /dev/null
  ok "Created DB subnet group: $DB_SUBNET_GROUP"
else
  ok "Reusing DB subnet group: $DB_SUBNET_GROUP"
fi

# ── RDS PostgreSQL 15 Instance ────────────────────────────────────────────────
log "RDS instance: $RDS_INSTANCE_ID"

RDS_STATUS="$(aws_r rds describe-db-instances \
  --db-instance-identifier "$RDS_INSTANCE_ID" \
  --query 'DBInstances[0].DBInstanceStatus' --output text 2>/dev/null || echo "not-found")"

RDS_CREATED=false

case "$RDS_STATUS" in
  "available")
    ok "RDS instance is available — reusing"
    ;;
  "creating"|"modifying"|"backing-up"|"rebooting"|"starting")
    warn "RDS is $RDS_STATUS — waiting for it to become available (up to 10 min)..."
    aws_r rds wait db-instance-available --db-instance-identifier "$RDS_INSTANCE_ID"
    ok "RDS instance is now available"
    ;;
  "not-found"|"None"|"")
    # Discover the latest available PostgreSQL 15.x version in this region
    PG_VERSION="$(aws_r rds describe-db-engine-versions \
      --engine postgres \
      --query "sort_by(DBEngineVersions[?starts_with(EngineVersion, '15.')], &EngineVersion)[-1].EngineVersion" \
      --output text)"
    [ -z "$PG_VERSION" ] || [ "$PG_VERSION" = "None" ] && die "Could not determine PostgreSQL 15 version in $REGION"
    ok "Using engine version: postgres $PG_VERSION"

    log "Creating RDS instance (db.t3.micro, free tier config)"
    aws_r rds create-db-instance \
      --db-instance-identifier "$RDS_INSTANCE_ID" \
      --db-instance-class db.t3.micro \
      --engine postgres \
      --engine-version "$PG_VERSION" \
      --master-username "$RDS_USER" \
      --master-user-password "$RDS_PASSWORD" \
      --db-name "$RDS_DB_NAME" \
      --allocated-storage 20 \
      --storage-type gp2 \
      --no-storage-encrypted \
      --no-publicly-accessible \
      --db-subnet-group-name "$DB_SUBNET_GROUP" \
      --vpc-security-group-ids "$RDS_SG_ID" \
      --backup-retention-period 0 \
      --no-multi-az \
      --no-auto-minor-version-upgrade \
      --no-deletion-protection > /dev/null
    warn "Waiting for RDS instance to be available (typically 5–8 min)..."
    aws_r rds wait db-instance-available --db-instance-identifier "$RDS_INSTANCE_ID"
    ok "RDS instance created"
    RDS_CREATED=true
    ;;
  "deleting"|"deleted"|"failed"|"incompatible-restore")
    die "RDS instance '$RDS_INSTANCE_ID' is in state '$RDS_STATUS'. Delete it fully and re-run."
    ;;
  *)
    die "RDS instance in unexpected state: $RDS_STATUS"
    ;;
esac

RDS_ENDPOINT="$(aws_r rds describe-db-instances \
  --db-instance-identifier "$RDS_INSTANCE_ID" \
  --query 'DBInstances[0].Endpoint.Address' --output text)"
ok "RDS endpoint: $RDS_ENDPOINT"

# ── EC2 Key Pair ──────────────────────────────────────────────────────────────
log "EC2 key pair: $KEY_NAME"

KEY_EXISTS="$(aws_r ec2 describe-key-pairs \
  --filters "Name=key-name,Values=$KEY_NAME" \
  --query 'KeyPairs[0].KeyName' --output text 2>/dev/null || echo "None")"

if [ "$KEY_EXISTS" = "None" ] || [ -z "$KEY_EXISTS" ]; then
  aws_r ec2 create-key-pair \
    --key-name "$KEY_NAME" \
    --key-type ed25519 \
    --query 'KeyMaterial' \
    --output text > "$KEY_FILE"
  chmod 400 "$KEY_FILE"
  ok "Key pair created — saved to $KEY_FILE"
else
  if [ ! -f "$KEY_FILE" ]; then
    die "Key pair '$KEY_NAME' exists in AWS but $KEY_FILE not found locally.\nIf your key is in a different location, re-run with:\n  SSH_KEY_FILE=/path/to/your/key.pem RDS_PASSWORD=... $0\nOr delete the key pair in AWS to regenerate it:\n  aws --region $REGION ec2 delete-key-pair --key-name $KEY_NAME"
  fi
  ok "Reusing key pair: $KEY_NAME (local key: $KEY_FILE)"
fi

# ── EC2 Bastion ───────────────────────────────────────────────────────────────
log "EC2 bastion: $BASTION_NAME"

# Read state of any non-terminated instance with this name
BASTION_INFO="$(aws_r ec2 describe-instances \
  --filters \
    "Name=tag:Name,Values=$BASTION_NAME" \
    "Name=instance-state-name,Values=pending,running,stopping,stopped" \
  --query 'Reservations[0].Instances[0].[InstanceId,State.Name]' \
  --output text 2>/dev/null || echo "None")"

BASTION_INSTANCE_ID="$(echo "$BASTION_INFO" | awk '{print $1}')"
BASTION_STATE="$(echo "$BASTION_INFO" | awk '{print $2}')"

case "$BASTION_STATE" in
  "running")
    ok "Bastion already running: $BASTION_INSTANCE_ID"
    ;;
  "stopped")
    warn "Bastion is stopped — starting it..."
    aws_r ec2 start-instances --instance-ids "$BASTION_INSTANCE_ID" > /dev/null
    aws_r ec2 wait instance-running --instance-ids "$BASTION_INSTANCE_ID"
    ok "Bastion started: $BASTION_INSTANCE_ID"
    ;;
  "pending"|"stopping")
    warn "Bastion is $BASTION_STATE — waiting..."
    aws_r ec2 wait instance-running --instance-ids "$BASTION_INSTANCE_ID"
    ok "Bastion now running: $BASTION_INSTANCE_ID"
    ;;
  "None"|""|*)
    # Resolve latest Amazon Linux 2023 x86_64 AMI — must match t3.micro (x86_64, not ARM)
    BASTION_AMI="$(aws_r ssm get-parameter \
      --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
      --query 'Parameter.Value' --output text)"
    ok "Using AMI: $BASTION_AMI (Amazon Linux 2023 x86_64)"

    log "Creating bastion host ($BASTION_INSTANCE_TYPE — free tier eligible)"
    BASTION_INSTANCE_ID="$(aws_r ec2 run-instances \
      --image-id "$BASTION_AMI" \
      --instance-type "$BASTION_INSTANCE_TYPE" \
      --key-name "$KEY_NAME" \
      --subnet-id "$PUBLIC_SUBNET_ID" \
      --security-group-ids "$BASTION_SG_ID" \
      --associate-public-ip-address \
      --block-device-mappings \
        '[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":8,"VolumeType":"gp2","DeleteOnTermination":true}}]' \
      --tag-specifications \
        "ResourceType=instance,Tags=[{Key=Name,Value=$BASTION_NAME}]" \
      --query 'Instances[0].InstanceId' --output text)"
    warn "Waiting for bastion to start..."
    aws_r ec2 wait instance-running --instance-ids "$BASTION_INSTANCE_ID"
    # Give sshd a moment to come up after the OS boots
    warn "Waiting 30s for sshd to start on the bastion..."
    sleep 30
    ok "Bastion created: $BASTION_INSTANCE_ID"
    ;;
esac

BASTION_IP="$(aws_r ec2 describe-instances \
  --instance-ids "$BASTION_INSTANCE_ID" \
  --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)"
ok "Bastion public IP: $BASTION_IP"

# ── Seed Test Data ────────────────────────────────────────────────────────────
TUNNEL_PID=""

cleanup_tunnel() {
  if [ -n "$TUNNEL_PID" ] && kill -0 "$TUNNEL_PID" 2>/dev/null; then
    kill "$TUNNEL_PID" 2>/dev/null || true
  fi
}
trap cleanup_tunnel EXIT INT TERM

# Seed by default every run. Set SKIP_SEED=true to skip (e.g. infra-only runs).
if [ "${SKIP_SEED:-false}" != "true" ]; then
  log "Seeding: $SEED_DESC"

  log "Opening tunnel: localhost:$LOCAL_TUNNEL_PORT → $RDS_ENDPOINT:$RDS_PORT via $BASTION_IP"
  ssh -i "$KEY_FILE" \
    -o StrictHostKeyChecking=no \
    -o UserKnownHostsFile=/dev/null \
    -o ExitOnForwardFailure=yes \
    -o ServerAliveInterval=15 \
    -L "${LOCAL_TUNNEL_PORT}:${RDS_ENDPOINT}:${RDS_PORT}" \
    -N \
    "ec2-user@${BASTION_IP}" \
    > /dev/null 2>"$SSH_LOG_FILE" &
  TUNNEL_PID=$!

  # Poll until the local port is accepting connections (max 30s)
  WAITED=0
  until nc -z 127.0.0.1 "$LOCAL_TUNNEL_PORT" 2>/dev/null; do
    sleep 1
    WAITED=$((WAITED + 1))
    if [ $WAITED -ge 30 ]; then
      cleanup_tunnel
      print_tunnel_diagnostics
      die "Tunnel did not come up after 30s. See tunnel diagnostics above."
    fi
  done
  ok "Tunnel is up"

  log "Running seed SQL"
  PGPASSWORD="$RDS_PASSWORD" psql \
    --host=127.0.0.1 \
    --port="$LOCAL_TUNNEL_PORT" \
    --username="$RDS_USER" \
    --dbname="$RDS_DB_NAME" \
    --file="$SEED_SQL" \
    --echo-errors \
    --set ON_ERROR_STOP=1

  ok "Test data seeded successfully"
  cleanup_tunnel
  rm -f "$SSH_LOG_FILE" 2>/dev/null || true
  trap - EXIT INT TERM
else
  ok "Skipping seed (SKIP_SEED=true)"
fi

# ── Summary ───────────────────────────────────────────────────────────────────
cat <<EOF

══════════════════════════════════════════════════════
  RDS Source Ready
══════════════════════════════════════════════════════
  Region       : $REGION
  RDS endpoint : $RDS_ENDPOINT
  Database     : $RDS_DB_NAME
  Username     : $RDS_USER
  Engine       : PostgreSQL 15
  Bastion IP   : $BASTION_IP
  SSH key      : $KEY_FILE

  Manual connection:
    ssh -i $KEY_FILE \\
        -L 5432:$RDS_ENDPOINT:5432 \\
        -N ec2-user@$BASTION_IP
    psql -h 127.0.0.1 -p 5432 -U $RDS_USER -d $RDS_DB_NAME

  Stop bastion when done (free tier = 750 hrs/month; stop to preserve hours):
    aws --region $REGION ec2 stop-instances \\
        --instance-ids $BASTION_INSTANCE_ID
══════════════════════════════════════════════════════
EOF
