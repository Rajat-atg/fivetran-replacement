from __future__ import annotations

import base64
import io
import ipaddress
import re
import textwrap
import time
from typing import Any

from botocore.exceptions import ClientError

from app.services.aws_federation import build_boto3_client

try:
    import paramiko
except ModuleNotFoundError:  # Optional dependency; only required for bastion SSH key operations.
    paramiko = None


def get_jump_host_usage(db_conn, jump_host_id: str) -> dict[str, Any]:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*)::int,
                ARRAY_REMOVE(ARRAY_AGG(name ORDER BY name), NULL),
                ARRAY_REMOVE(
                    ARRAY_AGG(
                        DISTINCT COALESCE(
                            tunnel_target_host_override,
                            split_part(split_part(jdbc_url, '://', 2), '/', 1)
                        )
                    ),
                    NULL
                ),
                ARRAY_REMOVE(
                    ARRAY_AGG(
                        DISTINCT COALESCE(NULLIF(split_part(jdbc_url, '/', 4), ''), name)
                    ),
                    NULL
                )
            FROM batch_connection_runtime
            WHERE jump_bastion_id = %s::uuid
              AND status = 'active'
            """,
            (jump_host_id,),
        )
        row = cur.fetchone() or (0, [], [], [])
    db_hosts = sorted({str(v).split("?")[0] for v in (row[2] or []) if v})
    db_names = sorted({str(v).split("?")[0] for v in (row[3] or []) if v})
    usage_databases = [f"{host}/{name}" for host in db_hosts for name in db_names] if db_names else db_hosts
    return {
        "usage_connection_count": int(row[0] or 0),
        "usage_connection_names": [str(v) for v in (row[1] or []) if v],
        "usage_databases": usage_databases,
    }


def load_jump_host_record(db_conn, jump_host_id: str) -> dict[str, Any] | None:
    with db_conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                jh.jump_host_id::text,
                jh.env_id::text,
                e.name AS environment_name,
                jh.name,
                jh.network_provider,
                jh.network_region,
                jh.network_account_id,
                jh.control_plane_auth_mode,
                jh.control_plane_role_arn,
                jh.host,
                jh.port,
                jh.username,
                jh.private_key_secret_ref,
                jh.instance_id,
                jh.instance_type,
                jh.vpc_id,
                jh.subnet_id,
                jh.security_group_id,
                jh.status,
                jh.health_status,
                jh.notes,
                jh.created_at,
                jh.updated_at
            FROM batch_jump_host jh
            JOIN environments e ON e.env_id = jh.env_id
            WHERE jh.jump_host_id = %s::uuid
            """,
            (jump_host_id,),
        )
        row = cur.fetchone()
    if not row:
        return None
    keys = [
        "jump_host_id", "env_id", "environment_name", "name", "network_provider", "network_region",
        "network_account_id", "control_plane_auth_mode", "control_plane_role_arn",
        "host", "port", "username", "private_key_secret_ref", "instance_id",
        "instance_type", "vpc_id", "subnet_id", "security_group_id", "status",
        "health_status", "notes", "created_at", "updated_at",
    ]
    return dict(zip(keys, row))


def _slugify_name(value: str, *, default: str) -> str:
    cleaned = re.sub(r"[^a-z0-9]+", "-", (value or "").strip().lower()).strip("-")
    return cleaned or default


def _normalize_bastion_env_name(environment_name: str) -> str:
    normalized = (environment_name or "").strip().lower()
    if normalized in {"prod", "production"}:
        return "prod"
    if normalized in {"stage", "staging"}:
        return "stage"
    if normalized in {"dev", "development"}:
        return "dev"
    if "prod" in normalized:
        return "prod"
    if "stage" in normalized:
        return "stage"
    if "dev" in normalized:
        return "dev"
    return _slugify_name(normalized, default="dev")


def _build_bastion_instance_name(jump_host: dict[str, Any]) -> str:
    env_name = _normalize_bastion_env_name(str(jump_host.get("environment_name") or ""))
    logical_name = _slugify_name(str(jump_host.get("name") or ""), default="batch-bastion")
    return f"extfr-batch-bastion-{env_name}-{logical_name}"


def _build_bastion_tags(jump_host: dict[str, Any]) -> list[dict[str, str]]:
    return [
        {"Key": "Name", "Value": _build_bastion_instance_name(jump_host)},
        {"Key": "ManagedBy", "Value": "ext-fr-event-streaming"},
        {"Key": "ResourceType", "Value": "batch-bastion"},
        {"Key": "Env", "Value": _normalize_bastion_env_name(str(jump_host.get("environment_name") or ""))},
        {"Key": "EnvId", "Value": str(jump_host.get("env_id") or "")},
        {"Key": "JumpHostId", "Value": str(jump_host.get("jump_host_id") or "")},
        {"Key": "LogicalName", "Value": _slugify_name(str(jump_host.get("name") or ""), default="batch-bastion")},
    ]


def generate_jump_host_ssh_keypair() -> tuple[str, str]:
    if paramiko is None:
        raise RuntimeError("paramiko is required for bastion SSH key generation")
    key = paramiko.RSAKey.generate(bits=4096)
    private_buf = io.StringIO()
    key.write_private_key(private_buf)
    public_key = f"{key.get_name()} {key.get_base64()}"
    return private_buf.getvalue(), public_key


def public_key_from_private_pem(private_key_pem: str) -> str:
    if paramiko is None:
        raise RuntimeError("paramiko is required for bastion SSH key parsing")
    key = paramiko.RSAKey.from_private_key(io.StringIO(private_key_pem))
    return f"{key.get_name()} {key.get_base64()}"


def _build_cloud_init_user_data(*, username: str, public_key: str) -> str:
    user = (username or "ec2-user").strip() or "ec2-user"
    return textwrap.dedent(
        f"""\
        #cloud-config
        ssh_pwauth: false
        bootcmd:
          - mkdir -p /home/{user}/.ssh
          - chown {user}:{user} /home/{user}/.ssh
          - chmod 700 /home/{user}/.ssh
        write_files:
          - path: /home/{user}/.ssh/authorized_keys
            owner: {user}:{user}
            permissions: '0600'
            content: |
              {public_key}
        runcmd:
          - chown {user}:{user} /home/{user}/.ssh
          - chown {user}:{user} /home/{user}/.ssh/authorized_keys
          - chmod 700 /home/{user}/.ssh
          - chmod 600 /home/{user}/.ssh/authorized_keys
          - restorecon -Rv /home/{user}/.ssh || true
        """
    )


def _describe_instance(ec2, instance_id: str) -> dict[str, Any]:
    reservations = ec2.describe_instances(InstanceIds=[instance_id]).get("Reservations", [])
    instances = [inst for res in reservations for inst in res.get("Instances", [])]
    if not instances:
        raise ValueError(f"EC2 instance '{instance_id}' not found")
    return instances[0]


def _instance_host(instance: dict[str, Any]) -> str | None:
    return instance.get("PublicIpAddress") or instance.get("PrivateIpAddress")


def start_jump_host_instance(jump_host: dict[str, Any]) -> dict[str, Any]:
    ec2 = boto3_ec2_for_jump_host(jump_host)
    instance_id = str(jump_host.get("instance_id") or "").strip()
    if not instance_id:
        raise ValueError("instance_id is required to start a jump host")

    instance = _describe_instance(ec2, instance_id)
    state = str(instance.get("State", {}).get("Name") or "").strip().lower()
    if state in {"shutting-down", "terminated"}:
        raise ValueError(f"EC2 instance '{instance_id}' cannot be started from state '{state}'")
    if state == "stopped":
        ec2.start_instances(InstanceIds=[instance_id])
        ec2.get_waiter("instance_running").wait(InstanceIds=[instance_id])
        instance = _describe_instance(ec2, instance_id)
    elif state == "pending":
        ec2.get_waiter("instance_running").wait(InstanceIds=[instance_id])
        instance = _describe_instance(ec2, instance_id)

    return {
        "ok": True,
        "instance_id": instance_id,
        "state": str(instance.get("State", {}).get("Name") or "running"),
        "host": _instance_host(instance),
        "private_ip": instance.get("PrivateIpAddress"),
        "username": str(jump_host.get("username") or "ec2-user"),
    }


def stop_jump_host_instance(jump_host: dict[str, Any]) -> dict[str, Any]:
    ec2 = boto3_ec2_for_jump_host(jump_host)
    instance_id = str(jump_host.get("instance_id") or "").strip()
    if not instance_id:
        raise ValueError("instance_id is required to stop a jump host")

    instance = _describe_instance(ec2, instance_id)
    state = str(instance.get("State", {}).get("Name") or "").strip().lower()
    if state in {"shutting-down", "terminated"}:
        return {"ok": True, "instance_id": instance_id, "state": state}
    if state != "stopped":
        ec2.stop_instances(InstanceIds=[instance_id])
        ec2.get_waiter("instance_stopped").wait(InstanceIds=[instance_id])
        state = "stopped"

    return {"ok": True, "instance_id": instance_id, "state": state}


def boto3_ec2_for_jump_host(jump_host: dict[str, Any]):
    role_arn = str(jump_host.get("control_plane_role_arn") or "").strip()
    region = str(jump_host.get("network_region") or "").strip()
    oidc_audience = str(jump_host.get("oidc_audience") or "").strip() or None
    project_id = str(jump_host.get("gcp_project_id") or "").strip() or None
    if not role_arn or not region:
        raise ValueError("control_plane_role_arn and network_region are required for AWS actions")
    return build_boto3_client(
        "ec2",
        region_name=region,
        role_arn=role_arn,
        audience=oidc_audience,
        project_id=project_id,
    )


def _ensure_public_subnet_route(ec2, *, vpc_id: str, subnet_id: str, route_table_name: str) -> tuple[str, str]:
    igws = ec2.describe_internet_gateways(
        Filters=[{"Name": "attachment.vpc-id", "Values": [vpc_id]}]
    ).get("InternetGateways", [])
    if not igws:
        igw_id = ec2.create_internet_gateway()["InternetGateway"]["InternetGatewayId"]
        ec2.attach_internet_gateway(InternetGatewayId=igw_id, VpcId=vpc_id)
    else:
        igw_id = igws[0]["InternetGatewayId"]

    route_tables = ec2.describe_route_tables(
        Filters=[{"Name": "association.subnet-id", "Values": [subnet_id]}]
    ).get("RouteTables", [])
    if route_tables:
        route_table_id = route_tables[0]["RouteTableId"]
    else:
        route_table = ec2.create_route_table(VpcId=vpc_id)["RouteTable"]
        route_table_id = route_table["RouteTableId"]
        ec2.create_tags(Resources=[route_table_id], Tags=[{"Key": "Name", "Value": route_table_name}])
        ec2.associate_route_table(RouteTableId=route_table_id, SubnetId=subnet_id)

    default_route = None
    current_routes = ec2.describe_route_tables(RouteTableIds=[route_table_id]).get("RouteTables", [{}])[0].get("Routes", [])
    for route in current_routes:
        if route.get("DestinationCidrBlock") == "0.0.0.0/0":
            default_route = route
            break

    if default_route and default_route.get("GatewayId") == igw_id and default_route.get("State") == "active":
        return route_table_id, igw_id

    try:
        if default_route:
            ec2.replace_route(
                RouteTableId=route_table_id,
                DestinationCidrBlock="0.0.0.0/0",
                GatewayId=igw_id,
            )
        else:
            ec2.create_route(
                RouteTableId=route_table_id,
                DestinationCidrBlock="0.0.0.0/0",
                GatewayId=igw_id,
            )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "RouteAlreadyExists":
            raise

    return route_table_id, igw_id


def _required_subnet_prefix(*, min_available_ip_count: int) -> int:
    for prefix in range(28, 15, -1):
        if (2 ** (32 - prefix)) - 5 >= min_available_ip_count:
            return prefix
    raise ValueError("Could not determine a subnet prefix for the requested available IP count")


def _pick_available_subnet_cidr(*, vpc_cidr: str, existing_cidrs: list[str], min_available_ip_count: int) -> str:
    vpc_network = ipaddress.ip_network(vpc_cidr, strict=False)
    target_prefix = _required_subnet_prefix(min_available_ip_count=min_available_ip_count)
    if target_prefix <= vpc_network.prefixlen:
        raise ValueError(
            f"VPC CIDR {vpc_cidr} is too small to carve a subnet with at least {min_available_ip_count} usable IPs"
        )

    existing_networks = [ipaddress.ip_network(cidr, strict=False) for cidr in existing_cidrs if cidr]
    for candidate in vpc_network.subnets(new_prefix=target_prefix):
        if any(candidate.overlaps(existing) for existing in existing_networks):
            continue
        return str(candidate)

    raise ValueError(f"No free subnet CIDR available inside VPC {vpc_cidr}")


def _validate_subnet_capacity(subnet: dict[str, Any], *, min_available_ip_count: int) -> int:
    available = int(subnet.get("AvailableIpAddressCount") or 0)
    if available < min_available_ip_count:
        raise ValueError(
            f"Subnet {subnet.get('SubnetId')} has only {available} available IPs; "
            f"requires at least {min_available_ip_count}"
        )
    return available


def _ensure_security_group_ingress(ec2, *, security_group_id: str, allowed_ssh_cidrs: list[str]) -> None:
    for cidr in allowed_ssh_cidrs:
        try:
            ec2.authorize_security_group_ingress(
                GroupId=security_group_id,
                IpPermissions=[
                    {
                        "IpProtocol": "tcp",
                        "FromPort": 22,
                        "ToPort": 22,
                        "IpRanges": [{"CidrIp": cidr}],
                    }
                ],
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") != "InvalidPermission.Duplicate":
                raise


def bootstrap_managed_jump_host_network(
    *,
    env_id: str,
    env_name: str,
    network_region: str,
    control_plane_role_arn: str,
    vpc_id: str,
    oidc_audience: str | None = None,
    gcp_project_id: str | None = None,
    subnet_id: str | None = None,
    subnet_cidr: str | None = None,
    subnet_name: str | None = None,
    security_group_id: str | None = None,
    security_group_name: str | None = None,
    allowed_ssh_cidrs: list[str] | None = None,
    min_available_ip_count: int = 16,
) -> dict[str, Any]:
    ec2 = build_boto3_client(
        "ec2",
        region_name=network_region,
        role_arn=control_plane_role_arn,
        audience=oidc_audience,
        project_id=gcp_project_id,
    )
    env_slug = _normalize_bastion_env_name(env_name)
    managed_subnet_name = (subnet_name or "").strip() or f"extfr-batch-bastion-{env_slug}-public"
    managed_sg_name = (security_group_name or "").strip() or f"extfr-batch-bastion-{env_slug}-sg"
    ingress_cidrs = sorted({str(cidr).strip() for cidr in (allowed_ssh_cidrs or ["0.0.0.0/0"]) if str(cidr).strip()})

    vpc = ec2.describe_vpcs(VpcIds=[vpc_id]).get("Vpcs", [])
    if not vpc:
        raise ValueError(f"VPC '{vpc_id}' not found")
    vpc_cidr = str(vpc[0].get("CidrBlock") or "").strip()

    created_subnet = False
    created_security_group = False

    if subnet_id:
        subnets = ec2.describe_subnets(SubnetIds=[subnet_id]).get("Subnets", [])
    else:
        subnets = ec2.describe_subnets(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "tag:Name", "Values": [managed_subnet_name]},
            ]
        ).get("Subnets", [])

    subnet = subnets[0] if subnets else None
    if subnet is None:
        existing_cidrs = [
            str(item.get("CidrBlock") or "").strip()
            for item in ec2.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [vpc_id]}]).get("Subnets", [])
        ]
        desired_cidr = (subnet_cidr or "").strip() or _pick_available_subnet_cidr(
            vpc_cidr=vpc_cidr,
            existing_cidrs=existing_cidrs,
            min_available_ip_count=min_available_ip_count,
        )
        desired_network = ipaddress.ip_network(desired_cidr, strict=False)
        if not desired_network.subnet_of(ipaddress.ip_network(vpc_cidr, strict=False)):
            raise ValueError(f"Subnet CIDR {desired_cidr} is not within VPC CIDR {vpc_cidr}")
        if desired_network.num_addresses - 5 < min_available_ip_count:
            raise ValueError(
                f"Subnet CIDR {desired_cidr} cannot provide at least {min_available_ip_count} usable AWS IPs"
            )

        azs = ec2.describe_availability_zones(
            Filters=[{"Name": "region-name", "Values": [network_region]}, {"Name": "state", "Values": ["available"]}]
        ).get("AvailabilityZones", [])
        if not azs:
            raise ValueError(f"No available availability zones found in {network_region}")
        subnet = ec2.create_subnet(
            VpcId=vpc_id,
            CidrBlock=str(desired_network),
            AvailabilityZone=azs[0]["ZoneName"],
            TagSpecifications=[
                {
                    "ResourceType": "subnet",
                    "Tags": [
                        {"Key": "Name", "Value": managed_subnet_name},
                        {"Key": "ManagedBy", "Value": "ext-fr-event-streaming"},
                        {"Key": "ResourceType", "Value": "batch-bastion-subnet"},
                        {"Key": "Env", "Value": env_slug},
                        {"Key": "EnvId", "Value": env_id},
                    ],
                }
            ],
        )["Subnet"]
        created_subnet = True

    if str(subnet.get("VpcId") or "").strip() != vpc_id:
        raise ValueError(f"Subnet {subnet.get('SubnetId')} does not belong to VPC {vpc_id}")

    ec2.modify_subnet_attribute(SubnetId=subnet["SubnetId"], MapPublicIpOnLaunch={"Value": True})
    route_table_id, igw_id = _ensure_public_subnet_route(
        ec2,
        vpc_id=vpc_id,
        subnet_id=subnet["SubnetId"],
        route_table_name=f"{managed_subnet_name}-rt",
    )
    subnet = ec2.describe_subnets(SubnetIds=[subnet["SubnetId"]]).get("Subnets", [subnet])[0]
    available_ip_count = _validate_subnet_capacity(subnet, min_available_ip_count=min_available_ip_count)

    if security_group_id:
        groups = ec2.describe_security_groups(GroupIds=[security_group_id]).get("SecurityGroups", [])
    else:
        groups = ec2.describe_security_groups(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "group-name", "Values": [managed_sg_name]},
            ]
        ).get("SecurityGroups", [])
    security_group = groups[0] if groups else None
    if security_group is None:
        security_group_id = ec2.create_security_group(
            GroupName=managed_sg_name,
            Description=f"Managed batch bastion SSH access for {env_slug}",
            VpcId=vpc_id,
            TagSpecifications=[
                {
                    "ResourceType": "security-group",
                    "Tags": [
                        {"Key": "Name", "Value": managed_sg_name},
                        {"Key": "ManagedBy", "Value": "ext-fr-event-streaming"},
                        {"Key": "ResourceType", "Value": "batch-bastion-sg"},
                        {"Key": "Env", "Value": env_slug},
                        {"Key": "EnvId", "Value": env_id},
                    ],
                }
            ],
        )["GroupId"]
        created_security_group = True
        security_group = ec2.describe_security_groups(GroupIds=[security_group_id]).get("SecurityGroups", [])[0]

    if str(security_group.get("VpcId") or "").strip() != vpc_id:
        raise ValueError(f"Security group {security_group.get('GroupId')} does not belong to VPC {vpc_id}")

    _ensure_security_group_ingress(
        ec2,
        security_group_id=security_group["GroupId"],
        allowed_ssh_cidrs=ingress_cidrs,
    )

    return {
        "env_id": env_id,
        "network_provider": "aws",
        "network_region": network_region,
        "control_plane_role_arn": control_plane_role_arn,
        "vpc_id": vpc_id,
        "subnet_id": subnet["SubnetId"],
        "subnet_cidr": str(subnet.get("CidrBlock") or ""),
        "subnet_name": managed_subnet_name,
        "security_group_id": security_group["GroupId"],
        "security_group_name": str(
            security_group.get("GroupName")
            or managed_sg_name
        ),
        "allowed_ssh_cidrs": ingress_cidrs,
        "available_ip_address_count": available_ip_count,
        "igw_id": igw_id,
        "created_subnet": created_subnet,
        "created_security_group": created_security_group,
        "route_table_id": route_table_id,
    }


def repair_jump_host_network(jump_host: dict[str, Any]) -> dict[str, Any]:
    ec2 = boto3_ec2_for_jump_host(jump_host)
    subnet_id = str(jump_host.get("subnet_id") or "").strip()
    vpc_id = str(jump_host.get("vpc_id") or "").strip()
    if not subnet_id or not vpc_id:
        raise ValueError("subnet_id and vpc_id are required for repair")

    igws = ec2.describe_internet_gateways(
        Filters=[{"Name": "attachment.vpc-id", "Values": [vpc_id]}]
    ).get("InternetGateways", [])
    if not igws:
        igw_id = ec2.create_internet_gateway()["InternetGateway"]["InternetGatewayId"]
        ec2.attach_internet_gateway(InternetGatewayId=igw_id, VpcId=vpc_id)
    else:
        igw_id = igws[0]["InternetGatewayId"]

    route_tables = ec2.describe_route_tables(
        Filters=[{"Name": "association.subnet-id", "Values": [subnet_id]}]
    ).get("RouteTables", [])
    if not route_tables:
        route_tables = ec2.describe_route_tables(
            Filters=[{"Name": "vpc-id", "Values": [vpc_id]}, {"Name": "association.main", "Values": ["true"]}]
        ).get("RouteTables", [])
    if not route_tables:
        raise ValueError(f"No route table found for subnet {subnet_id}")
    route_table_id = route_tables[0]["RouteTableId"]

    default_route = None
    for route in route_tables[0].get("Routes", []):
        if route.get("DestinationCidrBlock") == "0.0.0.0/0":
            default_route = route
            break

    if default_route and default_route.get("GatewayId") == igw_id and default_route.get("State") == "active":
        return {"ok": True, "route_table_id": route_table_id, "igw_id": igw_id, "action": "noop"}

    if default_route:
        ec2.replace_route(RouteTableId=route_table_id, DestinationCidrBlock="0.0.0.0/0", GatewayId=igw_id)
        action = "replace_route"
    else:
        ec2.create_route(RouteTableId=route_table_id, DestinationCidrBlock="0.0.0.0/0", GatewayId=igw_id)
        action = "create_route"

    return {"ok": True, "route_table_id": route_table_id, "igw_id": igw_id, "action": action}


def provision_jump_host(jump_host: dict[str, Any]) -> dict[str, Any]:
    ec2 = boto3_ec2_for_jump_host(jump_host)
    subnet_id = str(jump_host.get("subnet_id") or "").strip()
    security_group_id = str(jump_host.get("security_group_id") or "").strip()
    instance_type = str(jump_host.get("instance_type") or "").strip() or "t3.small"
    username = str(jump_host.get("username") or "").strip() or "ec2-user"
    if not subnet_id or not security_group_id:
        raise ValueError("subnet_id and security_group_id are required for provisioning")

    image_id = (
        ec2.describe_images(
            Owners=["amazon"],
            Filters=[{"Name": "name", "Values": ["al2023-ami-*-kernel-*-x86_64"]}]
        ).get("Images", [{}])[0].get("ImageId")
    )
    if not image_id:
        raise ValueError("Could not resolve an Amazon Linux image for provisioning")

    instances = ec2.run_instances(
        ImageId=image_id,
        InstanceType=instance_type,
        MinCount=1,
        MaxCount=1,
        NetworkInterfaces=[{
            "AssociatePublicIpAddress": True,
            "DeviceIndex": 0,
            "SubnetId": subnet_id,
            "Groups": [security_group_id],
        }],
        TagSpecifications=[{
            "ResourceType": "instance",
            "Tags": _build_bastion_tags(jump_host),
        }],
        UserData=base64.b64encode(
            _build_cloud_init_user_data(
                username=username,
                public_key=str(jump_host.get("ssh_public_key") or "").strip(),
            ).encode("utf-8")
        ).decode("ascii"),
    )
    inst = instances["Instances"][0]
    instance_id = inst["InstanceId"]
    waiter = ec2.get_waiter("instance_running")
    waiter.wait(InstanceIds=[instance_id])

    refreshed = None
    for _ in range(12):
        refreshed = _describe_instance(ec2, instance_id)
        if refreshed.get("PublicIpAddress") or refreshed.get("PrivateIpAddress"):
            break
        time.sleep(5)
    refreshed = refreshed or _describe_instance(ec2, instance_id)

    return {
        "ok": True,
        "instance_id": instance_id,
        "instance_name": _build_bastion_instance_name(jump_host),
        "private_ip": refreshed.get("PrivateIpAddress"),
        "host": refreshed.get("PublicIpAddress") or refreshed.get("PrivateIpAddress"),
        "username": username,
    }
