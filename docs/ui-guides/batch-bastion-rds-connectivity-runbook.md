# Batch Bastion RDS Connectivity Runbook

Use this runbook when `POST /api/v1/validate/source/db` fails for a batch source DB in `ssh_tunnel` mode, especially with an error like:

```text
DB validation failed: connection to server at "127.0.0.1", port <ephemeral-port> failed: timeout expired
```

`127.0.0.1` is expected in this error. The backend opens the SSH tunnel inside the runtime process, then connects to the local tunnel listener on `127.0.0.1:<ephemeral-port>`.

The path being validated is:

```text
Cloud Run/backend runtime
  -> SSH to bastion:22
  -> bastion opens TCP to RDS:5432
  -> backend connects to local 127.0.0.1:<ephemeral-port>
```

## 1. Get The Jump Host Details

Find the catalog record used by the failing request:

```sql
SELECT
  jump_host_id,
  host,
  port,
  username,
  private_key_secret_ref,
  status,
  health_status
FROM batch_jump_host
WHERE jump_host_id = '<jump_bastion_id>';
```

Confirm:
- `host` is the bastion DNS name or public IP reachable from the runtime opening the tunnel.
- `port` is normally `22`.
- `username` matches the AMI user, usually `ec2-user` or `ubuntu`.
- `private_key_secret_ref` points to the private key stored in Secret Manager.

## 2. Download The Bastion SSH Key For Manual Testing

```bash
gcloud secrets versions access latest \
  --project <gcp-project-id> \
  --secret <private_key_secret_ref> > /tmp/batch-bastion-key.pem

chmod 600 /tmp/batch-bastion-key.pem
```

## 3. SSH To The Bastion

```bash
ssh -i /tmp/batch-bastion-key.pem \
  -p <bastion-port> \
  <bastion-username>@<bastion-host>
```

If this fails from your laptop, check the bastion security group inbound rule for `22/tcp`. For production, the bastion should allow only approved admin/VPN CIDRs or static Cloud NAT egress IPs.

## 4. Test RDS DNS And TCP From The Bastion

Run these commands on the bastion:

```bash
getent hosts <rds-endpoint>
```

Then test TCP connectivity:

```bash
timeout 10 bash -c 'echo > /dev/tcp/<rds-endpoint>/5432' \
  && echo "RDS port open" \
  || echo "RDS port blocked"
```

If `nc` is installed, this is also useful:

```bash
nc -vz <rds-endpoint> 5432
```

If the `/dev/tcp` test prints `RDS port blocked`, fix AWS networking before debugging the application.

## 5. Confirm RDS And Bastion Are In The Same VPC

Check RDS:

```bash
aws rds describe-db-instances \
  --db-instance-identifier <db-instance-id> \
  --region <aws-region> \
  --query 'DBInstances[0].{DBInstanceIdentifier:DBInstanceIdentifier,Endpoint:Endpoint.Address,VpcId:DBSubnetGroup.VpcId,SubnetGroup:DBSubnetGroup.DBSubnetGroupName,Subnets:DBSubnetGroup.Subnets[*].SubnetIdentifier,SecurityGroups:VpcSecurityGroups[*].VpcSecurityGroupId}' \
  --output table
```

Check the bastion by private IP:

```bash
aws ec2 describe-instances \
  --region <aws-region> \
  --filters "Name=private-ip-address,Values=<bastion-private-ip>" \
  --query 'Reservations[*].Instances[*].{InstanceId:InstanceId,VpcId:VpcId,SubnetId:SubnetId,PrivateIp:PrivateIpAddress,SecurityGroups:SecurityGroups[*].GroupId}' \
  --output table
```

The VPC IDs should match for the standard setup. If they do not match, use a bastion in the RDS VPC or add the required VPC peering, Transit Gateway, route table, security group, and NACL rules.

## 6. Verify The RDS Security Group Allows The Bastion

Describe the RDS security group:

```bash
aws ec2 describe-security-groups \
  --region <aws-region> \
  --group-ids <rds-security-group-id> \
  --query 'SecurityGroups[0].IpPermissions' \
  --output json
```

The RDS security group must allow:

```text
Inbound
Protocol: TCP
Port: 5432
Source: <bastion-security-group-id>
```

If the RDS security group allows a different security group, the tunnel will connect to the bastion but DB traffic can still timeout.

Add the rule:

```bash
aws ec2 authorize-security-group-ingress \
  --region <aws-region> \
  --group-id <rds-security-group-id> \
  --protocol tcp \
  --port 5432 \
  --source-group <bastion-security-group-id>
```

Prefer source security group over `0.0.0.0/0`.

## 7. Test The Same Tunnel From A Laptop

Start a local SSH tunnel and keep the terminal open:

```bash
ssh -vvv \
  -o ExitOnForwardFailure=yes \
  -i /tmp/batch-bastion-key.pem \
  -N \
  -L 15432:<rds-endpoint>:5432 \
  <bastion-username>@<bastion-host>
```

In another terminal, confirm the local listener:

```bash
lsof -nP -iTCP:15432 -sTCP:LISTEN
```

Then connect through the tunnel:

```bash
psql "host=127.0.0.1 port=15432 dbname=<db-name> user=<db-user> password=<db-password> connect_timeout=10"
```

If the SSH terminal shows this message, the bastion could not reach RDS:

```text
channel <n>: open failed: connect failed: Connection timed out
```

Recheck the RDS security group, subnet route tables, and NACLs.

## 8. Re-test The API

After the laptop tunnel works, retry:

```text
POST /api/v1/validate/source/db
```

For `ssh_tunnel`, the backend should connect to `127.0.0.1:<ephemeral-port>` inside the backend runtime. That is the local end of the SSH tunnel, not the RDS host.

## Common Failure Patterns

### SSH works, local `psql` times out

Likely cause:
- The bastion can be reached, but the bastion cannot reach RDS.

Check:
- RDS security group inbound `5432` from the bastion security group.
- RDS and bastion VPC IDs.
- RDS subnet NACL inbound/return traffic.
- Bastion subnet NACL outbound/return traffic.

### RDS SG allows the wrong security group

Example:

```text
RDS SG allows:     sg-aaaaaaaaaaaaaaaaa
Bastion SG is:     sg-bbbbbbbbbbbbbbbbb
```

Fix:
- Add inbound `5432/tcp` on the RDS SG from `sg-bbbbbbbbbbbbbbbbb`.

### Works locally but fails in Cloud Run

Likely cause:
- Cloud Run egress is not allowed into the bastion security group on `22/tcp`.

Fix:
- Route Cloud Run egress through static Cloud NAT IPs.
- Allow those NAT IPs in the bastion security group on `22/tcp`.
- Confirm the backend runtime service account can read the SSH key and DB password secrets.
