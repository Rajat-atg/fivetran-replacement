# RDS Source Setup — Batch Pipeline Test Environment

This document covers how to provision the AWS RDS PostgreSQL source database used for batch pipeline testing, using the [`scripts/setup_rds_source.sh`](../scripts/setup_rds_source.sh) script.

It is the AWS-side prerequisite for these terminal workflows:

- `make api-test`
- `make batch-dags-deploy` when the deployed DAGs need a real RDS source

For the command wrappers themselves, see [api-test-suite.md](api-test-suite.md).

For larger source-side test volumes that match the seeded batch metadata, use:

- [`batch/tests/source_data/rds_postgres_source_ddl.sql`](../batch/tests/source_data/rds_postgres_source_ddl.sql)
- [`batch/tests/source_data/rds_postgres_source_day1_large.sql`](../batch/tests/source_data/rds_postgres_source_day1_large.sql)
- [`batch/tests/source_data/rds_postgres_source_day2_large.sql`](../batch/tests/source_data/rds_postgres_source_day2_large.sql)
- [`scripts/generate_rds_batch_source_data.py`](../scripts/generate_rds_batch_source_data.py)

---

## Prerequisites

- AWS account with permissions to create VPC, EC2, and RDS resources in `ap-south-1`
- AWS CLI v2 installed and configured (see Step 1 below)
- `psql` installed locally (used to seed test data through the SSH tunnel)

---

## Step 1: AWS CLI Setup

### Install

```bash
# macOS
brew install awscli

# Ubuntu / Debian
sudo apt install awscli

# Verify
aws --version
# aws-cli/2.x.x ...
```

### Configure credentials

```bash
aws configure
```

You will be prompted for:

```
AWS Access Key ID:     <your key ID>
AWS Secret Access Key: <your secret key>
Default region name:   ap-south-1
Default output format: json
```

> Obtain your access key from **AWS Console → IAM → Users → your user → Security credentials → Create access key**.

### Alternative: SSO or assumed role

```bash
# SSO login
aws sso login --profile <profile-name>
export AWS_PROFILE=<profile-name>

# Or export static credentials directly (for CI / temporary sessions)
export AWS_ACCESS_KEY_ID=...
export AWS_SECRET_ACCESS_KEY=...
export AWS_DEFAULT_REGION=ap-south-1
```

### Verify access

```bash
aws sts get-caller-identity
# Should return your account ID, user/role ARN, and user ID
```

---

## Step 2: Install psql

The script seeds data by connecting to RDS through an SSH tunnel. It uses `psql` locally for this.

```bash
# macOS
brew install postgresql

# Ubuntu / Debian
sudo apt install postgresql-client

# Verify
psql --version
```

---

## Step 3: Run the Script

```bash
# From the repo root
RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh
```

If `RDS_PASSWORD` is not set, the script will prompt for it interactively.

Password requirements: minimum 8 characters, no `/`, `@`, `"`, or spaces (AWS RDS constraint).

### Flags

| Variable | Default | Purpose |
|---|---|---|
| `RDS_PASSWORD` | *(prompted)* | Master password for the RDS instance |
| `SSH_KEY_FILE` | `~/.ssh/batch-bastion-key.pem` | Path to the bastion SSH private key, if stored elsewhere |
| `SEED_BATCH` | `all` | Which seed batch to insert: `A` (baseline), `B` (incremental changes), or `all` |
| `SKIP_SEED` | `false` | Set to `true` to skip seeding entirely (infra provisioning only) |
| `DESTROY` | `false` | Set to `true` to delete all AWS resources created by the script |
| `CONFIRM_DESTROY` | *(interactive prompt)* | Set to `DELETE` to bypass the destroy confirmation prompt in non-interactive runs |

```bash
# Key is in a non-default location
SSH_KEY_FILE=~/Downloads/batch-bastion-key.pem RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh

# Seed only Batch A (schema + full-load rows + incremental baseline)
SEED_BATCH=A RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh

# Seed only Batch B (new/updated incremental rows — run after Batch A DAG completes)
SEED_BATCH=B RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh

# Provision infrastructure only, skip seeding
SKIP_SEED=true RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh
```

## Large Dataset Option

The repo now includes a deterministic large-data generator for the same 11 source
tables used by the seeded batch metadata. It produces two separate SQL files:

- `rds_postgres_source_day1_large.sql`: baseline day-1 load for all full-load and incremental tables
- `rds_postgres_source_day2_large.sql`: day-2 delta for incremental tables only, using upsert semantics

Default generated row volumes:

| Table | Day 1 rows | Day 2 delta |
|---|---:|---:|
| `app_db.customers` | 20,000 | — |
| `public.products` | 120,000 | — |
| `dbo.inventory` | 18,000 | — |
| `public.reference_data` | 500 | — |
| `dbo.config_settings` | 300 | — |
| `app_db.orders` | 80,000 | 15,000 new + 8,000 updates |
| `public.audit_events` | 100,000 | 40,000 new |
| `app_db.user_sessions` | 50,000 | 12,000 new + 9,000 updates |
| `app_db.transactions` | 85,000 | 18,000 new + 10,000 updates |
| `public.employee_history` | 25,000 | 3,000 new + 7,000 updates |
| `dbo.contract_history` | 25,000 | 3,000 new + 7,000 updates |

Generate or regenerate the files:

```bash
python3 scripts/generate_rds_batch_source_data.py
```

Load them into the RDS database:

```bash
psql "postgresql://dbadmin:<password>@<host>:5432/app_db" \
  -f batch/tests/source_data/rds_postgres_source_ddl.sql

psql "postgresql://dbadmin:<password>@<host>:5432/app_db" \
  -f batch/tests/source_data/rds_postgres_source_day1_large.sql

# Trigger the first batch run, then apply day 2
psql "postgresql://dbadmin:<password>@<host>:5432/app_db" \
  -f batch/tests/source_data/rds_postgres_source_day2_large.sql
```

To change the simulated dates:

```bash
python3 scripts/generate_rds_batch_source_data.py \
  --day1 2024-05-01 \
  --day2 2024-05-02
```

### Pre-existing RDS instance

If `batch-test-db` already exists and is `available`, the script reuses it and **seeds data by default**. This means re-running the script always refreshes the test data unless you pass `SKIP_SEED=true`.

```
  ✓ RDS instance is available — reusing
  ✓ Seeding: Batch A — schema + full-load rows + incremental baseline
```

To provision infrastructure without touching data (e.g. after a one-time setup):

```bash
SKIP_SEED=true RDS_PASSWORD=YourPassword123! ./scripts/setup_rds_source.sh
```

### SSH key not at the default path

If the script errors with `Key pair exists in AWS but ... not found locally`, your `.pem` file exists in AWS but not at the default path. Either:

```bash
# Option A — point the script to where the key actually is
SSH_KEY_FILE=/path/to/your/batch-bastion-key.pem RDS_PASSWORD=... ./scripts/setup_rds_source.sh

# Find the key if you're unsure where it is
find ~ -name "*.pem" 2>/dev/null
```

```bash
# Option B — delete the key pair in AWS and let the script regenerate it
aws --region ap-south-1 ec2 delete-key-pair --key-name batch-bastion-key
# Then re-run the script normally — new key will be saved to ~/.ssh/batch-bastion-key.pem
```

> If you cannot find the `.pem` file anywhere locally, Option B is the only path forward — AWS never stores the private key after creation.

### Subsequent runs

The script is fully idempotent. Every resource is checked before creation. If everything already exists and is healthy, the script completes in under 30 seconds without making any changes.

---

## Teardown / Delete Everything

To delete the AWS test environment created by the script, run:

```bash
DESTROY=true ./scripts/setup_rds_source.sh
```

The script will prompt you to type `DELETE` before it proceeds.

For non-interactive use:

```bash
CONFIRM_DESTROY=DELETE DESTROY=true ./scripts/setup_rds_source.sh
```

### What destroy mode deletes

The teardown runs in reverse dependency order and removes:

1. EC2 bastion instance (`batch-bastion`)
2. EC2 key pair (`batch-bastion-key`)
3. Local SSH private key file (default `~/.ssh/batch-bastion-key.pem`, or the path from `SSH_KEY_FILE`)
4. RDS instance (`batch-test-db`)
5. DB subnet group (`batch-test-subnet-group`)
6. Security groups (`bastion-sg`, `rds-sg`)
7. Public route table created by the script (`batch-test-public-rtb`)
8. Subnets (`batch-test-public-1`, `batch-test-private-1`, `batch-test-private-2`)
9. Internet gateway attached to `batch-test-vpc`
10. VPC (`batch-test-vpc`)

### Notes

- Destroy mode does **not** require `psql` or `RDS_PASSWORD`.
- It targets the resource names managed by this script, so it is intended only for the dedicated batch test environment.
- If the local `.pem` key file is already missing, teardown still succeeds.
- If the RDS instance is already deleting, the script waits for deletion to finish before removing dependent resources.

---

## Local tunnel for API testing

If you want to reach the RDS source from your laptop outside the wrapper scripts, open the SSH tunnel manually:

```bash
ssh -i ~/.ssh/batch-bastion-key.pem \
  -L 5434:batch-test-db.c3yggg6u6aeu.ap-south-1.rds.amazonaws.com:5432 \
  -N ec2-user@13.233.102.26
```

This binds the source DB to `localhost:5434`, which matches the default JDBC URL in [`tests/api/test_config.yaml`](../tests/api/test_config.yaml):

```text
jdbc:postgresql://127.0.0.1:5434/batchdb
```

For normal test runs, prefer `make api-test`, which opens this tunnel and the Cloud SQL tunnel automatically.

---

## Composer runtime access

For deployed batch DAGs to reach the AWS source from Cloud Composer, keep these pieces aligned:

1. Store the RDS password in Secret Manager under the secret referenced by `batch.connection.secret_ref`
2. Keep the bastion SSH private key available wherever the Composer-side tunnel logic expects it
3. Grant the Composer and Dataflow service accounts access to those secrets

The terminal workflows in this repo assume that runtime wiring already exists before you validate end-to-end loads.

---

## What the Script Does

The script provisions and wires up the following AWS resources, in order:

### 1. VPC (`batch-test-vpc`)

Creates a VPC with CIDR `10.0.0.0/16`. Enables both `enableDnsSupport` and `enableDnsHostnames` — both are required for RDS endpoint hostnames to resolve inside the VPC.

### 2. Internet Gateway

Creates and attaches an IGW to the VPC. Required for the bastion host (in the public subnet) to be SSH-accessible from the internet.

### 3. Subnets

| Subnet | CIDR | AZ | Purpose |
|---|---|---|---|
| `batch-test-public-1` | `10.0.1.0/24` | `ap-south-1a` | Bastion host |
| `batch-test-private-1` | `10.0.2.0/24` | `ap-south-1a` | RDS (AZ 1 of 2) |
| `batch-test-private-2` | `10.0.3.0/24` | `ap-south-1b` | RDS (AZ 2 of 2) |

RDS requires a subnet group spanning at least 2 AZs, even for a single-AZ instance.

A route table is created for the public subnet with a default route (`0.0.0.0/0`) pointing to the IGW. Private subnets have no route to the internet (RDS does not need outbound internet access).

### 4. Security Groups

**`bastion-sg`** — attached to the EC2 bastion:
- Inbound: TCP port 22 from `0.0.0.0/0`
- Outbound: all (default)

**`rds-sg`** — attached to the RDS instance:
- Inbound: TCP port 5432 **from `bastion-sg` only** (not from a CIDR — limits exposure to the bastion)
- Outbound: all (default)

### 5. DB Subnet Group (`batch-test-subnet-group`)

Groups the two private subnets for RDS placement.

### 6. RDS PostgreSQL 15 Instance (`batch-test-db`)

| Setting | Value |
|---|---|
| Engine | PostgreSQL 15 (latest 15.x available in ap-south-1) |
| Instance class | `db.t3.micro` (free tier eligible) |
| Storage | 20 GB gp2 (free tier max) |
| Storage autoscaling | Disabled |
| Multi-AZ | Disabled |
| Public access | No |
| Automated backups | Disabled (retention = 0) |
| Database name | `app_db` |
| Master username | `dbadmin` |

The script detects the instance state and handles all transitions:

| State at run time | Action |
|---|---|
| Not found | Creates the instance, waits ~5–8 min for it to become available |
| `creating` / `modifying` / `backing-up` | Waits for it to become available |
| `available` | Reuses it, skips creation |
| `stopped` / `deleting` / `failed` | Exits with an error and instructions |

### 7. EC2 Bastion Host (`batch-bastion`)

| Setting | Value |
|---|---|
| AMI | Amazon Linux 2023 (x86_64, latest — resolved from SSM Parameter Store) |
| Instance type | `t3.micro` (free tier eligible) |
| EBS | 8 GB gp2 (free tier eligible) |
| Subnet | `batch-test-public-1` (public) |
| Security group | `bastion-sg` |
| Key pair | `batch-bastion-key` (ED25519) |

The SSH key is saved to `~/.ssh/batch-bastion-key.pem` on first run. If the key already exists in AWS but the local file is missing, the script exits with instructions to delete the key pair and re-run.

If the bastion is found in a `stopped` state, the script starts it automatically.

### 8. Seed Data (first run only)

Once the RDS instance and bastion are both available, the script:

1. Opens an SSH tunnel: `localhost:15432 → RDS:5432` through the bastion
2. Polls until the local port accepts connections (max 30 s)
3. Runs [`batch/tests/source_data/rds_postgres_source_seed.sql`](../batch/tests/source_data/rds_postgres_source_seed.sql) via `psql`
4. Closes the tunnel

The seed SQL creates the following schemas and tables inside `app_db`:

| Schema | Tables | Load type |
|---|---|---|
| `app_db` | `customers`, `orders`, `transactions`, `user_sessions` | Full load + Incremental SCD1/SCD2 |
| `public` | `products`, `audit_events`, `employee_history`, `reference_data` | Full load + Incremental SCD1/SCD2 |
| `dbo` | `inventory`, `contract_history`, `config_settings` | Full load + Incremental SCD2 |

Each incremental table includes two batches of rows: **Batch A** (simulates data already in BigQuery) and **Batch B** (simulates new/changed rows that the next DAG run will pick up).

Seeding runs on every invocation by default. Pass `SKIP_SEED=true` to skip it. Use `SEED_BATCH=A` or `SEED_BATCH=B` to seed a specific batch rather than all rows.

---

## Connecting Manually

After the script completes, use the printed summary to connect:

```bash
# Open the SSH tunnel (keep this terminal open)
ssh -i ~/.ssh/batch-bastion-key.pem \
    -L 5432:<RDS_ENDPOINT>:5432 \
    -N ec2-user@<BASTION_IP>

# In a second terminal, connect with psql
psql -h 127.0.0.1 -p 5432 -U dbadmin -d app_db
```

---

## Cost Considerations

### Free Tier (first 12 months of AWS account)

All resources provisioned by this script are covered by the AWS free tier:

| Resource | Free tier allowance | This script uses |
|---|---|---|
| RDS `db.t3.micro` | 750 hrs/month | 1 instance |
| RDS storage gp2 | 20 GB/month | 20 GB |
| EC2 `t3.micro` | 750 hrs/month | 1 instance |
| EBS gp2 | 30 GB/month | 8 GB |
| Data transfer out | 15 GB/month | < 1 MB (test data) |

**Total cost during free tier: $0/month.**

> The free tier covers 750 hours/month per service — enough for one instance of each running 24/7 (24 × 31 = 744 hrs). Both the RDS instance and the bastion EC2 fit within this allowance simultaneously.

### After Free Tier (Month 13+)

Prices for `ap-south-1` (Mumbai):

| Resource | Rate | Always-on (24/7) | Stopped |
|---|---|---|---|
| RDS `db.t3.micro` | $0.017/hr | ~$12.24/mo | $0 (no compute when stopped) |
| RDS 20 GB gp2 | $0.138/GB-month | $2.76/mo | **$2.76/mo** ← billed even when stopped |
| EC2 `t3.micro` | $0.0116/hr | ~$8.35/mo | $0 (no compute when stopped) |
| EBS 8 GB gp2 | $0.114/GB-month | $0.91/mo | **$0.91/mo** ← billed even when stopped |

### Realistic cost scenarios (post-free-tier)

| Usage pattern | Estimated monthly cost |
|---|---|
| Free tier (year 1) | **$0** |
| Infrastructure stopped, not deleted | **~$3.67/mo** (storage only) |
| Bastion running 8 hrs/day on weekdays (~170 hrs/mo) | **~$5.63/mo** |
| Everything running 24/7 | **~$24.26/mo** |

### Data transfer cost (batch reads)

Each DAG run extracts rows from RDS through the SSH tunnel to Cloud Composer (GCP). The billable leg is bastion → internet at **$0.09/GB** in `ap-south-1`.

| Data extracted per month | Transfer cost |
|---|---|
| Test seed data (~200 rows, < 1 MB) | ~$0 |
| 1 GB | ~$0.09 |
| 10 GB | ~$0.90 |
| 100 GB | ~$9.00 |

### Minimising cost

```bash
# Stop the bastion when not actively running or testing DAGs
aws --region ap-south-1 ec2 stop-instances --instance-ids <BASTION_INSTANCE_ID>

# Stop the RDS instance when not needed for extended periods
aws --region ap-south-1 rds stop-db-instance --db-instance-identifier batch-test-db

# Delete everything when the test environment is no longer needed
DESTROY=true ./scripts/setup_rds_source.sh
```

> RDS instances can only remain stopped for up to **7 days** — after that AWS automatically restarts them. If you need longer-term cost savings, delete and recreate (the script will reseed automatically on the next run).

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `aws: command not found` | AWS CLI not installed | Follow Step 1 |
| `Unable to locate credentials` | `aws configure` not run | Run `aws configure` or export env vars |
| `psql: command not found` | psql not installed | Follow Step 2 |
| `Tunnel did not come up after 30s` | Bastion SG missing port 22 rule, or sshd still booting | Wait 60s and re-run; check `bastion-sg` inbound rules |
| Key pair exists in AWS but `.pem` missing locally | Key is in a different folder, or was created on another machine | Re-run with `SSH_KEY_FILE=/path/to/key.pem`; or delete the key pair in AWS and re-run to regenerate |
| RDS in `incompatible-restore` or `failed` state | Bad creation parameters | Delete the instance manually and re-run |
| `FATAL: password authentication failed` | Wrong password passed to psql | Ensure `RDS_PASSWORD` matches what was used when the instance was created |
