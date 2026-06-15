# Cloud SQL Dev Access Guide

How to connect to the Cloud SQL PostgreSQL instance from developer machines that are outside the VPC.

---

## Background

The Cloud SQL instance (`atg-eve-str-pg-control-plane-db`) sits on a **private VPC IP** and is accessed by Cloud Run services and streaming Cloud Functions via the VPC connector. Developer machines are not in the VPC, so a bridge is needed.

There are two supported approaches depending on your team's setup:

| | Option A — IAP Bastion | Option B — Authorized Networks |
|---|---|---|
| **Best for** | Remote / dynamic IPs | Fixed office or home IPs |
| **Public IP on Cloud SQL** | No | Yes |
| **Extra step per session** | Start IAP tunnel (~10 sec) | None |
| **Security posture** | High — no public DB exposure | Medium — public IP restricted by CIDR |
| **Monthly cost change** | ~break-even (bastion +$6, public IP −$7) | No change |

---

## Option A — IAP Bastion (recommended)

Traffic path:

```
Developer machine  →  IAP (Google infra)  →  Bastion VM (no external IP)  →  Cloud SQL (private IP)
```

No port is open to the public internet at any point. IAP authenticates via Google identity before the tunnel is established.

### One-time setup (done once per project)

#### 1. Enable the IAP API

```bash
gcloud services enable iap.googleapis.com \
  --project=atg-event-streaming-platform
```

Without this, all tunnel attempts will fail with `Error [4033: 'not authorized']` regardless of IAM permissions.

#### 3. Remove public IP from Cloud SQL

```bash
gcloud sql instances patch atg-eve-str-pg-control-plane-db \
  --no-assign-ip \
  --project=atg-event-streaming-platform
```

#### 4. Create the bastion VM

```bash
gcloud compute instances create sql-bastion \
  --project=atg-event-streaming-platform \
  --zone=asia-south1-a \
  --machine-type=e2-micro \
  --subnet=<YOUR_SUBNET_NAME> \
  --no-address \
  --no-service-account \
  --no-scopes \
  --image-family=debian-12 \
  --image-project=debian-cloud \
  --tags=sql-bastion \
  --metadata="startup-script=apt-get install -y -q postgresql-client"
```

`--no-address` — no external IP on the VM. Access is exclusively through IAP.

`--no-service-account --no-scopes` — the bastion is a pure TCP passthrough and does not call any GCP APIs, so no service account is needed. This also avoids a common error if the default Compute Engine service account (`{PROJECT_NUMBER}-compute@developer.gserviceaccount.com`) has been deleted from the project.

> **If you see this error:**
> ```
> ERROR: The resource '{PROJECT_NUMBER}-compute@developer.gserviceaccount.com'
> of type 'serviceAccount' was not found.
> ```
> This means the default Compute Engine service account was deleted. The `--no-service-account --no-scopes` flags above bypass this entirely. If you want to restore the default SA instead, run:
> ```bash
> gcloud beta iam service-accounts undelete \
>   {PROJECT_NUMBER}-compute@developer.gserviceaccount.com \
>   --project=atg-event-streaming-platform
> ```
> This only works within 30 days of deletion.

#### 5. Firewall rule — allow IAP to reach the bastion

```bash
gcloud compute firewall-rules create allow-iap-to-bastion \
  --project=atg-event-streaming-platform \
  --network=<YOUR_VPC_NAME> \
  --allow=tcp:22 \
  --source-ranges=35.235.240.0/20 \
  --target-tags=sql-bastion \
  --description="Allow IAP TCP tunneling to sql-bastion"
```

`35.235.240.0/20` is the fixed IP range Google uses for IAP — no other traffic is allowed.

#### 6. Get the Cloud SQL private IP

```bash
gcloud sql instances describe atg-eve-str-pg-control-plane-db \
  --project=atg-event-streaming-platform \
  --format="value(ipAddresses[0].ipAddress)"
```

Note this down — you will use it in the tunnel command below.

#### 7. Grant IAP access to developers

IAP tunnel access can be granted to individual Google accounts or to a service account. Use personal accounts for developers — it avoids shared key files and each developer authenticates with their own identity.

**Personal Google account (recommended):**

Run once per developer:

```bash
gcloud projects add-iam-policy-binding atg-event-streaming-platform \
  --member="user:<developer@example.com>" \
  --role="roles/iap.tunnelResourceAccessor"

gcloud projects add-iam-policy-binding atg-event-streaming-platform \
  --member="user:<developer@example.com>" \
  --role="roles/compute.osLogin"
```

Each developer authenticates with their own account before running the tunnel:

```bash
gcloud auth login
```

**Service account (alternative):**

If you prefer to use a service account instead, only `roles/iap.tunnelResourceAccessor` is needed — `roles/compute.osLogin` is not required for service accounts since the SA never logs in as a Linux user on the VM:

```bash
gcloud projects add-iam-policy-binding atg-event-streaming-platform \
  --member="serviceAccount:<SA_EMAIL>" \
  --role="roles/iap.tunnelResourceAccessor"
```

Then activate the service account locally before running the tunnel:

```bash
gcloud auth activate-service-account --key-file=/path/to/key.json
```

> **Note:** Using a service account means the key file must be distributed to each developer or stored in a shared location. Personal accounts are simpler — no key files, no rotation, and each developer's access can be revoked individually.

**Verify your active account before opening the tunnel:**

```bash
gcloud config get-value account
```

If the wrong account is active, switch with `gcloud auth login` (personal) or `gcloud auth activate-service-account` (SA).

**If you see `Error [4033: not authorized']` when running the tunnel**, your active account is missing `roles/iap.tunnelResourceAccessor`. Grant it using the commands above, wait ~60 seconds for IAM to propagate, then retry. Also ensure the IAP API is enabled:

```bash
gcloud services enable iap.googleapis.com \
  --project=atg-event-streaming-platform
```

---

### Per-session: connecting from your machine

#### Step 1 — Open the IAP tunnel

A convenience script is already in the repository at `scripts/open_db_tunnel.sh`. Run it whenever you need to open the tunnel:

```bash
./scripts/open_db_tunnel.sh
```

If you get `permission denied`, make the script executable first (one-time):

```bash
chmod +x scripts/open_db_tunnel.sh
```

The script resolves the Cloud SQL private IP automatically and holds the tunnel open in the foreground on `localhost:5432`. Press **Ctrl+C** to close it when done.

> **Manual alternative** (if you need to run the tunnel in the background):
> ```bash
> gcloud compute ssh sql-bastion \
>   --project=atg-event-streaming-platform \
>   --zone=asia-south1-a \
>   --tunnel-through-iap \
>   -- -L 5432:<CLOUD_SQL_PRIVATE_IP>:5432 -N &
> echo "Tunnel PID: $!"
> # Kill it when done: kill <PID>
> ```

#### Step 2 — Connect with any Postgres client

**psql:**

```bash
PGPASSWORD="<password>" psql \
  --host=127.0.0.1 \
  --port=5432 \
  --username=atg_eve_str_user \
  --dbname=atg_eve_str_db
```

**DBeaver / TablePlus / DataGrip:**

| Field | Value |
|---|---|
| Host | `127.0.0.1` |
| Port | `5432` |
| Database | `atg_eve_str_db` |
| Username | `atg_eve_str_user` |
| Password | *(from Secret Manager — see below)* |

#### Retrieving the database password

```bash
gcloud secrets versions access latest \
  --secret=<sql_user_password_secret_id> \
  --project=atg-event-streaming-platform
```

The secret ID is in `terraform/terraform.control-plane.auto.tfvars` under `sql_user_password_secret_id`.

---

---

### Bastion lifecycle (cost management)

The bastion must be **running** for tunnels to work. Since you need 24/7 access, leave it running.

To stop when you know the DB won't be needed (e.g. long holiday):

```bash
gcloud compute instances stop sql-bastion \
  --project=atg-event-streaming-platform --zone=asia-south1-a
```

To start again:

```bash
gcloud compute instances start sql-bastion \
  --project=atg-event-streaming-platform --zone=asia-south1-a
```

**Cost:** e2-micro in asia-south1 is approximately $6/month running 24/7. Stopped instances incur only the disk cost (~$0.40/month).

---

## Option B — Authorized Networks (fixed IPs only)

If all developers connect from known static IP addresses (fixed office broadband, static home connection), you can keep the public IP on Cloud SQL and restrict it to those addresses. Cloud SQL Proxy continues to work exactly as it does today.

### Add authorized IPs

```bash
gcloud sql instances patch atg-eve-str-pg-control-plane-db \
  --authorized-networks="<IP1>/32,<IP2>/32" \
  --project=atg-event-streaming-platform
```

To view current authorized networks:

```bash
gcloud sql instances describe atg-eve-str-pg-control-plane-db \
  --project=atg-event-streaming-platform \
  --format="value(settings.ipConfiguration.authorizedNetworks)"
```

### Add a new developer IP

```bash
# Get current list first
CURRENT="$(gcloud sql instances describe atg-eve-str-pg-control-plane-db \
  --project=atg-event-streaming-platform \
  --format='json(settings.ipConfiguration.authorizedNetworks)' | \
  python3 -c "import json,sys; nets=json.load(sys.stdin)['settings']['ipConfiguration'].get('authorizedNetworks',[]); print(','.join(n['value'] for n in nets))")"

gcloud sql instances patch atg-eve-str-pg-control-plane-db \
  --authorized-networks="${CURRENT},<NEW_IP>/32" \
  --project=atg-event-streaming-platform
```

### Limitations

- Any developer whose IP changes (ISP reassignment, travel, new location) loses access and needs the list updated — requires a project admin each time.
- The DB port is publicly reachable from the authorized IPs; credential security is the only remaining layer.
- Not suitable for teams where developers work from multiple locations or use dynamic IPs.

---

## Security and work laptop suitability

### Why this method is secure

**No open ports to the internet**
The Cloud SQL instance has no public IP. The bastion VM has no external IP. There is nothing for an attacker to connect to from the internet — no port to scan or probe.

**IAP is the gatekeeper**
All traffic goes through Google's Identity-Aware Proxy. IAP verifies your Google identity before establishing the tunnel. Even if someone intercepted the connection attempt, they cannot get through without a valid Google account that has been explicitly granted `roles/iap.tunnelResourceAccessor`.

**Traffic is encrypted in transit**
The IAP tunnel uses TLS. Your DB traffic is encrypted between your laptop and Google's infrastructure, and between IAP and the bastion.

**Full audit trail**
Every IAP tunnel connection is logged in Cloud Audit Logs — who connected, when, and from which IP. This is better than a public IP with authorized networks, which has no per-user visibility.

**Credentials never leave your machine**
You authenticate with `gcloud auth login` using your existing Google account. No key files to store, share, or accidentally commit to git.

---

### Work laptop considerations

| Concern | Status |
|---|---|
| Requires gcloud CLI | Standard dev tool, unlikely to be blocked by IT |
| Outbound port | IAP tunnels over port 443 (HTTPS) — almost never blocked by corporate firewalls |
| VPN required | No — works on any network including office, home, or coffee shop |
| Special firewall exceptions | None — all traffic is outbound from your laptop |
| Corporate proxy | gcloud respects the `HTTPS_PROXY` environment variable if your laptop routes through a corporate proxy |

---

### The one risk to be aware of

If your **Google account is compromised**, an attacker can open a tunnel. Mitigate this with:

- **2-Step Verification** on your Google account (should already be enforced by your organisation)
- **Prompt access revocation** when someone leaves the team:

```bash
gcloud projects remove-iam-policy-binding atg-event-streaming-platform \
  --member="user:<leaver@example.com>" \
  --role="roles/iap.tunnelResourceAccessor"
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `Permission denied (publickey)` on IAP tunnel | Developer not granted `compute.osLogin` or no SSH key | Run the IAP grant commands in step 5; or add developer's public key via `gcloud compute os-login ssh-keys add` |
| `Error: dial tcp 127.0.0.1:5432: connect: connection refused` | Tunnel not running or wrong local port | Ensure the `gcloud compute ssh ... -L 5432:...` command is running in another terminal |
| `FATAL: password authentication failed` | Wrong password | Retrieve from Secret Manager — see above |
| `could not connect to server` after tunnel starts | Wrong Cloud SQL private IP in tunnel command | Re-run the `gcloud sql instances describe` command to confirm the current private IP |
| `Error [4033: 'not authorized']` or `Access Not Configured` | `iap.googleapis.com` API not enabled, or account missing `roles/iap.tunnelResourceAccessor` | Enable the API (step 1 of setup) and grant the IAM role (step 7 of setup) |
| `Quota exceeded` for IAP | Multiple long-running tunnels from same account | Use a single shared tunnel or service account for the team |
| Authorized network not working (Option B) | IP not in authorized list or CIDR wrong | Confirm your external IP: `curl -s ifconfig.me` and compare against the authorized networks list |
| `PERMISSION_DENIED: Permission 'networkmanagement.connectivitytests.create' denied` | `gcloud compute ssh` ran a connectivity pre-check using the wrong active account (e.g. the terraform-deployer SA). This SA lacks Network Management permissions. | Switch to your personal account: `gcloud auth login && gcloud config set account your@email.com`. Verify with `gcloud config get-value account` before opening the tunnel. Do not use the terraform-deployer SA for IAP tunnels. |
