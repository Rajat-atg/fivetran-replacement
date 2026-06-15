# Docker Local Deployment

Run the backend and frontend locally using Docker — no Cloud Run deployment needed. Useful for UI development, API testing, and debugging without a 15–20 minute cloud deploy cycle.

---

## Prerequisites

- Docker Desktop (or Docker Engine + Compose plugin)
- A Cloud SQL instance already provisioned (see [bootstrap guide](bootstrap-streaming-control-plane.md)) — or a local PostgreSQL instance
- A GCP service account key or active `gcloud auth application-default login`

---

## Directory context

All `docker build` commands below must be run from the **repo root** because the Dockerfiles copy files from multiple subdirectories:

```
ext_fr_event_streaming/          ← run commands here
├── ui/
│   ├── backend/Dockerfile
│   ├── frontend/Dockerfile
│   └── nginx/default.conf.template
├── terraform/
├── streaming/src/
└── scripts/
```

---

## Backend

### Build

```bash
docker build \
  -f ui/backend/Dockerfile \
  -t streaming-backend:local \
  .
```

### Run

```bash
docker run --rm -it \
  -p 8080:8080 \
  -e DB_HOST="YOUR_CLOUD_SQL_PRIVATE_OR_PUBLIC_IP" \
  -e DB_NAME="YOUR_DB_NAME" \
  -e DB_USER="YOUR_DB_USER" \
  -e DB_PASSWORD="YOUR_DB_PASSWORD" \
  -e GCP_PROJECT_ID="YOUR_GCP_PROJECT_ID" \
  -e BACKEND_GCP_PROJECT_ID="YOUR_GCP_PROJECT_ID" \
  -e GOOGLE_APPLICATION_CREDENTIALS="/gcp/key.json" \
  -v "$HOME/.config/gcloud/application_default_credentials.json:/gcp/key.json:ro" \
  streaming-backend:local
```

The API is now available at `http://localhost:8080`.

**Environment variables:**

| Variable | Required | Description |
|---|---|---|
| `DB_HOST` | Yes | PostgreSQL host (Cloud SQL public/private IP or `host.docker.internal` for local PG) |
| `DB_NAME` | Yes | Database name |
| `DB_USER` | Yes | Database username |
| `DB_PASSWORD` | Yes | Database password |
| `GCP_PROJECT_ID` | Yes | GCP project for Cloud API calls |
| `BACKEND_GCP_PROJECT_ID` | Yes | Same as above (used internally) |
| `GOOGLE_APPLICATION_CREDENTIALS` | Yes | Path to service account key JSON inside the container |
| `JWT_EXPIRY_HOURS` | No | Token expiry in hours (default: `24`) |

> **Using ADC instead of a key file:** If you have run `gcloud auth application-default login`, mount the ADC file as shown above. It is at `~/.config/gcloud/application_default_credentials.json` on macOS/Linux.

> **Connecting to Cloud SQL public IP:** Make sure your machine's IP is authorised (see [README](../batch/dag_generator/README.md#authorising-your-ip-for-public-access)).

> **Connecting to a local PostgreSQL:** Use `DB_HOST=host.docker.internal` (macOS/Linux with Docker Desktop) to reach a PostgreSQL instance running on your host machine.

### Verify the backend is running

```bash
curl http://localhost:8080/health
# or
curl http://localhost:8080/docs   # Swagger UI (FastAPI auto-generated)
```

---

## Frontend

### Build

```bash
docker build \
  -f ui/frontend/Dockerfile \
  --build-arg VITE_API_BASE_URL=/api/v1 \
  --build-arg VITE_GOOGLE_CLIENT_ID="YOUR_GOOGLE_CLIENT_ID" \
  -t streaming-frontend:local \
  .
```

**Build args:**

| Arg | Default | Description |
|---|---|---|
| `VITE_API_BASE_URL` | `/api/v1` | API prefix proxied by nginx to the backend. Keep as `/api/v1` when running with nginx. |
| `VITE_GOOGLE_CLIENT_ID` | (set in Dockerfile) | Google OAuth 2.0 browser client ID. Do not put a Google client secret in the frontend image. |

### Run (frontend → nginx → backend)

The frontend nginx container proxies `/api/` requests to the backend. Point it at the backend container:

```bash
docker run --rm -it \
  -p 3000:8080 \
  -e BACKEND_UPSTREAM_URL="http://host.docker.internal:8080" \
  streaming-frontend:local
```

Open `http://localhost:3000` in your browser.

> `BACKEND_UPSTREAM_URL` is substituted into the nginx config at container start. Use `host.docker.internal:8080` to reach the backend container running on port 8080 of your host.

---

## Running both together with Docker Compose

Create a `docker-compose.local.yml` at the repo root (not committed — add to `.gitignore`):

```yaml
services:
  backend:
    build:
      context: .
      dockerfile: ui/backend/Dockerfile
    ports:
      - "8080:8080"
    environment:
      DB_HOST: host.docker.internal      # or your Cloud SQL IP
      DB_NAME: YOUR_DB_NAME
      DB_USER: YOUR_DB_USER
      DB_PASSWORD: YOUR_DB_PASSWORD
      GCP_PROJECT_ID: YOUR_GCP_PROJECT_ID
      BACKEND_GCP_PROJECT_ID: YOUR_GCP_PROJECT_ID
      GOOGLE_APPLICATION_CREDENTIALS: /gcp/key.json
    volumes:
      - "${HOME}/.config/gcloud/application_default_credentials.json:/gcp/key.json:ro"

  frontend:
    build:
      context: .
      dockerfile: ui/frontend/Dockerfile
      args:
        VITE_API_BASE_URL: /api/v1
        VITE_GOOGLE_CLIENT_ID: YOUR_GOOGLE_CLIENT_ID
    ports:
      - "3000:8080"
    environment:
      BACKEND_UPSTREAM_URL: http://backend:8080
    depends_on:
      - backend
```

```bash
docker compose -f docker-compose.local.yml up --build
```

- Frontend: `http://localhost:3000`
- Backend API: `http://localhost:8080`
- Backend Swagger docs: `http://localhost:8080/docs`

---

## Rebuilding after code changes

The backend copies source files at build time (`COPY ui/backend /app`), so any code change requires a rebuild:

```bash
# Backend only
docker compose -f docker-compose.local.yml up --build backend

# Frontend only (also rebuilds the Vite bundle)
docker compose -f docker-compose.local.yml up --build frontend
```

---

## Using a local PostgreSQL instead of Cloud SQL

If you don't have Cloud SQL access, spin up a local PostgreSQL container and apply the schema:

```bash
# Start local PostgreSQL
docker run --rm -d \
  --name local-pg \
  -e POSTGRES_DB=control_plane \
  -e POSTGRES_USER=cp_user \
  -e POSTGRES_PASSWORD=cp_pass \
  -p 5432:5432 \
  postgres:16-alpine

# Apply the schema
PGPASSWORD=cp_pass psql -h localhost -U cp_user -d control_plane \
  -f ui/backend/schema/control_plane_data_plane.sql
```

Then set in the backend container:
```
DB_HOST=host.docker.internal
DB_NAME=control_plane
DB_USER=cp_user
DB_PASSWORD=cp_pass
```
