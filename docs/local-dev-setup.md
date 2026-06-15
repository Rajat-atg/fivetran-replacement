# Local Development Setup

Run backend and frontend directly in your terminal — no Docker, no Cloud Run. Changes to Python or React files take effect immediately.

---

## Prerequisites

| Tool | Version | Install |
|---|---|---|
| Python | 3.11+ | `brew install python` or [python.org](https://python.org) |
| Node.js | 20+ | `brew install node` or [nodejs.org](https://nodejs.org) |
| gcloud CLI | any | [cloud.google.com/sdk](https://cloud.google.com/sdk/docs/install) |
| PostgreSQL client (`psql`) | any | `brew install libpq` |

---

## One-time setup

### 1. Authenticate with GCP

```bash
gcloud auth application-default login
```

This creates `~/.config/gcloud/application_default_credentials.json`, which the backend reads automatically via `GOOGLE_APPLICATION_CREDENTIALS`.

### 2. Backend — Python virtual environment

```bash
cd ui/backend
python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 3. Frontend — Node dependencies

```bash
cd ui/frontend
npm install
```

---

## Backend

### Environment variables

The backend reads DB credentials and GCP config from environment variables. Create a `.env` file in `ui/backend/` (never commit this):

```bash
# ui/backend/.env
DB_HOST=YOUR_CLOUD_SQL_PUBLIC_IP      # or localhost if using local PG
DB_NAME=YOUR_DB_NAME
DB_USER=YOUR_DB_USER
DB_PASSWORD=YOUR_DB_PASSWORD
GCP_PROJECT_ID=YOUR_GCP_PROJECT_ID
BACKEND_GCP_PROJECT_ID=YOUR_GCP_PROJECT_ID
GOOGLE_APPLICATION_CREDENTIALS=/Users/YOUR_USERNAME/.config/gcloud/application_default_credentials.json
```

> The backend uses `python-dotenv` — it loads `.env` automatically on startup.

### Run

```bash
cd ui/backend
source .venv/bin/activate

# Run on port 8000 (matches the Vite proxy target — see Frontend section)
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

`--reload` watches for file changes and restarts automatically. The API is available at:
- **API base:** `http://localhost:8000/api/v1/`
- **Swagger UI:** `http://localhost:8000/docs`
- **Health check:** `http://localhost:8000/health`

> **Port note:** The Dockerfile uses port `8080`, but locally `8000` is preferred because `vite.config` proxies `/api` → `http://localhost:8000` by default. If you use `8080` instead, update the proxy target in `ui/frontend/vite.config.ts`.

### Verify it's working

```bash
curl http://localhost:8000/health
# → {"status": "ok"}

curl http://localhost:8000/docs
# → HTML (open in browser)
```

---

## Frontend

The Vite dev server runs on port `3000` and proxies all `/api/...` requests to the backend at `localhost:8000`.

```bash
cd ui/frontend
npm run dev
```

Open `http://localhost:3000` in your browser. The frontend will hot-reload on every file save.

### How the proxy works

From `vite.config.ts`:

```ts
server: {
  port: 3000,
  proxy: {
    "/api": {
      target: "http://localhost:8000",   // ← backend
      changeOrigin: true,
    },
  },
},
```

Any request the browser makes to `http://localhost:3000/api/v1/...` is transparently forwarded to `http://localhost:8000/api/v1/...`. No CORS issues, no separate nginx needed.

### Google OAuth in local dev

The frontend is built with `VITE_GOOGLE_CLIENT_ID` baked in at build time (Dockerfile `--build-arg`). In `npm run dev`, Vite reads these from a `.env.local` file in `ui/frontend/`:

```bash
# ui/frontend/.env.local  (never commit)
VITE_API_BASE_URL=/api/v1
VITE_GOOGLE_CLIENT_ID=YOUR_GOOGLE_CLIENT_ID
```

---

## Running both together

Open two terminal tabs:

**Tab 1 — Backend:**
```bash
cd ui/backend
source .venv/bin/activate
uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

**Tab 2 — Frontend:**
```bash
cd ui/frontend
npm run dev
```

Then open `http://localhost:3000`.

---

## Using a local PostgreSQL (no Cloud SQL needed)

If you don't have Cloud SQL access, run a local PostgreSQL instance and apply the schema:

```bash
# Start PostgreSQL (macOS with Homebrew)
brew services start postgresql@16

# Or with Docker
docker run --rm -d --name local-pg \
  -e POSTGRES_DB=control_plane \
  -e POSTGRES_USER=cp_user \
  -e POSTGRES_PASSWORD=cp_pass \
  -p 5432:5432 \
  postgres:16-alpine

# Apply the schema
PGPASSWORD=cp_pass psql -h localhost -U cp_user -d control_plane \
  -f ui/backend/schema/control_plane_data_plane.sql
```

Then in `ui/backend/.env`:
```
DB_HOST=localhost
DB_NAME=control_plane
DB_USER=cp_user
DB_PASSWORD=cp_pass
```

---

## Quick reference

| What | URL |
|---|---|
| Frontend | `http://localhost:3000` |
| Backend API | `http://localhost:8000/api/v1/` |
| Swagger UI | `http://localhost:8000/docs` |
| Health check | `http://localhost:8000/health` |

| Command | What it does |
|---|---|
| `uvicorn app.main:app --port 8000 --reload` | Start backend with auto-reload |
| `npm run dev` | Start frontend dev server on port 3000 |
| `npm run build` | Build production bundle (output to `dist/`) |
| `npm run preview` | Serve the production bundle locally on port 8080 |
