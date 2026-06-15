# Streaming Frontend (Vite + React)

UI for validation and pipeline deployment flows.

## Local Development

```bash
cd extraction/src/streaming/frontend
npm install
npm run dev
```

Default dev URL: `http://localhost:3000`

## Build

```bash
cd extraction/src/streaming/frontend
npm run build
```

## Runtime Env Inputs

- `VITE_API_BASE_URL`
- `VITE_GOOGLE_CLIENT_ID`
- `VITE_GOOGLE_SECRET_KEY`

For container builds, these are set through Docker build args in `extraction/src/streaming/frontend/Dockerfile`.
