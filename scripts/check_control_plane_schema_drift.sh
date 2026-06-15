#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: $0 postgresql://USER:PASSWORD@HOST:PORT/DATABASE" >&2
  exit 2
fi

TARGET_DSN="$1"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SCHEMA_FILE="${REPO_ROOT}/db/schema/control_plane_data_plane.sql"
WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/control-plane-schema-drift.XXXXXX")"
PGDATA="${WORK_DIR}/pgdata"
PORT="${SCHEMA_DIFF_LOCAL_PORT:-55432}"
PG_DUMP_BIN="${PG_DUMP_BIN:-pg_dump}"

cleanup() {
  pg_ctl -D "${PGDATA}" stop -m fast >/dev/null 2>&1 || true
  rm -rf "${WORK_DIR}"
}
trap cleanup EXIT

initdb -D "${PGDATA}" --auth=trust --no-locale >/dev/null
pg_ctl -D "${PGDATA}" -o "-p ${PORT}" -l "${WORK_DIR}/postgres.log" start >/dev/null
createdb -h 127.0.0.1 -p "${PORT}" expected_control_plane
psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p "${PORT}" \
  -d expected_control_plane -f "${SCHEMA_FILE}" >/dev/null

"${PG_DUMP_BIN}" --schema-only --no-owner --no-privileges \
  -h 127.0.0.1 -p "${PORT}" -d expected_control_plane \
  >"${WORK_DIR}/expected.sql"
"${PG_DUMP_BIN}" --schema-only --no-owner --no-privileges \
  --dbname="${TARGET_DSN}" >"${WORK_DIR}/actual.sql"

normalize_dump() {
  sed \
    -e '/^-- Dumped from database version/d' \
    -e '/^-- Dumped by pg_dump version/d' \
    -e '/^\\\(un\\)\\?restrict /d' \
    "$1"
}

normalize_dump "${WORK_DIR}/expected.sql" >"${WORK_DIR}/expected.normalized.sql"
normalize_dump "${WORK_DIR}/actual.sql" >"${WORK_DIR}/actual.normalized.sql"

if diff -u "${WORK_DIR}/expected.normalized.sql" "${WORK_DIR}/actual.normalized.sql"; then
  echo "Control-plane schema matches the canonical schema."
  exit 0
fi

echo "Control-plane schema drift detected." >&2
exit 1
