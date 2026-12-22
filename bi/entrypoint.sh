#!/usr/bin/env bash
set -euo pipefail

export SUPERSET_HOME="${SUPERSET_HOME:-/app/superset_home}"
mkdir -p "${SUPERSET_HOME}"

ADMIN_USER="${SUPERSET_ADMIN_USERNAME:-admin}"
ADMIN_PASSWORD="${SUPERSET_ADMIN_PASSWORD:-admin}"
ADMIN_EMAIL="${SUPERSET_ADMIN_EMAIL:-admin@pdf.local}"

# Upgrade Superset metadata DB and ensure roles/permissions are initialized.
superset db upgrade

# Idempotent admin creation (exits 0 if the user already exists).
if ! superset fab list-users | grep -q "username:${ADMIN_USER} "; then
    superset fab create-admin \
        --username "${ADMIN_USER}" \
        --firstname "PDF" \
        --lastname "Admin" \
        --email "${ADMIN_EMAIL}" \
        --password "${ADMIN_PASSWORD}"
fi

superset init
python /app/bi/bootstrap.py

exec /usr/bin/run-server.sh
