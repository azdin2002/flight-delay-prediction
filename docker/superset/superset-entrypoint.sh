#!/usr/bin/env bash
set -euo pipefail

: "${SUPERSET_SECRET_KEY:?SUPERSET_SECRET_KEY is empty}"
: "${SUPERSET_ADMIN_USER:?SUPERSET_ADMIN_USER is empty}"
: "${SUPERSET_ADMIN_PASSWORD:?SUPERSET_ADMIN_PASSWORD is empty}"

superset db upgrade

superset init

python - <<'PY'
import os

from superset.app import create_app

app = create_app()
with app.app_context():
    sm = app.appbuilder.sm
    username = os.environ["SUPERSET_ADMIN_USER"]
    if sm.find_user(username=username):
        print("admin user already exists")
    else:
        role = sm.find_role("Admin")
        if role is None:
            raise SystemExit("Admin role not found")
        user = sm.add_user(
            username=username,
            first_name="Admin",
            last_name="User",
            email="admin@example.com",
            role=role,
            password=os.environ["SUPERSET_ADMIN_PASSWORD"],
        )
        if not user:
            raise SystemExit("admin user creation returned a falsy value")
        print("admin user created")
PY

HYPHEN_SYMBOL='-'

exec gunicorn \
    --bind "${SUPERSET_BIND_ADDRESS:-0.0.0.0}:${SUPERSET_PORT:-8088}" \
    --access-logfile "${ACCESS_LOG_FILE:-$HYPHEN_SYMBOL}" \
    --error-logfile "${ERROR_LOG_FILE:-$HYPHEN_SYMBOL}" \
    --workers ${SERVER_WORKER_AMOUNT:-1} \
    --worker-class ${SERVER_WORKER_CLASS:-gthread} \
    --threads 4 \
    --log-level "${GUNICORN_LOGLEVEL:-info}" \
    --timeout 120 \
    --keep-alive ${GUNICORN_KEEPALIVE:-2} \
    --max-requests ${WORKER_MAX_REQUESTS:-0} \
    --max-requests-jitter ${WORKER_MAX_REQUESTS_JITTER:-0} \
    --limit-request-line ${SERVER_LIMIT_REQUEST_LINE:-0} \
    --limit-request-field_size ${SERVER_LIMIT_REQUEST_FIELD_SIZE:-0} \
    "${FLASK_APP}"
