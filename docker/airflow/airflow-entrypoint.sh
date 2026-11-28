#!/usr/bin/env bash
set -euo pipefail

: "${AIRFLOW_ADMIN_USER:?AIRFLOW_ADMIN_USER is empty}"
: "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD is empty}"

airflow db migrate

python3 - <<'PY'
import os

from airflow.www.app import create_app

username = os.environ["AIRFLOW_ADMIN_USER"]
password = os.environ["AIRFLOW_ADMIN_PASSWORD"]
app = create_app()
with app.app_context():
    sm = app.appbuilder.sm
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
            password=password,
        )
        if not user:
            raise SystemExit("admin user creation failed")
        print("admin user created")
PY

airflow scheduler &
exec airflow webserver --port 8080
