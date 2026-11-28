# Base image digest sha256:16b50bbef6648912a79e3293d418fefa743ce555d36c5af6b85d859119ed7f88 verified 2026-11-28
ARG SUPERSET_VERSION=6.1.0
FROM apache/superset:${SUPERSET_VERSION}
USER root
COPY requirements.txt /tmp/requirements.txt
RUN uv pip install --python /app/.venv/bin/python --no-cache -r /tmp/requirements.txt && rm -f /tmp/requirements.txt
COPY --chmod=0755 superset-entrypoint.sh /usr/local/bin/superset-entrypoint.sh
RUN mkdir -p /app/superset_home && chown superset:superset /app/superset_home
USER superset
CMD ["/usr/local/bin/superset-entrypoint.sh"]
