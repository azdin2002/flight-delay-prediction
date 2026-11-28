ARG AIRFLOW_VERSION=2.11.2
FROM flight-prediction-spark:4.2.1
ARG AIRFLOW_VERSION
# Spark image id 3c07dc72cc16, Python 3.10.12, verified 2026-11-28
USER root
ENV AIRFLOW_HOME=/opt/airflow PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.10.txt" && rm -f /tmp/requirements.txt
COPY --chmod=0755 airflow-entrypoint.sh /usr/local/bin/airflow-entrypoint.sh
RUN mkdir -p /opt/airflow/dags /opt/airflow/logs && chown -R 185:185 /opt/airflow
USER 185
WORKDIR /opt/airflow
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/airflow-entrypoint.sh"]
