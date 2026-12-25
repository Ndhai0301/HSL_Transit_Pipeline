ARG AIRFLOW_VERSION=3.4.1
FROM apache/airflow:${AIRFLOW_VERSION}-python3.11
USER root 
Run python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir "dbt-core==1.12.8" "dbt-postgres==1.11.0" \
    && /opt/dbt-venv/bin/dbt --version
USER airflow 