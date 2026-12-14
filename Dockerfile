FROM apache/airflow:3.4.0

USER root
RUN python -m venv /opt/dbt_venv \
 && /opt/dbt_venv/bin/pip install --no-cache-dir \
    "dbt-core==1.12.7" "dbt-postgres==1.11.0" "dbt-redshift==1.11.1"

USER airflow
COPY --chown=airflow:root requirements-bronze.txt /tmp/requirements-bronze.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "astronomer-cosmos==1.16.0" \
    -r /tmp/requirements-bronze.txt
