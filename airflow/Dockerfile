FROM apache/airflow:3.3.2-python3.12

# dbt lives in its own virtualenv so its dependencies never conflict with Airflow's.
USER root
RUN python -m venv /opt/dbt-venv \
 && /opt/dbt-venv/bin/pip install --no-cache-dir dbt-postgres dbt-bigquery \
 && chown -R airflow /opt/dbt-venv
USER airflow

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.12.txt"
