# Airflow orchestrator. Spark (for the backfill job) and dbt each get their own virtualenv so
# their dependencies cannot clash with Airflow's pinned ones.
FROM python:3.11-slim-bookworm

ARG AIRFLOW_VERSION=2.9.3

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*

ENV AIRFLOW_HOME=/opt/airflow \
    AIRFLOW__CORE__LOAD_EXAMPLES=false \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/dags \
    PROJECT_DIR=/opt/project \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.11.txt"

COPY requirements.txt requirements-dbt.txt /tmp/
RUN python -m venv /opt/spark-venv && /opt/spark-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
    && python -m venv /opt/dbt-venv && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

# Pre-download the Delta and Kafka connector jars (skipped if the build machine is offline)
COPY docker/prewarm.py /tmp/prewarm.py
RUN /opt/spark-venv/bin/python /tmp/prewarm.py || echo "prewarm skipped (jars will download at first run)"

WORKDIR /opt/airflow
EXPOSE 8080
# `standalone` runs the webserver, scheduler and triggerer in one container (fine for local use)
CMD ["airflow", "standalone"]
