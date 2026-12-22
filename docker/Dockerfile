FROM apache/airflow:3.3.1-python3.10

ARG PYTHON_VERSION=3.10

USER root

# Install Google Cloud CLI, including gcloud and bq.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        gnupg \
    && install -d -m 0755 /usr/share/keyrings \
    && curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg \
       | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" \
       > /etc/apt/sources.list.d/google-cloud-sdk.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends google-cloud-cli \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p \
    /home/airflow/.aws \
    /home/airflow/.config/gcloud \
    /home/airflow/.dbt \
    && chown -R airflow:root /home/airflow/.aws \
       /home/airflow/.config \
       /home/airflow/.dbt

USER airflow

COPY docker/requirements-docker.txt /tmp/requirements-docker.txt

RUN pip install --no-cache-dir \
    "apache-airflow==${AIRFLOW_VERSION}" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt" \
    -r /tmp/requirements-docker.txt

ENV CDEBITE_PROJECT_DIR=/opt/airflow/cdebite
ENV CDEBITE_PYTHON=/usr/local/bin/python
ENV CDEBITE_DBT=dbt
ENV PYTHONPATH=/opt/airflow/cdebite/src
ENV DBT_PROFILES_DIR=/home/airflow/.dbt

WORKDIR /opt/airflow/cdebite

COPY --chown=airflow:root src/ /opt/airflow/cdebite/src/
COPY --chown=airflow:root dbt/ /opt/airflow/cdebite/dbt/
COPY --chown=airflow:root airflow/dags/ /opt/airflow/dags/
