FROM apache/airflow:slim-3.3.2-python3.12

WORKDIR /opt/airflow/project
COPY --chown=airflow:root requirements.txt .
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r requirements.txt \
    && pip check \
    && mkdir -p /opt/airflow/state

ENV PYTHONPATH=/opt/airflow/project

COPY --chown=airflow:root requirements-dbt.txt .
RUN python -m venv /opt/airflow/dbt-venv \
    && /opt/airflow/dbt-venv/bin/pip install --no-cache-dir -r requirements-dbt.txt \
    && /opt/airflow/dbt-venv/bin/pip check

ENV DBT_EXTENSION_DIR=/opt/airflow/duckdb-extensions
COPY --chown=airflow:root scripts/__init__.py scripts/install_duckdb_extensions.py ./scripts/
RUN /opt/airflow/dbt-venv/bin/python -m scripts.install_duckdb_extensions

COPY --chown=airflow:root app ./app
COPY --chown=airflow:root scripts/__init__.py scripts/check_ohlcv_completeness.py scripts/check_lakehouse_health.py scripts/run_dbt.py ./scripts/
COPY --chown=airflow:root dbt ./dbt
COPY --chown=airflow:root dags /opt/airflow/dags
