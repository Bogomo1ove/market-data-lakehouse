FROM apache/airflow:slim-3.3.2-python3.12

WORKDIR /opt/airflow/project
COPY --chown=airflow:root requirements.txt .
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r requirements.txt \
    && pip check \
    && mkdir -p /opt/airflow/state

ENV PYTHONPATH=/opt/airflow/project
COPY --chown=airflow:root app ./app
COPY --chown=airflow:root scripts/__init__.py scripts/check_ohlcv_completeness.py ./scripts/
COPY --chown=airflow:root dags /opt/airflow/dags
