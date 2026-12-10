FROM apache/airflow:2.9.3-python3.11

# dbt ставится в отдельный venv: pip-резолвер не трогает окружение Airflow,
# поэтому версии Airflow-зависимостей не меняются.
USER root
RUN python -m venv /opt/dbt-venv

COPY requirements.txt /tmp/requirements.txt
RUN /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && chown -R airflow:0 /opt/dbt-venv

ENV DBT_BIN=/opt/dbt-venv/bin/dbt

USER airflow
