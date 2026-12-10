FROM apache/airflow:2.9.3-python3.11

# dbt ставится в отдельный venv: pip-резолвер не трогает окружение Airflow,
# поэтому версии Airflow-зависимостей не меняются.
USER root
RUN python -m venv /opt/dbt-venv

COPY requirements.txt /tmp/requirements.txt
# dbt-core пинится на 1.11.x: в dbt 1.12+ (dbt-oss) postgres-адаптер ещё экспериментальный.
RUN /opt/dbt-venv/bin/pip install --no-cache-dir --upgrade pip \
 && /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
 && /opt/dbt-venv/bin/python -c "import dbt.version as v; assert v.__version__.startswith('1.11.'), v.__version__; print('dbt-core', v.__version__)" \
 && /opt/dbt-venv/bin/dbt --version \
 && chown -R airflow:0 /opt/dbt-venv

ENV DBT_BIN=/opt/dbt-venv/bin/dbt

USER airflow
