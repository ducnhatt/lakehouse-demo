FROM apache/airflow:3.3.2-python3.10

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

USER airflow
RUN python -m venv /home/airflow/spark-client \
    && /home/airflow/spark-client/bin/pip install --no-cache-dir pyspark==3.5.8

COPY infrastructure/airflow/dbt-requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt

RUN python -m pip install --no-cache-dir "apache-airflow==3.3.2" "astronomer-cosmos==1.14.2" \
    && python -m pip check
