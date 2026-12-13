#!/usr/bin/env bash
set -euo pipefail

# The pip-installed launcher needs this interpreter before it reads --conf.
export PYSPARK_DRIVER_PYTHON=/home/airflow/spark-client/bin/python
export PYTHONPATH="/opt/lakehouse/jobs:${PYTHONPATH:-}"
exec /home/airflow/spark-client/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --conf spark.driver.host=airflow-scheduler \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.pyspark.driver.python=/home/airflow/spark-client/bin/python \
  --conf spark.pyspark.python=python3 \
  --conf spark.cores.max=2 \
  --conf spark.jars.ivy=/tmp/airflow-spark-ivy \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///tmp/spark-events \
  --executor-cores 1 \
  --executor-memory 1g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.10.0,org.postgresql:postgresql:42.7.11 \
  "$@"
