from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG


with DAG(
    dag_id="airflow_spark_iceberg_smoke_test",
    schedule=None,
    catchup=False,
    max_active_runs=1,
):
    run_iceberg_smoke_test = BashOperator(
        task_id="submit_iceberg_smoke_test",
        execution_timeout=timedelta(minutes=10),
        do_xcom_push=False,
        bash_command=(
            "exec bash /opt/lakehouse/jobs/airflow_spark_submit.sh "
            "/opt/lakehouse/jobs/iceberg_smoke_test.py"
        ),
    )
