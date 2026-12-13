from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG



with DAG(
    dag_id="bronze_load_odoo_product_template",
    schedule="0 * * * *",
    start_date=datetime(2026, 11, 18, 0, 0, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh")),
    catchup=True,
    max_active_runs=1,
):
    load_product_template = BashOperator(
        task_id="load_product_template_to_bronze",
        execution_timeout=timedelta(minutes=10),
        do_xcom_push=False,
        bash_command=(
            "exec bash /opt/lakehouse/jobs/airflow_spark_submit.sh "
            "/opt/lakehouse/jobs/bronze/bronze_load_odoo_product_template.py "
            "--interval-start '{{ data_interval_start.isoformat() }}' "
            "--interval-end '{{ data_interval_end.isoformat() }}' "
            "--run-id '{{ run_id }}'"
        ),
    )
