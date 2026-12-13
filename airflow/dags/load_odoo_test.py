# /opt/airflow/dags/load_odoo_test.py
from datetime import timedelta

import pendulum
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from task_groups.bronze import BronzeTableConfig, bronze_ingestion_group
from task_groups.dbt_wap import dbt_wap_group
from utils.alerts import build_freshness_deadline_alert
from utils.common import DEFAULT_ARGS, LOCAL_TZ, build_bronze_params

TEST_BRONZE_TABLES: tuple[BronzeTableConfig, ...] = (
    BronzeTableConfig("test", lookback_hours=1),
)

with DAG(
    dag_id="bronze_load_odoo_test",
    schedule=CronDataIntervalTimetable("0 * * * *", timezone=LOCAL_TZ),
    start_date=pendulum.datetime(2026, 11, 18, 0, 0, tz=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,  # Keep 1 global parallelism slot free for SyncCallback deadline alerts
    default_args=DEFAULT_ARGS,
    params=build_bronze_params(TEST_BRONZE_TABLES),
    deadline=build_freshness_deadline_alert(
        interval=timedelta(minutes=15),
        slo_name="75m freshness SLO (60m hourly + 5m source + 10m pipeline)",
        severity="CRITICAL",
    ),
    tags=["odoo", "bronze", "silver", "wap", "test"],
):
    bronze_group = bronze_ingestion_group(tables=TEST_BRONZE_TABLES)
    silver_group = dbt_wap_group(
        layer="silver",
        group_id="silver_test_wap",
        select=["fqn:lakehouse.silver.test"],
        exclude=[],
        tables=["test"],
    )

    bronze_group >> silver_group
