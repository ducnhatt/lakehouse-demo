"""Run all Bronze-to-Silver dbt models after the Bronze assets are updated."""

from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import Asset
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

DBT_PROJECT = Path("/opt/lakehouse/dbt")
DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"

BRONZE_TABLES = (
    "product_product",
    "product_template",
    "res_partner",
    "sale_order",
    "sale_order_line",
)

def build_bronze_asset(table_name: str) -> Asset:
    """Use the same asset identity emitted by the Bronze task group."""
    return Asset(
        name=f"iceberg.bronze.{table_name}",
        uri=f"iceberg://lakehouse/bronze/{table_name}",
        group="bronze",
    )


BRONZE_ASSETS: list[Asset] = [
    build_bronze_asset(table_name) for table_name in BRONZE_TABLES
]


dbt_silver = DbtDag(
    dag_id="dbt_silver",
    # A list of assets is an AND condition: all five Bronze assets are required.
    schedule=BRONZE_ASSETS,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["dbt", "cosmos", "silver"],
    project_config=ProjectConfig(dbt_project_path=DBT_PROJECT),
    profile_config=ProfileConfig(
        profile_name="lakehouse",
        target_name="dev",
        profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
    ),
    execution_config=ExecutionConfig(
        execution_mode=ExecutionMode.LOCAL,
        dbt_executable_path=DBT_EXECUTABLE,
    ),
    render_config=RenderConfig(
        load_method=LoadMode.DBT_LS,
        select=["path:models/silver"],
        test_behavior=TestBehavior.AFTER_ALL,
    ),
    operator_args={"install_deps": False, "retries": 1},
)
