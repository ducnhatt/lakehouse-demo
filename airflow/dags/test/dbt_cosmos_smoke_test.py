"""Manually run the dbt smoke-test model through Cosmos and Spark Thrift."""

from datetime import datetime, timezone
from pathlib import Path

from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode, TestBehavior


DBT_PROJECT = Path("/opt/lakehouse/dbt")
DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"

dbt_cosmos_smoke_test = DbtDag(
    dag_id="dbt_cosmos_smoke_test",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["dbt", "cosmos", "test"],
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
        select=["platform_smoke_test"],
        test_behavior=TestBehavior.NONE,
    ),
    operator_args={"install_deps": False, "retries": 0},
)
