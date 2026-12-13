# /opt/airflow/dags/task_groups/bronze.py
from dataclasses import dataclass
from datetime import timedelta

from airflow.sdk import task_group

from utils.common import (
    SCHEMA_CONTRACT_EXIT_CODE,
    LakehouseBashOperator,
    build_bronze_spark_command,
)
from utils.observability import create_emit_asset_task


@dataclass(frozen=True)
class BronzeTableConfig:
    table_name: str
    lookback_hours: int = 1
    source_schema: str = "public"
    target_schema: str = "iceberg.bronze"
    timeout_minutes: int = 10

    @property
    def source_table(self) -> str:
        return f"{self.source_schema}.{self.table_name}"

    @property
    def target_table(self) -> str:
        return f"{self.target_schema}.{self.table_name}"


# Central registry: customize lookback_hours per table here
ODOO_BRONZE_TABLES: tuple[BronzeTableConfig, ...] = (
    BronzeTableConfig("sale_order", lookback_hours=1),
    BronzeTableConfig("sale_order_line", lookback_hours=1),
    BronzeTableConfig("product_product", lookback_hours=4, timeout_minutes=15),
    BronzeTableConfig("res_partner", lookback_hours=2),
    BronzeTableConfig("product_template", lookback_hours=0),
)


def _create_load_task(
    cfg: BronzeTableConfig, pool: str | None = None
) -> LakehouseBashOperator:
    """Task factory: creates one Spark load task per table."""
    task_kwargs = {
        "task_id": f"load_{cfg.table_name}",
        "bash_command": build_bronze_spark_command(
            table_name=cfg.table_name,
            source_table=cfg.source_table,
            target_table=cfg.target_table,
            default_lookback_hours=cfg.lookback_hours,
        ),
        "execution_timeout": timedelta(minutes=cfg.timeout_minutes),
        "do_xcom_push": False,
        "no_retry_exit_codes": (SCHEMA_CONTRACT_EXIT_CODE,),
        "no_retry_reason": "schema contract violation",
    }
    if pool:
        task_kwargs["pool"] = pool

    return LakehouseBashOperator(**task_kwargs)


@task_group(group_id="bronze_odoo_ingestion")
def bronze_ingestion_group(
    tables: tuple[BronzeTableConfig, ...] = ODOO_BRONZE_TABLES,
    pool: str | None = None,
) -> None:
    """Creates a load -> emit_asset chain per Bronze table."""
    for cfg in tables:
        load_task = _create_load_task(cfg=cfg, pool=pool)
        emit_task = create_emit_asset_task(
            target_table=cfg.target_table,
            task_id=f"emit_{cfg.table_name}_asset",
        )
        load_task >> emit_task
