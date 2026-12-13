# /opt/airflow/dags/utils/common.py
from collections.abc import Iterable
from datetime import timedelta
from typing import Protocol

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param
from airflow.sdk.exceptions import AirflowException, AirflowFailException

LOCAL_TZ = pendulum.timezone("Asia/Ho_Chi_Minh")
SCHEMA_CONTRACT_EXIT_CODE = 42


class LakehouseBashOperator(BashOperator):
    """BashOperator that fails immediately (no retry) on deterministic exit codes."""

    def __init__(
        self,
        *args,
        no_retry_exit_codes: tuple[int, ...] = (),
        no_retry_reason: str = "non-retryable task failure",
        **kwargs,
    ):
        super().__init__(*args, **kwargs)
        self.no_retry_exit_codes = no_retry_exit_codes
        self.no_retry_reason = no_retry_reason

    def execute(self, context):
        try:
            return super().execute(context)
        except AirflowException as exc:
            message = str(exc)
            for code in self.no_retry_exit_codes:
                if message.endswith(f"exit code {code}."):
                    raise AirflowFailException(
                        f"Non-retryable failure (exit code {code}): "
                        f"{self.no_retry_reason}."
                    ) from exc
            raise

DEFAULT_ARGS = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}


class _TableLookbackConfig(Protocol):
    table_name: str
    lookback_hours: int


def build_bronze_params(
    tables: Iterable[_TableLookbackConfig] = (),
) -> dict[str, Param]:
    """UI Trigger form fields shared across Bronze DAGs (global + per-table lookback)."""
    params: dict[str, Param] = {
        "lookback_hours_override": Param(
            None,
            type=["null", "integer"],
            minimum=0,
            title="All tables lookback override",
            description=(
                "Leave blank to use each table's default lookback window, "
                "or enter an integer (e.g. 0 for clean backfill) to override all tables."
            ),
        ),
    }
    for cfg in tables:
        params[f"lookback_{cfg.table_name}"] = Param(
            None,
            type=["null", "integer"],
            minimum=0,
            title=f"{cfg.table_name} lookback hours",
            description=(
                f"Override lookback hours for {cfg.table_name} "
                f"(default: {cfg.lookback_hours}). Takes priority over the global override."
            ),
        )
    return params


def build_bronze_spark_command(
    table_name: str,
    source_table: str,
    target_table: str,
    default_lookback_hours: int,
    app_name: str | None = None,
) -> str:
    """Build the spark-submit command for a single 1-hour Bronze load task."""
    table_param_key = f"lookback_{table_name}"
    lookback_jinja = (
        f"{{{{ params.get('{table_param_key}') "
        f"if params.get('{table_param_key}') is not none "
        "else (params.get('lookback_hours_override') "
        "if params.get('lookback_hours_override') is not none "
        f"else {default_lookback_hours}) }}}}"
    )
    app_name_flag = f"--app-name '{app_name}' " if app_name else ""
    return (
        "exec bash /opt/lakehouse/jobs/airflow_spark_submit.sh "
        "/opt/lakehouse/jobs/bronze_runner.py "
        f"--source-table '{source_table}' "
        f"--target-table '{target_table}' "
        f"{app_name_flag}"
        "--start-hour '{{ (dag_run.data_interval_start or dag_run.logical_date or dag_run.run_after).isoformat() }}' "
        f"--lookback-hours '{lookback_jinja}' "
        "--run-id '{{ run_id }}'"
    )
