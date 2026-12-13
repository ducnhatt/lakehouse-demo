"""Manual, one-table Bronze benchmark. No changes to the production runner."""
import hashlib
from datetime import timedelta

import pendulum
from airflow.sdk import Asset, DAG, Metadata, Param, task

from task_groups.bronze import ODOO_BRONZE_TABLES
from utils.common import LakehouseBashOperator, SCHEMA_CONTRACT_EXIT_CODE
from utils.observability import fetch_latest_batch_metrics

TABLES = [cfg.table_name for cfg in ODOO_BRONZE_TABLES]

with DAG(
    dag_id="bronze_benchmark",
    schedule=None,
    start_date=pendulum.datetime(2026, 11, 18, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=True,
    default_args={"retries": 0},
    render_template_as_native_obj=False,
    params={
        "table": Param("sale_order", type="string", enum=TABLES),
        "start_hour": Param(
            "", type="string",
            description="Required fixed ISO timestamp on the hour with timezone, e.g. 2026-12-11T16:00:00+07:00. Reuse for every trial.",
        ),
        "lookback_hours": Param(1, type="integer", minimum=0, maximum=87600),
        "jdbc_partitions": Param(8, type="integer", minimum=1, maximum=64),
        "jdbc_fetchsize": Param(10000, type="integer", minimum=1, maximum=100000),
        "jdbc_target_rows": Param(250000, type="integer", minimum=1, maximum=1000000000),
        "write_target_rows": Param(100000, type="integer", minimum=1, maximum=1000000000),
        "write_mode": Param("production", type="string", enum=["production", "round_robin_2"]),
        "mode": Param("existing_empty", type="string", enum=["existing_empty", "initial_load"]),
        "trial_label": Param("baseline", type="string", pattern="^[A-Za-z0-9_-]{1,40}$"),
    },
    tags=["bronze", "benchmark", "manual"],
    doc_md="""
One table per run, using the production Spark launcher and shared Bronze job.
write_mode=production delegates unchanged; round_robin_2 changes only the benchmark writer.
Set a fixed timezone-aware start_hour and lookback after source generation ends.
Each run gets its own namespace under warehouse/bronze/_benchmark/.
existing_empty clones the production table DDL before timing the load;
initial_load lets the production runner create the table.
All load tasks have a 60-minute timeout and no Airflow retry.
Compare load_bronze and its Spark event log, not whole-DAG duration.
Metrics remain in the shared observability table with a benchmark layer.
Results are retained: no automatic deletion. See docs/bronze-benchmark.md.
""",
) as dag:

    @task(task_id="validate_trial")
    def validate_trial(params=None, run_id=None):
        if not params or not run_id:
            raise ValueError("Missing Airflow params/run_id.")
        raw = params["start_hour"]
        from datetime import datetime
        start = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("start_hour must include a timezone.")
        if start.minute or start.second or start.microsecond:
            raise ValueError("start_hour must be an exact hour.")
        if start + timedelta(hours=1) > datetime.now(start.tzinfo):
            raise ValueError("The source window must have ended before the trial.")
        if params["write_mode"] == "round_robin_2" and params["mode"] != "existing_empty":
            raise ValueError("round_robin_2 requires mode=existing_empty")
        namespace = "bronze_benchmark_" + hashlib.sha256(run_id.encode()).hexdigest()[:16]
        config = {
            "namespace": namespace,
            "table": params["table"],
            "start_hour": start.isoformat(),
            "lookback_hours": params["lookback_hours"],
            "jdbc_partitions": params["jdbc_partitions"],
            "jdbc_fetchsize": params["jdbc_fetchsize"],
            "jdbc_target_rows": params["jdbc_target_rows"],
            "write_target_rows": params["write_target_rows"],
            "mode": params["mode"],
            "write_mode": params["write_mode"],
            "app_name": (
                f"bench-{params['table']}-p{params['jdbc_partitions']}"
                f"-f{params['jdbc_fetchsize']}"
                f"{'-w2' if params['write_mode'] == 'round_robin_2' else ''}"
                f"-{params['trial_label']}-{namespace[-16:]}"
            ),
        }
        print({"run_id": run_id, "trial": config, "load_timeout_minutes": 60})
        return config

    validated = validate_trial()
    cfg = "ti.xcom_pull(task_ids='validate_trial')"
    common_env = {
        "BENCH_NAMESPACE": "{{ " + cfg + "['namespace'] }}",
        "BENCH_TABLE": "{{ " + cfg + "['table'] }}",
        "BENCH_MODE": "{{ " + cfg + "['mode'] }}",
    }
    prepare = LakehouseBashOperator(
        task_id="prepare_empty_target",
        bash_command=(
            'exec bash /opt/lakehouse/jobs/airflow_spark_submit.sh '
            '/opt/lakehouse/jobs/bronze_benchmark_prepare.py '
            '--namespace "$BENCH_NAMESPACE" --table "$BENCH_TABLE" --mode "$BENCH_MODE"'
        ),
        env=common_env,
        append_env=True,
        execution_timeout=timedelta(minutes=10),
        do_xcom_push=False,
    )
    load = LakehouseBashOperator(
        task_id="load_bronze",
        bash_command=(
            'exec bash /opt/lakehouse/jobs/airflow_spark_submit.sh '
            '/opt/lakehouse/jobs/bronze_benchmark_runner.py '
            '--source-table "public.$BENCH_TABLE" '
            '--target-table "iceberg.$BENCH_NAMESPACE.$BENCH_TABLE" '
            '--start-hour "$BENCH_START" --lookback-hours "$BENCH_LOOKBACK" '
            '--run-id "$BENCH_RUN_ID" --app-name "$BENCH_APP_NAME"'
        ),
        env={
            **common_env,
            "BENCH_START": "{{ " + cfg + "['start_hour'] }}",
            "BENCH_LOOKBACK": "{{ " + cfg + "['lookback_hours'] }}",
            "BENCH_RUN_ID": "{{ run_id }}",
            "BENCH_WRITE_MODE": "{{ " + cfg + "['write_mode'] }}",
            "BENCH_APP_NAME": "{{ " + cfg + "['app_name'] }}",
            "BRONZE_JDBC_PARTITIONS": "{{ " + cfg + "['jdbc_partitions'] }}",
            "BRONZE_JDBC_FETCHSIZE": "{{ " + cfg + "['jdbc_fetchsize'] }}",
            "BRONZE_JDBC_TARGET_ROWS": "{{ " + cfg + "['jdbc_target_rows'] }}",
            "BRONZE_WRITE_TARGET_ROWS": "{{ " + cfg + "['write_target_rows'] }}",
        },
        append_env=True,
        execution_timeout=timedelta(minutes=60),
        do_xcom_push=False,
        no_retry_exit_codes=(SCHEMA_CONTRACT_EXIT_CODE,),
        no_retry_reason="schema contract violation",
    )
    benchmark_asset = Asset(name="bronze_benchmark", uri="iceberg://lakehouse/bronze_benchmark")

    @task(task_id="emit_benchmark_asset", outlets=[benchmark_asset], execution_timeout=timedelta(minutes=2))
    def emit_metrics(config, run_id=None):
        target = f"iceberg.{config['namespace']}.{config['table']}"
        metrics = fetch_latest_batch_metrics(target_table=target, run_id=run_id)
        print({"trial": config, "metrics": metrics})
        yield Metadata(benchmark_asset, extra={**metrics, "trial": config})

    emit = emit_metrics(validated)
    validated >> prepare >> load >> emit
