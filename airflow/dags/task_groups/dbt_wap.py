"""Reusable Cosmos + Iceberg Write-Audit-Publish (WAP) task group for dbt layers."""

import json
import os
import shlex
import subprocess
from datetime import timedelta
from pathlib import Path
from typing import Any

from airflow.sdk import task, task_group
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import ExecutionMode, LoadMode, TestBehavior

from utils.alerts import (
    build_wap_audit_failure_callback,
    build_wap_audit_warning_callback,
)
from utils.common import LakehouseBashOperator
from utils.observability import create_emit_asset_task

DBT_PROJECT = Path("/opt/lakehouse/dbt")
DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"
DBT_TEST_FAILURE_EXIT_CODE = 1
MODEL_TIMING_XCOM_KEY = "model_timing"
DEFAULT_WAP_BRANCH_TEMPLATE = (
    "audit_{{ run_id | replace('-', '_') | replace(':', '_') | replace('.', '_') | replace('+', '_') }}"
)
DEFAULT_PROCESSING_TIME_TEMPLATE = (
    "{{ (dag_run.data_interval_start or dag_run.logical_date or dag_run.run_after).isoformat() }}"
)


def push_dbt_model_timing_to_xcom(
    project_dir: str,
    context: dict[str, Any] | None = None,
    **_kwargs: Any,
) -> None:
    """Cosmos post-execution callback: extract per-model timing from run_results.json into XCom.

    Runs inside the model task before Cosmos deletes tmp_project_dir, so downstream
    publish_wap can pull timings via Airflow's metadata DB without any shared /tmp filesystem.
    """
    ti = (context or {}).get("ti") or (context or {}).get("task_instance")
    if ti is None:
        return

    run_results_path = Path(project_dir) / "target" / "run_results.json"
    if not run_results_path.exists():
        print(f"[observability] No run_results.json at {run_results_path}; skipping timing XCom.")
        return

    try:
        payload = json.loads(run_results_path.read_text(encoding="utf-8"))
        results = payload.get("results") or []
        model_result = next(
            (r for r in results if str(r.get("unique_id", "")).startswith("model.")),
            results[0] if results else None,
        )
        if not model_result:
            return

        timing_steps = model_result.get("timing") or []
        started_at = next(
            (step.get("started_at") for step in timing_steps if step.get("started_at")),
            None,
        )
        raw_exec_time = model_result.get("execution_time")
        duration_seconds = round(float(raw_exec_time), 3) if raw_exec_time is not None else None

        timing_value = {
            "started_at": started_at,
            "duration_seconds": duration_seconds,
        }
        ti.xcom_push(key=MODEL_TIMING_XCOM_KEY, value=timing_value)
        print(f"[observability] Pushed model timing to XCom: {timing_value}")
    except Exception as exc:
        print(f"[observability] Failed to extract model timing from {run_results_path}: {exc}")


def _format_dbt_flag_list(flag: str, values: list[str]) -> str:
    if not values:
        return ""
    joined = " ".join(shlex.quote(value) for value in values)
    return f"{flag} {joined} "


def dbt_wap_group(
    layer: str,
    group_id: str | None = None,
    select: list[str] | None = None,
    exclude: list[str] | None = None,
    tables: list[str] | None = None,
    wap_branch: str = DEFAULT_WAP_BRANCH_TEMPLATE,
    event_ts_column: str | None = "write_date",
    emit_assets: bool = True,
    operator_args: dict | None = None,
    dbt_vars: dict | None = None,
):
    """Create a reusable Write -> Audit -> Publish -> Emit Asset TaskGroup for any dbt layer.

    1. write_wap: Cosmos DbtTaskGroup executing selected dbt models on `wap_branch`.
    2. audit_wap: Runs `dbt test` on `wap_branch`; fails without retry on test failures (exit 1)
       and alerts Discord via the shared webhook notifier.
    3. publish_wap: Fast-forwards Iceberg `main` -> `wap_branch`, drops `wap_branch`,
       and records batch metrics into `iceberg.observability.pipeline_batch_metrics`.
    4. emit_<table_name>_asset: Reads recorded metrics via Trino and emits Airflow Assets.
    """
    resolved_group_id = group_id or f"{layer}_dbt_wap"
    resolved_select = [f"path:models/{layer}"] if select is None else select
    resolved_exclude = ["tag:test"] if exclude is None else exclude

    resolved_operator_args: dict = {
        "install_deps": False,
        "vars": {"wap_branch": wap_branch, **(dbt_vars or {})},
    }
    if operator_args:
        resolved_operator_args.update(operator_args)

    existing_cb = resolved_operator_args.get("callback")
    if existing_cb is None:
        resolved_operator_args["callback"] = push_dbt_model_timing_to_xcom
    elif isinstance(existing_cb, list):
        resolved_operator_args["callback"] = [*existing_cb, push_dbt_model_timing_to_xcom]
    else:
        resolved_operator_args["callback"] = [existing_cb, push_dbt_model_timing_to_xcom]

    audit_vars_json = json.dumps({"wap_branch": wap_branch, **(dbt_vars or {})})
    select_flags = _format_dbt_flag_list("--select", resolved_select)
    exclude_flags = _format_dbt_flag_list("--exclude", resolved_exclude)

    exclude_tags = [
        item.split(":", 1)[1]
        for item in resolved_exclude
        if item.startswith("tag:")
    ]

    @task_group(group_id=resolved_group_id)
    def _wap_group() -> None:
        write_wap = DbtTaskGroup(
            group_id="write_wap",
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
                select=resolved_select,
                exclude=resolved_exclude,
                test_behavior=TestBehavior.NONE,
                emit_datasets=False,
            ),
            operator_args=resolved_operator_args,
        )

        audit_wap = LakehouseBashOperator(
            task_id="audit_wap",
            execution_timeout=timedelta(minutes=5),
            do_xcom_push=False,
            no_retry_exit_codes=(DBT_TEST_FAILURE_EXIT_CODE,),
            no_retry_reason="dbt WAP audit test failure",
            on_success_callback=build_wap_audit_warning_callback(layer=layer),
            on_failure_callback=build_wap_audit_failure_callback(layer=layer),
            env={
                "DBT_TARGET_PATH": (
                    "/tmp/dbt/audit_wap/"
                    "{{ ti.dag_id }}/{{ ti.task_id }}/{{ run_id }}/{{ ti.try_number }}"
                ),
                "DBT_WAP_BRANCH": wap_branch,
            },
            append_env=True,
            bash_command=(
                f"exec {DBT_EXECUTABLE} test "
                f"{select_flags}"
                f"{exclude_flags}"
                f"--project-dir {DBT_PROJECT} "
                f"--profiles-dir {DBT_PROJECT} "
                f"--profile lakehouse "
                f"--target wap_audit "
                f"--vars '{audit_vars_json}'"
            ),
        )

        model_task_ids = {
            task_id.rsplit(".", 1)[-1].removesuffix("_run"): task_id
            for task_id in write_wap.children
            if task_id.endswith("_run")
        }

        @task(
            task_id="publish_wap",
            execution_timeout=timedelta(minutes=5),
        )
        def publish_wap_task(
            wap_branch_resolved: str,
            processing_time_resolved: str,
            ti=None,
            run_id: str | None = None,
        ) -> None:
            model_timings: dict[str, dict[str, Any]] = {}
            if ti is not None:
                for table_name, model_task_id in model_task_ids.items():
                    timing = ti.xcom_pull(
                        task_ids=model_task_id,
                        key=MODEL_TIMING_XCOM_KEY,
                    )
                    if isinstance(timing, dict):
                        model_timings[table_name] = timing

            publish_args: dict[str, Any] = {
                "layer": layer,
                "branch": wap_branch_resolved,
                "run_id": run_id,
                "processing_time": processing_time_resolved,
                "event_ts_column": event_ts_column,
                "model_timings": model_timings,
            }
            if tables is not None:
                publish_args["tables"] = tables
            elif exclude_tags:
                publish_args["exclude_tags"] = exclude_tags

            env = os.environ.copy()
            env["DBT_TARGET_PATH"] = (
                f"/tmp/dbt/publish_wap/{ti.dag_id}/{ti.task_id}/{run_id}/{ti.try_number}"
                if ti is not None
                else f"/tmp/dbt/publish_wap/{layer}/{run_id}"
            )
            cmd = [
                DBT_EXECUTABLE,
                "run-operation",
                "publish_wap_branches",
                "--project-dir",
                str(DBT_PROJECT),
                "--profiles-dir",
                str(DBT_PROJECT),
                "--profile",
                "lakehouse",
                "--target",
                "dev",
                "--args",
                json.dumps(publish_args),
            ]
            print(f"[WAP] Executing publish_wap with model_timings={model_timings}")
            proc = subprocess.run(cmd, env=env, check=False)
            if proc.returncode != 0:
                raise RuntimeError(
                    f"dbt publish_wap_branches failed with exit code {proc.returncode}"
                )

        publish_wap = publish_wap_task(
            wap_branch_resolved=wap_branch,
            processing_time_resolved=DEFAULT_PROCESSING_TIME_TEMPLATE,
        )

        write_wap >> audit_wap >> publish_wap

        if emit_assets:
            asset_tables = list(tables) if tables is not None else [
                task_id.rsplit(".", 1)[-1].removesuffix("_run")
                for task_id in write_wap.children
                if task_id.endswith("_run")
            ]
            for table_name in asset_tables:
                emit_task = create_emit_asset_task(
                    target_table=f"iceberg.{layer}.{table_name}",
                    task_id=f"emit_{table_name}_asset",
                )
                publish_wap >> emit_task

    return _wap_group()
