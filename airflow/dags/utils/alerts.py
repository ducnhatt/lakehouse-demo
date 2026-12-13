# /opt/airflow/dags/utils/alerts.py
import json
import sys
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

from airflow.sdk.definitions.callback import SyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference

SPARK_JOBS_DIR = "/opt/lakehouse/jobs"
AUDIT_WAP_TARGET_ROOT = Path("/tmp/dbt/audit_wap")


def _load_discord_sender():
    """Lazily reuse spark/jobs/common/notifier.py at task runtime inside airflow-scheduler."""
    if SPARK_JOBS_DIR not in sys.path:
        sys.path.insert(0, SPARK_JOBS_DIR)
    from common.notifier import send_discord_alert

    return send_discord_alert


def format_wap_branch_name(run_id: str) -> str:
    """Match DEFAULT_WAP_BRANCH_TEMPLATE sanitization for a given Airflow run_id."""
    sanitized = run_id
    for ch in ("-", ":", ".", "+"):
        sanitized = sanitized.replace(ch, "_")
    return f"audit_{sanitized}"


def send_airflow_discord_alert(
    title: str,
    description: str,
    severity: str = "CRITICAL",
    fields: dict[str, str] | None = None,
    source: str = "airflow",
) -> bool:
    """Reusable Airflow wrapper around the shared Discord webhook notifier."""
    send_discord_alert = _load_discord_sender()
    return send_discord_alert(
        title=title,
        description=description,
        severity=severity,
        fields=fields,
        source=source,
    )


def _extract_test_name(unique_id: str) -> str:
    """Turn 'test.lakehouse.assert_foo.abc123' into a readable test label."""
    parts = unique_id.split(".")
    if len(parts) >= 3:
        return parts[2]
    return unique_id


def _find_run_results_path(
    dag_id: str,
    task_id: str,
    run_id: str,
    try_number: int | None,
) -> Path | None:
    """Locate the dbt run_results.json written by audit_wap for this task attempt."""
    candidates: list[int] = []
    if try_number is not None:
        candidates.append(try_number)
        if try_number > 1:
            candidates.append(try_number - 1)
    for attempt in candidates:
        path = AUDIT_WAP_TARGET_ROOT / dag_id / task_id / run_id / str(attempt) / "run_results.json"
        if path.exists():
            return path
    return None


def load_dbt_test_summary(
    dag_id: str,
    task_id: str,
    run_id: str,
    try_number: int | None,
) -> dict[str, Any]:
    """Parse dbt's default run_results.json into warnings, failures, and pass counts."""
    summary: dict[str, Any] = {
        "results_path": None,
        "passed": 0,
        "warnings": [],
        "failures": [],
    }
    results_path = _find_run_results_path(dag_id, task_id, run_id, try_number)
    if results_path is None:
        return summary

    summary["results_path"] = str(results_path)
    try:
        payload = json.loads(results_path.read_text(encoding="utf-8"))
    except Exception as exc:
        print(f"[alerts] Failed to read {results_path}: {exc}")
        return summary

    for item in payload.get("results", []):
        status = str(item.get("status", "")).lower()
        name = _extract_test_name(str(item.get("unique_id", "unknown")))
        failures = item.get("failures")
        message = item.get("message")
        entry = {"name": name, "status": status, "failures": failures, "message": message}
        if status == "pass":
            summary["passed"] += 1
        elif status == "warn":
            summary["warnings"].append(entry)
        elif status in ("fail", "error"):
            summary["failures"].append(entry)

    return summary


def _format_test_bullets(entries: list[dict[str, Any]], max_items: int = 10) -> str:
    lines: list[str] = []
    for entry in entries[:max_items]:
        count = entry.get("failures")
        detail = f"{count} row(s)" if count is not None else (entry.get("message") or entry["status"])
        lines.append(f"• `{entry['name']}` ({detail})")
    remaining = len(entries) - max_items
    if remaining > 0:
        lines.append(f"• ...and {remaining} more")
    return "\n".join(lines)


def _extract_context_meta(context: dict) -> tuple[str, str, str, int | None]:
    ti = context.get("task_instance") or context.get("ti")
    dag_run = context.get("dag_run")
    dag_id = getattr(ti, "dag_id", None) or getattr(dag_run, "dag_id", "unknown")
    task_id = getattr(ti, "task_id", "unknown")
    run_id = str(context.get("run_id") or getattr(dag_run, "run_id", "unknown"))
    raw_try = getattr(ti, "try_number", None)
    try_number = int(raw_try) if raw_try is not None else None
    return dag_id, task_id, run_id, try_number


def build_wap_audit_warning_callback(layer: str) -> Callable[[dict], None]:
    """Return an Airflow on_success_callback that alerts Discord on dbt test soft warnings."""

    def _on_wap_audit_success(context: dict) -> None:
        dag_id, task_id, run_id, try_number = _extract_context_meta(context)
        summary = load_dbt_test_summary(dag_id, task_id, run_id, try_number)
        warnings = summary["warnings"]
        if not warnings:
            print(
                f"[alerts] WAP audit ({layer}) passed with 0 soft warnings "
                f"(passed={summary['passed']})."
            )
            return

        audit_branch = format_wap_branch_name(run_id)
        fields = {
            "DAG": f"`{dag_id}`",
            "Task": f"`{task_id}`",
            "Layer": f"`{layer}`",
            "Run ID": f"`{run_id}`",
            "Audit Branch": f"`{audit_branch}`",
            "Summary": f"{len(warnings)} warning(s), {summary['passed']} passed",
            "Warned Tests": _format_test_bullets(warnings),
            "Impact": "Soft threshold exceeded — pipeline continued to `publish_wap`.",
        }

        print(
            f"[alerts] WAP audit ({layer}) triggered {len(warnings)} soft warning(s); "
            "sending Discord WARNING alert."
        )
        send_airflow_discord_alert(
            title=f"WAP audit soft warning ({layer})",
            description=(
                "One or more dbt data quality tests exceeded their soft warning threshold. "
                "Data was still allowed to publish to `main`; review the flagged rows."
            ),
            severity="WARNING",
            fields=fields,
            source="airflow-dbt-wap",
        )

    return _on_wap_audit_success


def build_wap_audit_failure_callback(layer: str) -> Callable[[dict], None]:
    """Return an Airflow on_failure_callback that alerts Discord on WAP audit failures."""

    def _on_wap_audit_failure(context: dict) -> None:
        dag_id, task_id, run_id, try_number = _extract_context_meta(context)
        exception = context.get("exception")
        audit_branch = format_wap_branch_name(run_id)
        summary = load_dbt_test_summary(dag_id, task_id, run_id, try_number)

        fields = {
            "DAG": f"`{dag_id}`",
            "Task": f"`{task_id}`",
            "Layer": f"`{layer}`",
            "Run ID": f"`{run_id}`",
            "Audit Branch": f"`{audit_branch}`",
            "Impact": "`publish_wap` blocked — Iceberg `main` branch is untouched.",
        }
        if summary["failures"]:
            fields["Failed Tests"] = _format_test_bullets(summary["failures"])
        if summary["warnings"]:
            fields["Warned Tests"] = _format_test_bullets(summary["warnings"])
        if not summary["failures"]:
            fields["Error"] = str(exception) if exception else "dbt test failed."

        send_airflow_discord_alert(
            title=f"WAP audit failed ({layer})",
            description=(
                "Data quality tests failed on the isolated Iceberg audit branch. "
                "Inspect the branch in Trino with `FOR VERSION AS OF` before retrying."
            ),
            severity="CRITICAL",
            fields=fields,
            source="airflow-dbt-wap",
        )

    return _on_wap_audit_failure


def _format_interval_label(interval: timedelta) -> str:
    total_seconds = int(interval.total_seconds())
    if total_seconds >= 60 and total_seconds % 60 == 0:
        return f"{total_seconds // 60}m"
    return f"{total_seconds}s"


def on_freshness_deadline_missed(
    context: dict,
    slo_name: str = "75m freshness SLO",
    budget: str = "15m",
    severity: str = "CRITICAL",
) -> None:
    """Airflow 3 DeadlineAlert SyncCallback that sends a Discord alert when a DAG misses its freshness SLO."""
    dag_run = context.get("dag_run") or {}
    deadline = context.get("deadline") or {}

    dag_id = str(dag_run.get("dag_id") or "unknown")
    run_id = str(dag_run.get("dag_run_id") or dag_run.get("run_id") or "unknown")
    run_state = str(dag_run.get("state") or "unknown")
    queued_at = str(dag_run.get("queued_at") or "unknown")
    logical_date = str(dag_run.get("logical_date") or "unknown")
    deadline_time = str(deadline.get("deadline_time") or "unknown")

    fields = {
        "SLO": slo_name,
        "DAG": f"`{dag_id}`",
        "Run ID": f"`{run_id}`",
        "Run State": f"`{run_state}`",
        "Logical Date": f"`{logical_date}`",
        "Queued At": f"`{queued_at}`",
        "Deadline (UTC)": f"`{deadline_time}`",
        "Budget": f"`{budget}` from queue time",
        "Impact": "DAG run did not succeed before the freshness deadline (in-flight tasks were not cancelled).",
    }

    print(
        f"[alerts] Freshness deadline missed for dag_id={dag_id}, run_id={run_id}, "
        f"state={run_state}, deadline={deadline_time}; sending Discord {severity} alert."
    )
    send_airflow_discord_alert(
        title=f"Freshness SLO missed ({dag_id})",
        description=(
            f"DAG `{dag_id}` did not reach `success` within its freshness budget (`{budget}` after queueing). "
            "Check Airflow UI for slow, stuck, or failed tasks."
        ),
        severity=severity,
        fields=fields,
        source="airflow-freshness-slo",
    )


def build_freshness_deadline_alert(
    interval: timedelta = timedelta(minutes=15),
    slo_name: str = "75m freshness SLO (60m hourly + 5m source + 10m pipeline)",
    severity: str = "CRITICAL",
    reference: Any | None = None,
) -> DeadlineAlert:
    """Build a DAG-level Airflow 3 DeadlineAlert backed by a LocalExecutor SyncCallback."""
    resolved_reference = reference if reference is not None else DeadlineReference.DAGRUN_QUEUED_AT
    return DeadlineAlert(
        reference=resolved_reference,
        interval=interval,
        callback=SyncCallback(
            on_freshness_deadline_missed,
            kwargs={
                "slo_name": slo_name,
                "budget": _format_interval_label(interval),
                "severity": severity,
            },
        ),
    )
