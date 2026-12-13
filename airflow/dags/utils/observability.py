# /opt/airflow/dags/utils/observability.py
import json
import os
import ssl
import urllib.error
import urllib.request
from datetime import timedelta
from urllib.parse import urlsplit

from airflow.sdk import Asset, Metadata, task

DEFAULT_TRINO_URL = "https://trino:8443/v1/statement"
DEFAULT_METRICS_TABLE = "iceberg.observability.pipeline_batch_metrics"


def parse_target_table(target_table: str) -> tuple[str, str, str]:
    """Split '<catalog>.<layer>.<table>' into (catalog, layer, table_name)."""
    parts = target_table.split(".")
    if len(parts) != 3:
        raise ValueError(
            f"Expected fully-qualified table '<catalog>.<layer>.<table>', got '{target_table}'."
        )
    return parts[0], parts[1], parts[2]


def build_lakehouse_asset(target_table: str) -> Asset:
    """Return the Airflow Asset for any Bronze, Silver, or Gold Iceberg table."""
    _catalog, layer, table_name = parse_target_table(target_table)
    return Asset(
        name=target_table,
        uri=f"iceberg://lakehouse/{layer}/{table_name}",
        group=layer,
    )


def query_trino(
    sql: str,
    trino_url: str | None = None,
    user: str = "airflow",
    catalog: str = "iceberg",
    timeout_seconds: int = 15,
) -> list[dict]:
    """Execute a SQL statement via Trino's HTTP REST API (stdlib-only)."""
    endpoint = trino_url or os.environ.get("TRINO_URL", DEFAULT_TRINO_URL)
    login_user = os.environ.get("TRINO_USER", user)
    password = os.environ["TRINO_PASSWORD"]
    ca_cert = os.environ["TRINO_CA_CERT"]

    server = urlsplit(endpoint)
    if server.scheme != "https":
        raise ValueError("Trino authentication requires an HTTPS endpoint.")

    ssl_context = ssl.create_default_context(cafile=ca_cert)

    password_manager = urllib.request.HTTPPasswordMgrWithDefaultRealm()
    password_manager.add_password(
        None,
        f"{server.scheme}://{server.netloc}/",
        login_user,
        password,
    )

    opener = urllib.request.build_opener(
        urllib.request.HTTPSHandler(context=ssl_context),
        urllib.request.HTTPBasicAuthHandler(password_manager),
    )
    request = urllib.request.Request(
        endpoint,
        data=sql.encode("utf-8"),
        headers={
            "X-Trino-User": login_user,
            "X-Trino-Catalog": catalog,
        },
        method="POST",
    )

    try:
        with opener.open(request, timeout=timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Unable to reach Trino at {endpoint}: {exc}") from exc

    columns: list[str] | None = None
    rows: list[list] = []

    while True:
        if payload.get("error"):
            err = payload["error"]
            raise RuntimeError(
                f"Trino query failed ({err.get('errorName')}): {err.get('message')}"
            )
        if payload.get("columns") and columns is None:
            columns = [col["name"] for col in payload["columns"]]
        if payload.get("data"):
            rows.extend(payload["data"])

        next_uri = payload.get("nextUri")
        if not next_uri:
            break
        with opener.open(next_uri, timeout=timeout_seconds) as response:
            payload = json.loads(response.read().decode("utf-8"))

    if not columns:
        return []
    return [dict(zip(columns, row)) for row in rows]


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def fetch_latest_batch_metrics(
    target_table: str,
    run_id: str,
    metrics_table: str = DEFAULT_METRICS_TABLE,
) -> dict:
    """Read the latest observability row for (target_table, run_id) from Iceberg via Trino."""
    safe_target = _escape_sql_literal(target_table)
    safe_run_id = _escape_sql_literal(run_id)

    sql = f"""
        SELECT
            layer,
            run_id,
            target_table,
            source_table,
            CAST(_processing_time AS VARCHAR) AS processing_time,
            CAST(batch_started_at AS VARCHAR) AS batch_started_at,
            CAST(batch_finished_at AS VARCHAR) AS batch_finished_at,
            duration_seconds,
            rows_affected,
            target_row_count,
            CAST(batch_max_event_ts AS VARCHAR) AS batch_max_event_ts,
            CAST(table_max_event_ts AS VARCHAR) AS table_max_event_ts,
            freshness_lag_seconds,
            CAST(snapshot_id AS VARCHAR) AS snapshot_id
        FROM {metrics_table}
        WHERE target_table = '{safe_target}'
          AND run_id = '{safe_run_id}'
        ORDER BY batch_finished_at DESC
        LIMIT 1
    """
    results = query_trino(sql)
    if not results:
        raise RuntimeError(
            f"No batch metrics found in {metrics_table} for "
            f"target_table='{target_table}', run_id='{run_id}'."
        )
    return results[0]


def create_emit_asset_task(
    target_table: str,
    task_id: str | None = None,
    metrics_table: str = DEFAULT_METRICS_TABLE,
):
    """Reusable task factory for Bronze, Silver, and Gold Asset emission.

    Reads the latest batch metrics row for (target_table, run_id) from Iceberg
    via Trino and emits it as Airflow Asset Metadata.
    """
    _catalog, _layer, table_name = parse_target_table(target_table)
    asset = build_lakehouse_asset(target_table)
    resolved_task_id = task_id or f"emit_{table_name}_asset"

    @task(
        task_id=resolved_task_id,
        outlets=[asset],
        execution_timeout=timedelta(minutes=2),
    )
    def emit_lakehouse_asset(run_id: str | None = None):
        if not run_id:
            raise RuntimeError(
                f"Airflow run_id was not provided to {resolved_task_id}."
            )
        metrics = fetch_latest_batch_metrics(
            target_table=target_table,
            run_id=run_id,
            metrics_table=metrics_table,
        )
        print(f"Emitting Airflow Asset {asset.uri} with metrics: {metrics}")
        yield Metadata(asset, extra=metrics)

    return emit_lakehouse_asset()
