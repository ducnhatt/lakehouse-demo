from datetime import datetime, timezone

DEFAULT_METRICS_TABLE = "iceberg.observability.pipeline_batch_metrics"


def _parse_layer(target_table: str) -> str:
    """Extract medallion layer from '<catalog>.<layer>.<table>'."""
    parts = target_table.split(".")
    if len(parts) >= 3:
        return parts[-2]
    return "unknown"


def _to_utc(value: datetime | None) -> datetime | None:
    """Normalize a naive (assumed UTC) or tz-aware datetime to UTC."""
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _compute_freshness_lag_seconds(
    finished_at: datetime,
    table_max_event_ts: datetime | None,
) -> int | None:
    """Compute lag in seconds between batch finish time and latest table event timestamp."""
    latest_utc = _to_utc(table_max_event_ts)
    if latest_utc is None:
        return None
    finished_utc = _to_utc(finished_at)
    assert finished_utc is not None
    return max(0, int((finished_utc - latest_utc).total_seconds()))


def _ensure_metrics_table(spark, metrics_table: str) -> None:
    """Create the shared Iceberg observability table across all medallion layers once."""
    parts = metrics_table.split(".")
    if len(parts) >= 2:
        namespace = ".".join(parts[:-1])
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {metrics_table} (
            layer STRING,
            run_id STRING,
            target_table STRING,
            source_table STRING,
            _processing_time TIMESTAMP,
            batch_started_at TIMESTAMP,
            batch_finished_at TIMESTAMP,
            duration_seconds DOUBLE,
            rows_affected BIGINT,
            target_row_count BIGINT,
            batch_max_event_ts TIMESTAMP,
            table_max_event_ts TIMESTAMP,
            freshness_lag_seconds BIGINT,
            snapshot_id BIGINT
        ) USING iceberg
        PARTITIONED BY (layer, target_table, days(_processing_time))
        TBLPROPERTIES ('format-version' = '2')
        """
    )


def _get_latest_snapshot_id(spark, target_table: str) -> int | None:
    """Return the latest Iceberg snapshot ID for target_table, if available."""
    try:
        row = spark.sql(
            f"SELECT snapshot_id FROM {target_table}.snapshots "
            "ORDER BY committed_at DESC LIMIT 1"
        ).first()
        return int(row["snapshot_id"]) if row is not None else None
    except Exception as exc:
        print(f"[observability] Unable to read snapshot_id for {target_table}: {exc}")
        return None


def _get_table_max_event_ts(
    spark,
    target_table: str,
    event_ts_column: str | None = "write_date",
) -> datetime | None:
    """Return MAX(event_ts_column) across the full target table."""
    if not event_ts_column:
        return None
    from pyspark.sql import functions as F

    target_df = spark.table(target_table)
    if event_ts_column not in target_df.columns:
        return None
    row = target_df.agg(F.max(event_ts_column).alias("max_event_ts")).first()
    return row["max_event_ts"] if row is not None else None


def record_batch_metrics(
    spark,
    target_table: str,
    processing_time: datetime,
    run_id: str,
    target_row_count: int,
    finished_at: datetime,
    source_table: str | None = None,
    layer: str | None = None,
    rows_affected: int | None = None,
    batch_max_event_ts: datetime | None = None,
    event_ts_column: str | None = "write_date",
    started_at: datetime | None = None,
    metrics_table: str = DEFAULT_METRICS_TABLE,
) -> dict:
    """Append one batch observability row (volume + freshness) to Iceberg."""
    from pyspark.sql import types as T

    _ensure_metrics_table(spark, metrics_table)

    resolved_layer = layer or _parse_layer(target_table)
    started_utc = _to_utc(started_at)
    finished_utc = _to_utc(finished_at)
    processing_utc = _to_utc(processing_time)
    batch_max_utc = _to_utc(batch_max_event_ts)
    table_max_utc = _to_utc(
        _get_table_max_event_ts(spark, target_table, event_ts_column=event_ts_column)
    )
    snapshot_id = _get_latest_snapshot_id(spark, target_table)

    assert finished_utc is not None and processing_utc is not None
    duration_seconds = (
        round(max(0.0, (finished_utc - started_utc).total_seconds()), 3)
        if started_utc is not None
        else None
    )
    freshness_lag_seconds = _compute_freshness_lag_seconds(finished_utc, table_max_utc)

    schema = T.StructType(
        [
            T.StructField("layer", T.StringType(), False),
            T.StructField("run_id", T.StringType(), False),
            T.StructField("target_table", T.StringType(), False),
            T.StructField("source_table", T.StringType(), True),
            T.StructField("_processing_time", T.TimestampType(), False),
            T.StructField("batch_started_at", T.TimestampType(), True),
            T.StructField("batch_finished_at", T.TimestampType(), False),
            T.StructField("duration_seconds", T.DoubleType(), True),
            T.StructField("rows_affected", T.LongType(), True),
            T.StructField("target_row_count", T.LongType(), False),
            T.StructField("batch_max_event_ts", T.TimestampType(), True),
            T.StructField("table_max_event_ts", T.TimestampType(), True),
            T.StructField("freshness_lag_seconds", T.LongType(), True),
            T.StructField("snapshot_id", T.LongType(), True),
        ]
    )

    record = {
        "layer": resolved_layer,
        "run_id": run_id,
        "target_table": target_table,
        "source_table": source_table,
        "_processing_time": processing_utc,
        "batch_started_at": started_utc,
        "batch_finished_at": finished_utc,
        "duration_seconds": duration_seconds,
        "rows_affected": int(rows_affected) if rows_affected is not None else None,
        "target_row_count": int(target_row_count),
        "batch_max_event_ts": batch_max_utc,
        "table_max_event_ts": table_max_utc,
        "freshness_lag_seconds": freshness_lag_seconds,
        "snapshot_id": snapshot_id,
    }

    metrics_df = spark.createDataFrame([record], schema=schema)
    metrics_df.writeTo(metrics_table).append()

    print(
        f"Recorded {resolved_layer} metrics in {metrics_table}: "
        f"target={target_table}, run_id={run_id}, "
        f"rows_affected={rows_affected}, target_rows={target_row_count}, "
        f"freshness_lag_s={freshness_lag_seconds}, snapshot_id={snapshot_id}, "
        f"duration_s={duration_seconds}"
    )
    return record
