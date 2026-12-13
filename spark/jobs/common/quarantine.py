import json
from datetime import datetime, timezone

DEFAULT_QUARANTINE_TABLE = "iceberg.quarantine.bronze_dead_letter"


def _ensure_quarantine_table(spark, quarantine_table: str) -> None:
    """Create the quarantine namespace and JSON-envelope Iceberg table once."""
    parts = quarantine_table.split(".")
    if len(parts) >= 2:
        namespace = ".".join(parts[:-1])
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {quarantine_table} (
            incident_id STRING,
            source_table STRING,
            target_table STRING,
            run_id STRING,
            _processing_time TIMESTAMP,
            quarantined_at TIMESTAMP,
            violations STRING,
            incoming_schema STRING,
            raw_payload STRING
        ) USING iceberg
        PARTITIONED BY (target_table, days(_processing_time))
        TBLPROPERTIES ('format-version' = '2')
        """
    )


def quarantine_bad_batch(
    spark,
    rows,
    source_table: str,
    target_table: str,
    processing_time: datetime,
    violations: list[str],
    incoming_schema: dict[str, str],
    incident_id: str,
    run_id: str | None = None,
    quarantine_table: str = DEFAULT_QUARANTINE_TABLE,
) -> int:
    """Serialize violating source rows as JSON envelopes into an Iceberg quarantine table."""
    from pyspark.sql import functions as F

    _ensure_quarantine_table(spark, quarantine_table)

    processing_ts_utc = (
        processing_time.astimezone(timezone.utc)
        .replace(tzinfo=None)
        .isoformat(sep=" ")
    )
    if rows.columns:
        payload_expr = F.to_json(
            F.struct(*[F.col(f"`{col_name}`") for col_name in rows.columns])
        )
    else:
        payload_expr = F.lit("{}")

    quarantined = rows.select(
        F.lit(incident_id).cast("string").alias("incident_id"),
        F.lit(source_table).cast("string").alias("source_table"),
        F.lit(target_table).cast("string").alias("target_table"),
        F.lit(run_id or "unknown").cast("string").alias("run_id"),
        F.to_timestamp(F.lit(processing_ts_utc)).alias("_processing_time"),
        F.current_timestamp().alias("quarantined_at"),
        F.lit(json.dumps(violations)).cast("string").alias("violations"),
        F.lit(json.dumps(incoming_schema)).cast("string").alias("incoming_schema"),
        payload_expr.alias("raw_payload"),
    )

    row_count = quarantined.count()
    if row_count > 0:
        quarantined.writeTo(quarantine_table).append()

    print(
        f"Quarantined {row_count} row(s) from {source_table} into {quarantine_table} "
        f"(incident_id={incident_id})."
    )
    return row_count
