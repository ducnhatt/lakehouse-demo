import math
import os
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from pyspark import StorageLevel
from pyspark.sql import SparkSession

from common.observability import record_batch_metrics
from common.schema_contract import enforce_schema_contract, load_bronze_contract


LOCAL_TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")
DEFAULT_READ_TARGET_ROWS = 250_000
DEFAULT_WRITE_TARGET_ROWS = 100_000


def create_spark(app_name: str) -> SparkSession:
    """Create the shared Spark session used by all Bronze jobs."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.type", "jdbc")
        .config("spark.sql.catalog.iceberg.uri", "jdbc:postgresql://db:5432/iceberg_catalog")
        .config("spark.sql.catalog.iceberg.jdbc.user", os.environ["ICEBERG_JDBC_USER"])
        .config("spark.sql.catalog.iceberg.jdbc.password", os.environ["ICEBERG_JDBC_PASSWORD"])
        .config("spark.sql.catalog.iceberg.jdbc.schema-version", "V1")
        .config("spark.sql.catalog.iceberg.warehouse", "s3://lakehouse/warehouse/")
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.iceberg.s3.endpoint", "http://minio:9000")
        .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
        .config(
            "spark.sql.catalog.iceberg.s3.access-key-id",
            os.environ["AWS_ACCESS_KEY_ID"],
        )
        .config(
            "spark.sql.catalog.iceberg.s3.secret-access-key",
            os.environ["AWS_SECRET_ACCESS_KEY"],
        )
        .config(
            "spark.sql.catalog.iceberg.client.region",
            os.environ.get("AWS_REGION", "us-east-1"),
        )
        # Odoo/PostgreSQL stores write_date as UTC wall-clock values.
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def _parse_timestamp(value: str) -> datetime:
    """Parse an ISO-8601 timestamp and normalize it to Ho Chi Minh time."""
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=LOCAL_TIMEZONE)
    return parsed.astimezone(LOCAL_TIMEZONE)


def parse_hour_window(start_hour: str) -> tuple[datetime, datetime]:
    """Floor start_hour to :00:00 and return a strict 1-hour window [start, start + 1h)."""
    raw_start = _parse_timestamp(start_hour)
    start = raw_start.replace(minute=0, second=0, microsecond=0)
    end = start + timedelta(hours=1)
    return start, end


def _build_id_predicates(
    jdbc_reader,
    source_table: str,
    window_filter: str,
    lo: int,
    hi: int,
    row_count: int,
    parts: int,
) -> tuple[list[str], str]:
    """Build gap-free [lo, hi] predicates; use quantiles only when IDs are sparse."""
    span = hi - lo + 1
    if parts <= 1 or span <= 1:
        return [f"id >= {lo} AND id <= {hi}"], "single"

    cuts: list[int] = []
    strategy = "even"
    if span > 2 * row_count:
        fractions = ",".join(f"{i / parts:.6f}" for i in range(1, parts))
        try:
            row = jdbc_reader(
                f"(SELECT percentile_disc(ARRAY[{fractions}]) WITHIN GROUP (ORDER BY id) "
                f"AS cuts FROM {source_table} WHERE {window_filter}) AS source_quantiles"
            ).first()
            raw_cuts = row["cuts"] if row is not None and row["cuts"] else []
            cuts = sorted({int(c) for c in raw_cuts if c is not None and lo < int(c) <= hi})
            if cuts:
                strategy = "quantile"
        except Exception as exc:
            print(f"Quantile split fallback to even range for {source_table}: {exc}")

    if not cuts:
        cuts = [lo + (i * span) // parts for i in range(1, parts)]

    points = [lo, *cuts]
    predicates = [
        f"id >= {points[i]} AND id < {points[i + 1]}"
        for i in range(len(points) - 1)
    ] + [f"id >= {points[-1]} AND id <= {hi}"]
    return predicates, strategy


def read_postgres_window(
    spark,
    source_table: str,
    start: datetime,
    end: datetime,
    lookback_hours: int,
    source_tz=timezone.utc,
):
    """Read source rows changed in [start - lookback_hours, end) using UTC."""
    if lookback_hours < 0:
        raise ValueError("lookback_hours must be greater than or equal to zero.")

    database = os.environ.get("ODOO_DATABASE", "odoo_db")
    user = os.environ.get("ODOO_JDBC_USER", "odoo")
    password = os.environ.get("ODOO_JDBC_PASSWORD")
    if not password:
        raise ValueError("Set ODOO_JDBC_PASSWORD in .env before running this job.")

    late_start = start - timedelta(hours=lookback_hours)
    # Odoo/PostgreSQL stores write_date as a UTC wall-clock timestamp.
    start_sql = late_start.astimezone(source_tz).replace(tzinfo=None).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    end_sql = end.astimezone(source_tz).replace(tzinfo=None).strftime(
        "%Y-%m-%d %H:%M:%S"
    )
    window_filter = (
        f"write_date >= TIMESTAMP '{start_sql}' "
        f"AND write_date < TIMESTAMP '{end_sql}'"
    )
    query = f"(SELECT * FROM {source_table} WHERE {window_filter}) AS source_window"
    print(f"Postgres query: {query}")

    jdbc_url = f"jdbc:postgresql://db:5432/{database}"
    jdbc_properties = {
        "driver": "org.postgresql.Driver",
        "user": user,
        "password": password,
        "preferTimestampNTZ": "true",
        # Stream rows from PostgreSQL in chunks instead of materialising the
        # whole result set in executor memory (PostgreSQL JDBC default).
        "fetchsize": os.environ.get("BRONZE_JDBC_FETCHSIZE", "10000"),
    }

    def jdbc_reader(dbtable: str):
        return spark.read.jdbc(url=jdbc_url, table=dbtable, properties=jdbc_properties)

    # Parallel read: split the closed window into explicit bounded `id`
    # predicates so partition 0 has `id >= lo` instead of scanning older rows.
    num_partitions = int(os.environ.get("BRONZE_JDBC_PARTITIONS", "8"))
    if num_partitions > 1:
        try:
            bounds = jdbc_reader(
                f"(SELECT min(id) AS lo, max(id) AS hi, count(*) AS n "
                f"FROM {source_table} WHERE {window_filter}) AS source_bounds"
            ).first()
        except Exception as exc:  # table without an `id` column, etc.
            print(f"Parallel JDBC read disabled for {source_table}: {exc}")
            bounds = None
        if bounds is not None and int(bounds["n"] or 0) == 0:
            print(f"Empty JDBC window for {source_table}: rows=0 (skipping table scan)")
            return jdbc_reader(
                f"(SELECT * FROM {source_table} WHERE 1 = 0) AS empty_window"
            )
        if bounds is not None and bounds["lo"] is not None:
            lo, hi, n = int(bounds["lo"]), int(bounds["hi"]), int(bounds["n"])
            span = hi - lo + 1
            target_rows = max(
                1, int(os.environ.get("BRONZE_JDBC_TARGET_ROWS", str(DEFAULT_READ_TARGET_ROWS)))
            )
            parts = max(1, min(num_partitions, span, math.ceil(n / target_rows)))
            predicates, strategy = _build_id_predicates(
                jdbc_reader=jdbc_reader,
                source_table=source_table,
                window_filter=window_filter,
                lo=lo,
                hi=hi,
                row_count=n,
                parts=parts,
            )
            print(
                f"Parallel JDBC read: rows={n}, id=[{lo}, {hi}], span={span}, "
                f"numPartitions={len(predicates)}, strategy={strategy}"
            )
            return spark.read.jdbc(
                url=jdbc_url,
                table=query,
                predicates=predicates,
                properties=jdbc_properties,
            )
    return jdbc_reader(query)

def _prepare_bronze_write(spark, rows, row_count: int | None):
    """Size output partitions for a single hourly Iceberg partition without shuffle."""
    max_parts = max(1, spark.sparkContext.defaultParallelism)
    target_rows = max(
        1, int(os.environ.get("BRONZE_WRITE_TARGET_ROWS", str(DEFAULT_WRITE_TARGET_ROWS)))
    )
    current = rows.rdd.getNumPartitions()

    if row_count is None:
        target = min(max_parts, max(1, current))
    elif row_count <= 0:
        target = 1
    else:
        target = max(1, min(max_parts, math.ceil(row_count / target_rows)))

    if target <= 1:
        prepared = rows.coalesce(1) if current > 1 else rows
    elif current < target:
        prepared = rows.repartition(target)
    else:
        prepared = rows.coalesce(target) if current > target else rows

    print(
        f"Bronze write partitions: rows={row_count}, "
        f"input={current}, output={target}"
    )
    return prepared


def _ensure_write_distribution_none(spark, target_table: str) -> None:
    """Disable Iceberg's default hash shuffle on single-hour Bronze writes."""
    props = {
        str(row[0]): str(row[1]).strip().lower()
        for row in spark.sql(f"SHOW TBLPROPERTIES {target_table}").collect()
    }
    if props.get("write.distribution-mode") != "none":
        spark.sql(
            f"ALTER TABLE {target_table} "
            "SET TBLPROPERTIES ('write.distribution-mode' = 'none')"
        )


def write_hourly_bronze(
    spark, rows, target_table: str, row_count: int | None = None
) -> int:
    """Create or overwrite the single hourly partition in Iceberg Bronze."""
    from pyspark.sql import functions as F

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.bronze")
    if spark.catalog.tableExists(target_table):
        create_statement = spark.sql(f"SHOW CREATE TABLE {target_table}").first()[0]
        if "hours(_processing_time)" not in create_statement:
            raise RuntimeError(
                f"Existing table {target_table} is not partitioned by "
                "hours(_processing_time). "
                "Migrate or recreate this table as an hourly-partitioned Bronze table "
                "before running the incremental job."
            )
        _ensure_write_distribution_none(spark, target_table)
        target_columns = spark.table(target_table).columns
        write_rows = _prepare_bronze_write(spark, rows.select(*target_columns), row_count)
        write_rows.writeTo(target_table).overwritePartitions()
    else:
        write_rows = _prepare_bronze_write(spark, rows, row_count)
        (
            write_rows.writeTo(target_table)
            .using("iceberg")
            .tableProperty("format-version", "2")
            .tableProperty("write.distribution-mode", "none")
            .partitionedBy(F.hours(F.col("_processing_time")))
            .create()
        )
    return spark.table(target_table).count()


def run_bronze_job(
    app_name: str,
    source_table: str,
    target_table: str,
    start_hour: str,
    run_id: str,
    lookback_hours: int = 1,
) -> None:
    """Run one atomic 1-hour source-to-Bronze ingestion job."""
    started_at = datetime.now(timezone.utc)
    start, end = parse_hour_window(start_hour)
    spark = create_spark(app_name)
    try:
        rows = read_postgres_window(
            spark,
            source_table,
            start,
            end,
            lookback_hours=lookback_hours,
        )
        contract = load_bronze_contract(target_table)
        if contract is not None:
            rows = enforce_schema_contract(
                spark=spark,
                rows=rows,
                source_table=source_table,
                target_table=target_table,
                processing_time=start,
                contract=contract,
                run_id=run_id,
            )

        from pyspark.sql import functions as F

        rows = (
            rows
            .withColumn(
                "_processing_time",
                F.to_timestamp(
                    F.lit(
                        start.astimezone(timezone.utc)
                        .replace(tzinfo=None)
                        .isoformat(sep=" ")
                    )
                ),
            )
            .withColumn("_ingestion_ts", F.current_timestamp())
            .withColumn("_ingestion_run_id", F.lit(run_id))
            # Spill to disk instead of failing when the batch exceeds executor memory.
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        try:
            if "write_date" in rows.columns:
                stats = rows.agg(
                    F.count("*").alias("cnt"),
                    F.max("write_date").alias("max_date"),
                ).first()
                source_count = int(stats["cnt"])
                batch_max_write_date = stats["max_date"]
            else:
                source_count = rows.count()
                batch_max_write_date = None

            target_count = write_hourly_bronze(
                spark, rows, target_table, row_count=source_count
            )
        finally:
            rows.unpersist()
        finished_at = datetime.now(timezone.utc)

        record_batch_metrics(
            spark=spark,
            source_table=source_table,
            target_table=target_table,
            processing_time=start,
            run_id=run_id,
            rows_affected=source_count,
            target_row_count=target_count,
            batch_max_event_ts=batch_max_write_date,
            event_ts_column="write_date",
            started_at=started_at,
            finished_at=finished_at,
        )
        print(
            f"Bronze load succeeded: source={source_table}, target={target_table}, "
            f"start={start.isoformat()}, end={end.isoformat()}, "
            f"window_row_count={source_count}, target_row_count={target_count}"
        )
    finally:
        spark.stop()
