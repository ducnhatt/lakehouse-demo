"""Benchmark-only write strategy; production runner and Bronze code stay shared."""
import hashlib
import json
from pathlib import Path
import os
import re

import bronze_runner
from common import bronze


def write_two_tasks(spark, rows, target_table, row_count=None):
    if not re.fullmatch(r"iceberg\.bronze_benchmark_[0-9a-f]{16}\.[a-z_]+", target_table):
        raise ValueError("Two-task writer is restricted to benchmark namespaces.")
    if not spark.catalog.tableExists(target_table):
        raise ValueError("Two-task experiment requires mode=existing_empty.")
    ddl = spark.sql(f"SHOW CREATE TABLE {target_table}").first()[0]
    if "hours(_processing_time)" not in ddl:
        raise ValueError("Expected unchanged hourly Iceberg partition specification.")
    columns = spark.table(target_table).columns
    # Explicit round-robin exchange spreads a single hour over two tasks.
    # Disable Iceberg's automatic hash-by-hour redistribution for THIS write only.
    # run_bronze_job assigns the same _processing_time to the entire batch,
    # so every row belongs to one hourly partition; no explicit local sort is needed.
    output = rows.select(*columns).repartition(2)
    (output.writeTo(target_table)
        .option("distribution-mode", "none")
        .overwritePartitions())
    return spark.table(target_table).count()


def record_trial(mode):
    # Parse the same arguments without changing argv used by bronze_runner.main().
    args = bronze_runner.parse_args()
    root = Path(__file__).resolve().parent
    metadata = {
        "app_name": args.app_name,
        "run_id": args.run_id,
        "source_table": args.source_table,
        "target_table": args.target_table,
        "start_hour": args.start_hour,
        "lookback_hours": args.lookback_hours,
        "write_mode": mode,
        "parameters": {k: os.environ.get(k) for k in (
            "BRONZE_JDBC_PARTITIONS", "BRONZE_JDBC_FETCHSIZE",
            "BRONZE_JDBC_TARGET_ROWS", "BRONZE_WRITE_TARGET_ROWS")},
        "code_sha256": {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                        for name in ("common/bronze.py", "bronze_runner.py",
                                     "bronze_benchmark_runner.py", "airflow_spark_submit.sh")},
    }
    key = hashlib.sha256(args.app_name.encode()).hexdigest()[:16]
    path = Path("/tmp/spark-events") / ("benchmark-trial-" + key + ".json")
    path.write_text(json.dumps(metadata, ensure_ascii=False), encoding="utf-8")
    print("Benchmark trial: " + json.dumps(metadata, ensure_ascii=False), flush=True)


def main():
    mode = os.environ.get("BENCH_WRITE_MODE", "production")
    if mode not in ("production", "round_robin_2"):
        raise ValueError("Unknown BENCH_WRITE_MODE")
    record_trial(mode)
    original = bronze.write_hourly_bronze
    try:
        if mode == "round_robin_2":
            bronze.write_hourly_bronze = write_two_tasks
        print(f"Benchmark write mode: {mode}", flush=True)
        bronze_runner.main()
    finally:
        bronze.write_hourly_bronze = original


if __name__ == "__main__":
    main()