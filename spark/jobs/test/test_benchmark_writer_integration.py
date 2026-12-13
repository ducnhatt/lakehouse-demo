"""Small local Iceberg integration check; no source or shared catalog access."""
import re
import sys
import tempfile
from pathlib import Path
sys.path.insert(0, "/opt/lakehouse/jobs")
from pyspark.sql import SparkSession, functions as F
from bronze_benchmark_runner import write_two_tasks
from benchmark_metrics import analyse

root = Path(tempfile.mkdtemp(prefix="bench-writer-check-"))
(root / "events").mkdir()
spark = (SparkSession.builder.master("local[2]").appName("benchmark-writer-local-check")
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.iceberg.type", "hadoop")
    .config("spark.sql.catalog.iceberg.warehouse", str(root / "warehouse"))
    .config("spark.eventLog.enabled", "true")
    .config("spark.eventLog.dir", str(root / "events"))
    .config("spark.eventLog.compress", "false")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
target = "iceberg.bronze_benchmark_0000000000000000.sale_order_line"
try:
    rows = spark.range(10000).withColumn("_processing_time", F.to_timestamp(F.lit("2026-12-11 10:00:00")))
    spark.sql("CREATE NAMESPACE iceberg.bronze_benchmark_0000000000000000")
    (rows.limit(0).writeTo(target).using("iceberg")
        .tableProperty("format-version", "2")
        .partitionedBy(F.hours("_processing_time")).create())
    assert write_two_tasks(spark, rows, target) == 10000
    files = spark.table(target + ".files").select("partition", "record_count").collect()
    assert len(files) == 2, files
    assert len({str(f.partition) for f in files}) == 1, files
    assert sum(f.record_count for f in files) == 10000
    # One more overwrite verifies replacement, not accidental append.
    assert write_two_tasks(spark, rows, target) == 10000
    assert spark.table(target + ".files").count() == 2
    try:
        write_two_tasks(spark, rows, "iceberg.bronze.sale_order_line")
        raise AssertionError("Production guard did not reject")
    except ValueError:
        pass
finally:
    spark.stop()
report = analyse(list((root / "events").glob("*")))
writes = [s for s in report["stages"] if s["phase"] == "bronze_write" and s["output_records"]]
assert len(writes) == 2, writes
assert all(s["tasks_with_output"] == 2 and s["output_records"] == 10000 for s in writes), writes
assert report["application"]["failed_jobs"] == 0
for sql in report["sql"]:
    if sql["phase"] == "bronze_write":
        assert not re.search(r"(?m)^\(\d+\) Sort\b", sql.get("plan", "")), sql["plan"]
print("PASS: no explicit Sort in write plan; two output tasks per overwrite, two files in one hourly partition, 10000 rows preserved; production target rejected.")