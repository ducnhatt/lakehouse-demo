import argparse
import json
import time
from urllib.request import urlopen

from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--ui-seconds", type=int, default=90)
    args = parser.parse_args()

    spark = SparkSession.builder.appName("distributed-group-by").getOrCreate()
    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", "16")
        row_count = 2_000_000
        source = spark.range(row_count, numPartitions=32)
        grouped = (
            source.withColumn("bucket", F.pmod(F.col("id"), F.lit(16)))
            .groupBy("bucket")
            .count()
            .orderBy("bucket")
        )
        rows = grouped.collect()
        expected = [(bucket, row_count // 16) for bucket in range(16)]
        if [(row.bucket, row["count"]) for row in rows] != expected:
            raise RuntimeError("Unexpected counts after distributed GROUP BY")

        app_id = spark.sparkContext.applicationId
        url = f"http://127.0.0.1:4040/api/v1/applications/{app_id}/executors"
        worker_tasks = {}
        for _ in range(15):
            with urlopen(url, timeout=5) as response:
                executors = json.load(response)
            worker_tasks = {
                executor["hostPort"].rsplit(":", 1)[0]: executor["completedTasks"]
                for executor in executors
                if executor["id"] != "driver" and executor["completedTasks"] > 0
            }
            if len(worker_tasks) >= 2:
                break
            time.sleep(1)

        print(f"GROUP BY: {len(rows)} groups, {row_count} rows", flush=True)
        print(f"Completed tasks by worker: {worker_tasks}", flush=True)
        print(f"Spark UI available for {args.ui_seconds}s: http://localhost:4040", flush=True)
        time.sleep(max(0, args.ui_seconds))
        if len(worker_tasks) < 2:
            raise RuntimeError("Expected completed tasks on two distinct workers")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
