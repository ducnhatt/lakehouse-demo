from uuid import uuid4

from common.bronze import create_spark

probe_id = uuid4().hex
table = f"iceberg.bronze.iam_executor_probe_{probe_id}"
metadata_path = f"s3://lakehouse/warehouse/bronze/_iam_probe/{probe_id}"
denied_path = f"s3://lakehouse/_iam_denied_probe/{probe_id}"

spark = create_spark("minio-ingest-executor-check")
spark.sparkContext.setLogLevel("WARN")

created = False
blocked = False

try:
    print(f"Probe table: {table}", flush=True)
    print(f"Denied write path: {denied_path}", flush=True)

    spark.sql(f"""
        CREATE TABLE {table} (id BIGINT)
        USING iceberg
        LOCATION '{metadata_path}'
        TBLPROPERTIES (
            'write.data.path' = '{denied_path}',
            'write.object-storage.enabled' = 'false'
        )
    """)
    created = True
    print("PASS: Driver created probe metadata in Bronze", flush=True)

    try:
        spark.range(1).coalesce(1).writeTo(table).append()
    except Exception as exc:
        message = str(exc).lower()
        denied = any(
            marker in message
            for marker in ("accessdenied", "access denied", "status code: 403")
        )
        if denied and "stage failure" in message:
            blocked = True
            print("PASS: Executor write denied by MinIO", flush=True)
        else:
            raise
    else:
        raise RuntimeError("FAIL: Executor wrote outside ingest permissions")
finally:
    try:
        if created and blocked:
            spark.sql(f"DROP TABLE {table} PURGE")
            print("Probe table cleaned up", flush=True)
        elif created:
            print(f"Probe retained for investigation: {table}", flush=True)
    finally:
        spark.stop()