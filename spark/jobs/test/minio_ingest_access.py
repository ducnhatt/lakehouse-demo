from common.bronze import create_spark

spark = create_spark("minio-ingest-access-check")
spark.sparkContext.setLogLevel("WARN")

try:
    access_key = spark.conf.get(
        "spark.sql.catalog.iceberg.s3.access-key-id"
    )
    print(f"Iceberg access key: {access_key}", flush=True)

    # Đọc cột dữ liệu thật, không chỉ COUNT từ metadata.
    rows = (
        spark.table("iceberg.bronze.sale_order")
        .select("id")
        .limit(1)
        .collect()
    )
    print(f"PASS: Bronze read succeeded: {rows}", flush=True)

    try:
        (
            spark.table("iceberg.silver.sale_order")
            .select("id")
            .limit(1)
            .collect()
        )
    except Exception as exc:
        message = str(exc).lower()
        if any(
            marker in message
            for marker in ("accessdenied", "access denied", "status code: 403")
        ):
            print("PASS: Silver access denied", flush=True)
        else:
            raise
    else:
        raise RuntimeError("FAIL: ingest unexpectedly accessed Silver")
finally:
    spark.stop()