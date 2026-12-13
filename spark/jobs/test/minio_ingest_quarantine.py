import json
from datetime import datetime, timezone
from uuid import uuid4

from common.bronze import create_spark
from common.quarantine import quarantine_bad_batch

probe_id = uuid4().hex
table = f"iceberg.quarantine.iam_probe_{probe_id}"
spark = create_spark("minio-ingest-quarantine-check")
spark.sparkContext.setLogLevel("WARN")

try:
    rows = spark.range(1)

    written = quarantine_bad_batch(
        spark=spark,
        rows=rows,
        source_table="iam_probe_source",
        target_table="iam_probe_target",
        processing_time=datetime.now(timezone.utc),
        violations=["Synthetic IAM test"],
        incoming_schema={"id": "bigint"},
        incident_id=probe_id,
        run_id=probe_id,
        quarantine_table=table,
    )

    result = spark.table(table).select(
        "incident_id", "raw_payload"
    ).collect()

    assert written == 1
    assert len(result) == 1
    assert result[0].incident_id == probe_id
    assert json.loads(result[0].raw_payload) == {"id": 0}
    print("PASS: Ingest wrote and read Quarantine", flush=True)
finally:
    try:
        if spark.catalog.tableExists(table):
            spark.sql(f"DROP TABLE {table} PURGE")
            print("Probe table cleaned up", flush=True)
    finally:
        spark.stop()