"""Prepare an isolated, empty target outside the measured Bronze application."""
import argparse
import re

from common.bronze import create_spark
from common.schema_contract import load_bronze_contract

TABLES = ("sale_order", "sale_order_line", "res_partner", "product_product", "product_template")
ROOT = "s3://lakehouse/warehouse/bronze/_benchmark"


def clone_ddl(ddl: str, target: str, location: str) -> str:
    """Keep schema, transforms and properties; replace only identity and location."""
    if not re.match(r"^CREATE TABLE\s+", ddl, flags=re.I):
        raise ValueError("Unexpected SHOW CREATE TABLE output.")
    result, count = re.subn(
        r"^CREATE TABLE\s+[^\n(]+", "CREATE TABLE " + target + " ",
        ddl, count=1, flags=re.I,
    )
    if count != 1 or not re.search(r"USING\s+iceberg\b", result, flags=re.I):
        raise ValueError("Expected Iceberg CREATE TABLE DDL.")
    if not re.search(r"hours\s*\(\s*`?_processing_time`?\s*\)", result, flags=re.I):
        raise ValueError("Production table must use hours(_processing_time).")
    location_clause = "LOCATION '" + location + "'"
    if re.search(r"\bLOCATION\s+'", result, flags=re.I):
        result, count = re.subn(
            r"\bLOCATION\s+'(?:''|[^'])*'", location_clause, result, flags=re.I,
        )
        if count != 1:
            raise ValueError("Unexpected multiple table locations.")
    elif re.search(r"\bTBLPROPERTIES\s*\(", result, flags=re.I):
        result = re.sub(r"\bTBLPROPERTIES\s*\(", location_clause + "\nTBLPROPERTIES (", result, count=1, flags=re.I)
    else:
        result = result.rstrip().rstrip(";") + "\n" + location_clause
    # SHOW CREATE exposes snapshot/provider properties that must not be cloned.
    marker = re.search(r"\bTBLPROPERTIES\s*\(", result, flags=re.I)
    if marker:
        pairs = re.findall(r"'((?:''|[^'])*)'\s*=\s*'((?:''|[^'])*)'", result[marker.end():])
        kept = [
            (key, value) for key, value in pairs
            if key == "format-version" or key.startswith(("write.", "read.", "commit.", "history."))
        ]
        result = result[:marker.start()].rstrip()
        if kept:
            result += "\nTBLPROPERTIES (" + ", ".join(
                "'" + key + "' = '" + value + "'" for key, value in kept
            ) + ")"
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--table", required=True, choices=TABLES)
    parser.add_argument("--mode", required=True, choices=("existing_empty", "initial_load"))
    args = parser.parse_args()
    if not re.fullmatch(r"bronze_benchmark_[0-9a-f]{16}", args.namespace):
        raise ValueError("Invalid benchmark namespace.")
    target = f"iceberg.{args.namespace}.{args.table}"
    location = f"{ROOT}/{args.namespace}/{args.table}"
    if load_bronze_contract(target) is None:
        raise ValueError("Benchmark requires the production schema contract.")
    spark = create_spark(f"bench-prepare-{args.namespace}")
    try:
        if spark.catalog.tableExists(target):
            raise RuntimeError("Target already exists. Trigger a new DAG run; do not clear/reuse this run.")
        # Never silently reuse an existing namespace/location.
        spark.sql(f"CREATE NAMESPACE iceberg.{args.namespace} LOCATION '{ROOT}/{args.namespace}'")
        if args.mode == "existing_empty":
            source = f"iceberg.bronze.{args.table}"
            if not spark.catalog.tableExists(source):
                raise ValueError("Production table is missing; choose initial_load or bootstrap the production schema.")
            ddl = spark.sql(f"SHOW CREATE TABLE {source}").first()[0]
            spark.sql(clone_ddl(ddl, target, location))
            actual = [
                row["data_type"] for row in spark.sql(f"DESCRIBE TABLE EXTENDED {target}").collect()
                if row["col_name"].strip() == "Location"
            ]
            if actual != [location]:
                raise RuntimeError(f"Unexpected target location: {actual}")
            if spark.table(target).count() != 0:
                raise RuntimeError("Benchmark target must be empty.")
            print(spark.sql(f"SHOW CREATE TABLE {target}").first()[0])
        else:
            # Check JDBC catalog honors namespace location before allowing runner creation.
            ns = spark.sql(f"DESCRIBE NAMESPACE EXTENDED iceberg.{args.namespace}").collect()
            locations = [str(row[1]).rstrip("/") for row in ns if str(row[0]).lower() == "location"]
            if locations != [f"{ROOT}/{args.namespace}"]:
                raise RuntimeError(f"Namespace location not honored: {locations}")
        print(f"BENCHMARK_READY target={target} expected_location={location} mode={args.mode}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
