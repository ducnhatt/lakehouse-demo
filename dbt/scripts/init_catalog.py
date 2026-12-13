from pyhive import hive

connection = hive.connect(
    host="spark-thrift",
    port=10000,
    username="dbt",
    database="default",
    configuration={
        "set:spark.sql.defaultCatalog": "spark_catalog",
    },
)

try:
    cursor = connection.cursor()

    cursor.execute("SELECT current_catalog()")
    catalog = cursor.fetchone()[0]
    if catalog != "spark_catalog":
        raise RuntimeError(f"Unexpected bootstrap catalog: {catalog}")

    for namespace in (
        "default",
        "dbt_test",
        "bronze",
        "silver",
        "gold",
        "observability",
    ):
        cursor.execute(
            f"CREATE NAMESPACE IF NOT EXISTS iceberg.{namespace}"
        )
        print(f"Namespace ready: iceberg.{namespace}", flush=True)
finally:
    connection.close()
