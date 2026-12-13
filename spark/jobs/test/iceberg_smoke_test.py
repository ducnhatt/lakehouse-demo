from spark_session import create_spark

def main():
    spark = create_spark("iceberg-jdbc-smoke-test")
    try:
        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.lab")
        spark.sql("""
            CREATE TABLE IF NOT EXISTS iceberg.lab.smoke_test (
                id BIGINT,
                label STRING
            ) USING iceberg
            TBLPROPERTIES ('format-version' = '2')
        """)
        spark.sql("""
            INSERT OVERWRITE iceberg.lab.smoke_test
            VALUES (1, 'first'), (2, 'second')
        """)
        spark.sql("SELECT * FROM iceberg.lab.smoke_test ORDER BY id").show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
