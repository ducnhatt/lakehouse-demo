import os

from pyspark.sql import SparkSession


def create_spark(app_name):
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
        .getOrCreate()
    )
