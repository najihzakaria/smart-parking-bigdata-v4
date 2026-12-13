
import os
from pyspark.sql import SparkSession


MINIO_ENDPOINT = os.getenv(
    "MINIO_ENDPOINT", "http://minio:9000"
)

MINIO_USER = os.getenv("MINIO_ROOT_USER")
MINIO_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD")

HUDI_TABLES = {
    "bronze_events": "s3a://bronze/realtime/parking_events/",
    "silver_places": "s3a://silver/realtime/parking_places/",
    "gold_statistics": "s3a://gold/realtime/parking_statistics/",
}


def create_spark_session():
    if not MINIO_USER or not MINIO_PASSWORD:
        raise EnvironmentError(
            "MINIO_ROOT_USER and MINIO_ROOT_PASSWORD are required"
        )

    spark = (
        SparkSession.builder
        .appName("SmartParking-Lakehouse-Maintenance")
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            MINIO_ENDPOINT
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            MINIO_USER
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            MINIO_PASSWORD
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )
        .getOrCreate()
    )

    return spark


def inspect_hudi_table(spark, table_name, table_path):
    """Inspect a Hudi table without modifying its data."""

    jvm = spark._jvm
    hadoop_conf = spark._jsc.hadoopConfiguration()

    path = jvm.org.apache.hadoop.fs.Path(table_path)
    filesystem = path.getFileSystem(hadoop_conf)

    if not filesystem.exists(path):
        return {
            "table": table_name,
            "path": table_path,
            "status": "NOT_FOUND",
        }

    hoodie_path = jvm.org.apache.hadoop.fs.Path(
        table_path.rstrip("/") + "/.hoodie"
    )

    if not filesystem.exists(hoodie_path):
        return {
            "table": table_name,
            "path": table_path,
            "status": "DATA_FOUND_BUT_NO_HUDI_METADATA",
        }

    try:
        df = spark.read.format("hudi").load(table_path)

        return {
            "table": table_name,
            "path": table_path,
            "status": "AVAILABLE",
            "records": df.count(),
            "columns": df.columns,
        }

    except Exception as error:
        return {
            "table": table_name,
            "path": table_path,
            "status": "READ_ERROR",
            "error": str(error),
        }


def main():
    spark = create_spark_session()

    try:
        print("=== Smart Parking Lakehouse Inspection ===")

        for name, path in HUDI_TABLES.items():
            result = inspect_hudi_table(spark, name, path)

            print(f"\nTable: {result['table']}")
            for key, value in result.items():
                if key != "table":
                    print(f"{key}: {value}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
