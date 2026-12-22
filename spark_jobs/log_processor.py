import os
import uuid

import psycopg2
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
)

load_dotenv()

# Database configuration: no insecure default credentials.
required_vars = [
    "DB_HOST",
    "DB_PORT",
    "DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
]

missing_vars = [key for key in required_vars if not os.getenv(key)]

if missing_vars:
    raise RuntimeError(
        f"Missing database environment variables: {', '.join(missing_vars)}"
    )

DB_HOST = os.environ["DB_HOST"]
DB_PORT = int(os.environ["DB_PORT"])
DB_NAME = os.environ["DB_NAME"]
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]

RAW_LOGS_PATH = os.getenv(
    "RAW_LOGS_PATH",
    "/opt/airflow/data/raw_logs",
)

JDBC_URL = f"jdbc:postgresql://{DB_HOST}:{DB_PORT}/{DB_NAME}"

ERROR_KEYWORDS = r"(?i)(exception|timeout|failed|error)"

LOG_SCHEMA = StructType([
    StructField("timestamp", TimestampType(), True),
    StructField("service", StringType(), True),
    StructField("level", StringType(), True),
    StructField("message", StringType(), True),
])


def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=5,
    )


def write_to_staging(df, table):
    (
        df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", table)
        .option("user", DB_USER)
        .option("password", DB_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "1000")
        .mode("append")
        .save()
    )


def merge_staging_to_final(run_id):
    with get_db_connection() as connection:
        with connection.cursor() as cursor:

            # Insert new log events without duplicating existing events.
            cursor.execute(
                """
                INSERT INTO raw_logs_processed (
                    event_id,
                    timestamp,
                    service,
                    level,
                    message,
                    is_failure
                )
                SELECT
                    event_id,
                    timestamp,
                    service,
                    level,
                    message,
                    is_failure
                FROM raw_logs_staging
                WHERE run_id = %s
                ON CONFLICT (event_id) DO NOTHING
                """,
                (run_id,),
            )

            inserted_logs = cursor.rowcount

            # Recompute service metrics from the complete input dataset.
            cursor.execute(
                """
                INSERT INTO service_health_metrics (
                    window_start,
                    window_end,
                    service,
                    total_logs,
                    failure_count
                )
                SELECT
                    window_start,
                    window_end,
                    service,
                    total_logs,
                    failure_count
                FROM metrics_staging
                WHERE run_id = %s
                ON CONFLICT (service, window_start, window_end)
                DO UPDATE SET
                    total_logs = EXCLUDED.total_logs,
                    failure_count = EXCLUDED.failure_count
                """,
                (run_id,),
            )

            updated_metrics = cursor.rowcount

            # Clean up this run's staging records in the same transaction.
            cursor.execute(
                "DELETE FROM raw_logs_staging WHERE run_id = %s",
                (run_id,),
            )

            cursor.execute(
                "DELETE FROM metrics_staging WHERE run_id = %s",
                (run_id,),
            )

    print(f"New log records inserted: {inserted_logs}")
    print(f"Metric windows inserted/updated: {updated_metrics}")


def cleanup_staging(run_id):
    try:
        with get_db_connection() as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM raw_logs_staging WHERE run_id = %s",
                    (run_id,),
                )
                cursor.execute(
                    "DELETE FROM metrics_staging WHERE run_id = %s",
                    (run_id,),
                )
    except Exception as exc:
        print(f"WARNING: Staging cleanup failed: {exc}")


def main():
    run_id = str(uuid.uuid4())
    spark = None

    try:
        spark = (
            SparkSession.builder
            .appName("realtime-log-monitoring")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate()
        )

        if not os.path.isdir(RAW_LOGS_PATH):
            raise FileNotFoundError(
                f"Raw logs directory does not exist: {RAW_LOGS_PATH}"
            )

        df = (
            spark.read
            .schema(LOG_SCHEMA)
            .json(RAW_LOGS_PATH)
        )

        # Validate required fields and normalize log levels.
        df = (
            df.dropna(subset=["timestamp", "service", "level"])
            .withColumn("service", F.trim(F.col("service")))
            .withColumn("level", F.upper(F.trim(F.col("level"))))
        )

        df = df.filter(
            (F.length("service") > 0) &
            (F.length("level") > 0)
        )

        # Identify failure events.
        df = df.withColumn(
            "is_failure",
            (
                F.col("level").isin("ERROR", "CRITICAL") |
                F.coalesce(
                    F.col("message").rlike(ERROR_KEYWORDS),
                    F.lit(False),
                )
            ),
        )

        # Create deterministic event IDs.
        event_data = F.to_json(
            F.struct(
                "timestamp",
                "service",
                "level",
                "message",
            )
        )

        df = (
            df.withColumn("event_id", F.sha2(event_data, 256))
            .dropDuplicates(["event_id"])
        )

        total_logs = df.count()

        if total_logs == 0:
            print("No valid log records found. Nothing to process.")
            return

        print(f"Valid unique log records: {total_logs}")

        # Calculate complete one-minute service metrics.
        metrics = (
            df.groupBy(
                F.window("timestamp", "1 minute"),
                "service",
            )
            .agg(
                F.count("*").alias("total_logs"),
                F.sum(
                    F.col("is_failure").cast("int")
                ).alias("failure_count"),
            )
            .select(
                F.lit(run_id).alias("run_id"),
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "service",
                "total_logs",
                "failure_count",
            )
        )

        # Write log events to the staging table.
        raw_staging = df.select(
            F.lit(run_id).alias("run_id"),
            "event_id",
            "timestamp",
            "service",
            "level",
            "message",
            "is_failure",
        )

        write_to_staging(raw_staging, "raw_logs_staging")
        write_to_staging(metrics, "metrics_staging")

        # Merge both staging datasets atomically.
        merge_staging_to_final(run_id)

        print("Spark log processing completed successfully.")

    finally:
        # Remove any leftover staging data belonging to this run.
        cleanup_staging(run_id)

        if spark is not None:
            spark.stop()
            print("Spark session stopped.")


if __name__ == "__main__":
    main()
