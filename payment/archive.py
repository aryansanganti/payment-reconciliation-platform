"""Archive committed broker receipts to a Delta table in retry-safe batches."""

import argparse
import os
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from psycopg2 import Error as DatabaseError
from psycopg2.extensions import parse_dsn

from payment.operational_log import record
from payment.store import connect

SOURCE = """receipt_id, topic, partition_id, source_offset, raw_payload,
            received_at, event_id, disposition, reason, source_name"""


def reserve_batch(conn, destination: str, limit: int):
    with conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO archive_progress (destination, writer_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
            (destination, str(uuid4())),
        )
        cur.execute(
            "SELECT writer_id, exported_through, pending_through FROM archive_progress WHERE destination = %s",
            (destination,),
        )
        writer, start, end = cur.fetchone()
        if end is None:
            cur.execute(
                """SELECT max(receipt_id) FROM (
                       SELECT receipt_id FROM receipts WHERE receipt_id > %s ORDER BY receipt_id LIMIT %s
                   ) batch""",
                (start, limit),
            )
            end = cur.fetchone()[0]
            if end is not None:
                cur.execute(
                    "UPDATE archive_progress SET pending_through = %s WHERE destination = %s",
                    (end, destination),
                )
        return writer, start, end


def spark_session():
    from pyspark.sql import SparkSession

    jars = Path(os.getenv("SPARK_EXTRA_JARS", "/opt/airflow/spark-jars"))
    builder = (
        SparkSession.builder.master(os.getenv("SPARK_MASTER", "local[2]"))
        .appName("payment-receipt-archive")
        .config("spark.jars", ",".join(str(path) for path in sorted(jars.glob("*.jar"))))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
    )
    endpoint = os.getenv("S3_ENDPOINT")
    if endpoint:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https:")).lower())
        )
    return builder.getOrCreate()


def source_rows(spark, conn, start: int, end: int):
    settings = parse_dsn(conn.dsn)
    host = settings.get("host", "localhost")
    port = settings.get("port", "5432")
    db = settings.get("dbname", settings["user"])
    # The subquery bounds the batch; lowerBound and upperBound only split JDBC work.
    return (
        spark.read.format("jdbc")
        .option("url", f"jdbc:postgresql://{host}:{port}/{db}")
        .option("user", settings["user"])
        .option("password", os.getenv("ARCHIVE_DB_PASSWORD", "payment"))
        .option("driver", "org.postgresql.Driver")
        .option("sessionInitStatement", "SET TIME ZONE 'UTC'")
        .option("dbtable", f"(SELECT {SOURCE} FROM receipts WHERE receipt_id > {start} AND receipt_id <= {end}) batch")
        .option("partitionColumn", "receipt_id")
        .option("lowerBound", start + 1)
        .option("upperBound", end + 1)
        .option("numPartitions", 4)
        .load()
    )


def archive(destination: str, limit: int) -> None:
    with closing(connect()) as conn:
        with conn, conn.cursor() as cur:
            # Session lock covers the Spark write and checkpoint update.
            cur.execute("SELECT pg_advisory_lock(90102)")
        writer, start, end = reserve_batch(conn, destination, limit)
        if end is None:
            print("No new receipts to archive")
            return
        spark = spark_session()
        try:
            rows = source_rows(spark, conn, start, end)
            (rows.write.format("delta").mode("append")
             .option("mergeSchema", "true").option("txnAppId", writer).option("txnVersion", end).save(destination))
            with conn, conn.cursor() as cur:
                cur.execute(
                    """UPDATE archive_progress SET exported_through = pending_through, pending_through = NULL
                       WHERE destination = %s""",
                    (destination,),
                )
            print(f"Archived receipt IDs ({start}, {end}]")
        finally:
            spark.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, default=10000)
    parser.add_argument("--inspect", action="store_true", help="Report receipt counts in the Delta table")
    args = parser.parse_args()
    if args.limit < 1:
        parser.error("--limit must be positive")
    destination = os.environ["DELTA_RECEIPTS_PATH"]
    if args.inspect:
        from pyspark.sql import functions as f

        spark = spark_session()
        try:
            rows = spark.read.format("delta").load(destination)
            rows.groupBy("disposition").agg(
                f.count("*").alias("receipts"),
                f.countDistinct("receipt_id").alias("unique_receipts"),
            ).orderBy("disposition").show()
        finally:
            spark.stop()
    else:
        started_at = datetime.now(timezone.utc).isoformat()
        try:
            archive(destination, args.limit)
        except Exception as exc:
            try:
                record("archive", "run_failed", started_at=started_at, error_type=type(exc).__name__)
            except DatabaseError:
                pass  # Preserve the original archive failure if PostgreSQL is down.
            raise
        record("archive", "run_succeeded", started_at=started_at)


if __name__ == "__main__":
    main()
