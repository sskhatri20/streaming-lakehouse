"""
Spark Structured Streaming: Kafka trades topic → Iceberg lake.raw.trades on MinIO.

Catalog  : Hadoop (file-system backed, no extra service)
Dedupe   : watermark(10 min) + dropDuplicates(trade_id)
Partition: product_id, hours(traded_at)
Trigger  : every 30 seconds
"""
from __future__ import annotations

import os

import structlog
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, to_date, to_timestamp
from pyspark.sql.types import (
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
)

log = structlog.get_logger()

# ── Config from env ───────────────────────────────────────────────────────────
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "trades")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "lakehouse")

# JAR packages resolved at SparkSession init and cached in /tmp/ivy2 (mounted volume)
_PACKAGES = ",".join([
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.565",
])

# ── Coinbase match schema ─────────────────────────────────────────────────────
TRADE_SCHEMA = StructType([
    StructField("type", StringType()),
    StructField("trade_id", LongType()),
    StructField("maker_order_id", StringType()),
    StructField("taker_order_id", StringType()),
    StructField("side", StringType()),
    StructField("size", StringType()),
    StructField("price", StringType()),
    StructField("product_id", StringType()),
    StructField("sequence", LongType()),
    StructField("time", StringType()),
])


def create_spark() -> SparkSession:
    s3a = f"fs.s3a"
    return (
        SparkSession.builder.appName("trades-to-iceberg")
        # ── JAR resolution ───────────────────────────────────────────────
        .config("spark.jars.packages", _PACKAGES)
        .config("spark.jars.ivy", "/tmp/ivy2")
        # ── Iceberg extensions ───────────────────────────────────────────
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # ── Hadoop catalog (metadata stored alongside data in MinIO) ─────
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", f"s3a://{MINIO_BUCKET}/warehouse")
        # ── S3A → MinIO ──────────────────────────────────────────────────
        .config(f"spark.hadoop.{s3a}.endpoint", MINIO_ENDPOINT)
        .config(f"spark.hadoop.{s3a}.access.key", MINIO_ACCESS_KEY)
        .config(f"spark.hadoop.{s3a}.secret.key", MINIO_SECRET_KEY)
        .config(f"spark.hadoop.{s3a}.path.style.access", "true")
        .config(f"spark.hadoop.{s3a}.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(f"spark.hadoop.{s3a}.connection.ssl.enabled", "false")
        # ── Tuning ───────────────────────────────────────────────────────
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )


def ensure_table(spark: SparkSession) -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.raw")
    spark.sql("""
        CREATE TABLE IF NOT EXISTS lake.raw.trades (
            trade_id        BIGINT,
            product_id      STRING,
            side            STRING,
            price           DECIMAL(18, 8),
            size            DECIMAL(18, 8),
            traded_at       TIMESTAMP,
            trade_date      DATE,
            sequence        BIGINT,
            maker_order_id  STRING,
            taker_order_id  STRING,
            ingest_time     TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (product_id, trade_date)
    """)
    log.info("table_ready", table="lake.raw.trades")


def build_stream(spark: SparkSession):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = (
        raw.select(from_json(col("value").cast("string"), TRADE_SCHEMA).alias("d"))
        .select("d.*")
        .filter(col("type") == "match")
    )

    return (
        parsed
        .withColumn("price", col("price").cast(DecimalType(18, 8)))
        .withColumn("size", col("size").cast(DecimalType(18, 8)))
        .withColumn("traded_at", to_timestamp(col("time")))
        .withColumn("trade_date", to_date(col("time")))
        .withColumn("ingest_time", current_timestamp())
        .withWatermark("traded_at", "10 minutes")
        .dropDuplicates(["trade_id"])
        .select(
            "trade_id", "product_id", "side", "price", "size",
            "traded_at", "trade_date", "sequence", "maker_order_id", "taker_order_id", "ingest_time",
        )
    )


def main() -> None:
    log.info("spark_job_starting", kafka=KAFKA_BROKER, topic=KAFKA_TOPIC)
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    ensure_table(spark)

    query = (
        build_stream(spark)
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("path", "lake.raw.trades")
        .option("checkpointLocation", f"s3a://{MINIO_BUCKET}/checkpoints/raw_trades")
        .trigger(processingTime="30 seconds")
        .start()
    )

    log.info("stream_running", trigger_interval="30s")
    query.awaitTermination()


if __name__ == "__main__":
    main()
