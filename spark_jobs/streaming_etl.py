"""
PySpark Streaming ETL — Patient Vitals
=======================================
Consumes real-time vital signs from Kafka,
applies transformations, and writes to PostgreSQL.
Uses Spark Structured Streaming with watermarks.
"""

import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, FloatType,
    BooleanType, TimestampType, DoubleType
)

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("etl-streaming")

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "patient_vitals")
POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://localhost:5432/healthcare_db")
CHECKPOINT_DIR = "/tmp/spark_streaming_checkpoint"

# Schema for the nested vitals JSON payload
VITALS_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("patient_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("ward", StringType()),
    StructField("is_icu", BooleanType()),
    StructField("is_critical", BooleanType()),
    StructField("vitals", StructType([
        StructField("heart_rate",        StructType([StructField("value", DoubleType())])),
        StructField("systolic_bp",       StructType([StructField("value", DoubleType())])),
        StructField("diastolic_bp",      StructType([StructField("value", DoubleType())])),
        StructField("temperature",       StructType([StructField("value", DoubleType())])),
        StructField("respiratory_rate",  StructType([StructField("value", DoubleType())])),
        StructField("oxygen_saturation", StructType([StructField("value", DoubleType())])),
    ])),
])


def create_spark():
    return (
        SparkSession.builder
        .appName("HealthcareETL-Streaming")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", "512m")
        .config("spark.executor.memory", "512m")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.postgresql:postgresql:42.7.1")
        .getOrCreate()
    )


def write_batch_to_postgres(batch_df, batch_id: int):
    """foreachBatch writer — runs for each micro-batch."""
    if batch_df.count() == 0:
        return

    postgres_props = {
        "user": os.getenv("POSTGRES_USER", "healthcare"),
        "password": os.getenv("POSTGRES_PASSWORD", "healthcare123"),
        "driver": "org.postgresql.Driver",
    }

    try:
        (
            batch_df.write
            .jdbc(
                url=POSTGRES_URL,
                table="processed.vitals",
                mode="append",
                properties=postgres_props,
            )
        )

        # Also write critical alerts
        alerts_df = batch_df.filter(F.col("is_critical") == True).select(
            F.expr("uuid()").alias("alert_id"),
            F.col("patient_id"),
            F.lit("VITAL_CRITICAL").alias("alert_type"),
            F.lit("HIGH").alias("severity"),
            F.concat(
                F.lit("Critical vitals: HR="),
                F.col("heart_rate").cast("string"),
                F.lit(", SpO2="),
                F.col("oxygen_saturation").cast("string"),
            ).alias("message"),
            F.current_timestamp().alias("created_at"),
        )
        if alerts_df.count() > 0:
            alerts_df.write.jdbc(
                url=POSTGRES_URL,
                table="processed.alerts",
                mode="append",
                properties=postgres_props,
            )
            logger.info(f"Batch {batch_id}: {alerts_df.count()} alerts generated")

    except Exception as e:
        logger.error(f"Batch {batch_id} write failed: {e}")


def run_streaming():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(f"Connecting to Kafka: {KAFKA_SERVERS}, topic: {TOPIC}")

    # Read from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 1000)   # Limit throughput
        .load()
    )

    # Parse JSON payload
    parsed = (
        raw_stream
        .select(F.from_json(
            F.col("value").cast("string"),
            VITALS_SCHEMA
        ).alias("data"))
        .select("data.*")
    )

    # Flatten vitals struct
    flattened = parsed.select(
        F.col("patient_id"),
        F.to_timestamp(F.col("timestamp")).alias("measured_at"),
        F.col("vitals.heart_rate.value").alias("heart_rate"),
        F.col("vitals.systolic_bp.value").alias("systolic_bp"),
        F.col("vitals.diastolic_bp.value").alias("diastolic_bp"),
        F.col("vitals.temperature.value").alias("temperature"),
        F.col("vitals.respiratory_rate.value").alias("respiratory_rate"),
        F.col("vitals.oxygen_saturation.value").alias("oxygen_saturation"),
        F.col("is_critical"),
        F.lit(False).alias("alert_triggered"),
        F.current_timestamp().alias("ingested_at"),
    )

    # Stream to PostgreSQL via foreachBatch
    query = (
        flattened.writeStream
        .outputMode("append")
        .foreachBatch(write_batch_to_postgres)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")   # Micro-batch every 30s
        .start()
    )

    logger.info("Streaming query started — waiting for data...")
    query.awaitTermination()


if __name__ == "__main__":
    run_streaming()
