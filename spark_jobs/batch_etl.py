"""
PySpark Batch ETL Job
=====================
Processes raw patient CSV/Parquet files:
  1. Ingestion & schema validation
  2. Data cleaning (nulls, deduplication)
  3. Feature engineering (age groups, risk scores)
  4. Output to MinIO (data lake) + PostgreSQL (warehouse)

Optimized for low-memory environments.
"""

import logging
import os
import sys
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, BooleanType, TimestampType,
)
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("etl-batch")

# ── Config ────────────────────────────────────────────────────────────────────

POSTGRES_URL = os.getenv("POSTGRES_URL", "jdbc:postgresql://localhost:5432/healthcare_db")
POSTGRES_PROPS = {
    "user": os.getenv("POSTGRES_USER", "healthcare"),
    "password": os.getenv("POSTGRES_PASSWORD", "healthcare123"),
    "driver": "org.postgresql.Driver",
}
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
INPUT_PATH = os.getenv("INPUT_PATH", "/opt/airflow/data/raw")
PIPELINE_VERSION = "1.0.0"


# ── Patient schema ────────────────────────────────────────────────────────────

PATIENT_SCHEMA = StructType([
    StructField("patient_id",       StringType(),  nullable=False),
    StructField("age",              IntegerType(), nullable=True),
    StructField("gender",           StringType(),  nullable=True),
    StructField("race",             StringType(),  nullable=True),
    StructField("ethnicity",        StringType(),  nullable=True),
    StructField("blood_type",       StringType(),  nullable=True),
    StructField("primary_condition",StringType(),  nullable=True),
    StructField("icd_codes",        StringType(),  nullable=True),
    StructField("admission_count",  IntegerType(), nullable=True),
    StructField("icu_flag",         BooleanType(), nullable=True),
    StructField("created_at",       StringType(),  nullable=True),
])

ADMISSION_SCHEMA = StructType([
    StructField("admission_id",     StringType(),  nullable=False),
    StructField("patient_id",       StringType(),  nullable=False),
    StructField("admit_date",       StringType(),  nullable=True),
    StructField("discharge_date",   StringType(),  nullable=True),
    StructField("los_days",         FloatType(),   nullable=True),
    StructField("icu_flag",         BooleanType(), nullable=True),
    StructField("readmission_flag", BooleanType(), nullable=True),
    StructField("days_since_prev",  IntegerType(), nullable=True),
    StructField("diagnosis_codes",  StringType(),  nullable=True),
    StructField("drg_code",         StringType(),  nullable=True),
])


# ── Spark session ─────────────────────────────────────────────────────────────

def create_spark_session() -> SparkSession:
    """Create a memory-optimized Spark session."""
    return (
        SparkSession.builder
        .appName("HealthcareETL-Batch")
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        # Memory config — conservative for 8GB laptop
        .config("spark.driver.memory", "1g")
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "8")   # Default 200 is too many
        .config("spark.default.parallelism", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # MinIO / S3A config
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # JDBC driver
        .config("spark.jars.packages",
                "org.postgresql:postgresql:42.7.1,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262")
        .getOrCreate()
    )


# ── Step 1: Ingest ────────────────────────────────────────────────────────────

def ingest_patients(spark: SparkSession, input_path: str) -> DataFrame:
    """Read raw patient data — supports both CSV and Parquet."""
    parquet_path = f"{input_path}/patients.parquet"
    csv_path = f"{input_path}/patients.csv"

    try:
        df = spark.read.schema(PATIENT_SCHEMA).parquet(parquet_path)
        logger.info(f"Loaded patients from Parquet: {df.count():,} rows")
    except Exception:
        df = spark.read.schema(PATIENT_SCHEMA).option("header", True).csv(csv_path)
        logger.info(f"Loaded patients from CSV: {df.count():,} rows")

    return df


def ingest_admissions(spark: SparkSession, input_path: str) -> DataFrame:
    """Read admission records."""
    try:
        df = spark.read.schema(ADMISSION_SCHEMA).parquet(f"{input_path}/admissions.parquet")
    except Exception:
        df = spark.read.schema(ADMISSION_SCHEMA).option("header", True).csv(f"{input_path}/admissions.csv")
    logger.info(f"Loaded admissions: {df.count():,} rows")
    return df


# ── Step 2: Clean ─────────────────────────────────────────────────────────────

def clean_patients(df: DataFrame) -> DataFrame:
    """
    Data cleaning:
    - Drop rows without patient_id (PK violation)
    - Fill nulls with sensible defaults
    - Deduplicate by patient_id (keep latest)
    - Filter invalid age values
    """
    initial = df.count()

    # Remove null PKs
    df = df.filter(F.col("patient_id").isNotNull() & (F.col("patient_id") != ""))

    # Deduplicate — keep the record with the most recent created_at
    w = Window.partitionBy("patient_id").orderBy(F.col("created_at").desc())
    df = (
        df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # Fill nulls
    df = df.fillna({
        "gender": "unknown",
        "race": "Unknown",
        "ethnicity": "Unknown",
        "admission_count": 0,
        "icu_flag": False,
    })

    # Clip age to valid range
    df = df.filter(F.col("age").isNull() | (F.col("age").between(0, 120)))
    df = df.withColumn("age", F.coalesce(F.col("age"), F.lit(0)))

    cleaned = df.count()
    logger.info(f"Cleaning: {initial:,} → {cleaned:,} rows (removed {initial-cleaned:,})")
    return df


# ── Step 3: Feature Engineering ───────────────────────────────────────────────

def engineer_features(patients: DataFrame, admissions: DataFrame) -> DataFrame:
    """
    Feature engineering:
    - Age groups
    - Risk score (heuristic + admission-based)
    - Risk category
    - Readmission flag rollup
    """

    # ── Age groups ──
    patients = patients.withColumn(
        "age_group",
        F.when(F.col("age") < 18, "Pediatric")
         .when(F.col("age").between(18, 40), "Young Adult")
         .when(F.col("age").between(41, 65), "Middle Aged")
         .otherwise("Senior")
    )

    # ── Readmission stats from admissions ──
    readmit_stats = admissions.groupBy("patient_id").agg(
        F.count("admission_id").alias("total_admissions"),
        F.sum(F.col("readmission_flag").cast("int")).alias("readmission_count"),
        F.avg("los_days").alias("avg_los"),
        F.max("admit_date").alias("last_admission"),
        F.sum(F.col("icu_flag").cast("int")).alias("icu_stays"),
    )

    patients = patients.join(readmit_stats, on="patient_id", how="left").fillna({
        "total_admissions": 0, "readmission_count": 0, "avg_los": 0.0, "icu_stays": 0
    })

    # ── Heuristic risk score (0–1) ──
    # In production this would be replaced by ML model score
    # Components:
    #   - Age: 0–0.2
    #   - ICU history: 0–0.2
    #   - Readmission rate: 0–0.25
    #   - Condition severity: 0–0.2
    #   - LOS: 0–0.15

    HIGH_RISK_ICD = ["J44.1", "I25.10", "N18.3", "J18.9"]   # Serious conditions
    icd_risk_condition = F.when(
        F.col("primary_condition").isin(HIGH_RISK_ICD), 0.2
    ).otherwise(0.05)

    readmit_rate = F.when(
        F.col("total_admissions") > 0,
        F.col("readmission_count") / F.col("total_admissions")
    ).otherwise(0.0)

    age_score = F.least(
        F.lit(0.2),
        (F.col("age").cast("float") / 100.0) * 0.2
    )

    icu_score = F.when(F.col("icu_stays") > 0, 0.2).otherwise(0.0)
    los_score = F.least(F.lit(0.15), (F.col("avg_los") / 30.0) * 0.15)

    patients = patients.withColumn(
        "risk_score",
        F.round(
            age_score + icu_score + (readmit_rate * 0.25) + icd_risk_condition + los_score,
            4
        )
    )

    # Clip to [0, 1]
    patients = patients.withColumn(
        "risk_score",
        F.least(F.lit(1.0), F.greatest(F.lit(0.0), F.col("risk_score")))
    )

    # ── Risk category ──
    patients = patients.withColumn(
        "risk_category",
        F.when(F.col("risk_score") >= 0.75, "CRITICAL")
         .when(F.col("risk_score") >= 0.50, "HIGH")
         .when(F.col("risk_score") >= 0.25, "MEDIUM")
         .otherwise("LOW")
    )

    # ── Metadata ──
    patients = patients.withColumn("pipeline_version", F.lit(PIPELINE_VERSION))
    patients = patients.withColumn("processed_at", F.current_timestamp())
    patients = patients.withColumn("data_quality_score", F.lit(1.0))  # Updated by GE checks

    logger.info("Feature engineering complete")
    return patients


# ── Step 4: Write outputs ─────────────────────────────────────────────────────

def write_to_lake(df: DataFrame, path: str, format: str = "parquet"):
    """Write to MinIO data lake (S3-compatible)."""
    try:
        (
            df.write
            .mode("overwrite")
            .format(format)
            .option("compression", "snappy")
            .save(path)
        )
        logger.info(f"Written to data lake: {path}")
    except Exception as e:
        logger.error(f"Failed to write to lake: {e}")
        raise


def write_to_warehouse(df: DataFrame, table: str):
    """Write to PostgreSQL data warehouse."""
    try:
        (
            df.write
            .jdbc(
                url=POSTGRES_URL,
                table=table,
                mode="overwrite",
                properties=POSTGRES_PROPS,
            )
        )
        logger.info(f"Written {df.count():,} rows → warehouse table: {table}")
    except Exception as e:
        logger.error(f"Failed to write to warehouse: {e}")
        raise


# ── Main pipeline ─────────────────────────────────────────────────────────────

def run_pipeline(batch_id: str = None):
    batch_id = batch_id or datetime.now().strftime("%Y%m%d_%H%M%S")
    logger.info(f"Starting batch ETL pipeline — batch_id={batch_id}")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Ingest
        raw_patients = ingest_patients(spark, INPUT_PATH)
        raw_admissions = ingest_admissions(spark, INPUT_PATH)

        # 2. Clean
        clean = clean_patients(raw_patients)

        # 3. Feature engineer
        enriched = engineer_features(clean, raw_admissions)

        # Cache for reuse
        enriched.cache()

        # 4a. Write to lake (MinIO)
        lake_path = f"s3a://healthcare-lake/processed/patients/batch={batch_id}"
        write_to_lake(enriched, lake_path)

        # 4b. Write to warehouse (PostgreSQL)
        warehouse_cols = [
            "patient_id", "age", "age_group", "gender", "race", "ethnicity",
            "primary_condition", "risk_score", "risk_category",
            "icu_flag", "total_admissions", "last_admission",
            "pipeline_version", "processed_at", "data_quality_score"
        ]
        # Only keep columns that exist
        available = [c for c in warehouse_cols if c in enriched.columns]
        write_to_warehouse(
            enriched.select(available).withColumnRenamed("icu_flag", "is_icu"),
            "processed.patients"
        )

        # Write admissions
        write_to_warehouse(raw_admissions, "processed.admissions")

        # 5. Analytics aggregates
        daily_stats = enriched.agg(
            F.count("patient_id").alias("total_patients"),
            F.sum(F.col("is_icu").cast("int")).alias("icu_occupancy"),
            F.avg("risk_score").alias("avg_risk_score"),
            F.sum(F.when(F.col("risk_category") == "HIGH", 1).otherwise(0)
                   + F.when(F.col("risk_category") == "CRITICAL", 1).otherwise(0)).alias("high_risk_count"),
        ).withColumn("stat_date", F.current_date())

        write_to_warehouse(daily_stats, "analytics.daily_stats")

        # Summary log
        stats = enriched.groupBy("risk_category").count().collect()
        logger.info("Risk distribution: " + str({r["risk_category"]: r["count"] for r in stats}))
        logger.info(f"Batch ETL complete — batch_id={batch_id}")

    except Exception as e:
        logger.error(f"Pipeline failed: {e}", exc_info=True)
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    batch_id = sys.argv[1] if len(sys.argv) > 1 else None
    run_pipeline(batch_id)
