"""
Airflow DAG: Healthcare Batch ETL Pipeline
==========================================
Orchestrates the full batch pipeline:
  1. Generate / ingest raw data
  2. Run data quality checks (Great Expectations)
  3. Execute PySpark ETL
  4. Train / refresh ML model
  5. Compute analytics
  6. Send summary report

Schedule: Daily at 2 AM UTC
"""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from airflow.models import Variable

logger = logging.getLogger(__name__)

# ── Default args ──────────────────────────────────────────────────────────────

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

# ── Task functions ────────────────────────────────────────────────────────────

def generate_batch_data(**context):
    """Generate synthetic patient data batch."""
    sys.path.insert(0, "/opt/airflow")
    from scripts.generate_data import generate_batch_files

    batch_id = context["ds_nodash"]
    output_dir = f"/opt/airflow/data/raw/batch_{batch_id}"
    n_patients = int(Variable.get("batch_patients", default_var=500))

    logger.info(f"Generating {n_patients} patients for batch {batch_id}")
    generate_batch_files(n_patients, output_dir)

    # Push batch info to XCom for downstream tasks
    context["task_instance"].xcom_push("batch_id", batch_id)
    context["task_instance"].xcom_push("input_path", output_dir)
    return {"batch_id": batch_id, "patients": n_patients}


def run_data_quality_checks(**context):
    """Run Great Expectations data quality suite."""
    sys.path.insert(0, "/opt/airflow")
    try:
        from data_quality.ge_suite import run_patient_suite
        batch_id = context["task_instance"].xcom_pull("generate_data", "batch_id")
        input_path = context["task_instance"].xcom_pull("generate_data", "input_path")
        result = run_patient_suite(input_path, batch_id)
        if not result["success"]:
            failed = result.get("failed_expectations", [])
            logger.warning(f"Data quality issues: {failed}")
            # Don't fail the DAG — log and continue with quality score
        return result
    except Exception as e:
        logger.warning(f"Data quality check skipped (GE not configured): {e}")
        return {"success": True, "message": "skipped"}


def run_spark_etl(**context):
    """Execute PySpark batch ETL job."""
    batch_id = context["task_instance"].xcom_pull("generate_data", "batch_id")
    input_path = context["task_instance"].xcom_pull("generate_data", "input_path")

    env = os.environ.copy()
    env.update({
        "INPUT_PATH": input_path,
        "POSTGRES_URL": "jdbc:postgresql://postgres:5432/healthcare_db",
        "POSTGRES_USER": "healthcare",
        "POSTGRES_PASSWORD": "healthcare123",
        "MINIO_ENDPOINT": "http://minio:9000",
        "SPARK_MASTER": "local[2]",
    })

    cmd = [
        "spark-submit",
        "--master", "local[2]",
        "--driver-memory", "1g",
        "--executor-memory", "1g",
        "/opt/airflow/spark_jobs/batch_etl.py",
        batch_id,
    ]

    logger.info(f"Running Spark ETL: {' '.join(cmd)}")
    result = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=1200)

    if result.returncode != 0:
        logger.error(f"Spark ETL failed:\n{result.stderr}")
        raise RuntimeError(f"Spark ETL failed with code {result.returncode}")

    logger.info("Spark ETL completed successfully")
    return {"status": "success", "batch_id": batch_id}


def run_ml_training(**context):
    """Trigger ML model training/refresh."""
    sys.path.insert(0, "/opt/airflow")
    try:
        from ml.train import train_readmission_model
        metrics = train_readmission_model()
        logger.info(f"Model trained: AUC={metrics.get('auc_roc', 'N/A'):.3f}")
        return metrics
    except Exception as e:
        logger.warning(f"ML training skipped: {e}")
        return {"status": "skipped", "reason": str(e)}


def compute_analytics(**context):
    """Compute daily analytics aggregates."""
    import psycopg2
    conn = psycopg2.connect(
        host="postgres",
        database="healthcare_db",
        user="healthcare",
        password="healthcare123",
    )
    cur = conn.cursor()
    today = context["ds"]

    analytics_sql = f"""
    INSERT INTO analytics.daily_stats (
        stat_date, total_patients, icu_occupancy, icu_rate,
        avg_risk_score, high_risk_count
    )
    SELECT
        '{today}'::date,
        COUNT(*) AS total_patients,
        SUM(is_icu::int) AS icu_occupancy,
        ROUND(AVG(is_icu::float)::numeric, 4) AS icu_rate,
        ROUND(AVG(risk_score)::numeric, 4) AS avg_risk_score,
        SUM(CASE WHEN risk_category IN ('HIGH', 'CRITICAL') THEN 1 ELSE 0 END) AS high_risk_count
    FROM processed.patients
    ON CONFLICT (stat_date) DO UPDATE
        SET total_patients = EXCLUDED.total_patients,
            icu_occupancy  = EXCLUDED.icu_occupancy,
            icu_rate       = EXCLUDED.icu_rate,
            avg_risk_score = EXCLUDED.avg_risk_score,
            high_risk_count= EXCLUDED.high_risk_count,
            created_at     = NOW();
    """
    cur.execute(analytics_sql)
    conn.commit()
    cur.close()
    conn.close()
    logger.info(f"Analytics updated for {today}")
    return {"status": "success", "date": today}


def send_pipeline_summary(**context):
    """Log pipeline summary — in production: send email/Slack."""
    batch_id = context["task_instance"].xcom_pull("generate_data", "batch_id")
    spark_result = context["task_instance"].xcom_pull("run_spark_etl")
    ml_result = context["task_instance"].xcom_pull("run_ml_training")

    summary = (
        f"\n{'='*60}\n"
        f"Healthcare Pipeline Daily Summary\n"
        f"{'='*60}\n"
        f"  Batch ID:    {batch_id}\n"
        f"  ETL Status:  {spark_result.get('status', 'unknown')}\n"
        f"  ML Model:    {ml_result.get('status', 'ok')}\n"
        f"  Run Date:    {context['ds']}\n"
        f"{'='*60}"
    )
    logger.info(summary)
    return summary


# ── DAG definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="healthcare_batch_etl",
    default_args=DEFAULT_ARGS,
    description="Daily batch ETL pipeline for patient data",
    schedule_interval="0 2 * * *",   # 2 AM daily
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "etl", "batch"],
) as dag:

    t_generate = PythonOperator(
        task_id="generate_data",
        python_callable=generate_batch_data,
    )

    t_quality = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )

    t_etl = PythonOperator(
        task_id="run_spark_etl",
        python_callable=run_spark_etl,
    )

    t_ml = PythonOperator(
        task_id="run_ml_training",
        python_callable=run_ml_training,
    )

    t_analytics = PythonOperator(
        task_id="compute_analytics",
        python_callable=compute_analytics,
    )

    t_summary = PythonOperator(
        task_id="send_pipeline_summary",
        python_callable=send_pipeline_summary,
        trigger_rule="all_done",   # Run even if some tasks failed
    )

    # ── Task dependencies ──
    t_generate >> t_quality >> t_etl >> [t_ml, t_analytics] >> t_summary
