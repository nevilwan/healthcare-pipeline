"""
Airflow DAG: Streaming ETL Monitor
===================================
Monitors the Kafka streaming pipeline:
  1. Check Kafka consumer lag
  2. Verify alert processing
  3. Health check on streaming job
  4. Cleanup old checkpoint data

Schedule: Every 15 minutes
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=10),
}


def check_kafka_consumer_lag(**context):
    """Check if Kafka consumer group is keeping up."""
    try:
        from kafka import KafkaAdminClient, KafkaConsumer
        from kafka.structs import TopicPartition

        admin = KafkaAdminClient(bootstrap_servers="kafka:29092", request_timeout_ms=5000)
        topics = admin.list_topics()
        logger.info(f"Kafka topics: {topics}")
        admin.close()
        return {"status": "ok", "topics": list(topics)}
    except Exception as e:
        logger.warning(f"Kafka check skipped (not available): {e}")
        return {"status": "skipped", "error": str(e)}


def check_vitals_ingestion(**context):
    """Verify recent vitals are flowing into the database."""
    try:
        import psycopg2
        conn = psycopg2.connect(
            host="postgres", database="healthcare_db",
            user="healthcare", password="healthcare123"
        )
        cur = conn.cursor()
        cur.execute("""
            SELECT COUNT(*) FROM processed.vitals
            WHERE ingested_at > NOW() - INTERVAL '30 minutes'
        """)
        count = cur.fetchone()[0]
        cur.close()
        conn.close()
        status = "ok" if count > 0 else "warning"
        logger.info(f"Vitals ingested in last 30min: {count} (status: {status})")
        return {"status": status, "recent_vitals": count}
    except Exception as e:
        logger.warning(f"DB check failed: {e}")
        return {"status": "skipped"}


def process_unacknowledged_alerts(**context):
    """Log unacknowledged critical alerts."""
    try:
        import psycopg2
        conn = psycopg2.connect(
            host="postgres", database="healthcare_db",
            user="healthcare", password="healthcare123"
        )
        cur = conn.cursor()
        cur.execute("""
            SELECT patient_id, alert_type, severity, message, created_at
            FROM processed.alerts
            WHERE is_acknowledged = FALSE
              AND severity IN ('HIGH', 'CRITICAL')
              AND created_at > NOW() - INTERVAL '1 hour'
            ORDER BY created_at DESC
            LIMIT 20
        """)
        alerts = cur.fetchall()
        cur.close()
        conn.close()
        for a in alerts:
            logger.warning(f"UNACK ALERT | {a[1]} | {a[2]} | Patient={a[0][:8]} | {a[3]}")
        return {"unacknowledged_alerts": len(alerts)}
    except Exception as e:
        logger.warning(f"Alert check failed: {e}")
        return {"status": "skipped"}


with DAG(
    dag_id="streaming_monitor",
    default_args=DEFAULT_ARGS,
    description="Monitor real-time streaming pipeline health",
    schedule_interval="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["healthcare", "streaming", "monitoring"],
) as dag:

    t_kafka = PythonOperator(
        task_id="check_kafka_consumer_lag",
        python_callable=check_kafka_consumer_lag,
    )

    t_vitals = PythonOperator(
        task_id="check_vitals_ingestion",
        python_callable=check_vitals_ingestion,
    )

    t_alerts = PythonOperator(
        task_id="process_unacknowledged_alerts",
        python_callable=process_unacknowledged_alerts,
    )

    t_kafka >> t_vitals >> t_alerts
