#!/usr/bin/env python3
"""
Kafka Producer — Real-time Patient Vitals
==========================================
Simulates bedside monitor telemetry streaming to Kafka.
Uses Synthea-like synthetic data generation.
"""

import json
import logging
import os
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("kafka-producer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "patient_vitals")
INTERVAL = float(os.getenv("PRODUCE_INTERVAL", "2"))
ALERT_TOPIC = os.getenv("KAFKA_ALERT_TOPIC", "patient_alerts")

# Pool of simulated patient IDs (stable across restarts in production, seeded here)
random.seed(42)
PATIENT_POOL = [str(uuid.uuid4()) for _ in range(100)]
ICU_PATIENTS = set(random.sample(PATIENT_POOL, 15))    # 15% ICU
HIGH_RISK_PATIENTS = set(random.sample(PATIENT_POOL, 20))
random.seed()  # Unseed for runtime randomness

VITAL_RANGES = {
    "heart_rate":         (50, 110, 40, 140),   # min, max, crit_low, crit_high
    "systolic_bp":        (90, 150, 70, 185),
    "diastolic_bp":       (60, 90,  40, 120),
    "temperature":        (36.1, 37.8, 34.5, 40.0),
    "respiratory_rate":   (12, 20, 6, 35),
    "oxygen_saturation":  (94, 100, 85, 100),
}

WARDS = ["ICU", "General Ward", "Cardiac", "Neuro", "Oncology", "Pediatrics"]


def sample_vital(key: str, is_critical: bool) -> float:
    """Sample a vital sign — occasionally push to critical range."""
    mn, mx, crit_low, crit_high = VITAL_RANGES[key]
    if is_critical and random.random() < 0.25:
        return round(random.choice([
            random.uniform(crit_low, mn),
            random.uniform(mx, crit_high),
        ]), 1)
    return round(random.uniform(mn, mx), 1)


def build_vital_event(patient_id: str) -> dict:
    """Build a FHIR Observation-like vital signs event."""
    is_crit = patient_id in ICU_PATIENTS
    hr  = sample_vital("heart_rate", is_crit)
    sbp = sample_vital("systolic_bp", is_crit)
    dbp = sample_vital("diastolic_bp", is_crit)
    temp = sample_vital("temperature", is_crit)
    rr  = sample_vital("respiratory_rate", is_crit)
    spo2 = sample_vital("oxygen_saturation", is_crit)

    alert = (
        hr < 40 or hr > 140 or
        sbp < 70 or sbp > 185 or
        temp > 39.5 or
        spo2 < 88 or
        rr > 30
    )

    return {
        "resourceType": "Observation",
        "event_id": str(uuid.uuid4()),
        "patient_id": patient_id,
        "timestamp": datetime.utcnow().isoformat() + "Z",
        "ward": "ICU" if patient_id in ICU_PATIENTS else random.choice(WARDS[1:]),
        "is_icu": patient_id in ICU_PATIENTS,
        "is_high_risk": patient_id in HIGH_RISK_PATIENTS,
        "vitals": {
            "heart_rate":          {"value": hr,   "unit": "beats/min"},
            "systolic_bp":         {"value": sbp,  "unit": "mmHg"},
            "diastolic_bp":        {"value": dbp,  "unit": "mmHg"},
            "temperature":         {"value": temp, "unit": "Celsius"},
            "respiratory_rate":    {"value": rr,   "unit": "breaths/min"},
            "oxygen_saturation":   {"value": spo2, "unit": "%"},
        },
        "is_critical": alert,
        "source": "bedside_monitor_v2",
        "device_id": f"MON-{random.randint(1000, 9999)}",
    }


def create_producer(retries: int = 10, delay: int = 5) -> KafkaProducer:
    """Create Kafka producer with retry logic."""
    for attempt in range(retries):
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
                acks="all",
                retries=3,
                compression_type="gzip",
                batch_size=16384,
                linger_ms=50,
            )
            logger.info(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"Kafka not ready (attempt {attempt+1}/{retries}), retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after multiple attempts")


def on_send_success(record_metadata):
    pass  # Quiet success — only log errors


def on_send_error(exc):
    logger.error(f"Kafka send error: {exc}")


def run():
    """Main producer loop."""
    producer = create_producer()
    msg_count = 0
    alert_count = 0

    logger.info(
        f"Starting vital signs producer → topic={TOPIC}, "
        f"interval={INTERVAL}s, patients={len(PATIENT_POOL)}"
    )

    try:
        while True:
            patient_id = random.choice(PATIENT_POOL)
            event = build_vital_event(patient_id)

            # Send to main vitals topic (keyed by patient_id for partitioning)
            producer.send(TOPIC, key=patient_id, value=event).add_errback(on_send_error)

            # Trigger alert event if critical
            if event["is_critical"]:
                alert = {
                    "alert_id": str(uuid.uuid4()),
                    "patient_id": patient_id,
                    "alert_type": "VITAL_CRITICAL",
                    "severity": "HIGH",
                    "message": f"Critical vital signs detected for patient {patient_id[:8]}",
                    "vitals_snapshot": event["vitals"],
                    "timestamp": event["timestamp"],
                }
                producer.send(ALERT_TOPIC, key=patient_id, value=alert).add_errback(on_send_error)
                alert_count += 1
                logger.warning(
                    f"🚨 ALERT: Patient {patient_id[:8]} — critical vitals "
                    f"HR={event['vitals']['heart_rate']['value']} "
                    f"SpO2={event['vitals']['oxygen_saturation']['value']}%"
                )

            msg_count += 1
            if msg_count % 100 == 0:
                logger.info(f"Produced {msg_count:,} vitals events, {alert_count} alerts")
                producer.flush()

            time.sleep(INTERVAL)

    except KeyboardInterrupt:
        logger.info(f"Producer stopped. Total sent: {msg_count:,} events, {alert_count} alerts")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    run()
