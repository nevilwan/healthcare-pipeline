#!/usr/bin/env python3
"""
Healthcare Data Generator
=========================
Generates synthetic patient data in FHIR-like JSON format.
Simulates MIMIC-IV style batch records + Synthea-like real-time vitals.

Usage:
    python scripts/generate_data.py --patients 1000 --output data/raw/
    python scripts/generate_data.py --mode stream --interval 2
"""

import argparse
import csv
import json
import random
import uuid
import os
import time
import logging
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# ── Constants ─────────────────────────────────────────────────────────────────

GENDERS = ["male", "female", "other"]
RACES = ["White", "Black or African American", "Asian", "Hispanic", "Other"]
ETHNICITIES = ["Non-Hispanic", "Hispanic or Latino"]
BLOOD_TYPES = ["A+", "A-", "B+", "B-", "AB+", "AB-", "O+", "O-"]

ICD_CONDITIONS = {
    "I10": "Essential hypertension",
    "E11.9": "Type 2 diabetes mellitus",
    "J18.9": "Pneumonia, unspecified",
    "N18.3": "Chronic kidney disease, stage 3",
    "I25.10": "Atherosclerotic heart disease",
    "F32.9": "Major depressive disorder",
    "J44.1": "COPD with acute exacerbation",
    "Z87.891": "Personal history of nicotine dependence",
    "K21.0": "Gastro-esophageal reflux disease",
    "M54.5": "Low back pain",
}

MEDICATIONS = [
    "Metformin", "Lisinopril", "Atorvastatin", "Amlodipine", "Omeprazole",
    "Levothyroxine", "Metoprolol", "Albuterol", "Gabapentin", "Sertraline",
]

DRG_CODES = ["291", "292", "293", "194", "195", "690", "291", "638", "639", "871"]

# Normal vital sign ranges
VITAL_RANGES = {
    "heart_rate":         {"min": 50, "max": 110, "critical_low": 40, "critical_high": 130},
    "systolic_bp":        {"min": 90, "max": 150, "critical_low": 70, "critical_high": 180},
    "diastolic_bp":       {"min": 60, "max": 90,  "critical_low": 40, "critical_high": 120},
    "temperature":        {"min": 36.1, "max": 37.8, "critical_low": 35.0, "critical_high": 39.5},
    "respiratory_rate":   {"min": 12, "max": 20, "critical_low": 8, "critical_high": 30},
    "oxygen_saturation":  {"min": 94, "max": 100, "critical_low": 88, "critical_high": 100},
}


# ── FHIR-like resource builders ───────────────────────────────────────────────

def make_patient_fhir(patient_id: str, age: int, gender: str, conditions: list[str]) -> dict:
    """Build a FHIR R4 Patient resource (simplified)."""
    birth_year = datetime.now().year - age
    return {
        "resourceType": "Patient",
        "id": patient_id,
        "meta": {
            "versionId": "1",
            "lastUpdated": datetime.now().isoformat(),
            "profile": ["http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient"],
        },
        "identifier": [{"system": "urn:healthcare-pipeline:patient", "value": patient_id}],
        "active": True,
        "name": [{"use": "official", "family": f"Patient-{patient_id[:8]}", "given": ["Synthetic"]}],
        "gender": gender,
        "birthDate": f"{birth_year}-{random.randint(1,12):02d}-{random.randint(1,28):02d}",
        "race": random.choice(RACES),
        "ethnicity": random.choice(ETHNICITIES),
        "bloodType": random.choice(BLOOD_TYPES),
        "conditions": [
            {"code": c, "display": ICD_CONDITIONS.get(c, "Unknown"), "onset": f"{random.randint(2010,2023)}-01-01"}
            for c in conditions
        ],
        "medications": random.sample(MEDICATIONS, random.randint(0, 4)),
        "admissionCount": random.randint(0, 15),
        "icuFlag": random.random() < 0.15,
    }


def generate_patient_batch(n: int) -> list[dict]:
    """Generate a batch of synthetic patients."""
    patients = []
    for _ in range(n):
        patient_id = str(uuid.uuid4())
        age = max(1, int(np.random.normal(55, 20)))
        age = min(age, 100)
        gender = random.choice(GENDERS)
        n_conditions = random.choices([0, 1, 2, 3], weights=[0.1, 0.35, 0.35, 0.2])[0]
        conditions = random.sample(list(ICD_CONDITIONS.keys()), min(n_conditions, len(ICD_CONDITIONS)))
        fhir = make_patient_fhir(patient_id, age, gender, conditions)
        patients.append({
            "patient_id": patient_id,
            "age": age,
            "gender": gender,
            "race": fhir["race"],
            "ethnicity": fhir["ethnicity"],
            "blood_type": fhir["bloodType"],
            "primary_condition": conditions[0] if conditions else None,
            "icd_codes": "|".join(conditions),
            "admission_count": fhir["admissionCount"],
            "icu_flag": fhir["icuFlag"],
            "fhir_resource": json.dumps(fhir),
            "created_at": (datetime.now() - timedelta(days=random.randint(0, 365))).isoformat(),
        })
    return patients


def generate_admissions(patients: list[dict], avg_admissions: int = 2) -> list[dict]:
    """Generate admission records for patients."""
    admissions = []
    for p in patients:
        n_admissions = min(p["admission_count"], 10)
        admit_date = datetime.now() - timedelta(days=random.randint(30, 365))
        prev_discharge = None
        for i in range(n_admissions):
            admission_id = str(uuid.uuid4())
            los = max(1, round(np.random.lognormal(1.5, 0.8), 1))  # Log-normal LOS
            discharge_date = admit_date + timedelta(days=los)
            readmission = (i > 0) and (prev_discharge is not None) and \
                          ((admit_date - prev_discharge).days <= 30)
            days_since_prev = (admit_date - prev_discharge).days if prev_discharge else None
            admissions.append({
                "admission_id": admission_id,
                "patient_id": p["patient_id"],
                "admit_date": admit_date.isoformat(),
                "discharge_date": discharge_date.isoformat(),
                "los_days": los,
                "icu_flag": p["icu_flag"] and random.random() < 0.5,
                "readmission_flag": readmission,
                "days_since_prev": days_since_prev,
                "diagnosis_codes": p["icd_codes"],
                "drg_code": random.choice(DRG_CODES),
            })
            prev_discharge = discharge_date
            admit_date = discharge_date + timedelta(days=random.randint(10, 180))
    return admissions


def generate_vital_event(patient_id: str, is_critical: bool = False) -> dict:
    """Generate a single real-time vital signs event (Synthea-style)."""
    def sample_vital(key: str, make_critical: bool) -> float:
        r = VITAL_RANGES[key]
        if make_critical and random.random() < 0.3:
            # Push toward critical range
            if random.random() < 0.5:
                return round(random.uniform(r["critical_low"], r["min"]), 1)
            else:
                return round(random.uniform(r["max"], r["critical_high"]), 1)
        return round(random.uniform(r["min"], r["max"]), 1)

    heart_rate = sample_vital("heart_rate", is_critical)
    systolic_bp = sample_vital("systolic_bp", is_critical)
    diastolic_bp = sample_vital("diastolic_bp", is_critical)
    temp = sample_vital("temperature", is_critical)
    resp_rate = sample_vital("respiratory_rate", is_critical)
    spo2 = sample_vital("oxygen_saturation", is_critical)

    # Detect critical values
    critical = (
        heart_rate < VITAL_RANGES["heart_rate"]["critical_low"] or
        heart_rate > VITAL_RANGES["heart_rate"]["critical_high"] or
        systolic_bp < VITAL_RANGES["systolic_bp"]["critical_low"] or
        systolic_bp > VITAL_RANGES["systolic_bp"]["critical_high"] or
        temp > VITAL_RANGES["temperature"]["critical_high"] or
        spo2 < VITAL_RANGES["oxygen_saturation"]["critical_low"]
    )

    return {
        "event_id": str(uuid.uuid4()),
        "patient_id": patient_id,
        "timestamp": datetime.now().isoformat(),
        "vitals": {
            "heart_rate": heart_rate,
            "systolic_bp": systolic_bp,
            "diastolic_bp": diastolic_bp,
            "temperature": temp,
            "respiratory_rate": resp_rate,
            "oxygen_saturation": spo2,
        },
        "is_critical": critical,
        "source": "bedside_monitor",
        "ward": random.choice(["ICU", "General", "Cardiac", "Neuro", "Oncology"]),
    }


# ── Writers ───────────────────────────────────────────────────────────────────

def write_csv(records: list[dict], path: str, exclude_keys: list[str] = None):
    """Write records to CSV, optionally excluding some keys."""
    if not records:
        return
    exclude_keys = exclude_keys or []
    keys = [k for k in records[0].keys() if k not in exclude_keys]
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=keys)
        writer.writeheader()
        for r in records:
            writer.writerow({k: r[k] for k in keys})
    logger.info(f"Wrote {len(records)} records → {path}")


def write_parquet(records: list[dict], path: str):
    """Write records to Parquet using pandas."""
    try:
        import pandas as pd
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        df = pd.DataFrame(records)
        df.to_parquet(path, index=False)
        logger.info(f"Wrote {len(records)} records → {path} (Parquet)")
    except ImportError:
        logger.warning("pandas/pyarrow not available, falling back to CSV")
        write_csv(records, path.replace(".parquet", ".csv"))


# ── Main ──────────────────────────────────────────────────────────────────────

def generate_batch_files(n_patients: int, output_dir: str):
    """Generate batch CSV/Parquet files simulating MIMIC-IV export."""
    logger.info(f"Generating {n_patients} synthetic patients...")
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Patients
    patients = generate_patient_batch(n_patients)
    write_csv(patients, str(output_dir / "patients.csv"), exclude_keys=["fhir_resource"])
    write_parquet(patients, str(output_dir / "patients.parquet"))

    # Save FHIR resources separately
    fhir_dir = output_dir / "fhir"
    fhir_dir.mkdir(exist_ok=True)
    batch_fhir = [json.loads(p["fhir_resource"]) for p in patients[:100]]  # sample
    with open(fhir_dir / "patients_bundle.json", "w") as f:
        json.dump({"resourceType": "Bundle", "type": "collection", "entry": batch_fhir}, f, indent=2)

    # Admissions
    admissions = generate_admissions(patients)
    write_csv(admissions, str(output_dir / "admissions.csv"))
    write_parquet(admissions, str(output_dir / "admissions.parquet"))

    # Vitals (historical)
    logger.info("Generating historical vitals...")
    vitals = []
    sample_patients = random.sample(patients, min(200, len(patients)))
    for p in sample_patients:
        n_readings = random.randint(5, 30)
        for i in range(n_readings):
            v = generate_vital_event(p["patient_id"], is_critical=p["icu_flag"])
            v["timestamp"] = (datetime.now() - timedelta(hours=random.randint(0, 720))).isoformat()
            vitals.append({
                "patient_id": v["patient_id"],
                "heart_rate": v["vitals"]["heart_rate"],
                "systolic_bp": v["vitals"]["systolic_bp"],
                "diastolic_bp": v["vitals"]["diastolic_bp"],
                "temperature": v["vitals"]["temperature"],
                "respiratory_rate": v["vitals"]["respiratory_rate"],
                "oxygen_saturation": v["vitals"]["oxygen_saturation"],
                "is_critical": v["is_critical"],
                "ward": v["ward"],
                "measured_at": v["timestamp"],
            })
    write_csv(vitals, str(output_dir / "vitals.csv"))

    # Summary
    logger.info(
        f"\n{'='*50}\n"
        f"Generated:\n"
        f"  Patients:   {len(patients):,}\n"
        f"  Admissions: {len(admissions):,}\n"
        f"  Vitals:     {len(vitals):,}\n"
        f"  Output:     {output_dir.absolute()}\n"
        f"{'='*50}"
    )


def stream_to_stdout(interval: float, n_patients: int = 50):
    """Stream vital events to stdout (for Kafka producer testing)."""
    patients = [str(uuid.uuid4()) for _ in range(n_patients)]
    # 15% are marked ICU / high-risk
    icu_patients = set(random.sample(patients, max(1, int(n_patients * 0.15))))
    logger.info(f"Streaming vitals for {n_patients} patients every {interval}s... Ctrl+C to stop")
    try:
        while True:
            patient_id = random.choice(patients)
            event = generate_vital_event(patient_id, is_critical=patient_id in icu_patients)
            print(json.dumps(event), flush=True)
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("Stream stopped.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Healthcare synthetic data generator")
    parser.add_argument("--mode", choices=["batch", "stream"], default="batch")
    parser.add_argument("--patients", type=int, default=1000, help="Number of patients")
    parser.add_argument("--output", default="data/raw", help="Output directory for batch mode")
    parser.add_argument("--interval", type=float, default=1.0, help="Stream interval (seconds)")
    args = parser.parse_args()

    if args.mode == "batch":
        generate_batch_files(args.patients, args.output)
    else:
        stream_to_stdout(args.interval, args.patients)
