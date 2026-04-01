"""
Unit Tests: Data Generator
===========================
Tests for synthetic patient data generation.
"""

import json
import sys
import os
import pytest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from scripts.generate_data import (
    generate_patient_batch,
    generate_admissions,
    generate_vital_event,
    make_patient_fhir,
    VITAL_RANGES,
)


class TestPatientGeneration:

    def test_generates_correct_count(self):
        patients = generate_patient_batch(100)
        assert len(patients) == 100

    def test_patient_has_required_fields(self):
        patients = generate_patient_batch(5)
        required = ["patient_id", "age", "gender", "race", "admission_count", "icu_flag", "fhir_resource"]
        for p in patients:
            for field in required:
                assert field in p, f"Missing field: {field}"

    def test_patient_ids_are_unique(self):
        patients = generate_patient_batch(200)
        ids = [p["patient_id"] for p in patients]
        assert len(ids) == len(set(ids)), "Duplicate patient IDs found"

    def test_age_is_in_valid_range(self):
        patients = generate_patient_batch(100)
        for p in patients:
            assert 0 < p["age"] <= 100, f"Invalid age: {p['age']}"

    def test_gender_is_valid(self):
        valid_genders = {"male", "female", "other"}
        patients = generate_patient_batch(50)
        for p in patients:
            assert p["gender"] in valid_genders

    def test_fhir_resource_is_valid_json(self):
        patients = generate_patient_batch(10)
        for p in patients:
            fhir = json.loads(p["fhir_resource"])
            assert fhir["resourceType"] == "Patient"
            assert "id" in fhir
            assert "birthDate" in fhir

    def test_fhir_resource_matches_patient_id(self):
        patients = generate_patient_batch(10)
        for p in patients:
            fhir = json.loads(p["fhir_resource"])
            assert fhir["id"] == p["patient_id"]


class TestAdmissionsGeneration:

    def test_generates_admissions_for_patients(self):
        patients = generate_patient_batch(20)
        admissions = generate_admissions(patients)
        assert len(admissions) > 0

    def test_admission_patient_ids_are_valid(self):
        patients = generate_patient_batch(20)
        patient_ids = {p["patient_id"] for p in patients}
        admissions = generate_admissions(patients)
        for a in admissions:
            assert a["patient_id"] in patient_ids

    def test_admission_has_required_fields(self):
        patients = generate_patient_batch(5)
        admissions = generate_admissions(patients)
        required = ["admission_id", "patient_id", "admit_date", "discharge_date", "los_days"]
        for a in admissions[:5]:
            for f in required:
                assert f in a, f"Missing field: {f}"

    def test_los_is_positive(self):
        patients = generate_patient_batch(10)
        admissions = generate_admissions(patients)
        for a in admissions:
            assert a["los_days"] > 0, f"Non-positive LOS: {a['los_days']}"

    def test_readmission_flag_is_boolean(self):
        patients = generate_patient_batch(10)
        admissions = generate_admissions(patients)
        for a in admissions:
            assert isinstance(a["readmission_flag"], bool)


class TestVitalEventGeneration:

    def test_vital_event_has_all_vitals(self):
        event = generate_vital_event("test-patient-123")
        vitals = event["vitals"]
        expected_keys = [
            "heart_rate", "systolic_bp", "diastolic_bp",
            "temperature", "respiratory_rate", "oxygen_saturation"
        ]
        for key in expected_keys:
            assert key in vitals

    def test_normal_vitals_in_range(self):
        """Non-critical patient's vitals should mostly be in normal range."""
        in_range_count = 0
        total = 100
        for _ in range(total):
            event = generate_vital_event("non-critical-patient", is_critical=False)
            v = event["vitals"]
            hr = v["heart_rate"]
            if VITAL_RANGES["heart_rate"]["min"] <= hr <= VITAL_RANGES["heart_rate"]["max"]:
                in_range_count += 1
        # At least 90% should be in normal range
        assert in_range_count / total >= 0.90

    def test_critical_vitals_trigger_alert(self):
        """Extreme vital values should set is_critical=True."""
        triggered = 0
        for _ in range(50):
            event = generate_vital_event("icu-patient-xxx", is_critical=True)
            if event["is_critical"]:
                triggered += 1
        # With is_critical=True, more events should trigger alerts
        assert triggered > 0, "No critical alerts triggered for ICU patient"

    def test_vital_event_has_valid_structure(self):
        event = generate_vital_event("patient-abc")
        assert "event_id" in event
        assert "patient_id" in event
        assert "timestamp" in event
        assert "is_critical" in event
        assert isinstance(event["is_critical"], bool)

    def test_oxygen_saturation_bounded(self):
        """SpO2 should never exceed 100%."""
        for _ in range(200):
            event = generate_vital_event("test-patient")
            spo2 = event["vitals"]["oxygen_saturation"]
            assert spo2 <= 100.0, f"SpO2 exceeds 100: {spo2}"
            assert spo2 >= 50.0, f"SpO2 impossibly low: {spo2}"


class TestFHIRResource:

    def test_fhir_patient_resource_type(self):
        fhir = make_patient_fhir("pt-001", 45, "female", ["I10"])
        assert fhir["resourceType"] == "Patient"

    def test_fhir_has_identifier(self):
        fhir = make_patient_fhir("pt-002", 30, "male", [])
        assert "identifier" in fhir
        assert len(fhir["identifier"]) > 0

    def test_fhir_conditions_match_input(self):
        icd_codes = ["I10", "E11.9"]
        fhir = make_patient_fhir("pt-003", 60, "male", icd_codes)
        fhir_codes = [c["code"] for c in fhir["conditions"]]
        for code in icd_codes:
            assert code in fhir_codes

    def test_fhir_gender_preserved(self):
        for gender in ["male", "female", "other"]:
            fhir = make_patient_fhir("pt-004", 40, gender, [])
            assert fhir["gender"] == gender
