"""
Unit Tests: Data Quality Suite
================================
Tests for Great Expectations validation logic.
"""

import sys
import pytest
import pandas as pd
import numpy as np
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from airflow_dags.data_quality.ge_suite import (
    FallbackValidator,
    validate_patients,
    validate_vitals,
    validate_admissions,
)


class TestFallbackValidator:

    def setup_method(self):
        self.df = pd.DataFrame({
            "id": [1, 2, 3],
            "name": ["Alice", "Bob", None],
            "age": [25, 150, 40],
            "category": ["A", "B", "C"],
        })
        self.v = FallbackValidator(self.df, "test_suite")

    def test_column_exists_pass(self):
        self.v.expect_column_to_exist("id")
        assert self.v.results[-1]["success"] is True

    def test_column_exists_fail(self):
        self.v.expect_column_to_exist("nonexistent_col")
        assert self.v.results[-1]["success"] is False

    def test_not_null_pass(self):
        self.v.expect_column_values_to_not_be_null("id", mostly=1.0)
        assert self.v.results[-1]["success"] is True

    def test_not_null_fail(self):
        self.v.expect_column_values_to_not_be_null("name", mostly=1.0)
        assert self.v.results[-1]["success"] is False

    def test_not_null_with_mostly(self):
        # name has 2/3 non-null — should pass at mostly=0.5
        self.v.expect_column_values_to_not_be_null("name", mostly=0.5)
        assert self.v.results[-1]["success"] is True

    def test_unique_pass(self):
        self.v.expect_column_values_to_be_unique("id")
        assert self.v.results[-1]["success"] is True

    def test_unique_fail(self):
        df_dup = pd.DataFrame({"col": [1, 1, 2]})
        v = FallbackValidator(df_dup, "dup_test")
        v.expect_column_values_to_be_unique("col")
        assert v.results[-1]["success"] is False

    def test_between_pass(self):
        self.v.expect_column_values_to_be_between("age", 0, 200, mostly=1.0)
        assert self.v.results[-1]["success"] is True

    def test_between_fail(self):
        self.v.expect_column_values_to_be_between("age", 0, 120, mostly=1.0)
        # Age 150 is out of range
        assert self.v.results[-1]["success"] is False

    def test_in_set_pass(self):
        self.v.expect_column_values_to_be_in_set("category", ["A", "B", "C", "D"])
        assert self.v.results[-1]["success"] is True

    def test_in_set_fail(self):
        self.v.expect_column_values_to_be_in_set("category", ["X", "Y"])
        assert self.v.results[-1]["success"] is False

    def test_row_count_pass(self):
        self.v.expect_table_row_count_to_be_between(1, 100)
        assert self.v.results[-1]["success"] is True

    def test_row_count_fail(self):
        self.v.expect_table_row_count_to_be_between(10, 100)
        assert self.v.results[-1]["success"] is False

    def test_summary_success_rate(self):
        self.v.expect_column_to_exist("id")       # pass
        self.v.expect_column_to_exist("missing")  # fail
        summary = self.v.summary()
        assert summary["total"] == 2
        assert summary["passed"] == 1
        assert summary["failed"] == 1
        assert summary["success"] is False

    def test_summary_all_pass(self):
        self.v.expect_column_to_exist("id")
        self.v.expect_column_to_exist("name")
        summary = self.v.summary()
        assert summary["success"] is True


class TestPatientValidation:

    def get_valid_patients(self, n=50):
        return pd.DataFrame({
            "patient_id": [f"pt-{i:04d}" for i in range(n)],
            "age": np.random.randint(1, 90, n),
            "gender": np.random.choice(["male", "female", "other"], n),
            "race": ["White"] * n,
            "admission_count": np.random.randint(0, 10, n),
        })

    def test_valid_patients_pass(self):
        df = self.get_valid_patients(100)
        result = validate_patients(df)
        assert result["success"] is True

    def test_missing_patient_id_fails(self):
        df = self.get_valid_patients(50)
        df.loc[0, "patient_id"] = None
        result = validate_patients(df)
        assert result["success"] is False
        assert any("not_null:patient_id" in e for e in result["failed_expectations"])

    def test_duplicate_patient_id_fails(self):
        df = self.get_valid_patients(50)
        df.loc[1, "patient_id"] = df.loc[0, "patient_id"]  # Duplicate
        result = validate_patients(df)
        assert result["success"] is False

    def test_invalid_gender_fails(self):
        df = self.get_valid_patients(50)
        df["gender"] = "INVALID_GENDER"
        result = validate_patients(df)
        assert result["success"] is False

    def test_age_out_of_range_fails(self):
        df = self.get_valid_patients(50)
        df.loc[5, "age"] = 999  # Impossible age
        result = validate_patients(df)
        assert result["success"] is False

    def test_result_has_required_keys(self):
        df = self.get_valid_patients(20)
        result = validate_patients(df)
        for key in ["suite_name", "total", "passed", "failed", "success"]:
            assert key in result


class TestVitalsValidation:

    def get_valid_vitals(self, n=50):
        return pd.DataFrame({
            "patient_id": [f"pt-{i:04d}" for i in range(n)],
            "heart_rate": np.random.uniform(60, 100, n),
            "systolic_bp": np.random.uniform(100, 140, n),
            "diastolic_bp": np.random.uniform(60, 90, n),
            "temperature": np.random.uniform(36.5, 37.5, n),
            "respiratory_rate": np.random.uniform(12, 18, n),
            "oxygen_saturation": np.random.uniform(95, 100, n),
        })

    def test_valid_vitals_pass(self):
        df = self.get_valid_vitals(100)
        result = validate_vitals(df)
        assert result["success"] is True

    def test_extreme_heart_rate_fails(self):
        df = self.get_valid_vitals(50)
        df["heart_rate"] = 500  # Impossible
        result = validate_vitals(df)
        assert result["success"] is False

    def test_spo2_over_100_fails(self):
        df = self.get_valid_vitals(50)
        df["oxygen_saturation"] = 110  # Impossible
        result = validate_vitals(df)
        assert result["success"] is False
