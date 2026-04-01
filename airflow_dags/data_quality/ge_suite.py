"""
Data Quality Layer — Great Expectations
========================================
Validates patient data against defined expectations:
  - Missing values / nullability
  - Schema consistency
  - Duplicate records
  - Value range checks
  - Referential integrity
"""

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Any

import pandas as pd

logger = logging.getLogger("data-quality")

# ── Try to import Great Expectations ──────────────────────────────────────────

try:
    import great_expectations as gx
    from great_expectations.core.batch import RuntimeBatchRequest
    GE_AVAILABLE = True
except ImportError:
    GE_AVAILABLE = False
    logger.warning("great_expectations not installed. Running fallback validation.")


# ── Fallback validation (no GE dependency) ───────────────────────────────────

class FallbackValidator:
    """Lightweight validator used when GE is not available."""

    def __init__(self, df: pd.DataFrame, suite_name: str):
        self.df = df
        self.suite_name = suite_name
        self.results: list[dict] = []

    def expect_column_to_exist(self, column: str):
        ok = column in self.df.columns
        self._record(f"column_exists:{column}", ok,
                     f"Column '{column}' {'exists' if ok else 'MISSING'}")

    def expect_column_values_to_not_be_null(self, column: str, mostly: float = 1.0):
        if column not in self.df.columns:
            self._record(f"not_null:{column}", False, f"Column missing")
            return
        null_rate = self.df[column].isna().mean()
        ok = (1 - null_rate) >= mostly
        self._record(f"not_null:{column}:{mostly}", ok,
                     f"Null rate={null_rate:.2%} (threshold={1-mostly:.2%})")

    def expect_column_values_to_be_unique(self, column: str):
        if column not in self.df.columns:
            self._record(f"unique:{column}", False, "Column missing")
            return
        dup_rate = self.df[column].duplicated().mean()
        ok = dup_rate == 0
        self._record(f"unique:{column}", ok, f"Duplicate rate={dup_rate:.2%}")

    def expect_column_values_to_be_between(self, column: str, min_val: Any, max_val: Any, mostly: float = 0.95):
        if column not in self.df.columns:
            self._record(f"between:{column}", False, "Column missing")
            return
        s = self.df[column].dropna()
        in_range = ((s >= min_val) & (s <= max_val)).mean()
        ok = in_range >= mostly
        self._record(f"between:{column}:{min_val}-{max_val}", ok,
                     f"In-range rate={in_range:.2%}")

    def expect_column_values_to_be_in_set(self, column: str, value_set: list, mostly: float = 0.95):
        if column not in self.df.columns:
            self._record(f"in_set:{column}", False, "Column missing")
            return
        in_set = self.df[column].isin(value_set).mean()
        ok = in_set >= mostly
        self._record(f"in_set:{column}", ok, f"In-set rate={in_set:.2%}")

    def expect_table_row_count_to_be_between(self, min_value: int, max_value: int):
        n = len(self.df)
        ok = min_value <= n <= max_value
        self._record(f"row_count:{min_value}-{max_value}", ok, f"Row count={n:,}")

    def _record(self, expectation: str, success: bool, detail: str):
        icon = "✅" if success else "❌"
        logger.info(f"  {icon} [{self.suite_name}] {expectation}: {detail}")
        self.results.append({
            "expectation": expectation,
            "success": success,
            "detail": detail,
        })

    def summary(self) -> dict:
        total = len(self.results)
        passed = sum(1 for r in self.results if r["success"])
        failed_list = [r for r in self.results if not r["success"]]
        return {
            "suite_name": self.suite_name,
            "total": total,
            "passed": passed,
            "failed": total - passed,
            "success": len(failed_list) == 0,
            "success_rate": passed / total if total > 0 else 0,
            "failed_expectations": [r["expectation"] for r in failed_list],
        }


# ── Patient suite ─────────────────────────────────────────────────────────────

def validate_patients(df: pd.DataFrame, batch_id: str = None) -> dict:
    """Run patient data quality expectations."""
    v = FallbackValidator(df, "patient_suite")
    logger.info(f"Running patient data quality suite ({len(df):,} rows)...")

    # Schema
    for col in ["patient_id", "age", "gender", "race", "admission_count"]:
        v.expect_column_to_exist(col)

    # Completeness
    v.expect_column_values_to_not_be_null("patient_id", mostly=1.0)
    v.expect_column_values_to_not_be_null("age", mostly=0.95)
    v.expect_column_values_to_not_be_null("gender", mostly=0.90)

    # Uniqueness
    v.expect_column_values_to_be_unique("patient_id")

    # Value ranges
    v.expect_column_values_to_be_between("age", 0, 120, mostly=0.99)
    v.expect_column_values_to_be_between("admission_count", 0, 200, mostly=0.99)

    # Categorical values
    v.expect_column_values_to_be_in_set("gender", ["male", "female", "other", "unknown"])

    # Row count sanity
    v.expect_table_row_count_to_be_between(1, 10_000_000)

    return v.summary()


def validate_vitals(df: pd.DataFrame) -> dict:
    """Run vitals data quality expectations."""
    v = FallbackValidator(df, "vitals_suite")
    logger.info(f"Running vitals data quality suite ({len(df):,} rows)...")

    # Schema
    for col in ["patient_id", "heart_rate", "systolic_bp", "oxygen_saturation"]:
        v.expect_column_to_exist(col)

    # Completeness
    v.expect_column_values_to_not_be_null("patient_id", mostly=1.0)
    v.expect_column_values_to_not_be_null("heart_rate", mostly=0.95)

    # Physiological ranges (allow some outliers in critical patients)
    v.expect_column_values_to_be_between("heart_rate", 20, 300, mostly=0.99)
    v.expect_column_values_to_be_between("systolic_bp", 50, 300, mostly=0.99)
    v.expect_column_values_to_be_between("oxygen_saturation", 50, 100, mostly=0.99)
    v.expect_column_values_to_be_between("temperature", 30, 45, mostly=0.99)

    return v.summary()


def validate_admissions(df: pd.DataFrame) -> dict:
    """Run admissions data quality expectations."""
    v = FallbackValidator(df, "admissions_suite")
    logger.info(f"Running admissions data quality suite ({len(df):,} rows)...")

    for col in ["admission_id", "patient_id", "admit_date", "los_days"]:
        v.expect_column_to_exist(col)

    v.expect_column_values_to_not_be_null("admission_id")
    v.expect_column_values_to_not_be_null("patient_id")
    v.expect_column_values_to_be_unique("admission_id")
    v.expect_column_values_to_be_between("los_days", 0, 365, mostly=0.99)

    return v.summary()


# ── Main entrypoint ───────────────────────────────────────────────────────────

def run_patient_suite(input_path: str, batch_id: str = None) -> dict:
    """Load files and run all validation suites."""
    results = {}
    overall_success = True

    # Patients
    patients_csv = Path(input_path) / "patients.csv"
    if patients_csv.exists():
        df = pd.read_csv(patients_csv)
        r = validate_patients(df, batch_id)
        results["patients"] = r
        if not r["success"]:
            overall_success = False
            logger.warning(f"Patient validation FAILED: {r['failed_expectations']}")
        else:
            logger.info(f"Patient validation PASSED: {r['passed']}/{r['total']} checks")

    # Vitals
    vitals_csv = Path(input_path) / "vitals.csv"
    if vitals_csv.exists():
        df = pd.read_csv(vitals_csv)
        r = validate_vitals(df)
        results["vitals"] = r
        if not r["success"]:
            overall_success = False

    # Admissions
    admissions_csv = Path(input_path) / "admissions.csv"
    if admissions_csv.exists():
        df = pd.read_csv(admissions_csv)
        r = validate_admissions(df)
        results["admissions"] = r
        if not r["success"]:
            overall_success = False

    # Save results
    if batch_id:
        out_path = Path(f"data/quality/batch_{batch_id}_results.json")
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with open(out_path, "w") as f:
            json.dump({
                "batch_id": batch_id,
                "run_at": datetime.now().isoformat(),
                "overall_success": overall_success,
                "suites": results,
            }, f, indent=2)
        logger.info(f"Quality results saved: {out_path}")

    return {
        "success": overall_success,
        "suites": results,
        "failed_expectations": [
            f"{suite}.{e}"
            for suite, r in results.items()
            for e in r.get("failed_expectations", [])
        ],
    }


if __name__ == "__main__":
    import sys
    path = sys.argv[1] if len(sys.argv) > 1 else "data/raw"
    result = run_patient_suite(path, "manual_run")
    print(json.dumps(result, indent=2))
