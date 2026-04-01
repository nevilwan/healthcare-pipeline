"""
Shared pytest fixtures for the Healthcare Pipeline test suite.
"""

import os
import sys
import pytest
import pandas as pd
import numpy as np
from pathlib import Path

# Ensure root is on the path for all tests
sys.path.insert(0, str(Path(__file__).parent.parent))


@pytest.fixture(scope="session")
def sample_patients():
    """Session-scoped fixture: 100 synthetic patients."""
    from scripts.generate_data import generate_patient_batch
    return generate_patient_batch(100)


@pytest.fixture(scope="session")
def sample_patient_df():
    """Session-scoped fixture: Patient DataFrame."""
    return pd.DataFrame({
        "patient_id": [f"pt-{i:04d}" for i in range(100)],
        "age": np.random.randint(1, 95, 100),
        "gender": np.random.choice(["male", "female", "other"], 100),
        "race": np.random.choice(["White", "Black or African American", "Asian"], 100),
        "ethnicity": np.random.choice(["Non-Hispanic", "Hispanic or Latino"], 100),
        "primary_condition": np.random.choice(["I10", "E11.9", "J18.9", None], 100),
        "icd_codes": np.random.choice(["I10", "E11.9|I10", "J18.9", ""], 100),
        "admission_count": np.random.randint(0, 15, 100),
        "icu_flag": np.random.choice([True, False], 100, p=[0.15, 0.85]),
        "readmission_count": np.random.randint(0, 5, 100),
        "avg_los": np.random.uniform(1, 20, 100),
        "icu_stays": np.random.randint(0, 5, 100),
        "created_at": ["2024-01-01"] * 100,
    })


@pytest.fixture
def vital_event_factory():
    """Factory fixture for generating vital sign events."""
    from scripts.generate_data import generate_vital_event
    def factory(patient_id="test-patient", is_critical=False):
        return generate_vital_event(patient_id, is_critical)
    return factory
