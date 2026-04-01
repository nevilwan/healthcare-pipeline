"""
ML Model: Patient Readmission Risk
====================================
Trains a gradient-boosted classifier to predict
30-day hospital readmission risk.

Features:
  - Age, gender (encoded), primary condition ICD code
  - Admission count, average LOS, ICU history
  - Vital signs statistics

Output:
  - Trained model saved to ml/models/
  - Feature importance report
  - Performance metrics (AUC, precision, recall)
"""

import json
import logging
import os
import pickle
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.metrics import (
    classification_report,
    confusion_matrix,
    roc_auc_score,
)
from sklearn.model_selection import cross_val_score, train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import LabelEncoder, StandardScaler

logger = logging.getLogger("ml-training")

MODEL_DIR = Path(os.getenv("MODEL_DIR", "ml/models"))
MODEL_DIR.mkdir(parents=True, exist_ok=True)
MODEL_PATH = MODEL_DIR / "readmission_model.pkl"
METRICS_PATH = MODEL_DIR / "model_metrics.json"
FEATURE_IMPORTANCE_PATH = MODEL_DIR / "feature_importance.json"
MODEL_VERSION = datetime.now().strftime("%Y%m%d_%H%M")


# ── Feature engineering for ML ────────────────────────────────────────────────

HIGH_RISK_ICDS = {"J44.1", "I25.10", "N18.3", "J18.9", "I10"}
GENDER_MAP = {"male": 0, "female": 1, "other": 2, "unknown": 2}

def prepare_features(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series]:
    """
    Build feature matrix and target vector from patient + admission data.

    Target: readmission within 30 days (binary).
    """
    df = df.copy()

    # ── Fill nulls ──
    df["age"] = df["age"].fillna(df["age"].median())
    df["admission_count"] = df["admission_count"].fillna(0)
    df["avg_los"] = df.get("avg_los", pd.Series(0, index=df.index)).fillna(0)
    df["icu_stays"] = df.get("icu_stays", pd.Series(0, index=df.index)).fillna(0)

    # ── Encode gender ──
    df["gender_enc"] = df["gender"].str.lower().map(GENDER_MAP).fillna(2)

    # ── ICD risk flag ──
    df["high_risk_condition"] = df["primary_condition"].isin(HIGH_RISK_ICDS).astype(int)

    # ── Condition count ──
    df["condition_count"] = df["icd_codes"].apply(
        lambda x: len(str(x).split("|")) if pd.notna(x) else 0
    )

    # ── Age groups encoded ──
    df["age_group_enc"] = pd.cut(
        df["age"],
        bins=[0, 18, 40, 65, 120],
        labels=[0, 1, 2, 3],
        right=False
    ).astype(float).fillna(0)

    # ── ICU flag ──
    df["icu_flag_enc"] = df["icu_flag"].astype(int)

    # ── Target: readmission (simulated from admission_count > 1 && has readmissions) ──
    # In production, this comes from actual readmission records
    if "readmission_count" in df.columns:
        y = (df["readmission_count"] > 0).astype(int)
    else:
        # Simulate target — patients with high admission count + risk conditions
        y = (
            (df["admission_count"] > 3) |
            (df["high_risk_condition"] == 1 and df["age"] > 60)
        ).astype(int)
        # Add some noise
        noise_idx = np.random.choice(len(y), size=int(len(y) * 0.05), replace=False)
        y.iloc[noise_idx] = 1 - y.iloc[noise_idx]

    features = [
        "age", "gender_enc", "high_risk_condition", "condition_count",
        "age_group_enc", "icu_flag_enc", "admission_count",
        "avg_los", "icu_stays"
    ]
    # Keep only available features
    available = [f for f in features if f in df.columns]
    X = df[available].fillna(0)

    return X, y, available


# ── Training ──────────────────────────────────────────────────────────────────

def train_readmission_model(data_path: str = None) -> dict:
    """Train and save readmission risk model."""
    logger.info("Starting readmission model training...")

    # ── Load data ──
    if data_path and Path(data_path).exists():
        df = pd.read_csv(data_path)
    else:
        # Generate synthetic training data if no file provided
        logger.info("No data file provided, generating synthetic training data...")
        import sys
        sys.path.insert(0, str(Path(__file__).parent.parent))
        from scripts.generate_data import generate_patient_batch, generate_admissions
        patients = generate_patient_batch(2000)
        admissions = generate_admissions(patients)
        df = pd.DataFrame(patients)

        # Merge admission stats
        adm_df = pd.DataFrame(admissions)
        stats = adm_df.groupby("patient_id").agg(
            readmission_count=("readmission_flag", "sum"),
            avg_los=("los_days", "mean"),
            icu_stays=("icu_flag", "sum"),
        ).reset_index()
        df = df.merge(stats, on="patient_id", how="left")

    logger.info(f"Training data: {len(df):,} patients")

    # ── Features ──
    X, y, feature_names = prepare_features(df)
    logger.info(f"Features: {feature_names}")
    logger.info(f"Class balance: {y.value_counts().to_dict()}")

    # ── Split ──
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    # ── Pipeline ──
    pipeline = Pipeline([
        ("scaler", StandardScaler()),
        ("model", GradientBoostingClassifier(
            n_estimators=100,
            max_depth=4,
            learning_rate=0.1,
            subsample=0.8,
            random_state=42,
        )),
    ])

    # ── Train ──
    pipeline.fit(X_train, y_train)
    logger.info("Model training complete")

    # ── Evaluate ──
    y_pred = pipeline.predict(X_test)
    y_proba = pipeline.predict_proba(X_test)[:, 1]

    auc = roc_auc_score(y_test, y_proba)
    report = classification_report(y_test, y_pred, output_dict=True)
    cv_scores = cross_val_score(pipeline, X, y, cv=5, scoring="roc_auc")

    metrics = {
        "model_version": MODEL_VERSION,
        "trained_at": datetime.now().isoformat(),
        "training_samples": int(len(X_train)),
        "test_samples": int(len(X_test)),
        "auc_roc": round(float(auc), 4),
        "cv_auc_mean": round(float(cv_scores.mean()), 4),
        "cv_auc_std": round(float(cv_scores.std()), 4),
        "precision": round(float(report["1"]["precision"]), 4),
        "recall": round(float(report["1"]["recall"]), 4),
        "f1_score": round(float(report["1"]["f1-score"]), 4),
        "features": feature_names,
    }

    # ── Feature importance ──
    raw_model = pipeline.named_steps["model"]
    importance = dict(zip(feature_names, raw_model.feature_importances_.tolist()))
    importance_sorted = dict(sorted(importance.items(), key=lambda x: x[1], reverse=True))

    # ── Save ──
    with open(MODEL_PATH, "wb") as f:
        pickle.dump({"pipeline": pipeline, "features": feature_names, "version": MODEL_VERSION}, f)

    with open(METRICS_PATH, "w") as f:
        json.dump(metrics, f, indent=2)

    with open(FEATURE_IMPORTANCE_PATH, "w") as f:
        json.dump(importance_sorted, f, indent=2)

    logger.info(
        f"Model saved → {MODEL_PATH}\n"
        f"  AUC-ROC: {auc:.4f}\n"
        f"  CV AUC:  {cv_scores.mean():.4f} ± {cv_scores.std():.4f}\n"
        f"  Top feature: {list(importance_sorted.keys())[0]}"
    )

    return metrics


# ── Inference ─────────────────────────────────────────────────────────────────

def load_model() -> dict:
    """Load saved model from disk."""
    if not MODEL_PATH.exists():
        raise FileNotFoundError(f"Model not found at {MODEL_PATH}. Run train_readmission_model() first.")
    with open(MODEL_PATH, "rb") as f:
        return pickle.load(f)


def predict_readmission(patient_data: dict | list[dict]) -> list[dict]:
    """
    Predict readmission risk for one or multiple patients.

    Args:
        patient_data: dict or list of dicts with patient features

    Returns:
        List of predictions with risk scores and categories
    """
    model_obj = load_model()
    pipeline = model_obj["pipeline"]
    feature_names = model_obj["features"]

    if isinstance(patient_data, dict):
        patient_data = [patient_data]

    df = pd.DataFrame(patient_data)
    # Ensure columns expected by prepare_features are present with defaults
    for col, default in [("gender", "unknown"), ("age", 0), ("admission_count", 0),
                          ("icu_flag", False), ("avg_los", 0.0), ("icu_stays", 0),
                          ("primary_condition", None), ("icd_codes", ""),
                          ("readmission_count", 0)]:
        if col not in df.columns:
            df[col] = default
    X, _, _ = prepare_features(df)

    # Align columns
    for col in feature_names:
        if col not in X.columns:
            X[col] = 0
    X = X[feature_names]

    probas = pipeline.predict_proba(X)[:, 1]

    results = []
    for i, (p, proba) in enumerate(zip(patient_data, probas)):
        risk_category = (
            "CRITICAL" if proba >= 0.75 else
            "HIGH" if proba >= 0.50 else
            "MEDIUM" if proba >= 0.25 else
            "LOW"
        )
        results.append({
            "patient_id": p.get("patient_id", f"patient_{i}"),
            "readmission_risk": round(float(proba), 4),
            "risk_category": risk_category,
            "model_version": model_obj["version"],
            "is_alert": proba >= 0.65,
            "predicted_at": datetime.now().isoformat(),
        })

    return results


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    metrics = train_readmission_model()
    print(json.dumps(metrics, indent=2))
