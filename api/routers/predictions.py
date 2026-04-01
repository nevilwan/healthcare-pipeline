"""
Predictions Router
==================
ML inference endpoints for patient readmission risk.
"""

from typing import Optional
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.database import get_db
from api.routers.auth import require_doctor_or_admin, AppUser

router = APIRouter()


class PredictRequest(BaseModel):
    patient_id: str
    age: Optional[int] = None
    gender: Optional[str] = None
    primary_condition: Optional[str] = None
    admission_count: Optional[int] = 0
    icu_flag: Optional[bool] = False
    avg_los: Optional[float] = 0.0
    icu_stays: Optional[int] = 0


@router.post("/readmission", summary="Predict readmission risk")
async def predict_readmission(
    request: PredictRequest,
    db: AsyncSession = Depends(get_db),
    current_user: AppUser = Depends(require_doctor_or_admin),
):
    """Run ML model to predict 30-day readmission risk."""
    import sys, os
    sys.path.insert(0, "/app")

    try:
        from ml.train import predict_readmission, load_model
        predictions = predict_readmission(request.model_dump())
        prediction = predictions[0]

        # Save to DB
        await db.execute(text("""
            INSERT INTO processed.ml_predictions
                (patient_id, model_version, readmission_risk, risk_factors, is_alert)
            VALUES (:pid, :mv, :risk, :factors::jsonb, :alert)
        """), {
            "pid": prediction["patient_id"],
            "mv": prediction["model_version"],
            "risk": prediction["readmission_risk"],
            "factors": '{"source": "api_request"}',
            "alert": prediction["is_alert"],
        })
        await db.commit()

        # Trigger alert if high risk
        if prediction["is_alert"]:
            await db.execute(text("""
                INSERT INTO processed.alerts
                    (patient_id, alert_type, severity, message)
                VALUES (:pid, 'HIGH_READMISSION_RISK', 'HIGH',
                        'ML model predicted high readmission risk: ' || :risk::text)
            """), {"pid": prediction["patient_id"], "risk": prediction["readmission_risk"]})
            await db.commit()

        return prediction

    except FileNotFoundError:
        raise HTTPException(
            status_code=503,
            detail="ML model not trained yet. Run POST /predictions/train first."
        )


@router.post("/train", summary="Trigger model retraining (admin only)")
async def trigger_training(
    current_user: AppUser = Depends(require_doctor_or_admin),
):
    """Trigger ML model training (runs synchronously for simplicity)."""
    if current_user.role != "admin":
        raise HTTPException(status_code=403, detail="Admin only")
    try:
        import sys
        sys.path.insert(0, "/app")
        from ml.train import train_readmission_model
        metrics = train_readmission_model()
        return {"status": "success", "metrics": metrics}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/history/{patient_id}", summary="Get prediction history for patient")
async def get_prediction_history(
    patient_id: str,
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    result = await db.execute(text("""
        SELECT prediction_id::text, patient_id, model_version,
               readmission_risk, is_alert, predicted_at::text
        FROM processed.ml_predictions
        WHERE patient_id = :pid
        ORDER BY predicted_at DESC
        LIMIT 20
    """), {"pid": patient_id})
    rows = result.mappings().all()
    return {"patient_id": patient_id, "predictions": [dict(r) for r in rows]}
