"""
Patients Router
===============
CRUD endpoints for patient data.
Returns FHIR-compatible JSON responses.
"""

from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import select, func, desc, text
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.database import Patient, get_db
from api.routers.auth import require_doctor_or_admin, get_current_user, AppUser

router = APIRouter()


# ── Pydantic schemas ──────────────────────────────────────────────────────────

class PatientResponse(BaseModel):
    patient_id: str
    age: Optional[int]
    age_group: Optional[str]
    gender: Optional[str]
    race: Optional[str]
    primary_condition: Optional[str]
    risk_score: Optional[float]
    risk_category: Optional[str]
    is_icu: Optional[bool]
    admission_count: Optional[int]

    class Config:
        from_attributes = True


class PatientListResponse(BaseModel):
    total: int
    page: int
    page_size: int
    patients: list[PatientResponse]


# ── Routes ────────────────────────────────────────────────────────────────────

@router.get("/", response_model=PatientListResponse, summary="List all patients")
async def list_patients(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    risk_category: Optional[str] = Query(None, description="Filter by risk: LOW/MEDIUM/HIGH/CRITICAL"),
    is_icu: Optional[bool] = Query(None),
    gender: Optional[str] = Query(None),
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Retrieve paginated patient list with optional filters."""
    query = select(Patient)

    if risk_category:
        query = query.where(Patient.risk_category == risk_category.upper())
    if is_icu is not None:
        query = query.where(Patient.is_icu == is_icu)
    if gender:
        query = query.where(Patient.gender == gender.lower())

    # Count total
    count_q = select(func.count()).select_from(query.subquery())
    total = (await db.execute(count_q)).scalar()

    # Paginate
    query = query.order_by(desc(Patient.risk_score)).offset((page - 1) * page_size).limit(page_size)
    result = await db.execute(query)
    patients = result.scalars().all()

    return PatientListResponse(
        total=total,
        page=page,
        page_size=page_size,
        patients=[PatientResponse.model_validate(p) for p in patients],
    )


@router.get("/{patient_id}", response_model=PatientResponse, summary="Get patient by ID")
async def get_patient(
    patient_id: str,
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Get a single patient record."""
    result = await db.execute(select(Patient).where(Patient.patient_id == patient_id))
    patient = result.scalar_one_or_none()
    if not patient:
        raise HTTPException(status_code=404, detail=f"Patient {patient_id} not found")
    return PatientResponse.model_validate(patient)


@router.get("/{patient_id}/vitals", summary="Get patient vital history")
async def get_patient_vitals(
    patient_id: str,
    limit: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Get recent vital signs for a patient."""
    result = await db.execute(
        text("""
            SELECT heart_rate, systolic_bp, diastolic_bp, temperature,
                   respiratory_rate, oxygen_saturation, is_critical, measured_at
            FROM processed.vitals
            WHERE patient_id = :pid
            ORDER BY measured_at DESC
            LIMIT :lim
        """),
        {"pid": patient_id, "lim": limit}
    )
    rows = result.mappings().all()
    return {
        "patient_id": patient_id,
        "vitals": [dict(r) for r in rows],
        "count": len(rows),
    }


@router.get("/{patient_id}/risk-summary", summary="Get patient risk summary")
async def get_patient_risk(
    patient_id: str,
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Return risk summary with latest ML prediction."""
    result = await db.execute(
        text("""
            SELECT p.patient_id, p.risk_score, p.risk_category, p.is_icu,
                   m.readmission_risk, m.model_version, m.predicted_at
            FROM processed.patients p
            LEFT JOIN LATERAL (
                SELECT readmission_risk, model_version, predicted_at
                FROM processed.ml_predictions
                WHERE patient_id = p.patient_id
                ORDER BY predicted_at DESC LIMIT 1
            ) m ON TRUE
            WHERE p.patient_id = :pid
        """),
        {"pid": patient_id}
    )
    row = result.mappings().first()
    if not row:
        raise HTTPException(status_code=404, detail="Patient not found")
    return dict(row)
