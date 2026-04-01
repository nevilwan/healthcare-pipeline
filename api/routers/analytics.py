"""
Analytics Router
================
SQL-based analytics endpoints for:
  - Patient trends
  - ICU occupancy
  - Readmission rates
  - Daily statistics
"""

from typing import Optional
from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.database import get_db
from api.routers.auth import require_doctor_or_admin, AppUser

router = APIRouter()


@router.get("/overview", summary="Overall pipeline statistics")
async def get_overview(
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """High-level dashboard KPIs."""
    result = await db.execute(text("""
        SELECT
            COUNT(*)                                        AS total_patients,
            SUM(is_icu::int)                                AS icu_patients,
            ROUND(AVG(risk_score)::numeric, 4)              AS avg_risk_score,
            SUM(CASE WHEN risk_category = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_count,
            SUM(CASE WHEN risk_category = 'HIGH'     THEN 1 ELSE 0 END) AS high_risk_count,
            ROUND(100.0 * SUM(is_icu::int) / NULLIF(COUNT(*), 0), 2) AS icu_rate_pct
        FROM processed.patients
    """))
    row = result.mappings().first()

    alerts_result = await db.execute(text("""
        SELECT COUNT(*) AS unacknowledged_alerts
        FROM processed.alerts
        WHERE is_acknowledged = FALSE
          AND created_at > NOW() - INTERVAL '24 hours'
    """))
    alerts_row = alerts_result.mappings().first()

    return {**dict(row), **dict(alerts_row)}


@router.get("/patient-trends", summary="Patient risk trends over time")
async def get_patient_trends(
    days: int = Query(30, ge=1, le=365),
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Daily patient statistics trend for the last N days."""
    result = await db.execute(text("""
        SELECT
            stat_date::text,
            total_patients,
            icu_occupancy,
            avg_risk_score,
            high_risk_count
        FROM analytics.daily_stats
        WHERE stat_date >= CURRENT_DATE - :days * INTERVAL '1 day'
        ORDER BY stat_date
    """), {"days": days})
    rows = result.mappings().all()
    return {"days": days, "trend": [dict(r) for r in rows]}


@router.get("/icu-occupancy", summary="ICU occupancy analysis")
async def get_icu_occupancy(
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Current ICU occupancy and high-risk breakdown."""
    result = await db.execute(text("""
        SELECT
            COUNT(*) FILTER (WHERE is_icu = TRUE)               AS icu_count,
            COUNT(*) FILTER (WHERE is_icu = FALSE)              AS non_icu_count,
            COUNT(*)                                            AS total,
            ROUND(100.0 * COUNT(*) FILTER (WHERE is_icu = TRUE)
                  / NULLIF(COUNT(*), 0), 2)                     AS icu_percentage,
            ROUND(AVG(risk_score) FILTER (WHERE is_icu = TRUE)::numeric, 4)
                                                                AS icu_avg_risk,
            ROUND(AVG(risk_score) FILTER (WHERE is_icu = FALSE)::numeric, 4)
                                                                AS non_icu_avg_risk
        FROM processed.patients
    """))
    row = result.mappings().first()

    # Ward breakdown from vitals
    ward_result = await db.execute(text("""
        SELECT ward, COUNT(DISTINCT patient_id) AS patient_count,
               COUNT(*) FILTER (WHERE is_critical) AS critical_events
        FROM processed.vitals v
        WHERE measured_at > NOW() - INTERVAL '24 hours'
        GROUP BY ward
        ORDER BY patient_count DESC
    """))
    wards = ward_result.mappings().all()

    return {"summary": dict(row), "wards": [dict(w) for w in wards]}


@router.get("/readmission-rates", summary="Readmission rate analysis")
async def get_readmission_rates(
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """30-day readmission rates by risk category and condition."""
    result = await db.execute(text("""
        SELECT
            p.risk_category,
            COUNT(*) AS total_patients,
            SUM(CASE WHEN a.readmission_flag THEN 1 ELSE 0 END) AS readmissions,
            ROUND(100.0 * SUM(CASE WHEN a.readmission_flag THEN 1 ELSE 0 END)
                  / NULLIF(COUNT(*), 0), 2) AS readmission_rate_pct
        FROM processed.patients p
        LEFT JOIN processed.admissions a ON p.patient_id = a.patient_id
        GROUP BY p.risk_category
        ORDER BY readmission_rate_pct DESC NULLS LAST
    """))
    rows = result.mappings().all()
    return {"readmission_by_risk": [dict(r) for r in rows]}


@router.get("/risk-distribution", summary="Patient risk score distribution")
async def get_risk_distribution(
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Risk category counts and percentages."""
    result = await db.execute(text("""
        SELECT
            risk_category,
            COUNT(*) AS count,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS percentage
        FROM processed.patients
        GROUP BY risk_category
        ORDER BY
            CASE risk_category
                WHEN 'CRITICAL' THEN 1 WHEN 'HIGH' THEN 2
                WHEN 'MEDIUM'   THEN 3 ELSE 4 END
    """))
    rows = result.mappings().all()
    return {"distribution": [dict(r) for r in rows]}
