"""
Alerts Router
=============
Real-time alert management endpoints.
"""

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from api.models.database import get_db
from api.routers.auth import require_doctor_or_admin, AppUser

router = APIRouter()


@router.get("/", summary="List active alerts")
async def list_alerts(
    severity: str = Query(None, description="Filter: LOW/MEDIUM/HIGH/CRITICAL"),
    unacked_only: bool = Query(True),
    limit: int = Query(50, ge=1, le=200),
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Get list of patient alerts, newest first."""
    filters = []
    params = {"lim": limit}

    if severity:
        filters.append("severity = :severity")
        params["severity"] = severity.upper()
    if unacked_only:
        filters.append("is_acknowledged = FALSE")

    where = ("WHERE " + " AND ".join(filters)) if filters else ""

    result = await db.execute(text(f"""
        SELECT alert_id::text, patient_id, alert_type, severity,
               message, is_acknowledged, created_at::text
        FROM processed.alerts
        {where}
        ORDER BY created_at DESC
        LIMIT :lim
    """), params)
    rows = result.mappings().all()
    return {"alerts": [dict(r) for r in rows], "count": len(rows)}


@router.post("/{alert_id}/acknowledge", summary="Acknowledge an alert")
async def acknowledge_alert(
    alert_id: str,
    db: AsyncSession = Depends(get_db),
    current_user: AppUser = Depends(require_doctor_or_admin),
):
    """Mark an alert as acknowledged."""
    result = await db.execute(text("""
        UPDATE processed.alerts
        SET is_acknowledged = TRUE,
            acknowledged_by = :user,
            resolved_at = NOW()
        WHERE alert_id = :aid::uuid
        RETURNING alert_id::text
    """), {"aid": alert_id, "user": current_user.username})
    row = result.fetchone()
    await db.commit()
    if not row:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Alert not found")
    return {"status": "acknowledged", "alert_id": alert_id}


@router.get("/stats", summary="Alert statistics")
async def get_alert_stats(
    db: AsyncSession = Depends(get_db),
    _: AppUser = Depends(require_doctor_or_admin),
):
    """Count alerts by type and severity in last 24h."""
    result = await db.execute(text("""
        SELECT
            alert_type,
            severity,
            COUNT(*) AS total,
            SUM(is_acknowledged::int) AS acknowledged,
            COUNT(*) - SUM(is_acknowledged::int) AS pending
        FROM processed.alerts
        WHERE created_at > NOW() - INTERVAL '24 hours'
        GROUP BY alert_type, severity
        ORDER BY total DESC
    """))
    rows = result.mappings().all()
    return {"last_24h": [dict(r) for r in rows]}
