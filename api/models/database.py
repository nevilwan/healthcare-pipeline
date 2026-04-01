"""
Database layer — SQLAlchemy async ORM models.
"""

import os
from datetime import datetime
from typing import Optional

from sqlalchemy import (
    Boolean, Column, DateTime, Float, Integer,
    String, Text, func, text, ARRAY
)
from sqlalchemy.dialects.postgresql import UUID, JSONB
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

DATABASE_URL = os.getenv(
    "DATABASE_URL",
    "postgresql://healthcare:healthcare123@localhost:5432/healthcare_db"
)
# Convert sync URL to async
ASYNC_DB_URL = DATABASE_URL.replace("postgresql://", "postgresql+asyncpg://")


engine = create_async_engine(
    ASYNC_DB_URL,
    pool_size=5,
    max_overflow=10,
    pool_pre_ping=True,
    echo=False,
)

AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


class Base(DeclarativeBase):
    pass


# ── ORM Models ────────────────────────────────────────────────────────────────

class Patient(Base):
    __tablename__ = "patients"
    __table_args__ = {"schema": "processed"}

    patient_id          = Column(String(64), primary_key=True)
    age                 = Column(Integer)
    age_group           = Column(String(20))
    gender              = Column(String(10))
    race                = Column(String(50))
    ethnicity           = Column(String(50))
    primary_condition   = Column(String(100))
    risk_score          = Column(Float)
    risk_category       = Column(String(20))
    is_icu              = Column(Boolean, default=False)
    admission_count     = Column(Integer, default=0)
    last_admission      = Column(DateTime(timezone=True))
    pipeline_version    = Column(String(20))
    processed_at        = Column(DateTime(timezone=True), server_default=func.now())
    data_quality_score  = Column(Float)


class Vitals(Base):
    __tablename__ = "vitals"
    __table_args__ = {"schema": "processed"}

    id                  = Column(Integer, primary_key=True, autoincrement=True)
    patient_id          = Column(String(64))
    heart_rate          = Column(Float)
    systolic_bp         = Column(Float)
    diastolic_bp        = Column(Float)
    temperature         = Column(Float)
    respiratory_rate    = Column(Float)
    oxygen_saturation   = Column(Float)
    is_critical         = Column(Boolean, default=False)
    alert_triggered     = Column(Boolean, default=False)
    measured_at         = Column(DateTime(timezone=True))
    ingested_at         = Column(DateTime(timezone=True), server_default=func.now())


class Alert(Base):
    __tablename__ = "alerts"
    __table_args__ = {"schema": "processed"}

    alert_id            = Column(UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    patient_id          = Column(String(64))
    alert_type          = Column(String(50))
    severity            = Column(String(20))
    message             = Column(Text)
    details             = Column(JSONB)
    is_acknowledged     = Column(Boolean, default=False)
    acknowledged_by     = Column(String(64))
    created_at          = Column(DateTime(timezone=True), server_default=func.now())
    resolved_at         = Column(DateTime(timezone=True))


class MLPrediction(Base):
    __tablename__ = "ml_predictions"
    __table_args__ = {"schema": "processed"}

    prediction_id       = Column(UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    patient_id          = Column(String(64))
    model_version       = Column(String(20))
    readmission_risk    = Column(Float)
    risk_factors        = Column(JSONB)
    predicted_at        = Column(DateTime(timezone=True), server_default=func.now())
    is_alert            = Column(Boolean, default=False)


class AppUser(Base):
    __tablename__ = "app_users"
    __table_args__ = {"schema": "processed"}

    user_id             = Column(UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()"))
    username            = Column(String(64), unique=True, nullable=False)
    email               = Column(String(255), unique=True, nullable=False)
    hashed_password     = Column(String(255), nullable=False)
    role                = Column(String(20), default="doctor")
    is_active           = Column(Boolean, default=True)
    created_at          = Column(DateTime(timezone=True), server_default=func.now())
    last_login          = Column(DateTime(timezone=True))


class DailyStats(Base):
    __tablename__ = "daily_stats"
    __table_args__ = {"schema": "analytics"}

    stat_date           = Column(DateTime, primary_key=True)
    total_patients      = Column(Integer)
    icu_occupancy       = Column(Integer)
    icu_rate            = Column(Float)
    new_admissions      = Column(Integer)
    discharges          = Column(Integer)
    readmissions        = Column(Integer)
    readmission_rate    = Column(Float)
    avg_risk_score      = Column(Float)
    high_risk_count     = Column(Integer)
    critical_alerts     = Column(Integer)
    created_at          = Column(DateTime(timezone=True), server_default=func.now())


# ── DB init ───────────────────────────────────────────────────────────────────

async def init_db():
    """Test connectivity (tables created by SQL script)."""
    async with engine.begin() as conn:
        await conn.execute(text("SELECT 1"))


async def get_db():
    """FastAPI dependency: yields a database session."""
    async with AsyncSessionLocal() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
