-- ============================================================
-- Healthcare Pipeline - Database Initialization
-- Creates schemas, tables, roles, and indexes
-- ============================================================

-- Create Airflow database (for Airflow service)
CREATE DATABASE airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO healthcare;

-- ── SCHEMAS ───────────────────────────────────────────────

\c healthcare_db;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS processed;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS audit;

-- ── ROLES & RBAC ──────────────────────────────────────────

-- Application roles
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'app_admin') THEN
    CREATE ROLE app_admin;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'app_doctor') THEN
    CREATE ROLE app_doctor;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'app_readonly') THEN
    CREATE ROLE app_readonly;
  END IF;
END$$;

-- ── RAW LAYER ─────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS raw.patients (
    patient_id      VARCHAR(64) PRIMARY KEY,
    fhir_resource   JSONB NOT NULL,          -- FHIR-compatible JSON
    source_file     VARCHAR(255),
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    batch_id        VARCHAR(64)
);

CREATE TABLE IF NOT EXISTS raw.vitals_stream (
    event_id        UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    patient_id      VARCHAR(64),
    kafka_offset    BIGINT,
    kafka_partition INT,
    event_payload   JSONB NOT NULL,
    received_at     TIMESTAMPTZ DEFAULT NOW()
);

-- ── PROCESSED LAYER ───────────────────────────────────────

CREATE TABLE IF NOT EXISTS processed.patients (
    patient_id          VARCHAR(64) PRIMARY KEY,
    -- Demographics
    birth_date          DATE,
    gender              VARCHAR(10),
    race                VARCHAR(50),
    ethnicity           VARCHAR(50),
    age                 INT,
    age_group           VARCHAR(20),        -- <18, 18-40, 41-65, >65
    -- Clinical
    primary_condition   VARCHAR(100),
    icd_codes           TEXT[],
    -- Computed
    risk_score          FLOAT,              -- ML risk score 0-1
    risk_category       VARCHAR(20),        -- LOW/MEDIUM/HIGH/CRITICAL
    -- Status
    is_icu              BOOLEAN DEFAULT FALSE,
    admission_count     INT DEFAULT 0,
    last_admission      TIMESTAMPTZ,
    -- Metadata
    processed_at        TIMESTAMPTZ DEFAULT NOW(),
    pipeline_version    VARCHAR(20),
    data_quality_score  FLOAT               -- 0-1 quality rating
);

CREATE TABLE IF NOT EXISTS processed.vitals (
    id              BIGSERIAL PRIMARY KEY,
    patient_id      VARCHAR(64),
    heart_rate      FLOAT,
    systolic_bp     FLOAT,
    diastolic_bp    FLOAT,
    temperature     FLOAT,
    respiratory_rate FLOAT,
    oxygen_saturation FLOAT,
    -- Derived
    is_critical     BOOLEAN DEFAULT FALSE,
    alert_triggered BOOLEAN DEFAULT FALSE,
    -- Timestamps
    measured_at     TIMESTAMPTZ,
    ingested_at     TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS processed.admissions (
    admission_id        VARCHAR(64) PRIMARY KEY,
    patient_id          VARCHAR(64),
    admit_date          TIMESTAMPTZ,
    discharge_date      TIMESTAMPTZ,
    los_days            FLOAT,              -- Length of stay
    icu_flag            BOOLEAN DEFAULT FALSE,
    readmission_flag    BOOLEAN DEFAULT FALSE,
    days_since_prev     INT,               -- Days since previous admission
    diagnosis_codes     TEXT[],
    drg_code            VARCHAR(20),
    processed_at        TIMESTAMPTZ DEFAULT NOW()
);

-- ── ANALYTICS LAYER ───────────────────────────────────────

CREATE TABLE IF NOT EXISTS analytics.daily_stats (
    stat_date           DATE PRIMARY KEY,
    total_patients      INT,
    icu_occupancy       INT,
    icu_rate            FLOAT,
    new_admissions      INT,
    discharges          INT,
    readmissions        INT,
    readmission_rate    FLOAT,
    avg_risk_score      FLOAT,
    high_risk_count     INT,
    critical_alerts     INT,
    created_at          TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS analytics.patient_trends (
    id              BIGSERIAL PRIMARY KEY,
    patient_id      VARCHAR(64),
    trend_date      DATE,
    avg_risk_score  FLOAT,
    vital_stability VARCHAR(20),            -- STABLE/DETERIORATING/IMPROVING
    alert_count     INT,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ── ML LAYER ──────────────────────────────────────────────

CREATE TABLE IF NOT EXISTS processed.ml_predictions (
    prediction_id       UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    patient_id          VARCHAR(64),
    model_version       VARCHAR(20),
    readmission_risk    FLOAT,              -- 0-1 probability
    risk_factors        JSONB,              -- Feature contributions
    predicted_at        TIMESTAMPTZ DEFAULT NOW(),
    is_alert            BOOLEAN DEFAULT FALSE
);

-- ── ALERT LAYER ───────────────────────────────────────────

CREATE TABLE IF NOT EXISTS processed.alerts (
    alert_id        UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    patient_id      VARCHAR(64),
    alert_type      VARCHAR(50),            -- VITAL_CRITICAL, HIGH_RISK, READMISSION
    severity        VARCHAR(20),            -- LOW/MEDIUM/HIGH/CRITICAL
    message         TEXT,
    details         JSONB,
    is_acknowledged BOOLEAN DEFAULT FALSE,
    acknowledged_by VARCHAR(64),
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ
);

-- ── AUDIT LAYER ───────────────────────────────────────────

CREATE TABLE IF NOT EXISTS audit.access_log (
    log_id          BIGSERIAL PRIMARY KEY,
    user_id         VARCHAR(64),
    user_role       VARCHAR(20),
    action          VARCHAR(50),            -- READ/CREATE/UPDATE/DELETE
    resource        VARCHAR(100),
    resource_id     VARCHAR(64),
    ip_address      INET,
    user_agent      TEXT,
    status_code     INT,
    duration_ms     INT,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit.data_quality_log (
    log_id          BIGSERIAL PRIMARY KEY,
    batch_id        VARCHAR(64),
    suite_name      VARCHAR(100),
    expectation     VARCHAR(200),
    result          BOOLEAN,
    details         JSONB,
    run_at          TIMESTAMPTZ DEFAULT NOW()
);

-- ── USERS (app-level) ─────────────────────────────────────

CREATE TABLE IF NOT EXISTS processed.app_users (
    user_id         UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    username        VARCHAR(64) UNIQUE NOT NULL,
    email           VARCHAR(255) UNIQUE NOT NULL,
    hashed_password VARCHAR(255) NOT NULL,
    role            VARCHAR(20) NOT NULL DEFAULT 'doctor',   -- admin/doctor
    is_active       BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    last_login      TIMESTAMPTZ
);

-- Default admin user (password: Admin@123)
INSERT INTO processed.app_users (username, email, hashed_password, role)
VALUES (
    'admin',
    'admin@healthcare.com',
    '$2b$12$LQv3c1yqBWVHxkd0LHAkCOYz6TtxMQyCMYKFkDmq5MaG3j7K9XAZO',  -- Admin@123
    'admin'
) ON CONFLICT (username) DO NOTHING;

INSERT INTO processed.app_users (username, email, hashed_password, role)
VALUES (
    'doctor1',
    'doctor1@healthcare.com',
    '$2b$12$LQv3c1yqBWVHxkd0LHAkCOYz6TtxMQyCMYKFkDmq5MaG3j7K9XAZO',  -- Admin@123
    'doctor'
) ON CONFLICT (username) DO NOTHING;

-- ── INDEXES ───────────────────────────────────────────────

CREATE INDEX IF NOT EXISTS idx_vitals_patient_time    ON processed.vitals(patient_id, measured_at DESC);
CREATE INDEX IF NOT EXISTS idx_vitals_critical         ON processed.vitals(is_critical) WHERE is_critical = TRUE;
CREATE INDEX IF NOT EXISTS idx_admissions_patient      ON processed.admissions(patient_id);
CREATE INDEX IF NOT EXISTS idx_admissions_readmit      ON processed.admissions(readmission_flag) WHERE readmission_flag = TRUE;
CREATE INDEX IF NOT EXISTS idx_predictions_patient     ON processed.ml_predictions(patient_id, predicted_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_unacked          ON processed.alerts(is_acknowledged) WHERE is_acknowledged = FALSE;
CREATE INDEX IF NOT EXISTS idx_audit_user_time         ON audit.access_log(user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_patients_risk           ON processed.patients(risk_score DESC);

-- ── PERMISSIONS ───────────────────────────────────────────

GRANT USAGE ON SCHEMA raw, processed, analytics, audit TO app_admin, app_doctor;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA processed TO app_admin;
GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA processed TO app_doctor;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO app_admin, app_doctor;
GRANT INSERT ON audit.access_log TO app_admin, app_doctor;

RAISE NOTICE 'Healthcare database initialized successfully!';
