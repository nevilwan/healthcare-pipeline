# Healthcare Data Pipeline

> **End-to-end healthcare analytics platform** — batch + streaming ingestion, PySpark ETL, ML risk scoring, real-time alerts, FastAPI backend, and a live Streamlit dashboard. Fully containerised with Docker Compose and optimised to run on a laptop with **8 GB RAM**.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                        DATA SOURCES                                  │
│  CSV/Parquet (MIMIC-IV style)   Kafka Producer (Synthea-like vitals) │
└───────────────┬─────────────────────────────┬───────────────────────┘
                │ Batch                        │ Stream
                ▼                              ▼
┌──────────────────────┐          ┌────────────────────────┐
│   Apache Airflow     │          │   Apache Kafka         │
│   (Orchestration)    │          │   patient_vitals topic │
└──────────┬───────────┘          └────────────┬───────────┘
           │                                   │
           ▼                                   ▼
┌──────────────────────────────────────────────────────────┐
│                   Apache Spark (PySpark)                  │
│   • Data cleaning & deduplication                        │
│   • Schema validation                                    │
│   • Feature engineering (risk score, age groups)         │
│   • Structured Streaming (vitals → PostgreSQL)           │
└─────────────────────────────────┬────────────────────────┘
                                  │
              ┌───────────────────┼──────────────────────┐
              ▼                   ▼                       ▼
   ┌─────────────────┐  ┌──────────────────┐  ┌────────────────────┐
   │  MinIO (S3)     │  │  PostgreSQL       │  │  Data Quality      │
   │  Data Lake      │  │  Data Warehouse   │  │  (Great Expects.)  │
   │  raw/processed  │  │  processed.*      │  │  Suite reports     │
   └─────────────────┘  └────────┬─────────┘  └────────────────────┘
                                 │
              ┌──────────────────┼─────────────────────┐
              ▼                  ▼                      ▼
   ┌──────────────────┐  ┌──────────────┐  ┌──────────────────────┐
   │  ML Layer        │  │  Analytics   │  │  Alert Engine        │
   │  (scikit-learn)  │  │  SQL Views   │  │  Kafka alerts topic  │
   │  Readmission     │  │  Trends/ICU  │  │  + DB log            │
   │  Risk Model      │  │  Readmission │  │                      │
   └──────┬───────────┘  └──────┬───────┘  └──────────┬───────────┘
          │                     │                      │
          └─────────────────────▼──────────────────────┘
                                │
                    ┌───────────▼──────────┐
                    │   FastAPI Backend    │
                    │  /patients           │
                    │  /analytics          │
                    │  /predictions        │
                    │  /alerts             │
                    │  JWT Auth + RBAC     │
                    │  Audit Logging       │
                    └───────────┬──────────┘
                                │
                    ┌───────────▼──────────┐
                    │  Streamlit Dashboard │
                    │  Live Stats & Trends │
                    │  Risk Distribution   │
                    │  Alert Management    │
                    └──────────────────────┘
                                │
            ┌───────────────────▼─────────────────┐
            │     Prometheus + Grafana             │
            │  Request rate, latency, error rate   │
            └──────────────────────────────────────┘
```

---

## Project Structure

```
healthcare-pipeline/
├── airflow_dags/                   # Airflow DAG definitions
│   ├── batch_etl_dag.py            # Daily batch pipeline DAG
│   ├── streaming_monitor_dag.py    # 15-min streaming health check
│   └── data_quality/
│       └── ge_suite.py             # Great Expectations validation
├── api/                            # FastAPI application
│   ├── main.py                     # App factory + middleware
│   ├── routers/
│   │   ├── auth.py                 # JWT login, /me
│   │   ├── patients.py             # Patient CRUD + vitals
│   │   ├── analytics.py            # SQL analytics endpoints
│   │   ├── predictions.py          # ML inference endpoints
│   │   └── alerts.py               # Alert management
│   ├── models/
│   │   └── database.py             # SQLAlchemy ORM models
│   ├── middleware/
│   │   ├── audit.py                # HIPAA-style audit logging
│   │   └── rbac.py                 # RBAC config
│   ├── Dockerfile
│   └── requirements_api.txt
├── dashboard/                      # Streamlit frontend
│   ├── app.py                      # Dashboard pages
│   ├── Dockerfile
│   └── requirements_dashboard.txt
├── kafka_producer/                 # Real-time vitals simulator
│   ├── producer.py                 # Synthea-like Kafka producer
│   └── Dockerfile
├── ml/                             # Machine learning
│   └── train.py                   # GBM readmission risk model
├── monitoring/                     # Observability
│   ├── prometheus/
│   │   └── prometheus.yml
│   └── grafana/
│       ├── datasources/
│       └── dashboards/
├── scripts/                        # Utility scripts
│   ├── generate_data.py            # Synthetic data generator
│   ├── setup_minio.py              # MinIO bucket setup
│   ├── init_db.sql                 # PostgreSQL schema + RBAC
│   ├── start.sh                    # One-click startup
│   └── example_requests.sh         # Sample API calls
├── spark_jobs/                     # PySpark jobs
│   ├── batch_etl.py                # Batch ETL pipeline
│   └── streaming_etl.py            # Kafka → DB streaming
├── tests/
│   ├── unit/
│   │   ├── test_data_generator.py
│   │   ├── test_ml_model.py
│   │   └── test_data_quality.py
│   └── conftest.py
├── data/                           # Local data (git-ignored)
│   ├── raw/                        # Ingested CSV/Parquet
│   ├── processed/                  # ETL output
│   └── quality/                    # GE results
├── docker-compose.yml
├── requirements.txt
├── pyproject.toml
└── README.md
```

---

## System Requirements

| Component | Minimum | Recommended |
|-----------|---------|-------------|
| RAM | 6 GB free | 8 GB free |
| CPU | 4 cores | 6+ cores |
| Disk | 10 GB | 20 GB |
| Docker | 24+ | latest |
| Python | 3.10+ | 3.11 |

> **Low-spec mode** (< 6 GB RAM): Use `--minimal` flag to skip Spark and Airflow.  
> Spark jobs can be run locally with `python spark_jobs/batch_etl.py` instead.

---

## Running Locally — Step-by-Step

### Prerequisites

```bash
# 1. Install Docker Desktop (includes Compose)
#    https://docs.docker.com/get-docker/

# 2. Clone this repo
git clone https://github.com/yourname/healthcare-pipeline.git
cd healthcare-pipeline

# 3. (Optional) Create a Python virtualenv for local dev
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### Option A — One-click start (recommended)

```bash
# Minimal mode: API + Dashboard + Kafka + Postgres + MinIO + Monitoring
# Uses ~4 GB RAM — fits comfortably on an 8 GB laptop
bash scripts/start.sh --minimal

# Full mode: adds Spark cluster + Airflow (needs 6+ GB free)
bash scripts/start.sh --full
```

### Option B — Manual Docker Compose

```bash
# Step 1: Build all images
docker compose build

# Step 2: Start infrastructure
docker compose up -d postgres zookeeper kafka minio

# Step 3: Wait ~30s for Kafka/Postgres to be ready, then start app layer
docker compose up -d api dashboard kafka-producer prometheus grafana

# Step 4: (Optional) Start Spark + Airflow
docker compose up -d spark-master spark-worker
docker compose run --rm airflow-init
docker compose up -d airflow-webserver airflow-scheduler
```

### Step 3: Generate Sample Data

```bash
# Generate 1,000 synthetic patients (MIMIC-IV style)
python scripts/generate_data.py --patients 1000 --output data/raw

# Or for a quick 500-patient batch
python scripts/generate_data.py --patients 500 --output data/raw
```

### Step 4: Set Up MinIO Buckets

```bash
python scripts/setup_minio.py
```

### Step 5: Run the ETL Pipeline

```bash
# Option A: Run PySpark ETL locally (no Spark container needed)
POSTGRES_URL=jdbc:postgresql://localhost:5432/healthcare_db \
POSTGRES_USER=healthcare \
POSTGRES_PASSWORD=healthcare123 \
SPARK_MASTER=local[2] \
INPUT_PATH=data/raw \
python spark_jobs/batch_etl.py

# Option B: Submit to Spark container
docker exec healthcare_spark_master spark-submit \
  --master spark://spark-master:7077 \
  /opt/airflow/spark_jobs/batch_etl.py
```

### Step 6: Train the ML Model

```bash
# Option A: Train locally
python ml/train.py

# Option B: Via API (requires running stack)
curl -X POST http://localhost:8000/predictions/train \
  -H "Authorization: Bearer $(./scripts/get_token.sh)"
```

### Step 7: Open the Dashboard

```
http://localhost:8501
Login: admin / Admin@123
```

---

## Service URLs

| Service | URL | Credentials |
|---------|-----|-------------|
| Streamlit Dashboard | http://localhost:8501 | admin / Admin@123 |
| FastAPI | http://localhost:8000 | — |
| API Docs (Swagger) | http://localhost:8000/docs | — |
| API Docs (ReDoc) | http://localhost:8000/redoc | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| Grafana | http://localhost:3000 | admin / admin123 |
| Prometheus | http://localhost:9090 | — |
| Airflow (full mode) | http://localhost:8081 | admin / admin123 |
| Spark UI (full mode) | http://localhost:8080 | — |
| PostgreSQL | localhost:5432 | healthcare / healthcare123 |
| Kafka | localhost:9092 | — |

---

## Authentication & RBAC

The API uses **JWT Bearer tokens** with two roles:

| Role | Capabilities |
|------|-------------|
| `admin` | Full access — read, write, train ML, manage users |
| `doctor` | Read patients, analytics, alerts; run predictions |

```bash
# Get token
curl -X POST http://localhost:8000/auth/token \
  -d "username=admin&password=Admin@123"

# Use token
curl http://localhost:8000/patients/ \
  -H "Authorization: Bearer <your_token>"
```

---

## API Reference

### Patients
```
GET  /patients/                        # List patients (paginated)
GET  /patients/{id}                    # Get single patient
GET  /patients/{id}/vitals             # Patient vital history
GET  /patients/{id}/risk-summary       # Risk summary + ML prediction
```

### Analytics
```
GET  /analytics/overview               # KPI dashboard
GET  /analytics/patient-trends         # Daily trends (last N days)
GET  /analytics/icu-occupancy          # ICU stats + ward breakdown
GET  /analytics/readmission-rates      # 30-day readmission by category
GET  /analytics/risk-distribution      # Risk score distribution
```

### ML Predictions
```
POST /predictions/readmission          # Predict readmission risk
POST /predictions/train                # Retrain model (admin only)
GET  /predictions/history/{patient_id} # Prediction history
```

### Alerts
```
GET  /alerts/                          # List active alerts
GET  /alerts/stats                     # Alert statistics
POST /alerts/{id}/acknowledge          # Acknowledge alert
```

### System
```
GET  /health                           # Liveness probe
GET  /metrics                          # Prometheus metrics
```

---

## Running Tests

```bash
# Install test dependencies
pip install pytest pytest-asyncio pytest-cov

# Run all unit tests
pytest tests/unit/ -v

# Run with coverage report
pytest tests/unit/ --cov=. --cov-report=term-missing --cov-report=html

# Run specific test file
pytest tests/unit/test_ml_model.py -v

# Run specific test
pytest tests/unit/test_data_generator.py::TestVitalEventGeneration::test_oxygen_saturation_bounded -v
```

Expected output:
```
tests/unit/test_data_generator.py::TestPatientGeneration::test_generates_correct_count PASSED
tests/unit/test_data_generator.py::TestPatientGeneration::test_patient_ids_are_unique PASSED
tests/unit/test_ml_model.py::TestModelTraining::test_model_file_is_created PASSED
tests/unit/test_data_quality.py::TestPatientValidation::test_valid_patients_pass PASSED
...
32 passed in 8.41s
```

---

## ETL Pipeline Flow

```
generate_data → data_quality_checks → spark_etl → ml_training → analytics → summary
```

### Airflow DAGs

| DAG | Schedule | Purpose |
|-----|----------|---------|
| `healthcare_batch_etl` | Daily 2 AM | Full batch pipeline |
| `streaming_monitor` | Every 15 min | Check Kafka lag + alert processing |

Access Airflow at http://localhost:8081 (full mode only).

---

## Database Schema

```
postgres/healthcare_db
├── raw.*              Raw ingested data (patients, vitals_stream)
├── processed.*        Cleaned & enriched data
│   ├── patients       Enriched patient records with risk scores
│   ├── vitals         Historical + streaming vital signs
│   ├── admissions     Admission records
│   ├── alerts         Real-time alerts
│   ├── ml_predictions Readmission risk predictions
│   └── app_users      API users (admin/doctor)
├── analytics.*        Aggregated analytics
│   ├── daily_stats    Daily KPI snapshots
│   └── patient_trends Risk trend data
└── audit.*            HIPAA-style audit trail
    ├── access_log     Every API request logged
    └── data_quality_log GE validation results
```

---

## ML Model

- **Algorithm**: Gradient Boosting Classifier (scikit-learn)
- **Task**: Binary classification — predict 30-day readmission
- **Features**: Age, gender, ICU history, admission count, avg LOS, primary diagnosis
- **Metrics**: AUC-ROC, Precision, Recall, F1
- **Versioning**: Timestamped model file in `ml/models/`

```bash
# Train
python ml/train.py

# Metrics saved to
cat ml/models/model_metrics.json

# Feature importance
cat ml/models/feature_importance.json
```

---

## Security & Compliance

| Feature | Implementation |
|---------|----------------|
| Authentication | JWT (python-jose) |
| RBAC | FastAPI dependency injection |
| Audit trail | `audit.access_log` — every request logged |
| PHI masking | Regex masking in audit middleware |
| FHIR format | FHIR R4 Patient resources in `raw.patients.fhir_resource` |
| Password hashing | bcrypt |
| DB schemas | Row-level separation by schema |

> This is a portfolio/dev project. For production PHI handling, add TLS, secrets manager, encryption at rest, and full HIPAA BAA compliance.

---

## Monitoring

**Prometheus** (http://localhost:9090) scrapes:
- API request count, latency, error rate
- Kafka consumer lag (when available)

**Grafana** (http://localhost:3000) dashboards:
- API performance dashboard (auto-provisioned)
- Add your own panels in `monitoring/grafana/dashboards/`

---

## Troubleshooting

### "Port already in use"
```bash
# Find what's using a port
sudo lsof -i :8000
sudo lsof -i :5432
# Kill the process or change ports in docker-compose.yml
```

### Kafka not ready / producer crashing
```bash
docker compose logs kafka --tail=30
# Wait 60s after first boot — Kafka needs time to elect a leader
docker compose restart kafka-producer
```

### Out of memory
```bash
# Check RAM usage
docker stats --no-stream

# Kill and restart minimal stack
docker compose down
docker compose up -d postgres kafka minio api dashboard
```

### API returns 500 / DB connection error
```bash
# Check Postgres is healthy
docker compose ps postgres
docker compose exec postgres psql -U healthcare -c "SELECT 1;"

# Check the API logs
docker compose logs api --tail=50
```

### Spark job fails with "No module named..."
```bash
# Run locally instead (no Spark container needed)
pip install pyspark pandas numpy scikit-learn
python spark_jobs/batch_etl.py
```

### MinIO 403 / bucket not found
```bash
python scripts/setup_minio.py
```

---

## Configuration

Key environment variables (set in `docker-compose.yml` or `.env`):

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgresql://healthcare:...` | PostgreSQL connection |
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka brokers |
| `MINIO_ENDPOINT` | `minio:9000` | MinIO S3 endpoint |
| `SECRET_KEY` | `healthcare_jwt_...` | JWT signing key |
| `PRODUCE_INTERVAL` | `2` | Seconds between Kafka messages |
| `SPARK_MASTER` | `local[2]` | Spark master URL |

---

## Stopping & Cleanup

```bash
# Stop all containers (preserve data)
docker compose down

# Stop and remove all volumes (full reset)
docker compose down -v

# Remove built images
docker compose down --rmi all

# Nuclear option (removes everything Docker-related)
docker system prune -a --volumes
```

---

## Roadmap / Extensions

- [ ] Add dbt models for analytics layer
- [ ] Replace heuristic risk score with LSTM time-series model
- [ ] Add Kafka Schema Registry + Avro serialization
- [ ] Implement Delta Lake / Iceberg for ACID data lake
- [ ] Add Kubernetes Helm chart for production deployment
- [ ] Integrate FHIR R4 compliant bulk export API
- [ ] Add synthetic EHR notes (NLP risk factors via HuggingFace)

---

## License

MIT — free to use as a portfolio, learning resource, or starting point for real projects.

---

## Data Acknowledgements

This project uses **fully synthetic data**:
- Patient demographics: inspired by [MIMIC-IV](https://mimic.mit.edu/) structure
- Vital signs: modelled after [Synthea](https://synthetichealth.github.io/synthea/) output
- No real patient data is used anywhere in this project
