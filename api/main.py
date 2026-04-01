"""
Healthcare Pipeline API
=======================
FastAPI backend with:
  - JWT authentication + RBAC (admin/doctor roles)
  - Patient, analytics, and prediction endpoints
  - HIPAA-style audit logging
  - Prometheus metrics
  - FHIR-compatible response format
"""

import logging
import time
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST

from api.routers import patients, analytics, predictions, auth, alerts
from api.middleware.audit import AuditMiddleware
from api.middleware.rbac import setup_rbac
from api.models.database import engine, Base, init_db

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("healthcare-api")

# ── Prometheus metrics ────────────────────────────────────────────────────────

REQUEST_COUNT = Counter(
    "http_requests_total",
    "Total HTTP requests",
    ["method", "endpoint", "status_code"]
)
REQUEST_LATENCY = Histogram(
    "http_request_duration_seconds",
    "HTTP request latency",
    ["method", "endpoint"],
    buckets=[0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]
)


# ── App lifecycle ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize resources on startup."""
    logger.info("Starting Healthcare API...")
    try:
        await init_db()
        logger.info("Database connection established")
    except Exception as e:
        logger.error(f"DB initialization failed: {e}")
    yield
    logger.info("Shutting down Healthcare API...")


# ── App factory ───────────────────────────────────────────────────────────────

app = FastAPI(
    title="Healthcare Data Pipeline API",
    description=(
        "Production-grade healthcare analytics API. "
        "Provides patient data, real-time analytics, ML predictions, and alerts. "
        "FHIR R4 compatible responses."
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# ── Middleware ────────────────────────────────────────────────────────────────

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],    # Restrict in production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(AuditMiddleware)


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    """Track request counts and latencies for Prometheus."""
    start = time.time()
    response: Response = await call_next(request)
    duration = time.time() - start

    # Normalize path to avoid high-cardinality labels
    path = request.url.path
    for param in ["patient_id", "admission_id"]:
        # Replace UUIDs in path
        import re
        path = re.sub(r"/[0-9a-f\-]{36}", "/{id}", path)

    REQUEST_COUNT.labels(request.method, path, response.status_code).inc()
    REQUEST_LATENCY.labels(request.method, path).observe(duration)

    return response


# ── Routers ───────────────────────────────────────────────────────────────────

app.include_router(auth.router,        prefix="/auth",        tags=["Authentication"])
app.include_router(patients.router,    prefix="/patients",    tags=["Patients"])
app.include_router(analytics.router,   prefix="/analytics",   tags=["Analytics"])
app.include_router(predictions.router, prefix="/predictions", tags=["ML Predictions"])
app.include_router(alerts.router,      prefix="/alerts",      tags=["Alerts"])


# ── Health & Metrics ──────────────────────────────────────────────────────────

@app.get("/health", tags=["System"])
async def health_check():
    """Liveness probe endpoint."""
    return {
        "status": "healthy",
        "service": "healthcare-pipeline-api",
        "version": "1.0.0",
    }


@app.get("/metrics", tags=["System"])
async def prometheus_metrics():
    """Prometheus metrics endpoint."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/", tags=["System"])
async def root():
    return {
        "message": "Healthcare Data Pipeline API",
        "docs": "/docs",
        "health": "/health",
        "metrics": "/metrics",
    }


# ── Exception handlers ────────────────────────────────────────────────────────

@app.exception_handler(Exception)
async def generic_exception_handler(request: Request, exc: Exception):
    logger.error(f"Unhandled exception: {exc}", exc_info=True)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error", "type": type(exc).__name__},
    )


if __name__ == "__main__":
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        reload=False,
        workers=2,
        log_level="info",
    )
