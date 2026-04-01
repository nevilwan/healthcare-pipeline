#!/bin/bash
# =============================================================
# Healthcare Pipeline — One-click startup script
# =============================================================
# Usage: ./scripts/start.sh [--minimal] [--full]
#
#   --minimal  Start only core services (Postgres, Kafka, API, Dashboard)
#   --full     Start all services including Spark, Airflow, Monitoring
# =============================================================

set -e

GREEN='\033[0;32m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
RED='\033[0;31m'
NC='\033[0m' # No Color

MINIMAL_SERVICES="postgres zookeeper kafka minio api dashboard prometheus grafana"
FULL_SERVICES=""  # empty = all services

MODE="${1:---minimal}"

echo -e "${CYAN}"
echo "  ██╗  ██╗███████╗ █████╗ ██╗  ████████╗██╗  ██╗ ██████╗ █████╗ ██████╗ ███████╗"
echo "  ██║  ██║██╔════╝██╔══██╗██║  ╚══██╔══╝██║  ██║██╔════╝██╔══██╗██╔══██╗██╔════╝"
echo "  ███████║█████╗  ███████║██║     ██║   ███████║██║     ███████║██████╔╝█████╗  "
echo "  ██╔══██║██╔══╝  ██╔══██║██║     ██║   ██╔══██║██║     ██╔══██║██╔══██╗██╔══╝  "
echo "  ██║  ██║███████╗██║  ██║███████╗██║   ██║  ██║╚██████╗██║  ██║██║  ██║███████╗"
echo "  ╚═╝  ╚═╝╚══════╝╚═╝  ╚═╝╚══════╝╚═╝   ╚═╝  ╚═╝ ╚═════╝╚═╝  ╚═╝╚═╝  ╚═╝╚══════╝"
echo -e "${NC}"
echo -e "${GREEN}  Healthcare Data Pipeline — Starting up${NC}"
echo ""

# ── Pre-flight checks ──────────────────────────────────────
echo -e "${YELLOW}[1/5] Running pre-flight checks...${NC}"

if ! command -v docker &>/dev/null; then
    echo -e "${RED}ERROR: Docker not found. Install Docker Desktop first.${NC}"
    exit 1
fi

if ! command -v docker-compose &>/dev/null && ! docker compose version &>/dev/null 2>&1; then
    echo -e "${RED}ERROR: Docker Compose not found.${NC}"
    exit 1
fi

AVAILABLE_RAM=$(free -m 2>/dev/null | awk 'NR==2{print $7}' || echo "unknown")
echo -e "  Available RAM: ${AVAILABLE_RAM}MB"
if [[ "$AVAILABLE_RAM" != "unknown" && "$AVAILABLE_RAM" -lt 3000 ]]; then
    echo -e "${YELLOW}  WARNING: Less than 3GB free RAM. Use --minimal mode.${NC}"
fi

# ── Build images ──────────────────────────────────────────
echo -e "${YELLOW}[2/5] Building Docker images...${NC}"
docker compose build --quiet

# ── Generate sample data ──────────────────────────────────
echo -e "${YELLOW}[3/5] Generating sample data...${NC}"
mkdir -p data/raw data/processed data/quality ml/models
if [ ! -f "data/raw/patients.csv" ]; then
    if command -v python3 &>/dev/null; then
        python3 scripts/generate_data.py --patients 500 --output data/raw 2>/dev/null || \
            echo "  (data generation skipped — will run in container)"
    fi
fi

# ── Start services ────────────────────────────────────────
echo -e "${YELLOW}[4/5] Starting services (mode: ${MODE})...${NC}"

if [[ "$MODE" == "--minimal" ]]; then
    echo -e "  Starting minimal stack: API, Dashboard, Kafka, Postgres, MinIO, Prometheus, Grafana"
    docker compose up -d $MINIMAL_SERVICES
else
    echo -e "  Starting full stack (this may take a few minutes)..."
    docker compose up -d
    echo -e "  Waiting for Airflow to initialize..."
    docker compose run --rm airflow-init 2>/dev/null || true
fi

# ── Wait for health ───────────────────────────────────────
echo -e "${YELLOW}[5/5] Waiting for services to be healthy...${NC}"
TIMEOUT=120
ELAPSED=0
while [ $ELAPSED -lt $TIMEOUT ]; do
    API_HEALTH=$(curl -sf http://localhost:8000/health 2>/dev/null | grep -c "healthy" || echo 0)
    if [ "$API_HEALTH" -gt 0 ]; then
        break
    fi
    sleep 5
    ELAPSED=$((ELAPSED + 5))
    echo -n "."
done
echo ""

# ── Setup MinIO buckets ───────────────────────────────────
echo -e "  Setting up MinIO buckets..."
python3 scripts/setup_minio.py 2>/dev/null || true

# ── Summary ───────────────────────────────────────────────
echo ""
echo -e "${GREEN}╔══════════════════════════════════════════════════════╗${NC}"
echo -e "${GREEN}║       🏥 Healthcare Pipeline is RUNNING!              ║${NC}"
echo -e "${GREEN}╠══════════════════════════════════════════════════════╣${NC}"
echo -e "${GREEN}║  Service          URL                                 ║${NC}"
echo -e "${GREEN}╠══════════════════════════════════════════════════════╣${NC}"
echo -e "${GREEN}║  📊 Dashboard     http://localhost:8501               ║${NC}"
echo -e "${GREEN}║  🔌 API           http://localhost:8000               ║${NC}"
echo -e "${GREEN}║  📚 API Docs      http://localhost:8000/docs          ║${NC}"
echo -e "${GREEN}║  🗄️  MinIO         http://localhost:9001               ║${NC}"
echo -e "${GREEN}║  📈 Grafana       http://localhost:3000               ║${NC}"
echo -e "${GREEN}║  🔍 Prometheus    http://localhost:9090               ║${NC}"

if [[ "$MODE" == "--full" ]]; then
echo -e "${GREEN}║  ✈️  Airflow       http://localhost:8081               ║${NC}"
echo -e "${GREEN}║  ⚡ Spark UI      http://localhost:8080               ║${NC}"
fi

echo -e "${GREEN}╠══════════════════════════════════════════════════════╣${NC}"
echo -e "${GREEN}║  Default Login:   admin / Admin@123                   ║${NC}"
echo -e "${GREEN}╚══════════════════════════════════════════════════════╝${NC}"
echo ""
echo -e "${CYAN}Next steps:${NC}"
echo -e "  1. Open the dashboard: ${CYAN}http://localhost:8501${NC}"
echo -e "  2. Train ML model:     ${CYAN}curl -X POST http://localhost:8000/predictions/train -H 'Authorization: Bearer <token>'${NC}"
echo -e "  3. Run ETL:            ${CYAN}python spark_jobs/batch_etl.py${NC}"
echo -e "  4. Run tests:          ${CYAN}pytest tests/ -v${NC}"
echo -e "  5. Stop all:           ${CYAN}docker compose down${NC}"
