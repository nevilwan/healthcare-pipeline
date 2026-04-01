#!/bin/bash
# =============================================================
# Healthcare Pipeline — Example API Requests
# =============================================================
# Run these after the stack is up and you have a JWT token.
# Prerequisites: curl, jq (optional, for pretty JSON output)
# =============================================================

BASE_URL="http://localhost:8000"

# ── Utility ───────────────────────────────────────────────────────────────────
header() { echo -e "\n\033[1;36m── $1 ──\033[0m"; }
ok()     { echo -e "\033[0;32m✓ $1\033[0m"; }

# ── 1. Health check (no auth required) ───────────────────────────────────────
header "1. Health Check"
curl -s "$BASE_URL/health" | python3 -m json.tool
ok "Health check done"

# ── 2. Login & get JWT ────────────────────────────────────────────────────────
header "2. Login (Admin)"
LOGIN_RESPONSE=$(curl -s -X POST "$BASE_URL/auth/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "username=admin&password=Admin@123")

echo "$LOGIN_RESPONSE" | python3 -m json.tool

TOKEN=$(echo "$LOGIN_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])" 2>/dev/null)

if [ -z "$TOKEN" ]; then
  echo "ERROR: Could not get token. Is the API running? docker compose up api"
  exit 1
fi

ok "Got JWT token: ${TOKEN:0:30}..."

# ── 3. Get current user ───────────────────────────────────────────────────────
header "3. Get Current User"
curl -s "$BASE_URL/auth/me" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 4. List patients ──────────────────────────────────────────────────────────
header "4. List Patients (paginated)"
curl -s "$BASE_URL/patients/?page=1&page_size=5" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 5. Filter high-risk ICU patients ─────────────────────────────────────────
header "5. High-Risk ICU Patients"
curl -s "$BASE_URL/patients/?risk_category=HIGH&is_icu=true&page_size=10" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 6. Analytics overview ─────────────────────────────────────────────────────
header "6. Analytics Overview (KPIs)"
curl -s "$BASE_URL/analytics/overview" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 7. ICU occupancy ──────────────────────────────────────────────────────────
header "7. ICU Occupancy"
curl -s "$BASE_URL/analytics/icu-occupancy" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 8. Readmission rates ──────────────────────────────────────────────────────
header "8. Readmission Rates by Risk Category"
curl -s "$BASE_URL/analytics/readmission-rates" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 9. Patient trends ─────────────────────────────────────────────────────────
header "9. Patient Trends (last 30 days)"
curl -s "$BASE_URL/analytics/patient-trends?days=30" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 10. Risk distribution ─────────────────────────────────────────────────────
header "10. Risk Score Distribution"
curl -s "$BASE_URL/analytics/risk-distribution" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 11. Train ML model ────────────────────────────────────────────────────────
header "11. Train ML Model (admin only)"
curl -s -X POST "$BASE_URL/predictions/train" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool
ok "Model training triggered"

# ── 12. Predict readmission risk ──────────────────────────────────────────────
header "12. Predict Readmission Risk"
curl -s -X POST "$BASE_URL/predictions/readmission" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "patient_id": "demo-patient-001",
    "age": 72,
    "gender": "female",
    "primary_condition": "I25.10",
    "admission_count": 6,
    "icu_flag": true,
    "avg_los": 9.5,
    "icu_stays": 3
  }' | python3 -m json.tool

# ── 13. Low-risk patient prediction ──────────────────────────────────────────
header "13. Low-Risk Patient Prediction"
curl -s -X POST "$BASE_URL/predictions/readmission" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "patient_id": "demo-patient-002",
    "age": 28,
    "gender": "male",
    "primary_condition": "K21.0",
    "admission_count": 1,
    "icu_flag": false,
    "avg_los": 2.0,
    "icu_stays": 0
  }' | python3 -m json.tool

# ── 14. List active alerts ────────────────────────────────────────────────────
header "14. Active Alerts (unacknowledged)"
curl -s "$BASE_URL/alerts/?unacked_only=true&limit=5" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 15. Alert statistics ──────────────────────────────────────────────────────
header "15. Alert Statistics (last 24h)"
curl -s "$BASE_URL/alerts/stats" \
  -H "Authorization: Bearer $TOKEN" | python3 -m json.tool

# ── 16. Doctor login ──────────────────────────────────────────────────────────
header "16. Doctor Login (limited permissions)"
DOCTOR_TOKEN=$(curl -s -X POST "$BASE_URL/auth/token" \
  -H "Content-Type: application/x-www-form-urlencoded" \
  -d "username=doctor1&password=Admin@123" | \
  python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])" 2>/dev/null)

curl -s "$BASE_URL/auth/me" \
  -H "Authorization: Bearer $DOCTOR_TOKEN" | python3 -m json.tool

# ── 17. Forbidden: doctor tries to train model ────────────────────────────────
header "17. RBAC Test: Doctor cannot train model (expects 403)"
curl -s -X POST "$BASE_URL/predictions/train" \
  -H "Authorization: Bearer $DOCTOR_TOKEN" | python3 -m json.tool

# ── 18. Prometheus metrics ────────────────────────────────────────────────────
header "18. Prometheus Metrics (raw)"
curl -s "$BASE_URL/metrics" | head -30
echo -e "\n... (truncated)"

echo -e "\n\033[1;32m═══════════════════════════════════════════"
echo -e "  All example requests complete!"
echo -e "  Dashboard: http://localhost:8501"
echo -e "  API Docs:  http://localhost:8000/docs"
echo -e "═══════════════════════════════════════════\033[0m"
