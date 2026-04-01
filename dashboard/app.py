"""
Healthcare Pipeline Dashboard
==============================
Streamlit real-time dashboard showing:
  - Live patient stats & KPIs
  - Risk distribution charts
  - ICU occupancy
  - Recent alerts
  - Patient vitals trends
  - Readmission rates

Connects to the FastAPI backend.
"""

import os
import time
from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import requests
import streamlit as st

# ── Config ────────────────────────────────────────────────────────────────────

API_BASE = os.getenv("API_BASE_URL", "http://localhost:8000")
REFRESH_INTERVAL = 30  # seconds

st.set_page_config(
    page_title="Healthcare Analytics Dashboard",
    page_icon="🏥",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Custom CSS ────────────────────────────────────────────────────────────────

st.markdown("""
<style>
    .metric-card {
        background: linear-gradient(135deg, #1e3a5f, #2d6a9f);
        border-radius: 12px;
        padding: 1rem;
        color: white;
        text-align: center;
    }
    .alert-critical { background-color: #ff4444; padding: 8px; border-radius: 6px; color: white; }
    .alert-high     { background-color: #ff8800; padding: 8px; border-radius: 6px; color: white; }
    .stMetric > div { background: #f0f4f8; border-radius: 10px; padding: 12px; }
    .sidebar-info   { font-size: 12px; color: #888; padding: 4px 0; }
</style>
""", unsafe_allow_html=True)


# ── Auth state ────────────────────────────────────────────────────────────────

if "token" not in st.session_state:
    st.session_state.token = None
if "username" not in st.session_state:
    st.session_state.username = None
if "role" not in st.session_state:
    st.session_state.role = None


def login(username: str, password: str) -> bool:
    try:
        resp = requests.post(
            f"{API_BASE}/auth/token",
            data={"username": username, "password": password},
            timeout=10,
        )
        if resp.status_code == 200:
            data = resp.json()
            st.session_state.token = data["access_token"]
            st.session_state.username = data["username"]
            st.session_state.role = data["role"]
            return True
    except Exception as e:
        st.error(f"Connection failed: {e}")
    return False


def api_get(path: str, params: dict = None) -> dict | list | None:
    """Make authenticated GET request to API."""
    if not st.session_state.token:
        return None
    try:
        resp = requests.get(
            f"{API_BASE}{path}",
            params=params,
            headers={"Authorization": f"Bearer {st.session_state.token}"},
            timeout=15,
        )
        if resp.status_code == 200:
            return resp.json()
        elif resp.status_code == 401:
            st.session_state.token = None
            st.warning("Session expired. Please log in again.")
        else:
            st.warning(f"API error {resp.status_code}: {path}")
    except requests.exceptions.ConnectionError:
        st.warning(f"⚠️ Cannot connect to API at {API_BASE}")
    except Exception as e:
        st.warning(f"Request failed: {e}")
    return None


# ── Login screen ──────────────────────────────────────────────────────────────

def render_login():
    col1, col2, col3 = st.columns([1, 2, 1])
    with col2:
        st.markdown("## 🏥 Healthcare Analytics")
        st.markdown("### Sign In")

        with st.form("login_form"):
            username = st.text_input("Username", value="admin", placeholder="admin or doctor1")
            password = st.text_input("Password", type="password", value="Admin@123")
            submitted = st.form_submit_button("Sign In", use_container_width=True)

        if submitted:
            with st.spinner("Authenticating..."):
                if login(username, password):
                    st.success(f"Welcome, {st.session_state.username}!")
                    time.sleep(0.5)
                    st.rerun()
                else:
                    st.error("Invalid credentials. Try admin / Admin@123")

        st.markdown("---")
        st.markdown("""
        **Default credentials:**
        - Admin: `admin` / `Admin@123`
        - Doctor: `doctor1` / `Admin@123`
        """)


# ── Main dashboard ────────────────────────────────────────────────────────────

def render_sidebar():
    with st.sidebar:
        st.markdown("## 🏥 Healthcare Pipeline")
        st.markdown(f"**User:** {st.session_state.username}")
        st.markdown(f"**Role:** `{st.session_state.role}`")
        st.markdown("---")

        page = st.radio("Navigation", [
            "📊 Overview",
            "👥 Patients",
            "🛏️ ICU Occupancy",
            "📈 Trends",
            "🚨 Alerts",
            "🤖 ML Predictions",
        ])

        st.markdown("---")
        auto_refresh = st.checkbox("Auto-refresh (30s)", value=False)
        if auto_refresh:
            time.sleep(REFRESH_INTERVAL)
            st.rerun()

        if st.button("🚪 Logout"):
            st.session_state.token = None
            st.rerun()

        st.markdown(f"<p class='sidebar-info'>Last updated: {datetime.now().strftime('%H:%M:%S')}</p>",
                    unsafe_allow_html=True)

    return page


def render_overview():
    st.header("📊 Dashboard Overview")

    overview = api_get("/analytics/overview")
    if not overview:
        st.info("Loading analytics data... (Ensure the ETL pipeline has run once)")
        overview = {"total_patients": 0, "icu_patients": 0, "avg_risk_score": 0,
                    "critical_count": 0, "high_risk_count": 0, "icu_rate_pct": 0,
                    "unacknowledged_alerts": 0}

    # KPI Row
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Total Patients", f"{overview.get('total_patients', 0):,}")
    col2.metric("ICU Patients", f"{overview.get('icu_patients', 0):,}",
                delta=f"{overview.get('icu_rate_pct', 0)}% of total")
    col3.metric("Avg Risk Score", f"{overview.get('avg_risk_score', 0):.3f}")
    col4.metric("High/Critical Risk", f"{overview.get('high_risk_count', 0) + overview.get('critical_count', 0):,}")
    col5.metric("🚨 Active Alerts", f"{overview.get('unacknowledged_alerts', 0):,}",
                delta="last 24h")

    st.markdown("---")

    # Risk Distribution + ICU Chart
    col_left, col_right = st.columns(2)

    with col_left:
        st.subheader("Risk Distribution")
        risk_data = api_get("/analytics/risk-distribution")
        if risk_data and risk_data.get("distribution"):
            df = pd.DataFrame(risk_data["distribution"])
            color_map = {"CRITICAL": "#dc2626", "HIGH": "#f97316", "MEDIUM": "#eab308", "LOW": "#22c55e"}
            fig = px.pie(df, values="count", names="risk_category",
                         color="risk_category", color_discrete_map=color_map,
                         hole=0.4)
            fig.update_layout(showlegend=True, margin=dict(t=30, b=30))
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No risk data yet. Run the batch ETL pipeline first.")

    with col_right:
        st.subheader("ICU vs Non-ICU")
        icu_data = api_get("/analytics/icu-occupancy")
        if icu_data and icu_data.get("summary"):
            s = icu_data["summary"]
            fig = go.Figure(go.Bar(
                x=["ICU", "Non-ICU"],
                y=[s.get("icu_count", 0), s.get("non_icu_count", 0)],
                marker_color=["#ef4444", "#3b82f6"],
                text=[s.get("icu_count", 0), s.get("non_icu_count", 0)],
                textposition="outside",
            ))
            fig.update_layout(yaxis_title="Patients", margin=dict(t=30, b=30))
            st.plotly_chart(fig, use_container_width=True)


def render_patients():
    st.header("👥 Patient Registry")

    col1, col2, col3 = st.columns(3)
    risk_filter = col1.selectbox("Risk Category", ["All", "CRITICAL", "HIGH", "MEDIUM", "LOW"])
    icu_filter = col2.selectbox("ICU Status", ["All", "ICU Only", "Non-ICU"])
    page = col3.number_input("Page", min_value=1, value=1)

    params = {"page": page, "page_size": 20}
    if risk_filter != "All":
        params["risk_category"] = risk_filter
    if icu_filter == "ICU Only":
        params["is_icu"] = True
    elif icu_filter == "Non-ICU":
        params["is_icu"] = False

    data = api_get("/patients/", params)
    if data:
        st.caption(f"Showing {len(data['patients'])} of {data['total']:,} patients (Page {page})")
        df = pd.DataFrame(data["patients"])
        if not df.empty:
            # Color-code risk scores
            def color_risk(val):
                colors = {"CRITICAL": "background-color: #fee2e2",
                          "HIGH": "background-color: #ffedd5",
                          "MEDIUM": "background-color: #fefce8",
                          "LOW": "background-color: #f0fdf4"}
                return colors.get(val, "")

            styled = df.style.applymap(color_risk, subset=["risk_category"])
            st.dataframe(styled, use_container_width=True)
    else:
        st.info("No patients found. Run the data generator and ETL pipeline first.")
        st.code("python scripts/generate_data.py --patients 1000 --output data/raw", language="bash")


def render_trends():
    st.header("📈 Patient Trends")

    days = st.slider("Time period (days)", 7, 90, 30)
    trend_data = api_get("/analytics/patient-trends", {"days": days})

    if trend_data and trend_data.get("trend"):
        df = pd.DataFrame(trend_data["trend"])
        df["stat_date"] = pd.to_datetime(df["stat_date"])

        tab1, tab2, tab3 = st.tabs(["Patient Volume", "Risk Score Trend", "ICU Occupancy"])

        with tab1:
            fig = px.area(df, x="stat_date", y="total_patients",
                          title="Total Patients Over Time", color_discrete_sequence=["#3b82f6"])
            st.plotly_chart(fig, use_container_width=True)

        with tab2:
            fig = px.line(df, x="stat_date", y="avg_risk_score",
                          title="Average Risk Score Trend", color_discrete_sequence=["#f97316"])
            fig.update_yaxes(range=[0, 1])
            st.plotly_chart(fig, use_container_width=True)

        with tab3:
            fig = px.bar(df, x="stat_date", y="icu_occupancy",
                         title="ICU Occupancy Over Time", color_discrete_sequence=["#ef4444"])
            st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Trend data available after multiple pipeline runs.")


def render_icu():
    st.header("🛏️ ICU Occupancy")

    data = api_get("/analytics/icu-occupancy")
    if data:
        s = data.get("summary", {})
        col1, col2, col3 = st.columns(3)
        col1.metric("ICU Patients", s.get("icu_count", 0))
        col2.metric("ICU Rate", f"{s.get('icu_percentage', 0):.1f}%")
        col3.metric("ICU Avg Risk Score", f"{s.get('icu_avg_risk', 0):.3f}")

        wards = data.get("wards", [])
        if wards:
            st.subheader("Ward Breakdown (Last 24h)")
            df = pd.DataFrame(wards)
            fig = px.bar(df, x="ward", y="patient_count", color="critical_events",
                         color_continuous_scale="Reds",
                         title="Active Patients by Ward")
            st.plotly_chart(fig, use_container_width=True)


def render_alerts():
    st.header("🚨 Active Alerts")

    col1, col2 = st.columns(2)
    severity = col1.selectbox("Severity", ["All", "CRITICAL", "HIGH", "MEDIUM", "LOW"])
    unacked = col2.checkbox("Unacknowledged only", value=True)

    params = {"unacked_only": unacked, "limit": 50}
    if severity != "All":
        params["severity"] = severity

    data = api_get("/alerts/", params)
    if data and data.get("alerts"):
        df = pd.DataFrame(data["alerts"])
        st.caption(f"{data['count']} alerts")

        for _, row in df.iterrows():
            sev = row.get("severity", "")
            icon = "🔴" if sev == "CRITICAL" else "🟠" if sev == "HIGH" else "🟡"
            with st.expander(f"{icon} [{sev}] Patient {str(row.get('patient_id',''))[:8]} — {row.get('alert_type','')}"):
                st.write(f"**Message:** {row.get('message', '')}")
                st.write(f"**Time:** {row.get('created_at', '')}")
                st.write(f"**Acknowledged:** {row.get('is_acknowledged', False)}")
    else:
        st.success("No active alerts matching filters. ✅")


def render_ml():
    st.header("🤖 ML Predictions — Readmission Risk")

    st.subheader("Predict for a New Patient")
    with st.form("predict_form"):
        col1, col2 = st.columns(2)
        patient_id = col1.text_input("Patient ID", value="patient-001-test")
        age = col1.number_input("Age", 1, 120, 65)
        gender = col1.selectbox("Gender", ["male", "female", "other"])
        condition = col2.selectbox("Primary Condition", [
            "I10", "E11.9", "J18.9", "N18.3", "I25.10", "J44.1", None
        ])
        admission_count = col2.number_input("Admission Count", 0, 50, 3)
        icu_flag = col2.checkbox("ICU History")
        avg_los = col2.number_input("Avg Length of Stay (days)", 0.0, 60.0, 4.5)

        submitted = st.form_submit_button("🔮 Predict Readmission Risk")

    if submitted:
        import requests as req
        payload = {
            "patient_id": patient_id, "age": age, "gender": gender,
            "primary_condition": condition, "admission_count": admission_count,
            "icu_flag": icu_flag, "avg_los": avg_los,
        }
        try:
            resp = req.post(
                f"{API_BASE}/predictions/readmission",
                json=payload,
                headers={"Authorization": f"Bearer {st.session_state.token}"},
                timeout=30,
            )
            if resp.status_code == 200:
                result = resp.json()
                risk = result["readmission_risk"]
                cat = result["risk_category"]

                color = {"CRITICAL": "🔴", "HIGH": "🟠", "MEDIUM": "🟡", "LOW": "🟢"}.get(cat, "⚪")
                st.success(f"{color} **{cat}** — Readmission Risk: **{risk:.1%}**")

                fig = go.Figure(go.Indicator(
                    mode="gauge+number",
                    value=risk * 100,
                    title={"text": "Readmission Risk %"},
                    gauge={
                        "axis": {"range": [0, 100]},
                        "bar": {"color": "#ef4444" if risk > 0.5 else "#f97316" if risk > 0.25 else "#22c55e"},
                        "steps": [
                            {"range": [0, 25], "color": "#f0fdf4"},
                            {"range": [25, 50], "color": "#fefce8"},
                            {"range": [50, 75], "color": "#ffedd5"},
                            {"range": [75, 100], "color": "#fee2e2"},
                        ],
                    }
                ))
                st.plotly_chart(fig, use_container_width=True)

                if result.get("is_alert"):
                    st.warning("⚠️ Alert triggered — this patient is flagged for review!")
            elif resp.status_code == 503:
                st.warning("Model not trained yet. Training now...")
                train_resp = req.post(
                    f"{API_BASE}/predictions/train",
                    headers={"Authorization": f"Bearer {st.session_state.token}"},
                    timeout=120,
                )
                if train_resp.status_code == 200:
                    st.success("Model trained! Please submit prediction again.")
                else:
                    st.error("Training failed. Check logs.")
            else:
                st.error(f"Prediction failed: {resp.text}")
        except Exception as e:
            st.error(f"Error: {e}")


# ── App entry point ────────────────────────────────────────────────────────────

def main():
    if not st.session_state.token:
        render_login()
        return

    page = render_sidebar()

    if page == "📊 Overview":
        render_overview()
    elif page == "👥 Patients":
        render_patients()
    elif page == "🛏️ ICU Occupancy":
        render_icu()
    elif page == "📈 Trends":
        render_trends()
    elif page == "🚨 Alerts":
        render_alerts()
    elif page == "🤖 ML Predictions":
        render_ml()


if __name__ == "__main__":
    main()
