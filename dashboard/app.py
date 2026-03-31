"""
dashboard/app.py
Real-time Flight Delay Prediction Dashboard
Reads live data from MongoDB and renders interactive KPIs and charts.

Run with:  streamlit run dashboard/app.py
"""
import os
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
from pymongo import MongoClient

# ── Config ────────────────────────────────────────────────────────────────
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB  = os.getenv("MONGO_DB",  "flightDB")

st.set_page_config(
    page_title="Flight Delay Dashboard",
    page_icon="✈️",
    layout="wide",
)

# ── MongoDB connection (singleton) ────────────────────────────────────────
@st.cache_resource
def get_db():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    return client[MONGO_DB]

# ── Data fetchers ─────────────────────────────────────────────────────────
@st.cache_data(ttl=60)
def get_filter_options():
    db = get_db()
    airports = sorted({d.get("airport", "") for d in db["predictions"].find({}, {"airport": 1})
                       if d.get("airport")})
    carriers = sorted({d.get("carrier", "") for d in db["predictions"].find({}, {"carrier": 1})
                       if d.get("carrier")})
    return ["All"] + airports, ["All"] + carriers

@st.cache_data(ttl=5)
def fetch_predictions(airport_filter: str, carrier_filter: str, n_records: int) -> pd.DataFrame:
    db = get_db()
    query = {}
    if airport_filter != "All":
        query["airport"] = airport_filter
    if carrier_filter != "All":
        query["carrier"] = carrier_filter

    docs = list(
        db["predictions"]
        .find(query, {"_id": 0})
        .sort("event_time", -1)
        .limit(n_records)
    )
    if not docs:
        return pd.DataFrame()
    return pd.DataFrame(docs)

@st.cache_data(ttl=5)
def fetch_analytics_summary() -> dict:
    db = get_db()
    doc = db["analytics_summary"].find_one({"_id": "global"})
    return doc or {"total_flights": 0, "total_delayed": 0}

@st.cache_data(ttl=10)
def fetch_hourly() -> pd.DataFrame:
    db = get_db()
    docs = list(db["analytics_hourly"].find({}, {"_id": 1, "flights": 1, "delayed": 1}))
    if not docs:
        return pd.DataFrame(columns=["hour", "total_flights", "delayed_flights"])
    df = pd.DataFrame(docs).rename(columns={"_id": "hour", "flights": "total_flights",
                                             "delayed": "delayed_flights"})
    return df.sort_values("hour")
    
@st.cache_data(ttl=10)
def fetch_spark_carrier():
    db = get_db()
    docs = list(db["spark_analytics_carrier"].find({}, {"_id": 0}))
    if not docs:
        return pd.DataFrame()
    return pd.DataFrame(docs)

# ── Layout ────────────────────────────────────────────────────────────────
st.markdown(
    "<h1 style='text-align:center'>✈️ Flight Delay Prediction Dashboard</h1>"
    "<p style='text-align:center;color:gray'>Kafka → Spark Structured Streaming → ML Inference → MongoDB → <b>Streamlit</b></p>",
    unsafe_allow_html=True,
)

# Sidebar
with st.sidebar:
    st.header("Controls")
    airport_opts, carrier_opts = get_filter_options()
    sel_airport  = st.selectbox("Airport",  airport_opts)
    sel_carrier  = st.selectbox("Carrier",  carrier_opts)
    n_records    = st.slider("Number of records", 100, 10_000, 2_000, 100)
    risk_thresh  = st.slider("High-risk threshold (%)", 1, 100, 35)
    if st.button("🔄 Refresh"):
        st.cache_data.clear()

# Fetch data
df        = fetch_predictions(sel_airport, sel_carrier, n_records)
summary   = fetch_analytics_summary()
hourly_df = fetch_hourly()
spark_carrier_df = fetch_spark_carrier()

# ── KPI row ───────────────────────────────────────────────────────────────
total_global  = summary.get("total_flights", 0)
delayed_global= summary.get("total_delayed", 0)

if not df.empty and "predicted_delay" in df.columns:
    local_delayed   = int(df["predicted_delay"].sum())
    local_not_delayed = len(df) - local_delayed
    delay_rate_pct  = round(local_delayed / len(df) * 100, 2)
    top_cause = (df["predicted_cause"].value_counts().idxmax()
                 if "predicted_cause" in df.columns else "N/A")
else:
    local_delayed = local_not_delayed = 0
    delay_rate_pct = 0.0
    top_cause = "N/A"

c1, c2, c3, c4 = st.columns(4)
c1.metric("Total Flights Processed", f"{total_global:,}")
c2.metric("Delay Rate", f"{delay_rate_pct:.2f}%")
c3.metric("Delayed / On-time", f"{local_delayed:,} / {local_not_delayed:,}")
c4.metric("Top Delay Cause", top_cause)

# Risk alert
if delay_rate_pct >= risk_thresh:
    st.error(f"⚠️ Risk Alert: delay rate {delay_rate_pct:.2f}% exceeds threshold {risk_thresh}%")
else:
    st.success(f"✅ Risk Status Normal: delay rate is {delay_rate_pct:.2f}% (threshold {risk_thresh:.0f}%)")

st.divider()

# ── Latest predictions table ──────────────────────────────────────────────
st.subheader("📋 Latest Predictions")
if df.empty:
    st.info("No data yet. Start the Kafka producer and Spark consumer.")
else:
    display_cols = [c for c in ["event_time","carrier","airport","predicted_delay",
                                "predicted_cause","batch_id"] if c in df.columns]
    st.dataframe(df[display_cols].head(100), use_container_width=True)

st.divider()

# ── Charts ────────────────────────────────────────────────────────────────
col_left, col_right = st.columns(2)

with col_left:
    st.subheader("Delay Causes")
    if not df.empty and "predicted_cause" in df.columns:
        cause_counts = df["predicted_cause"].value_counts().reset_index()
        cause_counts.columns = ["cause", "count"]
        fig = px.bar(cause_counts, x="cause", y="count",
                     color="cause", title="Predicted Delay Cause Distribution")
        st.plotly_chart(fig, use_container_width=True)
    else:
        st.info("Awaiting data...")

with col_right:
    st.subheader("Delay vs No Delay")
    if local_delayed + local_not_delayed > 0:
        fig2 = go.Figure(go.Pie(
            labels=["Delayed", "No Delay"],
            values=[local_delayed, local_not_delayed],
            hole=0.4,
            marker_colors=["#EF4444", "#22C55E"],
        ))
        fig2.update_layout(title="Proportion of Delayed vs On-time Flights")
        st.plotly_chart(fig2, use_container_width=True)
    else:
        st.info("Awaiting data...")

# Time trend (based on live data instead of Mongo aggregation)
st.subheader("⏱️ Time Trend (Live)")

if not df.empty:
    df["event_time"] = pd.to_datetime(df["event_time"], errors="coerce")
    df["minute"] = df["event_time"].dt.strftime("%H:%M")

    trend = df.groupby("minute").agg(
        total_flights=("predicted_delay", "count"),
        delayed_flights=("predicted_delay", "sum")
    ).reset_index()

    fig3 = px.line(
        trend,
        x="minute",
        y=["total_flights", "delayed_flights"],
        title="Live Flight Volume vs Delays",
        labels={"value": "Flights", "minute": "Time"}
    )

    st.plotly_chart(fig3, use_container_width=True)
else:
    st.info("Awaiting data...")

st.divider()

st.subheader("🚀 Spark Analytics (Carrier Delays)")

if not spark_carrier_df.empty:
    fig4 = px.bar(
        spark_carrier_df,
        x="carrier",
        y="delayed",
        title="Delays by Carrier (Spark Aggregation)",
        color="carrier"
    )
    st.plotly_chart(fig4, use_container_width=True)
else:
    st.info("Waiting for Spark analytics...")

# Auto-refresh hint
st.caption("Dashboard auto-refreshes every time you interact. Click Refresh in the sidebar to force-reload.")
