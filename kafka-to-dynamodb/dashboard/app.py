"""Streamlit dashboard: aggregated metrics over the DynamoDB `events` table.

Reads all events via a DynamoDB scan, aggregates with pandas, and renders
KPI metrics and charts. Refresh is manual (button / page reload).
"""
import os

import boto3
import pandas as pd
import streamlit as st

DYNAMODB_ENDPOINT = os.getenv("DYNAMODB_ENDPOINT", "http://dynamodb-local:8000")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
TABLE_NAME = os.getenv("TABLE_NAME", "events")


@st.cache_data(ttl=600)
def load_events() -> pd.DataFrame:
    """Scan the entire events table (paginated) into a DataFrame."""
    resource = boto3.resource(
        "dynamodb", endpoint_url=DYNAMODB_ENDPOINT, region_name=AWS_REGION
    )
    table = resource.Table(TABLE_NAME)

    items = []
    scan_kwargs = {}
    while True:
        resp = table.scan(**scan_kwargs)
        items.extend(resp.get("Items", []))
        last_key = resp.get("LastEvaluatedKey")
        if not last_key:
            break
        scan_kwargs["ExclusiveStartKey"] = last_key

    df = pd.DataFrame(items)
    if df.empty:
        return df

    # `value` is stored as a string in DynamoDB; cast to numeric.
    if "value" in df.columns:
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
    if "ts" in df.columns:
        df["ts"] = pd.to_datetime(df["ts"], errors="coerce", utc=True)
    return df


st.set_page_config(page_title="Events Dashboard", page_icon="", layout="wide")
st.title("Events Analytics Dashboard")
st.caption(f"Aggregated metrics from DynamoDB table `{TABLE_NAME}`")

if st.button("Refresh data"):
    st.cache_data.clear()

try:
    df = load_events()
except Exception as exc:  # noqa: BLE001
    st.error(f"Could not read DynamoDB table `{TABLE_NAME}`: {exc}")
    st.stop()

if df.empty:
    st.info("No events yet. Produce some events and run the Spark job, then click Refresh data.")
    st.stop()

# --- KPI row ---
col1, col2, col3, col4 = st.columns(4)
col1.metric("Total events", f"{len(df):,}")
col2.metric("Unique users", f"{df['user_id'].nunique():,}" if "user_id" in df else "-")
if "value" in df:
    col3.metric("Total value", f"{df['value'].sum():,.2f}")
    col4.metric("Avg value", f"{df['value'].mean():,.2f}")

st.divider()

# --- Event count per action ---
if "action" in df:
    st.subheader("Event count per action")
    counts = df["action"].value_counts().sort_index()
    st.bar_chart(counts)

# --- Events over time (per minute) ---
if "ts" in df and df["ts"].notna().any():
    st.subheader("Events over time (per minute)")
    over_time = (
        df.dropna(subset=["ts"])
        .set_index("ts")
        .resample("1min")
        .size()
        .rename("events")
    )
    st.line_chart(over_time)

# --- Value per action ---
if "action" in df and "value" in df:
    st.subheader("Value per action")
    value_agg = df.groupby("action")["value"].agg(["sum", "mean"]).round(2)
    value_agg.columns = ["total_value", "avg_value"]
    st.bar_chart(value_agg)
    st.dataframe(value_agg, use_container_width=True)
