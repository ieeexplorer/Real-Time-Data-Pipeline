"""Streamlit dashboard for browsing recently ingested weather observations."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd
import streamlit as st

DB_PATH = Path(__file__).resolve().parent / "weather_pipeline.db"

st.set_page_config(page_title="Weather Dashboard", layout="wide")
st.title("Real-Time Weather Data")


@st.cache_data(ttl=60)
def load_data() -> pd.DataFrame:
    """Load the latest rows for dashboard display.

    Returns an empty DataFrame if the pipeline table is not available yet.
    """
    conn = sqlite3.connect(str(DB_PATH))
    try:
        return pd.read_sql_query(
            """
            SELECT
                observation_time,
                city,
                temperature_c,
                humidity_pct,
                wind_speed_kmh,
                precipitation_mm
            FROM weather_data
            ORDER BY observation_time DESC
            LIMIT 100
            """,
            conn,
        )
    except Exception:
        return pd.DataFrame()
    finally:
        conn.close()


df = load_data()

if df.empty:
    st.warning("No data yet. Run the pipeline first.")
else:
    col1, col2 = st.columns(2)
    with col1:
        st.metric("Latest temperature", f"{df.iloc[0]['temperature_c']} C")
    with col2:
        st.metric("Latest humidity", f"{df.iloc[0]['humidity_pct']} %")

    st.subheader("Recent observations")
    st.dataframe(df, use_container_width=True)

    st.subheader("Temperature trend")
    trend = df.iloc[::-1].set_index("observation_time")["temperature_c"]
    st.line_chart(trend)
