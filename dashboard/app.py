"""Streamlit dashboard over the dbt marts."""

from __future__ import annotations

import os

import duckdb
import pandas as pd
import streamlit as st

DB_PATH = os.environ.get("DUCKDB_PATH", "data/bikeshare.duckdb")

st.set_page_config(page_title="Bike Share Toronto reliability", layout="wide")


@st.cache_data(ttl=60)
def query(sql: str) -> pd.DataFrame:
    with duckdb.connect(DB_PATH, read_only=True) as con:
        return con.sql(sql).df()


st.title("Bike Share Toronto: where riders find no bike or no dock")
st.caption(
    "Time-weighted share of each station's last 7 observed days spent empty "
    "(no bike to rent) or full (no dock to return). Built from the live GBFS feed."
)

reliability = query("select * from mart_station_reliability")
system = query("select * from mart_system_hourly order by hour_start")

if reliability.empty:
    st.warning("No data yet. Run the pipeline, then `make transform`.")
    st.stop()

observed = reliability["observed_hours"].sum()
cols = st.columns(4)
cols[0].metric("Stations", f"{len(reliability):,}")
cols[1].metric("Station-hours observed", f"{observed:,.0f}")
cols[2].metric(
    "Time empty (system)",
    f"{(reliability['pct_time_empty'] * reliability['observed_hours']).sum() / observed:.1%}",
)
cols[3].metric(
    "Time full (system)",
    f"{(reliability['pct_time_full'] * reliability['observed_hours']).sum() / observed:.1%}",
)

left, right = st.columns([3, 2])
with left:
    st.subheader("Stations by share of time empty")
    mapped = reliability.dropna(subset=["lat", "lon"]).copy()
    red = (mapped["pct_time_empty"].fillna(0).clip(0, 0.5) / 0.5 * 255).astype(int)
    mapped["color"] = [f"#{r:02x}{255 - r:02x}40" for r in red]
    st.map(mapped, latitude="lat", longitude="lon", color="color", size=40)
with right:
    st.subheader("Most often empty")
    st.dataframe(
        reliability.sort_values("pct_time_empty", ascending=False)
        .head(15)[["station_name", "pct_time_empty", "pct_time_full", "capacity"]]
        .style.format({"pct_time_empty": "{:.1%}", "pct_time_full": "{:.1%}"}),
        hide_index=True,
    )

st.subheader("System by hour")
st.line_chart(system.set_index("hour_start")[["stations_mostly_empty", "stations_mostly_full"]])
st.line_chart(system.set_index("hour_start")[["bikes_available", "ebikes_available"]])
