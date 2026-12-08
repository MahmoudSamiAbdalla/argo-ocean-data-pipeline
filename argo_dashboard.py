# ===== ARGO Phase 3: Streamlit + Folium dashboard =====
# طريقة التشغيل (ويندوز):
# 0) غيّر الاسم من argo_dashboard.txt الى argo_dashboard.py وحطه جنب argo_phase1.py وargo_phase2.py
# 1) pip install streamlit folium plotly sqlalchemy pyodbc pandas
# 2) لازم تكون شغّلت argo_phase2.py قبل كده (عشان قاعدة OceanDB تتملي)
# 3) streamlit run argo_dashboard.py     (هيفتح المتصفح لوحده)
#    تجربة بدون SQL Server (بعد python argo_phase2.py --sqlite):
#    set ARGO_USE_SQLITE=1  ثم  streamlit run argo_dashboard.py
import os

import folium
import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st
import streamlit.components.v1 as components
from sqlalchemy import text

import argo_phase2 as p2  # reuse the engine/connection settings from phase 2

st.set_page_config(page_title="ARGO Ocean Dashboard", layout="wide")

# Every query joins the Fact table to its dimensions (star-schema pattern) and aggregates
# in the database, so the dashboard only pulls small result sets, not millions of rows.
SQL_PROFILES = """
    SELECT fl.FloatId, t.Year, t.FullDate, loc.Latitude, loc.Longitude, f.CycleNumber,
           AVG(f.TemperatureC) AS AvgTempC
    FROM FactOceanReadings f
    JOIN DimFloat fl ON fl.FloatKey = f.FloatKey
    JOIN DimTime t ON t.TimeKey = f.TimeKey
    JOIN DimLocation loc ON loc.LocationKey = f.LocationKey
    GROUP BY fl.FloatId, t.Year, t.FullDate, loc.Latitude, loc.Longitude, f.CycleNumber
"""
SQL_DEPTH = """
    SELECT fl.FloatId, t.Year, l.LayerName, l.DepthLayerKey,
           CAST(f.PressureDbar / 50 AS INTEGER) * 50 AS PressureBin,
           AVG(f.TemperatureC) AS AvgTempC, AVG(f.SalinityPsu) AS AvgSalinity,
           COUNT(*) AS Readings, COUNT(f.TemperatureC) AS TempN,
           COUNT(f.SalinityPsu) AS SalN, MAX(f.PressureDbar) AS MaxPressure
    FROM FactOceanReadings f
    JOIN DimFloat fl ON fl.FloatKey = f.FloatKey
    JOIN DimTime t ON t.TimeKey = f.TimeKey
    JOIN DimDepthLayer l ON l.DepthLayerKey = f.DepthLayerKey
    GROUP BY fl.FloatId, t.Year, l.LayerName, l.DepthLayerKey,
             CAST(f.PressureDbar / 50 AS INTEGER) * 50
"""


@st.cache_resource
def engine():
    return p2.get_engine(use_sqlite=bool(os.environ.get("ARGO_USE_SQLITE")))


@st.cache_data(ttl=600)
def load_data():
    with engine().connect() as c:
        return pd.read_sql(text(SQL_PROFILES), c), pd.read_sql(text(SQL_DEPTH), c)


st.title("🌊 ARGO Ocean Dashboard")
try:
    profiles, depth = load_data()
except Exception as e:  # show a friendly message instead of a stack trace
    st.error(f"Could not read the warehouse. Did you run argo_phase2.py? Details: {e}")
    st.stop()

# ---- dynamic filters: Float ID & Year
floats = sorted(profiles["FloatId"].unique())
years = sorted(profiles["Year"].unique())
sel_floats = st.sidebar.multiselect("Float ID", floats, default=floats)
sel_years = st.sidebar.multiselect("Year", years, default=years)
prof = profiles[profiles["FloatId"].isin(sel_floats) & profiles["Year"].isin(sel_years)]
dep = depth[depth["FloatId"].isin(sel_floats) & depth["Year"].isin(sel_years)]

# A profile with no usable position cannot be drawn. Drop NaN, out-of-range and 0,0 placeholder
# positions: one bad point used to stretch the map bounds and shrink every track to a dot.
_ok = prof["Latitude"].between(-90, 90) & prof["Longitude"].between(-180, 180)
_ok &= ~((prof["Latitude"].abs() < 1e-9) & (prof["Longitude"].abs() < 1e-9))
if int(_ok.sum()) < len(prof):
    st.sidebar.caption(f"{len(prof) - int(_ok.sum())} profile(s) without a usable position are not on the map.")
prof = prof[_ok]
if prof.empty:
    st.warning("No data for this filter.")
    st.stop()

# ---- KPIs
w = dep["Readings"]
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Readings", f"{int(w.sum()):,}")
c2.metric("Floats", prof["FloatId"].nunique())
c3.metric("Profiles", len(prof))
# Weighted by the NON-NULL counts, so missing salinity does not skew the average.
c4.metric("Avg temp (°C)", f"{(dep['AvgTempC'] * dep['TempN']).sum() / dep['TempN'].sum():.2f}")
c5.metric("Avg salinity (PSU)", f"{(dep['AvgSalinity'] * dep['SalN']).sum() / dep['SalN'].sum():.2f}")

left, right = st.columns([3, 2])

# ---- interactive map: float trajectories
with left:
    st.subheader("Float trajectories")
    # Frame the map from the data. Longitudes are unwrapped around their median first, so a
    # float that crosses the dateline does not make the data look 360 degrees wide.
    lons = prof["Longitude"].to_numpy(dtype=float)
    lon_ref = float(np.median(lons))
    lon_unwrapped = ((lons - lon_ref + 180.0) % 360.0) - 180.0 + lon_ref
    lat_span = float(prof["Latitude"].max() - prof["Latitude"].min())
    lon_span = float(lon_unwrapped.max() - lon_unwrapped.min())
    # One basin: fit the tracks. Several basins: a world view, because fitting 360 degrees of
    # longitude in a wide, short panel collapses to a thin band at the equator.
    regional = lon_span <= 120 and lat_span <= 60
    m = folium.Map(location=[float(prof["Latitude"].median()), float(np.median(lon_unwrapped))],
                   zoom_start=4 if regional else 2, tiles="OpenStreetMap", world_copy_jump=True)
    palette = ["red", "blue", "green", "purple", "orange", "darkred", "cadetblue", "black"]
    for i, (fid, g) in enumerate(prof.sort_values("FullDate").groupby("FloatId")):
        color = palette[i % len(palette)]
        pts = g[["Latitude", "Longitude"]].values.tolist()
        # split the line where a float crosses the dateline (otherwise it is drawn across the world)
        segments, cur = [], []
        for pt in pts:
            if cur and abs(pt[1] - cur[-1][1]) > 180:
                segments.append(cur)
                cur = []
            cur.append(pt)
        segments.append(cur)
        for seg in segments:
            if len(seg) < 2:  # a single point is not a line
                continue
            folium.PolyLine(seg, color=color, weight=2, opacity=0.7, tooltip=f"Float {fid}").add_to(m)
        for _, r in g.iterrows():
            folium.CircleMarker([r.Latitude, r.Longitude], radius=3, color=color, fill=True,
                                tooltip=f"{fid} cycle {r.CycleNumber} | {r.FullDate} | "
                                        f"{r.AvgTempC:.1f} °C").add_to(m)
        # the float ID at the start of its track, so a track can be identified at any zoom
        start = g.sort_values("FullDate").iloc[0]
        folium.Marker([start.Latitude, start.Longitude],
                      icon=folium.DivIcon(html=f'<div style="font:600 11px/1.1 Segoe UI,Arial;'
                                               f'color:{color};text-shadow:0 0 2px #fff,0 0 2px #fff">'
                                               f'{fid}</div>'),
                      tooltip=f"Float {fid} start").add_to(m)
    if regional:  # zoom to the selected tracks (a mean centre can land far from the floats)
        m.fit_bounds([[prof["Latitude"].min(), prof["Longitude"].min()],
                      [prof["Latitude"].max(), prof["Longitude"].max()]], padding=(20, 20))
    html = m._repr_html_()  # our own map HTML (no user input), safe to embed
    if hasattr(st, "iframe"):  # newer Streamlit
        st.iframe(html, height=480)
    else:  # older Streamlit
        components.html(html, height=480)
    if not regional:
        st.caption("Tracks span several ocean basins. Pick one float in the sidebar to zoom its track.")

# ---- temperature vs depth (depth axis reversed: surface on top)
with right:
    st.subheader("Temperature vs depth")
    prof_depth = (dep.assign(wT=dep["AvgTempC"] * dep["TempN"])
                  .groupby("PressureBin", as_index=False)
                  .agg(wT=("wT", "sum"), n=("TempN", "sum")))
    prof_depth["Temperature (°C)"] = prof_depth["wT"] / prof_depth["n"]
    fig = px.line(prof_depth, x="Temperature (°C)", y="PressureBin", markers=True)
    fig.update_yaxes(autorange="reversed", title="Pressure / depth (dbar)")
    st.plotly_chart(fig, width="stretch")

st.subheader("Average by depth layer and year")
layer = (dep.assign(wT=dep["AvgTempC"] * dep["TempN"], wS=dep["AvgSalinity"] * dep["SalN"])
         .groupby(["DepthLayerKey", "LayerName", "Year"], as_index=False)
         .agg(wT=("wT", "sum"), wS=("wS", "sum"), Readings=("Readings", "sum"),
              TempN=("TempN", "sum"), SalN=("SalN", "sum")))
layer["AvgTempC"] = (layer["wT"] / layer["TempN"]).round(2)
layer["AvgSalinity"] = (layer["wS"] / layer["SalN"]).round(2)
st.dataframe(layer.sort_values(["Year", "DepthLayerKey"])[
    ["Year", "LayerName", "AvgTempC", "AvgSalinity", "Readings"]],
    width="stretch", hide_index=True)
