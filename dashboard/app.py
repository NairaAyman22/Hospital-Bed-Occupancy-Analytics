import streamlit as st
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
from contextlib import closing

st.set_page_config(page_title="Hospital Analytics", layout="wide")
st.title("Hospital Bed Occupancy Analytics")

DEPARTMENTS = ["ICU", "ER", "OPD", "SURGERY"]
COLORS = {"ICU": "#D95F59", "ER": "#547FA6", "OPD": "#55A68C", "SURGERY": "#D9AC62"}


def load_data(table):
    with closing(psycopg2.connect(host="localhost", port=5432, database="hospital_analytics", user="hospital_user", password="hospital_pass")) as conn:
        with conn.cursor() as cursor:
            cursor.execute(f"SELECT * FROM {table}")
            return pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])

st.sidebar.header("Dashboard Settings")

selected = st.sidebar.multiselect("Departments", DEPARTMENTS, default=DEPARTMENTS)
live = st.sidebar.toggle("Live Updates", value=True)
st.sidebar.button("Refresh Data")
history = st.sidebar.selectbox("Occupancy History", ["All Snapshots", "Last 10", "Last 30"])
st.sidebar.caption("Disable Live Updates during animation playback.")

@st.fragment(run_every=5 if live else None)
def dashboard():

    if not selected:
        st.warning("Select at least one department.")
        return

    def read(table):
        df = load_data(table)
        return df[df["department"].isin(selected)].copy()

    occupancy = read("bed_occupancy")
    daily = read("admissions_daily")
    hourly = read("admissions_hourly")
    waiting = read("waiting_department")
    waiting_hourly = read("waiting_hourly")
    waiting_alerts = read("waiting_alerts")
    alerts = read("occupancy_alerts")

    occupancy = occupancy.sort_values(["snapshot_time", "snapshot_id"])
    latest = occupancy.drop_duplicates("department", keep="last")

    a, b, c, d, e, f = st.columns(6)

    a.metric("Total Beds", int(latest["total_beds"].sum()))
    b.metric("Occupied Beds", int(latest["occupied_beds"].sum()))
    c.metric("Available Beds", int(latest["available_beds"].sum()))
    d.metric("Maintenance Beds", int(latest["maintenance_beds"].sum()))
    e.metric("Admissions", int(daily["admissions"].sum()))
    f.metric("Discharges", int(daily["discharges"].sum()))

    tab1, tab2, tab3, tab4 = st.tabs(["Bed Occupancy", "Patient Flow", "Waiting Time", "Alerts"])

    with tab1:
        if occupancy.empty:
            st.info("No occupancy data available.")
        else:
            st.subheader("Current Occupancy")
            gauges = st.columns(len(latest))

            for i, row in enumerate(latest.itertuples()):
                fig = go.Figure(go.Indicator(
                    mode="gauge+number", value=row.usable_occupancy_pct,
                    number={"suffix": "%"}, title={"text": row.department},
                    gauge={"axis": {"range": [0, 100]},
                           "bar": {"color": COLORS[row.department]},
                           "threshold": {"value": row.threshold_pct, "line": {"color": "red", "width": 3}}}
                ))
                fig.update_layout(height=230, margin=dict(t=50, b=10))
                gauges[i].plotly_chart(fig, use_container_width=True)

            if history != "All Snapshots":
                ids = occupancy["snapshot_id"].drop_duplicates().tail(10 if history == "Last 10" else 30)
                occupancy = occupancy[occupancy["snapshot_id"].isin(ids)].copy()

            occupancy["frame"] = occupancy["snapshot_time"].astype(str) + " | " + occupancy["snapshot_id"].str[:8]

            left, right = st.columns(2)

            fig = px.bar(occupancy, x="department", y="usable_occupancy_pct", color="department", color_discrete_map=COLORS, animation_frame="frame", animation_group="department", range_y=[0, 100], title="Occupancy Animation")
            fig.add_hline(y=75, line_dash="dash", line_color="red")
            left.plotly_chart(fig, use_container_width=True)

            fig = px.scatter(occupancy, x="available_beds", y="usable_occupancy_pct", size="total_beds", color="department", color_discrete_map=COLORS, animation_frame="frame", animation_group="department", range_x=[0, int(occupancy["total_beds"].max()) + 10], range_y=[0, 100], size_max=45, title="Bed Availability Animation")
            right.plotly_chart(fig, use_container_width=True)

            fig = px.line(occupancy, x="snapshot_time", y="usable_occupancy_pct", color="department", color_discrete_map=COLORS, markers=True, title="Occupancy Over Time")
            fig.add_hline(y=75, line_dash="dash", line_color="red")
            st.plotly_chart(fig, use_container_width=True)

    with tab2:
        st.plotly_chart(px.bar(daily, x="day", y=["admissions", "discharges"], barmode="group", facet_col="department", title="Daily Admissions and Discharges"), use_container_width=True)

        st.plotly_chart(px.line(hourly.sort_values("hour"), x="hour", y="admissions", color="department", markers=True, color_discrete_map=COLORS, title="Hourly Admissions"), use_container_width=True)

        if not hourly.empty:
            heatmap = hourly.pivot(index="department", columns="hour", values="admissions").reindex(columns=range(24)).fillna(0)
            st.plotly_chart(px.imshow(heatmap, text_auto=True, aspect="auto", color_continuous_scale="Blues", title="Peak Admission Hours"), use_container_width=True)

        st.subheader("Department Peak Times")
        st.dataframe(read("peak_times"), use_container_width=True, hide_index=True)

    with tab3:
        left, right = st.columns(2)
        left.plotly_chart(px.bar(waiting, x="department", y="avg_wait", color="department", color_discrete_map=COLORS, title="Average Waiting Time"), use_container_width=True)
        right.plotly_chart(px.bar(waiting, x="department", y=["min_wait", "max_wait"], barmode="group", title="Minimum and Maximum Wait"), use_container_width=True)

        st.plotly_chart(px.line(waiting_hourly.sort_values("hour"), x="hour", y="avg_wait", color="department", color_discrete_map=COLORS, markers=True, title="Hourly Waiting Time"), use_container_width=True)
        st.dataframe(waiting, use_container_width=True, hide_index=True)

    with tab4:
        st.subheader("Current Occupancy Alerts")
        for row in latest.itertuples():
            if row.occupancy_status == "HIGH_OCCUPANCY":
                st.error(f"{row.department}: {row.usable_occupancy_pct}% occupancy")
        st.subheader("Staffing Alerts")
        for row in waiting_alerts.itertuples():
            message = f"{row.department}: {row.alert} ({row.long_wait_percent}%)"

            if row.alert == "NEEDS MORE STAFF":
                st.warning(message)
            else:
                st.success(message)

        st.subheader("Occupancy Alert History")
        st.dataframe(alerts, use_container_width=True, hide_index=True)

dashboard()