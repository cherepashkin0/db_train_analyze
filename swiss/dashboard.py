"""Дашборд пунктуальности поездов Швейцарии (читает таблицу daily_stats)."""
import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st

st.set_page_config(page_title="Swiss train punctuality", layout="wide")


@st.cache_data(ttl=600)
def query(sql, params=None):
    with psycopg.connect() as db, db.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])


METRICS = """
    sum(arrivals)::bigint AS arrivals,
    (100.0 * sum(on_time) / nullif(sum(arrivals), 0))::float AS on_time_pct,
    (sum(delay_sum_s) / 60.0 / nullif(sum(arrivals), 0))::float AS avg_delay_min,
    (100.0 * sum(cancelled) / nullif(sum(stops), 0))::float AS cancelled_pct
"""
WHERE = "WHERE day BETWEEN %(first)s AND %(last)s AND category = ANY(%(categories)s)"
COLUMNS = {
    "arrivals": "Arrivals",
    "on_time_pct": st.column_config.NumberColumn("On time %", format="%.1f"),
    "avg_delay_min": st.column_config.NumberColumn("Avg delay, min", format="%.2f"),
    "cancelled_pct": st.column_config.NumberColumn("Cancelled %", format="%.2f"),
}

st.title("Swiss train punctuality")
st.caption("On time = arrived less than 3 minutes late. Only measured arrivals are counted. "
           "Data source: opentransportdata.swiss")

try:
    days = query("SELECT day FROM loaded_days ORDER BY day")
    categories = query(
        "SELECT category FROM daily_stats GROUP BY category ORDER BY sum(arrivals) DESC"
    )
except psycopg.errors.UndefinedTable:
    days = pd.DataFrame()
if days.empty:
    st.info("No data yet. Run the collector first.")
    st.stop()

first_day, last_day = days["day"].iloc[0], days["day"].iloc[-1]
period = st.sidebar.date_input("Period", (first_day, last_day), first_day, last_day)
if len(period) != 2:
    st.stop()
selected = st.sidebar.multiselect(
    "Train types", categories["category"], default=list(categories["category"])
)
if not selected:
    st.stop()
params = {"first": period[0], "last": period[1], "categories": selected}

total = query(f"SELECT {METRICS} FROM daily_stats {WHERE}", params).iloc[0]
if pd.isna(total["on_time_pct"]):
    st.info("No measured arrivals for this selection.")
    st.stop()
one, two, three, four = st.columns(4)
one.metric("Measured arrivals", f"{int(total['arrivals']):,}")
two.metric("On time", f"{total['on_time_pct']:.1f}%")
three.metric("Average delay", f"{total['avg_delay_min']:.2f} min")
four.metric("Cancelled stops", f"{total['cancelled_pct']:.2f}%")

by_day = query(f"SELECT day, {METRICS} FROM daily_stats {WHERE} GROUP BY day ORDER BY day", params)
st.subheader("On time by day, %")
st.plotly_chart(
    px.line(by_day, x="day", y="on_time_pct", markers=True,
            labels={"day": "", "on_time_pct": "On time %"}),
    use_container_width=True,
)

st.subheader("By train type")
by_type = query(
    f"SELECT category, {METRICS} FROM daily_stats {WHERE} "
    "GROUP BY category ORDER BY arrivals DESC",
    params,
)
st.dataframe(by_type, hide_index=True, use_container_width=True, column_config=COLUMNS)

st.subheader("Worst stations")
minimum = st.slider("Minimum arrivals in the period", 50, 10000, 1000, 50)
stations = query(
    f"SELECT station, {METRICS} FROM daily_stats {WHERE} GROUP BY station "
    "HAVING sum(arrivals) >= %(minimum)s ORDER BY on_time_pct LIMIT 25",
    {**params, "minimum": minimum},
)
st.dataframe(stations, hide_index=True, use_container_width=True, column_config=COLUMNS)
