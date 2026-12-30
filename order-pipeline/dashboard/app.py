"""Step 7. The public dashboard. Reads only the small summary tables that scripts/publish.py wrote.

On your machine:   streamlit run dashboard/app.py      (uses CLOUD_DSN from .streamlit/secrets.toml)
"""
import altair as alt
import pandas as pd
import psycopg
import streamlit as st

BLUE, GRAY = "#2f6fd0", "#9aa4b2"
st.set_page_config(page_title="Order pipeline", layout="wide")


@st.cache_data(ttl=600)             # ask the database at most once in ten minutes, so the free quota lasts
def table(name):
    with psycopg.connect(st.secrets["CLOUD_DSN"], connect_timeout=20) as db:
        cursor = db.execute(f"SELECT * FROM shop.{name}")
        frame = pd.DataFrame(cursor.fetchall(), columns=[c.name for c in cursor.description])
    for column in frame.columns:
        if name != "published" and column not in ("date_day", "category", "status", "problem", "year_month", "loaded_hour", "is_weekend"):
            frame[column] = pd.to_numeric(frame[column])
    return frame


try:
    daily, category, status = table("daily_sales"), table("daily_category"), table("order_status")
    quarantine, health, published = table("quarantine"), table("pipeline_health"), table("published").iloc[0]
except psycopg.Error:
    st.error("The database is not reachable right now. It sleeps when nobody visits: reload the page in a few seconds.")
    st.stop()

daily["date_day"] = pd.to_datetime(daily["date_day"])
category["date_day"] = pd.to_datetime(category["date_day"])
last = daily["date_day"].max()

st.title("Online shop: orders, almost live")
st.caption(f"PostgreSQL → Debezium → Kafka → warehouse → dbt → Airflow. Real orders of the public Olist dataset, replayed day by day. "
           f"Shop calendar: {last:%d %b %Y}. Published: {published['published_at']:%d %b %Y %H:%M}.")

days = st.segmented_control("Period", [30, 90, 180], default=90, format_func=lambda n: f"{n} days") or 90
now = daily[daily["date_day"] > last - pd.Timedelta(days=days)]
before = daily[(daily["date_day"] <= last - pd.Timedelta(days=days)) & (daily["date_day"] > last - pd.Timedelta(days=2 * days))]


def change(a, b, enough=len(before) == days):
    return f"{(a / b - 1) * 100:+.1f}%" if enough and b else None


sold = lambda d: (d["orders"] - d["canceled"]).sum()
cards = st.columns(4)
cards[0].metric("GMV (BRL)", f"{now['gmv'].sum():,.0f}", change(now["gmv"].sum(), before["gmv"].sum()))
cards[1].metric("Orders", f"{now['orders'].sum():,}", change(now["orders"].sum(), before["orders"].sum()))
cards[2].metric("Average order (BRL)", f"{now['gmv'].sum() / max(sold(now), 1):,.2f}")
cards[3].metric("Delivered late", f"{now['delivered_late'].sum() / max(now['delivered'].sum(), 1) * 100:.1f}%", help="Share of the delivered orders that came after the promised date")

st.subheader("GMV per day")
base = alt.Chart(now).encode(x=alt.X("date_day:T", title=None))
line = now.assign(week=now["gmv"].rolling(7, min_periods=7).mean()).dropna(subset=["week"])
st.altair_chart(
    base.mark_bar(color=GRAY, opacity=0.45).encode(y=alt.Y("gmv:Q", title="BRL"), tooltip=["date_day:T", alt.Tooltip("gmv:Q", format=",.0f"), "orders:Q"])
    + alt.Chart(line).mark_line(color=BLUE, strokeWidth=3).encode(x="date_day:T", y="week:Q"), use_container_width=True)
st.caption("Bars: one day. Line: average of the last 7 days.")

left, right = st.columns(2)
left.subheader("Top categories")
top = (category[category["date_day"] > last - pd.Timedelta(days=days)].groupby("category", as_index=False)["gmv"].sum().nlargest(10, "gmv"))
left.altair_chart(alt.Chart(top).mark_bar(color=BLUE).encode(x=alt.X("gmv:Q", title="GMV, BRL"), y=alt.Y("category:N", sort="-x", title=None),
                                                             tooltip=["category", alt.Tooltip("gmv:Q", format=",.0f")]), use_container_width=True)
right.subheader("Orders by status")
order = ["created", "approved", "shipped", "delivered", "canceled", "unavailable"]
right.altair_chart(alt.Chart(status).mark_bar(color=BLUE).encode(x=alt.X("orders:Q", title="Orders"), y=alt.Y("status:N", sort=order, title=None),
                                                                 tooltip=["status", alt.Tooltip("orders:Q", format=",")]), use_container_width=True)

st.subheader("Is the pipeline healthy?")
a, b, c = st.columns(3)
if len(health):
    newest = health.sort_values("loaded_hour").iloc[-1]
    a.metric("Delay, median", f"{newest['delay_median_s']:.1f} s", help="From the commit in the shop's database to the warehouse, last hour with changes")
    b.metric("Changes in that hour", f"{int(newest['events']):,}")
c.metric("Orders in quarantine", int(quarantine["orders"].sum()))
if len(quarantine):
    st.dataframe(quarantine, hide_index=True)
