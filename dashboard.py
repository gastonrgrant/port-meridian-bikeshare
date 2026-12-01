"""Live operations view for Port Meridian Bikeshare.

The page reads Postgres only. Minute stats and drain alerts are already
computed by their consumers. A fragment reruns every 3 seconds, so the
numbers move without a reload.
"""

import os
from datetime import datetime, timedelta

import pandas as pd
import streamlit as st

from bikeshare.anomaly import WINDOW_SECONDS
from bikeshare.db import connect, ensure_schema

st.set_page_config(
    page_title="Port Meridian Bikeshare",
    page_icon="🚲",
    layout="wide",
)


def resolve_database_url() -> str:
    try:
        secret = st.secrets.get("DATABASE_URL")
    except Exception:
        secret = None
    if secret:
        os.environ["DATABASE_URL"] = secret
        return secret
    from bikeshare.config import database_url

    return database_url()


def query_df(conn, sql: str) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql)
        columns = [item.name for item in cur.description]
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=columns)


def one(conn, sql: str):
    with conn.cursor() as cur:
        cur.execute(sql)
        row = cur.fetchone()
    return row[0] if row else None


def as_local(series: pd.Series) -> pd.Series:
    stamps = pd.to_datetime(series, utc=True)
    return stamps.dt.tz_convert(datetime.now().astimezone().tzinfo)


@st.fragment(run_every=timedelta(seconds=3))
def live() -> None:
    resolve_database_url()
    try:
        conn = connect()
        ensure_schema(conn)
    except Exception as exc:
        st.error(f"Cannot reach the database. {exc}")
        return

    total = int(one(conn, "SELECT COUNT(*) FROM trips") or 0)
    recent = int(
        one(
            conn,
            "SELECT COUNT(*) FROM trips WHERE event_time > NOW() - INTERVAL '5 minutes'",
        )
        or 0
    )
    avg_duration = one(
        conn,
        "SELECT AVG(duration_min) FROM trips WHERE event_time > NOW() - INTERVAL '15 minutes'",
    )
    draining = int(
        one(
            conn,
            """
            SELECT COUNT(DISTINCT start_station) FROM station_anomalies
            WHERE detected_at > NOW() - INTERVAL '10 minutes'
            """,
        )
        or 0
    )

    st.title("Port Meridian Bikeshare")
    st.caption(
        "Dispatchers watch trips as they end. This page refreshes every 3 seconds "
        "from Postgres. Minute totals and station alerts are computed on the stream."
    )

    if total == 0:
        st.info(
            "No trips yet. Start the producer and the three consumers, "
            "and rows will show up here within a few seconds."
        )
        conn.close()
        return

    metrics = st.columns(4)
    metrics[0].metric("Trips stored", f"{total:,}")
    metrics[1].metric("Trips in last 5 minutes", f"{recent:,}")
    metrics[2].metric(
        "Average duration",
        f"{float(avg_duration):.1f} min" if avg_duration is not None else "—",
    )
    metrics[3].metric("Stations draining", f"{draining}")

    minute_stats = query_df(
        conn,
        """
        SELECT minute_start, neighborhood, trip_count
        FROM minute_stats
        WHERE minute_start > NOW() - INTERVAL '20 minutes'
        ORDER BY minute_start
        """,
    )
    by_neighborhood = query_df(
        conn,
        """
        SELECT neighborhood, COUNT(*) AS trips
        FROM trips
        WHERE event_time > NOW() - INTERVAL '15 minutes'
        GROUP BY neighborhood
        ORDER BY trips DESC
        """,
    )
    by_bike = query_df(
        conn,
        """
        SELECT bike_type, AVG(duration_min) AS avg_duration_min
        FROM trips
        WHERE event_time > NOW() - INTERVAL '15 minutes'
        GROUP BY bike_type
        ORDER BY bike_type
        """,
    )
    alert_scores = query_df(
        conn,
        """
        SELECT start_station, MAX(z_score) AS z_score
        FROM station_anomalies
        WHERE detected_at > NOW() - INTERVAL '15 minutes'
        GROUP BY start_station
        ORDER BY z_score DESC
        """,
    )
    recent_alerts = query_df(
        conn,
        """
        SELECT detected_at, start_station, neighborhood,
               window_departures, baseline_departures, z_score
        FROM station_anomalies
        WHERE detected_at > NOW() - INTERVAL '15 minutes'
        ORDER BY detected_at DESC
        LIMIT 8
        """,
    )
    conn.close()

    left, right = st.columns(2)
    with left:
        st.subheader("Trips per minute")
        st.caption("From the minute-stats consumer, upserted while the stream runs.")
        if minute_stats.empty:
            st.info("The first minute bucket has not been written yet.")
        else:
            minute_stats["minute"] = as_local(minute_stats["minute_start"]).dt.strftime("%H:%M")
            pivot = minute_stats.pivot_table(
                index="minute",
                columns="neighborhood",
                values="trip_count",
                aggfunc="sum",
                fill_value=0,
            )
            st.line_chart(pivot, height=280)
    with right:
        st.subheader("Where trips start")
        st.caption("Last 15 minutes, by neighborhood.")
        if by_neighborhood.empty:
            st.info("No trips in the last 15 minutes.")
        else:
            by_neighborhood = by_neighborhood.rename(columns={"trips": "Trips"})
            st.bar_chart(by_neighborhood, x="neighborhood", y="Trips", height=280)

    left, right = st.columns(2)
    with left:
        st.subheader("How long a ride takes")
        st.caption("Average minutes by bike type over the last 15 minutes.")
        if by_bike.empty:
            st.info("No trips in the last 15 minutes.")
        else:
            by_bike["Minutes"] = by_bike["avg_duration_min"].astype(float).round(1)
            st.bar_chart(by_bike, x="bike_type", y="Minutes", height=280)
    with right:
        st.subheader("Stations draining faster than usual")
        st.caption(
            f"Each bar is a station whose last {WINDOW_SECONDS} seconds of departures "
            "rose above its own running baseline."
        )
        if alert_scores.empty:
            st.info(
                "No drain alert yet. A dock pulse usually crosses the line "
                "within a minute of the producer starting."
            )
        else:
            alert_scores["Z-score"] = alert_scores["z_score"].astype(float)
            st.bar_chart(alert_scores, x="start_station", y="Z-score", height=280)

    st.subheader("Recent drain alerts")
    if recent_alerts.empty:
        st.caption("Alerts land in station_anomalies as the detector scores the stream.")
    else:
        recent_alerts["detected_at"] = as_local(recent_alerts["detected_at"]).dt.strftime("%H:%M:%S")
        recent_alerts = recent_alerts.rename(
            columns={
                "detected_at": "When",
                "start_station": "Station",
                "neighborhood": "Neighborhood",
                "window_departures": f"Departures in {WINDOW_SECONDS}s",
                "baseline_departures": "Baseline",
                "z_score": "Z-score",
            }
        )
        st.dataframe(recent_alerts, hide_index=True, width="stretch")


live()
