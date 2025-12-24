import os
import clickhouse_connect
import plotly.express as px
import streamlit as st
from streamlit_autorefresh import st_autorefresh
from dotenv import load_dotenv


def get_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "localhost"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "default"),
        password=os.getenv("CLICKHOUSE_PASSWORD", ""),
        database=os.getenv("CLICKHOUSE_DATABASE", "sensors"),
    )


def query_df(client, sql, params):
    return client.query_df(sql, parameters=params)


def main():
    load_dotenv(override=False)
    st.set_page_config(page_title="Симуляция датчиков", layout="wide")
    st.title("Симуляция датчиков")

    client = get_client()

    window_minutes = 60
    limit_rows = 100
    params = {"window": int(window_minutes), "limit": int(limit_rows)}

    st_autorefresh(interval=3_000, key="auto-refresh-key")


    metrics_sql = """
        SELECT
          count(*) AS total_events,
          countDistinct(sensor_id) AS sensors,
          sum(is_anomaly) AS anomalies
        FROM sensor_events
        WHERE ts >= now() - INTERVAL {window:UInt32} MINUTE
    """
    metrics_df = query_df(client, metrics_sql, params)
    total = int(metrics_df["total_events"].iloc[0]) if not metrics_df.empty else 0
    sensors_cnt = int(metrics_df["sensors"].iloc[0]) if not metrics_df.empty else 0
    anomalies_cnt = int(metrics_df["anomalies"].iloc[0]) if not metrics_df.empty else 0


    rate_df = query_df(
        client,
        """
        SELECT count(*) AS total_1m
        FROM sensor_events
        WHERE ts >= now() - INTERVAL 1 MINUTE
        """,
        {},
    )
    total_1m = int(rate_df["total_1m"].iloc[0]) if not rate_df.empty else 0
    rate = total_1m / 60.0

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("События", f"{total}")
    col2.metric("Сенсоры", f"{sensors_cnt}")
    col3.metric("Аномалии", f"{anomalies_cnt}")
    col4.metric("Ср. частота", f"{rate:.2f} событ./с")

    st.divider()


    types_df = query_df(
        client,
        """
        SELECT DISTINCT sensor_type
        FROM sensor_events
        ORDER BY sensor_type
        """,
        {},
    )
    sensor_types = types_df["sensor_type"].tolist() if not types_df.empty else ["temperature"]
    default_idx = sensor_types.index("temperature") if "temperature" in sensor_types else 0

    st.subheader("Значения датчика")
    selected_type = st.selectbox("Датчик", sensor_types, index=default_idx, key="sensor_type_select")


    line_df = query_df(
        client,
        """
        SELECT
          toStartOfInterval(ts, INTERVAL 1 SECOND) AS t,
          avg(value) AS value
        FROM sensor_events
        WHERE ts >= now() - INTERVAL 3 MINUTE
          AND sensor_type = {sensor_type:String}
          AND is_anomaly = 0
        GROUP BY t
        ORDER BY t
        """,
        {"sensor_type": selected_type},
    )


    anom_df = query_df(
        client,
        """
        SELECT
          ts,
          value
        FROM sensor_anomalies
        WHERE ts >= now() - INTERVAL 3 MINUTE
          AND sensor_type = {sensor_type:String}
        ORDER BY ts
        """,
        {"sensor_type": selected_type},
    )

    if line_df.empty and anom_df.empty:
        st.info("Нет данных за последние 3 минуты для выбранного датчика.")
    else:
        if line_df.empty:
            fallback_df = query_df(
                client,
                """
                SELECT
                  toStartOfInterval(ts, INTERVAL 1 SECOND) AS t,
                  avg(value) AS value
                FROM sensor_events
                WHERE ts >= now() - INTERVAL 3 MINUTE
                  AND sensor_type = {sensor_type:String}
                GROUP BY t
                ORDER BY t
                """,
                {"sensor_type": selected_type},
            )
            fig = px.line(fallback_df, x="t", y="value", labels={"t": "Time", "value": "Value"})
        else:
            fig = px.line(line_df, x="t", y="value", labels={"t": "Time", "value": "Value"})

        if not anom_df.empty:
            fig.add_scatter(
                x=anom_df["ts"],
                y=anom_df["value"],
                mode="markers",
                marker=dict(color="red", size=8),
                showlegend=False,
            )

        fig.update_layout(showlegend=False)
        st.plotly_chart(fig)

    st.divider()

    agg_df = query_df(
        client,
        """
        SELECT
          sensor_type,
          round(avg(value), 3) AS avg_value,
          round(quantile(0.5)(value), 3) AS median_value,
          round(quantile(0.95)(value), 3) AS p95_value,
          count(*) AS cnt
        FROM sensor_events
        WHERE ts >= now() - INTERVAL {window:UInt32} MINUTE
        GROUP BY sensor_type
        ORDER BY sensor_type
        """,
        params,
    )
    st.subheader("По типам датчиков")
    st.dataframe(agg_df)

    st.divider()

    latest_events = query_df(
        client,
        """
        SELECT
          ts,
          sensor_id,
          sensor_type,
          value,
          unit,
          location
        FROM sensor_events
        ORDER BY ts DESC
        LIMIT {limit:UInt32}
        """,
        params,
    )
    st.subheader("Последние события")
    st.dataframe(latest_events, height=320)

    anomalies = query_df(
        client,
        """
        SELECT
          ts,
          sensor_id,
          sensor_type,
          value,
          unit,
          location
        FROM sensor_anomalies
        ORDER BY ts DESC
        LIMIT {limit:UInt32}
        """,
        params,
    )
    st.subheader("Аномалии")
    st.dataframe(anomalies, height=240)


if __name__ == "__main__":
    main()
