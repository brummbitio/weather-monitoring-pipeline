"""
DAG: weather_stream_watchdog
Schedule: Every 5 minutes (*/5 * * * *)
Monitors data freshness (<= 30 minutes) and streaming service health,
sending Telegram alert if data becomes stale.
"""

from datetime import datetime, timedelta

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from common_utils import get_pg_conn, log_json, on_failure_callback, send_telegram

LOCAL_TZ = pendulum.timezone("Asia/Jakarta")

DEFAULT_ARGS = {
    "owner": "weather-pipeline",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=3),
    "on_failure_callback": on_failure_callback,
}


def task_check_freshness(**context):
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT l.location_code,
                   ROUND(EXTRACT(EPOCH FROM (now() - MAX(o.observation_time_utc))) / 60.0, 1) AS lag_min
            FROM weather.dim_location l
            LEFT JOIN weather.fact_weather_observation o ON o.location_id = l.location_id
            WHERE l.is_active = TRUE
            GROUP BY l.location_code
            ORDER BY l.location_code
            """
        )
        rows = cur.fetchall()
    stale = []
    for code, lag in rows:
        if lag is None or float(lag) > 30.0:
            stale.append({"location_code": code.strip(), "lag_min": float(lag) if lag is not None else None})
    log_json("watchdog", "INFO", "freshness_checked", f"Locations={len(rows)} stale={len(stale)}")
    return stale


def task_check_service_health(**context):
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT status, started_at_utc, rows_in, rows_out, rows_rejected
            FROM ops.ops_pipeline_run
            WHERE pipeline = 'stream_current'
            ORDER BY started_at_utc DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
    if not row:
        log_json("watchdog", "WARNING", "no_stream_runs", "No stream_current micro-batch recorded yet")
        return {"healthy": False, "reason": "No stream_current runs recorded"}
    status, started_at, r_in, r_out, r_rej = row
    log_json("watchdog", "INFO", "service_health", f"last_status={status} in={r_in} out={r_out} rej={r_rej}")
    return {"healthy": status == "SUCCESS", "last_status": status}


def task_alert_if_stale(**context):
    ti = context["ti"]
    stale = ti.xcom_pull(task_ids="check_freshness") or []
    health = ti.xcom_pull(task_ids="check_service_health") or {}
    if stale or not health.get("healthy", True):
        msg = f"[WATCHDOG] Streaming alert! Stale locations (>30m): {stale} | Health: {health}"
        log_json("watchdog", "WARNING", "stale_alert", msg)
        send_telegram(msg)
    else:
        log_json("watchdog", "INFO", "watchdog_ok", "All 5 locations fresh and streaming healthy")


with DAG(
    dag_id="weather_stream_watchdog",
    default_args=DEFAULT_ARGS,
    description="Monitors streaming freshness (<=30m) and pipeline health every 5 minutes",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    tags=["weather", "monitoring"],
) as dag:
    t_fresh = PythonOperator(task_id="check_freshness", python_callable=task_check_freshness)
    t_health = PythonOperator(task_id="check_service_health", python_callable=task_check_service_health)
    t_alert = PythonOperator(task_id="alert_if_stale", python_callable=task_alert_if_stale)

    [t_fresh, t_health] >> t_alert
