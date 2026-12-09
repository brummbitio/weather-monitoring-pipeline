"""
DAG: weather_batch_daily
Schedule: Daily at 01:00 WIB (0 1 * * *, Asia/Jakarta)
Fetches 7-day forecast + 7-day archive window (H-11..H-5), validates raw files,
runs PySpark batch transformation, computes daily aggregation, evaluates 24h
extreme weather alerts, runs DQ-12 report, and sends Telegram summary.
"""

import json
import uuid
from datetime import datetime, timedelta, timezone

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from common_utils import (
    ARCHIVE_URL,
    FORECAST_URL,
    HOURLY_VARS,
    MINIO_BUCKET,
    WIB_OFFSET,
    compute_daily_aggregation,
    fetch_and_store_raw,
    get_active_locations,
    get_pg_conn,
    get_s3_client,
    log_json,
    on_failure_callback,
    run_spark_batch_hourly,
    send_telegram,
)

LOCAL_TZ = pendulum.timezone("Asia/Jakarta")

DEFAULT_ARGS = {
    "owner": "weather-pipeline",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": on_failure_callback,
}


def task_fetch_forecast(**context):
    now_utc = datetime.now(timezone.utc)
    issued_date = (now_utc + WIB_OFFSET).strftime("%Y-%m-%d")
    ts_tag = now_utc.strftime("%Y%m%dT%H%M%SZ")
    keys = []
    for loc in get_active_locations():
        s3_key = f"raw/forecast/issued_date={issued_date}/location_code={loc['location_code']}/forecast_{ts_tag}.json"
        params = {
            "latitude": loc["latitude"],
            "longitude": loc["longitude"],
            "hourly": HOURLY_VARS,
            "forecast_days": 7,
        }
        keys.append(fetch_and_store_raw("FORECAST", FORECAST_URL, params, loc, s3_key))
    return keys


def task_fetch_archive_window(**context):
    now_utc = datetime.now(timezone.utc)
    today_wib = (now_utc + WIB_OFFSET).date()
    start_dt = today_wib - timedelta(days=11)
    end_dt = today_wib - timedelta(days=5)
    ts_tag = now_utc.strftime("%Y%m%dT%H%M%SZ")
    keys = []
    for loc in get_active_locations():
        s3_key = (
            f"raw/archive/location_code={loc['location_code']}/year={start_dt.year}/"
            f"archive_{start_dt.isoformat()}_{end_dt.isoformat()}_{ts_tag}.json"
        )
        params = {
            "latitude": loc["latitude"],
            "longitude": loc["longitude"],
            "start_date": start_dt.isoformat(),
            "end_date": end_dt.isoformat(),
            "hourly": HOURLY_VARS,
        }
        keys.append(fetch_and_store_raw("ARCHIVE", ARCHIVE_URL, params, loc, s3_key))
    return keys


def task_validate_raw(**context):
    ti = context["ti"]
    forecast_keys = ti.xcom_pull(task_ids="fetch_forecast") or []
    archive_keys = ti.xcom_pull(task_ids="fetch_archive_window") or []
    s3 = get_s3_client()
    for key in forecast_keys + archive_keys:
        body = json.loads(s3.get_object(Bucket=MINIO_BUCKET, Key=key)["Body"].read().decode("utf-8"))
        if body.get("utc_offset_seconds") != 0:
            raise ValueError(f"DQ-10 violation in {key}: utc_offset_seconds != 0")
        if "hourly" not in body or "hourly_units" not in body:
            raise ValueError(f"DQ-01 violation in {key}: missing hourly or hourly_units")
    log_json("airflow", "INFO", "validate_raw_ok", f"Validated {len(forecast_keys) + len(archive_keys)} raw JSON files")


def task_transform_load_hourly(**context):
    ti = context["ti"]
    forecast_keys = ti.xcom_pull(task_ids="fetch_forecast") or []
    archive_keys = ti.xcom_pull(task_ids="fetch_archive_window") or []
    run_spark_batch_hourly("FORECAST", forecast_keys, "weather_batch_daily")
    run_spark_batch_hourly("ARCHIVE", archive_keys, "weather_batch_daily")


def task_aggregate_daily(**context):
    compute_daily_aggregation()
    log_json("airflow", "INFO", "aggregate_daily_ok", "Updated weather.agg_weather_daily")


def task_evaluate_alerts(**context):
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO weather.alert_event
                (location_id, threshold_id, observed_value, window_start_utc, window_end_utc, source_table)
            SELECT
                a.location_id,
                t.threshold_id,
                a.total_precipitation_mm AS observed_value,
                (d.full_date::TIMESTAMP AT TIME ZONE 'Asia/Jakarta') AS window_start_utc,
                ((d.full_date + INTERVAL '1 day')::TIMESTAMP AT TIME ZONE 'Asia/Jakarta') AS window_end_utc,
                'agg_weather_daily'
            FROM weather.agg_weather_daily a
            JOIN weather.dim_date d ON d.date_key = a.date_key
            JOIN weather.dim_alert_threshold t
              ON t.window_hours = 24
             AND t.metric = 'PRECIPITATION'
             AND a.total_precipitation_mm >= t.min_value
            WHERE d.full_date >= CURRENT_DATE - INTERVAL '14 days'
            ON CONFLICT (location_id, threshold_id, window_start_utc) DO UPDATE SET
                observed_value   = EXCLUDED.observed_value,
                triggered_at_utc = now()
            """
        )
        conn.commit()
    log_json("airflow", "INFO", "evaluate_alerts_ok", "Evaluated 24h precipitation alert thresholds")


def task_dq_report(**context):
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*), COUNT(*) FILTER (WHERE NOT is_complete)
            FROM weather.agg_weather_daily a
            JOIN weather.dim_date d ON d.date_key = a.date_key
            WHERE a.basis = 'ARCHIVE'
              AND d.full_date >= CURRENT_DATE - INTERVAL '14 days'
            """
        )
        checked, failed = cur.fetchone()
        checked = checked or 0
        failed = failed or 0

        cur.execute(
            """
            INSERT INTO ops.ops_pipeline_run
                (run_id, pipeline, task, started_at_utc, ended_at_utc, status, rows_in, rows_out, rows_rejected)
            VALUES (%s, 'weather_batch_daily', 'dq_report', %s, now(), 'SUCCESS', %s, %s, %s)
            """,
            (run_id, started_at, checked, checked - failed, failed),
        )
        cur.execute(
            """
            INSERT INTO ops.ops_dq_result
                (run_id, rule_id, target_table, rows_checked, rows_failed, passed)
            VALUES (%s, 'DQ-12', 'weather.agg_weather_daily', %s, %s, %s)
            """,
            (run_id, checked, failed, failed == 0),
        )
        conn.commit()
    log_json("airflow", "INFO", "dq_report_ok", f"DQ-12 checked={checked} incomplete={failed}", run_id=run_id)


def task_notify_success(**context):
    ts = (datetime.now(timezone.utc) + WIB_OFFSET).strftime("%Y-%m-%d %H:%M WIB")
    send_telegram(f"[OK] weather_batch_daily selesai pada {ts}.")


with DAG(
    dag_id="weather_batch_daily",
    default_args=DEFAULT_ARGS,
    description="Daily forecast + 7-day archive window ETL and aggregation",
    schedule="0 1 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    tags=["weather", "batch"],
) as dag:
    t_forecast = PythonOperator(task_id="fetch_forecast", python_callable=task_fetch_forecast)
    t_archive = PythonOperator(task_id="fetch_archive_window", python_callable=task_fetch_archive_window)
    t_validate = PythonOperator(task_id="validate_raw", python_callable=task_validate_raw)
    t_transform = PythonOperator(task_id="transform_load_hourly", python_callable=task_transform_load_hourly)
    t_agg = PythonOperator(task_id="aggregate_daily", python_callable=task_aggregate_daily)
    t_alerts = PythonOperator(task_id="evaluate_alerts", python_callable=task_evaluate_alerts)
    t_dq = PythonOperator(task_id="dq_report", python_callable=task_dq_report)
    t_notify = PythonOperator(task_id="notify_success", python_callable=task_notify_success)

    [t_forecast, t_archive] >> t_validate >> t_transform >> t_agg >> [t_alerts, t_dq] >> t_notify
