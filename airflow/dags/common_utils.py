"""
Shared helpers for Airflow DAGs: PostgreSQL, MinIO, Open-Meteo fetch,
structured JSON logging, Spark job runner, and Telegram notifications.
"""

import json
import os
import subprocess
import time
from datetime import datetime, timedelta, timezone

import boto3
import psycopg2
import requests

WIB_OFFSET = timedelta(hours=7)
HOURLY_VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code"
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "weather-lake")
FORECAST_URL = os.getenv("OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast")
ARCHIVE_URL = os.getenv("OPEN_METEO_ARCHIVE_URL", "https://archive-api.open-meteo.com/v1/archive")


def log_json(component, level, event, message, run_id=None, location_code=None, duration_ms=None, error=None):
    payload = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "component": component,
        "run_id": run_id,
        "location_code": location_code,
        "event": event,
        "message": message,
        "duration_ms": duration_ms,
        "error": error,
    }
    print(json.dumps(payload, ensure_ascii=False), flush=True)


def get_pg_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "weather_dw"),
        user=os.getenv("ETL_WRITER_USER", "etl_writer"),
        password=os.getenv("ETL_WRITER_PASSWORD", ""),
    )


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.getenv("MINIO_ETL_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "minioadmin")),
        aws_secret_access_key=os.getenv("MINIO_ETL_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", "")),
        region_name="us-east-1",
    )


def get_active_locations():
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT location_id, location_code, location_name, latitude, longitude
            FROM weather.dim_location
            WHERE is_active = TRUE
            ORDER BY location_id
            """
        )
        return [
            {
                "location_id": r[0],
                "location_code": r[1].strip(),
                "location_name": r[2],
                "latitude": float(r[3]),
                "longitude": float(r[4]),
            }
            for r in cur.fetchall()
        ]


def log_api_request(endpoint, location_id, attempt, http_status, success, latency_ms, api_gen_ms, error_msg, raw_path):
    with get_pg_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ops.ops_api_request_log
                (component, endpoint, location_id, attempt, http_status,
                 success, latency_ms, api_generation_ms, error_message, raw_path)
            VALUES ('BATCH', %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                endpoint,
                location_id,
                attempt,
                http_status,
                success,
                latency_ms,
                api_gen_ms,
                (error_msg or "")[:200] if error_msg else None,
                raw_path,
            ),
        )
        conn.commit()


def send_telegram(text):
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        log_json("airflow", "INFO", "telegram_skipped", f"Telegram not configured; message: {text}")
        return
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=10,
        )
        if resp.status_code != 200:
            log_json("airflow", "WARNING", "telegram_error", f"HTTP {resp.status_code}: {resp.text[:120]}")
    except Exception as exc:
        log_json("airflow", "WARNING", "telegram_exception", "Failed sending Telegram notification", error=str(exc))


def on_failure_callback(context):
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown_dag"
    task_id = ti.task_id if ti else "unknown_task"
    exc = context.get("exception")
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    msg = f"[ALERT] Airflow Failure\nDAG: {dag_id}\nTask: {task_id}\nTime: {ts}\nError: {str(exc)[:250]}"
    log_json("airflow", "ERROR", "task_failed", msg)
    send_telegram(msg)


def fetch_and_store_raw(endpoint, url, params, loc, s3_key):
    s3 = get_s3_client()
    backoffs = [2, 4, 8]
    max_attempts = len(backoffs) + 1
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        t0 = time.monotonic()
        http_status = None
        try:
            resp = requests.get(url, params=params, timeout=30)
            latency_ms = int((time.monotonic() - t0) * 1000)
            http_status = resp.status_code
            if http_status == 200:
                body = resp.json()
                s3.put_object(
                    Bucket=MINIO_BUCKET,
                    Key=s3_key,
                    Body=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                    ContentType="application/json",
                )
                raw_uri = f"s3://{MINIO_BUCKET}/{s3_key}"
                log_api_request(
                    endpoint,
                    loc["location_id"],
                    attempt,
                    200,
                    True,
                    latency_ms,
                    body.get("generationtime_ms"),
                    None,
                    raw_uri,
                )
                return s3_key

            log_api_request(endpoint, loc["location_id"], attempt, http_status, False, latency_ms, None, resp.text[:150], None)
            if http_status == 400:
                resp.raise_for_status()
            last_exc = RuntimeError(f"HTTP {http_status}: {resp.text[:150]}")
        except requests.RequestException as exc:
            latency_ms = int((time.monotonic() - t0) * 1000)
            log_api_request(endpoint, loc["location_id"], attempt, http_status, False, latency_ms, None, str(exc), None)
            last_exc = exc

        if attempt < max_attempts:
            time.sleep(backoffs[attempt - 1])
    raise last_exc


def run_spark_batch_hourly(source, raw_keys, pipeline_name):
    if not raw_keys:
        return
    env = os.environ.copy()
    env["PYTHONPATH"] = "/opt/spark-apps"
    cmd = [
        "python",
        "/opt/spark-apps/jobs/batch_hourly.py",
        "--source",
        source,
        "--raw-keys",
        ",".join(raw_keys),
        "--pipeline",
        pipeline_name,
    ]
    res = subprocess.run(cmd, env=env, capture_output=True, text=True)
    if res.stdout:
        print(res.stdout)
    if res.stderr:
        print(res.stderr)
    if res.returncode != 0:
        raise RuntimeError(f"Spark batch_hourly ({source}) failed with exit code {res.returncode}")


def compute_daily_aggregation():
    """Upsert weather.agg_weather_daily from ARCHIVE hourly + recent OBSERVATION streaming."""
    with get_pg_conn() as conn, conn.cursor() as cur:
        # 1. From ARCHIVE (preferred source once available)
        cur.execute(
            """
            INSERT INTO weather.agg_weather_daily
                (location_id, date_key, avg_temperature_c, min_temperature_c, max_temperature_c,
                 avg_humidity_pct, total_precipitation_mm, rainy_hours, max_wind_speed_kmh,
                 worst_weather_code, hours_available, is_complete, basis, updated_at_utc)
            SELECT
                h.location_id,
                h.date_key,
                ROUND(AVG(h.temperature_c)::NUMERIC, 2),
                ROUND(MIN(h.temperature_c)::NUMERIC, 2),
                ROUND(MAX(h.temperature_c)::NUMERIC, 2),
                ROUND(AVG(h.relative_humidity_pct)::NUMERIC, 2),
                ROUND(COALESCE(SUM(h.precipitation_mm), 0)::NUMERIC, 2),
                COUNT(*) FILTER (WHERE h.precipitation_mm >= 0.1)::SMALLINT,
                ROUND(MAX(h.wind_speed_kmh)::NUMERIC, 2),
                (ARRAY_AGG(h.weather_code ORDER BY c.severity_rank DESC NULLS LAST))[1],
                COUNT(DISTINCT date_trunc('hour', h.valid_time_wib))::SMALLINT,
                COUNT(DISTINCT date_trunc('hour', h.valid_time_wib)) = 24,
                'ARCHIVE',
                now()
            FROM weather.fact_weather_hourly h
            LEFT JOIN weather.dim_weather_code c ON c.weather_code = h.weather_code
            WHERE h.data_source = 'ARCHIVE' AND h.dq_status = 'VALID'
            GROUP BY h.location_id, h.date_key
            ON CONFLICT (location_id, date_key) DO UPDATE SET
                avg_temperature_c      = EXCLUDED.avg_temperature_c,
                min_temperature_c      = EXCLUDED.min_temperature_c,
                max_temperature_c      = EXCLUDED.max_temperature_c,
                avg_humidity_pct       = EXCLUDED.avg_humidity_pct,
                total_precipitation_mm = EXCLUDED.total_precipitation_mm,
                rainy_hours            = EXCLUDED.rainy_hours,
                max_wind_speed_kmh     = EXCLUDED.max_wind_speed_kmh,
                worst_weather_code     = EXCLUDED.worst_weather_code,
                hours_available        = EXCLUDED.hours_available,
                is_complete            = EXCLUDED.is_complete,
                basis                  = 'ARCHIVE',
                updated_at_utc         = now()
            """
        )

        # 2. From streaming OBSERVATION for recent days not yet covered by ARCHIVE
        cur.execute(
            """
            INSERT INTO weather.agg_weather_daily
                (location_id, date_key, avg_temperature_c, min_temperature_c, max_temperature_c,
                 avg_humidity_pct, total_precipitation_mm, rainy_hours, max_wind_speed_kmh,
                 worst_weather_code, hours_available, is_complete, basis, updated_at_utc)
            SELECT
                o.location_id,
                o.date_key,
                ROUND(AVG(o.temperature_c)::NUMERIC, 2),
                ROUND(MIN(o.temperature_c)::NUMERIC, 2),
                ROUND(MAX(o.temperature_c)::NUMERIC, 2),
                ROUND(AVG(o.relative_humidity_pct)::NUMERIC, 2),
                ROUND(COALESCE(SUM(o.precipitation_mm), 0)::NUMERIC, 2),
                COUNT(DISTINCT date_trunc('hour', o.observation_time_wib)) FILTER (WHERE o.precipitation_mm >= 0.1)::SMALLINT,
                ROUND(MAX(o.wind_speed_kmh)::NUMERIC, 2),
                (ARRAY_AGG(o.weather_code ORDER BY c.severity_rank DESC NULLS LAST))[1],
                COUNT(DISTINCT date_trunc('hour', o.observation_time_wib))::SMALLINT,
                COUNT(DISTINCT date_trunc('hour', o.observation_time_wib)) = 24,
                'OBSERVATION',
                now()
            FROM weather.fact_weather_observation o
            LEFT JOIN weather.dim_weather_code c ON c.weather_code = o.weather_code
            WHERE o.dq_status = 'VALID'
              AND NOT EXISTS (
                  SELECT 1 FROM weather.agg_weather_daily a
                  WHERE a.location_id = o.location_id
                    AND a.date_key = o.date_key
                    AND a.basis = 'ARCHIVE'
              )
            GROUP BY o.location_id, o.date_key
            ON CONFLICT (location_id, date_key) DO UPDATE SET
                avg_temperature_c      = EXCLUDED.avg_temperature_c,
                min_temperature_c      = EXCLUDED.min_temperature_c,
                max_temperature_c      = EXCLUDED.max_temperature_c,
                avg_humidity_pct       = EXCLUDED.avg_humidity_pct,
                total_precipitation_mm = EXCLUDED.total_precipitation_mm,
                rainy_hours            = EXCLUDED.rainy_hours,
                max_wind_speed_kmh     = EXCLUDED.max_wind_speed_kmh,
                worst_weather_code     = EXCLUDED.worst_weather_code,
                hours_available        = EXCLUDED.hours_available,
                is_complete            = EXCLUDED.is_complete,
                updated_at_utc         = now()
            WHERE weather.agg_weather_daily.basis <> 'ARCHIVE'
            """
        )
        conn.commit()
