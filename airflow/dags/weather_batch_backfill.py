"""
DAG: weather_batch_backfill
Schedule: Manual (None)
Backfills historical hourly archive data per location per year from start_year
to end_year (default: 2020..2026, overrideable via Trigger DAG w/ config).
"""

from datetime import date, datetime, timedelta, timezone

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

from common_utils import (
    ARCHIVE_URL,
    HOURLY_VARS,
    WIB_OFFSET,
    compute_daily_aggregation,
    fetch_and_store_raw,
    get_active_locations,
    log_json,
    on_failure_callback,
    run_spark_batch_hourly,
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


def task_generate_chunks(**context):
    params = context["params"]
    start_year = int(params.get("start_year", 2020))
    end_year = int(params.get("end_year", 2026))
    cutoff = (datetime.now(timezone.utc) + WIB_OFFSET).date() - timedelta(days=5)

    chunks = []
    for y in range(start_year, end_year + 1):
        s_dt = date(y, 1, 1)
        e_dt = min(date(y, 12, 31), cutoff)
        if s_dt <= e_dt:
            chunks.append({"year": y, "start_date": s_dt.isoformat(), "end_date": e_dt.isoformat()})
    log_json("airflow", "INFO", "backfill_chunks", f"Generated {len(chunks)} yearly chunks ({start_year}..{end_year})")
    return chunks


def task_fetch_archive_year(**context):
    chunks = context["ti"].xcom_pull(task_ids="generate_chunks") or []
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    locations = get_active_locations()
    keys = []
    for ch in chunks:
        for loc in locations:
            s3_key = (
                f"raw/archive/location_code={loc['location_code']}/year={ch['year']}/"
                f"archive_{ch['start_date']}_{ch['end_date']}_{ts_tag}.json"
            )
            params = {
                "latitude": loc["latitude"],
                "longitude": loc["longitude"],
                "start_date": ch["start_date"],
                "end_date": ch["end_date"],
                "hourly": HOURLY_VARS,
            }
            keys.append(fetch_and_store_raw("ARCHIVE", ARCHIVE_URL, params, loc, s3_key))
    return keys


def task_transform_load_hourly(**context):
    keys = context["ti"].xcom_pull(task_ids="fetch_archive_year") or []
    run_spark_batch_hourly("ARCHIVE", keys, "weather_batch_backfill")


def task_aggregate_daily(**context):
    compute_daily_aggregation()


with DAG(
    dag_id="weather_batch_backfill",
    default_args=DEFAULT_ARGS,
    description="Manual historical backfill from Open-Meteo Archive API (2020-2026)",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=LOCAL_TZ),
    catchup=False,
    max_active_runs=1,
    params={
        "start_year": Param(2026, type="integer", minimum=2020, maximum=2030),
        "end_year": Param(2026, type="integer", minimum=2020, maximum=2030),
    },
    tags=["weather", "backfill"],
) as dag:
    t_chunks = PythonOperator(task_id="generate_chunks", python_callable=task_generate_chunks)
    t_fetch = PythonOperator(task_id="fetch_archive_year", python_callable=task_fetch_archive_year)
    t_transform = PythonOperator(task_id="transform_load_hourly", python_callable=task_transform_load_hourly)
    t_agg = PythonOperator(task_id="aggregate_daily", python_callable=task_aggregate_daily)

    t_chunks >> t_fetch >> t_transform >> t_agg
