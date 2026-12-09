"""
PySpark batch job for hourly weather data (FORECAST and ARCHIVE):
  MinIO raw/{forecast,archive}/*.json
    -> Flatten parallel hourly arrays -> UTC to WIB
    -> DQ-01..DQ-11 validation (invalid -> MinIO quarantine + ops_rejected_record)
    -> MinIO processed/hourly (Snappy Parquet)
    -> PostgreSQL weather.fact_weather_hourly (UNLOGGED staging upsert)
    -> Operational audit -> ops.ops_pipeline_run & ops.ops_dq_result
"""

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common.dq_rules import (
    WIB_OFFSET,
    get_pg_conn,
    get_s3_client,
    log_json,
    validate_record,
    write_quarantine_json,
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "weather-lake")
MINIO_KEY = os.getenv("MINIO_ETL_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "minioadmin"))
MINIO_SECRET = os.getenv("MINIO_ETL_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", ""))

HOURLY_SCHEMA = StructType([
    StructField("location_id", IntegerType(), False),
    StructField("location_code", StringType(), False),
    StructField("valid_time_utc", TimestampType(), False),
    StructField("data_source", StringType(), False),
    StructField("valid_time_wib", TimestampType(), False),
    StructField("date_key", IntegerType(), False),
    StructField("dt", StringType(), False),
    StructField("temperature_c", DoubleType(), True),
    StructField("relative_humidity_pct", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    StructField("wind_speed_kmh", DoubleType(), True),
    StructField("weather_code", IntegerType(), True),
    StructField("fetched_at_utc", TimestampType(), False),
    StructField("dq_status", StringType(), False),
])


def build_spark(app_name):
    master = os.getenv("SPARK_MASTER_URL", "local[*]")
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def extract_location_code(s3_key):
    for part in s3_key.split("/"):
        if part.startswith("location_code="):
            return part.split("=", 1)[1].strip()
    return None


def upsert_hourly(conn, valid_rows):
    if not valid_rows:
        return 0
    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE weather.stg_hourly")
        from psycopg2.extras import execute_values

        tuples = [
            (
                r["location_id"],
                r["valid_time_utc"],
                r["data_source"],
                r["valid_time_wib"],
                r["date_key"],
                r["temperature_c"],
                r["relative_humidity_pct"],
                r["precipitation_mm"],
                r["wind_speed_kmh"],
                r["weather_code"],
                r["fetched_at_utc"],
                r["dq_status"],
            )
            for r in valid_rows
        ]
        execute_values(
            cur,
            """
            INSERT INTO weather.stg_hourly
                (location_id, valid_time_utc, data_source, valid_time_wib, date_key,
                 temperature_c, relative_humidity_pct, precipitation_mm,
                 wind_speed_kmh, weather_code, fetched_at_utc, dq_status)
            VALUES %s
            """,
            tuples,
            page_size=1000,
        )
        cur.execute(
            """
            INSERT INTO weather.fact_weather_hourly
                (location_id, valid_time_utc, data_source, valid_time_wib, date_key,
                 temperature_c, relative_humidity_pct, precipitation_mm,
                 wind_speed_kmh, weather_code, fetched_at_utc, dq_status)
            SELECT
                location_id, valid_time_utc, data_source, valid_time_wib, date_key,
                temperature_c, relative_humidity_pct, precipitation_mm,
                wind_speed_kmh, weather_code, fetched_at_utc, dq_status
            FROM weather.stg_hourly
            ON CONFLICT (location_id, valid_time_utc, data_source) DO UPDATE SET
                temperature_c         = EXCLUDED.temperature_c,
                relative_humidity_pct = EXCLUDED.relative_humidity_pct,
                precipitation_mm      = EXCLUDED.precipitation_mm,
                wind_speed_kmh        = EXCLUDED.wind_speed_kmh,
                weather_code          = EXCLUDED.weather_code,
                fetched_at_utc        = EXCLUDED.fetched_at_utc,
                dq_status             = EXCLUDED.dq_status,
                loaded_at_utc         = now()
            """
        )
        conn.commit()
    return len(valid_rows)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, choices=["FORECAST", "ARCHIVE"])
    parser.add_argument("--raw-keys", required=True, help="Comma-separated S3 keys in weather-lake")
    parser.add_argument("--pipeline", default="weather_batch_daily")
    args = parser.parse_args()

    t0 = time.monotonic()
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    raw_keys = [k.strip() for k in args.raw_keys.split(",") if k.strip()]

    s3 = get_s3_client()
    conn = get_pg_conn()
    spark = build_spark(f"WeatherBatch_{args.source}")
    spark.sparkContext.setLogLevel("WARN")

    try:
        with conn.cursor() as cur:
            cur.execute("SELECT location_code, location_id FROM weather.dim_location")
            loc_map = {code.strip(): lid for code, lid in cur.fetchall()}

        dedup_map = {}
        rejected = []
        rule_failures = {}
        rows_in = 0

        for key in raw_keys:
            loc_code = extract_location_code(key)
            obj = s3.get_object(Bucket=MINIO_BUCKET, Key=key)
            body = json.loads(obj["Body"].read().decode("utf-8"))
            fetched_at = obj.get("LastModified") or started_at
            if fetched_at.tzinfo is None:
                fetched_at = fetched_at.replace(tzinfo=timezone.utc)

            hourly = body.get("hourly")
            units = body.get("hourly_units")
            utc_offset = body.get("utc_offset_seconds")
            if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list):
                rows_in += 1
                rejected.append((loc_code, "DQ-01", f"Missing hourly arrays in {key}", {"key": key}))
                rule_failures["DQ-01"] = rule_failures.get("DQ-01", 0) + 1
                continue

            if not loc_code or loc_code not in loc_map:
                rows_in += 1
                rejected.append((loc_code, "DQ-01", f"Unknown location in key {key}", {"key": key}))
                rule_failures["DQ-01"] = rule_failures.get("DQ-01", 0) + 1
                continue

            times = hourly.get("time", [])
            temps = hourly.get("temperature_2m", [None] * len(times))
            hums = hourly.get("relative_humidity_2m", [None] * len(times))
            precs = hourly.get("precipitation", [None] * len(times))
            winds = hourly.get("wind_speed_10m", [None] * len(times))
            codes = hourly.get("weather_code", [None] * len(times))

            for idx, ts_str in enumerate(times):
                rows_in += 1
                ok, dq_status, rule_id, reason, parsed = validate_record(
                    time_str=ts_str,
                    utc_offset_seconds=utc_offset,
                    units_dict=units,
                    temp=temps[idx] if idx < len(temps) else None,
                    hum=hums[idx] if idx < len(hums) else None,
                    precip=precs[idx] if idx < len(precs) else None,
                    wind=winds[idx] if idx < len(winds) else None,
                    wcode=codes[idx] if idx < len(codes) else None,
                    is_current=False,
                )
                if not ok:
                    rejected.append((
                        loc_code,
                        rule_id,
                        reason,
                        {"key": key, "time": ts_str, "temp": temps[idx], "hum": hums[idx]},
                    ))
                    rule_failures[rule_id] = rule_failures.get(rule_id, 0) + 1
                    continue

                dedup_key = (loc_code, parsed["time_utc"], args.source)
                dedup_map[dedup_key] = {
                    "location_id": loc_map[loc_code],
                    "location_code": loc_code,
                    "valid_time_utc": parsed["time_utc"],
                    "data_source": args.source,
                    "valid_time_wib": parsed["time_wib"],
                    "date_key": parsed["date_key"],
                    "dt": parsed["time_wib"].strftime("%Y-%m-%d"),
                    "temperature_c": parsed["temperature_c"],
                    "relative_humidity_pct": parsed["relative_humidity_pct"],
                    "precipitation_mm": parsed["precipitation_mm"],
                    "wind_speed_kmh": parsed["wind_speed_kmh"],
                    "weather_code": parsed["weather_code"],
                    "fetched_at_utc": fetched_at,
                    "dq_status": dq_status,
                }

        valid_rows = list(dedup_map.values())

        if valid_rows:
            df = spark.createDataFrame(valid_rows, schema=HOURLY_SCHEMA)
            (
                df.write.mode("append")
                .partitionBy("dt", "location_code")
                .parquet(f"s3a://{MINIO_BUCKET}/processed/hourly")
            )

        rows_out = upsert_hourly(conn, valid_rows)
        ended_at = datetime.now(timezone.utc)
        dur_ms = int((time.monotonic() - t0) * 1000)

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.ops_pipeline_run
                    (run_id, pipeline, task, started_at_utc, ended_at_utc,
                     status, rows_in, rows_out, rows_rejected, processing_latency_ms)
                VALUES (%s, %s, %s, %s, %s, 'SUCCESS', %s, %s, %s, %s)
                """,
                (
                    run_id,
                    args.pipeline,
                    f"transform_load_{args.source.lower()}",
                    started_at,
                    ended_at,
                    rows_in,
                    rows_out,
                    len(rejected),
                    dur_ms,
                ),
            )
            for r_id in ["DQ-01", "DQ-02", "DQ-03", "DQ-04", "DQ-05", "DQ-06", "DQ-07", "DQ-08", "DQ-09", "DQ-10"]:
                fails = rule_failures.get(r_id, 0)
                cur.execute(
                    """
                    INSERT INTO ops.ops_dq_result
                        (run_id, rule_id, target_table, rows_checked, rows_failed, passed)
                    VALUES (%s, %s, 'weather.fact_weather_hourly', %s, %s, %s)
                    """,
                    (run_id, r_id, rows_in, fails, fails == 0),
                )

            dt_today = (datetime.now(timezone.utc) + WIB_OFFSET).strftime("%Y-%m-%d")
            for seq, (loc_code, r_id, reason, payload) in enumerate(rejected[:200], start=1):
                q_path = write_quarantine_json(
                    s3, MINIO_BUCKET, args.source.lower(), r_id, dt_today, payload, seq
                )
                cur.execute(
                    """
                    INSERT INTO ops.ops_rejected_record
                        (run_id, rule_id, source, location_code, payload, reason, quarantine_path)
                    VALUES (%s, %s, %s, %s, %s::jsonb, %s, %s)
                    """,
                    (run_id, r_id, args.source, loc_code, json.dumps(payload), reason[:200], q_path),
                )
            conn.commit()

        log_json(
            "spark-batch",
            "INFO",
            "batch_hourly_done",
            f"source={args.source} files={len(raw_keys)} in={rows_in} out={rows_out} rejected={len(rejected)}",
            run_id=run_id,
            duration_ms=dur_ms,
        )
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main()
