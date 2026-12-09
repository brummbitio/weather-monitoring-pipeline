"""
Spark Structured Streaming job for real-time current weather ingestion:
  Kafka (weather.current.raw) -> MinIO raw/current (Parquet)
    -> DQ-01..DQ-11 validation (invalid -> Kafka DLQ + MinIO quarantine + ops_rejected_record)
    -> MinIO processed/observation (Snappy Parquet)
    -> PostgreSQL weather.fact_weather_observation (UNLOGGED staging upsert)
    -> 1-hour tumbling window -> PostgreSQL weather.agg_observation_hourly
    -> Alert evaluation -> PostgreSQL weather.alert_event
    -> Operational audit -> ops.ops_pipeline_run & ops.ops_dq_result
"""

import json
import os
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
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

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "weather.current.raw")
TOPIC_DLQ = os.getenv("KAFKA_TOPIC_DLQ", "weather.current.dlq")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "weather-lake")
MINIO_KEY = os.getenv("MINIO_ETL_ACCESS_KEY", os.getenv("MINIO_ROOT_USER", "minioadmin"))
MINIO_SECRET = os.getenv("MINIO_ETL_SECRET_KEY", os.getenv("MINIO_ROOT_PASSWORD", ""))
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/opt/spark-checkpoints/stream_current")

JDBC_URL = f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:{os.getenv('POSTGRES_PORT', '5432')}/{os.getenv('POSTGRES_DB', 'weather_dw')}"
JDBC_PROPS = {
    "user": os.getenv("ETL_WRITER_USER", "etl_writer"),
    "password": os.getenv("ETL_WRITER_PASSWORD", ""),
    "driver": "org.postgresql.Driver",
}

OBS_SCHEMA = StructType([
    StructField("location_id", IntegerType(), False),
    StructField("location_code", StringType(), False),
    StructField("observation_time_utc", TimestampType(), False),
    StructField("observation_time_wib", TimestampType(), False),
    StructField("date_key", IntegerType(), False),
    StructField("dt", StringType(), False),
    StructField("interval_seconds", IntegerType(), False),
    StructField("temperature_c", DoubleType(), True),
    StructField("relative_humidity_pct", DoubleType(), True),
    StructField("precipitation_mm", DoubleType(), True),
    StructField("wind_speed_kmh", DoubleType(), True),
    StructField("weather_code", IntegerType(), True),
    StructField("dq_status", StringType(), False),
    StructField("ingested_at_utc", TimestampType(), True),
])


def build_spark():
    return (
        SparkSession.builder.appName("WeatherStreamCurrent")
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


def get_location_map(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT location_code, location_id FROM weather.dim_location")
        return {code.strip(): lid for code, lid in cur.fetchall()}


def upsert_observations_and_aggregate(conn, valid_rows):
    """Load deduplicated observations via UNLOGGED staging, compute 1h window agg & alerts."""
    if not valid_rows:
        return 0

    with conn.cursor() as cur:
        cur.execute("TRUNCATE TABLE weather.stg_observation")
        for r in valid_rows:
            cur.execute(
                """
                INSERT INTO weather.stg_observation
                    (location_id, observation_time_utc, observation_time_wib, date_key,
                     interval_seconds, temperature_c, relative_humidity_pct,
                     precipitation_mm, wind_speed_kmh, weather_code, dq_status, ingested_at_utc)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    r["location_id"],
                    r["observation_time_utc"],
                    r["observation_time_wib"],
                    r["date_key"],
                    r["interval_seconds"],
                    r["temperature_c"],
                    r["relative_humidity_pct"],
                    r["precipitation_mm"],
                    r["wind_speed_kmh"],
                    r["weather_code"],
                    r["dq_status"],
                    r["ingested_at_utc"],
                ),
            )

        cur.execute(
            """
            INSERT INTO weather.fact_weather_observation
                (location_id, observation_time_utc, observation_time_wib, date_key,
                 interval_seconds, temperature_c, relative_humidity_pct,
                 precipitation_mm, wind_speed_kmh, weather_code, dq_status, ingested_at_utc)
            SELECT
                location_id, observation_time_utc, observation_time_wib, date_key,
                interval_seconds, temperature_c, relative_humidity_pct,
                precipitation_mm, wind_speed_kmh, weather_code, dq_status, ingested_at_utc
            FROM weather.stg_observation
            ON CONFLICT (location_id, observation_time_utc) DO UPDATE SET
                temperature_c         = EXCLUDED.temperature_c,
                relative_humidity_pct = EXCLUDED.relative_humidity_pct,
                precipitation_mm      = EXCLUDED.precipitation_mm,
                wind_speed_kmh        = EXCLUDED.wind_speed_kmh,
                weather_code          = EXCLUDED.weather_code,
                dq_status             = EXCLUDED.dq_status,
                loaded_at_utc         = now()
            """
        )

        # 1-hour tumbling window aggregation over recent 2h window (respecting 30m watermark)
        cur.execute(
            """
            WITH impacted AS (
                SELECT DISTINCT location_id, date_trunc('hour', observation_time_utc) AS w_start
                FROM weather.stg_observation
                WHERE dq_status = 'VALID'
                  AND observation_time_utc >= now() - INTERVAL '2 hours'
            ),
            agg AS (
                SELECT
                    o.location_id,
                    date_trunc('hour', o.observation_time_utc) AS window_start_utc,
                    date_trunc('hour', o.observation_time_utc) + INTERVAL '1 hour' AS window_end_utc,
                    (date_trunc('hour', o.observation_time_utc) AT TIME ZONE 'Asia/Jakarta') AS window_start_wib,
                    TO_CHAR(date_trunc('hour', o.observation_time_utc) AT TIME ZONE 'Asia/Jakarta', 'YYYYMMDD')::INTEGER AS date_key,
                    ROUND(AVG(o.temperature_c)::NUMERIC, 2) AS avg_temperature_c,
                    ROUND(AVG(o.relative_humidity_pct)::NUMERIC, 2) AS avg_humidity_pct,
                    ROUND(COALESCE(SUM(o.precipitation_mm), 0)::NUMERIC, 2) AS total_precipitation_mm,
                    ROUND(MAX(o.wind_speed_kmh)::NUMERIC, 2) AS max_wind_speed_kmh,
                    (ARRAY_AGG(o.weather_code ORDER BY c.severity_rank DESC NULLS LAST))[1] AS worst_weather_code,
                    COUNT(*)::SMALLINT AS observation_count
                FROM weather.fact_weather_observation o
                JOIN impacted i
                  ON o.location_id = i.location_id
                 AND date_trunc('hour', o.observation_time_utc) = i.w_start
                LEFT JOIN weather.dim_weather_code c ON c.weather_code = o.weather_code
                WHERE o.dq_status = 'VALID'
                GROUP BY o.location_id, date_trunc('hour', o.observation_time_utc)
            )
            INSERT INTO weather.agg_observation_hourly
                (location_id, window_start_utc, window_end_utc, window_start_wib, date_key,
                 avg_temperature_c, avg_humidity_pct, total_precipitation_mm,
                 max_wind_speed_kmh, worst_weather_code, observation_count, updated_at_utc)
            SELECT
                location_id, window_start_utc, window_end_utc, window_start_wib, date_key,
                avg_temperature_c, avg_humidity_pct, total_precipitation_mm,
                max_wind_speed_kmh, worst_weather_code, observation_count, now()
            FROM agg
            ON CONFLICT (location_id, window_start_utc) DO UPDATE SET
                avg_temperature_c      = EXCLUDED.avg_temperature_c,
                avg_humidity_pct       = EXCLUDED.avg_humidity_pct,
                total_precipitation_mm = EXCLUDED.total_precipitation_mm,
                max_wind_speed_kmh     = EXCLUDED.max_wind_speed_kmh,
                worst_weather_code     = EXCLUDED.worst_weather_code,
                observation_count      = EXCLUDED.observation_count,
                updated_at_utc         = now()
            """
        )

        # Evaluate 1-hour extreme weather thresholds
        cur.execute(
            """
            INSERT INTO weather.alert_event
                (location_id, threshold_id, observed_value, window_start_utc, window_end_utc, source_table)
            SELECT
                a.location_id,
                t.threshold_id,
                CASE
                    WHEN t.metric = 'PRECIPITATION' THEN a.total_precipitation_mm
                    WHEN t.metric = 'WIND_SPEED'    THEN a.max_wind_speed_kmh
                END AS observed_value,
                a.window_start_utc,
                a.window_end_utc,
                'agg_observation_hourly'
            FROM weather.agg_observation_hourly a
            JOIN weather.dim_alert_threshold t
              ON t.window_hours = 1
             AND (
                 (t.metric = 'PRECIPITATION' AND a.total_precipitation_mm >= t.min_value)
                 OR
                 (t.metric = 'WIND_SPEED'    AND a.max_wind_speed_kmh >= t.min_value)
             )
            WHERE a.window_start_utc >= now() - INTERVAL '2 hours'
            ON CONFLICT (location_id, threshold_id, window_start_utc) DO UPDATE SET
                observed_value   = EXCLUDED.observed_value,
                triggered_at_utc = now()
            """
        )

        conn.commit()
    return len(valid_rows)


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    s3_client = get_s3_client()
    dlq_producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        key_serializer=lambda k: (k or "UNK").encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
    )

    log_json("spark-streaming", "INFO", "stream_starting", f"Subscribing to {TOPIC_RAW}")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    def process_batch(batch_df, batch_id):
        t0 = time.monotonic()
        run_id = str(uuid.uuid4())
        started_at = datetime.now(timezone.utc)

        raw_records = batch_df.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("key").cast("string").alias("message_key"),
            F.col("value").cast("string").alias("value_json"),
        ).collect()

        rows_in = len(raw_records)
        if rows_in == 0:
            return

        # 1. Write raw envelope to MinIO raw/current/ as Parquet
        raw_write_df = (
            batch_df.select(
                F.col("topic").alias("kafka_topic"),
                F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"),
                F.col("timestamp").alias("kafka_timestamp"),
                F.col("key").cast("string").alias("message_key"),
                F.col("value").cast("string").alias("value_json"),
            )
            .withColumn("ingest_date", F.date_format(F.current_timestamp(), "yyyy-MM-dd"))
            .withColumn("location_code", F.coalesce(F.col("message_key"), F.lit("UNK")))
        )
        (
            raw_write_df.write.mode("append")
            .partitionBy("ingest_date", "location_code")
            .parquet(f"s3a://{MINIO_BUCKET}/raw/current")
        )

        # 2. Validate DQ-01..DQ-11
        conn = get_pg_conn()
        try:
            loc_map = get_location_map(conn)
            dedup_map = {}
            rejected = []
            rule_failures = {}
            latencies = []

            for idx, rec in enumerate(raw_records, start=1):
                kafka_ts = rec["kafka_timestamp"]
                if kafka_ts and kafka_ts.tzinfo is None:
                    kafka_ts = kafka_ts.replace(tzinfo=timezone.utc)
                msg_key = (rec["message_key"] or "").strip()

                try:
                    env = json.loads(rec["value_json"])
                except Exception as exc:
                    rejected.append((msg_key or None, "DQ-01", f"Invalid JSON: {exc}", {"raw": rec["value_json"]}))
                    rule_failures["DQ-01"] = rule_failures.get("DQ-01", 0) + 1
                    continue

                loc_code = (env.get("location_code") or msg_key).strip()
                resp = env.get("response") if isinstance(env, dict) else None
                if not isinstance(resp, dict) or not isinstance(resp.get("current"), dict):
                    rejected.append((loc_code or None, "DQ-01", "Missing response.current object", env))
                    rule_failures["DQ-01"] = rule_failures.get("DQ-01", 0) + 1
                    continue

                if loc_code not in loc_map:
                    rejected.append((loc_code or None, "DQ-01", f"Unknown location_code: {loc_code}", env))
                    rule_failures["DQ-01"] = rule_failures.get("DQ-01", 0) + 1
                    continue

                cur_obj = resp["current"]
                ok, dq_status, rule_id, reason, parsed = validate_record(
                    time_str=cur_obj.get("time"),
                    utc_offset_seconds=resp.get("utc_offset_seconds"),
                    units_dict=resp.get("current_units"),
                    temp=cur_obj.get("temperature_2m"),
                    hum=cur_obj.get("relative_humidity_2m"),
                    precip=cur_obj.get("precipitation"),
                    wind=cur_obj.get("wind_speed_10m"),
                    wcode=cur_obj.get("weather_code"),
                    interval_seconds=cur_obj.get("interval", 900),
                    is_current=True,
                )

                if not ok:
                    rejected.append((loc_code, rule_id, reason, env))
                    rule_failures[rule_id] = rule_failures.get(rule_id, 0) + 1
                    continue

                # DQ-11 deduplication: keep latest per (location_code, observation_time_utc)
                dedup_key = (loc_code, parsed["time_utc"])
                dedup_map[dedup_key] = {
                    "location_id": loc_map[loc_code],
                    "location_code": loc_code,
                    "observation_time_utc": parsed["time_utc"],
                    "observation_time_wib": parsed["time_wib"],
                    "date_key": parsed["date_key"],
                    "dt": parsed["time_wib"].strftime("%Y-%m-%d"),
                    "interval_seconds": parsed["interval_seconds"],
                    "temperature_c": parsed["temperature_c"],
                    "relative_humidity_pct": parsed["relative_humidity_pct"],
                    "precipitation_mm": parsed["precipitation_mm"],
                    "wind_speed_kmh": parsed["wind_speed_kmh"],
                    "weather_code": parsed["weather_code"],
                    "dq_status": dq_status,
                    "ingested_at_utc": kafka_ts or started_at,
                }
                if kafka_ts:
                    latencies.append(int((datetime.now(timezone.utc) - kafka_ts).total_seconds() * 1000))

            valid_rows = list(dedup_map.values())

            # 3. Write processed Parquet to MinIO
            if valid_rows:
                proc_df = spark.createDataFrame(valid_rows, schema=OBS_SCHEMA)
                (
                    proc_df.write.mode("append")
                    .partitionBy("dt", "location_code")
                    .parquet(f"s3a://{MINIO_BUCKET}/processed/observation")
                )

            # 4. Upsert into PostgreSQL + 1h window agg + alert evaluation
            rows_out = upsert_observations_and_aggregate(conn, valid_rows)

            # 5. Record ops_pipeline_run, ops_dq_result, ops_rejected_record & DLQ/quarantine
            ended_at = datetime.now(timezone.utc)
            avg_lat_ms = int(sum(latencies) / len(latencies)) if latencies else int((time.monotonic() - t0) * 1000)

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ops.ops_pipeline_run
                        (run_id, pipeline, task, batch_id, started_at_utc, ended_at_utc,
                         status, rows_in, rows_out, rows_rejected, processing_latency_ms)
                    VALUES (%s, 'stream_current', 'micro_batch', %s, %s, %s, 'SUCCESS', %s, %s, %s, %s)
                    """,
                    (run_id, batch_id, started_at, ended_at, rows_in, rows_out, len(rejected), avg_lat_ms),
                )

                for r_id in ["DQ-01", "DQ-02", "DQ-03", "DQ-04", "DQ-05", "DQ-06", "DQ-07", "DQ-08", "DQ-09", "DQ-10"]:
                    fails = rule_failures.get(r_id, 0)
                    cur.execute(
                        """
                        INSERT INTO ops.ops_dq_result
                            (run_id, rule_id, target_table, rows_checked, rows_failed, passed)
                        VALUES (%s, %s, 'weather.fact_weather_observation', %s, %s, %s)
                        """,
                        (run_id, r_id, rows_in, fails, fails == 0),
                    )

                dt_today = (datetime.now(timezone.utc) + WIB_OFFSET).strftime("%Y-%m-%d")
                for seq, (loc_code, r_id, reason, payload) in enumerate(rejected, start=1):
                    dlq_msg = {
                        **(payload if isinstance(payload, dict) else {"raw": payload}),
                        "error": {
                            "rule_id": r_id,
                            "reason": reason,
                            "rejected_at_utc": ended_at.isoformat(),
                        },
                    }
                    dlq_producer.send(TOPIC_DLQ, key=loc_code or "UNK", value=dlq_msg)
                    q_path = write_quarantine_json(s3_client, MINIO_BUCKET, "current", r_id, dt_today, dlq_msg, seq)
                    cur.execute(
                        """
                        INSERT INTO ops.ops_rejected_record
                            (run_id, rule_id, source, location_code, payload, reason, quarantine_path)
                        VALUES (%s, %s, 'CURRENT', %s, %s::jsonb, %s, %s)
                        """,
                        (run_id, r_id, loc_code, json.dumps(dlq_msg), reason[:200], q_path),
                    )
                dlq_producer.flush()
                conn.commit()

            log_json(
                "spark-streaming",
                "INFO",
                "micro_batch_done",
                f"batch={batch_id} in={rows_in} out={rows_out} rejected={len(rejected)}",
                run_id=run_id,
                duration_ms=int((time.monotonic() - t0) * 1000),
            )
        except Exception as exc:
            conn.rollback()
            log_json("spark-streaming", "ERROR", "micro_batch_failed", f"batch={batch_id} failed", run_id=run_id, error=str(exc))
            raise
        finally:
            conn.close()

    query = (
        raw_stream.writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
