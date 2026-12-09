import json
import os
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

import psycopg2
import requests
from kafka import KafkaProducer

FORECAST_URL = os.getenv("OPEN_METEO_FORECAST_URL", "https://api.open-meteo.com/v1/forecast")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_RAW = os.getenv("KAFKA_TOPIC_RAW", "weather.current.raw")
INTERVAL_SECONDS = int(os.getenv("PRODUCER_INTERVAL_SECONDS", "300"))
LOCATIONS_PATH = os.getenv("LOCATIONS_CONFIG", "/config/locations.json")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
PG_DB = os.getenv("POSTGRES_DB", "weather_dw")
PG_USER = os.getenv("ETL_WRITER_USER", "etl_writer")
PG_PASSWORD = os.getenv("ETL_WRITER_PASSWORD", "")

CURRENT_VARS = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code"
RETRY_BACKOFFS = [2, 4, 8]
RUNNING = True


def handle_signal(signum, _frame):
    global RUNNING
    log_json("INFO", "shutdown", f"Received signal {signum}, stopping producer.")
    RUNNING = False


signal.signal(signal.SIGTERM, handle_signal)
signal.signal(signal.SIGINT, handle_signal)


def log_json(level, event, message, run_id=None, location_code=None, duration_ms=None, error=None):
    payload = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "level": level,
        "component": "producer",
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
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=5,
    )


def load_locations():
    try:
        with get_pg_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT location_id, location_code, location_name, latitude, longitude
                FROM weather.dim_location
                WHERE is_active = TRUE
                ORDER BY location_id
                """
            )
            rows = cur.fetchall()
            if rows:
                return [
                    {
                        "location_id": r[0],
                        "location_code": r[1].strip(),
                        "location_name": r[2],
                        "latitude": float(r[3]),
                        "longitude": float(r[4]),
                    }
                    for r in rows
                ]
    except Exception as exc:
        log_json("WARNING", "load_locations_fallback", "Falling back to JSON config", error=str(exc))

    with open(LOCATIONS_PATH, "r", encoding="utf-8") as f:
        data = json.load(f)
    return [loc for loc in data if loc.get("is_active", True)]


def log_api_request(location_id, attempt, http_status, success, latency_ms, api_gen_ms, error_msg):
    try:
        with get_pg_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ops.ops_api_request_log
                    (component, endpoint, location_id, attempt, http_status,
                     success, latency_ms, api_generation_ms, error_message)
                VALUES ('PRODUCER', 'FORECAST', %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    location_id,
                    attempt,
                    http_status,
                    success,
                    latency_ms,
                    api_gen_ms,
                    (error_msg or "")[:200] if error_msg else None,
                ),
            )
            conn.commit()
    except Exception as exc:
        log_json("WARNING", "ops_log_failed", "Failed writing ops_api_request_log", error=str(exc))


def update_grid_metadata(location_id, body):
    grid_lat = body.get("latitude")
    grid_lon = body.get("longitude")
    elev = body.get("elevation")
    if grid_lat is None or grid_lon is None:
        return
    try:
        with get_pg_conn() as conn, conn.cursor() as cur:
            cur.execute(
                """
                UPDATE weather.dim_location
                SET grid_latitude = %s, grid_longitude = %s, elevation_m = %s
                WHERE location_id = %s
                """,
                (grid_lat, grid_lon, elev, location_id),
            )
            conn.commit()
    except Exception:
        pass


def fetch_current(loc, run_id):
    params = {
        "latitude": loc["latitude"],
        "longitude": loc["longitude"],
        "current": CURRENT_VARS,
    }
    max_attempts = len(RETRY_BACKOFFS) + 1
    for attempt in range(1, max_attempts + 1):
        t0 = time.monotonic()
        http_status = None
        try:
            resp = requests.get(FORECAST_URL, params=params, timeout=15)
            latency_ms = int((time.monotonic() - t0) * 1000)
            http_status = resp.status_code

            if http_status == 200:
                body = resp.json()
                api_gen_ms = body.get("generationtime_ms")
                log_api_request(loc["location_id"], attempt, http_status, True, latency_ms, api_gen_ms, None)
                update_grid_metadata(loc["location_id"], body)
                return {
                    "schema_version": 1,
                    "location_code": loc["location_code"],
                    "fetched_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "api_latency_ms": latency_ms,
                    "attempt": attempt,
                    "response": body,
                }

            err_msg = f"HTTP {http_status}: {resp.text[:150]}"
            log_api_request(loc["location_id"], attempt, http_status, False, latency_ms, None, err_msg)
            if http_status == 400:
                log_json("ERROR", "api_bad_request", err_msg, run_id=run_id, location_code=loc["location_code"])
                return None

            if attempt < max_attempts and (http_status == 429 or http_status >= 500):
                delay = RETRY_BACKOFFS[attempt - 1]
                log_json(
                    "WARNING",
                    "api_retry",
                    f"Retrying in {delay}s after HTTP {http_status}",
                    run_id=run_id,
                    location_code=loc["location_code"],
                    duration_ms=latency_ms,
                )
                time.sleep(delay)
            else:
                return None

        except requests.RequestException as exc:
            latency_ms = int((time.monotonic() - t0) * 1000)
            log_api_request(loc["location_id"], attempt, http_status, False, latency_ms, None, str(exc))
            if attempt < max_attempts:
                delay = RETRY_BACKOFFS[attempt - 1]
                log_json(
                    "WARNING",
                    "api_retry",
                    f"Request exception, retrying in {delay}s",
                    run_id=run_id,
                    location_code=loc["location_code"],
                    duration_ms=latency_ms,
                    error=str(exc),
                )
                time.sleep(delay)
            else:
                log_json(
                    "ERROR",
                    "api_failed",
                    "Exhausted API retries",
                    run_id=run_id,
                    location_code=loc["location_code"],
                    duration_ms=latency_ms,
                    error=str(exc),
                )
                return None
    return None


def create_kafka_producer():
    for attempt in range(1, 31):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
                acks="all",
                retries=5,
                request_timeout_ms=15000,
            )
            log_json("INFO", "kafka_connected", f"Connected to Kafka at {KAFKA_BOOTSTRAP}")
            return producer
        except Exception as exc:
            log_json("WARNING", "kafka_connect_retry", f"Attempt {attempt} failed", error=str(exc))
            time.sleep(3)
    raise RuntimeError("Could not connect to Kafka after 30 attempts.")


def main():
    producer = create_kafka_producer()
    log_json("INFO", "producer_started", f"Polling every {INTERVAL_SECONDS}s -> topic {KAFKA_TOPIC_RAW}")

    while RUNNING:
        cycle_start = time.monotonic()
        run_id = str(uuid.uuid4())
        locations = load_locations()
        sent = 0

        for loc in locations:
            if not RUNNING:
                break
            envelope = fetch_current(loc, run_id)
            if envelope:
                future = producer.send(KAFKA_TOPIC_RAW, key=loc["location_code"], value=envelope)
                meta = future.get(timeout=15)
                sent += 1
                log_json(
                    "INFO",
                    "message_published",
                    f"Published to {meta.topic}[{meta.partition}]@{meta.offset}",
                    run_id=run_id,
                    location_code=loc["location_code"],
                    duration_ms=envelope["api_latency_ms"],
                )

        producer.flush()
        cycle_ms = int((time.monotonic() - cycle_start) * 1000)
        log_json("INFO", "cycle_complete", f"Sent {sent}/{len(locations)} messages", run_id=run_id, duration_ms=cycle_ms)

        elapsed = time.monotonic() - cycle_start
        sleep_remaining = max(0.0, INTERVAL_SECONDS - elapsed)
        while RUNNING and sleep_remaining > 0:
            step = min(1.0, sleep_remaining)
            time.sleep(step)
            sleep_remaining -= step

    producer.close()
    log_json("INFO", "producer_stopped", "Producer exited cleanly.")


if __name__ == "__main__":
    main()
