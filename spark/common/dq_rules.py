"""
Shared Data Quality rules (DQ-01 .. DQ-12), structured JSON logging,
and PostgreSQL / MinIO helpers used by both Streaming and Batch PySpark jobs.
"""

import json
import os
from datetime import datetime, timedelta, timezone

import boto3
import psycopg2

WIB_OFFSET = timedelta(hours=7)

EXPECTED_UNITS = {
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "precipitation": "mm",
    "wind_speed_10m": "km/h",
    "weather_code": "wmo code",
}

TROPICAL_ANOMALY_CODES = {56, 57, 66, 67, 71, 73, 75, 77, 85, 86}
VALID_WMO_CODES = {
    0, 1, 2, 3, 45, 48, 51, 53, 55, 56, 57,
    61, 63, 65, 66, 67, 71, 73, 75, 77,
    80, 81, 82, 85, 86, 95, 96, 97, 99,
}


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


def parse_iso_utc(ts_str):
    """Parse ISO 8601 timestamp string (e.g. '2026-12-07T07:15' or with 'Z') as UTC datetime."""
    if not ts_str or not isinstance(ts_str, str):
        return None
    cleaned = ts_str.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(cleaned)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def validate_record(
    time_str,
    utc_offset_seconds,
    units_dict,
    temp,
    hum,
    precip,
    wind,
    wcode,
    interval_seconds=900,
    is_current=True,
):
    """
    Validate a single weather record against DQ-01 through DQ-10.
    Returns: (is_valid, dq_status, failed_rule_id, reason, parsed_dict)
      - is_valid=False -> reject to DLQ/quarantine
      - is_valid=True, dq_status='VALID' or 'FLAGGED' -> accept
    """
    # DQ-10: timezone & timestamp validity
    if utc_offset_seconds != 0:
        return False, None, "DQ-10", f"utc_offset_seconds expected 0, got {utc_offset_seconds}", None
    obs_utc = parse_iso_utc(time_str)
    if obs_utc is None:
        return False, None, "DQ-10", f"Invalid ISO 8601 time: {time_str}", None
    if is_current and obs_utc > datetime.now(timezone.utc) + timedelta(minutes=30):
        return False, None, "DQ-10", f"current.time {time_str} is >30m in the future", None

    # DQ-09: unit consistency
    if not isinstance(units_dict, dict):
        return False, None, "DQ-09", "Missing units object", None
    for k, expected in EXPECTED_UNITS.items():
        if units_dict.get(k) != expected:
            return False, None, "DQ-09", f"Unit mismatch for {k}: {units_dict.get(k)} != {expected}", None

    # DQ-01 / DQ-02: structural & null checks
    vals = [temp, hum, precip, wind, wcode]
    if all(v is None for v in vals):
        return False, None, "DQ-02", "All 5 weather variables are null", None
    flagged = any(v is None for v in vals)

    # DQ-03: numeric type conversion
    try:
        t_val = float(temp) if temp is not None else None
        h_val = float(hum) if hum is not None else None
        p_val = float(precip) if precip is not None else None
        w_val = float(wind) if wind is not None else None
        c_val = int(wcode) if wcode is not None else None
        iv_val = int(interval_seconds) if interval_seconds is not None else 900
    except (ValueError, TypeError) as exc:
        return False, None, "DQ-03", f"Type conversion failed: {exc}", None

    # DQ-04 .. DQ-07: physical range checks
    if t_val is not None and not (5.0 <= t_val <= 45.0):
        return False, None, "DQ-04", f"Temperature out of range [5,45]: {t_val}", None
    if h_val is not None and not (0.0 <= h_val <= 100.0):
        return False, None, "DQ-05", f"Humidity out of range [0,100]: {h_val}", None
    if p_val is not None and not (0.0 <= p_val <= 200.0):
        return False, None, "DQ-06", f"Precipitation out of range [0,200]: {p_val}", None
    if w_val is not None and not (0.0 <= w_val <= 150.0):
        return False, None, "DQ-07", f"Wind speed out of range [0,150]: {w_val}", None

    # DQ-08: WMO weather code validity & tropical anomaly check
    if c_val is not None:
        if c_val not in VALID_WMO_CODES:
            return False, None, "DQ-08", f"Unknown WMO weather_code: {c_val}", None
        if c_val in TROPICAL_ANOMALY_CODES:
            flagged = True

    obs_wib = (obs_utc + WIB_OFFSET).replace(tzinfo=None)
    date_key = int(obs_wib.strftime("%Y%m%d"))
    dq_status = "FLAGGED" if flagged else "VALID"

    return True, dq_status, None, None, {
        "time_utc": obs_utc,
        "time_wib": obs_wib,
        "date_key": date_key,
        "interval_seconds": iv_val,
        "temperature_c": round(t_val, 2) if t_val is not None else None,
        "relative_humidity_pct": round(h_val, 2) if h_val is not None else None,
        "precipitation_mm": round(p_val, 2) if p_val is not None else None,
        "wind_speed_kmh": round(w_val, 2) if w_val is not None else None,
        "weather_code": c_val,
        "dq_status": dq_status,
    }


def write_quarantine_json(s3_client, bucket, source, rule_id, dt_str, payload_dict, reject_seq):
    key = f"quarantine/source={source}/rule_id={rule_id}/dt={dt_str}/rejected_{reject_seq:04d}.json"
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(payload_dict, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    return f"s3://{bucket}/{key}"
