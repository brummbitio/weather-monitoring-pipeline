-- =============================================================================
-- 04_views_and_grants.sql
-- 6 serving views (Tabel 5.22) + least-privilege grants
-- =============================================================================

-- 1. Latest condition per active location
CREATE OR REPLACE VIEW weather.vw_latest_condition AS
SELECT DISTINCT ON (o.location_id)
    l.location_code,
    l.location_name,
    o.observation_time_utc,
    o.observation_time_wib,
    o.temperature_c,
    o.relative_humidity_pct,
    o.precipitation_mm,
    o.wind_speed_kmh,
    o.weather_code,
    c.description_id AS kondisi,
    c.category       AS kategori,
    ROUND(EXTRACT(EPOCH FROM (now() - o.observation_time_utc)) / 60.0)::INTEGER AS menit_sejak_pembaruan
FROM weather.fact_weather_observation o
JOIN weather.dim_location     l ON l.location_id  = o.location_id
JOIN weather.dim_weather_code c ON c.weather_code = o.weather_code
WHERE o.dq_status = 'VALID'
ORDER BY o.location_id, o.observation_time_utc DESC;

-- 2. Hourly trend (last 24 hours) from streaming tumbling window
CREATE OR REPLACE VIEW weather.vw_hourly_trend_24h AS
SELECT
    l.location_code,
    l.location_name,
    a.window_start_utc,
    a.window_start_wib,
    a.avg_temperature_c,
    a.avg_humidity_pct,
    a.total_precipitation_mm,
    a.max_wind_speed_kmh,
    c.description_id AS kondisi_terburuk,
    a.observation_count
FROM weather.agg_observation_hourly a
JOIN weather.dim_location     l ON l.location_id  = a.location_id
LEFT JOIN weather.dim_weather_code c ON c.weather_code = a.worst_weather_code
WHERE a.window_start_utc >= now() - INTERVAL '24 hours'
ORDER BY a.window_start_utc ASC, l.location_code ASC;

-- 3. Next 48 hours forecast from latest fetch
CREATE OR REPLACE VIEW weather.vw_forecast_next_48h AS
SELECT
    l.location_code,
    l.location_name,
    h.valid_time_utc,
    h.valid_time_wib,
    h.temperature_c,
    h.relative_humidity_pct,
    h.precipitation_mm,
    h.wind_speed_kmh,
    c.description_id AS kondisi,
    h.fetched_at_utc
FROM weather.fact_weather_hourly h
JOIN weather.dim_location     l ON l.location_id  = h.location_id
LEFT JOIN weather.dim_weather_code c ON c.weather_code = h.weather_code
WHERE h.data_source = 'FORECAST'
  AND h.dq_status = 'VALID'
  AND h.valid_time_utc >= date_trunc('hour', now())
  AND h.valid_time_utc <= now() + INTERVAL '48 hours'
ORDER BY h.valid_time_utc ASC, l.location_code ASC;

-- 4. Daily summary (last 30 days)
CREATE OR REPLACE VIEW weather.vw_daily_summary_30d AS
SELECT
    l.location_code,
    l.location_name,
    d.full_date,
    a.avg_temperature_c,
    a.min_temperature_c,
    a.max_temperature_c,
    a.avg_humidity_pct,
    a.total_precipitation_mm,
    a.rainy_hours,
    a.max_wind_speed_kmh,
    c.description_id AS kondisi_terburuk,
    a.hours_available,
    a.is_complete,
    a.basis
FROM weather.agg_weather_daily a
JOIN weather.dim_location     l ON l.location_id  = a.location_id
JOIN weather.dim_date         d ON d.date_key     = a.date_key
LEFT JOIN weather.dim_weather_code c ON c.weather_code = a.worst_weather_code
WHERE d.full_date >= (CURRENT_DATE - INTERVAL '30 days')
ORDER BY d.full_date DESC, l.location_code ASC;

-- 5. Active alerts (last 24 hours, highest severity level per window)
CREATE OR REPLACE VIEW weather.vw_active_alerts AS
SELECT DISTINCT ON (a.location_id, t.metric, t.window_hours, a.window_start_utc)
    l.location_code,
    l.location_name,
    t.metric,
    t.window_hours,
    t.level,
    t.level_rank,
    a.observed_value,
    t.unit,
    a.window_start_utc,
    a.window_end_utc,
    a.triggered_at_utc
FROM weather.alert_event a
JOIN weather.dim_alert_threshold t ON t.threshold_id = a.threshold_id
JOIN weather.dim_location        l ON l.location_id  = a.location_id
WHERE a.triggered_at_utc >= now() - INTERVAL '24 hours'
ORDER BY a.location_id, t.metric, t.window_hours, a.window_start_utc, t.level_rank DESC;

-- 6. Pipeline health overview (for Grafana Pipeline Health dashboard)
CREATE OR REPLACE VIEW ops.vw_pipeline_health AS
WITH freshness AS (
    SELECT
        MAX(EXTRACT(EPOCH FROM (now() - latest_obs)) / 60.0) AS max_data_lag_minutes,
        COUNT(*) AS active_locations_reporting
    FROM (
        SELECT location_id, MAX(observation_time_utc) AS latest_obs
        FROM weather.fact_weather_observation
        GROUP BY location_id
    ) s
),
api_1h AS (
    SELECT
        COUNT(*) AS api_calls_1h,
        ROUND(100.0 * AVG(CASE WHEN success THEN 1.0 ELSE 0.0 END), 2) AS api_success_rate_pct,
        ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY latency_ms)::NUMERIC, 1) AS api_p95_latency_ms
    FROM ops.ops_api_request_log
    WHERE requested_at_utc >= now() - INTERVAL '1 hour'
),
runs_1h AS (
    SELECT
        COALESCE(SUM(rows_in), 0)       AS rows_in_1h,
        COALESCE(SUM(rows_out), 0)      AS rows_out_1h,
        COALESCE(SUM(rows_rejected), 0) AS rows_rejected_1h,
        CASE
            WHEN COALESCE(SUM(rows_in), 0) = 0 THEN 0.0
            ELSE ROUND(100.0 * SUM(rows_rejected)::NUMERIC / SUM(rows_in), 2)
        END AS rejection_rate_pct,
        ROUND(AVG(processing_latency_ms)::NUMERIC, 1) AS avg_processing_latency_ms
    FROM ops.ops_pipeline_run
    WHERE started_at_utc >= now() - INTERVAL '1 hour'
),
dq_24h AS (
    SELECT
        COUNT(*) AS dq_checks_24h,
        COALESCE(ROUND(100.0 * AVG(CASE WHEN passed THEN 1.0 ELSE 0.0 END), 2), 100.0) AS dq_pass_rate_pct
    FROM ops.ops_dq_result
    WHERE checked_at_utc >= now() - INTERVAL '24 hours'
)
SELECT
    ROUND(COALESCE(f.max_data_lag_minutes, -1)::NUMERIC, 1) AS max_data_lag_minutes,
    COALESCE(f.active_locations_reporting, 0)               AS active_locations_reporting,
    COALESCE(a.api_calls_1h, 0)                             AS api_calls_1h,
    COALESCE(a.api_success_rate_pct, 100.0)                 AS api_success_rate_pct,
    COALESCE(a.api_p95_latency_ms, 0.0)                     AS api_p95_latency_ms,
    r.rows_in_1h,
    r.rows_out_1h,
    r.rows_rejected_1h,
    r.rejection_rate_pct,
    COALESCE(r.avg_processing_latency_ms, 0.0)              AS avg_processing_latency_ms,
    d.dq_checks_24h,
    d.dq_pass_rate_pct
FROM freshness f
CROSS JOIN api_1h a
CROSS JOIN runs_1h r
CROSS JOIN dq_24h d;
