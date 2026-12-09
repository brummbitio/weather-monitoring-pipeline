-- =============================================================================
-- 02_tables.sql
-- Star schema (weather) + operational audit tables (ops) + UNLOGGED staging
-- =============================================================================

-- -----------------------------------------------------------------------------
-- Dimension Tables (weather)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS weather.dim_location (
    location_id     SMALLINT      PRIMARY KEY,
    location_code   CHAR(3)       UNIQUE NOT NULL,
    location_name   VARCHAR(50)   NOT NULL,
    admin_type      VARCHAR(10)   NOT NULL CHECK (admin_type IN ('KOTA', 'KABUPATEN')),
    latitude        NUMERIC(8,5)  NOT NULL,
    longitude       NUMERIC(8,5)  NOT NULL,
    grid_latitude   NUMERIC(8,5),
    grid_longitude  NUMERIC(8,5),
    elevation_m     NUMERIC(7,1),
    timezone        VARCHAR(30)   NOT NULL DEFAULT 'Asia/Jakarta',
    is_active       BOOLEAN       NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS weather.dim_weather_code (
    weather_code        SMALLINT     PRIMARY KEY,
    description_en      VARCHAR(60)  NOT NULL,
    description_id      VARCHAR(60)  NOT NULL,
    category            VARCHAR(20)  NOT NULL,
    severity_rank       SMALLINT     NOT NULL,
    is_tropical_anomaly BOOLEAN      NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS weather.dim_date (
    date_key      INTEGER      PRIMARY KEY,
    full_date     DATE         UNIQUE NOT NULL,
    year          SMALLINT     NOT NULL,
    month         SMALLINT     NOT NULL,
    day           SMALLINT     NOT NULL,
    week_of_year  SMALLINT     NOT NULL,
    day_of_week   SMALLINT     NOT NULL CHECK (day_of_week BETWEEN 1 AND 7),
    day_name      VARCHAR(10)  NOT NULL,
    is_weekend    BOOLEAN      NOT NULL
);

CREATE TABLE IF NOT EXISTS weather.dim_alert_threshold (
    threshold_id  SMALLINT      PRIMARY KEY,
    metric        VARCHAR(20)   NOT NULL CHECK (metric IN ('PRECIPITATION', 'WIND_SPEED')),
    window_hours  SMALLINT      NOT NULL CHECK (window_hours IN (1, 24)),
    aggregation   VARCHAR(5)    NOT NULL CHECK (aggregation IN ('SUM', 'MAX')),
    level         VARCHAR(10)   NOT NULL CHECK (level IN ('WASPADA', 'SIAGA', 'AWAS')),
    level_rank    SMALLINT      NOT NULL CHECK (level_rank BETWEEN 1 AND 3),
    min_value     NUMERIC(8,2)  NOT NULL,
    unit          VARCHAR(10)   NOT NULL,
    basis         VARCHAR(100),
    UNIQUE (metric, window_hours, level)
);

-- -----------------------------------------------------------------------------
-- Fact Tables (weather)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS weather.fact_weather_observation (
    location_id            SMALLINT      NOT NULL REFERENCES weather.dim_location (location_id),
    observation_time_utc   TIMESTAMPTZ   NOT NULL,
    observation_time_wib   TIMESTAMP     NOT NULL,
    date_key               INTEGER       NOT NULL REFERENCES weather.dim_date (date_key),
    interval_seconds       INTEGER       NOT NULL DEFAULT 900,
    temperature_c          NUMERIC(5,2)  CHECK (temperature_c BETWEEN 5 AND 45),
    relative_humidity_pct  NUMERIC(5,2)  CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm       NUMERIC(6,2)  CHECK (precipitation_mm BETWEEN 0 AND 200),
    wind_speed_kmh         NUMERIC(6,2)  CHECK (wind_speed_kmh BETWEEN 0 AND 150),
    weather_code           SMALLINT      REFERENCES weather.dim_weather_code (weather_code),
    dq_status              VARCHAR(8)    NOT NULL DEFAULT 'VALID'
                                         CHECK (dq_status IN ('VALID', 'FLAGGED')),
    ingested_at_utc        TIMESTAMPTZ,
    loaded_at_utc          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, observation_time_utc)
);

CREATE INDEX IF NOT EXISTS idx_fact_obs_date_loc
    ON weather.fact_weather_observation (date_key, location_id);

CREATE TABLE IF NOT EXISTS weather.fact_weather_hourly (
    location_id            SMALLINT      NOT NULL REFERENCES weather.dim_location (location_id),
    valid_time_utc         TIMESTAMPTZ   NOT NULL,
    data_source            VARCHAR(8)    NOT NULL CHECK (data_source IN ('ARCHIVE', 'FORECAST')),
    valid_time_wib         TIMESTAMP     NOT NULL,
    date_key               INTEGER       NOT NULL REFERENCES weather.dim_date (date_key),
    temperature_c          NUMERIC(5,2)  CHECK (temperature_c BETWEEN 5 AND 45),
    relative_humidity_pct  NUMERIC(5,2)  CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm       NUMERIC(6,2)  CHECK (precipitation_mm BETWEEN 0 AND 200),
    wind_speed_kmh         NUMERIC(6,2)  CHECK (wind_speed_kmh BETWEEN 0 AND 150),
    weather_code           SMALLINT      REFERENCES weather.dim_weather_code (weather_code),
    fetched_at_utc         TIMESTAMPTZ   NOT NULL,
    dq_status              VARCHAR(8)    NOT NULL DEFAULT 'VALID'
                                         CHECK (dq_status IN ('VALID', 'FLAGGED')),
    loaded_at_utc          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, valid_time_utc, data_source)
);

CREATE INDEX IF NOT EXISTS idx_fact_hourly_date_loc
    ON weather.fact_weather_hourly (date_key, location_id);

-- -----------------------------------------------------------------------------
-- Aggregation & Alert Tables (weather)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS weather.agg_observation_hourly (
    location_id             SMALLINT      NOT NULL REFERENCES weather.dim_location (location_id),
    window_start_utc        TIMESTAMPTZ   NOT NULL,
    window_end_utc          TIMESTAMPTZ   NOT NULL,
    window_start_wib        TIMESTAMP     NOT NULL,
    date_key                INTEGER       NOT NULL REFERENCES weather.dim_date (date_key),
    avg_temperature_c       NUMERIC(5,2),
    avg_humidity_pct        NUMERIC(5,2),
    total_precipitation_mm  NUMERIC(7,2),
    max_wind_speed_kmh      NUMERIC(6,2),
    worst_weather_code      SMALLINT      REFERENCES weather.dim_weather_code (weather_code),
    observation_count       SMALLINT      NOT NULL,
    updated_at_utc          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, window_start_utc)
);

CREATE TABLE IF NOT EXISTS weather.agg_weather_daily (
    location_id             SMALLINT      NOT NULL REFERENCES weather.dim_location (location_id),
    date_key                INTEGER       NOT NULL REFERENCES weather.dim_date (date_key),
    avg_temperature_c       NUMERIC(5,2),
    min_temperature_c       NUMERIC(5,2),
    max_temperature_c       NUMERIC(5,2),
    avg_humidity_pct        NUMERIC(5,2),
    total_precipitation_mm  NUMERIC(7,2),
    rainy_hours             SMALLINT,
    max_wind_speed_kmh      NUMERIC(6,2),
    worst_weather_code      SMALLINT      REFERENCES weather.dim_weather_code (weather_code),
    hours_available         SMALLINT      NOT NULL CHECK (hours_available BETWEEN 0 AND 24),
    is_complete             BOOLEAN       NOT NULL,
    basis                   VARCHAR(12)   NOT NULL CHECK (basis IN ('ARCHIVE', 'OBSERVATION')),
    updated_at_utc          TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (location_id, date_key)
);

CREATE TABLE IF NOT EXISTS weather.alert_event (
    alert_id          BIGINT        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    location_id       SMALLINT      NOT NULL REFERENCES weather.dim_location (location_id),
    threshold_id      SMALLINT      NOT NULL REFERENCES weather.dim_alert_threshold (threshold_id),
    observed_value    NUMERIC(8,2)  NOT NULL,
    window_start_utc  TIMESTAMPTZ   NOT NULL,
    window_end_utc    TIMESTAMPTZ   NOT NULL,
    triggered_at_utc  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    source_table      VARCHAR(30)   NOT NULL,
    UNIQUE (location_id, threshold_id, window_start_utc)
);

CREATE INDEX IF NOT EXISTS idx_alert_event_triggered
    ON weather.alert_event (triggered_at_utc DESC);

-- -----------------------------------------------------------------------------
-- UNLOGGED Staging Tables for Idempotent Spark JDBC Upserts
-- -----------------------------------------------------------------------------

CREATE UNLOGGED TABLE IF NOT EXISTS weather.stg_observation (
    location_id            SMALLINT,
    observation_time_utc   TIMESTAMPTZ,
    observation_time_wib   TIMESTAMP,
    date_key               INTEGER,
    interval_seconds       INTEGER,
    temperature_c          NUMERIC(5,2),
    relative_humidity_pct  NUMERIC(5,2),
    precipitation_mm       NUMERIC(6,2),
    wind_speed_kmh         NUMERIC(6,2),
    weather_code           SMALLINT,
    dq_status              VARCHAR(8),
    ingested_at_utc        TIMESTAMPTZ
);

CREATE UNLOGGED TABLE IF NOT EXISTS weather.stg_hourly (
    location_id            SMALLINT,
    valid_time_utc         TIMESTAMPTZ,
    data_source            VARCHAR(8),
    valid_time_wib         TIMESTAMP,
    date_key               INTEGER,
    temperature_c          NUMERIC(5,2),
    relative_humidity_pct  NUMERIC(5,2),
    precipitation_mm       NUMERIC(6,2),
    wind_speed_kmh         NUMERIC(6,2),
    weather_code           SMALLINT,
    fetched_at_utc         TIMESTAMPTZ,
    dq_status              VARCHAR(8)
);

CREATE UNLOGGED TABLE IF NOT EXISTS weather.stg_agg_hourly (
    location_id             SMALLINT,
    window_start_utc        TIMESTAMPTZ,
    window_end_utc          TIMESTAMPTZ,
    window_start_wib        TIMESTAMP,
    date_key                INTEGER,
    avg_temperature_c       NUMERIC(5,2),
    avg_humidity_pct        NUMERIC(5,2),
    total_precipitation_mm  NUMERIC(7,2),
    max_wind_speed_kmh      NUMERIC(6,2),
    worst_weather_code      SMALLINT,
    observation_count       SMALLINT
);

CREATE UNLOGGED TABLE IF NOT EXISTS weather.stg_agg_daily (
    location_id             SMALLINT,
    date_key                INTEGER,
    avg_temperature_c       NUMERIC(5,2),
    min_temperature_c       NUMERIC(5,2),
    max_temperature_c       NUMERIC(5,2),
    avg_humidity_pct        NUMERIC(5,2),
    total_precipitation_mm  NUMERIC(7,2),
    rainy_hours             SMALLINT,
    max_wind_speed_kmh      NUMERIC(6,2),
    worst_weather_code      SMALLINT,
    hours_available         SMALLINT,
    is_complete             BOOLEAN,
    basis                   VARCHAR(12)
);

-- -----------------------------------------------------------------------------
-- Operational & Audit Tables (ops)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS ops.ops_api_request_log (
    request_id        BIGINT        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    requested_at_utc  TIMESTAMPTZ   NOT NULL DEFAULT now(),
    component         VARCHAR(10)   NOT NULL CHECK (component IN ('PRODUCER', 'BATCH')),
    endpoint          VARCHAR(10)   NOT NULL CHECK (endpoint IN ('FORECAST', 'ARCHIVE')),
    location_id       SMALLINT      NOT NULL REFERENCES weather.dim_location (location_id),
    attempt           SMALLINT      NOT NULL CHECK (attempt BETWEEN 1 AND 4),
    http_status       SMALLINT,
    success           BOOLEAN       NOT NULL,
    latency_ms        INTEGER,
    api_generation_ms NUMERIC(8,3),
    error_message     VARCHAR(200),
    raw_path          VARCHAR(300)
);

CREATE INDEX IF NOT EXISTS idx_ops_api_req_time_comp
    ON ops.ops_api_request_log (requested_at_utc DESC, component);

CREATE TABLE IF NOT EXISTS ops.ops_pipeline_run (
    run_id                UUID          PRIMARY KEY,
    pipeline              VARCHAR(40)   NOT NULL,
    task                  VARCHAR(40),
    batch_id              BIGINT,
    started_at_utc        TIMESTAMPTZ   NOT NULL,
    ended_at_utc          TIMESTAMPTZ,
    status                VARCHAR(10)   NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED', 'SKIPPED')),
    rows_in               INTEGER       DEFAULT 0,
    rows_out              INTEGER       DEFAULT 0,
    rows_rejected         INTEGER       DEFAULT 0,
    processing_latency_ms INTEGER,
    error_message         TEXT
);

CREATE INDEX IF NOT EXISTS idx_ops_run_pipeline_start
    ON ops.ops_pipeline_run (pipeline, started_at_utc DESC);

CREATE TABLE IF NOT EXISTS ops.ops_dq_result (
    result_id       BIGINT        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          UUID          NOT NULL REFERENCES ops.ops_pipeline_run (run_id),
    rule_id         VARCHAR(6)    NOT NULL,
    target_table    VARCHAR(50)   NOT NULL,
    rows_checked    INTEGER       NOT NULL,
    rows_failed     INTEGER       NOT NULL,
    passed          BOOLEAN       NOT NULL,
    checked_at_utc  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ops_dq_run
    ON ops.ops_dq_result (run_id);

CREATE TABLE IF NOT EXISTS ops.ops_rejected_record (
    reject_id        BIGINT        GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id           UUID          NOT NULL REFERENCES ops.ops_pipeline_run (run_id),
    rule_id          VARCHAR(6)    NOT NULL,
    source           VARCHAR(10)   NOT NULL CHECK (source IN ('CURRENT', 'FORECAST', 'ARCHIVE')),
    location_code    CHAR(3),
    payload          JSONB         NOT NULL,
    reason           VARCHAR(200)  NOT NULL,
    quarantine_path  VARCHAR(300),
    rejected_at_utc  TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_ops_rejected_time_rule
    ON ops.ops_rejected_record (rejected_at_utc DESC, rule_id);
