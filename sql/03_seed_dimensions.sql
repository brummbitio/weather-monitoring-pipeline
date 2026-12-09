-- =============================================================================
-- 03_seed_dimensions.sql
-- Idempotent seed data for dim_location, dim_weather_code, dim_date,
-- and dim_alert_threshold.
-- =============================================================================

-- 1. dim_location (5 cities/regencies in East Java)
INSERT INTO weather.dim_location
    (location_id, location_code, location_name, admin_type, latitude, longitude, timezone, is_active)
VALUES
    (1, 'MLG', 'Kota Malang',      'KOTA',      -7.98000, 112.63000, 'Asia/Jakarta', TRUE),
    (2, 'BTU', 'Kota Batu',        'KOTA',      -7.87000, 112.52000, 'Asia/Jakarta', TRUE),
    (3, 'SBY', 'Kota Surabaya',    'KOTA',      -7.25000, 112.75000, 'Asia/Jakarta', TRUE),
    (4, 'KDR', 'Kota Kediri',      'KOTA',      -7.82000, 112.02000, 'Asia/Jakarta', TRUE),
    (5, 'JBR', 'Kabupaten Jember', 'KABUPATEN', -8.17000, 113.70000, 'Asia/Jakarta', TRUE)
ON CONFLICT (location_id) DO UPDATE SET
    location_name = EXCLUDED.location_name,
    admin_type    = EXCLUDED.admin_type,
    latitude      = EXCLUDED.latitude,
    longitude     = EXCLUDED.longitude,
    is_active     = EXCLUDED.is_active;

-- 2. dim_weather_code (WMO codes)
INSERT INTO weather.dim_weather_code
    (weather_code, description_en, description_id, category, severity_rank, is_tropical_anomaly)
VALUES
    (0,  'Clear sky',                       'Cerah',                                'Cerah',       0, FALSE),
    (1,  'Mainly clear',                    'Cerah sebagian',                       'Cerah',       0, FALSE),
    (2,  'Partly cloudy',                   'Berawan sebagian',                     'Berawan',     1, FALSE),
    (3,  'Overcast',                        'Berawan tebal',                        'Berawan',     1, FALSE),
    (45, 'Fog',                             'Kabut',                                'Kabut',       2, FALSE),
    (48, 'Depositing rime fog',             'Kabut beku',                           'Kabut',       2, FALSE),
    (51, 'Drizzle: light',                  'Gerimis ringan',                       'Gerimis',     3, FALSE),
    (53, 'Drizzle: moderate',               'Gerimis sedang',                       'Gerimis',     3, FALSE),
    (55, 'Drizzle: dense',                  'Gerimis lebat',                        'Gerimis',     3, FALSE),
    (56, 'Freezing drizzle: light',         'Gerimis beku ringan',                  'Gerimis',     3, TRUE),
    (57, 'Freezing drizzle: dense',         'Gerimis beku lebat',                   'Gerimis',     3, TRUE),
    (61, 'Rain: slight',                    'Hujan ringan',                         'Hujan',       4, FALSE),
    (63, 'Rain: moderate',                  'Hujan sedang',                         'Hujan',       4, FALSE),
    (65, 'Rain: heavy',                     'Hujan lebat',                          'Hujan',       4, FALSE),
    (66, 'Freezing rain: light',            'Hujan beku ringan',                    'Hujan',       4, TRUE),
    (67, 'Freezing rain: heavy',            'Hujan beku lebat',                     'Hujan',       4, TRUE),
    (71, 'Snow fall: slight',               'Salju ringan',                         'Salju',       4, TRUE),
    (73, 'Snow fall: moderate',             'Salju sedang',                         'Salju',       4, TRUE),
    (75, 'Snow fall: heavy',                'Salju lebat',                          'Salju',       4, TRUE),
    (77, 'Snow grains',                     'Butiran salju',                        'Salju',       4, TRUE),
    (80, 'Rain showers: slight',            'Hujan lokal ringan',                   'Hujan lokal', 5, FALSE),
    (81, 'Rain showers: moderate',          'Hujan lokal sedang',                   'Hujan lokal', 5, FALSE),
    (82, 'Rain showers: violent',           'Hujan lokal sangat deras',             'Hujan lokal', 5, FALSE),
    (85, 'Snow showers: slight',            'Hujan salju lokal ringan',             'Hujan lokal', 5, TRUE),
    (86, 'Snow showers: heavy',             'Hujan salju lokal lebat',              'Hujan lokal', 5, TRUE),
    (95, 'Thunderstorm: slight/moderate',   'Badai petir',                          'Badai petir', 6, FALSE),
    (96, 'Thunderstorm with slight hail',   'Badai petir disertai hujan es ringan', 'Badai petir', 6, FALSE),
    (97, 'Heavy thunderstorm',              'Badai petir kuat',                     'Badai petir', 6, FALSE),
    (99, 'Thunderstorm with heavy hail',    'Badai petir disertai hujan es lebat',  'Badai petir', 6, FALSE)
ON CONFLICT (weather_code) DO UPDATE SET
    description_en      = EXCLUDED.description_en,
    description_id      = EXCLUDED.description_id,
    category            = EXCLUDED.category,
    severity_rank       = EXCLUDED.severity_rank,
    is_tropical_anomaly = EXCLUDED.is_tropical_anomaly;

-- 3. dim_date (2020-01-01 to 2030-12-31)
INSERT INTO weather.dim_date
    (date_key, full_date, year, month, day, week_of_year, day_of_week, day_name, is_weekend)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER            AS date_key,
    d::DATE                                    AS full_date,
    EXTRACT(YEAR  FROM d)::SMALLINT            AS year,
    EXTRACT(MONTH FROM d)::SMALLINT            AS month,
    EXTRACT(DAY   FROM d)::SMALLINT            AS day,
    EXTRACT(WEEK  FROM d)::SMALLINT            AS week_of_year,
    EXTRACT(ISODOW FROM d)::SMALLINT           AS day_of_week,
    CASE EXTRACT(ISODOW FROM d)::INT
        WHEN 1 THEN 'Senin'
        WHEN 2 THEN 'Selasa'
        WHEN 3 THEN 'Rabu'
        WHEN 4 THEN 'Kamis'
        WHEN 5 THEN 'Jumat'
        WHEN 6 THEN 'Sabtu'
        WHEN 7 THEN 'Minggu'
    END                                        AS day_name,
    EXTRACT(ISODOW FROM d) IN (6, 7)           AS is_weekend
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day'::INTERVAL) AS gs(d)
ON CONFLICT (date_key) DO NOTHING;

-- 4. dim_alert_threshold (BMKG + team design thresholds)
INSERT INTO weather.dim_alert_threshold
    (threshold_id, metric, window_hours, aggregation, level, level_rank, min_value, unit, basis)
VALUES
    (1, 'PRECIPITATION', 1,  'SUM', 'WASPADA', 1,  10.00, 'mm',   'Hujan lebat, 10-20 mm per jam (BMKG)'),
    (2, 'PRECIPITATION', 1,  'SUM', 'SIAGA',   2,  20.00, 'mm',   'Hujan sangat lebat, >20 mm per jam (BMKG)'),
    (3, 'PRECIPITATION', 24, 'SUM', 'WASPADA', 1,  50.00, 'mm',   'Hujan lebat, 50-100 mm per hari (BMKG)'),
    (4, 'PRECIPITATION', 24, 'SUM', 'SIAGA',   2, 100.00, 'mm',   'Hujan sangat lebat, >100 mm per hari (BMKG)'),
    (5, 'PRECIPITATION', 24, 'SUM', 'AWAS',    3, 150.00, 'mm',   'Parameter desain tim'),
    (6, 'WIND_SPEED',    1,  'MAX', 'WASPADA', 1,  40.00, 'km/h', 'Parameter desain, skala Beaufort 6'),
    (7, 'WIND_SPEED',    1,  'MAX', 'SIAGA',   2,  50.00, 'km/h', 'Parameter desain, skala Beaufort 7'),
    (8, 'WIND_SPEED',    1,  'MAX', 'AWAS',    3,  62.00, 'km/h', 'Parameter desain, skala Beaufort 8')
ON CONFLICT (threshold_id) DO UPDATE SET
    min_value = EXCLUDED.min_value,
    basis     = EXCLUDED.basis;
