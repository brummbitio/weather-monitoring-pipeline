#!/usr/bin/env bash
set -euo pipefail

export PGPASSWORD="${POSTGRES_PASSWORD}"
PSQL_BASE="psql -h postgres -U ${POSTGRES_USER} -v ON_ERROR_STOP=1"

echo "[db-init] Creating Airflow role & database if missing..."
${PSQL_BASE} -d postgres <<SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${AIRFLOW_DB_USER}') THEN
        EXECUTE format('CREATE ROLE %I LOGIN PASSWORD %L', '${AIRFLOW_DB_USER}', '${AIRFLOW_DB_PASSWORD}');
    ELSE
        EXECUTE format('ALTER ROLE %I WITH PASSWORD %L', '${AIRFLOW_DB_USER}', '${AIRFLOW_DB_PASSWORD}');
    END IF;
END
\$\$;
SQL

DB_EXISTS=$(${PSQL_BASE} -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='${AIRFLOW_DB_NAME}'")
if [ "${DB_EXISTS}" != "1" ]; then
    ${PSQL_BASE} -d postgres -c "CREATE DATABASE \"${AIRFLOW_DB_NAME}\" OWNER \"${AIRFLOW_DB_USER}\";"
fi

echo "[db-init] Creating least-privilege roles (etl_writer, dashboard_reader)..."
${PSQL_BASE} -d "${POSTGRES_DB}" <<SQL
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'etl_writer') THEN
        EXECUTE format('CREATE ROLE etl_writer LOGIN PASSWORD %L', '${ETL_WRITER_PASSWORD}');
    ELSE
        EXECUTE format('ALTER ROLE etl_writer WITH PASSWORD %L', '${ETL_WRITER_PASSWORD}');
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dashboard_reader') THEN
        EXECUTE format('CREATE ROLE dashboard_reader LOGIN PASSWORD %L', '${DASHBOARD_READER_PASSWORD}');
    ELSE
        EXECUTE format('ALTER ROLE dashboard_reader WITH PASSWORD %L', '${DASHBOARD_READER_PASSWORD}');
    END IF;
END
\$\$;
SQL

echo "[db-init] Applying schema, tables, seed dimensions, and views..."
${PSQL_BASE} -d "${POSTGRES_DB}" -f /sql/01_roles_and_schemas.sql
${PSQL_BASE} -d "${POSTGRES_DB}" -f /sql/02_tables.sql
${PSQL_BASE} -d "${POSTGRES_DB}" -f /sql/03_seed_dimensions.sql
${PSQL_BASE} -d "${POSTGRES_DB}" -f /sql/04_views_and_grants.sql

echo "[db-init] Applying least-privilege grants..."
${PSQL_BASE} -d "${POSTGRES_DB}" <<SQL
-- Revoke default public create
REVOKE CREATE ON SCHEMA public FROM PUBLIC;

-- etl_writer: read/write on weather and ops tables & sequences (no DDL)
GRANT USAGE ON SCHEMA weather, ops TO etl_writer;
GRANT SELECT, INSERT, UPDATE, TRUNCATE ON ALL TABLES IN SCHEMA weather TO etl_writer;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA ops TO etl_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA weather, ops TO etl_writer;

-- dashboard_reader: SELECT only on serving views & dim_location (no write)
GRANT USAGE ON SCHEMA weather, ops TO dashboard_reader;
REVOKE ALL ON ALL TABLES IN SCHEMA weather, ops FROM dashboard_reader;
GRANT SELECT ON
    weather.vw_latest_condition,
    weather.vw_hourly_trend_24h,
    weather.vw_forecast_next_48h,
    weather.vw_daily_summary_30d,
    weather.vw_active_alerts,
    weather.dim_location,
    ops.vw_pipeline_health
TO dashboard_reader;
SQL

echo "[db-init] Initialization completed successfully."
