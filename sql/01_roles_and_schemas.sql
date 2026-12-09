-- =============================================================================
-- 01_roles_and_schemas.sql
-- Create Airflow metadata database, application schemas, and least-privilege roles.
-- Executed by db-init using envsubst or psql variables.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS weather;
CREATE SCHEMA IF NOT EXISTS ops;
