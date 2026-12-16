\getenv database_name POSTGRES_DB
\getenv grafana_password GRAFANA_DB_PASSWORD

BEGIN;

CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE SCHEMA telemetry;

CREATE ROLE grafana_reader LOGIN PASSWORD :'grafana_password';
GRANT CONNECT ON DATABASE :"database_name" TO grafana_reader;
GRANT USAGE ON SCHEMA telemetry TO grafana_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA telemetry GRANT SELECT ON TABLES TO grafana_reader;

COMMIT;
