\getenv flink_password FLINK_DB_PASSWORD

BEGIN;

CREATE TABLE IF NOT EXISTS telemetry.sensor_windows (
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL,
    factory_id text NOT NULL,
    machine_id text NOT NULL,
    sensor_type text NOT NULL,
    unit text NOT NULL,
    sample_count bigint NOT NULL CHECK (sample_count > 0),
    avg_value double precision NOT NULL,
    min_value double precision NOT NULL,
    max_value double precision NOT NULL,
    PRIMARY KEY (factory_id, machine_id, sensor_type, unit, window_start),
    CHECK (window_end = window_start + interval '10 seconds')
);

SELECT create_hypertable('telemetry.sensor_windows', by_range('window_start'), if_not_exists => true);

SELECT 'CREATE ROLE flink_writer LOGIN' WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = 'flink_writer'
) \gexec
ALTER ROLE flink_writer PASSWORD :'flink_password';
GRANT CONNECT ON DATABASE iot TO flink_writer;
GRANT USAGE ON SCHEMA telemetry TO flink_writer;
GRANT SELECT, INSERT, UPDATE ON telemetry.sensor_windows TO flink_writer;
GRANT SELECT ON telemetry.sensor_windows TO grafana_reader;

COMMIT;
