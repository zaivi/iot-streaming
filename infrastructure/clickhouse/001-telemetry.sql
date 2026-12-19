CREATE DATABASE IF NOT EXISTS iot;

-- Keep the Kafka position for retry deduplication and troubleshooting.
-- Invalid messages share this landing table so one consumer view handles every record.
CREATE TABLE IF NOT EXISTS iot.telemetry_records
(
    factory_id LowCardinality(String),
    machine_id LowCardinality(String),
    sensor_id LowCardinality(String),
    sensor_type LowCardinality(String),
    unit LowCardinality(String),
    event_id String,
    event_time DateTime64(3, 'UTC'),
    ingestion_time Nullable(DateTime64(3, 'UTC')),
    value Float64,
    sequence_number UInt64,
    quality LowCardinality(String),
    schema_version UInt16,
    kafka_partition UInt64,
    kafka_offset UInt64,
    kafka_time DateTime64(3, 'UTC'),
    validation_error String,
    raw_message String
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (factory_id, sensor_type, event_time, machine_id, sensor_id, kafka_partition, kafka_offset)
TTL toDateTime(event_time) + INTERVAL 7 DAY DELETE;

CREATE TABLE IF NOT EXISTS iot.telemetry_kafka
(
    event_id Nullable(String),
    factory_id Nullable(String),
    machine_id Nullable(String),
    sensor_id Nullable(String),
    sensor_type Nullable(String),
    event_time Nullable(String),
    ingestion_time Nullable(String),
    value Nullable(Float64),
    unit Nullable(String),
    sequence_number Nullable(UInt64),
    quality Nullable(String),
    schema_version Nullable(UInt16)
)
ENGINE = Kafka
SETTINGS kafka_broker_list = 'kafka:29092',
         kafka_topic_list = 'telemetry.raw',
         kafka_group_name = 'clickhouse-telemetry-olap',
         kafka_format = 'JSONEachRow',
         kafka_num_consumers = 1,
         kafka_max_block_size = 10000,
         kafka_flush_interval_ms = 5000,
         kafka_handle_error_mode = 'stream';

CREATE MATERIALIZED VIEW IF NOT EXISTS iot.ingest_telemetry
TO iot.telemetry_records AS
WITH
    parseDateTime64BestEffortOrNull(ifNull(source.event_time, ''), 3, 'UTC') AS parsed_event_time,
    parseDateTime64BestEffortOrNull(ifNull(source.ingestion_time, ''), 3, 'UTC') AS parsed_ingestion_time,
    coalesce(source._timestamp_ms, parsed_event_time, toDateTime64(0, 3, 'UTC')) AS message_time,
    multiIf(
        source._error != '', source._error,
        isNull(source.schema_version) OR source.schema_version != 1, 'Unsupported schema_version',
        isNull(source.value) OR NOT isFinite(source.value), 'Missing or non-finite value',
        empty(trimBoth(ifNull(source.event_id, ''))) OR empty(trimBoth(ifNull(source.factory_id, '')))
            OR empty(trimBoth(ifNull(source.machine_id, ''))) OR empty(trimBoth(ifNull(source.sensor_id, '')))
            OR empty(trimBoth(ifNull(source.sensor_type, ''))) OR empty(trimBoth(ifNull(source.unit, '')))
            OR empty(trimBoth(ifNull(source.quality, ''))), 'Missing identifier, unit or quality',
        isNull(parsed_event_time) OR parsed_event_time < toDateTime64(0, 3, 'UTC')
            OR parsed_event_time > message_time + INTERVAL 60 SECOND, 'Invalid event_time',
        isNull(parsed_ingestion_time), 'Invalid ingestion_time',
        isNull(source.sequence_number), 'Missing sequence_number',
        ''
    ) AS error
SELECT
    ifNull(source.factory_id, '') AS factory_id,
    ifNull(source.machine_id, '') AS machine_id,
    ifNull(source.sensor_id, '') AS sensor_id,
    ifNull(source.sensor_type, '') AS sensor_type,
    ifNull(source.unit, '') AS unit,
    ifNull(source.event_id, '') AS event_id,
    if(error = '', assumeNotNull(parsed_event_time), message_time) AS event_time,
    parsed_ingestion_time AS ingestion_time,
    ifNull(source.value, 0) AS value,
    ifNull(source.sequence_number, 0) AS sequence_number,
    ifNull(source.quality, '') AS quality,
    ifNull(source.schema_version, 0) AS schema_version,
    source._partition AS kafka_partition,
    source._offset AS kafka_offset,
    message_time AS kafka_time,
    error AS validation_error,
    source._raw_message AS raw_message
FROM iot.telemetry_kafka AS source;

-- FINAL reconciles redeliveries even before background merges run.
CREATE VIEW IF NOT EXISTS iot.sensor_readings AS
SELECT factory_id, machine_id, sensor_id, sensor_type, unit, event_id, event_time,
       ingestion_time, value, sequence_number, quality, schema_version,
       kafka_partition, kafka_offset, kafka_time
FROM iot.telemetry_records FINAL
WHERE validation_error = '';

CREATE VIEW IF NOT EXISTS iot.rejected_readings AS
SELECT kafka_partition, kafka_offset, kafka_time, event_id, validation_error, raw_message
FROM iot.telemetry_records FINAL
WHERE validation_error != '';
