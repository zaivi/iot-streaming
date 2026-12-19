-- Factory comparison: temperature distribution and fleet-wide peaks.
SELECT
    factory_id,
    count() AS samples,
    round(avg(value), 2) AS avg_celsius,
    round(quantileTDigest(0.95)(value), 2) AS p95_celsius,
    round(max(value), 2) AS max_celsius
FROM iot.sensor_readings
WHERE event_time >= now() - INTERVAL 1 HOUR
    AND sensor_type = 'temperature' AND unit = 'celsius' AND quality = 'GOOD'
GROUP BY factory_id
ORDER BY p95_celsius DESC;

-- Machine condition: rank machines by recent vibration and threshold exceedances.
SELECT
    factory_id,
    machine_id,
    sensor_id,
    count() AS samples,
    round(quantileTDigest(0.95)(value), 2) AS p95_mm_per_second,
    round(stddevPop(value), 2) AS vibration_stddev,
    round(100.0 * countIf(value > 3.5) / count(), 2) AS pct_above_demo_threshold
FROM iot.sensor_readings
WHERE event_time >= now() - INTERVAL 1 HOUR
    AND sensor_type = 'vibration' AND unit = 'mm_per_second' AND quality = 'GOOD'
GROUP BY factory_id, machine_id, sensor_id
ORDER BY p95_mm_per_second DESC
LIMIT 15;

-- Drill down into minute-by-minute behavior by machine and sensor.
SELECT
    toStartOfMinute(event_time) AS minute,
    machine_id,
    sensor_type,
    unit,
    count() AS samples,
    round(avg(value), 2) AS average,
    round(min(value), 2) AS minimum,
    round(max(value), 2) AS maximum
FROM iot.sensor_readings
WHERE event_time >= now() - INTERVAL 10 MINUTE
    AND factory_id = 'factory-01' AND machine_id = 'machine-01' AND quality = 'GOOD'
GROUP BY minute, machine_id, sensor_type, unit
ORDER BY minute DESC, sensor_type, unit;

-- Power comparison: kWh estimate assumes the default one-second sampling.
SELECT
    factory_id,
    machine_id,
    count() AS power_samples,
    round(avg(value), 2) AS avg_kw,
    round(sum(value) / 3600, 3) AS estimated_kwh
FROM iot.sensor_readings
WHERE event_time >= now() - INTERVAL 1 HOUR
    AND sensor_type = 'power' AND unit = 'kilowatts' AND quality = 'GOOD'
GROUP BY factory_id, machine_id
ORDER BY estimated_kwh DESC;

-- Stream health: producer latency, quality flags and duplicate event IDs.
SELECT
    factory_id,
    count() AS records,
    count() - uniqExact(event_id) AS repeated_event_ids,
    countIf(quality != 'GOOD') AS non_good_records,
    round(quantileTDigest(0.95)(dateDiff('millisecond', event_time, ingestion_time)), 1) AS p95_delay_ms,
    countIf(dateDiff('millisecond', event_time, ingestion_time) > 2000) AS delayed_over_2s
FROM iot.sensor_readings
WHERE event_time >= now() - INTERVAL 1 HOUR
GROUP BY factory_id
ORDER BY factory_id;

-- Ingestion failures: rejected Kafka records by reason.
SELECT validation_error, count() AS rejected
FROM iot.rejected_readings
WHERE kafka_time >= now() - INTERVAL 1 HOUR
GROUP BY validation_error
ORDER BY rejected DESC;
