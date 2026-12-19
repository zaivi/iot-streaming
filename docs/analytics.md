# Streaming OLAP with ClickHouse

The lab has two query paths with different data granularity.

| Path | Data | Example questions |
| --- | --- | --- |
| Flink → TimescaleDB → Grafana | Closed 10-second event-time windows | Is the machine temperature rising now? Are counts stable? |
| Kafka → ClickHouse → Grafana | Individual sensor readings, including late events | Which machines have unusual distributions? What happened before a fault? How do factories compare across a shift? |

## Run the analytics

```sh
make pipeline
make analytics
make test-pipeline
```

Use the [SQL console](http://127.0.0.1:8123/play) with user `iot_analyst` and `CLICKHOUSE_PASSWORD` in `.env`, or run the queries in [telemetry.sql](../serving/analytics/telemetry.sql). The Compose service exposes HTTP on port 8123 and the native protocol on 9000, both on localhost. The bundled SQL account administers this local lab database.

### Factory Analytics dashboard

Open [Factory Analytics](http://127.0.0.1:3000/d/factory-analytics/factory-analytics) in Grafana using the admin password from `.env`. The dashboard is provisioned automatically and refreshes every 30 seconds. Select a time range and one or more factories or machines. The drill-down sensor selector changes the sensor trend and statistics panels.

| Dashboard section | Visuals |
| --- | --- |
| Overview | Validated readings, reporting machines, P95 producer delay and estimated kWh |
| Equipment health | Average/P95 factory temperature trends and a vibration ranking with threshold exceedance |
| Sensor drill-down | Sensor average over time and a table with sample count, average, min and max |
| Energy | Top 12 machines by estimated kWh |
| Stream quality | P95 producer delay trends, repeated event IDs, non-GOOD quality flags, delayed and rejected records |

The rejection table always shows all factories for the selected time range because rejected messages may lack valid identifiers. The dashboard uses the ClickHouse native protocol and a separate read-only `grafana_reader` account. Its generated password is stored as `GRAFANA_CLICKHOUSE_PASSWORD` in `.env`; the user configuration applies on fresh and existing ClickHouse volumes.

For an interactive native SQL session:

```sh
docker compose exec clickhouse sh -ec 'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --database iot'
```

## Analytics use cases

| Priority | Use case | Metric or query | Decision it supports |
| --- | --- | --- | --- |
| P0 | Fleet health | Temperature p95 and maximum per factory and machine | Which equipment needs investigation? |
| P0 | Condition monitoring | Vibration p95, standard deviation, and share above an illustrative threshold | Which machines show increasing instability? |
| P0 | Sensor drill-down | Minute average, min, max, and count by machine, sensor, and unit | What happened around a specific abnormal event? |
| P0 | Energy monitoring | Average kW and estimated kWh by machine or factory | Which equipment consumes the most power? |
| P0 | Streaming data quality | Producer-side delay p95, duplicate event IDs, quality flags, rejected events | Which factories have unreliable readings or delayed messages? |
| P1 | Root cause investigation | Minute-level correlations across temperature, vibration, pressure, flow and power | Which measurements change together around an incident? |
| P1 | Shift comparison | Hourly or shift-level distributions and threshold exposure | Does equipment behave differently by operating period? |
| P1 | Sensor availability | Observed reading counts and gaps per sensor compared with an inventory and expected cadence | Which sensors stopped reporting or sampled irregularly? |
| P2 | Production and maintenance | Join telemetry to status, production, configuration and maintenance events | What are downtime, OEE, energy per good unit, and failure precursors? |

P0 queries are executable today. P1 can build on the current raw readings. Availability for completely silent sensors needs a sensor inventory. For shift comparison, define shift boundaries and factory time zones first. Maintenance, production and OEE require the reserved Kafka topics to have real event records.

The SQL examples use `GOOD` readings for physical measurements, keep sensor types and units separate, and compute approximate percentiles using ClickHouse's t-digest aggregate. The vibration threshold of 3.5 mm/s is illustrative; actual thresholds depend on machine and sensor configuration. The energy query assumes one power reading per second, the default simulator cadence, and estimates kWh over the observed samples. A variable sampling interval needs integration over timestamps and explicit treatment of gaps.

## Data model and streaming semantics

- `iot.telemetry_kafka` uses the native Kafka table engine with consumer group `clickhouse-telemetry-olap`. It starts at the earliest retained offset for partitions without a committed position and resumes from committed positions afterward. The materialized view `iot.ingest_telemetry` batches incoming messages into the landing table with a five-second flush interval.
- `iot.telemetry_records` uses `ReplacingMergeTree` with a month-based event-time partition, a seven-day TTL and a sorting key beginning with factory, sensor type and event time. Individual sensor IDs, event IDs, producer timestamps, quality, and Kafka partition/offset are preserved. Invalid records use the Kafka message timestamp as their storage time and carry a validation reason.
- `iot.sensor_readings` exposes validated readings using `FINAL` to reconcile duplicate deliveries of the same immutable Kafka record before query aggregation. Producer duplicates appended at different offsets remain distinct and can be quantified using event IDs. The landing table and consumer assume the Kafka topic is not recreated with reused offsets while old ClickHouse rows are retained.
- `iot.rejected_readings` exposes schema and parsing failures by Kafka position and reason, including the raw message when Kafka's parser fails. The ClickHouse validation requires the full producer envelope. It measures quality and delay independently of the Flink window policy.

The independent consumer has at-least-once delivery semantics. ClickHouse accepts late telemetry within its retained event-time horizon. The Kafka broker retains approximately 24 hours of history, so a fresh ClickHouse consumer can only backfill what is still available in Kafka. TTL cleanup runs during background merges.

The deterministic test fixture demonstrates the difference between live windows and retrospective queries.

| First 10-second window | Samples | Average | Maximum |
| --- | ---: | ---: | ---: |
| TimescaleDB (Flink window) | 3 | 30 | 40 |
| ClickHouse (raw event time) | 4 | 272.25 | 999 |

The integration test also publishes malformed JSON and an event missing its value, then verifies that both are visible in the rejection view.

Producer-side delay is calculated as `ingestion_time - event_time`. A delay over two seconds is a data quality signal. Actual Flink late-event classification depends on the watermark and window closure.

## Scale and next milestones

At the configured 150 readings per second, ClickHouse receives about 12.96 million records/day or 90.72 million over seven days. These are projected row counts. Measure actual rows, compressed bytes, consumer lag and query latency before extending retention.

```sql
SELECT sum(rows) AS physical_rows,
       formatReadableSize(sum(bytes_on_disk)) AS disk_size
FROM system.parts
WHERE database = 'iot' AND table = 'telemetry_records' AND active;
```

Monitor the `clickhouse-telemetry-olap` group in Kafka UI for lag. Use `system.kafka_consumers` for consumer errors. Capture p50/p95 query duration, ingest freshness and storage alongside the existing [benchmark procedure](../benchmarks/README.md). ClickHouse initialization runs when its data volume is first created.

### Database monitoring

The [ClickHouse Monitoring UI](http://127.0.0.1:3001) provides server diagnostics alongside Factory Analytics in Grafana. It connects to `http://clickhouse:8123` over the Compose network and is initialized with the name **IoT ClickHouse**. The [zaivi/clickhouse-monitoring repository](https://github.com/zaivi/clickhouse-monitoring) documents the published `ghcr.io/duyet/clickhouse-monitoring` image. Compose pins the image by digest for reproducible deployments and uses its bundled Nitro server entry point to start the application.

| Area | Inspect |
| --- | --- |
| Queries | Active and historical queries, slow queries, errors, read volume and latency |
| Resources | CPU, memory and disk usage |
| Storage | Table metadata, compressed size, row counts, active parts and merges |
| Logs | Recent errors and query diagnostics |

Start the service with `make up` or `make pipeline`. The monitoring application is exposed on localhost port 3001 with its read-only browser mode enabled and uses a generated `CLICKHOUSE_MONITORING_PASSWORD` in `.env`. The [monitoring reader configuration](../infrastructure/clickhouse/monitoring-reader.xml) restricts connections to the monitoring service and loopback, and grants access to listed system tables and IoT table metadata. Administrative, query-kill, table-optimization, page-view recording and custom dashboard write operations are outside this read-only account's privileges. Features requiring replication, Keeper or optional system logs may be empty on this single-node lab.

As the dataset grows, consider hourly aggregate tables for frequently used fleet and shift queries. Any incremental aggregates must account for retries and late events before being treated as authoritative.

References: [Kafka table engine](https://clickhouse.com/docs/engines/table-engines/integrations/kafka), [ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree), [Docker setup](https://clickhouse.com/docs/install/docker).
