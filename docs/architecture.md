# Architecture and milestones

```mermaid
flowchart LR
    Simulator[Python factory simulator] --> Kafka[Apache Kafka]
    Kafka --> Flink[Java Flink jobs]
    Flink --> DB[(TimescaleDB)]
    DB --> Grafana[Grafana]
```

Compose starts the infrastructure for a laptop lab. Kafka runs as a single KRaft broker with one replica per partition and a 24-hour log retention period. Flink runs one JobManager and one TaskManager with two slots. Both Flink processes share a named volume for checkpoints and savepoints. JobManager recovery after a full stack restart requires resubmitting the job and explicitly restoring from retained state.

## First pipeline

The simulator writes `telemetry.raw` with the Kafka key `factory_id/machine_id` so each machine's readings land in one partition. Flink uses per-partition watermarks with two seconds of bounded out-of-order arrival and marks quiet partitions idle after five seconds. A window covers its start timestamp through the instant before its end. It emits once when the watermark closes it. Readings that arrive after their window closes are counted by Flink's late-record metric and stay in Kafka for replay. Invalid JSON and records missing required aggregation fields are counted and logged with Kafka offsets.

The database sink uses pgJDBC to commit each aggregate with a primary-key upsert. The table key includes window start, factory, machine, sensor type, and unit. When a fresh job replays from the earliest retained offsets, a partial aggregate with fewer samples cannot replace a more complete result. Upserts tolerate job-output retries. If input contains two records with the same `event_id`, both can contribute to an aggregate. Checkpoints preserve source positions and in-progress window state for Flink-managed restarts. A newly submitted job without a restore path reads from Kafka retention. [Flink Kafka source](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/), [Flink window lifecycle](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/operators/windows/).

## Streams and milestones

| Topic | Producer cadence | Suggested record key |
| --- | --- | --- |
| `telemetry.raw` | Every second per sensor | `factory_id` + `machine_id` |
| `equipment.status` | Every 30 seconds | `factory_id` + `machine_id` |
| `production.metrics` | Every 30 minutes | `factory_id` + `machine_id` |
| `equipment.config` | On change or every two hours | `factory_id` + `machine_id` |
| `maintenance.events` | Irregular or delayed | `factory_id` + `machine_id` |

Each topic starts with three partitions. Use the same key format across the streams so Flink jobs can consistently associate events with equipment.

1. Publish telemetry for three factories and verify controlled arrival delays with the integration fixture.
2. Compute 10-second event-time windows and upsert results into TimescaleDB. Extend the job with event-ID deduplication, late window corrections, and a separate correction stream when practicing those scenarios.
3. Add event-time configuration enrichment and rules that distinguish suspect sensors from likely equipment faults. Keep raw readings for inspection and replay.
4. Restart a TaskManager during processing and compare sink results with a baseline replay. Measure Kafka lag, Flink checkpoint duration, and database throughput during load tests.

Schema Registry, Prometheus, and object storage fit the second phase. Redis can be added when a consumer needs the latest equipment status with low latency.
