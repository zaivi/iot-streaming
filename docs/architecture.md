# Architecture and milestones

```mermaid
flowchart LR
    Simulator[Python factory simulator] --> Kafka[Apache Kafka]
    Kafka --> Flink[Java Flink jobs]
    Flink --> DB[(TimescaleDB)]
    DB --> Grafana[Grafana]
```

Compose starts the infrastructure for a laptop lab. Kafka runs as a single KRaft broker with one replica per partition and a 24-hour log retention period. Flink runs one JobManager and one TaskManager with two slots. Both Flink processes share a named volume for checkpoints and savepoints. JobManager recovery after a full stack restart requires resubmitting the job and explicitly restoring from retained state.

| Topic | Producer cadence | Suggested record key |
| --- | --- | --- |
| `telemetry.raw` | Every second per sensor | `factory_id` + `machine_id` |
| `equipment.status` | Every 30 seconds | `factory_id` + `machine_id` |
| `production.metrics` | Every 30 minutes | `factory_id` + `machine_id` |
| `equipment.config` | On change or every two hours | `factory_id` + `machine_id` |
| `maintenance.events` | Irregular or delayed | `factory_id` + `machine_id` |

Each topic starts with three partitions. Use the same key format across the streams so Flink jobs can consistently associate events with equipment.

1. Publish deterministic telemetry for three factories. Begin with normal readings, then introduce duplicate event IDs and controlled arrival delays.
2. Compute 10-second event-time windows with watermarks. Write results to TimescaleDB with an upsert key that includes equipment, sensor type, and window start. Route events arriving after allowed lateness to a correction stream.
3. Add event-time configuration enrichment and rules that distinguish suspect sensors from likely equipment faults. Keep raw readings for inspection and replay.
4. Restart a TaskManager during processing and compare sink results with a baseline replay. Measure Kafka lag, Flink checkpoint duration, and database throughput during load tests.

Schema Registry, Prometheus, and object storage fit the second phase. Redis can be added when a consumer needs the latest equipment status with low latency.
