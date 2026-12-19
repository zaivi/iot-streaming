# Industrial IoT Streaming Lab

Practice event-time processing, stateful Flink jobs, and replay using simulated factory telemetry. The pipeline publishes Python-generated readings to Kafka, aggregates 10-second event-time windows in Java Flink, and stores the results in TimescaleDB for Grafana. ClickHouse independently ingests raw telemetry for cross-factory analytics, historical drill-downs, and late-event reconciliation.

## Start the lab

Use Docker Desktop or Docker Engine with the Docker Compose plugin, `make`, and `openssl`. Start with about 6 GB of memory for Docker and enough free Docker disk space for image extraction, Kafka history, and ClickHouse data.

```sh
make pipeline       # Build the simulator and Flink job, migrate the DB, and start streaming
make test-pipeline  # Verify event-time results, Grafana queries, and raw ClickHouse ingestion (requires Python 3)
make analytics      # Run example ClickHouse OLAP queries
```

Open the [Factory Telemetry dashboard](http://127.0.0.1:3000/d/factory-telemetry/factory-telemetry) after the first windows close, or [Factory Analytics](http://127.0.0.1:3000/d/factory-analytics/factory-analytics) to explore raw ClickHouse telemetry. Sign in to Grafana as `admin` with `GRAFANA_ADMIN_PASSWORD` from `.env`. `make setup` creates that private file and adds missing Flink, ClickHouse and Grafana reader passwords to an existing lab setup. See `.env.example` for host port overrides.

Open [Kafka UI](http://127.0.0.1:8080) and select **iot-local → Topics → telemetry.raw → Messages** to inspect raw sensor events. You can also browse partitions and consumer groups. The UI is read-only and listens on localhost. Set `KAFKA_UI_PORT` in `.env` to change its host port. [Kafbat UI configuration](https://ui.docs.kafbat.io/configuration/misc-configuration-properties).

The simulator publishes 150 readings per second across three factories. Flink groups readings by factory, machine, sensor type, and unit. It uses the `event_time` in each record, a two-second out-of-order watermark, and a five-second idle-partition timeout. Each closed window writes its count, average, minimum, and maximum to `telemetry.sensor_windows`. The integration fixture verifies that a reading reordered by one second counts toward its original window and a reading arriving after closure leaves that window unchanged.

| Service | Pinned image | From your machine | From Compose services |
| --- | --- | --- | --- |
| Kafka | `apache/kafka:4.4.0` | `127.0.0.1:9092` | `kafka:29092` |
| Kafka UI (Kafbat) | `ghcr.io/kafbat/kafka-ui:v1.5.1` | [Kafka UI](http://127.0.0.1:8080) | `kafka-ui:8080` |
| Flink (Java 21) | `flink:2.3.1-scala_2.12-java21` | [Flink UI](http://127.0.0.1:8081) | `flink-jobmanager:8081` |
| TimescaleDB (PostgreSQL 18) | `timescale/timescaledb:2.32.3-pg18` | `127.0.0.1:5433` | `timescaledb:5432` |
| ClickHouse | `clickhouse/clickhouse-server:26.3.78.119` | [SQL console](http://127.0.0.1:8123/play), native `127.0.0.1:9000` | `clickhouse:8123`, `clickhouse:9000` |
| ClickHouse Monitoring | `ghcr.io/duyet/clickhouse-monitoring` (digest pinned) | [Monitoring UI](http://127.0.0.1:3001) | `clickhouse-monitoring:3000` |
| Grafana OSS | `grafana/grafana:13.4.0` | [Grafana UI](http://127.0.0.1:3000) | `grafana:3000` |

Core releases were checked on 2026-12-16. PostgreSQL 18 is the newest major available in the official TimescaleDB image for this release. [Kafka releases](https://kafka.apache.org/downloads/), [Flink releases](https://flink.apache.org/downloads/), [TimescaleDB image tags](https://hub.docker.com/r/timescale/timescaledb/tags), [Grafana OSS releases](https://grafana.com/grafana/download?edition=oss&platform=docker).

`make up` starts the infrastructure. `make smoke` checks service connectivity. `make logs` follows service logs, and `make down` stops the stack and preserves its named volumes. To deploy a changed job, cancel **Factory Telemetry Windows** from the Flink UI and run `make pipeline` again. The new job replays retained Kafka data. Database and Grafana admin passwords are initialized on first startup and can also be changed through their accounts.

If Maven Central returns HTTP 429 during a local build, run `MAVEN_REPO_CENTRAL=https://maven-central.storage-download.googleapis.com/maven2 make pipeline`. GitHub Actions uses that Maven Central mirror for its builds. [Google Cloud Maven Central mirror](https://docs.cloud.google.com/docs/buildpacks/java#google_cloud_hosted_maven_central_mirror).

## Streaming analytics

ClickHouse keeps raw readings in a columnar table with a seven-day retention policy, including events that arrive after Flink closes an event-time window. Run `make analytics` or open the [ClickHouse SQL console](http://127.0.0.1:8123/play) with user `iot_analyst` and `CLICKHOUSE_PASSWORD` from `.env`. Query `iot.sensor_readings` for validated readings.

The [Factory Analytics dashboard](http://127.0.0.1:3000/d/factory-analytics/factory-analytics) includes twelve panels for fleet health, condition monitoring, energy estimates, sensor drill-down and stream quality, with time range, factory and machine filters. Grafana installs the pinned [ClickHouse data source plugin](https://grafana.com/grafana/plugins/grafana-clickhouse-datasource/) on startup and queries using a dedicated read-only account. See the [analytics guide](docs/analytics.md) for the metrics, ingestion and retention model, and future analyses involving production and maintenance events.

## ClickHouse monitoring

Open the [ClickHouse Monitoring UI](http://127.0.0.1:3001) for server resource usage, query history and latency, table and part sizes, background merges, and other database health metrics. The app connects automatically to the lab's ClickHouse instance with its own read-only diagnostic account. Its port can be overridden with `CLICKHOUSE_MONITORING_PORT`. Compose runs the published image recommended by the [linked monitoring project](https://github.com/zaivi/clickhouse-monitoring).

See the [monitoring and analytics guide](docs/analytics.md#database-monitoring) for details.

## Repository layout

```text
.
├── compose.yaml               # Local service definitions and pinned images
├── Makefile                   # Setup, validation, startup, shutdown, and smoke checks
├── .github/workflows/         # Pipeline integration test on GitHub Actions
├── infrastructure/           # Kafka topics, database bootstrap, Grafana provisioning
├── producers/                 # Python factory simulators and fault injection
├── schemas/                   # Shared event examples and data contracts
├── flink-jobs/                # Java DataStream job and submission image
├── serving/                   # Grafana dashboard and ClickHouse analytics queries
├── replay/                    # Notes for replay exercises
├── benchmarks/                # Metrics to capture during load tests
├── tests/integration/         # Infrastructure and end-to-end checks
└── docs/                      # Architecture and implementation milestones
```

See the [architecture diagram and data contracts](docs/architecture.md), the [sample telemetry event](schemas/examples/telemetry.raw.json), and [simulator options](producers/README.md).
