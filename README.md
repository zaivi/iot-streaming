# Industrial IoT Streaming Lab

Practice event-time processing, stateful Flink jobs, and replay using simulated factory telemetry. The pipeline publishes Python-generated readings to Kafka, aggregates 10-second event-time windows in Java Flink, and stores the results in TimescaleDB for Grafana.

## Start the lab

Use Docker Desktop or Docker Engine with the Docker Compose plugin, `make`, and `openssl`. Allow about 4 GB of memory for Docker and enough free Docker disk space for image extraction and Kafka history.

```sh
make pipeline       # Build the simulator and Flink job, migrate the DB, and start streaming
make test-pipeline  # Verify event-time results and both Grafana queries (requires Python 3)
```

Open the [Factory Telemetry dashboard](http://127.0.0.1:3000/d/factory-telemetry/factory-telemetry) after the first windows close. Sign in to Grafana as `admin` with `GRAFANA_ADMIN_PASSWORD` from `.env`. `make setup` creates that private file and adds the Flink writer password to an existing lab setup. See `.env.example` for host port overrides.

Open [Kafka UI](http://127.0.0.1:8080) and select **iot-local → Topics → telemetry.raw → Messages** to inspect raw sensor events. You can also browse partitions and consumer groups. The UI is read-only and listens on localhost. Set `KAFKA_UI_PORT` in `.env` to change its host port. [Kafbat UI configuration](https://ui.docs.kafbat.io/configuration/misc-configuration-properties).

The simulator publishes 150 readings per second across three factories. Flink groups readings by factory, machine, sensor type, and unit. It uses the `event_time` in each record, a two-second out-of-order watermark, and a five-second idle-partition timeout. Each closed window writes its count, average, minimum, and maximum to `telemetry.sensor_windows`. The integration fixture verifies that a reading reordered by one second counts toward its original window and a reading arriving after closure leaves that window unchanged.

| Service | Pinned image | From your machine | From Compose services |
| --- | --- | --- | --- |
| Kafka | `apache/kafka:4.4.0` | `127.0.0.1:9092` | `kafka:29092` |
| Kafka UI (Kafbat) | `ghcr.io/kafbat/kafka-ui:v1.5.1` | [Kafka UI](http://127.0.0.1:8080) | `kafka-ui:8080` |
| Flink (Java 21) | `flink:2.3.1-scala_2.12-java21` | [Flink UI](http://127.0.0.1:8081) | `flink-jobmanager:8081` |
| TimescaleDB (PostgreSQL 18) | `timescale/timescaledb:2.32.3-pg18` | `127.0.0.1:5433` | `timescaledb:5432` |
| Grafana OSS | `grafana/grafana:13.4.0` | [Grafana UI](http://127.0.0.1:3000) | `grafana:3000` |

Core releases were checked on 2026-12-16. PostgreSQL 18 is the newest major available in the official TimescaleDB image for this release. [Kafka releases](https://kafka.apache.org/downloads/), [Flink releases](https://flink.apache.org/downloads/), [TimescaleDB image tags](https://hub.docker.com/r/timescale/timescaledb/tags), [Grafana OSS releases](https://grafana.com/grafana/download?edition=oss&platform=docker).

`make up` starts the infrastructure. `make smoke` checks service connectivity. `make logs` follows service logs, and `make down` stops the stack and preserves its named volumes. To deploy a changed job, cancel **Factory Telemetry Windows** from the Flink UI and run `make pipeline` again. The new job replays retained Kafka data. Database and Grafana admin passwords are initialized on first startup and can also be changed through their accounts.

If Maven Central returns HTTP 429 during a local build, run `MAVEN_REPO_CENTRAL=https://maven-central.storage-download.googleapis.com/maven2 make pipeline`. GitHub Actions uses that Maven Central mirror for its builds. [Google Cloud Maven Central mirror](https://docs.cloud.google.com/docs/buildpacks/java#google_cloud_hosted_maven_central_mirror).

## Repository layout

```text
.
├── compose.yaml               # Local service definitions and pinned images
├── Makefile                   # Setup, validation, startup, shutdown, and smoke checks
├── .github/workflows/         # Pipeline integration test on GitHub Actions
├── infrastructure/           # Kafka topics, database bootstrap, Grafana provisioning
├── producers/                 # Python factory simulators and fault injection
├── schemas/                   # Shared event examples and data contracts
├── flink-jobs/                # Java DataStream jobs and job-level tests
├── serving/                   # Dashboards and future API
├── replay/                    # Reproducible event replays and failure exercises
├── benchmarks/                # Load scenarios and measured results
├── tests/integration/         # Infrastructure and end-to-end checks
└── docs/                      # Architecture and implementation milestones
```

See [architecture and milestones](docs/architecture.md), the [sample telemetry event](schemas/examples/telemetry.raw.json), and [simulator options](producers/README.md).
