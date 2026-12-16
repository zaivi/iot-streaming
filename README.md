# Industrial IoT Streaming Lab

Practice event-time processing, stateful Flink jobs, and replay using simulated factory telemetry. The local stack provisions Kafka topics, a Flink cluster, a TimescaleDB database, and a Grafana data source.

## Start the lab

Use Docker Desktop or Docker Engine with the Docker Compose plugin, `make`, and `openssl`. Allow about 4 GB of memory for Docker and enough free Docker disk space for image extraction and Kafka history.

```sh
make up      # Generate local credentials and wait for services to become healthy
make smoke   # Check Kafka topics, Flink slots, TimescaleDB, and the Grafana connection
```

`make setup` creates a private `.env` with random passwords. See `.env.example` for the available host port overrides. Sign in to Grafana as `admin` with `GRAFANA_ADMIN_PASSWORD` from `.env`. The Grafana data source uses its own database role with read access to the `telemetry` schema.

| Service | Pinned image | From your machine | From Compose services |
| --- | --- | --- | --- |
| Kafka | `apache/kafka:4.4.0` | `127.0.0.1:9092` | `kafka:29092` |
| Flink (Java 21) | `flink:2.3.1-scala_2.12-java21` | [Flink UI](http://127.0.0.1:8081) | `flink-jobmanager:8081` |
| TimescaleDB (PostgreSQL 18) | `timescale/timescaledb:2.32.3-pg18` | `127.0.0.1:5433` | `timescaledb:5432` |
| Grafana OSS | `grafana/grafana:13.4.0` | [Grafana UI](http://127.0.0.1:3000) | `grafana:3000` |

Core releases were checked on 2026-12-16. PostgreSQL 18 is the newest major available in the official TimescaleDB image for this release. [Kafka releases](https://kafka.apache.org/downloads/), [Flink releases](https://flink.apache.org/downloads/), [TimescaleDB image tags](https://hub.docker.com/r/timescale/timescaledb/tags), [Grafana OSS releases](https://grafana.com/grafana/download?edition=oss&platform=docker).

`make logs` follows service logs. `make down` stops the stack and preserves the named data volumes. Database initialization and Grafana's initial admin password apply on first startup with fresh volumes. To rotate credentials on an existing stack, update the database role or Grafana account as well as `.env`.

## Repository layout

```text
.
├── compose.yaml               # Local service definitions and pinned images
├── Makefile                   # Setup, validation, startup, shutdown, and smoke checks
├── .github/workflows/         # Compose smoke test on GitHub Actions
├── infrastructure/           # Kafka topics, database bootstrap, Grafana provisioning
├── producers/                 # Python factory simulators and fault injection
├── schemas/                   # Shared event examples and data contracts
├── flink-jobs/                # Java DataStream jobs and job-level tests
├── serving/                   # Dashboards and future API
├── replay/                    # Reproducible event replays and failure exercises
├── benchmarks/                # Load scenarios and measured results
├── tests/integration/         # Infrastructure smoke tests
└── docs/                      # Architecture and implementation milestones
```

The first application milestone is a Python sensor simulator feeding `telemetry.raw`, a Java Flink job producing 10-second event-time aggregates, and Grafana reading those aggregates from TimescaleDB. The simulator, Flink job, sink tables, and dashboard are the next application work. See [architecture and milestones](docs/architecture.md) and the [sample telemetry event](schemas/examples/telemetry.raw.json).
