# Flink jobs

`TelemetryJob` reads `telemetry.raw` with Kafka connector `5.1.0-2.3` and aggregates 10-second event-time windows. `TimescaleSink` writes each result using the PostgreSQL JDBC driver. It reads its database password inside the TaskManager at runtime. `make pipeline` builds the Java 21 job in Docker and submits it to the Flink session cluster.
