# Flink jobs

Use Java 21 and Flink 2.3.1 for the first DataStream job. Keep validation, windowed aggregation, enrichment, and anomaly detection as packages in one job while they share a deployment. Put job-specific tests next to the Java sources. Choose connector releases that explicitly support Flink 2.3 when adding the Kafka source and database sink.
