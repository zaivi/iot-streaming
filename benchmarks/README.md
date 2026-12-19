# Performance and data sizing

The default simulator targets **150 readings per second**. That is a configured workload. Sustained throughput, latency percentiles, and the saturation point still need an end-to-end run. Docker Desktop could not start in the sizing environment, so the measurement below covers serialized records only.

## Infrastructure under test

| Component | Current lab configuration |
| --- | --- |
| Kafka | One KRaft broker and controller, 512 MiB JVM heap, three partitions for `telemetry.raw`, one replica per partition, 24-hour broker retention setting |
| Flink | One JobManager with 1,024 MiB process memory, one TaskManager with 1,536 MiB process memory and two slots, job parallelism two, checkpoint interval 30 seconds |
| TimescaleDB | One PostgreSQL 18 instance, time-partitioned aggregate hypertable, one synchronous JDBC statement per output row |
| ClickHouse | One server, independent Kafka consumer, five-second ingestion flush interval, raw event table with seven-day TTL |
| Grafana | TimescaleDB dashboard with a five-second refresh and ClickHouse analytics dashboard with a 30-second refresh |

These processes share a single Docker host. Record the Docker VM's available CPU, memory, free disk, and image versions alongside results. Flink process-memory settings and the Kafka heap setting describe individual processes and leave additional memory to be accounted for across the stack. [Compose configuration](../compose.yaml).

## Payload measurement and projected volumes

An offline sample called the simulator's real `SensorProducer.send` method for **72,000** synthetic readings, with the default 30-machine fleet and sequence numbers sampled at three-minute intervals across a projected day. An in-memory producer captured each UTF-8 key and JSON value. The mean was **381.16 bytes** per record including the 21-byte key. The 95th percentile was **388 bytes**. This measures serialized input size. Broker storage also depends on Kafka encoding, compression, segment files, and indexes.

| Workload | Readings/s | Readings/day | Kafka key + JSON payload/day | Aggregate rows/s | Aggregate rows/day |
| --- | ---: | ---: | ---: | ---: | ---: |
| Default, 30 machines at 1 reading/s per sensor | 150 | 12.96M | 4.94 GB | 15 | 1.296M |
| Faster sampling, 30 machines at 5 readings/s per sensor | 750 | 64.80M | 24.70 GB | 15 | 1.296M |
| Larger fleet, 150 machines at 1 reading/s per sensor | 750 | 64.80M | 24.70 GB | 75 | 6.480M |
| Larger fleet, 300 machines at 1 reading/s per sensor | 1,500 | 129.60M | 49.40 GB | 150 | 12.960M |

Projections assume five sensor series per machine, a full day of steady traffic, every series present in every 10-second window, and roughly the same average payload size at each load. Rates are averages. Window closes can produce bursts of JDBC writes. GB uses decimal units.

- **Kafka volume scales with input rate, record size, and retention.** At the default rate, one day of serialized input is about 4.94 GB. Use observed Kafka log-directory sizes for disk sizing. Segment-based deletion and index files affect disk use and the available replay history. [Kafka topic settings](https://kafka.apache.org/44/configuration/topic-configs/).
- **Flink state scales with active keys and windows.** The job keeps a running count, sum, minimum, and maximum per active key/window. Faster sampling adds Kafka traffic and processing work. A larger fleet also adds keys, checkpoint state, and sink rows. Check for uneven Kafka partition traffic before changing parallelism.
- **TimescaleDB write load scales with closed windows.** The writer commits each row synchronously, so database commit latency and disk I/O can limit window throughput. Replaying older windows can add database writes even when the primary key prevents duplicate aggregate rows. The current migration creates the hypertable without an automatic data-retention policy. At the default modeled rate, 30 days would add about 38.88 million aggregate rows. Measure the hypertable with `SELECT hypertable_size('telemetry.sensor_windows');` and track database-volume growth separately for WAL and other files. [TimescaleDB size function](https://www.tigerdata.com/docs/reference/timescaledb/hypertables/hypertable_size).
- **ClickHouse stores one logical row per Kafka reading.** The default workload projects 90.72 million readings across its seven-day TTL. Measure active part sizes, Kafka consumer-group lag and query latency. The [analytics guide](../docs/analytics.md) has the storage query and example workloads.

## Run an end-to-end benchmark

1. Start an isolated lab stack and use `make test-pipeline` to confirm correctness. Verify the baseline and each higher load with the same Docker CPU and memory settings. For a steady-state comparison, begin each run with a clean benchmark stack or drain the preceding workload before you start the next one.
2. Stop the default simulator. Run one load case at a time using the simulator arguments below. The example targets 750 readings/s by increasing the machine count. After a two-minute warmup, sample for at least ten minutes. Stop the foreground simulator with Ctrl-C before changing the workload.

   ```sh
   docker compose --profile pipeline stop sensor-simulator
   docker compose run --rm --no-deps sensor-simulator \
     --factories 3 --machines 50 --interval 1 --seed 42
   ```

3. Record actual Kafka arrival rate from changes in partition log-end offsets. In the Flink UI, track source `pendingRecords` or per-partition `currentOffsets` against the Kafka log end, plus task backpressure and checkpoint duration. This job disables checkpoint offset commits to Kafka, so Kafka UI consumer-group lag can give an incomplete view of Flink progress. [Flink Kafka connector metrics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#monitoring).
4. Count newly stored rows and sum `sample_count` for the measured window interval. Compare them with the input rate and the expected number of active series per window. For p50, p95, and p99 window visibility delay, poll for new rows and record first observation time minus `window_end`. Report the polling interval. The table has no database write timestamp.
5. Record peak CPU and memory per service, Kafka and TimescaleDB disk growth, Grafana query times for a fixed time range, and the number of failed checkpoints or write errors. The highest tested rate with stable backlog, expected output, and window visibility within your latency target is the sustained rate for that host and configuration.
