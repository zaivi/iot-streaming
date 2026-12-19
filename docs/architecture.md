# Industrial IoT Streaming Lab architecture

This Docker Compose lab processes synthetic factory sensor readings in event time. Kafka retains the raw readings for inspection and replay. Flink produces per-sensor aggregates for TimescaleDB, and Grafana queries the stored windows. ClickHouse consumes raw telemetry for historical and ad hoc analytics.

[Part I. System architecture](#part-i-system-architecture) · [Part II. Streaming internals](#part-ii-streaming-internals) · [Part III. Storage and correctness](#part-iii-storage-and-correctness) · [Part IV. Performance and operations](#part-iv-performance-and-operations)

## Part I. System architecture

### Data flow

```mermaid
flowchart TD
    SIM["Python sensor simulator<br/>150 readings/s by default"]
    KAFKA["Apache Kafka<br/>telemetry.raw · 3 partitions"]
    FLINK["Apache Flink<br/>10-second event-time windows"]
    DB[("TimescaleDB<br/>telemetry.sensor_windows")]
    GRAFANA["Grafana<br/>Factory Telemetry dashboard"]
    CH[("ClickHouse<br/>iot.sensor_readings")]
    SQL["Grafana · Factory Analytics<br/>Percentiles, energy, data quality"]
    CHUI["ClickHouse Monitoring<br/>Server diagnostics"]
    UI["Kafbat Kafka UI<br/>Read-only stream inspection"]
    STATE[("flink-state volume<br/>Checkpoints and savepoints")]

    SIM -->|Keyed JSON readings| KAFKA
    KAFKA -->|Partition reads| FLINK
    FLINK -->|JDBC upserts| DB
    DB -->|Aggregate rows via SQL| GRAFANA
    KAFKA -->|Independent consumer group| CH
    CH -->|Raw readings via SQL| SQL
    CH -->|Read-only system table queries| CHUI
    KAFKA -.->|Read-only| UI
    FLINK -.->|State snapshots| STATE
```

### Infrastructure services

The lab runs on one Docker Compose host. The [Compose configuration](../compose.yaml) binds published ports to `127.0.0.1`. Containers connect to each other using their Compose service names and internal ports. [`.env.example`](../.env.example) lists the host port overrides.

| Compose service | Responsibility | Default host port | Named volume |
| --- | --- | --- | --- |
| `kafka` | Single KRaft broker and controller at `kafka:29092`. The active topic `telemetry.raw` has three partitions, replication factor one, and a 24-hour broker retention setting. | 9092 | `kafka-data` |
| `kafka-ui` | Kafbat UI for browsing topics, messages, partitions, and consumer groups in read-only mode. | 8080 | — |
| `flink-jobmanager` | Coordinates the Flink cluster, schedules tasks, and manages checkpoints. Serves the Flink UI and REST API at `flink-jobmanager:8081`. | 8081 | `flink-state` |
| `flink-taskmanager` | Runs the Java 21 job at parallelism two across two task slots. Reads Kafka, computes windows, and writes results to TimescaleDB. | — | `flink-state` |
| `timescaledb` | PostgreSQL 18 with TimescaleDB at `timescaledb:5432`. Stores the `telemetry.sensor_windows` hypertable in database `iot`, partitioned by `window_start`. | 5433 | `timescale-data` |
| `clickhouse` | ClickHouse consumes `telemetry.raw` with its Kafka engine, stores readings with a seven-day TTL, and exposes analytics and rejection views. | 8123 (HTTP), 9000 (native) | `clickhouse-data` |
| `clickhouse-monitoring` | Runs the published ClickHouse Monitoring image and queries ClickHouse system tables for server, query, and storage health. | 3001 | — |
| `grafana` | Reads TimescaleDB windows and ClickHouse raw readings using separate read-only accounts. Provisions the Factory Telemetry and Factory Analytics dashboards. | 3000 | `grafana-data` |
| `sensor-simulator` | In the `pipeline` profile, generates temperature, pressure, flow, vibration, and power readings. Defaults to three factories and ten machines each. A Kafka key of `factory_id/machine_id` keeps a machine's readings together for a fixed partition count. | — | — |

#### Startup dependencies

- **Kafka and Flink.** Once Kafka is healthy, `kafka-init` creates the topics. Separately, `flink-state-init` prepares writable checkpoint and savepoint directories. The JobManager starts after both init services finish. The TaskManager waits for a healthy JobManager. Kafka UI starts once the Kafka topics exist.
- **Database and Grafana.** On a fresh database volume, TimescaleDB bootstrap enables the extension, creates the schema, and sets up the Grafana reader. After the database is healthy, `timescale-migrate` creates the hypertable and configures the Flink writer role. Grafana starts after the migration succeeds and ClickHouse is healthy. It synchronously installs the pinned ClickHouse plugin and provisions both data sources.
- **ClickHouse.** After Kafka topics exist, the server creates its landing table, Kafka engine, and analytics views on first startup. The materialized view consumes raw telemetry in batches using group `clickhouse-telemetry-olap`.
- **ClickHouse.** After Kafka topics exist, the server creates its landing table, Kafka engine, and analytics views on first startup. The materialized view consumes raw telemetry in batches using group `clickhouse-telemetry-olap`.
- **ClickHouse Monitoring.** Starts after ClickHouse is healthy and connects automatically using the dedicated read-only monitoring account. Its health endpoint checks the database connection.
- **Pipeline profile.** `make up` starts the base services. `make pipeline` also builds the job and simulator. The one-shot `flink-submit` waits for the database migration and a healthy TaskManager, then submits **Factory Telemetry Windows** when needed. The simulator waits for successful submission.

`make down` stops the services and retains the five named volumes, including raw Kafka data, database aggregates, Grafana state, Flink snapshots, and ClickHouse readings.

The [performance and data-sizing guide](../benchmarks/README.md) lists infrastructure limits, measured record size, projected daily volumes, and the end-to-end benchmark procedure.

### Event and window contract

The [raw event example](../schemas/examples/telemetry.raw.json) shows the producer envelope. The Flink deserializer requires schema version `1`, a finite numeric `value`, nonblank `factory_id`, `machine_id`, `sensor_type`, and `unit`, and an ISO-8601 `event_time` that Flink can parse as an instant. It accepts times from the Unix epoch through 60 seconds ahead of the consumer's current clock. The producer also emits `ingestion_time`, `event_id`, `sensor_id`, `sequence_number`, and `quality`.

- **Window key.** Flink groups by `factory_id`, `machine_id`, `sensor_type`, and `unit`. For each key, it computes count, average, minimum, and maximum over 10-second tumbling windows. A window includes its start and excludes its end.
- **Watermarks.** Flink extracts timestamps from `event_time`, allows two seconds of out-of-order arrival in the watermark calculation, and marks a quiet source partition idle after five seconds. Windows emit as the watermark advances. A reading for an already closed window stays in Kafka and contributes to Flink's late-record metric.
- **Invalid records.** The deserializer increments `invalidTelemetryRecords` and logs the topic, partition, and offset for the first five rejections and every thousandth rejection after that.

See the [Flink job](../flink-jobs/src/main/java/io/iotstreaming/TelemetryJob.java), [deserializer](../flink-jobs/src/main/java/io/iotstreaming/TelemetryDeserializer.java), and [database migration](../infrastructure/timescaledb/migrations/001-sensor-windows.sql).

### Verify the running pipeline

Start with [the quickstart](../README.md#start-the-lab). Run `make smoke` to check Kafka topics, Kafka UI access, Flink slots and state directories, the TimescaleDB and ClickHouse schemas, and the Grafana data source. Run `make test-pipeline` against the running pipeline to publish a deterministic fixture under a unique factory ID.

| Fixture window | Count | Average | Minimum | Maximum |
| --- | ---: | ---: | ---: | ---: |
| First 10 seconds | 3 | 30 | 20 | 40 |
| Next 10 seconds | 2 | 60 | 50 | 70 |

The first window includes a reading reordered by one second. A reading sent after that window closed leaves the TimescaleDB row unchanged. ClickHouse retains the late reading of 999, so a retrospective aggregation of the first 10 seconds contains four readings with average 272.25 and maximum 999. The test also checks both Grafana panel queries and verifies the fixture's temperature series. GitHub Actions runs the smoke and pipeline checks for pushes and pull requests. See the [integration test](../tests/integration/pipeline.py) and [workflow](../.github/workflows/compose.yaml).

The [ClickHouse analytics guide](analytics.md) describes the raw event model, OLAP queries, and future factory analytics exercises.

## Part II. Streaming internals

### Kafka partitions, storage and replication

The lab uses Kafka 4.4.0. The simulator publishes to `telemetry.raw` with three partitions and one replica per partition. The comparison links to each mechanism and shows where it affects this pipeline.

```mermaid
flowchart LR
    M["Hash factory / machine"] --> P0["Partition 0"]
    M --> P1["Partition 1"]
    M --> P2["Partition 2"]
    P0 --> A["Reader 0"]
    P1 --> A
    P2 --> B["Reader 1"]
    A --> K["keyBy sensor group"]
    B --> K
    K --> W0["Window subtask 0"]
    K --> W1["Window subtask 1"]
```

Flink assigns partitions to source readers. In this illustrative assignment, one reader handles two partitions. A fourth reader would have no partition to read. The `keyBy` shuffle can still spread different sensors across more window subtasks. A single hot sensor stays on one subtask.

| Topic | What it means in this lab |
| --- | --- |
| [Append-only commit log](#from-a-producer-batch-to-a-replay) | A leader appends record batches to a partition’s active segment. |
| [Partitions and offsets](#partitions-and-ordering) | The machine key selects a partition. Offsets order that partition’s log. |
| [Producer idempotence](#producer-idempotence) | Kafka recognizes a producer retry by sequence. A new send can append a duplicate event. |
| [Consumer groups and partition assignment](#consumer-groups-and-flink-source-offsets) | Kafka coordinates subscribing consumers. Flink assigns its own source splits. |
| [Replication, ISR and acknowledgements](#how-many-replicas-must-acknowledge-a-write) | The lab has one replica. `acks=all` acknowledges through the leader alone. |
| [Retention and log segments](#retention-and-the-replay-boundary) | The broker can delete closed segments after its configured retention period. |
| [Page cache and zero-copy](#page-cache-and-the-fetch-path) | Cached reads avoid disk I/O. Eligible fetches can bypass broker user-space copying. |
| [Batching and compression](#batching-and-compression) | Batching amortizes requests. Compression can trade CPU for fewer bytes. |
| [Log compaction](#log-compaction-and-configuration-topics) | A compacted topic can retain the latest value per key. Raw telemetry uses deletion. |
| [KRaft consensus](#kraft-metadata-quorum) | One controller voter maintains the lab’s metadata log. |

#### From a producer batch to a replay

Each partition is an append-only commit log. The broker assigns offsets and appends batches to the active segment. As segments roll, closed segments remain readable. To find a requested offset, Kafka uses a sparse index to find a nearby file position and scans forward. Offsets identify positions in one partition and can have gaps. [Kafka log storage](https://kafka.apache.org/44/implementation/log/).

```mermaid
sequenceDiagram
    participant P as Simulator producer
    participant B as Kafka partition leader
    participant L as Partition log
    participant F as Flink reader
    P->>P: Batch records for one partition
    P->>B: Produce batch with producer ID and sequence
    B->>L: Append and assign offsets
    B-->>P: Acknowledge append
    F->>B: Fetch from next offset
    B->>L: Seek with offset index and scan
    L-->>B: Read from page cache or disk
    B-->>F: Return record batches
```

#### Producer idempotence

The simulator enables idempotence. Each batch carries a producer ID, epoch and per-partition sequence. If a broker appends a batch and the acknowledgement gets lost, a retry of that batch can be recognized without a second append. Calling produce again for the same reading gives it a new sequence. Flink can then see two Kafka records for one event. [Kafka delivery semantics](https://kafka.apache.org/44/design/design/#message-delivery-semantics).

#### Batching and compression

The producer collects records by partition before sending batches. `linger.ms` lets small batches wait briefly to fill, and `batch.size` caps their size. Compression works across the batch, so repeated JSON fields can take fewer bytes on disk and on the wire. More waiting adds latency at light load. Compression can shift load to producer and consumer CPU. [librdkafka producer settings](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html).

The simulator uses the library defaults for batch settings and sends uncompressed payloads by default. Its delivery deadline is 10 seconds. For a controlled comparison, hold the event rate and partition count steady and measure delivery p95, broker bytes and CPU with and without compression.

#### Page cache and the fetch path

The OS caches recently written log pages. Readers near the tail can fetch cached bytes. Replaying cold segments can compete for disk bandwidth. On an eligible plaintext fetch, the broker can transfer file data directly to a socket using the OS file-transfer path. Kafka’s TLS path uses broker user-space buffers for encryption. Page-cache residency alone provides no guarantee that a write survives power loss. [Kafka’s I/O design](https://kafka.apache.org/44/design/design/#efficiency).

#### Partitions and ordering

The simulator’s keyed partitioner hashes `factory_id/machine_id`. At a fixed partition count, one machine’s readings share a partition and have one Kafka append order. The device’s event-time order can differ, and offset 42 in one partition says nothing about offset 42 in another. Increasing the partition count can remap a key for future writes. Earlier records stay in their original partition. [Kafka partition ordering](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html).

#### Consumer groups and Flink source offsets

In a Kafka subscription group, each partition is assigned to one member at a time. A membership change can trigger a rebalance. Different groups can consume the same record independently. The Flink source in this lab has its own split enumerator, which assigns each Kafka partition to a reader. Readers explicitly assign those partitions in the Kafka client. With three partitions and two source readers, one reader can handle two partitions. A fourth reader would have no partition. [Flink Kafka split reader](https://github.com/apache/flink-connector-kafka/blob/v5.1.0/flink-connector-kafka/src/main/java/org/apache/flink/connector/kafka/source/reader/KafkaPartitionSplitReader.java).

The job uses `telemetry-window-job` as its group ID and disables checkpoint offset commits to Kafka. Flink restores checkpointed offsets and window state together. A fresh submission starts at the earliest retained offsets. Use per-partition Flink source positions or `pendingRecords` to monitor lag. Consumer-group offset displays can be stale or empty. [Flink Kafka source monitoring](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#monitoring).

#### Retention and the replay boundary

The lab inherits Kafka’s delete cleanup policy and a 24-hour broker retention setting. Kafka rolls log segments by size or time and deletes eligible closed segments independently of consumption. The boundary moves in segment-sized steps. A checkpoint requesting offset 800 cannot recover that range from Kafka if the partition’s earliest available offset is 950. Offsets 800 through 949 are already beyond Kafka’s replay boundary. [Kafka topic retention settings](https://kafka.apache.org/44/configuration/topic-configs/).

#### Log compaction and configuration topics

With `cleanup.policy=compact`, background cleaning can remove older records for a key while keeping the latest record and its original offset. If a key has values A and B at offsets 10 and 20, cleaning can leave just B at 20. A later null value is a tombstone. It hides the key when rebuilding current state and can itself expire. A lagging consumer must catch up within the tombstone retention window to reliably observe deletes. [Kafka log compaction](https://kafka.apache.org/44/design/design/#log-compaction).

The five lab topics inherit delete cleanup. Keep the full retained history in `telemetry.raw` to rebuild windows. Compaction is a possible design for a latest-value `equipment.config` topic with a stable configuration key. Historical event-time joins still need versions covering the time range being joined.

#### How many replicas must acknowledge a write?

The partition leader handles writes and followers fetch its log. The in-sync replica set (ISR) contains the leader and followers that the broker considers sufficiently caught up. With `acks=all`, the current ISR must replicate the batch before the leader acknowledges it. A write fails if the ISR falls below `min.insync.replicas`. With three replicas and a minimum ISR of two, a write can succeed with two in sync and fails with only one. The lab’s one replica gives Kafka no second copy to elect if the broker disk is lost. [Kafka ISR settings](https://kafka.apache.org/44/configuration/topic-configs/#min.insync.replicas).

#### KRaft metadata quorum

The active controller records topic definitions, partition assignments and leader changes in the KRaft metadata log. A majority of controller voters is needed for the quorum to keep committing metadata. Three voters can lose one. Controllers coordinate the cluster. Partition leaders and follower replicas on brokers store telemetry. This lab has one combined broker and controller, so that one node holds both roles. [Kafka KRaft operations](https://kafka.apache.org/44/operations/kraft/).

### Apache Flink distributed execution

Follow these topics from Kafka partition reads and the `keyBy` exchange through event-time timers, recovery and JDBC writes. Each topic links to the section that explains its behavior in the lab.

| Topic | How it works in this lab |
| --- | --- |
| [Backpressure](#backpressure-and-bottlenecks) | A slow JDBC commit can stall windows and slow Kafka consumption. |
| [Checkpoint barriers and alignment](#flink-checkpoint-barriers-and-recovery) | Aligned input channels agree on the state and source-position boundary. |
| [Processing guarantees](#delivery-guarantees-and-data-correctness) | Checkpoint restore keeps managed state consistent. JDBC commits can repeat. |
| [Watermark propagation](#how-watermarks-cross-the-shuffle) | The minimum watermark of active inputs controls event-time timers. |
| [Late-data correction](#how-to-correct-a-closed-window) | Closed-window readings are dropped. Corrections need a policy for replacing earlier results. |
| [Deduplication and state TTL](#where-to-remove-duplicates) | A proposed deduplicator would keep event IDs for a chosen processing-time interval. |
| [Network shuffle and operator chaining](#network-shuffle-chains-and-hot-keys) | The `keyBy` exchange routes readings. A chain can run compatible operators in one task thread. |
| [Data skew and hot keys](#network-shuffle-chains-and-hot-keys) | A hot partition or sensor key can overwhelm one subtask. |
| [Savepoints and rescaling](#savepoints-and-rescaling) | Restore state under stable operator IDs and redistribute whole key groups. |
| [State serialization and schema evolution](#state-serialization-and-schema-evolution) | Serializer compatibility determines whether a new job can read old state. |
| [Unaligned checkpoints](#flink-checkpoint-barriers-and-recovery) | Snapshot in-flight channel data to reduce time spent waiting for barriers. |

#### Network shuffle, chains and hot keys

Kafka’s machine key picks a partition. After deserialization, the Flink `keyBy` exchange routes each factory, machine, sensor type and unit to the window subtask that owns its key group. The exchange can cross machines. Compatible operators can chain into one task thread, avoiding a network exchange between them. A synchronous sink can occupy that thread while waiting for JDBC. Inspect the actual chains in the Flink job graph. [Flink task and operator chains](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/flink-architecture/).

Compare input rate and busy time per source and window subtask. One hot Kafka machine key can overload its partition. One hot sensor key stays on a single window subtask even after rescaling. Splitting that key would require partial aggregates and a second aggregation stage. Combine sum and count across partials before computing the average.

#### How watermarks cross the shuffle

Each Kafka source combines the watermarks of its active assigned partitions. A downstream window subtask then takes the minimum over its active incoming channels. When the resulting watermark reaches the window’s last millisecond, the event-time timer can fire. Partition idleness after five seconds removes quiet inputs from the minimum. A resumed input can deliver late records, and when every input is idle the watermark waits for fresh event-time progress. [Flink watermark generation](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/event-time/generating_watermarks/).

#### Savepoints and rescaling

An operator-triggered savepoint can carry source offsets, open windows and timers into an explicit restore. Flink matches state by operator UID. This job sets UIDs on the source, window and sink. To go from two to three window subtasks, restore on a cluster with enough slots. Flink reassigns whole key groups within the configured maximum parallelism. The three Kafka partitions still cap the number of active source readers, and each sensor key still has one owner. [Flink savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/).

#### State serialization and schema evolution

Flink stores serializer metadata with the snapshot and checks it on restore. Changing the `Stats` accumulator or its field types can require migration. The JSON envelope’s schema version governs Kafka input. Saved state has its own compatibility rules. Test a restore of a representative old savepoint with the new JAR in an isolated stack, using a window that was open at snapshot time to verify state and timer recovery. [Flink state schema evolution](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/serialization/schema_evolution/).

### Inside Flink’s window aggregation

The job computes each window incrementally. **Every accepted reading updates one running summary.** Copy-on-write protects that summary during a heap checkpoint. An LSM tree could store the summary if the job used RocksDB. TimescaleDB receives the finished result through JDBC.

#### How Flink distributes state

The simulator partitions Kafka records by machine. After deserialization, [`TelemetryJob`](../flink-jobs/src/main/java/io/iotstreaming/TelemetryJob.java) uses `keyBy` on the four grouping fields. Flink hashes each key into a key group and routes it to one of the two window subtasks. Each subtask updates its own keys locally. A single machine’s temperature and pressure can belong to different subtasks.

```mermaid
flowchart TD
    K["Kafka source<br/>telemetry.raw"] --> P["keyBy: factory, machine, sensor type, unit"]
    subgraph TM["TaskManager · parallelism 2"]
        P --> A["Window subtask 0<br/>Assigned key groups"]
        P --> B["Window subtask 1<br/>Assigned key groups"]
        A --> H0[("Local heap state<br/>Key + window → Stats")]
        B --> H1[("Local heap state<br/>Key + window → Stats")]
    end
    H0 -.->|Snapshot| C[("Checkpoint files<br/>flink-state volume")]
    H1 -.->|Snapshot| C
    A -->|Closed windows| S["TimescaleSink via JDBC"]
    B -->|Closed windows| S
    S --> DB[("TimescaleDB<br/>telemetry.sensor_windows")]
```

The lab uses Flink’s default `HashMapStateBackend`. The filesystem setting in [Compose](../compose.yaml) specifies where checkpoints go. Live accumulators reside on the TaskManager’s JVM heap. The window operator uses the current key and the window interval (its *namespace*) to find the right accumulator. Two open windows for the same sensor have separate state. See [keyed state](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/concepts/stateful-stream-processing/#keyed-state) and [Flink state backends](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/state_backends/).

#### From a reading to a window result

Consider four readings from one temperature sensor in `[09:00:00, 09:00:10)`. The timestamps below are seconds after 09:00:00, in arrival order. The reading at +7 seconds arrives after the one at +8 seconds while the window is still open.

```mermaid
sequenceDiagram
    participant K as Kafka source
    participant W as Window operator
    participant H as Heap state
    participant A as ReadingStats
    K->>W: +1 s, value 20
    W->>H: Select key and window, add 20
    H->>A: createAccumulator(), then add(20, stats)
    A-->>H: count 1, sum 20
    K->>W: +8 s, value 40
    W->>H: Add 40 to the same window
    H->>A: add(40, stats)
    A-->>H: count 2, sum 60
    K->>W: +7 s, value 30 (reordered)
    W->>H: Add 30 to the same window
    H->>A: add(30, stats)
    A-->>H: count 3, sum 90
    K->>W: +9 s, value 50
    W->>H: Add 50 to the same window
    H->>A: add(50, stats)
    A-->>H: count 4, sum 140
    Note over W,H: Watermark reaches 09:00:09.999
    W->>H: Read the final accumulator
    H-->>W: count 4, sum 140, min 20, max 50
    W->>W: Emit WindowResult with average 35
    W->>H: Clear this window
```

1. **Look up the accumulator.** `WindowOperator` assigns the event-time interval, checks whether the window is still open and selects the namespace. `HeapAggregatingState.add()` creates a `Stats` object on first use. Its count and sum start at zero, its minimum at positive infinity and its maximum at negative infinity.
2. **Update four fields.** `ReadingStats.add()` increments the count, adds the value to the sum and updates the two extrema. Each reading takes constant arithmetic work and an expected constant-time hash lookup. The job can discard the individual reading after the update.
3. **Fire the timer.** The event-time trigger registers a timer for the window’s last millisecond. With the two-second out-of-order bound, a partition that has observed 09:00:12.000 can emit a watermark of 09:00:09.999. The slowest active input controls downstream progress. An idle input stops holding back progress after five seconds. A stream with no new timestamps can leave a window open.
4. **Emit and clear.** `ReadingStats.getResult()` returns the accumulator. `AddWindowBounds.process()` attaches the key and timestamps and computes `140 / 4 = 35`. Zero allowed lateness lets Flink clear the window at firing. A later arrival for that closed window increments the dropped-late-record metric.

See the Flink implementations of [heap aggregation](https://github.com/apache/flink/blob/release-2.3/flink-runtime/src/main/java/org/apache/flink/runtime/state/heap/HeapAggregatingState.java#L78-L124), [event-time triggers](https://github.com/apache/flink/blob/release-2.3/flink-runtime/src/main/java/org/apache/flink/streaming/api/windowing/triggers/EventTimeTrigger.java#L32-L47) and [watermarks](https://github.com/apache/flink/blob/release-2.3/flink-core/src/main/java/org/apache/flink/api/common/eventtime/BoundedOutOfOrdernessWatermarks.java#L56-L63).

#### When does Flink call `merge()`?

The lab’s tumbling windows have fixed boundaries. Each input goes through `add()`. The `merge()` method combines two existing accumulators when a window assigner joins windows. For example, consider a hypothetical session window with a five-second inactivity gap. Assume the watermark is still before the first session’s last millisecond.

```mermaid
flowchart TD
    A["At 0 s: value 20<br/>Session A [0, 5)"] --> M["Joined session [0, 13)<br/>count 3, sum 90, average 30"]
    B["At 8 s: value 40<br/>Session B [8, 13)"] --> M
    C["At 4 s: value 30 arrives last<br/>Bridges both with [4, 9)"] --> M
```

The bridge joins both open sessions. Flink combines the existing counts and sums, takes the lower minimum and higher maximum, then adds the bridging reading. Computing the mean from the combined sum and count correctly weights sessions with different sample counts. See [Flink’s window merging path](https://github.com/apache/flink/blob/release-2.3/flink-runtime/src/main/java/org/apache/flink/streaming/runtime/operators/windowing/WindowOperator.java#L276-L348).

#### Copy-on-write during a heap checkpoint

The checkpoint interval is 30 seconds. A checkpoint captures Kafka positions together with operator state, including pending windows and timers. This runs independently of the 10-second event-time windows. The following example places a checkpoint boundary between the third and fourth readings.

```mermaid
flowchart TD
    S["Snapshot begins<br/>count 3, sum 90"] --> L["Live map reference"]
    S --> V["Snapshot reference"]
    L -->|Next reading is 50| N["Copy protected state, then add 50<br/>Live count 4, sum 140"]
    V -->|Serialize asynchronously| F[("Checkpoint files<br/>count 3, sum 90")]
    F -.->|On recovery, replay 50 from Kafka| R["Recovered count 4, sum 140"]
```

Flink’s [`CopyOnWriteStateTable`](https://github.com/apache/flink/blob/release-2.3.1/flink-runtime/src/main/java/org/apache/flink/runtime/state/heap/CopyOnWriteStateTable.java) holds a state map per key group. A snapshot records a version and copies the map’s array of references. Live processing and the snapshot can initially share accumulator objects.

On update, [`CopyOnWriteStateMap.transform()`](https://github.com/apache/flink/blob/release-2.3.1/flink-runtime/src/main/java/org/apache/flink/runtime/state/heap/CopyOnWriteStateMap.java#L338-L350) checks whether a snapshot still needs the entry’s version. If so, Flink copies the protected state before passing it to `add()`. Subsequent updates can reuse the live object until another snapshot requires protection. This keeps the snapshot consistent while serialization proceeds in the background.

If this checkpoint completes and Flink later restores it, Flink restores count 3 and sum 90 and resumes at the captured Kafka positions. Replaying the fourth reading brings the accumulator back to count 4 and sum 140. A JDBC commit can precede a checkpoint, so recovery can also repeat the [database upsert](#how-the-flink-upsert-works).

#### How RocksDB would store the same window

With the optional `EmbeddedRocksDBStateBackend`, each subtask keeps serialized state in a local RocksDB database. For this aggregate, Flink reads the current accumulator, deserializes it, calls the same `add()` function and writes the updated bytes. RocksDB organizes these versions in a **log-structured merge tree (LSM tree)**.

```mermaid
flowchart TD
    W["Window operator<br/>Key + window"] --> G["Look up the latest visible accumulator"]
    G --> A["Deserialize or initialize Stats<br/>Run ReadingStats.add()"]
    A -->|Serialize and write| M["MemTable in memory"]
    M -->|Flush| L0[("Level 0 immutable SST files")]
    L0 -->|Background compaction| L1[("Level 1 SST files")]
    L1 -->|Further compaction| LN[("Deeper levels")]
    M -.->|Recent values| G
    L0 -.->|On-disk lookup| G
    L1 -.-> G
    LN -.-> G
    L0 -.-> CP[("Checkpoint storage")]
    L1 -.-> CP
    LN -.-> CP
```

- **Read.** RocksDB checks memory and relevant sorted string table (SST) files for the visible version. Bloom filters can rule out files, and the block cache can serve frequently read data.
- **Write.** New versions enter an in-memory write buffer called a MemTable. Flushing creates immutable sorted files on local disk. Background compaction merges sorted runs and discards obsolete versions when safe. The aggregate arithmetic already happened in Flink.
- **Checkpoint.** With incremental checkpoints enabled, Flink can reuse unchanged SST files from earlier checkpoints. Local compaction can produce new files to upload. Restoring a checkpoint also requires Flink’s metadata and source positions.

RocksDB can accommodate state larger than the Java heap at the cost of serialization, native memory and disk I/O. Evaluate it against measured heap pressure, garbage collection, checkpoint times and recovery time. See [RocksDB internals](https://github.com/meta/rocksdb/wiki/RocksDB-Overview), [LSM compaction](https://github.com/meta/rocksdb/wiki/Compaction) and [Flink’s RocksDB backend](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/state_backends/#the-embeddedrocksdbstatebackend).

#### Comparing the mechanisms

| Mechanism | When work happens | What changes | In this lab |
| --- | --- | --- | --- |
| Incremental aggregation | Each accepted reading | Flink updates one accumulator for the key and window. | Active |
| Window merging | A reading joins open sessions | Flink combines accumulators from separate windows. | Session example only |
| Heap copy-on-write | A live update touches state held by a snapshot | Flink isolates the snapshot’s object version. | Active |
| LSM tree | Writes, flushes and compaction | RocksDB organizes serialized state versions in memory and sorted files. | Optional backend |
| File copy-on-write | A table update rewrites affected base files | A new file version contains the updated records. | Outside this stack |
| Merge-on-read | A snapshot query reads base files and changes | The reader combines base records with logged updates. | Outside this stack |
| SQL upsert | The JDBC statement executes | PostgreSQL inserts, replaces or skips a window row based on the key and sample count. | Active |

The file layout terms follow [Apache Hudi’s table types](https://hudi.apache.org/docs/table_types/). TimescaleDB uses [PostgreSQL row versioning](https://www.postgresql.org/docs/18/storage-hot.html) for the lab’s aggregate updates.

### Flink checkpoint barriers and recovery

Every 30 seconds the coordinator schedules a checkpoint. Sources record their next offsets and send numbered barriers after the records they cover. A barrier marks a recovery boundary. A watermark advances event time. A checkpoint can complete while a window is still open.

```mermaid
sequenceDiagram
    participant J as Coordinator
    participant A as Source A
    participant B as Source B
    participant W as Window operator
    participant S as Snapshot storage
    J->>A: Trigger checkpoint 42
    J->>B: Trigger checkpoint 42
    A->>W: Barrier 42 after pre-checkpoint records
    Note over W: Pause channel A
    B->>W: Process remaining pre-barrier records
    B->>W: Barrier 42
    Note over W: Capture state and timers, forward barrier, resume channels
    W->>S: Persist snapshot asynchronously
    S-->>W: Snapshot persisted
    W-->>J: Acknowledge checkpoint 42
    Note over J: Complete after all required acknowledgements
```

#### How two input channels agree

For aligned checkpoint 42, the operator pauses channel A at its barrier and continues reading B. Once B’s barrier arrives, the operator captures state and timers, forwards the barrier and resumes input. Heap copy-on-write protects the snapshot during asynchronous persistence. The coordinator waits for every required task to acknowledge success.

| Mode | What gets saved | Cost under load |
| --- | --- | --- |
| Aligned (lab) | Operator state and source positions at the aligned boundary. | A delayed barrier extends the wait on faster channels. |
| Unaligned (optional) | State plus in-flight channel data needed to rebuild the boundary. | Less waiting can mean larger snapshots and slower restores. |

On recovery, Flink restores a completed snapshot and resumes at the saved positions. If 42 fails before completion, use the previous completed checkpoint. A JDBC commit may already be visible. The sink does not participate in a coordinated database transaction.

[Unaligned checkpoints](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/checkpointing_under_backpressure/) can reduce queueing delays. They cannot make a slow database commit faster. Compare barrier travel time, alignment time and snapshot I/O before changing modes.

#### Which records will run again?

Suppose checkpoint 42 saves next offsets 101 and 58 for two partitions. Its state includes the effects of earlier records through offsets 100 and 57. A restore starts at 101 and 58. Restoring the offsets without the matching accumulator would omit earlier readings from an open window. Restoring only the accumulator and starting earlier could count them twice.

## Part III. Storage and correctness

### TimescaleDB chunks, indexes and writes

TimescaleDB 2.32.3 on PostgreSQL 18 stores one row per sensor series and ten-second window. The migration creates a hypertable over `window_start`. Use the comparison to see which mechanisms the lab uses and where to find the details.

```mermaid
flowchart TD
    W["Upsert by window_start"] --> R{"Route by time"}
    R --> O[("Older chunk")]
    R --> N[("Recent chunk")]
    G["Grafana recent time filter"] -->|Prune unrelated chunks| N
    N --> I["Unique B-tree lookup for a write"]
    I --> A["Absent key: insert tuple"]
    I --> B["Conflict: check incoming count"]
    B -->|At least stored count| U["Create row version"]
    B -->|Smaller| X["Skip replacement"]
    A --> L["WAL for row changes"]
    U --> L
```

| Topic | What it means in this lab |
| --- | --- |
| [Hypertables and chunks](#finding-one-row-or-a-range) | A write goes to the chunk whose time range contains `window_start`. |
| [Chunk interval selection](#sizing-the-chunk-interval) | The migration inherits the default. Measure active chunk and index size before changing it. |
| [B-tree indexes](#finding-one-row-or-a-range) | The unique key covers the sensor series and window start used by the upsert. |
| [MVCC](#row-versions-and-transaction-visibility) | A successful upsert update creates a new row version. Query snapshots govern visibility. |
| [Write-ahead logging (WAL)](#what-survives-a-crash) | Commit records make writes recoverable even before data pages are flushed. |
| [Vacuum and autovacuum](#vacuum-after-repeated-writes) | Obsolete versions from replay need cleanup. Vacuum makes space available for reuse. |
| [Data retention policies](#choosing-a-historical-storage-policy) | The migration configures no automatic chunk drop. Aggregates accumulate. |
| [Chunk pruning](#chunk-pruning-and-reading-query-plans) | Grafana’s time filter can exclude chunks outside the requested range. |
| [Hypercore and columnstore](#hypercore-and-columnstore) | The migration keeps rowstore chunks. Columnstore conversion is an option for older data. |
| [Continuous aggregates](#continuous-aggregates-and-weighted-rollups) | Flink writes ten-second windows. A continuous aggregate could maintain hourly rollups. |
| [Connection pooling and batch writes](#jdbc-connections-batching-and-retries) | Each writer reuses one JDBC connection and commits each upsert. Batching is optional. |
| [Query execution plans](#chunk-pruning-and-reading-query-plans) | Use `EXPLAIN (ANALYZE, BUFFERS)` to verify chunk scans, filtering and sort cost. |

#### Finding one row or a range

The hypertable presents one SQL table over time-based chunks. Many ten-second windows share each chunk, and a historical write can route to an older chunk. The unique key includes `window_start` so all rows that could conflict route to the same time partition. A B-tree descends from its root through internal pages to leaf entries. On a rowstore chunk, those entries point to heap tuples. A conflicting upsert can wait for another transaction before it evaluates the sample-count condition. [TimescaleDB hypertables](https://www.tigerdata.com/docs/reference/timescaledb/hypertables).

| Access pattern | How the engine narrows the search | What to verify |
| --- | --- | --- |
| One upsert | Route by time, then look up all five key columns. | Check conflict frequency and lock waits during replay. |
| Grafana temperature | A time filter excludes unrelated chunks. Type and unit filter the remaining rows. | Inspect actual scans. The key starts with factory and machine. |
| Counts by sensor | Scan the time range, then group by start and type and sum counts. | Compare rows read and buffers touched at 1 h and 24 h. |

#### Sizing the chunk interval

At the default modeled rate, a one-day chunk would hold about 1.30 million rows and a seven-day chunk about 9.07 million. These are hypothetical sizes. Shorter ranges create more chunks and more planning work for wide queries. Longer ranges grow active indexes and make chunk drops coarser. Check actual boundaries and bytes in TimescaleDB, including indexes, and account for old chunks that stay active during late writes or replay. [TimescaleDB chunk tuning](https://www.tigerdata.com/docs/build/performance-optimization/improve-hypertable-performance).

#### Chunk pruning and reading query plans

Chunk pruning uses the time bounds to exclude unrelated chunks. The planner then chooses scans within the remaining chunks. Grafana’s temperature panel filters by time, `sensor_type` and `unit` without fixing the leading factory and machine columns in the primary key. An efficient lookup for an upsert can still leave a wide dashboard query reading many rows. [PostgreSQL multicolumn indexes](https://www.postgresql.org/docs/18/indexes-multicolumn.html).

Run `EXPLAIN (ANALYZE, BUFFERS)` on a populated dashboard SELECT over one hour and then one day. Compare the chunks actually visited, rows removed by filters, buffer hits and reads, and any sort or aggregate that spills to disk. EXPLAIN ANALYZE executes the query. Use the same data and time range when comparing an extra index, and measure its effect on ingestion too. [PostgreSQL EXPLAIN](https://www.postgresql.org/docs/18/using-explain.html).

#### Choosing a historical storage policy

The lab keeps window rows until they are manually removed. An optional retention policy schedules deletion of entire chunks whose time ranges are old enough. A chunk crossing the retention boundary stays until its full range qualifies. Set the database retention window with the correction horizon and Kafka’s separate 24-hour retention in mind. A replay can recreate an expired chunk, so an intentional backfill needs explicit time bounds. [TimescaleDB retention policies](https://www.tigerdata.com/docs/build/data-management/data-retention/create-a-retention-policy).

```mermaid
flowchart LR
    F["Flink 10-second window results"] --> R["Recent rowstore chunks"]
    R -.->|Optional policy| C["Older columnstore chunks"]
    R -.->|If source retention is enabled| D["Drop eligible source chunks"]
    C -.->|If source retention is enabled| D
    R -->|Refresh over retained source ranges| A["Optional hourly continuous aggregate"]
    C -->|Read older source ranges as needed| A
```

#### Hypercore and columnstore

The lab’s chunks use PostgreSQL rowstore. With a columnstore policy, older eligible chunks can store columns in compressed batches. Segment-by groups rows with shared values, and order-by organizes values within each segment. Choose these from representative filters and time scans. High-cardinality segment keys can produce many small batches. Test historical upserts before converting chunks the correction job frequently revisits. [TimescaleDB Hypercore](https://www.tigerdata.com/docs/learn/columnar-storage/understand-hypercore).

#### Continuous aggregates and weighted rollups

An hourly continuous aggregate could precompute hourly statistics from the ten-second rows using `time_bucket`. TimescaleDB tracks modified time ranges and a refresh policy rematerializes affected buckets inside its configured refresh window. Preserve factory, machine, sensor type and unit when the result is per series. Use `sum(avg_value * sample_count) / sum(sample_count)`. An average of 50 from two samples and 20 from eight gives 26. Roll up counts with sum, minima with min, and maxima with max. [TimescaleDB continuous aggregates](https://www.tigerdata.com/docs/learn/continuous-aggregates).

Cover the correction horizon with the refresh window. If the hourly summary must outlive its input, keep automatic refresh outside time ranges where source chunks have already been dropped. Refreshing such a range can remove the previously materialized summary. [Retention with continuous aggregates](https://www.tigerdata.com/docs/learn/data-lifecycle/data-retention/data-retention-with-continuous-aggregates).

#### What a replay costs on disk

Suppose the stored window has three readings averaging 30. Replaying that exact result passes the `>=` guard. Grafana sees the same values, but PostgreSQL still performs an update.

##### Row versions and transaction visibility

PostgreSQL uses multiversion concurrency control (MVCC). An update creates a new heap tuple and records the old version’s replacement. A reader with an earlier snapshot can still see the old version. After commit, a fresh snapshot can see the new one.

Only the statistics change here. A [heap-only tuple update](https://www.postgresql.org/docs/18/storage-hot.html) can reuse the existing index path if indexed values stay unchanged and the same heap page has space. Otherwise the update can require new index entries. [Vacuum](https://www.postgresql.org/docs/18/routine-vacuuming.html) reclaims obsolete versions once no snapshot needs them, usually for reuse inside the relation.

##### What survives a crash?

[Write-ahead logging](https://www.postgresql.org/docs/18/wal-intro.html) requires the relevant log records to reach durable storage before a changed data page is written. Under normal synchronous commit, the server waits for the commit record to flush before acknowledging JDBC. Crash recovery can redo changes whose data pages had yet to reach disk.

| Recovery mechanism | Unit of recovery | What it cannot restore |
| --- | --- | --- |
| PostgreSQL WAL | Database changes since the recovery starting point | Discarded raw readings or Flink timers |
| Flink checkpoint | Source positions, timers and operator state | A transaction already committed in TimescaleDB cannot be rolled back this way. |
| Kafka retention | Raw records still present in each partition | Older records deleted before replay |

##### How to measure replay overhead

Replay a fixed offset range in an isolated copy. Compare row values, updates, dead tuple estimates and WAL bytes before and after. Use [EXPLAIN with buffers](https://www.postgresql.org/docs/18/using-explain.html) on dashboard SELECTs to inspect reads. A proposed optimization is to skip identical statistics while keeping the count guard. Test equal-count corrections separately.

##### Reading the counters

On a quiet test database, compare updates and [heap-only updates](https://www.postgresql.org/docs/18/monitoring-stats.html) across the hypertable’s chunks. If updates rise by 1,000 and heap-only updates by 800, 80% avoided new index entries. Dead-row estimates can fall during vacuum. Cluster-wide WAL figures also include unrelated transactions.

##### Vacuum after repeated writes

Autovacuum evaluates individual chunk tables. Updates that pass the replay guard create obsolete tuple versions even when statistics are unchanged. An old transaction snapshot can hold those versions in place. Regular vacuum frees reusable space once versions become removable. During a replay test, compare dead tuple estimates and the last autovacuum time by chunk, and look for long transactions if dead rows persist. [PostgreSQL routine vacuuming](https://www.postgresql.org/docs/18/routine-vacuuming.html).

#### Verify the physical access path

The [migration](../infrastructure/timescaledb/migrations/001-sensor-windows.sql) defines the key and window duration. Compare the [dashboard queries](../serving/dashboards/factory-telemetry.json) against real chunk boundaries and a populated time range. Run these read-only checks in the lab database with a role allowed to inspect the hypertable.

```sql
SELECT chunk_name, range_start, range_end
FROM timescaledb_information.chunks
WHERE hypertable_schema = 'telemetry' AND hypertable_name = 'sensor_windows'
ORDER BY range_start DESC
LIMIT 5;

EXPLAIN (ANALYZE, BUFFERS)
SELECT window_start, sensor_type, sum(sample_count)
FROM telemetry.sensor_windows
WHERE window_start >= now() - interval '1 hour' AND window_start < now()
GROUP BY window_start, sensor_type
ORDER BY window_start;

SELECT sum(n_tup_upd) AS updates, sum(n_tup_hot_upd) AS hot_updates,
       sum(n_dead_tup) AS estimated_dead_rows
FROM pg_stat_user_tables AS s
JOIN timescaledb_information.chunks AS c
  ON s.schemaname = c.chunk_schema AND s.relname = c.chunk_name
WHERE c.hypertable_schema = 'telemetry' AND c.hypertable_name = 'sensor_windows';
```

Compare counter deltas across a controlled replay without resetting statistics. Dead rows are an estimate and vacuum can remove them between samples. WAL counters in `pg_stat_wal` cover the cluster, so isolate competing traffic.

### How the Flink upsert works

When a 10-second window closes, Flink emits one `WindowResult` per grouping key. The TaskManager's [`TimescaleSink`](../flink-jobs/src/main/java/io/iotstreaming/TimescaleSink.java) binds the result to a prepared JDBC statement and executes it as `flink_writer`. PostgreSQL matches rows on the primary key `(factory_id, machine_id, sensor_type, unit, window_start)`. The matching row holds the aggregate for that key and window. A new window start produces a new row.

#### Window upsert sequence

```mermaid
sequenceDiagram
    participant Kafka as Kafka (telemetry.raw)
    participant Flink as Flink job
    participant Sink as TimescaleSink (JDBC)
    participant DB as TimescaleDB

    rect rgba(80, 140, 200, 0.12)
        Note over Kafka,DB: First write for a new window key
        Kafka-->>Flink: Return sensor readings
        Flink->>Flink: Watermark closes the 10-second window
        Flink->>Sink: Emit WindowResult (3 samples)
        Sink->>DB: Execute INSERT ... ON CONFLICT
        DB-->>Sink: Commit the inserted row
    end

    rect rgba(120, 140, 165, 0.12)
        Note over Kafka,DB: Replay after the first database commit
        alt Recover from a completed checkpoint
            Flink->>Flink: Restore Kafka offsets and window state
        else Submit a fresh job without restoring state
            Flink->>Flink: Start at the earliest retained Kafka offsets
        end
        Flink->>Kafka: Read from the selected offsets
        Kafka-->>Flink: Return retained readings
        Flink->>Sink: Emit recomputed WindowResult for the same key
        Sink->>DB: Execute the same prepared upsert
        alt Window key is absent
            DB-->>Sink: Insert and commit the row
        else Incoming sample count is at least the stored count
            DB-->>Sink: Replace and commit the aggregate (3 or more samples in this example)
        else Incoming sample count is smaller than the stored count
            DB-->>Sink: Skip the update (2 samples in this example)
        end
    end
```

#### SQL and replay outcomes

```sql
INSERT INTO telemetry.sensor_windows AS existing (
    factory_id, machine_id, sensor_type, unit, window_start, window_end,
    sample_count, avg_value, min_value, max_value
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (factory_id, machine_id, sensor_type, unit, window_start) DO UPDATE SET
    sample_count = EXCLUDED.sample_count,
    avg_value = EXCLUDED.avg_value,
    min_value = EXCLUDED.min_value,
    max_value = EXCLUDED.max_value
WHERE EXCLUDED.sample_count >= existing.sample_count
```

`EXCLUDED` is the incoming result. If the key is absent, PostgreSQL inserts the row. If the key exists, it replaces the four stored statistics only when the incoming sample count is greater than or equal to the stored count. Each update replaces the complete aggregate. [PostgreSQL INSERT reference](https://www.postgresql.org/docs/18/sql-insert.html).

| Action for the same key and window | Incoming count / average | Stored count / average afterward |
| --- | ---: | ---: |
| First result | 3 / 30 | 3 / 30 |
| Replay of the same result | 3 / 30 | 3 / 30 |
| Partial replay | 2 / 25 | 3 / 30 |
| Replay with more samples | 4 / 35 | 4 / 35 |

Equal counts can overwrite different statistics. A replay with identical results leaves the stored values the same, and the primary key prevents duplicate aggregate rows. Duplicate input records with the same `event_id` can still be counted twice.

#### Checkpoints and replay

Every JDBC write commits before the sink returns. Flink checkpoints Kafka offsets and in-progress windows every 30 seconds, independently of JDBC commits. A failure after a write commits but before another checkpoint completes can cause the same window to be written again after recovery. The primary key keeps one stored row per window even when Flink executes the write more than once. [Flink checkpointing reference](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/checkpointing/).

The JobManager and TaskManager share the `flink-state` volume at `/opt/flink/state`. Flink-managed recovery uses a completed checkpoint. After a full stack restart, submit the job with an explicit checkpoint or savepoint path to restore earlier Flink state. The default `make pipeline` submission starts from the earliest retained Kafka offsets and leaves the stored aggregate rows in place.

For a job update that replays retained input, cancel **Factory Telemetry Windows** in the Flink UI and run `make pipeline`. For an experiment that compares replay results, record the input offset range, restore path, and expected database rows. See [replay](../replay/README.md) and the [JDBC sink](../flink-jobs/src/main/java/io/iotstreaming/TimescaleSink.java).

#### JDBC connections, batching and retries

Each sink writer reuses one connection and one prepared statement. A pool can limit connections or manage churn. With autocommit, each writer waits for each upsert and commit. A slow response can backpressure the window operator.

Batching upserts in one transaction amortizes commits. A multi-row statement can also cut round trips. Send at most one result per conflict key in a multi-row upsert. PostgreSQL rejects a statement that would affect the same row twice. Size- or time-based flushes add buffering and delay. [PostgreSQL INSERT conflict rules](https://www.postgresql.org/docs/18/sql-insert.html).

A rollback lets the batch retry from the beginning. A disconnect during commit can leave the outcome unknown, so replay may repeat committed work. Preserve the count guard, test both paths, and flush pending writes at checkpoints. JDBC still commits independently.

### Delivery guarantees and data correctness

One row per window answers a storage question. To check the arithmetic, follow the identity of a reading across the producer, the Kafka log, Flink state and the database. Each layer uses a different identifier.

```mermaid
flowchart TD
    E["Three readings: 20, 40, 30"] --> F["Window result: 3 samples, average 30"]
    F --> SQL["Commit window row"]
    SQL -->|Failure before next checkpoint| R["Restore and repeat same upsert"]
    R --> A["One row: 3 samples, average 30"]
    E -->|Separate send of 40 before close| D["Four Kafka records"]
    D --> B["One row: 4 samples, average 32.5"]
    B -->|Corrected count 3 is smaller| C["Guard skips correction"]
```

| Boundary | What the lab guarantees | Remaining failure case |
| --- | --- | --- |
| Producer → Kafka | Idempotent delivery handles retries of the same producer batch. | Two application sends can append two records for one event. |
| Kafka → Flink | Restoring offsets and state together gives exactly-once effects on managed state for replayed records. | Two offsets carrying the same event are separate inputs. |
| Flink → JDBC | Each successful write commits independently. Recovery can repeat it. | Recovery can repeat physical updates even when the SQL result stays the same. |
| TimescaleDB → Grafana | A primary key limits each window to one row per group. | A row can contain duplicate readings or omit late ones. |

#### What happens between two checkpoints?

Checkpoint 41 completes. The database commits a three-sample result, then the task fails before 42 completes. Restoring 41 can emit the same result again. The conditional upsert leaves one row. [End-to-end exactly-once delivery](https://flink.apache.org/what-is-flink/flink-operations/) would require a proven idempotent effect or a sink transaction coordinated with recovery. This lab does not guarantee one contribution per physical reading.

#### Where the guarantee ends

Recording progress before a write risks losing that result on failure (at most once). Writing first and recovering from earlier progress can repeat the write (at least once). This sink follows the second pattern on checkpoint recovery. Even a transactional sink would process two distinct Kafka records that describe one physical reading unless the job recognizes their shared identity.

#### Duplicates, late events and corrections

Consider three logical readings E1 = 20, E2 = 40 and E3 = 30 in one open window. A producer retry and an independent resend have different consequences.

| Input or replay | Count | Sum | Average | Effect on the row |
| --- | --- | --- | --- | --- |
| E1, E2, E3 | 3 | 90 | 30 | Insert the first result. |
| Repeat the same SQL write | 3 | 90 | 30 | Update with equal values. |
| Append E2 again before closure | 4 | 130 | 32.5 | The larger count wins. |
| Rebuild from three unique events | 3 | 90 | 30 | The guard rejects the smaller count. The row stays at 32.5. |

##### Where to remove duplicates

The simulator emits `event_id`, but the deserializer discards it. To deduplicate, retain a stable identifier across retries, key by the identity’s scope and check managed state before aggregation. Checkpoint that state. Set the time to live (TTL) for the longest repeat you intend to catch. Once an ID expires, a later repeat can pass through.

Flink’s built-in state TTL follows processing time. An ID can expire even if the watermark is stalled. Expiration controls whether state is visible, and physical cleanup can happen later. If expiry needs to follow event time, use event-time timers and account for stalled watermarks. [Flink state TTL](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/dev/datastream/fault-tolerance/state/).

##### How to correct a closed window

The running job drops readings for closed windows. With zero allowed lateness, the two-second watermark delay affects when a window closes. It provides no extra correction period after closure.

| Possible change | How it works | Cost or constraint |
| --- | --- | --- |
| Allow late updates | Keep the accumulator longer and emit revised results. | More state and writes. Reconcile out-of-order revisions. |
| Side output and backfill | Capture late readings and rebuild the affected key and interval from complete input. | A partial Kafka history may require a separate archive. |
| Version corrections | Persist a revision per window. Accept a newer authoritative result even if its count falls. | Define who issues revisions and keep stale live writes from undoing a repair. |

These are design options. Today an equal count can replace different values, and a smaller corrected count needs an explicit repair outside the current upsert.

## Part IV. Performance and operations

### Backpressure and bottlenecks

Each sink writer calls `executeUpdate()` and waits for JDBC to return. A slow commit holds up the next result. Chained operators can stall in the same task thread. Across a network edge, the receiver returns fewer buffer credits, so the sending task eventually has to wait.

```mermaid
flowchart LR
    K[("Kafka")] -->|Readings| S["Flink source"]
    S -->|Shuffle| W["Windows"]
    W -->|Results| J["JDBC writer"]
    J -->|Upsert| D[("TimescaleDB")]
    D -.->|Slow commit| J
    J -.->|Writer waits| W
    W -.->|Less buffer space| S
    S -.->|Lag grows| K
```

Kafka continues accepting producer traffic while the Flink source slows. Check queue growth by partition. As the oldest unread offset approaches the log start, retention can remove data the job still needs. A socket timeout or SQL error can also fail the task.

#### Why average writes per second can mislead

The default fleet closes about 150 windows together every ten seconds. Assume two balanced writers, one request at a time per writer and a constant round trip including commit. The ideal rate is 2 ÷ seconds per write. The burst drains in 75 round trips.

| Assumed write time | Ideal rows/s | Time for 150 rows | At the next close |
| --- | --- | --- | --- |
| 10 ms | 200 | 0.75 s | Burst drained |
| 50 ms | 40 | 3.75 s | Burst drained |
| 200 ms | 10 | 15 s | 50 rows still queued |

These are illustrations. At 10 ms, a 120/30 split takes 1.2 seconds because the slower writer determines completion. Compare [backpressure](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/back_pressure/) by subtask with commit latency. Batching may reduce round trips, but it changes flush, retry and checkpoint behavior. Test those paths before changing the sink.

#### Distinguishing bursts from sustained overload

Plot source lag over several window closes. A spike that drains before the next close points to a burst. A rising minimum across successive cycles indicates that processing is falling behind. Compare the busiest writer with its peers and measure database commit time before increasing parallelism.

### Capacity planning, monitoring and recovery

Start with the symptom or planning question. Each row links to the numbers to collect and how to interpret them for this lab.

| Topic | How to use it in this lab |
| --- | --- |
| [Input rate and sensor cardinality](#workload-and-projected-load) | Model readings/s, active sensor series, open windows and rows/s separately. |
| [Sustainable throughput and skew](#finding-the-limiting-service) | Find the slowest stage by measuring actual rates and per-subtask load. |
| [Closure bursts and backpressure](#distinguishing-bursts-from-sustained-overload) | Compare the slowest writer’s drain time with the next window close. |
| [Storage budget and disk pressure](#disk-budget-and-time-to-exhaust) | Track growth, free space and retention headroom for each volume. |
| [Benchmark acceptance](#benchmark-acceptance-and-repeatability) | Check stable lag, complete output, and p95 and p99 SQL visibility. |
| [Kafka lag and replay headroom](#kafka-backlog-and-the-replay-boundary) | Compare Flink’s read and restore offsets with the log end and earliest retained offset. |
| [Flink event time and checkpoint health](#flink-progress-and-checkpoint-health) | Correlate watermarks, rejected records and the last completed checkpoint. |
| [TimescaleDB and Grafana](#timescaledb-and-dashboard-visibility) | Use SQL visibility, JDBC timings and dashboard query statistics to locate delay. |
| [End-to-end freshness and completeness](#measuring-freshness-and-completeness) | Measure window visibility and count expected windows that never appear. |
| [Recovery capacity](#how-much-recovery-capacity-is-enough) | Divide backlog by the rate available above continuing input. |
| [Restore points, RTO and RPO](#choosing-a-restore-point) | Check which source history, Flink state and database rows the restore actually covers. |
| [Failure drills and reconciliation](#recovery-drills-for-an-isolated-lab) | Compare outage-window counts and statistics against captured input. |

#### Workload and projected load

Let M be the number of machines and f the readings per second per sensor. With five active series per machine, ingress is 5 × M × f. If each series reports in every ten-second window, average database demand is 5 × M ÷ 10 rows/s. Daily payload is ingress × 381.16 bytes × 86,400 seconds.

```mermaid
flowchart LR
    A["150 readings/s"] --> B["600 s outage"]
    B --> C["90,000 waiting"]
    C --> D{"Restored input capacity"}
    D -->|"450/s minus 150/s"| E["Drain 300/s in 5 min"]
    D -->|"150/s or less"| F["Backlog persists or grows"]
```

#### Projected load at one reading per second per sensor

| Machines | Readings/s | Payload/day | Rows/s (avg.) | Rows/day |
| --- | --- | --- | --- | --- |
| 30 | 150 | 4.94 GB | 15 | 1.296 M |
| 1,000 | 5,000 | 164.66 GB | 500 | 43.2 M |
| 10,000 | 50,000 | 1.65 TB | 5,000 | 432 M |
| 100,000 | 500,000 | 16.47 TB | 50,000 | 4.32 B |
| 1,000,000 | 5,000,000 | 164.66 TB | 500,000 | 43.2 B |

These figures extrapolate an offline sample in decimal units. They exclude broker overhead, replication, database indexes and WAL. The single-host stack has no measured capacity at these scales.

#### How much recovery capacity is enough?

At 150 readings/s, a ten-minute outage leaves 90,000 readings behind. If restored processing sustains 450 readings/s while 150/s keep arriving, net catch-up is 300/s. Draining takes another five minutes. At or below 150/s the backlog never clears. Check remaining history per partition before relying on the estimate.

#### Sizing storage from a measured interval

For a steady hour at the default rate, expect 54,000 new rows. Divide the change in hypertable and index bytes by the observed new rows. Multiply by projected rows over the retention period, then budget independently for WAL, backups and temporary space. Repeat across chunk boundaries because storage grows in steps.

Use the [benchmark procedure](../benchmarks/README.md) for load commands, the measured 72,000-record sample and the 750 readings/s comparison. At the same input rate, 30 machines at 5 Hz produce 15 rows/s while 150 machines at 1 Hz produce 75 rows/s. The second case has five times as many active series.

#### Finding the limiting service

Kafka load depends on records and serialized bytes per second. Check rates per partition as well as broker CPU, disk and network. Three partitions support at most three active source readers. One overloaded partition can hit its limit while two others have room. Check the machine-key distribution before adding readers.

Flink processes each record and keeps one accumulator per active key and open window. Compare task busy time, backpressure, heap, garbage collection and checkpoint bytes while changing either sampling rate or fleet size. Window subtasks can scale independently of Kafka readers if the cluster has enough slots. One hot sensor key still has one window owner. [Flink task metrics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/metrics/).

TimescaleDB must drain bursts of synchronous commits while Grafana runs its read queries. Hold the dashboard range and refresh rate steady when comparing two write loads. Compare sink rows/s and commit latency with WAL and disk activity, then compare Grafana query latency with and without the write burst. All services share one host, so inspect host or Docker VM CPU and storage alongside container metrics.

##### Disk budget and time to exhaust

Estimate Kafka retention from bytes written per hour, observed replica count, compression and segment overhead. Compare the estimate with actual broker log-directory sizes. For TimescaleDB, `hypertable_size` already includes indexes. Track WAL, checkpoints, backups and temporary files separately in their own volume or filesystem budgets. Named volumes can use the same Docker VM disk. [TimescaleDB size accounting](https://www.tigerdata.com/docs/reference/timescaledb/hypertables/hypertable_size).

At 2 GB/h of sustained net disk growth, 12 GB of usable free space gives about six hours to exhaustion. Recompute using peak growth during replay and maintenance as well as the steady rate. When segment deletion or checkpoints make growth stepwise, compare several cycles. Headroom must cover the time needed to diagnose and relieve the pressure.

##### Benchmark acceptance and repeatability

Fix image versions, resource limits, initial backlog, dashboard load and test duration. Step up one workload dimension at a time, record actual ingress and repeat near the first rate where queue growth persists, freshness misses the target, or outputs disagree with the fixture. The highest repeated passing rate is the sustainable rate for that configuration. The existing numbers are projections and one offline payload sample.

#### Memory cost of active windows

Each `Stats` has one 8-byte `long` and three 8-byte `double` fields. The raw field size is **32 bytes per active key and window**. The examples assume five distinct sensor series per machine and one open window per series. Units are decimal.

| Machines | Active sensor groups | Raw accumulator fields |
| ---: | ---: | ---: |
| 30 | 150 | 4.8 KB |
| 1,000 | 5,000 | 160 KB |
| 10,000 | 50,000 | 1.6 MB |
| 100,000 | 500,000 | 16 MB |
| 1,000,000 | 5,000,000 | 160 MB |

Multiply the number of active key/window pairs by 32 for the field bytes. Actual heap use also includes Java object headers, sensor keys, window objects, hash entries, timers and temporary checkpoint copies. Faster sampling increases per-event work. More distinct sensors or slower watermark progress can increase the number of live accumulators. See [workload projections and measurement steps](../benchmarks/README.md).

#### Diagnosing lag and testing recovery

Start with a closed window that should be visible. Compare its end time with the watermark, then follow the write to the table and dashboard. A [quiet partition](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/) can become idle after five seconds. If every partition goes quiet, wall-clock time alone cannot close the last event-time window.

| Symptom | Inspect first | Decision |
| --- | --- | --- |
| Kafka backlog grows | Compare log ends with Flink source positions per partition and check `pendingRecords`. | One busy partition suggests skew. Check all sources before adding readers. |
| A window is missing | Inspect input watermarks, invalid records and dropped late events. | Distinguish no input from stalled progress and rejected events. |
| Slow checkpoints | Compare alignment, start delay, snapshot duration and bytes. | Look for a slow input or sink before tuning checkpoint storage. |
| Database rows arrive late | Compare busy writers, JDBC latency, lock waits and WAL activity. | If rows are timely in SQL, inspect Grafana queries and refresh timing. |

#### Monitoring each stage

Use a shared time range and follow the same partition, sensor group and window key across the pipeline. The lab exposes local UIs, logs and SQL counters. A time-series monitoring stack would need to collect and retain these metrics for alerting.

##### Kafka backlog and the replay boundary

Track producer delivery errors, per-partition ingress, lag, retained bytes and free disk. For a partition with next-to-read offset 9,500 and log end 10,000, the distance is 500 offsets. At a steady 100 arrivals/s on that partition, this represents about five seconds of input. Use the oldest unread record timestamp to estimate age when traffic is uneven. A committed group offset can be stale because the Flink job disables checkpoint offset commits. [Kafka broker metrics](https://kafka.apache.org/44/operations/monitoring/).

For restore, compare the saved next offset on each partition with the earliest Kafka offset. If the earliest available offset is already greater, that gap cannot be replayed from Kafka. Use partition log sizes and retained timestamp ranges to judge replay headroom. The 24-hour setting governs segment deletion, so the actual boundary moves in steps. [Flink Kafka source metrics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#monitoring).

##### Flink progress and checkpoint health

A flat watermark with healthy source input can point to an active partition or channel that advances slowly. Check per-subtask watermark, busy time, backpressure, `invalidTelemetryRecords` and dropped late records together. Separately track time since the last completed checkpoint. Alignment time indicates waiting for other input barriers, while snapshot duration and bytes help identify state-storage work. A 30-second trigger interval only schedules attempts. [Flink checkpoint monitoring](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/monitoring/checkpoint_monitoring/).

##### TimescaleDB and dashboard visibility

Poll a known window in SQL while observing sink latency and errors, database locks or waits, WAL growth, dead tuples and storage latency. If SQL is current while Grafana is late, check the panel time range, query duration and five-second refresh. Use PostgreSQL counter deltas over the same interval as the write test. [PostgreSQL statistics and wait events](https://www.postgresql.org/docs/18/monitoring-stats.html).

##### Measuring freshness and completeness

Record first SQL observation minus `window_end` and report the poll interval. With a one-second poll the observation can trail visibility by roughly one poll interval plus query time. Measure dashboard visibility separately. Compute p50, p95 and p99 over visible windows, and report missing or incomplete windows separately so apparent latency cannot improve by dropping slow results.

##### Recovery drills for an isolated lab

| Failure | Expected response | Evidence to collect |
| --- | --- | --- |
| TaskManager crashes | Managed restart can restore a completed checkpoint after slots are available. | Record restored offsets, restart time and expected window values. |
| TimescaleDB slows or stops | Slow commits backpressure Flink. SQL errors or timeouts can fail the task. | Capture write errors, peak Kafka backlog, SQL visibility and catch-up time. |
| Kafka broker becomes unavailable | The single broker interrupts production and fetches. Buffered sends can time out. | Check delivery reports, earliest and end offsets, and missing input. |
| Required Kafka history is gone | Compare saved next offsets with the earliest retained offsets. Rebuild from a verified archive if available. | Record gaps by partition and which windows can be reconstructed. |
| Host or volume fails | The broker, checkpoint files and database share one failure domain. | Restore independent copies in isolation and reconcile their recovery points. |
| Duplicate sensor event arrives | The current aggregation can count it twice. | Check event IDs and compare the resulting statistics with distinct-event expectations. |
| A reading arrives after closure | The running job drops it from the window. A repair needs an explicit correction plan. | Check the late-record metric and compare stored and recomputed results. |

Run each load for at least ten minutes after a two-minute warmup. Record the polling interval and p50, p95 and p99 time from window end to first SQL visibility. Accept a rate only if lag stays bounded, output matches the fixture and the agreed freshness target holds.

#### A concrete correctness check

Run the test fixture with a fresh factory ID before and after each drill. Expect three readings averaging 30, then two averaging 60. A passing fixture checks the new path. Also compare the windows spanning the outage against captured input to find losses or duplicate contributions during recovery.

The [job](../flink-jobs/src/main/java/io/iotstreaming/TelemetryJob.java) disables checkpoint offset commits to Kafka. Read Flink’s [source metrics](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/connectors/datastream/kafka/#monitoring) when checking progress. A consumer group display can be stale or empty.

#### Choosing a restore point

Use a completed checkpoint for managed recovery, or explicitly restore a retained checkpoint or savepoint after a full stack restart. The normal `make pipeline` submission starts at the earliest retained offsets and leaves existing database rows in place. Capture topic-partition offsets and the affected event-time range before starting a replay.

Check the consistency of the database restore and the Flink snapshot. A database restored to an older time can be missing windows even if Flink starts successfully from a newer checkpoint. Recover the missing range from complete source history and reconcile it against the database. Replaying an already committed key can repeat the upsert, and the count guard alone cannot verify the correct sample set. [Flink savepoint restore](https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/state/savepoints/).

```mermaid
flowchart LR
    C["Record saved offsets and database restore point"] --> A{"Required input retained?"}
    A -->|Yes| B["Restore Flink or replay affected interval"]
    A -->|No| D["Use a verified archive or record the gap"]
    D -->|Complete history available| B
    B --> E["Drain backlog and compare affected windows"]
    E --> F["Confirm SQL and dashboard freshness"]
```

##### Recovery time and data-loss objectives

Recovery time objective (RTO) is the target time to restore service. Measure elapsed time from interruption until backlog drains and expected windows are visible. Include detection, restart, state restore and catch-up. For the earlier 150/s example, a ten-minute outage and five minutes of draining already imply 15 minutes elapsed. Compare the oldest required offsets with the retained history before deciding whether that catch-up is possible.

Recovery point objective (RPO) is the amount of data loss the service can tolerate. A 30-second checkpoint schedule gives no bound on data loss when Kafka history or the host volume is missing. Validate separate copies of raw inputs, Flink state and database backups against the required recovery point. PostgreSQL point-in-time recovery requires a base backup and the needed archived WAL. [PostgreSQL point-in-time recovery](https://www.postgresql.org/docs/18/continuous-archiving.html).

### Planned exercises

Compose creates all five topics with three partitions. The first pipeline produces and consumes `telemetry.raw`. The other topics are reserved for future lab exercises.

| Topic | Intended cadence |
| --- | --- |
| `telemetry.raw` | Every second per sensor by default |
| `equipment.status` | Every 30 seconds |
| `production.metrics` | Every 30 minutes |
| `equipment.config` | On change or every two hours |
| `maintenance.events` | Irregular or delayed |

Future exercises include event-ID deduplication, corrections for late windows, event-time configuration enrichment, and recovery and load testing. See [benchmarks](../benchmarks/README.md) for the measurements to capture.
