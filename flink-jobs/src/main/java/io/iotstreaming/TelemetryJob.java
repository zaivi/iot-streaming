package io.iotstreaming;

import java.time.Duration;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple4;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public final class TelemetryJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.enableCheckpointing(30_000);

        KafkaSource<Reading> source = KafkaSource.<Reading>builder()
                .setBootstrapServers("kafka:29092")
                .setTopics("telemetry.raw")
                .setGroupId("telemetry-window-job")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setProperty("commit.offsets.on.checkpoint", "false")
                .setDeserializer(new TelemetryDeserializer())
                .build();

        WatermarkStrategy<Reading> watermarks = WatermarkStrategy
                .<Reading>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                .withTimestampAssigner((reading, ignored) -> reading.eventTimeMillis)
                .withIdleness(Duration.ofSeconds(5));

        environment.fromSource(source, watermarks, "Kafka telemetry.raw")
                .uid("kafka-telemetry")
                .keyBy(reading -> Tuple4.of(reading.factoryId, reading.machineId, reading.sensorType, reading.unit),
                        Types.TUPLE(Types.STRING, Types.STRING, Types.STRING, Types.STRING))
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .aggregate(new ReadingStats(), new AddWindowBounds())
                .name("10-second event-time windows")
                .uid("telemetry-10-second-windows")
                .sinkTo(new TimescaleSink())
                .name("TimescaleDB sensor windows")
                .uid("timescale-sensor-windows");

        environment.execute("Factory Telemetry Windows");
    }

    public static class Reading {
        public String factoryId;
        public String machineId;
        public String sensorType;
        public String unit;
        public long eventTimeMillis;
        public double value;
    }

    public static class Stats {
        public long count;
        public double sum;
        public double min = Double.POSITIVE_INFINITY;
        public double max = Double.NEGATIVE_INFINITY;
    }

    public static class WindowResult {
        public String factoryId;
        public String machineId;
        public String sensorType;
        public String unit;
        public long startMillis;
        public long endMillis;
        public long count;
        public double average;
        public double min;
        public double max;
    }

    private static class ReadingStats implements AggregateFunction<Reading, Stats, Stats> {
        @Override
        public Stats createAccumulator() {
            return new Stats();
        }

        @Override
        public Stats add(Reading reading, Stats stats) {
            stats.count++;
            stats.sum += reading.value;
            stats.min = Math.min(stats.min, reading.value);
            stats.max = Math.max(stats.max, reading.value);
            return stats;
        }

        @Override
        public Stats getResult(Stats stats) {
            return stats;
        }

        @Override
        public Stats merge(Stats first, Stats second) {
            first.count += second.count;
            first.sum += second.sum;
            first.min = Math.min(first.min, second.min);
            first.max = Math.max(first.max, second.max);
            return first;
        }
    }

    private static class AddWindowBounds extends ProcessWindowFunction<Stats, WindowResult,
            Tuple4<String, String, String, String>, TimeWindow> {
        @Override
        public void process(Tuple4<String, String, String, String> key, Context context,
                            Iterable<Stats> values, Collector<WindowResult> out) {
            Stats stats = values.iterator().next();
            WindowResult result = new WindowResult();
            result.factoryId = key.f0;
            result.machineId = key.f1;
            result.sensorType = key.f2;
            result.unit = key.f3;
            result.startMillis = context.window().getStart();
            result.endMillis = context.window().getEnd();
            result.count = stats.count;
            result.average = stats.sum / stats.count;
            result.min = stats.min;
            result.max = stats.max;
            out.collect(result);
        }
    }
}
