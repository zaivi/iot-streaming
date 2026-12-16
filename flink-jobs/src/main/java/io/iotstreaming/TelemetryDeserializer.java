package io.iotstreaming;

import java.io.IOException;
import java.time.DateTimeException;
import java.time.Instant;

import io.iotstreaming.TelemetryJob.Reading;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

final class TelemetryDeserializer implements KafkaRecordDeserializationSchema<Reading> {
    private static final System.Logger LOG = System.getLogger(TelemetryDeserializer.class.getName());

    private transient ObjectMapper mapper;
    private transient Counter rejected;

    @Override
    public void open(DeserializationSchema.InitializationContext context) {
        mapper = new ObjectMapper();
        rejected = context.getMetricGroup().counter("invalidTelemetryRecords");
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Reading> out) {
        Reading reading;
        try {
            reading = parse(record.value());
        } catch (IOException | IllegalArgumentException | DateTimeException | ArithmeticException error) {
            rejected.inc();
            long rejectedCount = rejected.getCount();
            if (rejectedCount <= 5 || rejectedCount % 1_000 == 0) {
                LOG.log(System.Logger.Level.WARNING,
                        "Rejected telemetry at {0} partition {1} offset {2} ({3}, {4} rejected)",
                        record.topic(), record.partition(), record.offset(), error.getClass().getSimpleName(), rejectedCount);
            }
            return;
        }
        out.collect(reading);
    }

    private Reading parse(byte[] payload) throws IOException {
        JsonNode json = mapper.readTree(payload);
        if (json == null || !json.isObject() || !json.path("schema_version").isIntegralNumber()
                || json.path("schema_version").asLong() != 1) {
            throw new IllegalArgumentException("Expected telemetry schema version 1");
        }
        JsonNode value = json.path("value");
        if (!value.isNumber() || !Double.isFinite(value.doubleValue())) {
            throw new IllegalArgumentException("Expected a finite sensor value");
        }
        Reading reading = new Reading();
        reading.factoryId = requiredText(json, "factory_id");
        reading.machineId = requiredText(json, "machine_id");
        reading.sensorType = requiredText(json, "sensor_type");
        reading.unit = requiredText(json, "unit");
        Instant eventTime = Instant.parse(requiredText(json, "event_time"));
        if (eventTime.isBefore(Instant.EPOCH) || eventTime.isAfter(Instant.now().plusSeconds(60))) {
            throw new IllegalArgumentException("Event time is outside the supported range");
        }
        reading.eventTimeMillis = eventTime.toEpochMilli();
        reading.value = value.doubleValue();
        return reading;
    }

    private static String requiredText(JsonNode json, String field) {
        JsonNode value = json.path(field);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("Missing field " + field);
        }
        return value.textValue();
    }

    @Override
    public TypeInformation<Reading> getProducedType() {
        return TypeInformation.of(Reading.class);
    }
}
