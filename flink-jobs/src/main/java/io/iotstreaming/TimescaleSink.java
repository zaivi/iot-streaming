package io.iotstreaming;

import java.io.IOException;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.ZoneOffset;

import io.iotstreaming.TelemetryJob.WindowResult;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.postgresql.ds.PGSimpleDataSource;

final class TimescaleSink implements Sink<WindowResult> {
    private static final String UPSERT = """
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
            """;

    @Override
    public SinkWriter<WindowResult> createWriter(WriterInitContext context) throws IOException {
        String password = System.getenv("FLINK_DB_PASSWORD");
        if (password == null || password.isBlank()) {
            throw new IOException("FLINK_DB_PASSWORD is required on the TaskManager");
        }
        PGSimpleDataSource dataSource = new PGSimpleDataSource();
        dataSource.setURL("jdbc:postgresql://timescaledb:5432/iot");
        dataSource.setUser("flink_writer");
        dataSource.setPassword(password);
        dataSource.setConnectTimeout(5);
        dataSource.setSocketTimeout(15);
        try {
            Connection connection = dataSource.getConnection();
            try {
                return new Writer(connection, connection.prepareStatement(UPSERT));
            } catch (SQLException error) {
                try {
                    connection.close();
                } catch (SQLException closeError) {
                    error.addSuppressed(closeError);
                }
                throw error;
            }
        } catch (SQLException error) {
            throw new IOException("Could not initialize the TimescaleDB writer", error);
        }
    }

    private record Writer(Connection connection, PreparedStatement statement) implements SinkWriter<WindowResult> {
        @Override
        public void write(WindowResult window, Context context) throws IOException {
            try {
                statement.setString(1, window.factoryId);
                statement.setString(2, window.machineId);
                statement.setString(3, window.sensorType);
                statement.setString(4, window.unit);
                statement.setObject(5, Instant.ofEpochMilli(window.startMillis).atOffset(ZoneOffset.UTC));
                statement.setObject(6, Instant.ofEpochMilli(window.endMillis).atOffset(ZoneOffset.UTC));
                statement.setLong(7, window.count);
                statement.setDouble(8, window.average);
                statement.setDouble(9, window.min);
                statement.setDouble(10, window.max);
                statement.executeUpdate();
            } catch (SQLException error) {
                throw new IOException("Could not write a telemetry window", error);
            }
        }

        @Override
        public void flush(boolean endOfInput) {
            // Each upsert is committed by JDBC before write returns.
        }

        @Override
        public void close() throws SQLException {
            try (connection; statement) {
                // Close the statement before the connection.
            }
        }
    }
}
