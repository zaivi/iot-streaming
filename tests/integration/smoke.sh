#!/bin/sh
set -eu

topics=$(docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list)
for topic in telemetry.raw equipment.status production.metrics equipment.config maintenance.events; do
    if ! printf '%s\n' "$topics" | grep -Fxq "$topic"; then
        printf 'Kafka is missing topic %s\n' "$topic" >&2
        exit 1
    fi
done
printf 'Kafka topics are available\n'

kafka_ui_topic=$(docker compose exec -T kafka-ui wget -qO- \
    http://127.0.0.1:8080/api/clusters/iot-local/topics/telemetry.raw)
if ! printf '%s\n' "$kafka_ui_topic" | grep -Eq '"name"[[:space:]]*:[[:space:]]*"telemetry[.]raw"'; then
    printf 'Kafka UI could not read the telemetry.raw topic\n' >&2
    exit 1
fi
printf 'Kafka UI can read the telemetry.raw topic\n'

overview=$(docker compose exec -T flink-taskmanager sh -ec '
    test -w /opt/flink/state/checkpoints
    test -w /opt/flink/state/savepoints
    curl --fail --silent --show-error http://flink-jobmanager:8081/overview
')
if ! printf '%s\n' "$overview" | grep -Eq '"slots-total"[[:space:]]*:[[:space:]]*[1-9]'; then
    printf 'Flink has no registered task slots\n' >&2
    exit 1
fi
printf 'Flink has registered task slots and writable state storage\n'

database_ready=$(docker compose exec -T timescaledb sh -ec '
    psql -XAt -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"
' <<'SQL'
SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')
    AND has_schema_privilege('grafana_reader', 'telemetry', 'USAGE')
    AND NOT has_schema_privilege('grafana_reader', 'telemetry', 'CREATE');
SQL
)
if [ "$database_ready" != t ]; then
    printf 'TimescaleDB extension or telemetry schema permissions are missing\n' >&2
    exit 1
fi
printf 'TimescaleDB extension and telemetry schema are ready\n'

clickhouse_ready=$(docker compose exec -T clickhouse sh -ec '
    clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"
' <<'SQL'
SELECT count() FROM system.tables WHERE database = 'iot'
AND name IN ('telemetry_kafka', 'telemetry_records', 'ingest_telemetry',
             'sensor_readings', 'rejected_readings');
SQL
)
if [ "$clickhouse_ready" != 5 ]; then
    printf 'ClickHouse telemetry schema is missing\n' >&2
    exit 1
fi
printf 'ClickHouse Kafka consumer and analytics views are ready\n'

monitoring_health=$(docker compose exec -T clickhouse-monitoring wget -qO- http://127.0.0.1:3000/api/healthz)
if ! printf '%s\n' "$monitoring_health" | grep -Eq '"ok"[[:space:]]*:[[:space:]]*true'; then
    printf 'ClickHouse Monitoring could not connect to ClickHouse\n' >&2
    exit 1
fi
printf 'ClickHouse Monitoring can connect to the lab database\n'

monitoring_permissions=$(docker compose exec -T clickhouse sh -ec '
    clickhouse-client --user monitoring_reader --password "$CLICKHOUSE_MONITORING_PASSWORD" --multiquery
' <<'SQL'
SELECT getSetting('readonly');
CHECK GRANT INSERT ON iot.telemetry_records;
CHECK GRANT SELECT ON iot.sensor_readings;
SQL
)
if [ "$monitoring_permissions" != "$(printf '1\n0\n0')" ]; then
    printf 'ClickHouse monitoring reader permissions are incorrect\n' >&2
    exit 1
fi

for chart in memory-usage query-count disk-size; do
    attempts=0
    until chart_data=$(docker compose exec -T clickhouse-monitoring wget -qO- \
        "http://127.0.0.1:3000/api/v1/charts/$chart?hostId=0&lastHours=1&timezone=UTC") &&
        printf '%s\n' "$chart_data" | grep -Eq '"success"[[:space:]]*:[[:space:]]*true'; do
        attempts=$((attempts + 1))
        if [ "$attempts" -ge 6 ]; then
            printf 'ClickHouse Monitoring chart %s could not query system tables\n' "$chart" >&2
            exit 1
        fi
        sleep 5
    done
done
printf 'ClickHouse Monitoring can query memory, query history, and disks\n'

datasource_status=$(docker compose exec -T grafana sh -ec '
    auth=$(printf "admin:%s" "$GF_SECURITY_ADMIN_PASSWORD" | base64 | tr -d "\n")
    wget -O- --header="Authorization: Basic $auth" \
        http://127.0.0.1:3000/api/datasources/uid/timescaledb/health
')
if ! printf '%s\n' "$datasource_status" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"OK"'; then
    printf 'Grafana could not connect to the provisioned TimescaleDB data source\n' >&2
    exit 1
fi
printf 'Grafana can query TimescaleDB\n'

reader_permissions=$(docker compose exec -T clickhouse sh -ec '
    clickhouse-client --user grafana_reader --password "$GRAFANA_CLICKHOUSE_PASSWORD" --multiquery
' <<'SQL'
SELECT getSetting('readonly');
CHECK GRANT INSERT ON iot.telemetry_records;
CHECK GRANT SELECT ON iot.telemetry_kafka;
SQL
)
if [ "$reader_permissions" != "$(printf '1\n0\n0')" ]; then
    printf 'ClickHouse Grafana reader permissions are incorrect\n' >&2
    exit 1
fi

clickhouse_datasource_status=$(docker compose exec -T grafana sh -ec '
    auth=$(printf "admin:%s" "$GF_SECURITY_ADMIN_PASSWORD" | base64 | tr -d "\n")
    wget -qO- --header="Authorization: Basic $auth" \
        http://127.0.0.1:3000/api/datasources/uid/clickhouse/health
')
if ! printf '%s\n' "$clickhouse_datasource_status" | grep -Eq '"status"[[:space:]]*:[[:space:]]*"OK"'; then
    printf 'Grafana could not connect to the provisioned ClickHouse data source\n' >&2
    exit 1
fi
printf 'Grafana can query ClickHouse with read-only access\n'
