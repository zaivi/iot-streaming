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
