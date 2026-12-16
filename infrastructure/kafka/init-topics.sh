#!/bin/sh
set -eu

for topic in telemetry.raw equipment.status production.metrics equipment.config maintenance.events; do
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 \
        --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
done
