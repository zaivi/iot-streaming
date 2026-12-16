#!/bin/sh
set -eu

jobmanager=flink-jobmanager:8081
active_jobs=$(flink list -r -s -m "$jobmanager")
if printf '%s\n' "$active_jobs" | grep -Fq 'Factory Telemetry Windows'; then
    printf 'Factory Telemetry Windows is already submitted\n'
    exit 0
fi

exec flink run -d -m "$jobmanager" -p 2 /opt/flink/usrlib/telemetry-job.jar
