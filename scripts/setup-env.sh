#!/bin/sh
set -eu

if [ -e .env ]; then
    if ! grep -q '^FLINK_DB_PASSWORD=' .env; then
        flink_db_password=$(openssl rand -hex 24)
        printf '\nFLINK_DB_PASSWORD=%s\n' "$flink_db_password" >> .env
    fi
    exit 0
fi

postgres_password=$(openssl rand -hex 24)
grafana_db_password=$(openssl rand -hex 24)
grafana_admin_password=$(openssl rand -hex 24)
flink_db_password=$(openssl rand -hex 24)

umask 077
set -C
cat > .env <<EOF
POSTGRES_PASSWORD=$postgres_password
GRAFANA_DB_PASSWORD=$grafana_db_password
GRAFANA_ADMIN_PASSWORD=$grafana_admin_password
FLINK_DB_PASSWORD=$flink_db_password
EOF
