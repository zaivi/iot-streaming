.PHONY: setup config up down logs smoke pipeline test-pipeline analytics

setup:
	sh scripts/setup-env.sh

config:
	docker compose config --quiet

up: setup
	docker compose up --detach --wait --wait-timeout 180

down:
	docker compose --profile pipeline down

logs:
	docker compose --profile pipeline logs --follow

smoke:
	sh tests/integration/smoke.sh

pipeline: setup
	docker compose --profile pipeline up --build --detach --wait --wait-timeout 180

test-pipeline:
	python3 tests/integration/pipeline.py

analytics:
	docker compose exec -T clickhouse sh -ec 'exec clickhouse-client --user "$$CLICKHOUSE_USER" --password "$$CLICKHOUSE_PASSWORD" --multiquery --format PrettyCompact' < serving/analytics/telemetry.sql
