.PHONY: setup config up down logs smoke pipeline test-pipeline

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
