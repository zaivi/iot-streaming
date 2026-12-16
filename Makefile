.PHONY: setup config up down logs smoke

setup:
	sh scripts/setup-env.sh

config:
	docker compose config --quiet

up: setup
	docker compose up --detach --wait --wait-timeout 180

down:
	docker compose down

logs:
	docker compose logs --follow

smoke:
	sh tests/integration/smoke.sh
