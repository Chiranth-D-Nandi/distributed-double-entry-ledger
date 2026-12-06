.PHONY: up down build test chaos bench profile reproduce

up:
	docker compose up -d postgres redpanda redis prometheus grafana

up-full:
	docker compose --profile full up -d --build

down:
	docker compose --profile full down -v

build:
	./mvnw package -DskipTests

test:
	./mvnw test

chaos:
	python3 scripts/chaos_sigkill.py

bench:
	python3 scripts/run_benchmarks.py

profile:
	python3 scripts/profile_jfr.py

reproduce: up test chaos bench profile
