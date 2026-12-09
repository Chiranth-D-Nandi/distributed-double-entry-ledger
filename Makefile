.PHONY: up down clean build test chaos bench bench-k6 profile reproduce

up:
	docker compose up -d postgres redpanda redis prometheus grafana

up-full:
	docker compose --profile full up -d --build

down:
	docker compose --profile full down -v

clean:
	./mvnw clean

build:
	./mvnw package -DskipTests

test:
	./mvnw test

chaos:
	python3 scripts/chaos_sigkill.py

bench:
	python3 scripts/run_benchmarks.py

bench-k6:
	docker run --rm -i --network host -v "$(CURDIR)/benchmarks/k6:/scripts" grafana/k6 run /scripts/ledger_bench.js

profile:
	python3 scripts/profile_jfr.py

reproduce: up test chaos bench profile
