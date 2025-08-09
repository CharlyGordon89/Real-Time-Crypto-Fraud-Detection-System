.PHONY: up down logs seed grafana-url fmt test train-snapshot \
        chaos-init chaos-kafka-latency chaos-kafka-clear chaos-pg-latency \
        chaos-pg-clear chaos-rp-restart chaos-pg-restart

# Core commands
up:
	docker compose up -d --wait

down:
	docker compose down -v

logs:
	docker compose logs -f

seed:
	@cid=$$(docker compose ps -q redpanda); \
	until docker exec $$cid /usr/bin/rpk cluster info >/dev/null 2>&1; do \
		echo "Waiting for Redpanda..."; \
		sleep 2; \
	done; \
	docker exec $$cid /usr/bin/rpk topic create trades.raw trades.labeled sec.events --if-not-exists

grafana-url:
	@echo "Grafana → http://localhost:3000 (admin/admin or admin/$$GF_SECURITY_ADMIN_PASSWORD)"

# Development
fmt:
	ruff --fix . && black .

test:
	pytest -v

train-snapshot:
	docker compose build trainer
	docker compose run --rm trainer

# Chaos testing
chaos-init:
	@docker compose up -d toxiproxy
	@sleep 2
	@./scripts/chaos/init_proxies.sh

chaos-kafka-latency:
	@./scripts/chaos/latency_kafka.sh 250 100

chaos-kafka-clear:
	@./scripts/chaos/clear_kafka.sh

chaos-pg-latency:
	@./scripts/chaos/latency_pg.sh 200 50

chaos-pg-clear:
	@./scripts/chaos/clear_pg.sh

chaos-rp-restart:
	@docker compose restart redpanda

chaos-pg-restart:
	@docker compose restart postgres