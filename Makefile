.PHONY: up down logs seed grafana-url fmt test train-snapshot

up:
	docker compose up -d

down:
	docker compose down -v

logs:
	docker compose logs -f

seed:
	@cid=$$(docker compose ps -q redpanda); \
	docker exec -it $$cid /bin/bash -lc "/usr/bin/rpk cluster info >/dev/null 2>&1 || (echo 'rpk not ready' && exit 1)"; \
	docker exec -it $$cid /bin/bash -lc "/usr/bin/rpk topic create trades.raw trades.labeled sec.events || true"

grafana-url:
	@echo "Grafana → http://localhost:3000  (admin/admin or admin/$$GF_SECURITY_ADMIN_PASSWORD)"

fmt:
	ruff --fix . || true; black .

test:
	pytest -q

train-snapshot:
	docker compose build trainer
	docker compose run --rm trainer