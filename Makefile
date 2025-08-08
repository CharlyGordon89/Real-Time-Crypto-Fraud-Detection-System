.PHONY: up down logs seed grafana-url fmt test

up:
\tdocker compose up -d

down:
\tdocker compose down -v

logs:
\tdocker compose logs -f

seed:
\t@cid=$$(docker compose ps -q redpanda); \\
\tdocker exec -it $$cid /bin/bash -lc "/usr/bin/rpk cluster info >/dev/null 2>&1 || (echo 'rpk not ready' && exit 1)"; \\
\tdocker exec -it $$cid /bin/bash -lc "/usr/bin/rpk topic create trades.raw trades.labeled sec.events || true"

grafana-url:
\t@echo \"Grafana → http://localhost:3000  (admin/admin or admin/$$GF_SECURITY_ADMIN_PASSWORD)\"

fmt:
\truff --fix . || true; black .

test:
\tpytest -q
