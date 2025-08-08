.PHONY: up down logs seed fmt test
up:
\tdocker compose up -d
down:
\tdocker compose down -v
logs:
\tdocker compose logs -f
seed:
\tdocker exec -it $$(docker compose ps -q redpanda) /bin/bash -lc "/usr/bin/rpk topic create trades.raw trades.labeled sec.events || true"
fmt:
\truff --fix . || true; black .
test:
\tpytest -q
