import os
from psycopg_pool import ConnectionPool

PG_DSN = "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "fraud"),
    p=os.getenv("POSTGRES_PASSWORD", "fraud"),
    h=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "fraud"),
)

# Low-ish pool size; these services are I/O bound
POOL = ConnectionPool(
    conninfo=PG_DSN,
    max_size=int(os.getenv("PG_POOL_MAX", "8")),
    min_size=int(os.getenv("PG_POOL_MIN", "1")),
    timeout=int(os.getenv("PG_POOL_TIMEOUT", "10")),   # wait for a free conn
)
