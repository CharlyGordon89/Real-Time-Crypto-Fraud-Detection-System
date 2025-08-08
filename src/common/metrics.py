from prometheus_client import Counter, Histogram

INGEST_COUNTER = Counter("ingest_messages_total", "Ingested messages", ["service","status"])
INGEST_LATENCY = Histogram("ingest_latency_seconds", "Ingest latency", buckets=(.005,.01,.025,.05,.1,.25,.5,1,2))
