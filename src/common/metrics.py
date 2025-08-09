from prometheus_client import Counter, Histogram, Gauge

INGEST_COUNTER = Counter(
    "ingest_messages_total", "Ingested messages", ["service", "status"]
)
INGEST_LATENCY = Histogram(
    "ingest_latency_seconds", "Ingest latency",
    buckets=(.005,.01,.025,.05,.1,.25,.5,1,2)
)
DROPPED_COUNTER = Counter(
    "ingest_dropped_total", "Dropped messages due to backpressure", ["service", "reason"]
)
QUEUE_GAUGE = Gauge(
    "ingest_queue_depth", "Current ingestion queue depth", ["service"]
)
