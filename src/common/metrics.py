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


ab_decisions = Counter(
    "ab_decisions_total",
    "A/B decision outcome per record",
    ["service", "route"],  # route in {"online","baseline","both","none"}
)

ab_tp = Counter("ab_tp_total", "True positives by model", ["service", "model"])       # model in {"online","baseline"}
ab_fp = Counter("ab_fp_total", "False positives by model", ["service", "model"])
ab_fn = Counter("ab_fn_total", "False negatives by model", ["service", "model"])

ab_auc = Gauge("ab_auc", "Streaming ROC AUC by model", ["service", "model"])



# === Core Metrics ===
records_processed = Counter(
    "records_total",
    "Number of records processed",
    ["service", "status"]
)

alerts_emitted = Counter(
    "alerts_total",
    "Number of alerts emitted",
    ["service", "symbol"]
)

inference_latency = Histogram(
    "inference_latency_seconds",
    "Latency for inference calls",
    buckets=(.001, .003, .006, .01, .025, .05, .1, .25, .5, 1)
)

queue_depth = Gauge(
    "queue_depth",
    "Current number of messages waiting for processing",
    ["service"]
)

# === Model Behaviour ===
model_confidence_hist = Histogram(
    "model_confidence",
    "Distribution of model confidence scores",
    buckets=[i/20 for i in range(21)],  # 0.0, 0.05, ..., 1.0
    labelnames=["service"]
)

schema_change_counter = Counter(
    "schema_changes_total",
    "Number of detected feature schema changes",
    ["service"]
)

drift_events = Counter(
    "drift_events_total",
    "Number of detected concept drift events",
    ["service", "symbol"]
)

current_threshold = Gauge(
    "current_threshold",
    "Current decision threshold for alerts",
    ["service"]
)

model_reload_counter = Counter(
    "model_reloads_total",
    "Number of times a model was reloaded from disk",
    ["service", "result"]  # result = "success" | "failure" | "noop"
)
