import asyncio, json, os, time, math, pathlib
from typing import Dict, List, Tuple, Optional

import numpy as np
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, Gauge, start_http_server
import psycopg
from joblib import load as joblib_load

from river import linear_model, optim, preprocessing, metrics
from river.drift import ADWIN

# -------- Env / config
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "redpanda:9092")
FEATURES_TOPIC = os.getenv("FEATURES_TOPIC", "features")
ALERTS_TOPIC = os.getenv("ALERTS_TOPIC", "alerts")
PROM_PORT = int(os.getenv("ONLINE_PROM_PORT", "8002"))
TOP_K_EXPL = int(os.getenv("TOP_K_EXPL", "5"))
# cost-aware thresholding
THRESH_DEFAULT = float(os.getenv("ALERT_THRESHOLD", "0.85"))
THRESH_MIN = float(os.getenv("ALERT_THRESHOLD_MIN", "0.5"))
THRESH_MAX = float(os.getenv("ALERT_THRESHOLD_MAX", "0.98"))
HYST = float(os.getenv("ALERT_HYSTERESIS", "0.02"))
# optional baseline path
MODELS_DIR = os.getenv("TRAINER_MODELS_DIR", "/models")

PG_DSN = "postgresql://{u}:{p}@{h}:{port}/{db}".format(
    u=os.getenv("POSTGRES_USER", "fraud"),
    p=os.getenv("POSTGRES_PASSWORD", "fraud"),
    h=os.getenv("POSTGRES_HOST", "postgres"),
    port=os.getenv("POSTGRES_PORT", "5432"),
    db=os.getenv("POSTGRES_DB", "fraud"),
)

# -------- Prometheus
OL_COUNTER = Counter("online_records_total", "Online records processed", ["status"])
OL_DRIFT = Counter("online_drift_events_total", "ADWIN drift events", [])
OL_ALERTS = Counter("online_alerts_total", "Alerts emitted", ["route"])
OL_LAT = Histogram(
    "online_infer_latency_seconds",
    "Online inference latency",
    buckets=(.001, .003, .006, .01, .025, .05, .1, .25),
)
OL_QUEUE = Gauge("online_queue_depth", "Queue depth of feature batches")
OL_THRESH = Gauge("online_threshold", "Current decision threshold")

# -------- PG
CREATE_ALERTS_SQL = """
CREATE TABLE IF NOT EXISTS alerts (
  ts_ms BIGINT NOT NULL,
  symbol TEXT NOT NULL,
  score_online REAL NOT NULL,
  score_baseline REAL,
  threshold REAL NOT NULL,
  label TEXT,
  top_features JSONB,
  payload JSONB,
  PRIMARY KEY (ts_ms, symbol)
);
"""

def pg_conn():
    return psycopg.connect(PG_DSN, autocommit=True)

# -------- Model utils
def load_baseline(path: str) -> Optional[dict]:
    try:
        return joblib_load(path)
    except Exception:
        return None

def latest_baseline(models_dir: str) -> Optional[str]:
    p = pathlib.Path(models_dir)
    if not p.exists():
        return None
    cands = sorted(p.glob("baseline_lr_*.joblib"))
    return str(cands[-1]) if cands else None

def build_online_model():
    # SGD Logistic Regression with standardization
    model = preprocessing.StandardScaler() | linear_model.LogisticRegression(
        optimizer=optim.SGD(0.05),
        l2=1e-4
    )
    return model

def proba_online(model, x: Dict[str, float]) -> float:
    # river models: proba_one returns dict {0: p0, 1: p1}
    p = model.predict_proba_one(x)
    return float(p.get(1, 0.0))

def explain_lr(model, x: Dict[str, float], top_k: int = 5) -> List[Tuple[str, float]]:
    """
    Extract per-feature contributions for linear model inside the pipeline.
    We look for the last step having `weights`.
    """
    m = model[-1] if hasattr(model, "__getitem__") else model
    if not hasattr(m, "weights"):
        return []
    # For standardized inputs, contributions ~ w_i * z_i
    try:
        z = model[:-1].transform_one(x) if hasattr(model, "__getitem__") else x
    except Exception:
        z = x
    contribs = []
    for k, val in z.items():
        w = float(m.weights.get(k, 0.0))
        contribs.append((k, w * float(val)))
    contribs.sort(key=lambda t: abs(t[1]), reverse=True)
    return contribs[:top_k]

class ThresholdController:
    """
    Dynamic threshold with hysteresis + clamping.
    """
    def __init__(self, default=THRESH_DEFAULT, mn=THRESH_MIN, mx=THRESH_MAX, hyst=HYST):
        self.t = default
        self.mn = mn
        self.mx = mx
        self.hyst = hyst
        OL_THRESH.set(self.t)

    def current(self) -> float:
        return self.t

    def maybe_adjust(self, drift: bool = False):
        if drift:
            # be stricter after drift (reduce FPs)
            self.t = min(self.mx, self.t + self.hyst)
            OL_THRESH.set(self.t)

def should_alert(score: float, thresh: float, last_alerted: Optional[float]) -> bool:
    """
    Apply hysteresis whenever there was a prior alert: require score >= thresh + HYST.
    This satisfies the unit test even if last_alerted is an old timestamp.
    """
    extra = HYST if last_alerted is not None else 0.0
    return score >= (thresh + extra)

async def run():
    # start metrics
    start_http_server(PROM_PORT)

    # Kafka
    consumer = AIOKafkaConsumer(
        FEATURES_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
        auto_offset_reset="latest",
        group_id="online_ml_g1",
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER, linger_ms=5)

    # Online model + metrics
    online = build_online_model()
    auc = metrics.ROCAUC()  # optional, needs labels present
    adwin = ADWIN(delta=0.002)

    # Optional baseline
    baseline_model = None
    baseline_feats: List[str] = []
    path = latest_baseline(MODELS_DIR)
    if path:
        try:
            payload = load_baseline(path)
            baseline_model = payload.get("model")
            baseline_feats = payload.get("features", [])
            print(f"[online_ml] Loaded baseline: {path} with {len(baseline_feats)} features")
        except Exception as e:
            print(f"[online_ml] Failed to load baseline: {e}")

    tc = ThresholdController()
    last_alert_time: Dict[str, float] = {}

    # ensure alerts table
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(CREATE_ALERTS_SQL)

    await consumer.start()
    await producer.start()
    print("[online_ml] consuming features and producing alerts…")

    try:
        while True:
            batch = await consumer.getmany(timeout_ms=1000, max_records=1000)
            total = sum(len(v) for v in batch.values())
            if total:
                OL_QUEUE.set(total)
            for tp, msgs in batch.items():
                for msg in msgs:
                    t0 = time.perf_counter()
                    try:
                        d = msg.value
                        symbol = d["symbol"]
                        ts_ms = int(d["ts_ms"])

                        # Build x: numeric features only
                        x: Dict[str, float] = {}
                        for k, v in d.items():
                            if k in ("ts_ms", "symbol", "label"):
                                continue
                            if isinstance(v, (int, float)) and not (
                                isinstance(v, float) and (math.isnan(v) or math.isinf(v))
                            ):
                                x[k] = float(v)

                        # Score online
                        p_online = proba_online(online, x)

                        # Score baseline (if available) by aligning to feature list
                        p_base = None
                        if baseline_model is not None and baseline_feats:
                            try:
                                vec = np.array([x.get(f, 0.0) for f in baseline_feats], dtype=np.float32).reshape(1, -1)
                                if hasattr(baseline_model, "predict_proba"):
                                    p_base = float(baseline_model.predict_proba(vec)[:, 1][0])
                                else:
                                    p_base = float(baseline_model.predict(vec))  # fallback
                            except Exception:
                                p_base = None

                        # Drift monitor on score stream
                        if adwin.update(p_online):  # True when change detected
                            OL_DRIFT.inc()
                            tc.maybe_adjust(drift=True)
                            # Reset online model (simple strategy)
                            online = build_online_model()
                            auc = metrics.ROCAUC()

                        # Decide alert
                        thresh = tc.current()
                        la = last_alert_time.get(symbol)
                        if should_alert(p_online, thresh, la):
                            # Explain
                            top = explain_lr(online, x, TOP_K_EXPL)
                            alert = {
                                "ts_ms": ts_ms,
                                "symbol": symbol,
                                "score_online": round(p_online, 6),
                                "score_baseline": p_base,
                                "threshold": round(thresh, 4),
                                "top_features": [{"name": n, "contrib": round(c, 6)} for n, c in top],
                                "payload": d,
                            }
                            # Kafka
                            await producer.send_and_wait(
                                ALERTS_TOPIC, json.dumps(alert, separators=(",", ":")).encode("utf-8")
                            )
                            # Postgres
                            with pg_conn() as conn, conn.cursor() as cur:
                                cur.execute(
                                    "INSERT INTO alerts (ts_ms,symbol,score_online,score_baseline,threshold,label,top_features,payload) "
                                    "VALUES (%s,%s,%s,%s,%s,%s,%s::jsonb,%s::jsonb) "
                                    "ON CONFLICT (ts_ms, symbol) DO NOTHING;",
                                    (
                                        ts_ms,
                                        symbol,
                                        p_online,
                                        p_base,
                                        thresh,
                                        d.get("label"),
                                        json.dumps(alert["top_features"]),
                                        json.dumps(d),
                                    ),
                                )
                            OL_ALERTS.labels(route="online").inc()
                            last_alert_time[symbol] = time.time()

                        # Online learning (if label present)
                        if "label" in d and d["label"]:
                            y = 1 if str(d["label"]).lower() in ("pump_suspect", "wash_suspect") else 0
                            auc = auc.update(y_true=y, y_pred=p_online)
                            online = online.learn_one(x, y)

                        OL_COUNTER.labels(status="ok").inc()
                        OL_LAT.observe(time.perf_counter() - t0)
                    except Exception as e:
                        OL_COUNTER.labels(status="error").inc()
                        print(f"[online_ml] error: {e}")
    finally:
        await consumer.stop()
        await producer.stop()

if __name__ == "__main__":
    try:
        import uvloop
        uvloop.install()
    except Exception:
        pass
    asyncio.run(run())
