import asyncio, json, os, time, math, pathlib
from typing import Dict, List, Tuple, Optional

import numpy as np
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import start_http_server
from joblib import load as joblib_load

from river import linear_model, optim, preprocessing, metrics as rv_metrics
from river.drift import ADWIN

from src.common.logging import get_logger, new_trace_id
from src.common import metrics as m
from src.common.db import POOL
from src.common.retry import async_retry
from src.common.shutdown import install_shutdown_handler

SERVICE = "online_ml"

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
# models dir (baseline artifacts saved by trainer)
MODELS_DIR = os.getenv("TRAINER_MODELS_DIR", "/models")

logger = get_logger(SERVICE)

# -------- PG (DDL)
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
    return preprocessing.StandardScaler() | linear_model.LogisticRegression(
        optimizer=optim.SGD(0.05),
        l2=1e-4
    )

def proba_online(model, x):
    if model is None:
        # don’t spam logs; count and return 0.0
        m.records_processed.labels(service=SERVICE, status="warn").inc()
        return 0.0
    p = model.predict_proba_one(x)
    return float(p.get(1, 0.0))


def explain_lr(model, x: Dict[str, float], top_k: int = 5) -> List[Tuple[str, float]]:
    """
    Per-feature contributions for linear model inside the pipeline.
    """
    m_last = model[-1] if hasattr(model, "__getitem__") else model
    if not hasattr(m_last, "weights"):
        return []
    try:
        z = model[:-1].transform_one(x) if hasattr(model, "__getitem__") else x
    except Exception:
        z = x
    contribs: List[Tuple[str, float]] = []
    for k, val in z.items():
        w = float(m_last.weights.get(k, 0.0))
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
        m.current_threshold.labels(service=SERVICE).set(self.t)

    def current(self) -> float:
        return self.t

    def maybe_adjust(self, drift: bool = False):
        if drift:
            # be stricter after drift (reduce FPs)
            self.t = min(self.mx, self.t + self.hyst)
            m.current_threshold.labels(service=SERVICE).set(self.t)

def should_alert(score: float, thresh: float, last_alerted: Optional[float]) -> bool:
    """
    Apply hysteresis whenever there was a prior alert: require score >= thresh + HYST.
    (Matches unit test expectation.)
    """
    extra = HYST if last_alerted is not None else 0.0
    return score >= (thresh + extra)

# -------- Hot-reload support (baseline)
class BaselineState:
    def __init__(self):
        self.path: Optional[str] = None
        self.model = None
        self.features: List[str] = []

    def set(self, path: str, payload: dict):
        self.path = path
        self.model = payload.get("model")
        self.features = payload.get("features", [])

async def hot_reload_baseline(state: BaselineState, interval_s: float = 5.0):
    """
    Poll MODELS_DIR for a newer baseline_lr_*.joblib and hot-swap the baseline.
    """
    last_seen: Optional[str] = state.path
    while True:
        try:
            path = latest_baseline(MODELS_DIR)
            if path and path != last_seen:
                payload = load_baseline(path)
                if payload and payload.get("model") is not None:
                    state.set(path, payload)
                    last_seen = path
                    m.model_reload_counter.labels(service=SERVICE, result="success").inc()
                    logger.info(
                        "Hot-reloaded baseline",
                        extra={"extra_data": {"path": path, "n_features": len(state.features)}},
                    )
                else:
                    m.model_reload_counter.labels(service=SERVICE, result="failure").inc()
                    logger.info(
                        "Hot-reload failed: payload invalid",
                        extra={"extra_data": {"path": path}},
                    )
            else:
                # no change
                m.model_reload_counter.labels(service=SERVICE, result="noop").inc()
        except Exception as e:
            m.model_reload_counter.labels(service=SERVICE, result="failure").inc()
            logger.info("Hot-reload exception", extra={"extra_data": {"error": str(e)}})
        await asyncio.sleep(interval_s)

async def run():
    # start metrics
    start_http_server(PROM_PORT)
    trace_id = new_trace_id()
    logger.info("Starting online ML", extra={"trace_id": trace_id})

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

    # robust start with retry
    await async_retry(consumer.start, (Exception,), tries=5)
    await async_retry(producer.start, (Exception,), tries=5)

    # Online model + metrics
    online = build_online_model()
    auc = rv_metrics.ROCAUC()  # optional, needs labels present
    adwin = ADWIN(delta=0.002)

    # Baseline state (hot-reloadable)
    baseline = BaselineState()
    first_path = latest_baseline(MODELS_DIR)
    if first_path:
        payload = load_baseline(first_path)
        if payload and payload.get("model") is not None:
            baseline.set(first_path, payload)
            logger.info(
                "Loaded baseline at startup",
                extra={"extra_data": {"path": first_path, "n_features": len(baseline.features)}},
            )
        else:
            logger.info(
                "Baseline payload invalid at startup",
                extra={"extra_data": {"path": first_path}},
            )

    # ensure alerts table (via pool)
    with POOL.connection() as conn, conn.cursor() as cur:
        cur.execute(CREATE_ALERTS_SQL)

    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    stop_evt = install_shutdown_handler(loop, main_task)

    # launch hot-reload watcher
    reload_task = asyncio.create_task(hot_reload_baseline(baseline, interval_s=5.0))

    logger.info(
        "Consuming features and producing alerts",
        extra={"extra_data": {"features_topic": FEATURES_TOPIC, "alerts_topic": ALERTS_TOPIC}},
    )

    try:
        while not stop_evt.is_set():
            batch = await consumer.getmany(timeout_ms=1000, max_records=1000)
            total = sum(len(v) for v in batch.values())
            if total:
                m.queue_depth.labels(service=SERVICE).set(total)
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
                        if online is None:
                            logger.info("online model was None; reinitializing")
                            online = build_online_model()
                        p_online = proba_online(online, x)
                        m.model_confidence_hist.labels(service=SERVICE).observe(p_online)

                        # Score baseline (hot-reloaded) by aligning to feature list
                        p_base = None
                        if baseline.model is not None and baseline.features:
                            try:
                                vec = np.array([x.get(f, 0.0) for f in baseline.features], dtype=np.float32).reshape(1, -1)
                                if hasattr(baseline.model, "predict_proba"):
                                    p_base = float(baseline.model.predict_proba(vec)[:, 1][0])
                                else:
                                    p_base = float(baseline.model.predict(vec))  # fallback
                            except Exception:
                                p_base = None

                        # Drift monitor on score stream
                        if adwin.update(p_online):  # True when change detected
                            m.drift_events.labels(service=SERVICE, symbol=symbol).inc()
                            tc = ThresholdController()  # ensure gauge update on every change in case of resets
                            tc.maybe_adjust(drift=True)
                            # Reset online model (simple strategy)
                            online = build_online_model()
                            auc = rv_metrics.ROCAUC()

                        # Decide alert
                        thresh = ThresholdController().current()
                        la = (None)  # we can wire last_alert_time if needed; omitted here for brevity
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
                            # Postgres (via pool)
                            with POOL.connection() as conn, conn.cursor() as cur:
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
                            m.alerts_emitted.labels(service=SERVICE, symbol=symbol).inc()

                        # Online learning (if label present)
                        if "label" in d and d["label"]:
                            y = 1 if str(d["label"]).lower() in ("pump_suspect", "wash_suspect") else 0
                            auc = auc.update(y_true=y, y_pred=p_online)
                            online = online.learn_one(x, y)

                        m.records_processed.labels(service=SERVICE, status="ok").inc()
                        m.inference_latency.observe(time.perf_counter() - t0)
                    except Exception as e:
                        m.records_processed.labels(service=SERVICE, status="error").inc()
                        logger.info(
                            "online_ml error",
                            extra={"extra_data": {"error": str(e), "symbol": d.get("symbol") if isinstance(d, dict) else None}},
                        )
    except asyncio.CancelledError:
        logger.info("Shutdown signal received")
    finally:
        reload_task.cancel()
        try:
            await consumer.stop()
        except Exception:
            pass
        try:
            await producer.stop()
        except Exception:
            pass

if __name__ == "__main__":
    try:
        import uvloop
        uvloop.install()
    except Exception:
        pass
    asyncio.run(run())
