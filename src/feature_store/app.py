import asyncio, json, math, time, os
from dataclasses import dataclass
from typing import Deque, Dict, Optional
from collections import deque

import pandas as pd
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, Gauge, start_http_server

from src.common.config import settings
from src.common.logging import get_logger
from src.common.db import POOL
from src.common.retry import async_retry
from src.common.shutdown import install_shutdown_handler
from src.feature_store.features_graph import GraphFeatures
from src.feature_store.utils import ensure_schema
from src.common.drift import DriftDetector

logger = get_logger("feature_store")

# ---- Metrics
FS_COUNTER = Counter("fs_records_total", "Feature records processed", ["status"])
FS_LAT = Histogram(
    "fs_calc_latency_seconds",
    "Feature calc latency",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)
FS_QUEUE = Gauge("fs_queue_depth", "Feature queue depth")

# ---- Drift Metrics (5.2)
DRIFT_FEATURE_RATE = Gauge(
    "drift_feature_rate",
    "Rate of detected feature drift (0.0 - 1.0)",
    ["feature"]
)
DRIFT_LABEL_RATE = Gauge(
    "drift_label_rate",
    "Rate of detected label drift (0.0 - 1.0)"
)
DRIFT_FEATURE_COUNT = Counter(
    "drift_feature_detected_total",
    "Total number of feature drift detections",
    ["feature"]
)
DRIFT_LABEL_COUNT = Counter(
    "drift_label_detected_total",
    "Total number of label drift detections"
)

# ---- Drift Alerts (5.3)
DRIFT_ALERTS = Counter(
    "drift_alerts_total",
    "Total number of drift alerts emitted",
    ["kind", "feature"]
)
DRIFT_ALERTS_TOPIC = os.getenv("DRIFT_ALERTS_TOPIC", "drift.alerts")

# ---- Base PG DDL
CREATE_SQL = """
CREATE TABLE IF NOT EXISTS trade_features (
  ts_ms BIGINT NOT NULL,
  symbol TEXT NOT NULL,
  price REAL NOT NULL,
  quantity REAL NOT NULL,
  PRIMARY KEY (ts_ms, symbol)
);
"""

# ---- Drift events PG DDL (5.3)
CREATE_DRIFT_SQL = """
CREATE TABLE IF NOT EXISTS drift_events (
  ts_ms BIGINT NOT NULL,
  symbol TEXT,
  kind TEXT NOT NULL,   -- 'feature' | 'label'
  feature TEXT,         -- feature name if kind='feature'
  message TEXT NOT NULL,
  payload JSONB,
  PRIMARY KEY (ts_ms, kind, feature)
);
"""

@dataclass
class Trade:
    ts: int
    price: float
    qty: float
    is_buy: bool

class Rolling30s:
    """Minimal allocation rolling window for latency < 100ms."""
    def __init__(self, window_ms: int = 30_000):
        self.win = window_ms
        self.trades: Deque[Trade] = deque()
        # running sums for vwap & variance
        self.sum_pq = 0.0
        self.sum_q = 0.0
        self.n = 0
        self.sum_p = 0.0
        self.sum_p2 = 0.0
        self.buys = 0

    def add(self, t: Trade):
        self.trades.append(t)
        self.sum_pq += t.price * t.qty
        self.sum_q += t.qty
        self.n += 1
        self.sum_p += t.price
        self.sum_p2 += t.price * t.price
        if t.is_buy:
            self.buys += 1
        self._evict(t.ts)

    def _evict(self, now_ms: int):
        cutoff = now_ms - self.win
        while self.trades and self.trades[0].ts < cutoff:
            t = self.trades.popleft()
            self.sum_pq -= t.price * t.qty
            self.sum_q -= t.qty
            self.n -= 1
            self.sum_p -= t.price
            self.sum_p2 -= t.price * t.price
            if t.is_buy:
                self.buys -= 1

    def vwap(self) -> Optional[float]:
        if self.sum_q <= 0:
            return None
        return self.sum_pq / max(self.sum_q, 1e-12)

    def vol(self) -> Optional[float]:
        if self.n <= 1:
            return None
        mu = self.sum_p / self.n
        var = max((self.sum_p2 / self.n) - mu * mu, 0.0)
        return math.sqrt(var)

    def trade_count(self) -> int:
        return self.n

    def buy_ratio(self) -> Optional[float]:
        return None if self.n == 0 else self.buys / self.n

class FeatureStore:
    def __init__(self):
        self.by_symbol: Dict[str, Rolling30s] = {}

    def update_temporal(self, symbol: str, trade: Trade) -> Dict[str, Optional[float]]:
        r = self.by_symbol.get(symbol)
        if r is None:
            r = self.by_symbol[symbol] = Rolling30s()
        r.add(trade)
        vwap30 = r.vwap()
        vol30 = r.vol()
        trades30 = r.trade_count()
        buy_ratio = r.buy_ratio()
        feats = {
            "vwap_30s": vwap30,
            "vol_30s": vol30,
            "trades_30s": trades30,
            "buy_ratio_30s": buy_ratio,
        }
        feats["vwap_dev"] = None if vwap30 is None else (trade.price - vwap30) / vwap30
        return feats

    # Back-compat shim so tests can call fs.update(...)
    def update(self, symbol: str, trade: Trade) -> Dict[str, Optional[float]]:
        return self.update_temporal(symbol, trade)

async def run_feature_store():
    broker = settings.kafka_broker
    in_topic = os.getenv("FEATURES_INPUT_TOPIC", "trades.labeled")
    out_topic = os.getenv("FEATURES_OUTPUT_TOPIC", "features")

    # Prometheus
    start_http_server(int(os.getenv("FEATURES_PROM_PORT", "8001")))
    logger.info("Feature Store Prometheus on :%s", os.getenv("FEATURES_PROM_PORT", "8001"))

    # Kafka
    consumer = AIOKafkaConsumer(
        in_topic,
        bootstrap_servers=broker,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
        auto_offset_reset="latest",
        group_id="feature_store_g1",
    )
    producer = AIOKafkaProducer(bootstrap_servers=broker, linger_ms=5)

    # robust start
    await async_retry(consumer.start, (Exception,), tries=5)
    await async_retry(producer.start, (Exception,), tries=5)

    FS = FeatureStore()
    GF = GraphFeatures()
    drift_detector = DriftDetector(feature_threshold=0.2, label_threshold=0.1)

    # Ensure base + drift tables exist
    with POOL.connection() as conn, conn.cursor() as cur:
        cur.execute(CREATE_SQL)
        cur.execute(CREATE_DRIFT_SQL)

    # nested helper AFTER producer exists
    async def emit_drift(kind: str, feature: Optional[str], message: str,
                         symbol: Optional[str], ctx: dict):
        ts_ms = int(time.time() * 1000)
        alert = {
            "ts_ms": ts_ms,
            "kind": kind,         # 'feature' | 'label'
            "feature": feature,   # None for label drift
            "symbol": symbol,
            "message": message,
            "context": ctx,
        }
        # Kafka
        await producer.send_and_wait(
            DRIFT_ALERTS_TOPIC, json.dumps(alert, separators=(",", ":")).encode("utf-8")
        )
        # Postgres
        with POOL.connection() as conn, conn.cursor() as cur:
            cur.execute(
                "INSERT INTO drift_events (ts_ms, symbol, kind, feature, message, payload) "
                "VALUES (%s,%s,%s,%s,%s,%s::jsonb) "
                "ON CONFLICT (ts_ms, kind, feature) DO NOTHING;",
                (ts_ms, symbol, kind, feature, message, json.dumps(ctx))
            )

    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    stop_evt = install_shutdown_handler(loop, main_task)

    logger.info("feature_store consuming=%s -> producing=%s", in_topic, out_topic)

    try:
        while not stop_evt.is_set():
            batch = await consumer.getmany(timeout_ms=1000, max_records=1000)
            total_msgs = sum(len(m) for m in batch.values())
            if total_msgs:
                FS_QUEUE.set(total_msgs)
            for tp, msgs in batch.items():
                for msg in msgs:
                    t0 = time.perf_counter()
                    try:
                        d = msg.value
                        trade = Trade(
                            ts=int(d["ts_ms"]),
                            price=float(d["price"]),
                            qty=float(d.get("quantity") or d.get("qty") or 0.0),
                            is_buy=not bool(d["is_buyer_maker"]),  # maker=false => buyer is taker
                        )
                        # ---- base record
                        record: Dict[str, Optional[float]] = {
                            "ts_ms": trade.ts,
                            "symbol": d["symbol"],
                            "price": trade.price,
                            "quantity": trade.qty,
                        }
                        record["label"] = (d.get("synthetic_label") or None)

                        # ---- temporal + graph features
                        record.update(FS.update_temporal(d["symbol"], trade))
                        graph_feats = GF.update_and_features(
                            symbol=d["symbol"],
                            ts_ms=trade.ts,
                            price=trade.price,
                            qty=trade.qty,
                            is_buyer_maker=bool(d["is_buyer_maker"]),
                        )
                        record.update(graph_feats)

                        # =====================================================
                        # ---- Drift detection (wired with alerts; 5.3)
                        # =====================================================
                        if not drift_detector.feature_baselines:
                            drift_detector.set_feature_baseline("price", pd.Series([trade.price]))
                            drift_detector.set_feature_baseline("quantity", pd.Series([trade.qty]))
                            if record.get("label") is not None:
                                drift_detector.set_label_baseline(pd.Series([record["label"]]))
                        else:
                            # FEATURES
                            for feat_name, feat_value in [("price", trade.price), ("quantity", trade.qty)]:
                                drift_msg = drift_detector.detect_feature_drift(feat_name, pd.Series([feat_value]))
                                if drift_msg:
                                    logger.warning(drift_msg)
                                    DRIFT_FEATURE_COUNT.labels(feature=feat_name).inc()
                                    DRIFT_FEATURE_RATE.labels(feature=feat_name).set(1.0)
                                    DRIFT_ALERTS.labels(kind="feature", feature=feat_name).inc()
                                    # emit alert (include simple context you have at hand)
                                    await emit_drift(
                                        kind="feature",
                                        feature=feat_name,
                                        message=drift_msg,
                                        symbol=record.get("symbol"),
                                        ctx={
                                            "value": float(feat_value),
                                            "ts_ms": record["ts_ms"],
                                        },
                                    )
                                else:
                                    DRIFT_FEATURE_RATE.labels(feature=feat_name).set(0.0)

                            # LABELS
                            if record.get("label") is not None:
                                label_msg = drift_detector.detect_label_drift(pd.Series([record["label"]]))
                                if label_msg:
                                    logger.warning(label_msg)
                                    DRIFT_LABEL_COUNT.inc()
                                    DRIFT_LABEL_RATE.set(1.0)
                                    DRIFT_ALERTS.labels(kind="label", feature="__label__").inc()
                                    await emit_drift(
                                        kind="label",
                                        feature=None,
                                        message=label_msg,
                                        symbol=record.get("symbol"),
                                        ctx={
                                            "label": record.get("label"),
                                            "ts_ms": record["ts_ms"],
                                        },
                                    )
                                else:
                                    DRIFT_LABEL_RATE.set(0.0)
                        # =====================================================

                        # ---- ensure schema & insert (via pool)
                        with POOL.connection() as conn, conn.cursor() as cur:
                            dyn = {
                                k: v
                                for k, v in record.items()
                                if k not in ("ts_ms", "symbol", "price", "quantity", "label")
                            }
                            # ensure label TEXT column exists
                            cur.execute('ALTER TABLE trade_features ADD COLUMN IF NOT EXISTS "label" TEXT;')
                            # ensure numeric feature columns exist
                            ensure_schema(cur, "trade_features", dyn)

                            # dynamic INSERT
                            cols = ["ts_ms", "symbol", "price", "quantity", *sorted(dyn.keys())]
                            if record.get("label") is not None:
                                cols.append("label")

                            placeholders = ", ".join(["%s"] * len(cols))
                            col_list = ", ".join([f'"{c}"' for c in cols])
                            sql = (
                                f'INSERT INTO trade_features ({col_list}) '
                                f'VALUES ({placeholders}) '
                                f'ON CONFLICT (ts_ms, symbol) DO NOTHING;'
                            )
                            vals = [record[c] for c in cols]
                            cur.execute(sql, vals)

                        # ---- publish to Kafka
                        await producer.send_and_wait(
                            out_topic, json.dumps(record, separators=(",", ":")).encode("utf-8")
                        )
                        FS_COUNTER.labels(status="ok").inc()
                        FS_LAT.observe(time.perf_counter() - t0)
                    except Exception as e:
                        logger.exception("feature calc error: %s", e)
                        FS_COUNTER.labels(status="error").inc()
    except asyncio.CancelledError:
        logger.info("Shutdown signal received")
    finally:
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
    asyncio.run(run_feature_store())
