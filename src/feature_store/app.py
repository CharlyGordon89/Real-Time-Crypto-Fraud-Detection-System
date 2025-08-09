import asyncio, json, math, time, os
from dataclasses import dataclass
from typing import Deque, Dict, Optional
from collections import deque

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, Gauge, start_http_server
import psycopg

from src.common.config import settings
from src.common.logging import get_logger
from src.feature_store.features_graph import GraphFeatures
from src.feature_store.utils import ensure_schema

logger = get_logger("feature_store")

# ---- Metrics
FS_COUNTER = Counter("fs_records_total", "Feature records processed", ["status"])
FS_LAT = Histogram(
    "fs_calc_latency_seconds",
    "Feature calc latency",
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
)
FS_QUEUE = Gauge("fs_queue_depth", "Feature queue depth")

# ---- Base PG DDL (only create the table & mandatory columns).
# Remaining columns are auto-added by ensure_schema().
CREATE_SQL = """
CREATE TABLE IF NOT EXISTS trade_features (
  ts_ms BIGINT NOT NULL,
  symbol TEXT NOT NULL,
  price REAL NOT NULL,
  quantity REAL NOT NULL,
  PRIMARY KEY (ts_ms, symbol)
);
"""

def pg_conn():
    dsn = "postgresql://{u}:{p}@{h}:{port}/{db}".format(
        u=os.getenv("POSTGRES_USER", "fraud"),
        p=os.getenv("POSTGRES_PASSWORD", "fraud"),
        h=os.getenv("POSTGRES_HOST", "postgres"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        db=os.getenv("POSTGRES_DB", "fraud"),
    )
    return psycopg.connect(dsn, autocommit=True)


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

    # ---- Back-compat shim so tests can call fs.update(...)
    def update(self, symbol: str, trade: Trade) -> Dict[str, Optional[float]]:
        return self.update_temporal(symbol, trade)


async def run_feature_store():
    broker = settings.kafka_broker
    in_topic = os.getenv("FEATURES_INPUT_TOPIC", "trades.labeled")
    out_topic = os.getenv("FEATURES_OUTPUT_TOPIC", "features")

    # Prometheus
    start_http_server(int(os.getenv("FEATURES_PROM_PORT", "8001")))
    logger.info("Feature Store Prometheus on :%s", os.getenv("FEATURES_PROM_PORT", "8001"))

    consumer = AIOKafkaConsumer(
        in_topic,
        bootstrap_servers=broker,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
        auto_offset_reset="latest",
        group_id="feature_store_g1",
    )
    producer = AIOKafkaProducer(bootstrap_servers=broker, linger_ms=5)

    FS = FeatureStore()
    GF = GraphFeatures()

    await consumer.start()
    await producer.start()
    logger.info("feature_store consuming=%s -> producing=%s", in_topic, out_topic)

    # Ensure base table exists once
    with pg_conn() as conn, conn.cursor() as cur:
        cur.execute(CREATE_SQL)

    try:
        while True:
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
                        # ---- build base record
                        record: Dict[str, Optional[float]] = {
                            "ts_ms": trade.ts,
                            "symbol": d["symbol"],
                            "price": trade.price,
                            "quantity": trade.qty,
                        }

                        # carry forward synthetic label into table (TEXT)
                        record["label"] = (d.get("synthetic_label") or None)

                        # ---- temporal features
                        record.update(FS.update_temporal(d["symbol"], trade))
                        # ---- graph features
                        graph_feats = GF.update_and_features(
                            symbol=d["symbol"],
                            ts_ms=trade.ts,
                            price=trade.price,
                            qty=trade.qty,
                            is_buyer_maker=bool(d["is_buyer_maker"]),
                        )
                        record.update(graph_feats)

                        # ---- ensure schema & insert
                        with pg_conn() as conn, conn.cursor() as cur:
                            # dynamic (REAL) feature columns only
                            dyn = {
                                k: v
                                for k, v in record.items()
                                if k not in ("ts_ms", "symbol", "price", "quantity", "label")
                            }
                            # ensure label TEXT column exists separately
                            cur.execute('ALTER TABLE trade_features ADD COLUMN IF NOT EXISTS "label" TEXT;')
                            # ensure numeric feature columns exist
                            ensure_schema(cur, "trade_features", dyn)

                            # build dynamic INSERT for exactly these keys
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

                        # ---- publish to Kafka (compact)
                        await producer.send_and_wait(
                            out_topic, json.dumps(record, separators=(",", ":")).encode("utf-8")
                        )
                        FS_COUNTER.labels(status="ok").inc()
                        FS_LAT.observe(time.perf_counter() - t0)
                    except Exception as e:
                        logger.exception("feature calc error: %s", e)
                        FS_COUNTER.labels(status="error").inc()
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    try:
        import uvloop
        uvloop.install()
    except Exception:
        pass
    asyncio.run(run_feature_store())
