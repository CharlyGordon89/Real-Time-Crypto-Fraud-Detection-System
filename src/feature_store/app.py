import asyncio, json, math, time, os
from dataclasses import dataclass
from typing import Deque, Dict, Optional, Tuple
from collections import deque

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from prometheus_client import Counter, Histogram, Gauge, start_http_server
import psycopg

from src.common.config import settings
from src.common.logging import get_logger

from src.feature_store.features_graph import GraphFeatures

logger = get_logger("feature_store")

# ---- Metrics
FS_COUNTER = Counter("fs_records_total", "Feature records processed", ["status"])
FS_LAT = Histogram("fs_calc_latency_seconds", "Feature calc latency", buckets=(.001,.005,.01,.025,.05,.1,.25,.5,1))
FS_QUEUE = Gauge("fs_queue_depth", "Feature queue depth")

# ---- PG DDL

CREATE_SQL = """
CREATE TABLE IF NOT EXISTS trade_features (
  ts_ms BIGINT NOT NULL,
  symbol TEXT NOT NULL,
  price REAL NOT NULL,
  quantity REAL NOT NULL,
  vwap_30s REAL,
  vwap_dev REAL,
  vol_30s REAL,
  trades_30s INT,
  buy_ratio_30s REAL,
  deg_cent_maker_60s REAL,
  deg_cent_taker_60s REAL,
  edge_count_60s REAL,
  repeat_pair_10s REAL,
  PRIMARY KEY (ts_ms, symbol)
);
"""

INSERT_SQL = """
INSERT INTO trade_features
(ts_ms,symbol,price,quantity,vwap_30s,vwap_dev,vol_30s,trades_30s,buy_ratio_30s,
 deg_cent_maker_60s,deg_cent_taker_60s,edge_count_60s,repeat_pair_10s)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
ON CONFLICT (ts_ms, symbol) DO NOTHING;
"""


def pg_conn():
    dsn = "postgresql://{u}:{p}@{h}:{port}/{db}".format(
        u=os.getenv("POSTGRES_USER","fraud"),
        p=os.getenv("POSTGRES_PASSWORD","fraud"),
        h=os.getenv("POSTGRES_HOST","postgres"),
        port=os.getenv("POSTGRES_PORT","5432"),
        db=os.getenv("POSTGRES_DB","fraud"),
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
        if t.is_buy: self.buys += 1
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
            if t.is_buy: self.buys -= 1

    def vwap(self) -> Optional[float]:
        if self.sum_q <= 0: return None
        return self.sum_pq / max(self.sum_q, 1e-12)

    def vol(self) -> Optional[float]:
        if self.n <= 1: return None
        mu = self.sum_p / self.n
        var = max((self.sum_p2 / self.n) - mu*mu, 0.0)
        return math.sqrt(var)

    def trade_count(self) -> int:
        return self.n

    def buy_ratio(self) -> Optional[float]:
        return None if self.n == 0 else self.buys / self.n

class FeatureStore:
    def __init__(self):
        self.by_symbol: Dict[str, Rolling30s] = {}

    def update(self, symbol: str, trade: Trade) -> Dict[str, Optional[float]]:
        r = self.by_symbol.get(symbol)
        if r is None:
            r = self.by_symbol[symbol] = Rolling30s()
        r.add(trade)
        vwap30 = r.vwap()
        vol30 = r.vol()
        trades30 = r.trade_count()
        buy_ratio = r.buy_ratio()
        out = {
            "vwap_30s": vwap30,
            "vol_30s": vol30,
            "trades_30s": trades30,
            "buy_ratio_30s": buy_ratio,
        }
        # if we have VWAP, compute deviation
        out["vwap_dev"] = None if vwap30 is None else (trade.price - vwap30) / vwap30
        return out

async def run_feature_store():
    broker = settings.kafka_broker
    in_topic = os.getenv("FEATURES_INPUT_TOPIC", "trades.labeled")
    out_topic = os.getenv("FEATURES_OUTPUT_TOPIC", "features")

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

    # ensure table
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
                            is_buy=not bool(d["is_buyer_maker"]),  # maker=false => buyer is taker (buy)
                        )
                        feats = FS.update(d["symbol"], trade)
                        record = {
                            "ts_ms": trade.ts,
                            "symbol": d["symbol"],
                            "price": trade.price,
                            "quantity": trade.qty,
                            **feats,
                        }

                        graph_feats = GF.update_and_features(
                            symbol=d["symbol"],
                            ts_ms=trade.ts,
                            price=trade.price,
                            qty=trade.qty,
                            is_buyer_maker=bool(d["is_buyer_maker"]),
                            )
                        record.update(graph_feats)


                        # write to PG
                        with pg_conn() as conn, conn.cursor() as cur:
                            
                            cur.execute(INSERT_SQL, (
                                record["ts_ms"], record["symbol"], record["price"], record["quantity"],
                                record["vwap_30s"], record["vwap_dev"], record["vol_30s"],
                                record["trades_30s"], record["buy_ratio_30s"],
                                record.get("deg_cent_maker_60s"), record.get("deg_cent_taker_60s"),
                                record.get("edge_count_60s"), record.get("repeat_pair_10s"),
                                ))


                        # publish compact to Kafka
                        await producer.send_and_wait(out_topic, json.dumps(record, separators=(",", ":")).encode("utf-8"))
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
        import uvloop; uvloop.install()
    except Exception:
        pass
    asyncio.run(run_feature_store())
