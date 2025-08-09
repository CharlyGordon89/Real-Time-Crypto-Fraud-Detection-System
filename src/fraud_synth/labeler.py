import asyncio
import json
import time
from collections import deque, defaultdict
from typing import Deque, Dict, Tuple

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer

from src.common.config import settings
from src.common.logging import get_logger
from src.common.models import TradeEvent
from src.common.metrics import INGEST_COUNTER

logger = get_logger("fraud_synth")

# Rule parameters (heuristics, tuned later via A/B)
WINDOW_SECS = 5
PUMP_PCT = 0.008     # 0.8% jump/drop within window
VOL_MULT = 3.0       # 3x window median-ish volume
WASH_WINDOW = 1.5    # rapid flip window
WASH_MIN_FLIPS = 6   # # trades with alternating maker side
SMALL_QTY_QTL = 0.3  # small qty threshold as quantile ~30%

class RollingWindow:
    def __init__(self, secs: float):
        self.secs = secs
        self.items: Deque[Tuple[float, float, bool]] = deque()
        # (ts, price, is_buyer_maker)  qty stored separately in volumes
        self.volumes: Deque[Tuple[float, float]] = deque()  # (ts, qty)

    def add(self, ts: float, price: float, qty: float, is_buyer_maker: bool):
        self.items.append((ts, price, is_buyer_maker))
        self.volumes.append((ts, qty))
        self._evict(ts)

    
    def _evict(self, now_ts: float):
        # now_ts is in milliseconds; window size is in seconds
        cutoff = now_ts - self.secs * 1000.0
        while self.items and self.items[0][0] < cutoff:
            self.items.popleft()
        while self.volumes and self.volumes[0][0] < cutoff:
            self.volumes.popleft()


    def price_span(self) -> Tuple[float, float]:
        if not self.items: return (0.0, 0.0)
        prices = [p for (_, p, _) in self.items]
        return (min(prices), max(prices))

    def median_vol(self) -> float:
        if not self.volumes: return 0.0
        vs = sorted([q for (_, q) in self.volumes])
        n = len(vs)
        return vs[n//2] if n % 2 else 0.5*(vs[n//2-1] + vs[n//2])

    def small_qty_thresh(self) -> float:
        if not self.volumes: return 0.0
        vs = sorted([q for (_, q) in self.volumes])
        idx = max(0, int(len(vs) * SMALL_QTY_QTL) - 1)
        return vs[idx] if vs else 0.0

    def flip_count(self) -> int:
        # count rapid maker flips in last WASH_WINDOW
        cutoff = (self.items[-1][0] if self.items else time.time()*1000) - WASH_WINDOW*1000
        recent = [m for (t, _, m) in self.items if t >= cutoff]
        flips = 0
        for i in range(1, len(recent)):
            if recent[i] != recent[i-1]:
                flips += 1
        return flips


async def run_labeler():
    broker = settings.kafka_broker
    in_topic = settings.kafka_topic_raw
    out_topic = "trades.labeled"

    consumer = AIOKafkaConsumer(
        in_topic,
        bootstrap_servers=broker,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        enable_auto_commit=True,
        auto_offset_reset="latest",
        group_id="fraud_synth_g1",
    )
    producer = AIOKafkaProducer(bootstrap_servers=broker, linger_ms=5)

    await consumer.start()
    await producer.start()
    logger.info("fraud_synth consuming=%s → producing=%s", in_topic, out_topic)

    try:
        windows: Dict[str, RollingWindow] = defaultdict(lambda: RollingWindow(WINDOW_SECS))
        while True:
            results = await consumer.getmany(timeout_ms=1000, max_records=1000)
            for tp, msgs in results.items():
                for msg in msgs:
                    try:
                        data = msg.value
                        ev = TradeEvent(**{
                            "symbol": data["symbol"],
                            "price": float(data["price"]),
                            "quantity": float(data.get("quantity") or data.get("qty") or 0.0),
                            "ts_ms": int(data["ts_ms"]),
                            "is_buyer_maker": bool(data["is_buyer_maker"]),
                            "source": data.get("source", "binance"),
                        })
                        w = windows[ev.symbol]
                        w.add(ev.ts_ms, ev.price, ev.quantity, ev.is_buyer_maker)

                        label = None
                        # Rule 1: pump/dump suspect (price jump within window AND high volume)
                        lo, hi = w.price_span()
                        if lo > 0 and (hi - lo) / lo >= PUMP_PCT:
                            if ev.quantity >= max(w.median_vol() * VOL_MULT, 1e-12):
                                label = "pump_suspect"

                        # Rule 2: wash/spoof-ish rapid alternating sides with small sizes
                        if not label:
                            flips = w.flip_count()
                            if flips >= WASH_MIN_FLIPS and ev.quantity <= max(w.small_qty_thresh(), 1e-12):
                                label = "wash_suspect"

                        out = ev.model_dump(by_alias=True)
                        out["synthetic_label"] = label
                        await producer.send_and_wait(out_topic, json.dumps(out, separators=(",", ":")).encode("utf-8"))
                        INGEST_COUNTER.labels(service="fraud_synth", status="ok").inc()
                    except Exception as e:
                        logger.exception("labeler error: %s", e)
                        INGEST_COUNTER.labels(service="fraud_synth", status="error").inc()
    finally:
        await producer.stop()
        await consumer.stop()


if __name__ == "__main__":
    import uvloop
    try:
        uvloop.install()
    except Exception:
        pass
    asyncio.run(run_labeler())
