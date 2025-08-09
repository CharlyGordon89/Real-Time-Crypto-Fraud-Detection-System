import asyncio
import json
import time
from typing import List
import websockets
from websockets import ConnectionClosed
from prometheus_client import start_http_server
from src.common.config import settings
from src.common.logging import get_logger
from src.common.metrics import INGEST_COUNTER, INGEST_LATENCY, DROPPED_COUNTER, QUEUE_GAUGE
from src.common.models import TradeEvent
from src.binance_ws.producer import KafkaProducer

logger = get_logger(settings.service_name)

def _stream_url(symbols: List[str]) -> str:
    # Build combined stream: /stream?streams=btcusdt@trade/ethusdt@trade
    streams = "/".join([f"{s.lower()}@trade" for s in symbols])
    return f"{settings.binance_base_ws}?streams={streams}"

async def _producer_loop(q: asyncio.Queue, producer: KafkaProducer, service: str):
    while True:
        payload = await q.get()
        QUEUE_GAUGE.labels(service=service).set(q.qsize())
        t0 = time.perf_counter()
        try:
            await producer.send(payload)
            INGEST_COUNTER.labels(service=service, status="ok").inc()
            INGEST_LATENCY.observe(time.perf_counter() - t0)
        except Exception as e:
            logger.exception("kafka send failed: %s", e)
            INGEST_COUNTER.labels(service=service, status="error").inc()
        finally:
            q.task_done()

async def _consumer_loop(symbols: List[str], q: asyncio.Queue, service: str):
    backoff = settings.reconnect_min
    url = _stream_url(symbols)

    while True:
        try:
            logger.info("Connecting Binance WS: %s", url)
            async with websockets.connect(url, ping_interval=15, ping_timeout=10) as ws:
                backoff = settings.reconnect_min  # reset on successful connect
                async for msg in ws:
                    # Parse Binance combined stream payload
                    # Example: {"stream":"btcusdt@trade","data":{"e":"trade","E":..., "s":"BTCUSDT","p":"123.45","q":"0.01","m":true, ...}}
                    try:
                        obj = json.loads(msg)
                        data = obj.get("data", {})
                        ev = TradeEvent(
                            symbol=data["s"],
                            price=float(data["p"]),
                            quantity=float(data["q"]),
                            ts_ms=int(data["E"]),
                            is_buyer_maker=bool(data["m"]),
                        )
                        payload = ev.model_dump(by_alias=True)
                        # backpressure strategy: drop oldest if full
                        if q.full():
                            try:
                                _ = q.get_nowait()  # drop one
                                q.task_done()
                                DROPPED_COUNTER.labels(service=service, reason="backpressure_drop_oldest").inc()
                            except asyncio.QueueEmpty:
                                pass
                        q.put_nowait(payload)
                        QUEUE_GAUGE.labels(service=service).set(q.qsize())
                    except Exception as e:
                        logger.debug("parse/drop message error: %s | %s", e, msg[:200])
                        INGEST_COUNTER.labels(service=service, status="parse_error").inc()
        except ConnectionClosed as e:
            logger.warning("Binance WS closed: %s", e)
        except Exception as e:
            logger.error("Binance WS error: %s", e)

        # exponential backoff with cap
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, settings.reconnect_max)

async def main():
    # Prometheus HTTP exporter
    start_http_server(settings.prometheus_port)
    logger.info("Prometheus on :%d", settings.prometheus_port)

    symbols = [s.strip() for s in settings.binance_symbols.split(",") if s.strip()]
    service = settings.service_name

    q: asyncio.Queue = asyncio.Queue(maxsize=settings.queue_maxsize)
    producer = KafkaProducer()

    await producer.start()
    try:
        prod_task = asyncio.create_task(_producer_loop(q, producer, service))
        cons_task = asyncio.create_task(_consumer_loop(symbols, q, service))
        await asyncio.gather(prod_task, cons_task)
    finally:
        await producer.stop()

if __name__ == "__main__":
    # uvloop speeds on Linux; harmless on macOS if not present
    try:
        import uvloop
        uvloop.install()
    except Exception:
        pass
    asyncio.run(main())
