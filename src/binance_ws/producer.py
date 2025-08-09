import asyncio
import json
from aiokafka import AIOKafkaProducer
from typing import Optional
from src.common.config import settings

class KafkaProducer:
    def __init__(self, broker: Optional[str] = None, topic: Optional[str] = None):
        self._broker = broker or settings.kafka_broker
        self._topic = topic or settings.kafka_topic_raw
        self._producer: Optional[AIOKafkaProducer] = None

    async def start(self):
        self._producer = AIOKafkaProducer(bootstrap_servers=self._broker, linger_ms=5)
        await self._producer.start()

    async def stop(self):
        if self._producer:
            await self._producer.stop()

    async def send(self, payload: dict):
        if not self._producer:
            raise RuntimeError("producer not started")
        value = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        await self._producer.send_and_wait(self._topic, value=value)
