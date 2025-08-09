from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    kafka_broker: str = "redpanda:9092"
    kafka_topic_raw: str = "trades.raw"
    binance_base_ws: str = "wss://stream.binance.com:9443/stream"
    # Comma-separated, e.g. "BTCUSDT,ETHUSDT"
    binance_symbols: str = "BTCUSDT,ETHUSDT"
    prometheus_port: int = 8000
    service_name: str = "binance_ws"
    # backpressure
    queue_maxsize: int = 10_000
    # reconnects
    reconnect_min: float = 1.0
    reconnect_max: float = 30.0

settings = Settings()

