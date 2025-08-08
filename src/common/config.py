from pydantic_settings import BaseSettings

class Settings(BaseSettings):
    kafka_broker: str = "redpanda:9092"
    binance_symbols: str = "BTCUSDT,ETHUSDT"
    prometheus_port: int = 8000

settings = Settings()
