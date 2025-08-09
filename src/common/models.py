from pydantic import BaseModel, Field
from typing import Optional

class TradeEvent(BaseModel):
    symbol: str
    price: float
    quantity: float = Field(alias="quantity")
    ts_ms: int
    is_buyer_maker: bool
    source: str = "binance"
    synthetic_label: Optional[str] = None
