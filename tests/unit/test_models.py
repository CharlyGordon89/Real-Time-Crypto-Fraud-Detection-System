from src.common.models import TradeEvent

def test_trade_event_minimal():
    ev = TradeEvent(symbol="BTCUSDT", price=67000.1, quantity=0.01, ts_ms=1, is_buyer_maker=True)
    assert ev.symbol == "BTCUSDT"
