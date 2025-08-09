from src.common.models import TradeEvent

def test_trade_event_from_binance_like():
    raw = {
        "s": "BTCUSDT", "p": "68123.12", "q": "0.005", "E": 1723200000000, "m": True
    }
    ev = TradeEvent(
        symbol=raw["s"],
        price=float(raw["p"]),
        quantity=float(raw["q"]),
        ts_ms=int(raw["E"]),
        is_buyer_maker=bool(raw["m"]),
    )
    assert ev.symbol == "BTCUSDT"
    assert ev.price > 0 and ev.quantity > 0
