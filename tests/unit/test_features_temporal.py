from src.feature_store.app import FeatureStore, Trade

def test_temporal_features_vwap_and_dev():
    fs = FeatureStore()
    sym = "BTCUSDT"
    t0 = 1_000_000
    # flat prices at 100
    for i in range(10):
        fs.update(sym, Trade(ts=t0+i*1000, price=100.0, qty=0.01, is_buy=True))
    # price tick up to 101
    out = fs.update(sym, Trade(ts=t0+11000, price=101.0, qty=0.5, is_buy=False))
    assert out["vwap_30s"] is not None
    assert out["vol_30s"] is not None
    assert out["trades_30s"] >= 1
    assert out["vwap_dev"] is not None
    # since price > vwap, deviation should be positive
    assert out["vwap_dev"] > 0

def test_temporal_features_buy_ratio_and_count():
    fs = FeatureStore()
    sym = "ETHUSDT"
    t0 = 2_000_000
    # 3 buys, 1 sell
    fs.update(sym, Trade(ts=t0+0, price=50.0, qty=0.1, is_buy=True))
    fs.update(sym, Trade(ts=t0+1000, price=50.1, qty=0.1, is_buy=True))
    fs.update(sym, Trade(ts=t0+2000, price=50.2, qty=0.1, is_buy=True))
    out = fs.update(sym, Trade(ts=t0+3000, price=50.2, qty=0.1, is_buy=False))
    assert out["trades_30s"] == 4
    assert abs(out["buy_ratio_30s"] - 0.75) < 1e-9

