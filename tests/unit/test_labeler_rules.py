from src.fraud_synth.labeler import RollingWindow, PUMP_PCT, VOL_MULT, WASH_MIN_FLIPS, WASH_WINDOW

def test_pump_suspect_window_span():
    w = RollingWindow(5)
    t0 = 1_000_000
    # baseline prices
    for i in range(10):
        w.add(t0 + i*100, 100.0 + i*0.01, 0.01, True)
    # sudden jump with high volume
    w.add(t0 + 1200, 101.0, 0.5, False)
    lo, hi = w.price_span()
    assert (hi - lo) / lo >= PUMP_PCT

def test_flip_count_detects_activity():
    w = RollingWindow(5)
    t0 = 1_000_000
    # pack flips in last WASH_WINDOW
    step = int(WASH_WINDOW*1000 / (WASH_MIN_FLIPS+1))
    side = True
    for i in range(WASH_MIN_FLIPS+2):
        side = not side
        w.add(t0 + 5000 + i*step, 100.0, 0.001, side)
    assert w.flip_count() >= WASH_MIN_FLIPS
