from src.online_ml.app import should_alert, ThresholdController

def test_hysteresis_behavior():
    tc = ThresholdController(default=0.8, mn=0.5, mx=0.98, hyst=0.02)
    t = tc.current()
    # first high score should alert
    assert should_alert(0.85, t, None)
    # just after alert, require a bit higher than threshold
    assert not should_alert(0.81, t, 0.0)  # recent alert time
