import numpy as np
import pandas as pd
from scipy.stats import ks_2samp, entropy
from prometheus_client import Gauge

# Prometheus metrics
FEATURE_DRIFT_GAUGE = Gauge(
    "feature_drift_score", "Feature drift score", ["feature"]
)
LABEL_DRIFT_GAUGE = Gauge(
    "label_drift_score", "Label drift score"
)

class DriftDetector:
    def __init__(self, feature_threshold=0.2, label_threshold=0.1):
        self.feature_threshold = feature_threshold
        self.label_threshold = label_threshold
        self.feature_baselines = {}
        self.label_baseline = None

    def set_feature_baseline(self, feature_name, data: pd.Series):
        self.feature_baselines[feature_name] = data.copy()

    def set_label_baseline(self, labels: pd.Series):
        self.label_baseline = labels.copy()

    def psi(self, expected: pd.Series, actual: pd.Series, buckets=10):
        """Population Stability Index"""
        quantiles = np.linspace(0, 1, buckets+1)
        expected_bins = pd.cut(expected, bins=np.quantile(expected, quantiles), include_lowest=True)
        actual_bins = pd.cut(actual, bins=np.quantile(expected, quantiles), include_lowest=True)

        expected_perc = expected_bins.value_counts(normalize=True)
        actual_perc = actual_bins.value_counts(normalize=True)

        psi_value = ((actual_perc - expected_perc) * np.log((actual_perc + 1e-8) / (expected_perc + 1e-8))).sum()
        return psi_value

    def js_divergence(self, p, q):
        """Jensen–Shannon divergence"""
        p = np.array(p) + 1e-8
        q = np.array(q) + 1e-8
        m = 0.5 * (p + q)
        return 0.5 * (entropy(p, m) + entropy(q, m))

    def detect_feature_drift(self, feature_name, new_data: pd.Series):
        if feature_name not in self.feature_baselines:
            return None

        baseline = self.feature_baselines[feature_name]
        score = self.psi(baseline, new_data)

        FEATURE_DRIFT_GAUGE.labels(feature=feature_name).set(score)
        if score > self.feature_threshold:
            return f"⚠ Feature '{feature_name}' drift score {score:.3f} > {self.feature_threshold}"
        return None

    def detect_label_drift(self, new_labels: pd.Series):
        if self.label_baseline is None:
            return None

        p = self.label_baseline.value_counts(normalize=True)
        q = new_labels.value_counts(normalize=True)

        # Align indices
        p, q = p.align(q, fill_value=0)
        score = self.js_divergence(p, q)

        LABEL_DRIFT_GAUGE.set(score)
        if score > self.label_threshold:
            return f"⚠ Label drift score {score:.3f} > {self.label_threshold}"
        return None

