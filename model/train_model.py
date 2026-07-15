"""
Trains the Isolation Forest on feature windows drawn from *normal* simulated
traffic (a handful of injected anomalies are fine and expected — that's what
`contamination` in config.py accounts for), then saves the model to disk for
the consumer to load.

Run: python -m model.train_model
"""
import random
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from utils.feature_extraction import LogEvent, SlidingWindowAggregator

import numpy as np
from sklearn.ensemble import IsolationForest
import joblib


def _simulate_training_events(n_seconds: int = 2000):
    """Generates a synthetic event stream matching producer/log_producer.py's
    'normal' distribution, with a small number of unlabeled organic anomalies
    mixed in (real training data would come from historical logs instead)."""
    t = 0.0
    for _ in range(n_seconds * 10):  # ~10 events/sec across all services
        t += random.uniform(0.05, 0.15)
        service = random.choice(config.SERVICES)

        if random.random() < 0.03:  # small amount of organic noise/anomalies
            status = random.choices([200, 500, 503], weights=[40, 40, 20])[0]
            latency = max(5, random.gauss(600, 250))
        else:
            status = random.choices([200, 201, 404, 500], weights=[90, 5, 4, 1])[0]
            latency = max(5, random.gauss(120, 30))

        yield LogEvent(
            timestamp=t,
            service=service,
            endpoint=random.choice(config.ENDPOINTS),
            status_code=status,
            latency_ms=latency,
        )


def build_training_matrix() -> np.ndarray:
    aggregator = SlidingWindowAggregator(
        window_seconds=config.WINDOW_SECONDS,
        slide_seconds=config.WINDOW_SLIDE_SECONDS,
        min_events=config.MIN_EVENTS_PER_WINDOW,
    )
    rows = []
    for event in _simulate_training_events():
        for _service, features in aggregator.add_event(event):
            rows.append(features)
    return np.array(rows)


def train():
    print("[train] generating synthetic training windows...")
    X = build_training_matrix()
    print(f"[train] {X.shape[0]} feature windows, {X.shape[1]} features each")

    model = IsolationForest(
        n_estimators=config.IFOREST_N_ESTIMATORS,
        contamination=config.IFOREST_CONTAMINATION,
        random_state=config.IFOREST_RANDOM_STATE,
    )
    model.fit(X)

    os.makedirs(os.path.dirname(config.MODEL_PATH) or ".", exist_ok=True)
    joblib.dump(model, config.MODEL_PATH)
    print(f"[train] saved model to {config.MODEL_PATH}")

    # sanity check: score the training data itself, report the anomaly-score
    # distribution so SEVERITY_THRESHOLDS in config.py can be sanity-checked
    scores = -model.score_samples(X)
    print(f"[train] anomaly_score stats -> min={scores.min():.3f} "
          f"mean={scores.mean():.3f} p95={np.percentile(scores, 95):.3f} max={scores.max():.3f}")


if __name__ == "__main__":
    train()
