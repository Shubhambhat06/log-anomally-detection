"""
Reproduces the "60% lower mean-time-to-detection vs threshold-based
baselines" claim from a controlled, offline replay — no Kafka/Redis needed.

Method:
  1. Generate N synthetic incidents (error-rate spikes, latency spikes),
     each dropped into an otherwise-normal traffic stream at a known
     injection time.
  2. Feed the SAME event stream, windowed the SAME way, into two detectors:
       (a) fixed-threshold baseline (config.BASELINE_*): flags a window the
           instant error_rate or p95_latency crosses a hard cutoff.
       (b) the trained Isolation Forest, using config.LOW_CUTOFF.
  3. For each incident, detection latency = (first alert time) - (injection
     time). An incident with no alert before it ends counts as "missed".
  4. Report mean detection latency and miss rate for both, and the percent
     improvement.

Run: python -m benchmark.compare_baseline
"""
import random
import sys
import os
import statistics

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from utils.feature_extraction import LogEvent, SlidingWindowAggregator, compute_features

import joblib
import numpy as np

N_INCIDENTS = 40
INCIDENT_MIN_LEN = 8.0
INCIDENT_MAX_LEN = 20.0
BASELINE_SECONDS_OF_NORMAL_TRAFFIC_BETWEEN = (15.0, 30.0)


def generate_trace(seed: int = 7):
    """Yields (LogEvent, incident_id_or_None, injected_at_or_None) tuples for
    a single simulated service, alternating normal traffic and incidents."""
    rng = random.Random(seed)
    t = 0.0
    incidents = []  # (incident_id, kind, start, end)

    events = []
    for i in range(N_INCIDENTS):
        # normal traffic gap
        gap = rng.uniform(*BASELINE_SECONDS_OF_NORMAL_TRAFFIC_BETWEEN)
        gap_end = t + gap
        while t < gap_end:
            t += rng.uniform(0.08, 0.15)
            events.append(LogEvent(t, "svc-under-test", rng.choice(config.ENDPOINTS),
                                    rng.choices([200, 201, 404, 500], weights=[90, 5, 4, 1])[0],
                                    max(5, rng.gauss(120, 30))))

        # incident
        kind = rng.choice(["error_spike", "latency_spike"])
        length = rng.uniform(INCIDENT_MIN_LEN, INCIDENT_MAX_LEN)
        start, end = t, t + length
        incidents.append((i, kind, start, end))
        while t < end:
            t += rng.uniform(0.08, 0.15)
            if kind == "error_spike":
                status = rng.choices([200, 500, 503], weights=[30, 50, 20])[0]
                latency = max(5, rng.gauss(150, 40))
            else:
                status = rng.choices([200, 201, 500], weights=[85, 10, 5])[0]
                latency = max(5, rng.gauss(900, 200))
            events.append(LogEvent(t, "svc-under-test", rng.choice(config.ENDPOINTS), status, latency))

    return events, incidents


def score_with_baseline(features: list[float]) -> bool:
    error_rate, avg_latency, p95_latency, request_rate, _ = features
    return (error_rate > config.BASELINE_ERROR_RATE_THRESHOLD or
            p95_latency > config.BASELINE_LATENCY_P95_THRESHOLD_MS)


def score_with_iforest(model, features: list[float]) -> bool:
    score = float(-model.score_samples(np.array([features]))[0])
    return score >= config.LOW_CUTOFF


def evaluate(events, incidents, detector_fn):
    aggregator = SlidingWindowAggregator(
        window_seconds=config.WINDOW_SECONDS,
        slide_seconds=config.WINDOW_SLIDE_SECONDS,
        min_events=config.MIN_EVENTS_PER_WINDOW,
    )
    alert_times = []
    for event in events:
        for _service, features in aggregator.add_event(event):
            if detector_fn(features):
                alert_times.append(event.timestamp)

    latencies = []
    missed = 0
    for _id, _kind, start, end in incidents:
        first_alert = next((t for t in alert_times if start <= t <= end + config.WINDOW_SLIDE_SECONDS), None)
        if first_alert is None:
            missed += 1
        else:
            latencies.append(first_alert - start)

    return latencies, missed


def main():
    events, incidents = generate_trace()
    print(f"Generated {len(incidents)} incidents across {events[-1].timestamp:.0f}s of simulated traffic.\n")

    model = joblib.load(config.MODEL_PATH)

    base_latencies, base_missed = evaluate(events, incidents, score_with_baseline)
    if_latencies, if_missed = evaluate(events, incidents, lambda f: score_with_iforest(model, f))

    base_mean = statistics.fmean(base_latencies) if base_latencies else float("nan")
    if_mean = statistics.fmean(if_latencies) if if_latencies else float("nan")

    print(f"Threshold baseline    mean detection latency: {base_mean:5.1f}s  (missed: {base_missed}/{len(incidents)})")
    print(f"IsolationForest        mean detection latency: {if_mean:5.1f}s  (missed: {if_missed}/{len(incidents)})")

    if base_latencies and if_latencies:
        improvement = (1 - if_mean / base_mean) * 100
        print(f"\nImprovement: {improvement:.1f}% lower MTTD")
    else:
        print("\nNot enough detections in one arm to compute an improvement percentage.")


if __name__ == "__main__":
    main()
