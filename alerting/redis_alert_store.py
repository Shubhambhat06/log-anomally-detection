"""
Redis-backed layer sitting between the scoring consumer and the dashboard.

Responsibilities:
  1. Severity bucketing: anomaly_score -> critical/high/medium/low, via
     config.SEVERITY_THRESHOLDS.
  2. Deduplication: an ongoing incident re-triggers a "window is anomalous"
     result every `slide_seconds` (e.g. every 2s) — without dedup that's a
     new alert every 2s for the life of the incident. We use a Redis key
     with a TTL per (service, severity-bucket-ish "alert type") so only the
     FIRST detection in a TTL window actually creates a new alert; the rest
     just refresh a "still active" timestamp.
  3. Alert stream storage: alerts are pushed onto a capped Redis list so the
     Flask dashboard can render a live feed without hitting Kafka directly.
"""
import json
import time
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config

import redis


def severity_for_score(score: float) -> str | None:
    if score < config.LOW_CUTOFF:
        return None
    if score >= config.SEVERITY_THRESHOLDS["critical"]:
        return "critical"
    if score >= config.SEVERITY_THRESHOLDS["high"]:
        return "high"
    if score >= config.SEVERITY_THRESHOLDS["medium"]:
        return "medium"
    return "low"


class RedisAlertStore:
    def __init__(self, host=None, port=None, db=None):
        self.client = redis.Redis(
            host=host or config.REDIS_HOST,
            port=port or config.REDIS_PORT,
            db=db if db is not None else config.REDIS_DB,
            decode_responses=True,
        )

    def process_score(self, service: str, features: list[float], anomaly_score: float) -> dict | None:
        """Given a scored feature window, decide whether to raise a new alert
        (respecting dedup), and if so, persist + return it. Returns None if
        the window is normal or the alert was suppressed as a duplicate."""
        severity = severity_for_score(anomaly_score)
        if severity is None:
            return None

        alert_type = _classify_alert_type(features)
        dedup_key = f"{config.REDIS_DEDUP_PREFIX}{service}:{alert_type}"

        # SET ... NX only succeeds if the key doesn't already exist -> first
        # detection of a new incident. Existing key = still within the
        # suppression window for an already-alerted incident.
        is_new = self.client.set(dedup_key, str(time.time()), nx=True, ex=config.REDIS_DEDUP_TTL_SECONDS)
        # refresh TTL either way so a long-running incident doesn't expire
        # mid-way and cause a duplicate alert
        self.client.expire(dedup_key, config.REDIS_DEDUP_TTL_SECONDS)

        self.client.hincrby(config.REDIS_STATS_HASH_KEY, "windows_scored", 1)
        if not is_new:
            self.client.hincrby(config.REDIS_STATS_HASH_KEY, "duplicates_suppressed", 1)
            return None

        alert = {
            "service": service,
            "alert_type": alert_type,
            "severity": severity,
            "anomaly_score": round(float(anomaly_score), 4),
            "features": {name: round(val, 3) for name, val in
                         zip(_FEATURE_NAMES, features)},
            "detected_at": time.time(),
        }
        self._push_alert(alert)
        self.client.hincrby(config.REDIS_STATS_HASH_KEY, "alerts_raised", 1)
        return alert

    def _push_alert(self, alert: dict):
        self.client.lpush(config.REDIS_ALERT_STREAM_KEY, json.dumps(alert))
        self.client.ltrim(config.REDIS_ALERT_STREAM_KEY, 0, config.REDIS_ALERT_STREAM_MAXLEN - 1)

    def recent_alerts(self, limit: int = 50) -> list[dict]:
        raw = self.client.lrange(config.REDIS_ALERT_STREAM_KEY, 0, limit - 1)
        return [json.loads(r) for r in raw]

    def stats(self) -> dict:
        raw = self.client.hgetall(config.REDIS_STATS_HASH_KEY)
        return {k: int(v) for k, v in raw.items()}


_FEATURE_NAMES = ["error_rate", "avg_latency_ms", "p95_latency_ms",
                   "request_rate_per_sec", "unique_endpoint_ratio"]


def _classify_alert_type(features: list[float]) -> str:
    """Cheap heuristic label for *what kind* of anomaly this looks like,
    purely for dedup-key granularity and dashboard readability — the actual
    detection decision is the Isolation Forest's, this doesn't gate anything."""
    error_rate, avg_latency, p95_latency, request_rate, _ = features
    if error_rate > 0.15:
        return "error_rate_spike"
    if p95_latency > 500:
        return "latency_spike"
    if request_rate > 15:
        return "traffic_spike"
    return "general_anomaly"
