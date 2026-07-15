"""
Consumes raw log events from Kafka, maintains a per-service sliding window,
scores each completed window with the trained Isolation Forest, and hands
anomalous windows to the Redis alert store.

Run multiple instances of this file (same KAFKA_CONSUMER_GROUP) to scale out
horizontally — Kafka will rebalance partitions across them automatically.
"""
import json
import sys
import os
import time

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from utils.feature_extraction import LogEvent, SlidingWindowAggregator
from alerting.redis_alert_store import RedisAlertStore

from kafka import KafkaConsumer
import joblib
import numpy as np


def load_model():
    if not os.path.exists(config.MODEL_PATH):
        raise FileNotFoundError(
            f"No model at {config.MODEL_PATH}. Run `python -m model.train_model` first."
        )
    return joblib.load(config.MODEL_PATH)


def make_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        config.KAFKA_TOPIC_LOGS,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        key_deserializer=lambda k: k.decode("utf-8") if k else None,
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )


def run():
    model = load_model()
    consumer = make_consumer()
    aggregator = SlidingWindowAggregator(
        window_seconds=config.WINDOW_SECONDS,
        slide_seconds=config.WINDOW_SLIDE_SECONDS,
        min_events=config.MIN_EVENTS_PER_WINDOW,
    )
    alert_store = RedisAlertStore()

    print(f"[consumer] group='{config.KAFKA_CONSUMER_GROUP}' "
          f"topic='{config.KAFKA_TOPIC_LOGS}' — waiting for events...")

    for msg in consumer:
        raw = msg.value
        event = LogEvent(
            timestamp=raw["timestamp"],
            service=raw["service"],
            endpoint=raw["endpoint"],
            status_code=raw["status_code"],
            latency_ms=raw["latency_ms"],
        )

        for service, features in aggregator.add_event(event):
            score = float(-model.score_samples(np.array([features]))[0])
            alert = alert_store.process_score(service, features, score)
            if alert:
                print(f"[consumer] ALERT service={service} type={alert['alert_type']} "
                      f"severity={alert['severity']} score={score:.3f}")


if __name__ == "__main__":
    run()
