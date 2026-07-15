"""
Simulates log traffic from several microservices and publishes it to the
Kafka `logs` topic, one JSON message per request. Periodically injects
labeled "incidents" (error-rate spikes, latency spikes) so the downstream
pipeline has something real to detect.

Partition key = service name, so all of one service's events land on the
same partition -> the same consumer instance -> a consistent sliding window.
"""
import json
import random
import time
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config

from kafka import KafkaProducer


def make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        linger_ms=20,
    )


def normal_event(service: str) -> dict:
    return {
        "timestamp": time.time(),
        "service": service,
        "endpoint": random.choice(config.ENDPOINTS),
        "status_code": random.choices([200, 201, 404, 500], weights=[90, 5, 4, 1])[0],
        "latency_ms": max(5, random.gauss(120, 30)),
    }


def error_spike_event(service: str) -> dict:
    """Injected incident: elevated 5xx rate, roughly normal latency."""
    return {
        "timestamp": time.time(),
        "service": service,
        "endpoint": random.choice(config.ENDPOINTS),
        "status_code": random.choices([200, 500, 503], weights=[30, 50, 20])[0],
        "latency_ms": max(5, random.gauss(150, 40)),
    }


def latency_spike_event(service: str) -> dict:
    """Injected incident: latency blows out, error rate stays roughly normal."""
    return {
        "timestamp": time.time(),
        "service": service,
        "endpoint": random.choice(config.ENDPOINTS),
        "status_code": random.choices([200, 201, 500], weights=[85, 10, 5])[0],
        "latency_ms": max(5, random.gauss(900, 200)),
    }


def run(duration_seconds: float | None = None, events_per_second: float = 40.0,
        incident_probability_per_tick: float = 0.02):
    producer = make_producer()
    start = time.time()
    active_incidents: dict[str, tuple[str, float]] = {}  # service -> (kind, end_time)

    print(f"[producer] publishing to topic '{config.KAFKA_TOPIC_LOGS}' "
          f"@ {config.KAFKA_BOOTSTRAP_SERVERS} (ctrl-C to stop)")

    try:
        while duration_seconds is None or (time.time() - start) < duration_seconds:
            for service in config.SERVICES:
                now = time.time()

                # maybe start a new incident on this service
                if service not in active_incidents and random.random() < incident_probability_per_tick:
                    kind = random.choice(["error_spike", "latency_spike"])
                    incident_len = random.uniform(8, 20)
                    active_incidents[service] = (kind, now + incident_len)
                    print(f"[producer] INJECTING {kind} on {service} for {incident_len:.1f}s")

                # maybe end an active incident
                if service in active_incidents and now >= active_incidents[service][1]:
                    print(f"[producer] incident on {service} ended")
                    del active_incidents[service]

                if service in active_incidents:
                    kind = active_incidents[service][0]
                    event = error_spike_event(service) if kind == "error_spike" else latency_spike_event(service)
                else:
                    event = normal_event(service)

                producer.send(config.KAFKA_TOPIC_LOGS, key=service, value=event)

            time.sleep(len(config.SERVICES) / events_per_second)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print("[producer] stopped")


if __name__ == "__main__":
    run()
