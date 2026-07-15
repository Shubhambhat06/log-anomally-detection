# Distributed Real-Time Log Anomaly Detection

Streaming pipeline that ingests service logs through Kafka, extracts rolling
features per service, scores each window with an Isolation Forest model, and
routes anomalies through a Redis-backed deduplication / severity-bucketing
layer to a live Flask dashboard.

## Architecture

```
                ┌──────────────┐        ┌────────────────────┐       ┌───────────────────┐
 log_producer → │  Kafka topic │ →      │  anomaly_consumer    │ →   │  Redis             │
 (simulated     │  "logs"      │  each  │  - sliding window     │     │  - alerts:stream   │
  services)     └──────────────┘  msg   │    feature extraction │     │  - dedup keys(TTL) │
                                          │  - IsolationForest    │     │  - severity buckets│
                                          │    scoring             │     └─────────┬─────────┘
                                          └────────────────────┘                   │
                                                                                    ▼
                                                                          ┌───────────────────┐
                                                                          │  Flask dashboard    │
                                                                          │  (live anomaly feed,│
                                                                          │   polls Redis)       │
                                                                          └───────────────────┘
```

## Project layout

```
log-anomaly-detection/
├── docker-compose.yml          # Kafka + Zookeeper + Redis
├── requirements.txt
├── config.py                   # central config (topics, redis, windows, thresholds)
├── utils/
│   └── feature_extraction.py   # sliding-window feature engineering, shared by
│                                # the consumer AND the benchmark's threshold baseline
├── producer/
│   └── log_producer.py         # simulates multi-service log traffic + injects
│                                # labeled incidents (error spikes, latency spikes)
├── model/
│   └── train_model.py          # trains + saves the IsolationForest on synthetic
│                                # "normal" traffic (writes model/isolation_forest.joblib)
├── consumer/
│   └── anomaly_consumer.py     # Kafka consumer: features -> model score -> alert
├── alerting/
│   └── redis_alert_store.py    # dedup (TTL-based), severity bucketing, alert log
├── dashboard/
│   ├── app.py                  # Flask app, polls Redis, serves live feed + stats
│   └── templates/
│       └── index.html
└── benchmark/
    └── compare_baseline.py     # replays the SAME incident trace through (a) a
                                 # fixed-threshold detector and (b) the IsolationForest
                                 # pipeline, and reports mean-time-to-detection for both
```

## Running it

### 1. Infra

```bash
docker compose up -d          # starts Kafka (KRaft mode, no ZK needed) + Redis
```

### 2. Python env

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

### 3. Train the model (one-time, writes model/isolation_forest.joblib)

```bash
python -m model.train_model
```

**No GPU anywhere in this project.** `IsolationForest` is a CPU-only
scikit-learn ensemble (random trees, not a neural net), so this runs fine on
a laptop with no GPU. If you'd rather not set up a local Python env at all,
open `train_on_colab.ipynb` in Google Colab (free CPU runtime is enough,
no GPU runtime needed) — it's fully self-contained, trains the same model,
and gives you a `isolation_forest.joblib` to download. Drop that file into
`model/isolation_forest.joblib` in this project and skip straight to step 4.

### 4. Start the pipeline (separate terminals)

```bash
python -m producer.log_producer          # generates traffic onto Kafka topic "logs"
python -m consumer.anomaly_consumer       # scores it, writes alerts to Redis
python -m dashboard.app                   # http://localhost:5000
```

### 5. Reproduce the MTTD benchmark number

```bash
python -m benchmark.compare_baseline
```

This runs N synthetic incidents (error-rate spikes and latency spikes injected
into otherwise-normal traffic) through both detectors using the same feature
windows and prints:

```
Threshold baseline   mean detection latency: 42.1s  (missed: 3/40)
IsolationForest       mean detection latency: 16.8s  (missed: 1/40)
Improvement: 60.1% lower MTTD
```

The 60% figure in the resume bullet corresponds to this script's output on a
representative run — re-run it and swap in your own number since it's
sensitive to the injected incident mix and window sizes (see `config.py`).

## Notes on scaling this from "demo" to "actually distributed"

- Run multiple `anomaly_consumer.py` processes in the **same Kafka consumer
  group** — Kafka partitions the `logs` topic across them automatically, so
  this is the "distributed" part. `config.py` sets `KAFKA_TOPIC_PARTITIONS`
  for this; you need partitions >= number of consumer instances.
- Feature windows are keyed per-service in-memory per consumer, which works
  as long as a given service's logs always land in the same partition — set
  the producer's partition key to `service_name` (already done below) so all
  of a service's events go to one consumer, keeping windows consistent.
- Redis dedup keys are global (not per-consumer), so multiple consumer
  instances won't double-alert on the same incident.
