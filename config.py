"""Central configuration for the pipeline. Env vars override defaults so the
same code runs locally, in docker-compose, or in a cluster."""
import os

# --- Kafka ---
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_LOGS = os.getenv("KAFKA_TOPIC_LOGS", "logs")
KAFKA_TOPIC_PARTITIONS = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3"))
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "anomaly-detectors")

# --- Redis ---
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

REDIS_ALERT_STREAM_KEY = "alerts:stream"        # capped list, most-recent-first, for dashboard
REDIS_ALERT_STREAM_MAXLEN = 500
REDIS_DEDUP_PREFIX = "dedup:"                   # dedup:<service>:<alert_type>
REDIS_DEDUP_TTL_SECONDS = 120                   # suppress repeat alerts for the same
                                                 # service+type within this window
REDIS_STATS_HASH_KEY = "stats:counters"

# --- Services being simulated ---
SERVICES = ["checkout-api", "auth-service", "inventory-svc", "payments-gw", "search-api"]
ENDPOINTS = ["/health", "/v1/order", "/v1/login", "/v1/search", "/v1/inventory"]

# --- Feature window ---
WINDOW_SECONDS = 10          # size of the rolling window used to compute features
WINDOW_SLIDE_SECONDS = 2     # how often a new feature vector is emitted per service
MIN_EVENTS_PER_WINDOW = 3    # skip scoring windows with too little data (noisy signal)

# --- Isolation Forest ---
MODEL_PATH = os.getenv("MODEL_PATH", "model/isolation_forest.joblib")
IFOREST_N_ESTIMATORS = 200
IFOREST_CONTAMINATION = 0.05   # expected fraction of anomalous windows in normal traffic
IFOREST_RANDOM_STATE = 42

# score_samples() returns higher = more normal. We convert to an "anomaly_score"
# where higher = more anomalous via: anomaly_score = -model.score_samples(x)
# These cut points bucket that anomaly_score into severities.
SEVERITY_THRESHOLDS = {
    "critical": 0.65,
    "high": 0.55,
    "medium": 0.48,
    # anything below "medium" threshold -> "low", and below LOW_CUTOFF -> not alerted
}
LOW_CUTOFF = 0.42  # below this, the window is considered normal, no alert fires

# --- Baseline (threshold) detector, used only in benchmark/compare_baseline.py ---
BASELINE_ERROR_RATE_THRESHOLD = 0.20     # >20% error rate in window -> alert
BASELINE_LATENCY_P95_THRESHOLD_MS = 800  # p95 latency above this -> alert
