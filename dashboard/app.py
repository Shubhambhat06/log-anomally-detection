"""
Flask dashboard. Polls Redis for recent alerts + stats and serves both a
server-rendered page and a small JSON API the page polls for live updates.

Run: python -m dashboard.app
"""
import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import config
from alerting.redis_alert_store import RedisAlertStore

from flask import Flask, jsonify, render_template

app = Flask(__name__)
store = RedisAlertStore()


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/alerts")
def api_alerts():
    alerts = store.recent_alerts(limit=100)
    return jsonify(alerts)


@app.route("/api/stats")
def api_stats():
    stats = store.stats()
    alerts = store.recent_alerts(limit=500)
    by_severity = {}
    for a in alerts:
        by_severity[a["severity"]] = by_severity.get(a["severity"], 0) + 1
    stats["by_severity"] = by_severity
    return jsonify(stats)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, debug=True)
