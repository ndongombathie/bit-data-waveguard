from flask import Flask, jsonify
import json

app = Flask(__name__)

METRICS_FILE = "/tmp/waveguard_metrics.json"
ALERTS_FILE = "/tmp/waveguard_alerts.json"

@app.route("/metrics")
def metrics():

    try:
        with open(METRICS_FILE) as f:
            data = json.load(f)
            #les 4 dernières métriques
            

        return jsonify(data)
    except FileNotFoundError:
        return jsonify({
            "error": f"Metrics file not found at {METRICS_FILE}"
        }), 404
    except Exception as e:
        return jsonify({
            "error": str(e)
        })
        
@app.route("/alerts_by_region")
def alerts_by_region():
    with open(ALERTS_FILE, "r") as f:
        history = json.load(f)

    if not history:
        return jsonify([])

    return jsonify(history[-1])

app.run(
    host="0.0.0.0",
    port=5000
)
