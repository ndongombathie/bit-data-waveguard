from flask import Flask, jsonify
import json

app = Flask(__name__)

METRICS_FILE = "/tmp/waveguard_metrics.json"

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

app.run(
    host="0.0.0.0",
    port=5000
)
