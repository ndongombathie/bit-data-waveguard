from flask import Flask, jsonify
import json

app = Flask(__name__)

METRICS_FILE = "waveguard_metrics.json"
METRICS_AMOUNT_FILE = "waveguard_metrics_amount.json"
ALERT_FILE = "waveguard_alerts.json"
ALERT_5MN="waveguard_alerts_5mn.json"
METRICS_AMOUNT_BY_TYPE_FILE = "waveguard_metrics_amount_by_type.json"


@app.route("/metrics")
def metrics():

    try:
        with open(METRICS_FILE) as f:
            data = json.load(f)
        return jsonify(data)
    except FileNotFoundError:
        return jsonify({
            "error": f"Metrics file not found at {METRICS_FILE}"
        }), 404
    except Exception as e:
        return jsonify({
            "error": str(e)
        })
        
@app.route("/metrics/amount")
def metrics_amount():
    try:
        with open(METRICS_AMOUNT_FILE) as f:
            data = json.load(f)
        return jsonify(data)
    except FileNotFoundError:
        return jsonify({
            "error": f"Metrics file not found at {METRICS_AMOUNT_FILE}"
        }), 404
    except Exception as e:
        return jsonify({
            "error": str(e)
        })
        
        
@app.route("/alerts")
def alerts():
    try:
        with open(ALERT_FILE) as f:
            data = json.load(f)
        return jsonify(data)
    except FileNotFoundError:
        return jsonify({
            "error": f"Alerts file not found at {ALERT_FILE}"
        }), 404
    except Exception as e:
        return jsonify({
            "error": str(e)
        })
        
@app.route("/alerts/5mn")
def alerts_5mn():
    try:
        with open(ALERT_5MN) as f:
            data = json.load(f)
        return jsonify(data)
    except FileNotFoundError:
        return jsonify({
            "error": f"Alerts file not found at {ALERT_5MN}"
        }), 404
    except Exception as e:
        return jsonify({
            "fraud_alerts_5m": 0
        })
        
@app.route("/transaction_type")
def fraud_amount_by_transaction_type():
    try:
        with open(METRICS_AMOUNT_BY_TYPE_FILE) as f:
            data = json.load(f)
        return jsonify(data)
    except Exception as e:
        data = [
                {"transaction_type": "P2P", "total_amount": 1250000},
                {"transaction_type": "PAIEMENT_MARCHAND", "total_amount": 870000},
                {"transaction_type": "RETRAIT", "total_amount": 540000}
              ]
        return jsonify(data)
        
app.run(
    host="0.0.0.0",
    port=5000
)
