"""
Smart City — Flask Dashboard Application
Live monitoring dashboard with 5 pages: dashboard, heatmap, traffic, route, alerts
"""

import os
import sys
import json
import logging
import random
from datetime import datetime, timezone, timedelta

from flask import Flask, render_template, jsonify, request
from flask_cors import CORS
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dashboard")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

app = Flask(__name__)
CORS(app)
app.secret_key = os.getenv("FLASK_SECRET_KEY", "dev-secret-key")

# Zone configuration
ZONES = {
    "anna_nagar":  {"name": "Anna Nagar",  "lat": 13.0850, "lon": 80.2101},
    "t_nagar":     {"name": "T. Nagar",    "lat": 13.0418, "lon": 80.2341},
    "adyar":       {"name": "Adyar",       "lat": 13.0012, "lon": 80.2565},
    "tambaram":    {"name": "Tambaram",     "lat": 12.9249, "lon": 80.1000},
    "ambattur":    {"name": "Ambattur",     "lat": 13.1143, "lon": 80.1548},
}


def get_mock_data():
    """Generate mock data when DB is not available."""
    hour = datetime.now().hour
    data = {}
    for zone_id, zone in ZONES.items():
        base_aqi = int(60 + 40 * abs((hour - 8) % 24 - 12) / 12 + random.gauss(0, 15))
        base_aqi = max(10, min(400, base_aqi))

        if 8 <= hour <= 10 or 17 <= hour <= 19:
            vehicles = random.randint(200, 500)
            speed = round(random.uniform(8, 30), 1)
        else:
            vehicles = random.randint(50, 200)
            speed = round(random.uniform(25, 60), 1)

        congestion = min(10, max(0, int(vehicles / 50)))
        risk = round(min(100, 0.5 * base_aqi / 5 + 0.3 * congestion * 10 + 0.2 * 40), 1)

        if risk >= 75: label = "CRITICAL"
        elif risk >= 50: label = "HIGH"
        elif risk >= 25: label = "MEDIUM"
        else: label = "LOW"

        data[zone_id] = {
            "zone_id": zone_id, "name": zone["name"],
            "lat": zone["lat"], "lon": zone["lon"],
            "aqi": base_aqi, "risk_score": risk, "risk_label": label,
            "vehicle_count": vehicles, "avg_speed": speed,
            "congestion_level": congestion,
            "temp": round(random.uniform(28, 38), 1),
            "humidity": round(random.uniform(45, 85), 1),
            "wind_speed": round(random.uniform(3, 20), 1),
            "predicted_aqi": max(10, base_aqi + random.randint(-20, 30)),
        }
    return data


def get_db_data():
    """Try to fetch from DB, fallback to mock."""
    try:
        from storage.db_connector import get_session, get_latest_aqi, get_latest_traffic, get_latest_risk_scores
        with get_session() as session:
            aqi_data = {r["zone_id"]: r for r in get_latest_aqi(session)}
            traffic_data = {r["zone_id"]: r for r in get_latest_traffic(session)}
            risk_data = {r["zone_id"]: r for r in get_latest_risk_scores(session)}

        if aqi_data:
            data = {}
            for zone_id, zone in ZONES.items():
                aqi = aqi_data.get(zone_id, {})
                traffic = traffic_data.get(zone_id, {})
                risk = risk_data.get(zone_id, {})
                data[zone_id] = {
                    "zone_id": zone_id, "name": zone["name"],
                    "lat": zone["lat"], "lon": zone["lon"],
                    "aqi": aqi.get("aqi", 0),
                    "risk_score": risk.get("risk_score", 0),
                    "risk_label": risk.get("risk_label", "LOW"),
                    "vehicle_count": traffic.get("vehicle_count", 0),
                    "avg_speed": traffic.get("avg_speed_kmh", 0),
                    "congestion_level": traffic.get("congestion_level", 0),
                    "temp": 32, "humidity": 65, "wind_speed": 10,
                    "predicted_aqi": aqi.get("aqi", 0) + random.randint(-10, 20),
                }
            return data
    except Exception as e:
        logger.debug("DB not available: %s — using mock data", e)

    return get_mock_data()


# ── Pages ─────────────────────────────────────────────────
@app.route("/")
@app.route("/dashboard")
def dashboard():
    data = get_db_data()
    return render_template("dashboard.html", zones=data, now=datetime.now())


@app.route("/heatmap")
def heatmap():
    data = get_db_data()
    return render_template("heatmap.html", zones=data)


@app.route("/traffic")
def traffic():
    data = get_db_data()
    return render_template("traffic.html", zones=data)


@app.route("/route")
def route():
    zone_names = [z["name"] for z in ZONES.values()]
    return render_template("route.html", zone_names=zone_names)


@app.route("/alerts")
def alerts_page():
    return render_template("alerts.html")


# ── API endpoints for AJAX ────────────────────────────────
@app.route("/api/live-data")
def api_live_data():
    """Live data endpoint for auto-refresh."""
    data = get_db_data()
    return jsonify(data)


@app.route("/api/alerts")
def api_alerts():
    """Get alerts with optional filters."""
    try:
        from storage.db_connector import get_session, get_alerts
        zone = request.args.get("zone")
        severity = request.args.get("severity")
        with get_session() as session:
            alerts = get_alerts(session, limit=50, zone_id=zone, severity=severity)
        # Serialize timestamps
        for a in alerts:
            for k, v in a.items():
                if isinstance(v, datetime):
                    a[k] = v.isoformat()
        return jsonify(alerts)
    except Exception:
        # Mock alerts
        mock = []
        for zone_id in ZONES:
            for sev in ["HIGH", "MEDIUM"]:
                mock.append({
                    "id": random.randint(1, 1000),
                    "zone_id": zone_id,
                    "alert_type": "ADAPTIVE_AQI_SPIKE",
                    "message": f"AQI spike detected in {ZONES[zone_id]['name']}",
                    "severity": sev,
                    "triggered_at": (datetime.now(timezone.utc) - timedelta(
                        minutes=random.randint(1, 120))).isoformat(),
                })
        return jsonify(sorted(mock, key=lambda x: x["triggered_at"], reverse=True))


@app.route("/api/route", methods=["POST"])
def api_route():
    """Proxy to route API for frontend."""
    data = request.get_json()
    try:
        import requests as req
        port = os.getenv("ROUTE_API_PORT", "5001")
        resp = req.post(f"http://localhost:{port}/recommend-route",
                       json=data, timeout=5)
        return jsonify(resp.json())
    except Exception:
        # Fallback: compute in-process
        from processing.safe_route_engine import build_graph, find_safest_route
        sample_risks = {z: random.uniform(10, 80) for z in ZONES}
        G = build_graph(sample_risks)
        result = find_safest_route(G, data.get("source_zone", ""), data.get("destination_zone", ""))
        return jsonify(result)


@app.route("/api/predictions")
def api_predictions():
    """Get latest LSTM predictions."""
    try:
        from storage.db_connector import get_session, get_latest_predictions
        with get_session() as session:
            preds = get_latest_predictions(session)
        for p in preds:
            for k, v in p.items():
                if isinstance(v, datetime):
                    p[k] = v.isoformat()
        return jsonify(preds)
    except Exception:
        mock = []
        for zone_id in ZONES:
            aqi = random.randint(40, 180)
            mock.append({
                "zone_id": zone_id,
                "predicted_aqi": aqi,
                "confidence_low": max(0, aqi - 15),
                "confidence_high": aqi + 15,
                "prediction_for_timestamp": (datetime.now(timezone.utc) + timedelta(minutes=30)).isoformat(),
            })
        return jsonify(mock)


if __name__ == "__main__":
    host = os.getenv("FLASK_HOST", "0.0.0.0")
    port = int(os.getenv("FLASK_PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "True").lower() == "true"
    app.run(host=host, port=port, debug=debug)
