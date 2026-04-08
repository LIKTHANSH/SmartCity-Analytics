"""
Smart City — Route Recommendation REST API (NOVELTY 2)
POST /recommend-route   — Find safest route between zones
GET  /zone-risk         — Current risk per zone
"""

import os
import sys
import logging
import json
from datetime import datetime, timezone

from flask import Flask, request, jsonify
from flask_cors import CORS
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from processing.safe_route_engine import (
    build_graph, find_safest_route, update_graph_from_db,
    get_zone_risks, ZONES, ZONE_ID_TO_NAME
)

app = Flask(__name__)
CORS(app)

# Global graph — updated periodically
CURRENT_GRAPH = None


def get_graph():
    global CURRENT_GRAPH
    if CURRENT_GRAPH is None:
        try:
            CURRENT_GRAPH = update_graph_from_db()
        except Exception:
            # Use default graph with moderate risk
            CURRENT_GRAPH = build_graph({
                "anna_nagar": 30, "t_nagar": 45, "adyar": 20,
                "tambaram": 55, "ambattur": 70,
            })
    return CURRENT_GRAPH


@app.route("/recommend-route", methods=["POST"])
def recommend_route():
    """Find the safest route between two zones."""
    data = request.get_json()
    if not data:
        return jsonify({"error": "JSON body required"}), 400

    source = data.get("source_zone")
    destination = data.get("destination_zone")

    if not source or not destination:
        return jsonify({"error": "source_zone and destination_zone required"}), 400

    G = get_graph()
    result = find_safest_route(G, source, destination)

    if "error" in result:
        return jsonify(result), 404

    return jsonify(result)


@app.route("/zone-risk", methods=["GET"])
def zone_risk():
    """Return current risk scores for all zones."""
    risks = get_zone_risks()

    # Enrich with zone names and coordinates
    enriched = []
    for r in risks:
        zone_id = r.get("zone_id", "")
        zone_info = ZONES.get(zone_id, {})
        enriched.append({
            "zone_id": zone_id,
            "zone_name": zone_info.get("name", zone_id),
            "latitude": zone_info.get("lat"),
            "longitude": zone_info.get("lon"),
            "risk_score": r.get("risk_score", 0),
            "risk_label": r.get("risk_label", "LOW"),
            "aqi_component": r.get("aqi_component"),
            "traffic_component": r.get("traffic_component"),
            "weather_component": r.get("weather_component"),
        })

    return jsonify({"zones": enriched, "updated_at": datetime.now(timezone.utc).isoformat()})


@app.route("/refresh-graph", methods=["POST"])
def refresh_graph():
    """Force refresh the route graph from DB."""
    global CURRENT_GRAPH
    try:
        CURRENT_GRAPH = update_graph_from_db()
        return jsonify({"status": "Graph refreshed successfully"})
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/health", methods=["GET"])
def health():
    return jsonify({"status": "healthy", "service": "route_api"})


if __name__ == "__main__":
    host = os.getenv("ROUTE_API_HOST", "0.0.0.0")
    port = int(os.getenv("ROUTE_API_PORT", "5001"))
    app.run(host=host, port=port, debug=True)
