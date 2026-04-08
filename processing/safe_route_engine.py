"""
Smart City — NOVELTY 2: Safe Route Engine
NetworkX weighted graph of Chennai zones with risk-based Dijkstra routing.
"""

import os
import sys
import json
import logging
from datetime import datetime, timezone

import networkx as nx
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("safe_route")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from storage.db_connector import get_session, get_latest_risk_scores, store_route_graph

# ── Zone definitions ───────────────────────────────────────
ZONES = {
    "anna_nagar":  {"name": "Anna Nagar",  "lat": 13.0850, "lon": 80.2101},
    "t_nagar":     {"name": "T. Nagar",    "lat": 13.0418, "lon": 80.2341},
    "adyar":       {"name": "Adyar",       "lat": 13.0012, "lon": 80.2565},
    "tambaram":    {"name": "Tambaram",     "lat": 12.9249, "lon": 80.1000},
    "ambattur":    {"name": "Ambattur",     "lat": 13.1143, "lon": 80.1548},
}

# ── Base road network (edges with base distance in km) ────
BASE_EDGES = [
    ("anna_nagar", "t_nagar", 6.5),
    ("anna_nagar", "ambattur", 8.0),
    ("t_nagar", "adyar", 7.2),
    ("t_nagar", "tambaram", 18.0),
    ("t_nagar", "ambattur", 12.0),
    ("adyar", "tambaram", 22.0),
    ("ambattur", "tambaram", 25.0),
    ("anna_nagar", "adyar", 12.5),
]

ZONE_NAME_TO_ID = {v["name"]: k for k, v in ZONES.items()}
ZONE_ID_TO_NAME = {k: v["name"] for k, v in ZONES.items()}


def build_graph(risk_scores: dict = None) -> nx.Graph:
    """
    Build a weighted graph. Edge weight = distance * (1 + risk_score/100).
    risk_scores: dict mapping zone_id -> risk_score (0-100)
    """
    G = nx.Graph()

    # Add nodes
    for zone_id, zone in ZONES.items():
        G.add_node(zone_id, name=zone["name"], lat=zone["lat"], lon=zone["lon"])

    # Add edges with risk-adjusted weights
    for src, dst, base_dist in BASE_EDGES:
        src_risk = risk_scores.get(src, 0) if risk_scores else 0
        dst_risk = risk_scores.get(dst, 0) if risk_scores else 0
        avg_risk = (src_risk + dst_risk) / 2.0

        weight = base_dist * (1 + avg_risk / 100.0)
        G.add_edge(src, dst, weight=round(weight, 2),
                   base_distance=base_dist, avg_risk=round(avg_risk, 2))

    return G


def find_safest_route(G: nx.Graph, source: str, destination: str) -> dict:
    """
    Use Dijkstra's algorithm to find the safest (lowest risk-weighted) route.
    Returns recommended route + alternatives.
    """
    # Normalize zone names to IDs
    src_id = ZONE_NAME_TO_ID.get(source, source)
    dst_id = ZONE_NAME_TO_ID.get(destination, destination)

    if src_id not in G.nodes or dst_id not in G.nodes:
        return {"error": f"Unknown zone: {source} or {destination}"}

    try:
        # Best route
        best_path = nx.dijkstra_path(G, src_id, dst_id, weight="weight")
        best_cost = nx.dijkstra_path_length(G, src_id, dst_id, weight="weight")

        # All simple paths for alternatives (limit length)
        all_paths = list(nx.all_simple_paths(G, src_id, dst_id, cutoff=5))

        alternatives = []
        avoided_zones = set()

        for path in all_paths:
            if path == best_path:
                continue
            cost = sum(G[path[i]][path[i+1]]["weight"] for i in range(len(path)-1))
            risk = sum(G[path[i]][path[i+1]]["avg_risk"] for i in range(len(path)-1)) / max(len(path)-1, 1)
            alternatives.append({
                "route": [ZONE_ID_TO_NAME.get(z, z) for z in path],
                "total_risk_score": round(cost, 2),
                "avg_risk": round(risk, 2),
            })

        # Determine avoided zones (zones in alternatives but not in best route)
        all_alt_zones = set()
        for alt in alternatives:
            all_alt_zones.update(alt["route"])
        best_names = set(ZONE_ID_TO_NAME.get(z, z) for z in best_path)
        avoided_zones = all_alt_zones - best_names

        # Determine why zones are avoided
        reasons = []
        for zone_name in avoided_zones:
            zone_id = ZONE_NAME_TO_ID.get(zone_name, zone_name)
            if zone_id in G.nodes:
                node_edges = G.edges(zone_id, data=True)
                max_risk = max((e[2].get("avg_risk", 0) for e in node_edges), default=0)
                if max_risk > 40:
                    reasons.append(f"{zone_name} has elevated risk ({max_risk:.1f})")

        # Compute risk label
        if best_cost < 15:
            risk_label = "LOW"
        elif best_cost < 30:
            risk_label = "MEDIUM"
        elif best_cost < 50:
            risk_label = "HIGH"
        else:
            risk_label = "CRITICAL"

        return {
            "recommended_route": [ZONE_ID_TO_NAME.get(z, z) for z in best_path],
            "total_risk_score": round(best_cost, 2),
            "risk_label": risk_label,
            "avoided_zones": list(avoided_zones),
            "reason": "; ".join(reasons) if reasons else "Route optimized for lowest combined risk",
            "alternatives": sorted(alternatives, key=lambda x: x["total_risk_score"])[:3],
        }
    except nx.NetworkXNoPath:
        return {"error": f"No path found between {source} and {destination}"}


def update_graph_from_db():
    """Fetch latest risk scores from DB and rebuild the graph."""
    try:
        with get_session() as session:
            risk_data = get_latest_risk_scores(session)

        risk_scores = {r["zone_id"]: r["risk_score"] for r in risk_data}
        logger.info("Risk scores from DB: %s", risk_scores)

        G = build_graph(risk_scores)

        # Store graph state to DB
        graph_data = nx.node_link_data(G)
        graph_json = json.dumps(graph_data, default=str)
        with get_session() as session:
            store_route_graph(session, graph_json)

        logger.info("Route graph updated and stored in DB.")
        return G
    except Exception as e:
        logger.error("Failed to update graph from DB: %s", e)
        return build_graph()


def get_zone_risks() -> list:
    """Get current risk info for all zones."""
    try:
        with get_session() as session:
            risk_data = get_latest_risk_scores(session)
        return risk_data
    except Exception as e:
        logger.error("Failed to get zone risks: %s", e)
        # Return mock data
        return [
            {"zone_id": zid, "risk_score": 25.0, "risk_label": "LOW",
             "aqi_component": 10, "traffic_component": 8, "weather_component": 7}
            for zid in ZONES
        ]


if __name__ == "__main__":
    # Demo with sample risk scores
    sample_risks = {
        "anna_nagar": 30, "t_nagar": 45, "adyar": 20,
        "tambaram": 60, "ambattur": 85,
    }
    G = build_graph(sample_risks)
    result = find_safest_route(G, "Anna Nagar", "Adyar")
    print(json.dumps(result, indent=2))
