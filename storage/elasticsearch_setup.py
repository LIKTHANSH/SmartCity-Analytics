"""
Smart City — Elasticsearch Index Setup
Creates indices with correct mappings including geo_point for lat/lon.
"""

import os
import logging
from dotenv import load_dotenv
from elasticsearch import Elasticsearch

load_dotenv()
logger = logging.getLogger(__name__)

ES_HOST = os.getenv("ELASTICSEARCH_HOST", "localhost")
ES_PORT = int(os.getenv("ELASTICSEARCH_PORT", "9200"))

es = Elasticsearch([f"http://{ES_HOST}:{ES_PORT}"])

INDICES = {
    "aqi_realtime": {
        "mappings": {
            "properties": {
                "zone_id": {"type": "keyword"},
                "aqi": {"type": "integer"},
                "co": {"type": "float"}, "no2": {"type": "float"},
                "o3": {"type": "float"}, "so2": {"type": "float"},
                "pm2_5": {"type": "float"}, "pm10": {"type": "float"},
                "nh3": {"type": "float"},
                "location": {"type": "geo_point"},
                "timestamp": {"type": "date"}
            }
        }
    },
    "traffic_realtime": {
        "mappings": {
            "properties": {
                "sensor_id": {"type": "keyword"},
                "zone_id": {"type": "keyword"},
                "vehicle_count": {"type": "integer"},
                "avg_speed_kmh": {"type": "float"},
                "congestion_level": {"type": "integer"},
                "location": {"type": "geo_point"},
                "timestamp": {"type": "date"}
            }
        }
    },
    "risk_scores_realtime": {
        "mappings": {
            "properties": {
                "zone_id": {"type": "keyword"},
                "risk_score": {"type": "float"},
                "risk_label": {"type": "keyword"},
                "aqi_component": {"type": "float"},
                "traffic_component": {"type": "float"},
                "weather_component": {"type": "float"},
                "location": {"type": "geo_point"},
                "timestamp": {"type": "date"}
            }
        }
    },
    "predictions": {
        "mappings": {
            "properties": {
                "zone_id": {"type": "keyword"},
                "predicted_aqi": {"type": "float"},
                "confidence_low": {"type": "float"},
                "confidence_high": {"type": "float"},
                "prediction_for_timestamp": {"type": "date"},
                "created_at": {"type": "date"}
            }
        }
    },
    "alerts": {
        "mappings": {
            "properties": {
                "zone_id": {"type": "keyword"},
                "alert_type": {"type": "keyword"},
                "message": {"type": "text"},
                "severity": {"type": "keyword"},
                "triggered_at": {"type": "date"}
            }
        }
    },
}


def create_indices():
    """Create all Elasticsearch indices with proper mappings."""
    for index_name, body in INDICES.items():
        try:
            if es.indices.exists(index=index_name):
                logger.info("Index '%s' already exists — skipping.", index_name)
            else:
                es.indices.create(index=index_name, body=body)
                logger.info("Created index '%s'.", index_name)
        except Exception as exc:
            logger.error("Failed to create index '%s': %s", index_name, exc)


def index_aqi_reading(zone_id: str, data: dict):
    """Index an AQI reading into Elasticsearch."""
    doc = {
        "zone_id": zone_id, "aqi": data.get("aqi"),
        "co": data.get("co"), "no2": data.get("no2"),
        "o3": data.get("o3"), "so2": data.get("so2"),
        "pm2_5": data.get("pm2_5"), "pm10": data.get("pm10"),
        "nh3": data.get("nh3"),
        "location": {"lat": data.get("latitude"), "lon": data.get("longitude")},
        "timestamp": data.get("timestamp"),
    }
    es.index(index="aqi_realtime", body=doc)


def index_traffic_reading(data: dict):
    """Index a traffic reading into Elasticsearch."""
    doc = {
        "sensor_id": data.get("sensor_id"), "zone_id": data.get("zone_id"),
        "vehicle_count": data.get("vehicle_count"),
        "avg_speed_kmh": data.get("avg_speed_kmh"),
        "congestion_level": data.get("congestion_level"),
        "location": {"lat": data.get("latitude"), "lon": data.get("longitude")},
        "timestamp": data.get("timestamp"),
    }
    es.index(index="traffic_realtime", body=doc)


def index_risk_score(zone_id: str, data: dict):
    """Index a risk score into Elasticsearch."""
    doc = {
        "zone_id": zone_id, "risk_score": data.get("risk_score"),
        "risk_label": data.get("risk_label"),
        "aqi_component": data.get("aqi_component"),
        "traffic_component": data.get("traffic_component"),
        "weather_component": data.get("weather_component"),
        "location": {"lat": data.get("latitude"), "lon": data.get("longitude")},
        "timestamp": data.get("timestamp"),
    }
    es.index(index="risk_scores_realtime", body=doc)


def index_alert(zone_id: str, alert_type: str, message: str, severity: str, triggered_at: str):
    """Index an alert into Elasticsearch."""
    doc = {
        "zone_id": zone_id, "alert_type": alert_type,
        "message": message, "severity": severity,
        "triggered_at": triggered_at,
    }
    es.index(index="alerts", body=doc)


def index_prediction(zone_id: str, data: dict):
    """Index an LSTM prediction into Elasticsearch."""
    doc = {
        "zone_id": zone_id, "predicted_aqi": data.get("predicted_aqi"),
        "confidence_low": data.get("confidence_low"),
        "confidence_high": data.get("confidence_high"),
        "prediction_for_timestamp": data.get("prediction_for_timestamp"),
        "created_at": data.get("created_at"),
    }
    es.index(index="predictions", body=doc)


def bulk_index(index_name: str, docs: list):
    """Bulk index multiple documents for efficiency."""
    if not docs:
        return
    actions = []
    for doc in docs:
        actions.append({"index": {"_index": index_name}})
        actions.append(doc)
    try:
        es.bulk(body=actions, refresh=True)
        logger.info("Bulk indexed %d docs into '%s'.", len(docs), index_name)
    except Exception as exc:
        logger.error("Bulk index failed for '%s': %s", index_name, exc)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    create_indices()
    print("Elasticsearch indices created successfully.")
