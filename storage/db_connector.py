"""
Smart City Project — Database Connector
SQLAlchemy connection pooling + helper functions for CRUD operations.
"""

import os
import logging
from datetime import datetime, timezone
from contextlib import contextmanager

from dotenv import load_dotenv
from sqlalchemy import create_engine, text, pool
from sqlalchemy.orm import sessionmaker, Session

load_dotenv()
logger = logging.getLogger(__name__)

# ── Configuration ──────────────────────────────────────────
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "smart_city")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres123")

DATABASE_URL = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

# ── Engine with connection pooling ─────────────────────────
engine = create_engine(
    DATABASE_URL,
    pool_size=10,
    max_overflow=20,
    pool_timeout=30,
    pool_recycle=1800,
    pool_pre_ping=True,
    echo=False,
)

SessionLocal = sessionmaker(bind=engine, autocommit=False, autoflush=False)


@contextmanager
def get_session():
    """Context manager that yields a DB session and handles commit/rollback."""
    session = SessionLocal()
    try:
        yield session
        session.commit()
    except Exception as exc:
        session.rollback()
        logger.error("DB session error: %s", exc)
        raise
    finally:
        session.close()


# ── Zone configuration ─────────────────────────────────────
ZONES = {
    "anna_nagar":  {"name": "Anna Nagar",  "lat": 13.0850, "lon": 80.2101},
    "t_nagar":     {"name": "T. Nagar",    "lat": 13.0418, "lon": 80.2341},
    "adyar":       {"name": "Adyar",       "lat": 13.0012, "lon": 80.2565},
    "tambaram":    {"name": "Tambaram",     "lat": 12.9249, "lon": 80.1000},
    "ambattur":    {"name": "Ambattur",     "lat": 13.1143, "lon": 80.1548},
}


# ── Helper Functions ───────────────────────────────────────
def insert_aqi_reading(session: Session, zone_id: str, data: dict):
    """Insert a single AQI reading."""
    session.execute(text("""
        INSERT INTO aqi_readings
            (zone_id, aqi, co, no2, o3, so2, pm2_5, pm10, nh3, latitude, longitude, timestamp)
        VALUES
            (:zone_id, :aqi, :co, :no2, :o3, :so2, :pm2_5, :pm10, :nh3, :lat, :lon, :ts)
    """), {
        "zone_id": zone_id, "aqi": data.get("aqi", 0),
        "co": data.get("co"), "no2": data.get("no2"), "o3": data.get("o3"),
        "so2": data.get("so2"), "pm2_5": data.get("pm2_5"),
        "pm10": data.get("pm10"), "nh3": data.get("nh3"),
        "lat": data.get("latitude"), "lon": data.get("longitude"),
        "ts": data.get("timestamp", datetime.now(timezone.utc)),
    })


def insert_weather_reading(session: Session, zone_id: str, data: dict):
    """Insert a single weather reading."""
    session.execute(text("""
        INSERT INTO weather_readings
            (zone_id, temp, humidity, wind_speed, wind_deg, weather_description, latitude, longitude, timestamp)
        VALUES
            (:zone_id, :temp, :humidity, :wind_speed, :wind_deg, :desc, :lat, :lon, :ts)
    """), {
        "zone_id": zone_id, "temp": data.get("temp"),
        "humidity": data.get("humidity"), "wind_speed": data.get("wind_speed"),
        "wind_deg": data.get("wind_deg"), "desc": data.get("weather_description"),
        "lat": data.get("latitude"), "lon": data.get("longitude"),
        "ts": data.get("timestamp", datetime.now(timezone.utc)),
    })


def insert_traffic_reading(session: Session, data: dict):
    """Insert a single traffic sensor reading."""
    session.execute(text("""
        INSERT INTO traffic_readings
            (sensor_id, zone_id, vehicle_count, avg_speed_kmh, congestion_level, latitude, longitude, timestamp)
        VALUES
            (:sensor_id, :zone_id, :vehicle_count, :avg_speed, :congestion, :lat, :lon, :ts)
    """), {
        "sensor_id": data.get("sensor_id"), "zone_id": data.get("zone_id"),
        "vehicle_count": data.get("vehicle_count"),
        "avg_speed": data.get("avg_speed_kmh"),
        "congestion": data.get("congestion_level"),
        "lat": data.get("latitude"), "lon": data.get("longitude"),
        "ts": data.get("timestamp", datetime.now(timezone.utc)),
    })


def insert_risk_score(session: Session, zone_id: str, data: dict):
    """Insert a composite risk score."""
    session.execute(text("""
        INSERT INTO risk_scores
            (zone_id, risk_score, risk_label, aqi_component, traffic_component, weather_component, timestamp)
        VALUES
            (:zone_id, :risk_score, :risk_label, :aqi_c, :traffic_c, :weather_c, :ts)
    """), {
        "zone_id": zone_id, "risk_score": data["risk_score"],
        "risk_label": data["risk_label"],
        "aqi_c": data.get("aqi_component"), "traffic_c": data.get("traffic_component"),
        "weather_c": data.get("weather_component"),
        "ts": data.get("timestamp", datetime.now(timezone.utc)),
    })


def upsert_dynamic_threshold(session: Session, zone_id: str, hour_of_day: int,
                              rolling_mean: float, rolling_std: float, threshold: float):
    """Upsert a dynamic threshold row (NOVELTY 1)."""
    session.execute(text("""
        INSERT INTO dynamic_thresholds (zone_id, hour_of_day, rolling_mean, rolling_std, dynamic_threshold, updated_at)
        VALUES (:zid, :hod, :rm, :rs, :dt, NOW())
        ON CONFLICT (zone_id, hour_of_day) DO UPDATE SET
            rolling_mean = EXCLUDED.rolling_mean,
            rolling_std  = EXCLUDED.rolling_std,
            dynamic_threshold = EXCLUDED.dynamic_threshold,
            updated_at = NOW()
    """), {"zid": zone_id, "hod": hour_of_day, "rm": rolling_mean, "rs": rolling_std, "dt": threshold})


def insert_alert(session: Session, zone_id: str, alert_type: str,
                 message: str, severity: str):
    """Insert a triggered alert."""
    session.execute(text("""
        INSERT INTO alerts (zone_id, alert_type, message, severity, triggered_at)
        VALUES (:zid, :atype, :msg, :sev, NOW())
    """), {"zid": zone_id, "atype": alert_type, "msg": message, "sev": severity})


def insert_prediction(session: Session, zone_id: str, predicted_aqi: float,
                      confidence_low: float, confidence_high: float,
                      prediction_for_ts: datetime):
    """Insert an LSTM prediction (NOVELTY 3)."""
    session.execute(text("""
        INSERT INTO aqi_predictions
            (zone_id, predicted_aqi, confidence_low, confidence_high, prediction_for_timestamp, created_at)
        VALUES (:zid, :pred, :cl, :ch, :pts, NOW())
    """), {"zid": zone_id, "pred": predicted_aqi, "cl": confidence_low,
           "ch": confidence_high, "pts": prediction_for_ts})


def store_route_graph(session: Session, graph_json: str):
    """Store updated route graph state (NOVELTY 2)."""
    session.execute(text("""
        INSERT INTO route_graph_state (graph_json, updated_at)
        VALUES (:gj, NOW())
    """), {"gj": graph_json})


def get_latest_risk_scores(session: Session) -> list:
    """Return the most recent risk score for each zone."""
    result = session.execute(text("""
        SELECT DISTINCT ON (zone_id)
            zone_id, risk_score, risk_label, aqi_component,
            traffic_component, weather_component, timestamp
        FROM risk_scores
        ORDER BY zone_id, timestamp DESC
    """))
    return [dict(row._mapping) for row in result]


def get_latest_aqi(session: Session) -> list:
    """Return the most recent AQI reading per zone."""
    result = session.execute(text("""
        SELECT DISTINCT ON (zone_id)
            zone_id, aqi, pm2_5, pm10, co, no2, o3, timestamp
        FROM aqi_readings
        ORDER BY zone_id, timestamp DESC
    """))
    return [dict(row._mapping) for row in result]


def get_latest_traffic(session: Session) -> list:
    """Return the most recent traffic reading per zone."""
    result = session.execute(text("""
        SELECT DISTINCT ON (zone_id)
            zone_id, sensor_id, vehicle_count, avg_speed_kmh,
            congestion_level, timestamp
        FROM traffic_readings
        ORDER BY zone_id, timestamp DESC
    """))
    return [dict(row._mapping) for row in result]


def get_alerts(session: Session, limit: int = 50, zone_id: str = None,
               severity: str = None) -> list:
    """Return recent alerts with optional filters."""
    query = "SELECT * FROM alerts WHERE 1=1"
    params = {}
    if zone_id:
        query += " AND zone_id = :zid"
        params["zid"] = zone_id
    if severity:
        query += " AND severity = :sev"
        params["sev"] = severity
    query += " ORDER BY triggered_at DESC LIMIT :lim"
    params["lim"] = limit
    result = session.execute(text(query), params)
    return [dict(row._mapping) for row in result]


def get_dynamic_thresholds(session: Session) -> list:
    """Return all dynamic thresholds."""
    result = session.execute(text("SELECT * FROM dynamic_thresholds ORDER BY zone_id, hour_of_day"))
    return [dict(row._mapping) for row in result]


def get_latest_predictions(session: Session) -> list:
    """Return latest LSTM predictions per zone."""
    result = session.execute(text("""
        SELECT DISTINCT ON (zone_id)
            zone_id, predicted_aqi, confidence_low, confidence_high,
            prediction_for_timestamp, created_at
        FROM aqi_predictions
        ORDER BY zone_id, created_at DESC
    """))
    return [dict(row._mapping) for row in result]


def get_latest_route_graph(session: Session) -> str:
    """Return the latest route graph JSON."""
    result = session.execute(text(
        "SELECT graph_json FROM route_graph_state ORDER BY updated_at DESC LIMIT 1"
    ))
    row = result.fetchone()
    return row[0] if row else None


def init_db():
    """Run init_db.sql against the database."""
    sql_path = os.path.join(os.path.dirname(__file__), "init_db.sql")
    try:
        with open(sql_path, "r") as f:
            sql = f.read()
        with engine.connect() as conn:
            conn.execute(text(sql))
            conn.commit()
        logger.info("Database schema initialized successfully.")
    except Exception as exc:
        logger.error("Failed to initialize database: %s", exc)
        raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    init_db()
    print("Database initialized successfully.")
