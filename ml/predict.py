"""
Smart City — NOVELTY 3: LSTM Inference Script
Loads trained model, takes latest readings, predicts AQI 30 min ahead.
"""

import os
import sys
import logging
import numpy as np
import joblib
from datetime import datetime, timezone, timedelta

from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("lstm_predict")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

MODEL_DIR = os.path.join(os.path.dirname(__file__), "models")
SEQUENCE_LENGTH = 12
FEATURES = ["aqi", "vehicle_count", "avg_speed_kmh", "congestion_level",
            "temp", "humidity", "wind_speed", "hour_of_day", "day_of_week"]


def load_model():
    """Load the trained LSTM model and scaler."""
    model_path = os.path.join(MODEL_DIR, "lstm_aqi_predictor.h5")
    scaler_path = os.path.join(MODEL_DIR, "scaler.pkl")

    if not os.path.exists(model_path):
        logger.error("Model not found at %s. Run pollution_predictor.py first.", model_path)
        return None, None

    try:
        from tensorflow.keras.models import load_model as keras_load
        model = keras_load(model_path)
        scaler = joblib.load(scaler_path)
        logger.info("Model and scaler loaded successfully.")
        return model, scaler
    except Exception as e:
        logger.error("Failed to load model: %s", e)
        return None, None


def get_latest_readings(zone_id: str, n_steps: int = 12) -> list:
    """Fetch latest n readings from Elasticsearch or DB."""
    try:
        from storage.db_connector import engine
        from sqlalchemy import text
        query = text("""
            SELECT a.aqi, t.vehicle_count, t.avg_speed_kmh, t.congestion_level,
                   w.temp, w.humidity, w.wind_speed,
                   EXTRACT(HOUR FROM a.timestamp)::int AS hour_of_day,
                   EXTRACT(DOW FROM a.timestamp)::int AS day_of_week
            FROM aqi_readings a
            LEFT JOIN traffic_readings t ON a.zone_id = t.zone_id
                AND ABS(EXTRACT(EPOCH FROM (a.timestamp - t.timestamp))) < 300
            LEFT JOIN weather_readings w ON a.zone_id = w.zone_id
                AND ABS(EXTRACT(EPOCH FROM (a.timestamp - w.timestamp))) < 300
            WHERE a.zone_id = :zid
            ORDER BY a.timestamp DESC
            LIMIT :n
        """)
        import pandas as pd
        with engine.connect() as conn:
            df = pd.read_sql(query, conn, params={"zid": zone_id, "n": n_steps})
        if len(df) >= n_steps:
            return df[FEATURES].values[::-1].tolist()  # Chronological order
    except Exception as e:
        logger.warning("Could not fetch from DB: %s — using mock", e)

    # Fallback mock data
    import random
    hour = datetime.now().hour
    mock_readings = []
    for i in range(n_steps):
        h = (hour - n_steps + i) % 24
        mock_readings.append([
            80 + random.gauss(0, 20),  # aqi
            random.randint(50, 300),    # vehicle_count
            random.uniform(10, 60),     # avg_speed
            random.randint(1, 8),       # congestion
            random.uniform(25, 40),     # temp
            random.uniform(40, 90),     # humidity
            random.uniform(2, 20),      # wind_speed
            h,                          # hour_of_day
            datetime.now().weekday(),   # day_of_week
        ])
    return mock_readings


def predict_aqi(zone_id: str, model=None, scaler=None) -> dict:
    """Predict AQI 30 minutes ahead for a given zone."""
    if model is None or scaler is None:
        model, scaler = load_model()
    if model is None:
        return {"error": "Model not available"}

    # Get latest readings
    readings = get_latest_readings(zone_id, SEQUENCE_LENGTH)
    if len(readings) < SEQUENCE_LENGTH:
        return {"error": f"Not enough data (got {len(readings)}, need {SEQUENCE_LENGTH})"}

    # Scale and reshape
    data = np.array(readings, dtype=np.float32)
    scaled = scaler.transform(data)
    X = scaled.reshape(1, SEQUENCE_LENGTH, len(FEATURES))

    # Predict
    predicted_scaled = model.predict(X, verbose=0)[0][0]

    # Inverse transform (only AQI column)
    dummy = np.zeros((1, len(FEATURES)))
    dummy[0, 0] = predicted_scaled
    predicted_aqi = scaler.inverse_transform(dummy)[0, 0]

    # Confidence interval (±15% heuristic)
    confidence_low = max(0, predicted_aqi * 0.85)
    confidence_high = predicted_aqi * 1.15

    prediction_time = datetime.now(timezone.utc) + timedelta(minutes=30)

    result = {
        "zone_id": zone_id,
        "predicted_aqi": round(float(predicted_aqi), 1),
        "confidence_low": round(float(confidence_low), 1),
        "confidence_high": round(float(confidence_high), 1),
        "prediction_for_timestamp": prediction_time.isoformat(),
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    # Store to DB
    try:
        from storage.db_connector import get_session, insert_prediction
        with get_session() as session:
            insert_prediction(session, zone_id, result["predicted_aqi"],
                            result["confidence_low"], result["confidence_high"],
                            prediction_time)
        logger.info("Prediction stored for %s: AQI=%.1f", zone_id, predicted_aqi)
    except Exception as e:
        logger.warning("Could not store prediction in DB: %s", e)

    return result


def predict_all_zones() -> list:
    """Run prediction for all zones."""
    model, scaler = load_model()
    zones = ["anna_nagar", "t_nagar", "adyar", "tambaram", "ambattur"]
    results = []
    for zone_id in zones:
        result = predict_aqi(zone_id, model, scaler)
        results.append(result)
        logger.info("Zone %s: Predicted AQI=%.1f [%.1f, %.1f]",
                     zone_id, result.get("predicted_aqi", 0),
                     result.get("confidence_low", 0),
                     result.get("confidence_high", 0))
    return results


if __name__ == "__main__":
    results = predict_all_zones()
    import json
    print(json.dumps(results, indent=2))
