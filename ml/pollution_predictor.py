"""
Smart City — NOVELTY 3: LSTM Pollution Predictor (Training)
Predicts AQI 30 minutes ahead using traffic + weather patterns.
Features: [current_aqi, vehicle_count, avg_speed, congestion_score,
           temp, humidity, wind_speed, hour_of_day, day_of_week]
"""

import os
import sys
import logging
import numpy as np
import pandas as pd
from datetime import datetime, timezone, timedelta

from dotenv import load_dotenv
from sklearn.preprocessing import MinMaxScaler
from sklearn.model_selection import train_test_split
import joblib

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("lstm_trainer")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

MODEL_DIR = os.path.join(os.path.dirname(__file__), "models")
os.makedirs(MODEL_DIR, exist_ok=True)

SEQUENCE_LENGTH = 12  # 12 steps * 5 min = 1 hour lookback
PREDICTION_HORIZON = 6  # 6 steps * 5 min = 30 min ahead
FEATURES = ["aqi", "vehicle_count", "avg_speed_kmh", "congestion_level",
            "temp", "humidity", "wind_speed", "hour_of_day", "day_of_week"]


def generate_synthetic_training_data(days=90) -> pd.DataFrame:
    """Generate synthetic historical data for training when DB is not available."""
    logger.info("Generating %d days of synthetic training data...", days)
    import random

    rows = []
    start = datetime.now(timezone.utc) - timedelta(days=days)

    for zone_id in ["anna_nagar", "t_nagar", "adyar", "tambaram", "ambattur"]:
        for day in range(days):
            for hour in range(24):
                for step in range(12):  # 5-min intervals
                    ts = start + timedelta(days=day, hours=hour, minutes=step*5)

                    # Realistic AQI pattern
                    base_aqi = 60 + 30 * np.sin(2 * np.pi * hour / 24) + random.gauss(0, 15)
                    if 8 <= hour <= 10 or 17 <= hour <= 19:
                        base_aqi += 40  # Rush hour spike
                    aqi = max(10, min(400, int(base_aqi)))

                    # Traffic
                    if 8 <= hour <= 10 or 17 <= hour <= 19:
                        vehicles = random.randint(200, 500)
                        speed = random.uniform(8, 30)
                    elif 22 <= hour or hour <= 5:
                        vehicles = random.randint(10, 60)
                        speed = random.uniform(50, 80)
                    else:
                        vehicles = random.randint(80, 250)
                        speed = random.uniform(25, 55)

                    congestion = min(10, max(0, int(vehicles / 50)))

                    rows.append({
                        "zone_id": zone_id,
                        "aqi": aqi,
                        "vehicle_count": vehicles,
                        "avg_speed_kmh": round(speed, 1),
                        "congestion_level": congestion,
                        "temp": round(random.uniform(25, 40), 1),
                        "humidity": round(random.uniform(40, 95), 1),
                        "wind_speed": round(random.uniform(1, 25), 1),
                        "hour_of_day": hour,
                        "day_of_week": ts.weekday(),
                        "timestamp": ts,
                    })

    df = pd.DataFrame(rows)
    df = df.sort_values(["zone_id", "timestamp"]).reset_index(drop=True)
    logger.info("Generated %d rows of training data.", len(df))
    return df


def load_training_data() -> pd.DataFrame:
    """Load training data from PostgreSQL or generate synthetic."""
    try:
        from storage.db_connector import engine
        from sqlalchemy import text
        query = text("""
            SELECT a.zone_id, a.aqi, t.vehicle_count, t.avg_speed_kmh,
                   t.congestion_level, w.temp, w.humidity, w.wind_speed,
                   EXTRACT(HOUR FROM a.timestamp)::int AS hour_of_day,
                   EXTRACT(DOW FROM a.timestamp)::int AS day_of_week,
                   a.timestamp
            FROM aqi_readings a
            LEFT JOIN traffic_readings t ON a.zone_id = t.zone_id
                AND ABS(EXTRACT(EPOCH FROM (a.timestamp - t.timestamp))) < 300
            LEFT JOIN weather_readings w ON a.zone_id = w.zone_id
                AND ABS(EXTRACT(EPOCH FROM (a.timestamp - w.timestamp))) < 300
            WHERE a.timestamp >= NOW() - INTERVAL '90 days'
            ORDER BY a.zone_id, a.timestamp
        """)
        with engine.connect() as conn:
            df = pd.read_sql(query, conn)
        if len(df) > 1000:
            logger.info("Loaded %d rows from PostgreSQL.", len(df))
            return df
    except Exception as e:
        logger.warning("Could not load from DB: %s — using synthetic data", e)

    return generate_synthetic_training_data()


def create_sequences(data: np.ndarray, seq_length: int, horizon: int):
    """Create input sequences and target values for LSTM."""
    X, y = [], []
    for i in range(len(data) - seq_length - horizon):
        X.append(data[i:i + seq_length])
        y.append(data[i + seq_length + horizon - 1, 0])  # AQI is first feature
    return np.array(X), np.array(y)


def build_model(input_shape):
    """Build LSTM model: 2 layers (64, 32) + Dropout + Dense."""
    try:
        from tensorflow.keras.models import Sequential
        from tensorflow.keras.layers import LSTM, Dense, Dropout
        from tensorflow.keras.optimizers import Adam
    except ImportError:
        logger.error("TensorFlow not installed. Install with: pip install tensorflow")
        sys.exit(1)

    model = Sequential([
        LSTM(64, return_sequences=True, input_shape=input_shape),
        Dropout(0.2),
        LSTM(32, return_sequences=False),
        Dropout(0.2),
        Dense(16, activation="relu"),
        Dense(1),
    ])

    model.compile(optimizer=Adam(learning_rate=0.001), loss="mae", metrics=["mse"])
    model.summary()
    return model


def train():
    """Full training pipeline."""
    logger.info("=== LSTM AQI Predictor Training ===")

    # Load data
    df = load_training_data()
    df = df.dropna(subset=FEATURES)

    if len(df) < 100:
        logger.error("Not enough data for training (got %d rows).", len(df))
        return

    # Scale features
    scaler = MinMaxScaler()
    scaled = scaler.fit_transform(df[FEATURES].values)

    # Create sequences per zone
    all_X, all_y = [], []
    for zone_id in df["zone_id"].unique():
        zone_mask = df["zone_id"] == zone_id
        zone_data = scaled[zone_mask.values]
        if len(zone_data) > SEQUENCE_LENGTH + PREDICTION_HORIZON:
            X, y = create_sequences(zone_data, SEQUENCE_LENGTH, PREDICTION_HORIZON)
            all_X.append(X)
            all_y.append(y)

    if not all_X:
        logger.error("No valid sequences created.")
        return

    X = np.concatenate(all_X)
    y = np.concatenate(all_y)

    logger.info("Created %d sequences (shape: %s)", len(X), X.shape)

    # Split
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    # Build and train
    model = build_model((SEQUENCE_LENGTH, len(FEATURES)))
    history = model.fit(
        X_train, y_train,
        validation_data=(X_test, y_test),
        epochs=30, batch_size=64,
        verbose=1,
    )

    # Evaluate
    loss, mse = model.evaluate(X_test, y_test, verbose=0)
    logger.info("Test MAE: %.4f, Test MSE: %.4f", loss, mse)

    # Save model and scaler
    model_path = os.path.join(MODEL_DIR, "lstm_aqi_predictor.h5")
    scaler_path = os.path.join(MODEL_DIR, "scaler.pkl")

    model.save(model_path)
    joblib.dump(scaler, scaler_path)

    logger.info("Model saved to %s", model_path)
    logger.info("Scaler saved to %s", scaler_path)

    return model, scaler, history


if __name__ == "__main__":
    train()
