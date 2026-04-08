"""
Smart City — NOVELTY 1: Adaptive Dynamic Thresholding
Rolling Z-score based dynamic AQI thresholds per zone per hour-of-day.
Instead of fixed AQI > 150, uses: dynamic_threshold = rolling_mean + 2 * rolling_std
"""

import os
import logging
from datetime import datetime, timezone

import pandas as pd
import numpy as np
from dotenv import load_dotenv
from sqlalchemy import text

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("adaptive_threshold")

# Import DB connector from storage module
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from storage.db_connector import engine, get_session, upsert_dynamic_threshold, insert_alert


def compute_dynamic_thresholds():
    """
    Compute rolling Z-score based dynamic thresholds for each zone and hour.
    Uses a 30-day rolling window of AQI readings from zone_aqi_history.
    """
    logger.info("Computing dynamic thresholds...")

    with engine.connect() as conn:
        # Load last 30 days of AQI history
        query = text("""
            SELECT zone_id, hour_of_day, aqi, timestamp
            FROM zone_aqi_history
            WHERE timestamp >= NOW() - INTERVAL '30 days'
            ORDER BY zone_id, hour_of_day, timestamp
        """)
        df = pd.read_sql(query, conn)

    if df.empty:
        logger.warning("No AQI history data found. Generating from aqi_readings...")
        with engine.connect() as conn:
            query = text("""
                SELECT zone_id, EXTRACT(HOUR FROM timestamp)::int AS hour_of_day,
                       aqi, timestamp
                FROM aqi_readings
                WHERE timestamp >= NOW() - INTERVAL '30 days'
            """)
            df = pd.read_sql(query, conn)

    if df.empty:
        logger.warning("No data available for threshold computation.")
        return {}

    thresholds = {}

    for (zone_id, hour), group in df.groupby(["zone_id", "hour_of_day"]):
        aqi_values = group["aqi"].dropna().values

        if len(aqi_values) < 5:
            # Not enough data — use conservative defaults
            rolling_mean = 100.0
            rolling_std = 30.0
        else:
            rolling_mean = float(np.mean(aqi_values))
            rolling_std = float(np.std(aqi_values))

        # Dynamic threshold = mean + 2 * std (Z-score of 2)
        dynamic_threshold = rolling_mean + 2.0 * max(rolling_std, 5.0)  # min std of 5

        thresholds[(zone_id, int(hour))] = {
            "rolling_mean": round(rolling_mean, 2),
            "rolling_std": round(rolling_std, 2),
            "dynamic_threshold": round(dynamic_threshold, 2),
        }

        # Upsert to PostgreSQL
        with get_session() as session:
            upsert_dynamic_threshold(
                session, zone_id, int(hour),
                rolling_mean, rolling_std, dynamic_threshold
            )

    logger.info("Updated %d dynamic threshold entries.", len(thresholds))
    return thresholds


def check_live_aqi_against_thresholds(live_aqi_data: dict, thresholds: dict):
    """
    Check if live AQI exceeds the dynamic threshold for the zone/hour.
    If so, trigger an adaptive alert.
    """
    zone_id = live_aqi_data.get("zone_id")
    current_aqi = live_aqi_data.get("aqi", 0)
    hour = datetime.now(timezone.utc).hour

    key = (zone_id, hour)
    if key not in thresholds:
        # Fallback: use static threshold
        if current_aqi > 150:
            logger.warning("Static alert: Zone %s AQI=%d > 150 (no dynamic threshold)",
                           zone_id, current_aqi)
            with get_session() as session:
                insert_alert(session, zone_id, "STATIC_AQI_SPIKE",
                             f"AQI {current_aqi} exceeds static threshold 150", "HIGH")
        return

    thresh = thresholds[key]
    dynamic_threshold = thresh["dynamic_threshold"]

    if current_aqi > dynamic_threshold:
        z_score = ((current_aqi - thresh["rolling_mean"]) / max(thresh["rolling_std"], 1))
        severity = "CRITICAL" if z_score > 3 else "HIGH" if z_score > 2.5 else "MEDIUM"

        logger.warning(
            "ADAPTIVE ALERT: Zone %s AQI=%d > dynamic_threshold=%.1f "
            "(mean=%.1f, std=%.1f, z=%.2f) — %s",
            zone_id, current_aqi, dynamic_threshold,
            thresh["rolling_mean"], thresh["rolling_std"], z_score, severity
        )

        with get_session() as session:
            insert_alert(
                session, zone_id, "ADAPTIVE_AQI_SPIKE",
                f"AQI {current_aqi} exceeds dynamic threshold {dynamic_threshold:.1f} "
                f"(z-score: {z_score:.2f}, rolling_mean: {thresh['rolling_mean']:.1f})",
                severity
            )
    else:
        logger.debug("Zone %s AQI=%d within threshold (%.1f)",
                     zone_id, current_aqi, dynamic_threshold)


def update_aqi_history(zone_id: str, aqi: float):
    """Record an AQI reading into zone_aqi_history for future threshold updates."""
    hour = datetime.now(timezone.utc).hour
    with get_session() as session:
        session.execute(text("""
            INSERT INTO zone_aqi_history (zone_id, hour_of_day, aqi, timestamp)
            VALUES (:zid, :hod, :aqi, NOW())
        """), {"zid": zone_id, "hod": hour, "aqi": aqi})


def run_adaptive_check(live_readings: list):
    """
    Full pipeline: compute thresholds from history, then check each live reading.
    Call this periodically (e.g., every 5 minutes).
    """
    thresholds = compute_dynamic_thresholds()

    for reading in live_readings:
        zone_id = reading.get("zone_id")
        aqi = reading.get("aqi", 0)

        # Update history
        update_aqi_history(zone_id, aqi)

        # Check against dynamic threshold
        check_live_aqi_against_thresholds(reading, thresholds)


if __name__ == "__main__":
    # Demo with sample data
    sample_readings = [
        {"zone_id": "anna_nagar", "aqi": 185},
        {"zone_id": "t_nagar", "aqi": 95},
        {"zone_id": "adyar", "aqi": 210},
        {"zone_id": "tambaram", "aqi": 120},
        {"zone_id": "ambattur", "aqi": 300},
    ]
    run_adaptive_check(sample_readings)
