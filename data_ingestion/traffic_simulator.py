"""
Smart City — Traffic Simulator
Generates realistic traffic CSV data with time-of-day patterns.
Writes CSV to NiFi input dir and optionally publishes to Kafka.
"""

import os
import csv
import time
import random
import logging
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("traffic_simulator")

NIFI_INPUT = os.getenv("NIFI_INPUT_DIR", r"C:\nifi_input")
os.makedirs(NIFI_INPUT, exist_ok=True)

ZONES = {
    "anna_nagar":  {"lat": 13.0850, "lon": 80.2101},
    "t_nagar":     {"lat": 13.0418, "lon": 80.2341},
    "adyar":       {"lat": 13.0012, "lon": 80.2565},
    "tambaram":    {"lat": 12.9249, "lon": 80.1000},
    "ambattur":    {"lat": 13.1143, "lon": 80.1548},
}

HEADER = ["sensor_id", "zone_id", "location_lat", "location_lon",
          "vehicle_count", "avg_speed_kmh", "congestion_level", "timestamp"]


def generate_row(zone_id: str, zone: dict) -> list:
    """Generate a single traffic sensor row with realistic patterns."""
    hour = datetime.now().hour
    if 8 <= hour <= 10 or 17 <= hour <= 19:
        count = random.randint(200, 500)
        speed = round(random.uniform(8, 30), 1)
    elif 22 <= hour or hour <= 5:
        count = random.randint(10, 60)
        speed = round(random.uniform(50, 80), 1)
    else:
        count = random.randint(80, 250)
        speed = round(random.uniform(25, 55), 1)

    congestion = min(10, max(0, int(count / 50)))
    sensor_id = f"sensor_{zone_id}_{random.randint(1, 3)}"
    ts = datetime.now(timezone.utc).isoformat()
    return [sensor_id, zone_id, zone["lat"], zone["lon"], count, speed, congestion, ts]


def write_batch():
    """Write a batch of traffic data to a CSV file in NiFi input directory."""
    filename = f"traffic_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv"
    filepath = os.path.join(NIFI_INPUT, filename)

    rows = []
    for zone_id, zone in ZONES.items():
        for _ in range(random.randint(1, 3)):
            rows.append(generate_row(zone_id, zone))

    with open(filepath, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(HEADER)
        writer.writerows(rows)

    logger.info("Wrote %d rows to %s", len(rows), filepath)
    return filepath


def generate_historical_csv(output_path: str, days: int = 90):
    """Generate historical traffic CSV for ML training."""
    import pandas as pd
    from datetime import timedelta

    logger.info("Generating %d days of historical traffic data...", days)
    rows = []
    start = datetime.now(timezone.utc) - timedelta(days=days)

    for day_offset in range(days):
        for hour in range(24):
            for minute in [0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55]:
                ts = start + timedelta(days=day_offset, hours=hour, minutes=minute)
                for zone_id, zone in ZONES.items():
                    if 8 <= hour <= 10 or 17 <= hour <= 19:
                        count = random.randint(200, 500)
                        speed = round(random.uniform(8, 30), 1)
                    elif 22 <= hour or hour <= 5:
                        count = random.randint(10, 60)
                        speed = round(random.uniform(50, 80), 1)
                    else:
                        count = random.randint(80, 250)
                        speed = round(random.uniform(25, 55), 1)
                    congestion = min(10, max(0, int(count / 50)))
                    rows.append({
                        "sensor_id": f"sensor_{zone_id}_1",
                        "zone_id": zone_id,
                        "location_lat": zone["lat"],
                        "location_lon": zone["lon"],
                        "vehicle_count": count,
                        "avg_speed_kmh": speed,
                        "congestion_level": congestion,
                        "timestamp": ts.isoformat(),
                    })

    df = pd.DataFrame(rows)
    df.to_csv(output_path, index=False)
    logger.info("Historical traffic data saved to %s (%d rows)", output_path, len(df))


def main():
    """Continuously generate traffic CSV every 30 seconds."""
    logger.info("Starting traffic simulator (writing to %s)...", NIFI_INPUT)
    try:
        while True:
            write_batch()
            time.sleep(30)
    except KeyboardInterrupt:
        logger.info("Traffic simulator stopped.")


if __name__ == "__main__":
    main()
